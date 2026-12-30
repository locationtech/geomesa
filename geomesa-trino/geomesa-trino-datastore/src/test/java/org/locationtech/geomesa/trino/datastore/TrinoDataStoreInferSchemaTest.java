/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.trino.datastore;

import org.geotools.api.data.DataStore;
import org.geotools.api.data.DataStoreFinder;
import org.geotools.api.data.Query;
import org.geotools.api.data.Transaction;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.locationtech.geomesa.curve.Z2SFC$;
import org.locationtech.geomesa.trino.datastore.testcontainers.GeoMesaTrinoContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.IcebergRestContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.SeaweedFsContainer;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.Point;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.Network;
import org.testcontainers.trino.TrinoContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * An Iceberg table that GeoMesa did not write: it has the geometry and visibility columns the
 * spatial connector reads, and no {@code geomesa.*} table properties. With
 * {@code trino.infer-schema} the data store lists it under its table name and reads it; without,
 * it is not listed.
 */
public class TrinoDataStoreInferSchemaTest {

    public static final Network network = Network.newNetwork();

    @SuppressWarnings("resource")
    public static final TrinoContainer trino =
            new GeoMesaTrinoContainer()
                    .withGeoMesaPlugin()
                    .withNetwork(network)
                    .withNetworkAliases("trino")
                    .withFileSystemBind(MountableFile.forClasspathResource("docker/trino/spatial_iceberg.properties").getResolvedPath(),
                            "/etc/trino/catalog/spatial_iceberg.properties",
                            BindMode.READ_ONLY)
                    // the geomesa connector doesn't support writes, so use a standard iceberg catalog against the same tables
                    .withFileSystemBind(MountableFile.forClasspathResource("docker/trino/pruning/iceberg.properties").getResolvedPath(),
                            "/etc/trino/catalog/iceberg.properties",
                            BindMode.READ_ONLY);

    public static final SeaweedFsContainer s3 =
            new SeaweedFsContainer("admin", "admin")
                    .withNetwork(network)
                    .withNetworkAliases("seaweed");

    public static final IcebergRestContainer iceberg =
            new IcebergRestContainer("admin", "admin")
                    .withNetwork(network)
                    .withNetworkAliases("rest-catalog");

    private static final String TABLE = "track_state";

    @BeforeAll
    public static void beforeAll() throws Exception {
        s3.start();
        iceberg.start();
        trino.start();
        var url = "jdbc:trino://" + trino.getHost() + ":" + trino.getFirstMappedPort() + "/iceberg?user=geomesa";
        try (var cx = DriverManager.getConnection(url); var st = cx.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS iceberg.geomesa");
            // the columns a writer other than GeoMesa stores a point with: WKB, its bounding box and its Z2 key
            st.execute("CREATE TABLE iceberg.geomesa." + TABLE + " ("
                    + "__fid__ varchar NOT NULL, __vis__ varchar, track_id varchar, dtg timestamp(6) with time zone NOT NULL, "
                    + "geom varbinary, __geom_bbox__ row(xmin real, ymin real, xmax real, ymax real), __geom_z2__ varchar, "
                    + "speed double, identifiers array(row(realm varchar, selector varchar))"
                    + ") WITH (partitioning = ARRAY['hour(dtg)'])");
            var rows = new ArrayList<String>();
            for (int i = 0; i < 10; i++) {
                double lon = 10, lat = 10 + i / 10d;
                rows.add(String.format(
                        "('%d', '', 'track-%d', TIMESTAMP '2026-12-30 %02d:03:02.000001 UTC', "
                                + "ST_AsBinary(ST_Point(%s, %s)), "
                                + "CAST(ROW(%s, %s, %s, %s) AS row(xmin real, ymin real, xmax real, ymax real)), '%s', "
                                + "%s, ARRAY[CAST(ROW('MODE_S', 'A%d') AS row(realm varchar, selector varchar))])",
                        i, i % 3, 4 + (i % 3), lon, lat, lon, lat, lon, lat, Z2SFC$.MODULE$.hexEncode(lon, lat), 100d + i, i));
            }
            st.execute("INSERT INTO iceberg.geomesa." + TABLE + " VALUES " + String.join(", ", rows));
        }
    }

    @AfterAll
    public static void afterAll() {
        trino.stop();
        iceberg.stop();
        s3.stop();
    }

    private static DataStore dataStore(boolean infer) throws IOException {
        Map<String, Object> params = new HashMap<>();
        params.put(TrinoDataStoreFactory.HOST.key, trino.getHost());
        params.put(TrinoDataStoreFactory.PORT.key, trino.getFirstMappedPort());
        params.put(TrinoDataStoreFactory.SCHEMA.key, "geomesa");
        if (infer) {
            params.put(TrinoDataStoreFactory.INFER_SCHEMA.key, true);
        }
        var ds = DataStoreFinder.getDataStore(params);
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static List<String> ids(DataStore ds, String ecql) throws Exception {
        var results = new ArrayList<String>();
        try (var reader = ds.getFeatureReader(new Query(TABLE, ECQL.toFilter(ecql)), Transaction.AUTO_COMMIT)) {
            while (reader.hasNext()) {
                results.add(reader.next().getID());
            }
        }
        return results.stream().sorted().toList();
    }

    @Test
    public void testNotListedByDefault() throws Exception {
        var ds = dataStore(false);
        try {
            Assertions.assertFalse(List.of(ds.getTypeNames()).contains(TABLE));
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testSchema() throws Exception {
        var ds = dataStore(true);
        try {
            Assertions.assertTrue(List.of(ds.getTypeNames()).contains(TABLE));
            var schema = ds.getSchema(TABLE);
            Assertions.assertNotNull(schema);
            Assertions.assertEquals(
                    List.of("track_id", "dtg", "geom", "speed", "identifiers"),
                    schema.getAttributeDescriptors().stream().map(d -> d.getLocalName()).toList());
            Assertions.assertEquals("geom", schema.getGeometryDescriptor().getLocalName());
            Assertions.assertEquals(Geometry.class, schema.getGeometryDescriptor().getType().getBinding());
            Assertions.assertEquals(Date.class, schema.getDescriptor("dtg").getType().getBinding());
            Assertions.assertFalse(schema.getDescriptor("dtg").isNillable());
            Assertions.assertEquals(Double.class, schema.getDescriptor("speed").getType().getBinding());
            Assertions.assertEquals(String.class, schema.getDescriptor("identifiers").getType().getBinding());
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testQueries() throws Exception {
        var ds = dataStore(true);
        try {
            var all = List.of("0", "1", "2", "3", "4", "5", "6", "7", "8", "9");
            Assertions.assertEquals(all, ids(ds, "INCLUDE"));
            Assertions.assertEquals(10, ds.getFeatureSource(TABLE).getCount(Query.ALL));
            Assertions.assertEquals(List.of("0", "1", "2"), ids(ds, "bbox(geom,9.9,9.9,10.1,10.25)"));
            Assertions.assertEquals(
                    List.of("1", "4", "7"),
                    ids(ds, "dtg DURING 2026-12-30T05:00:00.000Z/2026-12-30T06:00:00.000Z"));
            Assertions.assertEquals(
                    List.of("1"),
                    ids(ds, "bbox(geom,9.9,9.9,10.1,10.25) AND dtg DURING 2026-12-30T05:00:00.000Z/2026-12-30T06:00:00.000Z"));
            Assertions.assertEquals(List.of("0", "3", "6", "9"), ids(ds, "track_id = 'track-0'"));
            Assertions.assertEquals(List.of("8", "9"), ids(ds, "speed > 107.5"));
            Assertions.assertEquals(List.of("3"), ids(ds, "IN('3')"));

            try (var reader = ds.getFeatureReader(new Query(TABLE, ECQL.toFilter("IN('3')")), Transaction.AUTO_COMMIT)) {
                Assertions.assertTrue(reader.hasNext());
                SimpleFeature feature = reader.next();
                Assertions.assertFalse(reader.hasNext());
                Assertions.assertEquals("track-0", feature.getAttribute("track_id"));
                Assertions.assertEquals(103d, feature.getAttribute("speed"));
                var geom = feature.getDefaultGeometry();
                Assertions.assertInstanceOf(Point.class, geom);
                Assertions.assertEquals(10d, ((Point) geom).getX(), 1e-9);
                Assertions.assertEquals(10.3d, ((Point) geom).getY(), 1e-9);
                // nested data comes back as JSON
                Assertions.assertEquals("[{\"realm\":\"MODE_S\",\"selector\":\"A3\"}]", feature.getAttribute("identifiers"));
            }
        } finally {
            ds.dispose();
        }
    }
}
