/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.trino.datastore;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.geotools.api.data.DataStore;
import org.geotools.api.data.DataStoreFinder;
import org.geotools.api.data.Query;
import org.geotools.api.data.Transaction;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.filter.text.cql2.CQLException;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.locationtech.geomesa.curve.Z2SFC$;
import org.locationtech.geomesa.features.ScalaSimpleFeature;
import org.locationtech.geomesa.fs.data.FileSystemDataStore;
import org.locationtech.geomesa.fs.storage.core.iceberg.IcebergCatalog;
import org.locationtech.geomesa.fs.storage.core.iceberg.SimpleFeatureIcebergSchema;
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionSchemeFactory$;
import org.locationtech.geomesa.trino.datastore.testcontainers.GeoMesaTrinoContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.IcebergRestContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.SeaweedFsContainer;
import org.locationtech.geomesa.utils.geotools.FeatureUtils;
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.Network;
import org.testcontainers.trino.TrinoContainer;
import org.testcontainers.utility.MountableFile;

import java.io.Closeable;
import java.io.IOException;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * Tables whose default geometry (and the columns derived from it) are required, written through the file system
 * data store and read (and re-written) through Trino, alongside a table created the way it was before the
 * default geometry was required, i.e. with an optional geometry.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TrinoDataStoreRequiredGeometryTest {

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

    private static final String spec = "name:String,dtg:Date,*geom:Point:srid=4326,track:LineString:srid=4326";

    // the default geometry is required, the second geometry is optional
    private static final SimpleFeatureType sft =
            SimpleFeatureTypes.createType("required-geom", spec + ";geomesa.fs.scheme='daily,z2:bits=4'");

    // a table created with an optional default geometry
    private static final SimpleFeatureType optionalSft = SimpleFeatureTypes.createType("optional-geom", spec);

    private static final List<SimpleFeature> features = features(sft, false);
    // note: every third feature doesn't have a default geometry
    private static final List<SimpleFeature> optionalFeatures = features(optionalSft, true);

    private static String fsProps;

    private static List<SimpleFeature> features(SimpleFeatureType sft, boolean nulls) {
        return IntStream.range(0, 9).boxed().map(i -> {
            var sf = new ScalaSimpleFeature(sft, Integer.toString(i), null, null);
            sf.setAttribute(0, "test" + i);
            sf.setAttribute(1, "2017-06-0" + (5 + (i % 3)) + "T04:03:02.0001Z");
            if (!nulls || i % 3 != 0) {
                sf.setAttribute(2, "POINT(1" + i + " 1" + i + ")");
            }
            // every other feature doesn't have a second geometry
            if (i % 2 == 0) {
                sf.setAttribute(3, "LINESTRING(1" + i + " 1" + i + ", 1" + i + ".5 1" + i + ".5)");
            }
            return (SimpleFeature) sf;
        }).toList();
    }

    @BeforeAll
    public static void beforeAll() throws Exception {
        s3.start();
        iceberg.start();

        fsProps =
                String.join("\n",
                        "type=rest",
                        "uri=http://" + iceberg.getHost() + ":" + iceberg.getFirstMappedPort() + "/",
                        "iceberg.namespace=geomesa",
                        "fs.s3.region=us-east-1",
                        "fs.s3.endpoint=" + s3.getS3URL(),
                        "fs.s3.access-key-id=admin",
                        "fs.s3.secret-access-key=admin",
                        "fs.s3.force-path-style=true");

        var fsds = (FileSystemDataStore) DataStoreFinder.getDataStore(Map.of("fs.config.properties", fsProps));
        try {
            fsds.createSchema(sft);
            try (var writer = fsds.getFeatureWriterAppend(sft.getTypeName(), Transaction.AUTO_COMMIT)) {
                features.forEach(f -> FeatureUtils.write(writer, f, true));
            }
            createOptionalTable(fsds);
        } finally {
            fsds.dispose();
        }
        // note: re-load the data store, to pick up the table that was created outside of it
        var reloaded = DataStoreFinder.getDataStore(Map.of("fs.config.properties", fsProps));
        try {
            try (var writer = reloaded.getFeatureWriterAppend(optionalSft.getTypeName(), Transaction.AUTO_COMMIT)) {
                optionalFeatures.forEach(f -> FeatureUtils.write(writer, f, true));
            }
        } finally {
            reloaded.dispose();
        }

        trino.start();
    }

    /**
     * Creates a table the way that it was created before the default geometry was required, i.e. with an
     * optional geometry, bounding box and z-value
     *
     * @param fsds data store, used for the catalog configuration
     */
    @SuppressWarnings("deprecation")
    private static void createOptionalTable(FileSystemDataStore fsds) throws IOException {
        var props = new HashMap<String, String>();
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("file-format", "PARQUET");
        props.putAll(scala.collection.JavaConverters.mapAsJavaMap(fsds.storage(sft.getTypeName()).conf()));
        var catalog = CatalogUtil.buildIcebergCatalog("geomesa", props, null);
        try {
            var schema = SimpleFeatureIcebergSchema.create(optionalSft, false);
            var spec = PartitionSchemeFactory$.MODULE$.load(optionalSft, "daily").spec(PartitionSpec.builderFor(schema)).build();
            var tableProps = new HashMap<>(scala.collection.JavaConverters.mapAsJavaMap(IcebergCatalog.sftTableProperties(optionalSft)));
            tableProps.put(TableProperties.FORMAT_VERSION, "3");
            catalog.createTable(TableIdentifier.of(Namespace.of("geomesa"), "optional_geom"), schema, spec, null, tableProps);
        } finally {
            if (catalog instanceof Closeable c) {
                c.close();
            }
        }
    }

    @AfterAll
    public static void afterAll() {
        trino.stop();
        iceberg.stop();
        s3.stop();
    }

    private static DataStore trinoStore() throws IOException {
        var ds = DataStoreFinder.getDataStore(Map.of(
                TrinoDataStoreFactory.HOST.key, trino.getHost(),
                TrinoDataStoreFactory.PORT.key, trino.getFirstMappedPort(),
                TrinoDataStoreFactory.SCHEMA.key, "geomesa"));
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static DataStore fsStore() throws IOException {
        var ds = DataStoreFinder.getDataStore(Map.of("fs.config.properties", fsProps));
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static List<String> ids(DataStore ds, String typeName, String ecql) throws IOException, CQLException {
        var results = new ArrayList<String>();
        try (var reader = ds.getFeatureReader(new Query(typeName, ECQL.toFilter(ecql)), Transaction.AUTO_COMMIT)) {
            while (reader.hasNext()) {
                results.add(reader.next().getID());
            }
        }
        results.sort(String::compareTo);
        return results;
    }

    // a statement against the geomesa connector
    private static Statement statement() throws SQLException {
        return statement("spatial_iceberg");
    }

    private static Statement statement(String catalog) throws SQLException {
        var url = "jdbc:trino://" + trino.getHost() + ":" + trino.getFirstMappedPort() + "/" + catalog + "/geomesa?user=geomesa";
        return DriverManager.getConnection(url).createStatement();
    }

    private static Map<String, String> nullable(Statement st, String table) throws SQLException {
        var nullable = new HashMap<String, String>();
        var sql = "SELECT column_name, is_nullable FROM information_schema.columns " +
                "WHERE table_schema = 'geomesa' AND table_name = '" + table + "'";
        try (var rs = st.executeQuery(sql)) {
            while (rs.next()) {
                nullable.put(rs.getString(1), rs.getString(2));
            }
        }
        return nullable;
    }

    private static long count(Statement st, String sql) throws SQLException {
        try (var rs = st.executeQuery(sql)) {
            Assertions.assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    // verifies the results of queries against both tables, through a data store
    private static void verifyQueries(DataStore ds, List<String> extraIds) throws IOException, CQLException {
        var all = new ArrayList<>(features.stream().map(SimpleFeature::getID).toList());
        all.addAll(extraIds);
        all.sort(String::compareTo);
        Assertions.assertEquals(all, ids(ds, sft.getTypeName(), "INCLUDE"));
        // points are at (1i 1i)
        Assertions.assertEquals(List.of("2", "3", "4"), ids(ds, sft.getTypeName(), "bbox(geom, 11.5, 11.5, 14.5, 14.5)"));
        Assertions.assertEquals(List.of("3"),
                ids(ds, sft.getTypeName(), "bbox(geom, 11.5, 11.5, 14.5, 14.5) AND dtg DURING 2017-06-05T00:00:00.000Z/2017-06-06T00:00:00.000Z"));
        Assertions.assertEquals(List.of("2", "4"), ids(ds, sft.getTypeName(), "INTERSECTS(geom, POLYGON((11.5 11.5, 14.5 11.5, 14.5 14.5, 11.5 14.5, 11.5 11.5))) AND name <> 'test3'"));
        // only the even features have a second geometry
        Assertions.assertEquals(List.of("2", "4"), ids(ds, sft.getTypeName(), "bbox(track, 11.2, 11.2, 14.7, 14.7)"));
        Assertions.assertEquals(List.of("0", "2", "4", "6", "8"), ids(ds, sft.getTypeName(), "bbox(track, 0, 0, 30, 30)"));

        // the table with an optional geometry
        Assertions.assertEquals(optionalFeatures.stream().map(SimpleFeature::getID).sorted().toList(), ids(ds, optionalSft.getTypeName(), "INCLUDE"));
        Assertions.assertEquals(List.of("2", "4"), ids(ds, optionalSft.getTypeName(), "bbox(geom, 11.5, 11.5, 14.5, 14.5)"));
        Assertions.assertEquals(List.of("1", "2", "4", "5", "7", "8"), ids(ds, optionalSft.getTypeName(), "bbox(geom, 0, 0, 30, 30)"));
        Assertions.assertEquals(List.of("2", "4"), ids(ds, optionalSft.getTypeName(), "bbox(track, 11.2, 11.2, 14.7, 14.7)"));
    }

    @Test
    @Order(1)
    public void testNullability() throws SQLException {
        try (var st = statement()) {
            var required = nullable(st, "required_geom");
            for (var col : List.of("geom", "__geom_bbox__", "__geom_z2__")) {
                Assertions.assertEquals("NO", required.get(col), col + ": " + required);
            }
            for (var col : List.of("track", "__track_bbox__", "__track_xz2__", "name", "dtg")) {
                Assertions.assertEquals("YES", required.get(col), col + ": " + required);
            }
            var optional = nullable(st, "optional_geom");
            for (var col : List.of("geom", "__geom_bbox__", "__geom_z2__", "track", "__track_bbox__", "__track_xz2__")) {
                Assertions.assertEquals("YES", optional.get(col), col + ": " + optional);
            }
        }
    }

    @Test
    @Order(2)
    public void testQueries() throws IOException, CQLException {
        var ds = trinoStore();
        try {
            verifyQueries(ds, List.of());
            Assertions.assertEquals(features.size(), ds.getFeatureSource(sft.getTypeName()).getCount(Query.ALL));
            var bounds = ds.getFeatureSource(sft.getTypeName()).getBounds();
            Assertions.assertEquals(10d, bounds.getMinX(), 0.0001);
            Assertions.assertEquals(18d, bounds.getMaxX(), 0.0001);
        } finally {
            ds.dispose();
        }
        var fsds = fsStore();
        try {
            verifyQueries(fsds, List.of());
        } finally {
            fsds.dispose();
        }
    }

    @Test
    @Order(3)
    public void testSql() throws SQLException {
        var polygon = "ST_GeometryFromText('POLYGON((11.5 11.5, 14.5 11.5, 14.5 14.5, 11.5 14.5, 11.5 11.5))')";
        try (var st = statement()) {
            Assertions.assertEquals(features.size(), count(st, "SELECT count(*) FROM \"required_geom\""));
            Assertions.assertEquals(0, count(st, "SELECT count(*) FROM \"required_geom\" WHERE geom IS NULL"));
            Assertions.assertEquals(0, count(st, "SELECT count(*) FROM \"required_geom\" WHERE \"__geom_z2__\" IS NULL OR \"__geom_bbox__\" IS NULL"));
            Assertions.assertEquals(4, count(st, "SELECT count(*) FROM \"required_geom\" WHERE track IS NULL"));
            Assertions.assertEquals(4, count(st, "SELECT count(*) FROM \"required_geom\" WHERE \"__track_xz2__\" IS NULL AND \"__track_bbox__\" IS NULL"));
            Assertions.assertEquals(3, count(st, "SELECT count(*) FROM \"required_geom\" WHERE ST_Intersects(ST_GeomFromBinary(geom), " + polygon + ")"));
            Assertions.assertEquals(2, count(st, "SELECT count(*) FROM \"required_geom\" WHERE ST_Intersects(ST_GeomFromBinary(track), " + polygon + ")"));
            Assertions.assertEquals(3, count(st, "SELECT count(*) FROM \"required_geom\" WHERE \"__geom_bbox__\".xmin > 11.5 AND \"__geom_bbox__\".xmax < 14.5"));
            Assertions.assertEquals(3, count(st, "SELECT count(*) FROM \"optional_geom\" WHERE geom IS NULL"));
            Assertions.assertEquals(2, count(st, "SELECT count(*) FROM \"optional_geom\" WHERE ST_Intersects(ST_GeomFromBinary(geom), " + polygon + ")"));
            // joins between the two kinds of tables
            Assertions.assertEquals(6, count(st, "SELECT count(*) FROM \"required_geom\" r JOIN \"optional_geom\" o ON r.geom = o.geom"));
        }
    }

    @Test
    @Order(4)
    public void testTrinoWrites() throws SQLException, IOException, CQLException {
        // note: the geomesa connector doesn't support writes, so this uses the standard iceberg connector
        try (var st = statement("iceberg")) {
            var columns = "(\"__fid__\", name, dtg, geom, \"__geom_bbox__\", \"__geom_z2__\")";
            var dtg = "TIMESTAMP '2017-06-05 04:03:02.000 UTC'";
            var point = "ST_AsBinary(ST_Point(25, 25))";
            var bbox = "CAST(ROW(25, 25, 25, 25) AS ROW(xmin real, ymin real, xmax real, ymax real))";
            var z2 = "'" + Z2SFC$.MODULE$.hexEncode(25d, 25d) + "'";
            // rows without a default geometry, or without the columns derived from it, are rejected by trino
            for (var values : List.of(
                    "('trino-null', 'trino', " + dtg + ", NULL, NULL, NULL)",
                    "('trino-null', 'trino', " + dtg + ", " + point + ", NULL, " + z2 + ")",
                    "('trino-null', 'trino', " + dtg + ", " + point + ", " + bbox + ", NULL)")) {
                var e = Assertions.assertThrows(SQLException.class, () -> st.execute("INSERT INTO \"required_geom\" " + columns + " VALUES " + values));
                Assertions.assertTrue(e.getMessage().contains("NULL value not allowed for NOT NULL column"), e.getMessage());
            }
            Assertions.assertEquals(features.size(), count(st, "SELECT count(*) FROM \"required_geom\""));
            // rows with all the columns are accepted
            st.execute("INSERT INTO \"required_geom\" " + columns + " VALUES " +
                    "('trino-0', 'trino', " + dtg + ", " + point + ", " + bbox + ", " + z2 + ")");
            Assertions.assertEquals(features.size() + 1, count(st, "SELECT count(*) FROM \"required_geom\""));
            // the table with an optional geometry still accepts rows without one
            st.execute("INSERT INTO \"optional_geom\" " + columns + " VALUES ('trino-null', 'trino', " + dtg + ", NULL, NULL, NULL)");
            st.execute("DELETE FROM \"optional_geom\" WHERE \"__fid__\" = 'trino-null'");
            // re-write the data files through trino
            st.execute("ALTER TABLE \"required_geom\" EXECUTE optimize");
            st.execute("ALTER TABLE \"optional_geom\" EXECUTE optimize");
            Assertions.assertEquals(features.size() + 1, count(st, "SELECT count(*) FROM \"required_geom\""));
            var nullable = nullable(st, "required_geom");
            for (var col : List.of("geom", "__geom_bbox__", "__geom_z2__")) {
                Assertions.assertEquals("NO", nullable.get(col), col + ": " + nullable);
            }
        }
        // verify the files written by trino
        var ds = trinoStore();
        try {
            verifyQueries(ds, List.of("trino-0"));
            Assertions.assertEquals(List.of("trino-0"), ids(ds, sft.getTypeName(), "bbox(geom, 24, 24, 27, 27)"));
        } finally {
            ds.dispose();
        }
        var fsds = fsStore();
        try {
            verifyQueries(fsds, List.of("trino-0"));
            var schema = fsds.getSchema(sft.getTypeName());
            Assertions.assertFalse(schema.getGeometryDescriptor().isNillable());
            Assertions.assertTrue(fsds.getSchema(optionalSft.getTypeName()).getGeometryDescriptor().isNillable());
            // the file system store can still write to the table
            var feature = new ScalaSimpleFeature(schema, "fs-0", null, null);
            feature.setAttribute(0, "fs");
            feature.setAttribute(1, "2017-06-05T04:03:02.0001Z");
            feature.setAttribute(2, "POINT(26 26)");
            try (var writer = fsds.getFeatureWriterAppend(sft.getTypeName(), Transaction.AUTO_COMMIT)) {
                FeatureUtils.write(writer, feature, true);
                feature.setAttribute(2, null);
                feature.setId("fs-null");
                Assertions.assertThrows(IllegalArgumentException.class, () -> FeatureUtils.write(writer, feature, true));
            }
            verifyQueries(fsds, List.of("fs-0", "trino-0"));
            Assertions.assertEquals(List.of("fs-0", "trino-0"), ids(fsds, sft.getTypeName(), "bbox(geom, 24, 24, 27, 27)"));
        } finally {
            fsds.dispose();
        }
    }
}
