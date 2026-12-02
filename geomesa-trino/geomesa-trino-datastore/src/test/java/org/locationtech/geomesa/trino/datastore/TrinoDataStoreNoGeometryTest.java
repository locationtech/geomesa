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
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.GeometryDescriptor;
import org.geotools.api.filter.sort.SortBy;
import org.geotools.api.filter.sort.SortOrder;
import org.geotools.factory.CommonFactoryFinder;
import org.geotools.filter.text.cql2.CQLException;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.locationtech.geomesa.features.ScalaSimpleFeature;
import org.locationtech.geomesa.trino.datastore.testcontainers.GeoMesaTrinoContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.IcebergRestContainer;
import org.locationtech.geomesa.trino.datastore.testcontainers.SeaweedFsContainer;
import org.locationtech.geomesa.utils.geotools.FeatureUtils;
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.Network;
import org.testcontainers.trino.TrinoContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * Feature types that don't have a geometry, written through the file system data store and read through Trino
 */
public class TrinoDataStoreNoGeometryTest {

    public static final Network network = Network.newNetwork();

    @SuppressWarnings("resource")
    public static final TrinoContainer trino =
            new GeoMesaTrinoContainer()
                    .withGeoMesaPlugin()
                    .withNetwork(network)
                    .withNetworkAliases("trino")
                    .withFileSystemBind(MountableFile.forClasspathResource("docker/trino/spatial_iceberg.properties").getResolvedPath(),
                            "/etc/trino/catalog/spatial_iceberg.properties",
                            BindMode.READ_ONLY);

    public static final SeaweedFsContainer s3 =
            new SeaweedFsContainer("admin", "admin")
                    .withNetwork(network)
                    .withNetworkAliases("seaweed");

    public static final IcebergRestContainer iceberg =
            new IcebergRestContainer("admin", "admin")
                    .withNetwork(network)
                    .withNetworkAliases("rest-catalog");

    // no geometry at all, partitioned by date
    private static final SimpleFeatureType sft =
            SimpleFeatureTypes.createType("no-geom", "name:String,age:Int,dtg:Date;geomesa.fs.scheme='daily'");

    private static final List<SimpleFeature> features = IntStream.range(0, 10).boxed().map(i -> {
        var sf = new ScalaSimpleFeature(sft, Integer.toString(i), null, null);
        sf.setAttribute(0, "test" + i);
        sf.setAttribute(1, 100 + i);
        sf.setAttribute(2, "2017-06-0" + (5 + (i % 3)) + "T04:03:02.0001Z");
        return (SimpleFeature) sf;
    }).toList();

    // a table with a geometry, in the same schema, to verify that the two kinds of tables work side-by-side
    private static final SimpleFeatureType geomSft =
            SimpleFeatureTypes.createType("with-geom", "name:String,dtg:Date,*geom:Point:srid=4326;geomesa.fs.scheme='daily,z2:bits=4'");

    private static final List<SimpleFeature> geomFeatures = IntStream.range(0, 3).boxed().map(i -> {
        var sf = new ScalaSimpleFeature(geomSft, Integer.toString(i), null, null);
        sf.setAttribute(0, "geom" + i);
        sf.setAttribute(1, "2017-06-05T04:03:02.0001Z");
        sf.setAttribute(2, "POINT(10 10." + i + ")");
        return (SimpleFeature) sf;
    }).toList();

    @BeforeAll
    public static void beforeAll() throws Exception {
        s3.start();
        iceberg.start();

        var fsProps =
                String.join("\n",
                        "type=rest",
                        "uri=http://" + iceberg.getHost() + ":" + iceberg.getFirstMappedPort() + "/",
                        "iceberg.namespace=geomesa",
                        "fs.s3.region=us-east-1",
                        "fs.s3.endpoint=" + s3.getS3URL(),
                        "fs.s3.access-key-id=admin",
                        "fs.s3.secret-access-key=admin",
                        "fs.s3.force-path-style=true");

        var fsds = DataStoreFinder.getDataStore(Map.of("fs.config.properties", fsProps));
        try {
            fsds.createSchema(sft);
            try (var writer = fsds.getFeatureWriterAppend(sft.getTypeName(), Transaction.AUTO_COMMIT)) {
                features.forEach(f -> FeatureUtils.write(writer, f, true));
            }
            fsds.createSchema(geomSft);
            try (var writer = fsds.getFeatureWriterAppend(geomSft.getTypeName(), Transaction.AUTO_COMMIT)) {
                geomFeatures.forEach(f -> FeatureUtils.write(writer, f, true));
            }
        } finally {
            fsds.dispose();
        }

        trino.start();
    }

    @AfterAll
    public static void afterAll() {
        trino.stop();
        iceberg.stop();
        s3.stop();
    }

    private static DataStore dataStore() throws IOException {
        var ds = DataStoreFinder.getDataStore(Map.of(
                TrinoDataStoreFactory.HOST.key, trino.getHost(),
                TrinoDataStoreFactory.PORT.key, trino.getFirstMappedPort(),
                TrinoDataStoreFactory.SCHEMA.key, "geomesa"));
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static List<SimpleFeature> read(DataStore ds, Query query) throws IOException {
        var results = new ArrayList<SimpleFeature>();
        try (var reader = ds.getFeatureReader(query, Transaction.AUTO_COMMIT)) {
            while (reader.hasNext()) {
                results.add(reader.next());
            }
        }
        return results;
    }

    private static List<String> ids(DataStore ds, String ecql) throws IOException, CQLException {
        return read(ds, new Query(sft.getTypeName(), ECQL.toFilter(ecql))).stream().map(SimpleFeature::getID).sorted().toList();
    }

    @Test
    public void testSchema() throws IOException {
        var ds = dataStore();
        try {
            Assertions.assertTrue(Arrays.asList(ds.getTypeNames()).contains(sft.getTypeName()));
            var schema = ds.getSchema(sft.getTypeName());
            Assertions.assertNotNull(schema);
            Assertions.assertNull(schema.getGeometryDescriptor());
            Assertions.assertEquals(
                    List.of("name", "age", "dtg"),
                    schema.getAttributeDescriptors().stream().map(d -> d.getLocalName()).toList());
            Assertions.assertTrue(schema.getAttributeDescriptors().stream().noneMatch(d -> d instanceof GeometryDescriptor));
            Assertions.assertEquals(String.class, schema.getDescriptor("name").getType().getBinding());
            Assertions.assertEquals(Integer.class, schema.getDescriptor("age").getType().getBinding());
            Assertions.assertEquals(java.util.Date.class, schema.getDescriptor("dtg").getType().getBinding());
            // the table with a geometry is unaffected
            var withGeom = ds.getSchema(geomSft.getTypeName());
            Assertions.assertNotNull(withGeom.getGeometryDescriptor());
            Assertions.assertEquals("geom", withGeom.getGeometryDescriptor().getLocalName());
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testReadCountAndBounds() throws IOException {
        var ds = dataStore();
        try {
            var fs = ds.getFeatureSource(sft.getTypeName());
            Assertions.assertEquals(features.size(), fs.getCount(Query.ALL));
            // there aren't any bounds without a geometry
            var bounds = fs.getBounds();
            Assertions.assertTrue(bounds == null || bounds.isNull() || bounds.isEmpty(), "Expected no bounds but got " + bounds);

            var results = read(ds, new Query(sft.getTypeName()));
            results.sort(Comparator.comparing(SimpleFeature::getID));
            Assertions.assertEquals(features.size(), results.size());
            for (var i = 0; i < features.size(); i++) {
                Assertions.assertTrue(ScalaSimpleFeature.equalIdAndAttributes(features.get(i), results.get(i)),
                        "Expected " + features.get(i) + " but got " + results.get(i));
            }

            // through a feature collection, as geoserver does
            var collection = fs.getFeatures(new Query(sft.getTypeName()));
            Assertions.assertEquals(features.size(), collection.size());
            var collected = new ArrayList<String>();
            try (var iter = collection.features()) {
                while (iter.hasNext()) {
                    collected.add(iter.next().getID());
                }
            }
            Assertions.assertEquals(features.size(), collected.size());
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testFilters() throws IOException, CQLException {
        var ds = dataStore();
        try {
            var all = features.stream().map(SimpleFeature::getID).sorted().toList();
            Assertions.assertEquals(all, ids(ds, "INCLUDE"));
            Assertions.assertEquals(List.of("3"), ids(ds, "name = 'test3'"));
            Assertions.assertEquals(List.of("7", "8", "9"), ids(ds, "age > 106"));
            Assertions.assertEquals(List.of("1", "2"), ids(ds, "name IN ('test1', 'test2')"));
            // dates are 2017-06-05 (0, 3, 6, 9), 06-06 (1, 4, 7) and 06-07 (2, 5, 8)
            Assertions.assertEquals(List.of("1", "4", "7"), ids(ds, "dtg DURING 2017-06-06T00:00:00.000Z/2017-06-07T00:00:00.000Z"));
            Assertions.assertEquals(List.of("2", "5", "8"), ids(ds, "dtg > '2017-06-07T00:00:00.000Z'"));
            Assertions.assertEquals(List.of("4", "7"), ids(ds, "dtg DURING 2017-06-06T00:00:00.000Z/2017-06-07T00:00:00.000Z AND age > 101"));
            Assertions.assertEquals(List.of("0", "3"), ids(ds, "IN ('0', '3')"));
            Assertions.assertEquals(List.of(), ids(ds, "name = 'missing'"));

            var fs = ds.getFeatureSource(sft.getTypeName());
            Assertions.assertEquals(3, fs.getCount(new Query(sft.getTypeName(), ECQL.toFilter("age > 106"))));
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testTransformsSortAndLimit() throws IOException, CQLException {
        var ds = dataStore();
        try {
            var transformed = read(ds, new Query(sft.getTypeName(), ECQL.toFilter("age < 103"), "name", "dtg"));
            transformed.sort(Comparator.comparing(SimpleFeature::getID));
            Assertions.assertEquals(3, transformed.size());
            for (var i = 0; i < transformed.size(); i++) {
                Assertions.assertEquals(2, transformed.get(i).getAttributeCount());
                Assertions.assertEquals(features.get(i).getAttribute("name"), transformed.get(i).getAttribute("name"));
                Assertions.assertEquals(features.get(i).getAttribute("dtg"), transformed.get(i).getAttribute("dtg"));
            }

            var sorted = new Query(sft.getTypeName());
            sorted.setSortBy(CommonFactoryFinder.getFilterFactory().sort("age", SortOrder.DESCENDING));
            sorted.setMaxFeatures(4);
            Assertions.assertEquals(
                    List.of("9", "8", "7", "6"),
                    read(ds, sorted).stream().map(SimpleFeature::getID).toList());

            var natural = new Query(sft.getTypeName());
            natural.setSortBy(SortBy.NATURAL_ORDER);
            natural.setMaxFeatures(2);
            Assertions.assertEquals(2, read(ds, natural).size());
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testSpatialFiltersAreRejected() throws IOException, CQLException {
        var ds = dataStore();
        try {
            // a spatial filter can't be evaluated, as there's no geometry - the query must fail with an error that
            // names the column, and not be ignored or return an empty result
            for (var ecql : List.of(
                    "bbox(geom, 5, 5, 15, 15)",
                    "INTERSECTS(geom, POLYGON((5 5, 15 5, 15 15, 5 15, 5 5)))",
                    "dtg > '2017-06-06T00:00:00.000Z' AND bbox(geom, 5, 5, 15, 15)",
                    "DWITHIN(geom, POINT(10 10), 1000, meters)")) {
                var query = new Query(sft.getTypeName(), ECQL.toFilter(ecql));
                var e = Assertions.assertThrows(Exception.class, () -> read(ds, query), ecql);
                Assertions.assertFalse(messages(e).contains("NullPointerException"), ecql + ": " + messages(e));
                Assertions.assertTrue(messages(e).contains("Column 'geom' cannot be resolved"), ecql + ": " + messages(e));
            }
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testSql() throws SQLException {
        // the connector itself, without the data store
        var url = "jdbc:trino://" + trino.getHost() + ":" + trino.getFirstMappedPort() + "/spatial_iceberg/geomesa?user=geomesa";
        try (var cx = DriverManager.getConnection(url); var st = cx.createStatement()) {
            try (var rs = st.executeQuery("SELECT count(*) FROM \"no_geom\"")) {
                Assertions.assertTrue(rs.next());
                Assertions.assertEquals(features.size(), rs.getInt(1));
            }
            try (var rs = st.executeQuery("SELECT name FROM \"no_geom\" WHERE age > 106 ORDER BY name")) {
                var names = new ArrayList<String>();
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
                Assertions.assertEquals(List.of("test7", "test8", "test9"), names);
            }
            // there aren't any geometry columns, or their companion columns
            try (var rs = st.executeQuery("SHOW COLUMNS FROM \"no_geom\"")) {
                var columns = new ArrayList<String>();
                while (rs.next()) {
                    columns.add(rs.getString(1));
                }
                Assertions.assertTrue(columns.containsAll(List.of("name", "age", "dtg")), columns.toString());
                Assertions.assertTrue(columns.stream().noneMatch(c -> c.contains("bbox") || c.contains("z2")), columns.toString());
            }
            // joins between tables with and without a geometry
            try (var rs = st.executeQuery(
                    "SELECT count(*) FROM \"no_geom\" n JOIN \"with_geom\" g ON g.dtg = n.dtg " +
                    "WHERE ST_Intersects(ST_GeomFromBinary(g.geom), ST_GeometryFromText('POLYGON((5 5, 15 5, 15 15, 5 15, 5 5))'))")) {
                Assertions.assertTrue(rs.next());
                // 4 rows on 2017-06-05 without a geometry * 3 rows with one
                Assertions.assertEquals(12, rs.getInt(1));
            }
        }
    }

    private static String messages(Throwable e) {
        var sb = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            sb.append(t.getClass().getSimpleName()).append(": ").append(t.getMessage()).append(" <- ");
        }
        return sb.toString();
    }
}
