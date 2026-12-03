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
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.locationtech.geomesa.curve.Z2SFC$;
import org.locationtech.geomesa.features.ScalaSimpleFeature;
import org.locationtech.geomesa.fs.data.FileSystemDataStore;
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
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Non-nillable attributes, which are written as required columns through the file system data store, and
 * read as 'not null' columns through Trino
 */
public class TrinoDataStoreNotNullTest {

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

    private static final String structuralType =
            "{\"type\":\"record\",\"name\":\"properties\",\"fields\":[{\"name\":\"count\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"}]}";

    private static final String attributes =
            "name:String:nillable=false,age:Int,tags:List[String]:nillable=false," +
                    "json:String:json=true:json-schema='" + structuralType + "':nillable=false," +
                    "dtg:Date:nillable=false,*geom:Point:srid=4326:nillable=false";

    private static final SimpleFeatureType sft =
            SimpleFeatureTypes.createType("not-null", attributes + ";geomesa.fs.scheme='daily,z2:bits=4'");

    // the same attributes, but the constraints are changed after the schema is created
    private static final SimpleFeatureType updatedSft =
            SimpleFeatureTypes.createType("not-null-updated", attributes + ";geomesa.fs.scheme='daily,z2:bits=4'");

    // a simpler schema, that is written to through trino
    private static final SimpleFeatureType writesSft =
            SimpleFeatureTypes.createType("not-null-writes",
                    "name:String:nillable=false,age:Int,dtg:Date:nillable=false,*geom:Point:srid=4326:nillable=false;" +
                            "geomesa.fs.scheme='daily,z2:bits=4'");

    private static final List<String> required = List.of("name", "tags", "json", "dtg", "geom");

    private static String fsProps;

    private static List<SimpleFeature> features(SimpleFeatureType sft) {
        return IntStream.range(0, 10).boxed().map(i -> {
            var sf = new ScalaSimpleFeature(sft, Integer.toString(i), null, null);
            sf.setAttribute("name", "name" + i);
            // note: nillable attributes can still be null
            sf.setAttribute("age", i % 2 == 0 ? null : i);
            sf.setAttribute("tags", List.of("tag" + i));
            sf.setAttribute("json", "{\"count\":" + i + ",\"name\":\"" + i + "name\"}");
            sf.setAttribute("dtg", "2017-06-0" + (5 + (i % 3)) + "T04:03:02.0001Z");
            sf.setAttribute("geom", "POINT(10 10." + i + ")");
            return (SimpleFeature) sf;
        }).toList();
    }

    // a feature for the schema that is written to through trino
    private static SimpleFeature writeFeature(SimpleFeatureType sft, String id, String name, String geom) {
        var sf = new ScalaSimpleFeature(sft, id, null, null);
        sf.setAttribute("name", name);
        sf.setAttribute("age", 1);
        sf.setAttribute("dtg", "2017-06-05T04:03:02.0001Z");
        sf.setAttribute("geom", geom);
        return sf;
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

        var fsds = fsStore();
        try {
            fsds.createSchema(writesSft);
            try (var writer = fsds.getFeatureWriterAppend(writesSft.getTypeName(), Transaction.AUTO_COMMIT)) {
                for (int i = 0; i < 3; i++) {
                    FeatureUtils.write(writer, writeFeature(writesSft, Integer.toString(i), "name" + i, "POINT(10 10." + i + ")"), true);
                }
            }
            for (var sft : List.of(sft, updatedSft)) {
                fsds.createSchema(sft);
                try (var writer = fsds.getFeatureWriterAppend(sft.getTypeName(), Transaction.AUTO_COMMIT)) {
                    features(sft).forEach(f -> FeatureUtils.write(writer, f, true));
                }
                // nulls are rejected for non-nillable attributes
                for (var name : required) {
                    var invalid = ScalaSimpleFeature.copy(features(sft).get(0));
                    invalid.setId("invalid");
                    invalid.setAttribute(name, null);
                    Assertions.assertThrows(Exception.class, () -> {
                        try (var writer = fsds.getFeatureWriterAppend(sft.getTypeName(), Transaction.AUTO_COMMIT)) {
                            FeatureUtils.write(writer, invalid, true);
                        }
                    }, name);
                }
            }
            // make required attributes nillable - a nillable attribute can't be made required
            Assertions.assertThrows(UnsupportedOperationException.class, () ->
                    fsds.update(updatedSft.getTypeName()).columns().update(SimpleFeatureTypes.createDescriptor("age:Int:nillable=false")));
            fsds.update(updatedSft.getTypeName())
                    .columns().update(SimpleFeatureTypes.createDescriptor("name:String"))
                    .columns().update(SimpleFeatureTypes.createDescriptor("*geom:Point:srid=4326"))
                    .apply();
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

    private static FileSystemDataStore fsStore() throws IOException {
        var ds = (FileSystemDataStore) DataStoreFinder.getDataStore(Map.of("fs.config.properties", fsProps));
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static long count(Statement st, String sql) throws SQLException {
        try (var rs = st.executeQuery(sql)) {
            Assertions.assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private static DataStore dataStore() throws IOException {
        var ds = DataStoreFinder.getDataStore(Map.of(
                TrinoDataStoreFactory.HOST.key, trino.getHost(),
                TrinoDataStoreFactory.PORT.key, trino.getFirstMappedPort(),
                TrinoDataStoreFactory.SCHEMA.key, "geomesa"));
        Assertions.assertNotNull(ds);
        return ds;
    }

    private static List<String> ids(DataStore ds, String typeName, String ecql) throws Exception {
        var results = new ArrayList<String>();
        try (var reader = ds.getFeatureReader(new Query(typeName, ECQL.toFilter(ecql)), Transaction.AUTO_COMMIT)) {
            while (reader.hasNext()) {
                results.add(reader.next().getID());
            }
        }
        return results.stream().sorted().toList();
    }

    private static Map<String, Boolean> nillable(SimpleFeatureType sft) {
        var result = new LinkedHashMap<String, Boolean>();
        sft.getAttributeDescriptors().forEach(d -> result.put(d.getLocalName(), d.isNillable()));
        return result;
    }

    // whether each column is nullable, according to trino
    private static Map<String, Boolean> columns(String table) throws Exception {
        var url = "jdbc:trino://" + trino.getHost() + ":" + trino.getFirstMappedPort() + "/spatial_iceberg/geomesa?user=geomesa";
        var result = new LinkedHashMap<String, Boolean>();
        try (var cx = DriverManager.getConnection(url); var st = cx.createStatement()) {
            var sql = "SELECT column_name, is_nullable FROM information_schema.columns " +
                    "WHERE table_schema = 'geomesa' AND table_name = '" + table + "' ORDER BY ordinal_position";
            try (var rs = st.executeQuery(sql)) {
                while (rs.next()) {
                    result.put(rs.getString(1), "YES".equalsIgnoreCase(rs.getString(2)));
                }
            }
        }
        return result;
    }

    private static Map<String, Boolean> expected(List<String> required) {
        var result = new LinkedHashMap<String, Boolean>();
        sft.getAttributeDescriptors().forEach(d -> result.put(d.getLocalName(), !required.contains(d.getLocalName())));
        return result;
    }

    @Test
    public void testSchema() throws Exception {
        var ds = dataStore();
        try {
            var schema = ds.getSchema(sft.getTypeName());
            Assertions.assertNotNull(schema);
            Assertions.assertEquals(expected(required), nillable(schema));
            for (var name : required) {
                Assertions.assertEquals(1, schema.getDescriptor(name).getMinOccurs(), name);
            }
            Assertions.assertEquals(0, schema.getDescriptor("age").getMinOccurs());
            Assertions.assertEquals("geom", schema.getGeometryDescriptor().getLocalName());
            // the attribute types aren't affected by the constraints
            Assertions.assertEquals(
                    sft.getAttributeDescriptors().stream().map(d -> d.getType().getBinding()).collect(Collectors.toList()),
                    schema.getAttributeDescriptors().stream().map(d -> d.getType().getBinding()).collect(Collectors.toList()));
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testUpdatedSchema() throws Exception {
        var ds = dataStore();
        try {
            var schema = ds.getSchema(updatedSft.getTypeName());
            Assertions.assertNotNull(schema);
            Assertions.assertEquals(expected(List.of("tags", "json", "dtg")), nillable(schema));
            Assertions.assertEquals("geom", schema.getGeometryDescriptor().getLocalName());
            // the data written with required columns is still readable
            Assertions.assertEquals(
                    IntStream.range(0, 10).boxed().map(String::valueOf).toList(),
                    ids(ds, updatedSft.getTypeName(), "INCLUDE"));
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testColumns() throws Exception {
        var columns = columns("not_null");
        for (var entry : expected(required).entrySet()) {
            Assertions.assertEquals(entry.getValue(), columns.get(entry.getKey()), entry.getKey());
        }
        Assertions.assertEquals(false, columns.get("__fid__"));
        // the derived geometry columns match the geometry column
        Assertions.assertEquals(false, columns.get("__geom_bbox__"));
        Assertions.assertEquals(false, columns.get("__geom_z2__"));

        var updated = columns("not_null_updated");
        for (var entry : expected(List.of("tags", "json", "dtg")).entrySet()) {
            Assertions.assertEquals(entry.getValue(), updated.get(entry.getKey()), entry.getKey());
        }
        Assertions.assertEquals(true, updated.get("__geom_bbox__"));
        Assertions.assertEquals(true, updated.get("__geom_z2__"));
    }

    @Test
    public void testQueries() throws Exception {
        var ds = dataStore();
        try {
            var all = IntStream.range(0, 10).boxed().map(String::valueOf).toList();
            Assertions.assertEquals(all, ids(ds, sft.getTypeName(), "INCLUDE"));
            Assertions.assertEquals(10, ds.getFeatureSource(sft.getTypeName()).getCount(Query.ALL));
            for (var name : List.of("name", "dtg", "geom")) {
                Assertions.assertEquals(List.of(), ids(ds, sft.getTypeName(), name + " IS NULL"), name);
                Assertions.assertEquals(all, ids(ds, sft.getTypeName(), name + " IS NOT NULL"), name);
            }
            Assertions.assertEquals(List.of("0", "2", "4", "6", "8"), ids(ds, sft.getTypeName(), "age IS NULL"));
            Assertions.assertEquals(List.of("3"), ids(ds, sft.getTypeName(), "name = 'name3'"));
            Assertions.assertEquals(List.of("5", "7", "9"), ids(ds, sft.getTypeName(), "age > 4"));
            Assertions.assertEquals(List.of("0", "1", "2"), ids(ds, sft.getTypeName(), "bbox(geom,9.9,9.9,10.1,10.25)"));
            Assertions.assertEquals(
                    List.of("1", "4", "7"),
                    ids(ds, sft.getTypeName(), "dtg DURING 2017-06-06T00:00:00.000Z/2017-06-07T00:00:00.000Z"));

            try (var reader = ds.getFeatureReader(new Query(sft.getTypeName(), ECQL.toFilter("IN('3')")), Transaction.AUTO_COMMIT)) {
                Assertions.assertTrue(reader.hasNext());
                var feature = reader.next();
                Assertions.assertFalse(reader.hasNext());
                var expected = features(sft).get(3);
                for (var name : List.of("name", "age", "tags", "dtg", "geom")) {
                    Assertions.assertEquals(expected.getAttribute(name), feature.getAttribute(name), name);
                }
                Assertions.assertNotNull(feature.getAttribute("json"));
            }
        } finally {
            ds.dispose();
        }
    }

    @Test
    public void testTrinoWrites() throws Exception {
        var table = "\"not_null_writes\"";
        // note: the geomesa connector doesn't support writes, so this uses the standard iceberg connector
        var url = "jdbc:trino://" + trino.getHost() + ":" + trino.getFirstMappedPort() + "/iceberg/geomesa?user=geomesa";
        try (var cx = DriverManager.getConnection(url); var st = cx.createStatement()) {
            var columns = List.of("__fid__", "name", "dtg", "geom", "__geom_bbox__", "__geom_z2__");
            var values = List.of(
                    "'trino-0'",
                    "'trino'",
                    "TIMESTAMP '2017-06-05 04:03:02.000 UTC'",
                    "ST_AsBinary(ST_Point(25, 25))",
                    "CAST(ROW(25, 25, 25, 25) AS ROW(xmin real, ymin real, xmax real, ymax real))",
                    "'" + Z2SFC$.MODULE$.hexEncode(25d, 25d) + "'");
            var insert =
                    "INSERT INTO " + table + " " +
                            columns.stream().map(c -> "\"" + c + "\"").collect(Collectors.joining(", ", "(", ")")) + " VALUES ";
            // rows without a required attribute, or without the columns derived from a required geometry, are rejected by trino
            for (int i = 0; i < columns.size(); i++) {
                var invalid = new ArrayList<>(values);
                invalid.set(i, "NULL");
                var e = Assertions.assertThrows(SQLException.class, () -> st.execute(insert + "(" + String.join(", ", invalid) + ")"));
                Assertions.assertTrue(e.getMessage().contains("NULL value not allowed for NOT NULL column: " + columns.get(i)), e.getMessage());
            }
            Assertions.assertEquals(3, count(st, "SELECT count(*) FROM " + table));
            // rows with all the required columns are accepted - note that 'age' is nillable, and isn't set
            st.execute(insert + "(" + String.join(", ", values) + ")");
            Assertions.assertEquals(4, count(st, "SELECT count(*) FROM " + table));
            // re-write the data files through trino
            st.execute("ALTER TABLE " + table + " EXECUTE optimize");
            Assertions.assertEquals(4, count(st, "SELECT count(*) FROM " + table));
            Assertions.assertEquals(1, count(st, "SELECT count(*) FROM " + table + " WHERE age IS NULL"));
        }
        // the constraints are retained
        var nullable = columns("not_null_writes");
        for (var col : List.of("__fid__", "name", "dtg", "geom", "__geom_bbox__", "__geom_z2__")) {
            Assertions.assertEquals(false, nullable.get(col), col);
        }
        Assertions.assertEquals(true, nullable.get("age"));

        // verify the files written by trino
        var ds = dataStore();
        try {
            Assertions.assertEquals(List.of("0", "1", "2", "trino-0"), ids(ds, writesSft.getTypeName(), "INCLUDE"));
            Assertions.assertEquals(List.of("trino-0"), ids(ds, writesSft.getTypeName(), "bbox(geom, 24, 24, 27, 27)"));
        } finally {
            ds.dispose();
        }
        var fsds = fsStore();
        try {
            var schema = fsds.getSchema(writesSft.getTypeName());
            Assertions.assertEquals(Map.of("name", false, "age", true, "dtg", false, "geom", false), nillable(schema));
            Assertions.assertEquals(List.of("0", "1", "2", "trino-0"), ids(fsds, writesSft.getTypeName(), "INCLUDE"));
            // the file system store can still write to the table
            try (var writer = fsds.getFeatureWriterAppend(writesSft.getTypeName(), Transaction.AUTO_COMMIT)) {
                FeatureUtils.write(writer, writeFeature(schema, "fs-0", "fs", "POINT(26 26)"), true);
                var invalid = writeFeature(schema, "fs-null", "fs", null);
                Assertions.assertThrows(IllegalArgumentException.class, () -> FeatureUtils.write(writer, invalid, true));
            }
            Assertions.assertEquals(List.of("0", "1", "2", "fs-0", "trino-0"), ids(fsds, writesSft.getTypeName(), "INCLUDE"));
            Assertions.assertEquals(List.of("fs-0", "trino-0"), ids(fsds, writesSft.getTypeName(), "bbox(geom, 24, 24, 27, 27)"));
        } finally {
            fsds.dispose();
        }
    }
}
