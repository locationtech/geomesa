/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.trino.datastore;

import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.AttributeDescriptor;
import org.geotools.api.feature.type.GeometryDescriptor;
import org.geotools.feature.AttributeTypeBuilder;
import org.geotools.feature.simple.SimpleFeatureTypeBuilder;
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.*;
import java.util.*;

import static org.locationtech.geomesa.trino.datastore.TrinoDataStore.escapeQuotes;

class TrinoSchemaDiscovery {

    private static final Logger LOG = LoggerFactory.getLogger(TrinoSchemaDiscovery.class);

    /** Iceberg table property holding the GeoMesa type name. */
    static final String SFT_NAME_PROPERTY = "geomesa.sft.name";

    /** User-data key on the discovered SimpleFeatureType holding the table's
     *  visibility column name (absent when the table has none). */
    static final String VIS_COLUMN_KEY = "trino.visibility.column";

    /** The per-row visibility column name — {@code __vis__} */
    static final String VIS_COLUMN = "__vis__";

    /** Prefix for Iceberg table properties describing a single column. */
    static final String COLUMN_PREFIX = "geomesa.col.";

    /**
     * Iceberg table property holding the full attribute spec for one column, written for every
     * column. Mirrors {@code IcebergCatalog.columnSpecProperty}, which is what writes it.
     *
     * @param column storage column name
     * @return property key
     */
    static String columnSpecProperty(String column) {
        return COLUMN_PREFIX + column + ".spec";
    }

    private final TrinoDataStore store;

    TrinoSchemaDiscovery(TrinoDataStore store) {
        this.store = store;
    }

    SimpleFeatureType discover(String typeName, String tableName) throws IOException {
        SimpleFeatureTypeBuilder tb = new SimpleFeatureTypeBuilder();
        tb.setName(typeName);
        tb.setNamespaceURI(store.getNamespaceURI());

        String visColumn = null;
        List<AttributeDescriptor> descriptors = new ArrayList<>();
        Map<String, String> sftProps = readSftProperties(tableName);
        List<Column> columns = new ArrayList<>();

        try (Connection conn = store.connect()) {
            DatabaseMetaData metaData = conn.getMetaData();
            try (ResultSet rs = metaData.getColumns(store.catalog(), store.trinoSchema(), tableName, null)) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    if (columnName != null) {
                        columns.add(new Column(columnName, rs.getInt("DATA_TYPE"), rs.getString("TYPE_NAME"),
                            rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls));
                    }
                }
            }
        } catch (SQLException e) {
            throw new IOException("Failed to discover schema for " + typeName, e);
        }

        Set<String> columnNames = new HashSet<>();
        columns.forEach(c -> columnNames.add(c.name()));
        boolean infer = store.inferSchema();
        // without a spec to say so, the first geometry and the first date are the defaults
        boolean inferredGeometry = false;

        for (Column column : columns) {
            if (VIS_COLUMN.equals(column.name())) {
                visColumn = column.name();
            } else if (!column.name().startsWith("__")) {
                // descriptor is a table property
                String spec = sftProps.get(columnSpecProperty(column.name()));
                if (spec != null) {
                    // the column determines whether the attribute is nillable, regardless of the spec -
                    // a NOT NULL column is a required field in the underlying iceberg table
                    try {
                        descriptors.add(SimpleFeatureTypes.createDescriptor(spec, column.nillable()));
                    } catch (Exception e) {
                        LOG.warn("Error parsing column spec as descriptor: {}", spec, e);
                    }
                } else if (infer) {
                    boolean geometry = isGeometry(column, columnNames);
                    AttributeDescriptor inferred =
                        inferDescriptor(column, geometry, geometry && !inferredGeometry);
                    inferredGeometry |= geometry;
                    descriptors.add(inferred);
                }
            }
        }

        descriptors.forEach(tb::add);
        descriptors.stream()
                .filter(d -> "true".equals(d.getUserData().get("default")) && d instanceof GeometryDescriptor)
                .findFirst()
                .ifPresent(d -> tb.setDefaultGeometry(d.getLocalName()));

        SimpleFeatureType sft = tb.buildFeatureType();
        if (visColumn != null) {
            sft.getUserData().put(VIS_COLUMN_KEY, visColumn);
        }
        String sftName = sftProps.get(SFT_NAME_PROPERTY);
        if (sftName != null && !sftName.isBlank()) {
            sft.getUserData().put(SFT_NAME_PROPERTY, sftName);
        }
        sftProps.forEach((k, v) -> {
            if (k.startsWith("geomesa.userdata.")) {
                sft.getUserData().put(k.substring("geomesa.userdata.".length()), v);
            }

        });
        return sft;
    }

    /** One column of a table, as the JDBC metadata reports it. */
    record Column(String name, int sqlType, String typeName, boolean nillable) {}

    /** Suffixes of the companion columns the spatial connector writes and prunes on. */
    private static final List<String> GEOMETRY_COMPANIONS = List.of("_bbox__", "_z2__", "_xz2__");

    /**
     * Whether a column with no spec holds a geometry: a binary column with a
     * {@code __<name>_bbox__}, {@code __<name>_z2__} or {@code __<name>_xz2__} companion, which is
     * how the spatial connector itself recognizes one. The value is WKB, as for a declared geometry.
     */
    static boolean isGeometry(Column column, Set<String> columnNames) {
        boolean binary = column.sqlType() == Types.BINARY || column.sqlType() == Types.VARBINARY
            || column.sqlType() == Types.LONGVARBINARY;
        return binary && GEOMETRY_COMPANIONS.stream().anyMatch(s -> columnNames.contains("__" + column.name() + s));
    }

    /**
     * The attribute of a column that has no spec, from its type. A geometry is a
     * {@code Geometry}: its subtype is not recorded anywhere but in a spec. The first geometry of
     * a table is its default geometry.
     */
    static AttributeDescriptor inferDescriptor(Column column, boolean geometry, boolean defaultGeometry) {
        AttributeDescriptor descriptor =
            TrinoTypeMapper.toDescriptor(column.name(), column.sqlType(), column.typeName(), geometry, null, 4326);
        if (!column.nillable()) {
            // a NOT NULL column is a required field, as it is for a column with a spec
            Map<Object, Object> userData = new HashMap<>(descriptor.getUserData());
            AttributeTypeBuilder b = new AttributeTypeBuilder();
            b.init(descriptor);
            b.setNillable(false);
            b.setMinOccurs(1);
            descriptor = descriptor instanceof GeometryDescriptor
                ? b.buildDescriptor(column.name(), b.buildGeometryType())
                : b.buildDescriptor(column.name());
            descriptor.getUserData().putAll(userData);
        }
        if (defaultGeometry) {
            descriptor.getUserData().put("default", "true");
        }
        return descriptor;
    }

    /** Reads the {@code geomesa.*} properties - the type name, its user data, and a spec per
     *  column - from the Iceberg {@code <table>$properties} metadata table in one query; empty
     *  when the table carries none or doesn't expose {@code $properties}. Non-fatal, but a table
     *  with no column specs discovers no attributes, there being nothing else to read them from. */
    private Map<String, String> readSftProperties(String tableName) {
        String sql = String.format(
            "SELECT key, value FROM %s.%s.%s",
            escapeQuotes(store.catalog()),
            escapeQuotes(store.trinoSchema()),
            escapeQuotes(tableName + "$properties")
        );
        Map<String, String> props = new HashMap<>();
        try (Connection conn = store.connect();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                props.put(rs.getString(1), rs.getString(2));
            }
        } catch (SQLException e) {
            LOG.debug("No readable $properties for '{}' (no SFT metadata): {}",
                tableName, e.getMessage());
        }
        return props;
    }

}
