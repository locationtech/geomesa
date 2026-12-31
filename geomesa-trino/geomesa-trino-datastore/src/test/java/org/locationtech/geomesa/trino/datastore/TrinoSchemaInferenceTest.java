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
import org.geotools.feature.simple.SimpleFeatureTypeBuilder;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.Test;
import org.locationtech.geomesa.trino.datastore.TrinoSchemaDiscovery.Column;
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes;
import org.locationtech.jts.geom.Geometry;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.locationtech.geomesa.trino.datastore.TrinoFeatureSource.ClientSideFiltering.NONE;

/**
 * A schema inferred from a table's columns pushes the same predicates to Trino as one declared by
 * column specs: the connector prunes on the SQL it is given, not on the table's properties.
 */
class TrinoSchemaInferenceTest {

    // the columns of a table as the JDBC metadata reports them: a point with its companions, a date,
    // scalars, an array of scalars and nested data
    private static final List<Column> COLUMNS = List.of(
        new Column("__fid__", Types.VARCHAR, "varchar", false),
        new Column("__vis__", Types.VARCHAR, "varchar", true),
        new Column("track_id", Types.VARCHAR, "varchar", true),
        new Column("dtg", Types.TIMESTAMP_WITH_TIMEZONE, "timestamp(6) with time zone", false),
        new Column("geom", Types.VARBINARY, "varbinary", true),
        new Column("__geom_bbox__", Types.JAVA_OBJECT, "row(xmin real, ymin real, xmax real, ymax real)", true),
        new Column("__geom_z2__", Types.VARCHAR, "varchar", true),
        new Column("payload", Types.VARBINARY, "varbinary", true),
        new Column("speed", Types.DOUBLE, "double", true),
        new Column("count", Types.BIGINT, "bigint", true),
        new Column("tags", Types.ARRAY, "array(varchar)", true),
        new Column("identifiers", Types.ARRAY, "array(row(realm varchar, selector varchar))", true));

    private static final SimpleFeatureType DECLARED = SimpleFeatureTypes.createType("declared",
        "track_id:String,dtg:Date,*geom:Point:srid=4326,payload:Bytes,speed:Double,count:Long,tags:List[String]");

    private static SimpleFeatureType inferred() {
        Set<String> names = new HashSet<>();
        COLUMNS.forEach(c -> names.add(c.name()));
        List<AttributeDescriptor> descriptors = new ArrayList<>();
        boolean seenGeometry = false;
        for (Column column : COLUMNS) {
            if (column.name().startsWith("__")) {
                continue;
            }
            boolean geometry = TrinoSchemaDiscovery.isGeometry(column, names);
            descriptors.add(TrinoSchemaDiscovery.inferDescriptor(column, geometry, geometry && !seenGeometry));
            seenGeometry |= geometry;
        }
        SimpleFeatureTypeBuilder tb = new SimpleFeatureTypeBuilder();
        tb.setName("inferred");
        descriptors.forEach(tb::add);
        descriptors.stream().filter(d -> d instanceof GeometryDescriptor).findFirst()
            .ifPresent(d -> tb.setDefaultGeometry(d.getLocalName()));
        return tb.buildFeatureType();
    }

    private static String sql(SimpleFeatureType schema, String ecql) throws Exception {
        return TrinoFeatureSource.splitFilter(ECQL.toFilter(ecql), schema, false, NONE).pushableSql();
    }

    @Test
    void aBinaryColumnWithACompanionIsTheGeometry() {
        SimpleFeatureType schema = inferred();
        assertThat(schema.getGeometryDescriptor()).isNotNull();
        assertThat(schema.getGeometryDescriptor().getLocalName()).isEqualTo("geom");
        assertThat(schema.getGeometryDescriptor().getType().getBinding()).isEqualTo(Geometry.class);
        // a binary column without one stays binary
        assertThat(schema.getDescriptor("payload").getType().getBinding()).isEqualTo(byte[].class);
        assertThat(schema.getDescriptor("payload")).isNotInstanceOf(GeometryDescriptor.class);
    }

    @Test
    void columnsTakeTheBindingsOfTheirTypes() {
        SimpleFeatureType schema = inferred();
        assertThat(schema.getDescriptor("track_id").getType().getBinding()).isEqualTo(String.class);
        assertThat(schema.getDescriptor("dtg").getType().getBinding()).isEqualTo(Date.class);
        assertThat(schema.getDescriptor("speed").getType().getBinding()).isEqualTo(Double.class);
        assertThat(schema.getDescriptor("count").getType().getBinding()).isEqualTo(Long.class);
        assertThat(schema.getDescriptor("tags").getType().getBinding()).isEqualTo(List.class);
        // nested data is read as JSON
        AttributeDescriptor identifiers = schema.getDescriptor("identifiers");
        assertThat(identifiers.getType().getBinding()).isEqualTo(String.class);
        assertThat(identifiers.getUserData().get(TrinoTypeMapper.OPT_JSON)).isEqualTo("true");
    }

    @Test
    void bookkeepingColumnsAreNotAttributes() {
        SimpleFeatureType schema = inferred();
        for (String hidden : List.of("__fid__", "__vis__", "__geom_bbox__", "__geom_z2__")) {
            assertThat(schema.getDescriptor(hidden)).as(hidden).isNull();
        }
    }

    @Test
    void aRequiredColumnIsARequiredAttribute() {
        SimpleFeatureType schema = inferred();
        assertThat(schema.getDescriptor("dtg").isNillable()).isFalse();
        assertThat(schema.getDescriptor("dtg").getMinOccurs()).isEqualTo(1);
        assertThat(schema.getDescriptor("track_id").isNillable()).isTrue();
    }

    @Test
    void anInferredSchemaPushesTheSameSqlAsADeclaredOne() throws Exception {
        SimpleFeatureType inferred = inferred();
        Map<String, String> filters = Map.of(
            "box", "BBOX(geom, -80, 35, -70, 45)",
            "box and time", "BBOX(geom, -80, 35, -70, 45) AND dtg DURING 2026-12-30T14:00:00Z/2026-12-30T15:00:00Z",
            "time", "dtg AFTER 2026-12-30T14:00:00Z",
            "polygon", "INTERSECTS(geom, POLYGON((-80 35, -70 35, -70 45, -80 45, -80 35)))",
            "equality", "track_id = '01a2c758-1846-71f2-af56-223613bde51b'",
            "equality and time", "track_id = 'a' AND dtg BETWEEN 2026-12-29T15:00:00Z AND 2026-12-30T15:00:00Z",
            "range", "speed > 250.5 AND count <= 10",
            "in", "track_id IN ('a', 'b', 'c')",
            "distance", "DWITHIN(geom, POINT(-75 40), 5000, meters)");
        for (Map.Entry<String, String> filter : filters.entrySet()) {
            String declared = sql(DECLARED, filter.getValue());
            assertThat(declared).as(filter.getKey()).isNotBlank();
            assertThat(sql(inferred, filter.getValue())).as(filter.getKey()).isEqualTo(declared);
        }
    }
}
