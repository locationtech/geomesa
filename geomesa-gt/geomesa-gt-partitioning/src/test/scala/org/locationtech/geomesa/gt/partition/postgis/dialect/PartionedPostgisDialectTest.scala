/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis.dialect

import org.geotools.feature.AttributeTypeBuilder
import org.geotools.jdbc.JDBCDataStore
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.{SftUserData, VisCol}
import org.locationtech.geomesa.gt.partition.postgis.dialect.tables.MainView
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.jts.geom.Point
import org.specs2.mock.Mockito
import org.specs2.mutable.SpecificationWithJUnit

import java.sql.Connection

class PartionedPostgisDialectTest extends SpecificationWithJUnit with Mockito {

  "PartitionedPostgisDialect" should {

    "keep visibility in the date index keys and make geometry covering optional" in {
      val cases = Seq(
        "dtg:Date,*geom:Point:srid=4326" -> (Seq("dtg"), ""),
        s"dtg:Date,*geom:Point:srid=4326,$VisCol:String" -> (Seq("dtg", VisCol), ""),
        "dtg:Date,*geom:Point:srid=4326;pg.partitions.dtg-index.covering=true" -> (Seq("dtg"), "INCLUDE (\"geom\")"),
        s"dtg:Date,*geom:Point:srid=4326,$VisCol:String;pg.partitions.dtg-index.covering=true" ->
          (Seq("dtg", VisCol), "INCLUDE (\"geom\")"),
        s"dtg:Date,*geom:Polygon:srid=4326,$VisCol:String;pg.partitions.dtg-index.covering=true" ->
          (Seq("dtg", VisCol), ""),
        // without a geometry, there's nothing to cover
        "name:String,dtg:Date" -> (Seq("dtg"), ""),
        s"name:String,dtg:Date,$VisCol:String;pg.partitions.dtg-index.covering=true" -> (Seq("dtg", VisCol), ""),
      )
      foreach(cases) { case (spec, expected) =>
        val sft = SimpleFeatureTypes.createType("date_index", spec)
        val indices = Columns(sft, Tables(sft, "public", sft.getTypeName), PartitionInfo(sft)).indices
        val dtgCol = indices.collectFirst { case i if i.cols.exists(_.raw == "dtg") => i.cols.map(_.raw) -> i.includes }
        dtgCol must beSome(expected)
      }
    }

    "sort partitions by the default geometry, or by date if there isn't a geometry" in {
      def info(spec: String): TypeInfo = TypeInfo("public", SimpleFeatureTypes.createType("sort", spec))
      val geom = info("name:String,dtg:Date,*geom:Point:srid=4326")
      geom.cols.geom.map(_.raw) must beSome("geom")
      geom.cols.sort mustEqual "_st_sortablehash(\"geom\")"
      // the default geometry, not the first one
      info("name:String,dtg:Date,geom:Point:srid=4326,*area:Polygon:srid=4326").cols.sort mustEqual "_st_sortablehash(\"area\")"
      geom.cols.distinct mustEqual "_st_sortablehash(\"geom\"), \"fid\", \"dtg\""
      val none = info("name:String,dtg:Date")
      none.cols.geom must beNone
      none.cols.sort mustEqual "\"dtg\""
      // the date is the sort expression and part of the primary key, but is only listed once
      none.cols.distinct mustEqual "\"dtg\", \"fid\""
      // each geometry attribute gets a gist and a brin index, so without a geometry there aren't any spatial indices
      none.cols.indices.map(_.using).filter(u => u.contains("gist") || u.contains("brin")) must beEmpty
      geom.cols.indices.map(_.using).filter(u => u.contains("gist") || u.contains("brin")) must haveLength(2)
    }

    "add a pg_vis predicate to each main view branch when a _vis column is present" in {
      val sft = SimpleFeatureTypes.createType("vistest", s"name:String,dtg:Date,*geom:Point:srid=4326,$VisCol:String")
      val info = TypeInfo("public", sft)
      info.cols.vis must beSome
      val sqlCapture = new SqlCapture()
      MainView.create(info)(sqlCapture)
      // one predicate per union branch (write ahead, wa partitions, main partitions, spill)
      // note: the view definition is included twice, once to check for changes and once to create it
      sqlCapture.sql.split("\\Q@@ user_auths.vis\\E").length - 1 mustEqual 8
    }

    "not add a pg_vis predicate when there is no _vis column" in {
      val sft = SimpleFeatureTypes.createType("novistest", "name:String,dtg:Date,*geom:Point:srid=4326")
      val info = TypeInfo("public", sft)
      info.cols.vis must beNone
      val sqlCapture = new SqlCapture()
      MainView.create(info)(sqlCapture)
      sqlCapture.sql must not(contain("pg_vis"))
    }

    "signal vis enabled/disabled via the pg.vis.enabled user data flag" in {
      import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
      val disabled = SimpleFeatureTypes.createType("visdefault", "name:String,dtg:Date,*geom:Point:srid=4326")
      SftUserData.VisEnabled.get(disabled) must beFalse
      val enabled =
        SimpleFeatureTypes.createType("vison", "name:String,dtg:Date,*geom:Point:srid=4326;pg.vis.enabled='true'")
      SftUserData.VisEnabled.get(enabled) must beTrue
    }

    "Escape literal values" in {
      SqlLiteral("foo'bar").raw mustEqual "foo'bar"
      SqlLiteral("foo'bar").quoted mustEqual "'foo''bar'"
      SqlLiteral("foo\"bar").quoted mustEqual "'foo\"bar'"
    }

    "Escape identifiers" in {
      FunctionName("foo'bar").raw mustEqual "foo'bar"
      FunctionName("foo'bar").quoted mustEqual "\"foo'bar\""
      FunctionName("foo\"bar").quoted mustEqual "\"foo\"\"bar\""
    }

    "handle strings or ints as user data" in {
      foreach(Seq("4326", 4326, Int.box(4326), null)) { srid =>
        val builder = new AttributeTypeBuilder().binding(classOf[Point])
        builder.userData(JDBCDataStore.JDBC_NATIVE_SRID, srid)
        builder.crs(org.locationtech.geomesa.utils.geotools.CRS_EPSG_4326)
        val attr = builder.buildDescriptor("geom")
        val buf = new StringBuffer("geometry")
        new PartitionedPostgisDialect(null).encodePostColumnCreateTable(attr, buf)
        buf.toString mustEqual "geometry (POINT, 4326)"
      }
    }

    "encode column types for non-nillable attributes" in {
      // note: the jdbc store appends the constraint (with a trailing space) before the dialect encodes the type
      val sft = SimpleFeatureTypes.createType("test",
        "name:List[String]:nillable=false,props:String:json=true:nillable=false,*geom:Point:srid=4326:nillable=false")
      val dialect = new PartitionedPostgisDialect(null)
      def encode(name: String, sql: String): String = {
        val buf = new StringBuffer(sql)
        dialect.encodePostColumnCreateTable(sft.getDescriptor(name), buf)
        buf.toString
      }
      encode("geom", "\"geom\" geometry NOT NULL ") mustEqual "\"geom\" geometry (POINT, 4326) NOT NULL "
      encode("geom", "\"geom\" geometry") mustEqual "\"geom\" geometry (POINT, 4326)"
      encode("props", "\"props\" VARCHAR NOT NULL ") mustEqual "\"props\" JSONB NOT NULL "
      encode("props", "\"props\" VARCHAR") mustEqual "\"props\" JSONB"
      encode("name", "\"name\" ARRAY NOT NULL ") mustEqual "\"name\" varchar ARRAY NOT NULL "
      encode("name", "\"name\" ARRAY") mustEqual "\"name\" varchar ARRAY"
    }

    "list all the user data configs" in {
      // note: the list is maintained by hand, and is used to validate schema updates and to strip internal configs
      val fields = SftUserData.getClass.getDeclaredFields.toSeq.filter(_.getType == classOf[SftUserData[_]])
      val declared = fields.map { field =>
        field.setAccessible(true)
        field.get(SftUserData).asInstanceOf[SftUserData[_]]
      }
      declared must not(beEmpty)
      SftUserData.Values must containTheSameElementsAs(declared)
      SftUserData.Values.map(_.key).distinct must haveLength(SftUserData.Values.length)
      SftUserData.Values.filter(_.internal).map(_.key) must
          containTheSameElementsAs(Seq("pg.ident.alias", "pg.fid.col", "pg.geom.col", "pg.type.name", "pg.view.previous", "pg.schema.version"))
    }
  }

  class SqlCapture extends ExecutionContext(mock[Connection]) {
    var sql: String = ""
    override def execute(sql: String): Unit = this.sql = sql
  }
}
