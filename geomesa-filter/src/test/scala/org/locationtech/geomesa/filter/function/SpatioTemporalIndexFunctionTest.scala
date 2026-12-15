/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.filter.function

import org.geotools.factory.CommonFactoryFinder
import org.geotools.feature.simple.SimpleFeatureBuilder
import org.geotools.filter.text.ecql.ECQL
import org.junit.runner.RunWith
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.jts.io.WKTReader
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import java.util.Date

@RunWith(classOf[JUnitRunner])
class SpatioTemporalIndexFunctionTest extends Specification {

  private val filters = CommonFactoryFinder.getFilterFactory
  private val schema = SimpleFeatureTypes.createType("test", "dtg:Date,*geom:Geometry:srid=4326")

  private def feature(wkt: String, date: String): AnyRef = {
    val geom = Option(wkt).map(new WKTReader().read).orNull
    val dtg = Option(date).map(d => Date.from(java.time.Instant.parse(d))).orNull
    SimpleFeatureBuilder.build(schema, Array[AnyRef](dtg, geom), "id")
  }

  "Spatio-temporal index functions" should {
    "be available through ecql" in {
      foreach(Seq("z3_bytes", "xz3_bytes")) { name =>
        val value = ECQL.toExpression(s"$name(geom, dtg)").evaluate(feature("POINT (10 10)", "2026-01-01T00:00:00Z"))
        value must beAnInstanceOf[Array[Byte]]
        value.asInstanceOf[Array[Byte]] must haveLength(10)
      }
    }

    "return null for null arguments" in {
      foreach(Seq("z3_bytes", "xz3_bytes")) { name =>
        val function = filters.function(name, filters.property("geom"), filters.property("dtg"))
        function.evaluate(feature(null, "2026-01-01T00:00:00Z")) must beNull
        function.evaluate(feature("POINT (10 10)", null)) must beNull
      }
    }

    "sort by time bin and then by curve value" in {
      foreach(Seq("z3_bytes", "xz3_bytes")) { name =>
        val function = filters.function(name, filters.property("geom"), filters.property("dtg"))
        def eval(wkt: String, date: String): Array[Byte] = function.evaluate(feature(wkt, date)).asInstanceOf[Array[Byte]]
        // note: values are sorted as unsigned bytes
        def compare(a: Array[Byte], b: Array[Byte]): Int = java.util.Arrays.compareUnsigned(a, b)
        // a later week always sorts after an earlier week, regardless of location
        compare(eval("POINT (170 80)", "2026-01-01T00:00:00Z"), eval("POINT (-170 -80)", "2026-01-20T00:00:00Z")) must beLessThan(0)
        // the same inputs produce the same value
        compare(eval("POINT (10 10)", "2026-01-01T00:00:00Z"), eval("POINT (10 10)", "2026-01-01T00:00:00Z")) mustEqual 0
        // different locations in the same time bin produce different values
        compare(eval("POINT (10 10)", "2026-01-01T00:00:00Z"), eval("POINT (-120 45)", "2026-01-01T00:00:00Z")) must not(beEqualTo(0))
      }
    }

    "encode the time bin followed by the curve value" in {
      // the values match the hex encoding of the unsigned bin (2 bytes) and z-value (8 bytes)
      def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString
      hex(Z3BytesFunction.bytes(1, 2L)) mustEqual "00010000000000000002"
      hex(Z3BytesFunction.bytes(0x1234.toShort, 0x0102030405060708L)) mustEqual "12340102030405060708"
      hex(Z3BytesFunction.bytes(-1, -1L)) mustEqual "ffffffffffffffffffff"
      // dates across a year sort in order, regardless of the sign of the bytes
      val function = filters.function("z3_bytes", filters.property("geom"), filters.property("dtg"))
      val values = (1 to 12).map { month =>
        function.evaluate(feature("POINT (10 10)", f"2026-$month%02d-01T00:00:00Z")).asInstanceOf[Array[Byte]]
      }
      foreach(values.sliding(2).toSeq) { case Seq(a, b) =>
        java.util.Arrays.compareUnsigned(a, b) must beLessThan(0)
      }
    }

    "support an optional time period" in {
      foreach(Seq("z3_bytes", "xz3_bytes")) { name =>
        val sf = feature("POINT (10 10)", "2026-01-07T12:00:00Z")
        def eval(args: String): Array[Byte] = ECQL.toExpression(s"$name($args)").evaluate(sf).asInstanceOf[Array[Byte]]
        def bin(bytes: Array[Byte]): Int = ((bytes(0) & 0xff) << 8) | (bytes(1) & 0xff)
        // the default period is a day - the bin is the number of periods since the epoch
        val default = eval("geom, dtg")
        default must haveLength(10)
        bin(default) mustEqual java.time.LocalDate.parse("2026-01-07").toEpochDay.toInt
        java.util.Arrays.equals(default, eval("geom, dtg, 'day'")) must beTrue
        bin(eval("geom, dtg, 'week'")) mustEqual bin(default) / 7
        bin(eval("geom, dtg, 'WEEK'")) mustEqual bin(default) / 7
        bin(eval("geom, dtg, 'month'")) mustEqual (2026 - 1970) * 12
        bin(eval("geom, dtg, 'year'")) mustEqual 2026 - 1970
        eval("geom, dtg, 'decade'") must throwAn[IllegalArgumentException]
      }
    }

    "handle dates outside the indexable range" in {
      foreach(Seq("z3_bytes", "xz3_bytes")) { name =>
        val function = filters.function(name, filters.property("geom"), filters.property("dtg"))
        function.evaluate(feature("POINT (10 10)", "1960-01-01T00:00:00Z")) must not(beNull)
      }
    }

    "index non-point geometries with xz3" in {
      val function = filters.function("xz3_bytes", filters.property("geom"), filters.property("dtg"))
      function.evaluate(feature("POLYGON ((0 0, 0 10, 10 10, 10 0, 0 0))", "2026-01-01T00:00:00Z")) must not(beNull)
    }
  }
}
