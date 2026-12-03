/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.utils.geotools

import org.junit.runner.RunWith
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

@RunWith(classOf[JUnitRunner])
class FeatureUtilsTest extends Specification {

  "FeatureUtils" should {

    "correctly identify that there are no reserved words in a valid simple feature type" >> {
      val sft = SimpleFeatureTypes.createType("test", "name:String,*geom:Point,dtg:Date")
      val result = FeatureUtils.sftReservedWords(sft)
      result must beEmpty
    }

    "correctly fail to identify reserved words in a valid simple feature type with user data" >> {
      val sft = SimpleFeatureTypes.createType(
        "test", "an_id:Integer,map:Map[String,Integer],dtg:Date,geom:Geometry:srid=4326;geomesa.mixed.geometries=true")
      val result = FeatureUtils.sftReservedWords(sft)
      result must beEmpty
    }

    "correctly identify that there are no reserved words in a valid, multi-line simple feature type" >> {
      val sft = SimpleFeatureTypes.createType(
        "test",
        """
          |names:List[String],
          |fingers:List[String],
          |skills:Map[String,Integer],
          |metadata:Map[Double,String],
          |dtg:Date,
          |*geom:Point:srid=4326
        """.stripMargin)
      val result = FeatureUtils.sftReservedWords(sft)
      result must beEmpty
    }

    "correctly identify a single reserved word in an invalid simple feature type" >> {
      val sft = SimpleFeatureTypes.createType("test", "name:String,id:String,*geom:Point,dtg:Date")
      val result = FeatureUtils.sftReservedWords(sft)
      result must containTheSameElementsAs(Seq("ID"))
    }

    "correctly identify multiple reserved words in an invalid simple feature type" >> {
      val sft = SimpleFeatureTypes.createType("test", "id:String,name:String,*point:Point,dtg:Date")
      val result = FeatureUtils.sftReservedWords(sft)
      result must containTheSameElementsAs(Seq("ID", "POINT"))
    }
  }
}
