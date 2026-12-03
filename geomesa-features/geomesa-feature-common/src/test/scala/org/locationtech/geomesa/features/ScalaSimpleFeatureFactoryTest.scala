/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.features

import org.junit.runner.RunWith
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.text.WKTUtils
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

@RunWith(classOf[JUnitRunner])
class ScalaSimpleFeatureFactoryTest extends Specification {

  import scala.collection.JavaConverters._

  private val sft =
    SimpleFeatureTypes.createType("test", "name:String:nillable=false,age:Int,dtg:Date,*geom:Point:srid=4326:nillable=false")

  "ScalaSimpleFeatureFactory" should {
    "build features with converted attributes" in {
      val sf = ScalaSimpleFeatureFactory.buildFeature(sft, Seq("name", "1", "2014-01-10T00:00:00.000Z", "POINT(45 46)"), "fid")
      sf must beAnInstanceOf[ScalaSimpleFeature]
      sf.getID mustEqual "fid"
      sf.getAttribute("name") mustEqual "name"
      sf.getAttribute("age") mustEqual 1
      sf.getAttribute("dtg") must beAnInstanceOf[java.util.Date]
      sf.getAttribute("geom") mustEqual WKTUtils.read("POINT(45 46)")
    }
    "build features without replacing nulls in non-nillable attributes" in {
      val sf = ScalaSimpleFeatureFactory.buildFeature(sft, Seq(null, null, null, null), "fid")
      sf.getAttributes.asScala mustEqual Seq(null, null, null, null)
    }
    "generate feature ids" in {
      val sf = ScalaSimpleFeatureFactory.buildFeature(sft, Seq("name"), null)
      sf.getID must not(beNull)
      sf.getAttributes.asScala mustEqual Seq("name", null, null, null)
    }
    "copy features without replacing nulls in non-nillable attributes" in {
      val sf = ScalaSimpleFeatureFactory.buildFeature(sft, Seq(null, "1", null, null), "fid")
      sf.getUserData.put("foo", "bar")
      val copy = ScalaSimpleFeatureFactory.copyFeature(sft, sf, "copy")
      copy.getID mustEqual "copy"
      copy.getAttributes.asScala mustEqual Seq(null, 1, null, null)
      copy.getUserData.asScala mustEqual Map("foo" -> "bar")
      sf.getID mustEqual "fid"
    }
  }
}
