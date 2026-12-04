/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.utils.geotools

import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.feature.simple.SimpleFeatureImpl
import org.geotools.filter.identity.FeatureIdImpl
import org.specs2.mutable.SpecificationWithJUnit

class RequiredAttributesTest extends SpecificationWithJUnit {

  private val sft =
    SimpleFeatureTypes.createType("test",
      "name:String:nillable=false,age:Int,props:String:json=true:nillable=false,notes:String:json=true," +
          "tags:List[String]:nillable=false,dtg:Date,*geom:Point:srid=4326:nillable=false")

  // note: we don't use a feature builder, as it replaces nulls with default values for non-nillable attributes
  private def feature(sft: SimpleFeatureType, updates: (String, AnyRef)*): SimpleFeature = {
    val values = Array[AnyRef](
      "name",
      Int.box(1),
      """{"count":1}""",
      """{"count":2}""",
      java.util.Collections.singletonList("tag"),
      new java.util.Date(),
      org.locationtech.geomesa.utils.text.WKTUtils.read("POINT (1 2)")
    )
    updates.foreach { case (name, value) => values(sft.indexOf(name)) = value }
    new SimpleFeatureImpl(values, sft, new FeatureIdImpl("fid"), false)
  }

  "RequiredAttributes" should {
    "accept features with values for all non-nillable attributes" in {
      val required = new RequiredAttributes(sft)
      required.validate(feature(sft)) must not(throwAn[Exception])
      // nillable attributes can be null
      required.validate(feature(sft, "age" -> null, "notes" -> null, "dtg" -> null)) must not(throwAn[Exception])
      // a json null is only considered a null for non-nillable attributes
      required.validate(feature(sft, "notes" -> "null")) must not(throwAn[Exception])
      // only a json null is considered a null
      foreach(Seq("{}", "[]", "\"null\"", "{\"a\":null}", "")) { json =>
        required.validate(feature(sft, "props" -> json)) must not(throwAn[Exception])
      }
      // a non-json string is not checked for json nulls
      required.validate(feature(sft, "name" -> "null")) must not(throwAn[Exception])
    }
    "reject features with nulls for non-nillable attributes" in {
      val required = new RequiredAttributes(sft)
      foreach(Seq("name", "props", "tags", "geom")) { name =>
        required.validate(feature(sft, name -> null)) must
            throwAn[IllegalArgumentException](s"Feature 'fid' has a null value for required attribute '$name'")
      }
      foreach(Seq("null", " null ", "null\n")) { json =>
        required.validate(feature(sft, "props" -> json)) must throwAn[IllegalArgumentException]("required attribute 'props'")
      }
    }
    "accept anything if there aren't any non-nillable attributes" in {
      val sft = SimpleFeatureTypes.createType("test", "name:String,props:String:json=true,dtg:Date,*geom:Point:srid=4326")
      val values = Array.fill[AnyRef](sft.getAttributeCount)(null)
      new RequiredAttributes(sft).validate(new SimpleFeatureImpl(values, sft, new FeatureIdImpl("fid"), false)) must
          not(throwAn[Exception])
    }
  }
}
