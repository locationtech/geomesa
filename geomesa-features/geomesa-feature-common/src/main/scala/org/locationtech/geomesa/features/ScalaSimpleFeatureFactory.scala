/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.features

import org.geotools.api.feature.`type`.AttributeDescriptor
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.feature.{AbstractFeatureFactoryImpl, FeatureBuilder}

class ScalaSimpleFeatureFactory extends AbstractFeatureFactoryImpl {

  override def createSimpleFeature(attrs: Array[AnyRef], sft: SimpleFeatureType, id: String): ScalaSimpleFeature = {
    val sf = new ScalaSimpleFeature(sft, id)
    sf.setAttributes(attrs)
    sf
  }

  override def createSimpleFeautre(attrs: Array[AnyRef], descriptor: AttributeDescriptor, id: String): ScalaSimpleFeature =
    createSimpleFeature(attrs, descriptor.asInstanceOf[SimpleFeatureType], id)

}

object ScalaSimpleFeatureFactory {

  import scala.collection.JavaConverters._

  /**
   * Build a feature. Attributes will be converted to the appropriate type as necessary. Unlike `SimpleFeatureBuilder`,
   * null values are not replaced with default values for non-nillable attributes.
   *
   * @param sft simple feature type
   * @param attrs attribute values, corresponding to the feature type
   * @param id feature id, or null to generate an id
   * @return
   */
  def buildFeature(sft: SimpleFeatureType, attrs: Seq[AnyRef], id: String): SimpleFeature =
    ScalaSimpleFeature.create(sft, featureId(id), attrs: _*)

  /**
   * Copy a feature, including user data. Attributes are copied by index, and will be converted to the
   * appropriate type as necessary. Unlike `SimpleFeatureBuilder`, null values are not replaced with default
   * values for non-nillable attributes.
   *
   * @param sft simple feature type for the new feature
   * @param feature feature to copy
   * @param id feature id for the new feature, or null to generate an id
   * @return
   */
  def copyFeature(sft: SimpleFeatureType, feature: SimpleFeature, id: String): SimpleFeature = {
    val copy = ScalaSimpleFeature.create(sft, featureId(id), feature.getAttributes.asScala.toSeq: _*)
    copy.getUserData.putAll(feature.getUserData)
    copy
  }

  private def featureId(id: String): String = if (id == null) { FeatureBuilder.createDefaultFeatureId() } else { id }
}
