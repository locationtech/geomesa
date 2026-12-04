/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.utils.geotools

import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}

/**
 * Validates that features have a value for each non-nillable attribute. The check is cheap, so it can be made
 * at each layer that needs it.
 *
 * @param sft simple feature type
 */
class RequiredAttributes(sft: SimpleFeatureType) {

  // indices of the non-nillable attributes
  private val indices = Array.range(0, sft.getAttributeCount).filter(i => !sft.getDescriptor(i).isNillable)

  // json attributes, for which a json 'null' is considered to be a null
  // note: structural json stores a json 'null' as a null, while a variant stores it as a (non-null) variant null -
  // we reject it in both cases, so that a required attribute always has an actual value
  private val json = indices.map(i => ObjectType.selectType(sft.getDescriptor(i)).last == ObjectType.JSON)

  /**
   * Validates a feature
   *
   * @param feature feature
   * @throws IllegalArgumentException if the feature has a null value for a non-nillable attribute
   */
  @throws(classOf[IllegalArgumentException])
  def validate(feature: SimpleFeature): Unit = {
    var i = 0
    while (i < indices.length) {
      val value = feature.getAttribute(indices(i))
      if (value == null || (json(i) && isJsonNull(value))) {
        throw new IllegalArgumentException(
          s"Feature '${feature.getID}' has a null value for required attribute '${sft.getDescriptor(indices(i)).getLocalName}'")
      }
      i += 1
    }
  }

  private def isJsonNull(value: AnyRef): Boolean = {
    value match {
      // note: this avoids having to parse the json
      case s: String => s.trim == "null"
      case _ => false
    }
  }
}
