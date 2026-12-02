/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.schema

import org.geotools.api.feature.simple.SimpleFeature

object SimpleFeatureSchema {

  val InternalFieldDelimiter = "__"

  val FeatureIdField    = s"${InternalFieldDelimiter}fid$InternalFieldDelimiter"
  val VisibilitiesField = s"${InternalFieldDelimiter}vis$InternalFieldDelimiter"

  val SftNameKey            = "geomesa.fs.sft.name"
  val SftSpecKey            = "geomesa.fs.sft.spec"
  val PartitionKey          = "geomesa.fs.partition"
  // comma-separated column names of any geometries that are required (i.e. can't be null) in the table being written to
  val RequiredGeometryKey   = "geomesa.fs.geom.required"
  // serialized iceberg name mapping, used to stamp iceberg field ids onto written parquet files
  val IcebergNameMappingKey = "geomesa.iceberg.name.mapping"

  /**
   * Gets the error for a feature that doesn't have a value for a required geometry
   *
   * @param feature feature
   * @param attribute name of the geometry attribute
   * @return
   */
  def missingGeometry(feature: SimpleFeature, attribute: String): IllegalArgumentException =
    new IllegalArgumentException(s"Feature '${feature.getID}' has a null value for required attribute '$attribute'")
}
