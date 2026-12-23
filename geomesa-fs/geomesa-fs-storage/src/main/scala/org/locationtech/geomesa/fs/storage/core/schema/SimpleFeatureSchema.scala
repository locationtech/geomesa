/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.schema

object SimpleFeatureSchema {

  val InternalFieldDelimiter = "__"

  val FeatureIdField    = s"${InternalFieldDelimiter}fid$InternalFieldDelimiter"
  val VisibilitiesField = s"${InternalFieldDelimiter}vis$InternalFieldDelimiter"

  val SftNameKey            = "geomesa.fs.sft.name"
  val SftSpecKey            = "geomesa.fs.sft.spec"
  val PartitionKey          = "geomesa.fs.partition"
  // expression (as ECQL) that the features in a file are sorted by, and the type and bounds of the sort values in the file
  val SortKey               = "geomesa.fs.sort"
  val SortTypeKey           = "geomesa.fs.sort.type"
  val SortMinKey            = "geomesa.fs.sort.min"
  val SortMaxKey            = "geomesa.fs.sort.max"
  val SortNullsKey          = "geomesa.fs.sort.nulls"
  // identifies the files that were written together by a compaction, and the target file size that was used
  val CompactionKey         = "geomesa.fs.compaction"
  val CompactionSizeKey     = "geomesa.fs.compaction.target-size"
  // serialized iceberg name mapping, used to stamp iceberg field ids onto written parquet files
  val IcebergNameMappingKey = "geomesa.iceberg.name.mapping"
}
