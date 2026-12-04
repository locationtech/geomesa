/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.schema

import org.apache.iceberg.types.Types.{NestedField, StringType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.apache.parquet.schema.{LogicalTypeAnnotation, PrimitiveType, Types}
import org.locationtech.geomesa.fs.storage.core.iceberg.nestedField
import org.locationtech.geomesa.utils.geotools.ObjectType
import org.locationtech.geomesa.utils.geotools.ObjectType.ObjectType

import java.util.concurrent.atomic.AtomicInteger

/**
 * Encoding for a Z-value field
 */
object ZValueField {

  val Z2ValueFieldSuffix = s"_z2${SimpleFeatureSchema.InternalFieldDelimiter}"
  val XZ2ValueFieldSuffix = s"_xz2${SimpleFeatureSchema.InternalFieldDelimiter}"

  /**
   * Gets the column name for the bbox group field
   *
   * @param geom geometry column name
   * @return
   */
  def xz2FieldName(geom: String): String = s"${SimpleFeatureSchema.InternalFieldDelimiter}$geom$XZ2ValueFieldSuffix"

  /**
   * Gets the column name for the bbox group field
   *
   * @param geom geometry column name
   * @return
   */
  def z2FieldName(geom: String): String = s"${SimpleFeatureSchema.InternalFieldDelimiter}$geom$Z2ValueFieldSuffix"

  /**
   * The parquet schema for a z-value field
   *
   * @param geom geometry column name
   * @param geometryType geom type
   * @param repetition whether the field is optional or required, which should match the geometry column
   * @return
   */
  def parquetSchema(geom: String, geometryType: ObjectType, repetition: Repetition): PrimitiveType =
    Types.primitive(PrimitiveTypeName.BINARY, repetition).as(LogicalTypeAnnotation.stringType()).named(name(geom, geometryType))

  /**
   * The iceberg schema for a z-value field
   *
   * @param geom geometry column name
   * @param geometryType geom type
   * @param fieldIds field ids
   * @param nillable whether the field is optional or required, which should match the geometry column
   * @return
   */
  def icebergSchema(geom: String, geometryType: ObjectType, fieldIds: AtomicInteger, nillable: Boolean): NestedField =
    nestedField(name(geom, geometryType), nillable).withId(fieldIds.getAndIncrement()).ofType(StringType.get()).build()

  private def name(geom: String, geometryType: ObjectType): String = geometryType match {
    case ObjectType.POINT => z2FieldName(geom)
    case _ => xz2FieldName(geom)
  }
}
