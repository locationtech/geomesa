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
   * @param required whether the z-value is required, i.e. the geometry can't be null
   * @return
   */
  def parquetSchema(geom: String, geometryType: ObjectType, required: Boolean = false): PrimitiveType = {
    val repetition = if (required) { Repetition.REQUIRED } else { Repetition.OPTIONAL }
    Types.primitive(PrimitiveTypeName.BINARY, repetition).as(LogicalTypeAnnotation.stringType()).named(name(geom, geometryType))
  }

  /**
   * The iceberg schema for a z-value field
   *
   * @param geom geometry column name
   * @param geometryType geom type
   * @param fieldIds ids for the z-value field
   * @param required whether the z-value is required, i.e. the geometry can't be null
   * @return
   */
  def icebergSchema(geom: String, geometryType: ObjectType, fieldIds: AtomicInteger, required: Boolean = false): NestedField = {
    val z = name(geom, geometryType)
    val field = if (required) { NestedField.required(z) } else { NestedField.optional(z) }
    field.withId(fieldIds.getAndIncrement()).ofType(StringType.get()).build()
  }

  /**
   * Gets the column name for the z-value field of a geometry
   *
   * @param geom geometry column name
   * @param geometryType geom type
   * @return
   */
  def fieldName(geom: String, geometryType: ObjectType): String = name(geom, geometryType)

  private def name(geom: String, geometryType: ObjectType): String = geometryType match {
    case ObjectType.POINT => z2FieldName(geom)
    case _ => xz2FieldName(geom)
  }
}
