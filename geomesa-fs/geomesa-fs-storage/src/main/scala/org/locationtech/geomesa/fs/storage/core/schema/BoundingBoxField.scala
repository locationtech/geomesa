/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.schema

import org.apache.iceberg.expressions.{Expression, Expressions}
import org.apache.iceberg.types.Types.{FloatType, NestedField, StructType}
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.apache.parquet.schema.{GroupType, Types}

import java.util.concurrent.atomic.AtomicInteger

/**
 * Encoding for a bbox field
 */
object BoundingBoxField {

  val BoundingBoxFieldSuffix = s"_bbox${SimpleFeatureSchema.InternalFieldDelimiter}"

  val XMin = "xmin"
  val YMin = "ymin"
  val XMax = "xmax"
  val YMax = "ymax"

  /**
   * Gets the column name for the bbox group field
   *
   * @param geom geometry column name
   * @return
   */
  def groupName(geom: String): String = s"${SimpleFeatureSchema.InternalFieldDelimiter}$geom$BoundingBoxFieldSuffix"

  /**
   * The parquet schema for a bbox field
   *
   * @param geom geometry column name
   * @param required whether the bbox is required, i.e. the geometry can't be null
   * @return
   */
  def parquetSchema(geom: String, required: Boolean = false): GroupType = {
    val bbox = groupName(geom)
    Types.buildGroup(if (required) { Repetition.REQUIRED } else { Repetition.OPTIONAL })
      .required(PrimitiveTypeName.FLOAT).named(BoundingBoxField.XMin)
      .required(PrimitiveTypeName.FLOAT).named(BoundingBoxField.YMin)
      .required(PrimitiveTypeName.FLOAT).named(BoundingBoxField.XMax)
      .required(PrimitiveTypeName.FLOAT).named(BoundingBoxField.YMax)
      .named(bbox)
  }

  /**
   * The iceberg schema for a bbox field
   *
   * @param geom geometry column name
   * @param fieldIds ids for the bbox field and its nested fields
   * @param required whether the bbox is required, i.e. the geometry can't be null
   * @return
   */
  def icebergSchema(geom: String, fieldIds: AtomicInteger, required: Boolean = false): NestedField = {
    val bbox = groupName(geom)
    val field = if (required) { NestedField.required(bbox) } else { NestedField.optional(bbox) }
    field.withId(fieldIds.getAndIncrement()).ofType(StructType.of(
      NestedField.required(BoundingBoxField.XMin).withId(fieldIds.getAndIncrement()).ofType(FloatType.get()).build(),
      NestedField.required(BoundingBoxField.YMin).withId(fieldIds.getAndIncrement()).ofType(FloatType.get()).build(),
      NestedField.required(BoundingBoxField.XMax).withId(fieldIds.getAndIncrement()).ofType(FloatType.get()).build(),
      NestedField.required(BoundingBoxField.YMax).withId(fieldIds.getAndIncrement()).ofType(FloatType.get()).build(),
    )).build()
  }

  /**
   * Create a filter against a bbox col
   *
   * @param geom geometry column name
   * @param xmin xmin
   * @param ymin ymin
   * @param xmax xmax
   * @param ymax ymax
   * @return
   */
  def filterParquet(geom: String, xmin: Double, ymin: Double, xmax: Double, ymax: Double, isPoint: Boolean): FilterPredicate = {
    // TODO // if points, we can just project 2 of the 4 bbox fields, since min == max
    val bbox = groupName(geom)
    val xminCol = FilterApi.floatColumn(s"$bbox.$XMin")
    val yminCol = FilterApi.floatColumn(s"$bbox.$YMin")
    val xmaxCol = FilterApi.floatColumn(s"$bbox.$XMax")
    val ymaxCol = FilterApi.floatColumn(s"$bbox.$YMax")
    val filters = Seq[FilterPredicate](
      FilterApi.ltEq(xminCol, Float.box(Math.nextUp(xmax.toFloat))),
      FilterApi.gtEq(xmaxCol, Float.box(Math.nextDown(xmin.toFloat))),
      FilterApi.ltEq(yminCol, Float.box(Math.nextUp(ymax.toFloat))),
      FilterApi.gtEq(ymaxCol, Float.box(Math.nextDown(ymin.toFloat))),
    )
    filters.reduce(FilterApi.and)
  }

  /**
   * Create a filter against a bbox col
   *
   * @param geom geometry column name
   * @param xmin xmin
   * @param ymin ymin
   * @param xmax xmax
   * @param ymax ymax
   * @return
   */
  def filterIceberg(geom: String, xmin: Double, ymin: Double, xmax: Double, ymax: Double, isPoint: Boolean): Expression = {
    val bbox = groupName(geom)
    // if points, we can just project 2 of the 4 bbox fields, since min == max
    val Seq(bboxXMin, bboxXMax, bboxYMin, bboxYMax) = if (isPoint) {
      Seq(s"$bbox.$XMin", s"$bbox.$XMin", s"$bbox.$YMin", s"$bbox.$YMin")
    } else {
      Seq(s"$bbox.$XMin", s"$bbox.$XMax", s"$bbox.$YMin", s"$bbox.$YMax")
    }
    val exps = Seq(
      Expressions.lessThanOrEqual(bboxXMin, Float.box(Math.nextUp(xmax.toFloat))),
      Expressions.greaterThanOrEqual(bboxXMax, Float.box(Math.nextDown(xmin.toFloat))),
      Expressions.lessThanOrEqual(bboxYMin, Float.box(Math.nextUp(ymax.toFloat))),
      Expressions.greaterThanOrEqual(bboxYMax, Float.box(Math.nextDown(ymin.toFloat))),
    )
    exps.reduce(Expressions.and)
  }
}
