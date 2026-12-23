/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.parquet.schema

import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.expression.{Expression, PropertyName}
import org.geotools.filter.text.ecql.ECQL
import org.locationtech.geomesa.filter.FilterHelper
import org.locationtech.geomesa.fs.storage.core.observer.FileSystemObserver
import org.locationtech.geomesa.fs.storage.core.schema.SimpleFeatureSchema._
import org.locationtech.geomesa.utils.index.ByteArrays

import java.time.Instant
import java.util.{Base64, Date, UUID}
import scala.util.Try
import scala.util.control.NonFatal

/**
 * File-level sort metadata. Note that files are not validated to be correctly sorted.
 *
 * @param sort sort expression, as ECQL
 * @param bounds min and max values of the sort expression in the file, if known
 */
case class SortMetadata(sort: String, bounds: Option[SortMetadata.SortBounds]) {

  /**
   * The normalized form of the sort, if it's a valid expression. The sort may have been written by another
   * process, so it might not be in our normalized form
   */
  lazy val normalized: Option[String] = Try(SortMetadata.normalize(ECQL.toExpression(sort))).toOption

  /**
   * Checks if this file is sorted by an expression
   *
   * @param sort sort expression, from `SortMetadata.normalize`
   * @return
   */
  def sortedBy(sort: String): Boolean = this.sort == sort || normalized.contains(sort)
}

object SortMetadata {

  // user data keys used to cache the sort value in a feature while it's being sorted
  val SortValueKey = "geomesa.fs.sort.value"
  // indicates that the sort value has been evaluated, and is null
  val SortValueNullKey = "geomesa.fs.sort.value.null"

  /**
   * Bounds for the sort values in a file
   *
   * @param binding type of the values, if there are any non-null values - bounds with different types are not comparable
   * @param min min value - will be null if the file only contains null values
   * @param max max value - will be null if the file contains any null values, as nulls are sorted last
   */
  case class SortBounds(binding: Option[String], min: AnyRef, max: AnyRef)

  /**
   * Ordering for the values of a sort expression. Values must be comparable, or byte arrays, and all of the same type.
   *
   * Nulls are sorted last, strings are sorted by code point (which is the same as sorting by their UTF-8 bytes)
   * instead of by char, and UUIDs are sorted by their bytes. This matches the order used by parquet and iceberg for
   * statistics, and by the staging store when exporting features (i.e. postgres with a "C" collation, and nulls last).
   */
  object SortValueOrdering extends Ordering[AnyRef] {

    override def compare(x: AnyRef, y: AnyRef): Int = {
      if (x == null) {
        if (y == null) { 0 } else { 1 }
      } else if (y == null) {
        -1
      } else {
        x match {
          case s: String => compareCodePoints(s, y.asInstanceOf[String])
          case u: UUID => compareUnsigned(u, y.asInstanceOf[UUID])
          case b: Array[Byte] => ByteArrays.ByteOrdering.compare(b, y.asInstanceOf[Array[Byte]])
          case c: Comparable[AnyRef @unchecked] => c.compareTo(y)
          case _ => throw new IllegalArgumentException(s"Sort value is not a comparable type: ${x.getClass.getName}")
        }
      }
    }

    // note: uuids are compared as signed longs by default, instead of by their bytes
    private def compareUnsigned(x: UUID, y: UUID): Int = {
      val c = java.lang.Long.compareUnsigned(x.getMostSignificantBits, y.getMostSignificantBits)
      if (c != 0) { c } else { java.lang.Long.compareUnsigned(x.getLeastSignificantBits, y.getLeastSignificantBits) }
    }

    private def compareCodePoints(x: String, y: String): Int = {
      val length = math.min(x.length, y.length)
      var i = 0
      while (i < length) {
        val cx = x.charAt(i)
        val cy = y.charAt(i)
        if (cx != cy) {
          // surrogates (used for code points above the basic plane) sort before the chars from U+E000 to U+FFFF,
          // but the code points they represent sort after them
          val sx = Character.isSurrogate(cx)
          return if (sx == Character.isSurrogate(cy)) { cx - cy } else if (sx) { 1 } else { -1 }
        }
        i += 1
      }
      x.length - y.length
    }
  }

  // types that we can track bounds for
  private val Types: Seq[SortType[_ <: AnyRef]] = Seq(
    SortType[String]("string", classOf[String], identity, identity),
    SortType[java.lang.Integer]("int", classOf[java.lang.Integer], _.toString, java.lang.Integer.valueOf),
    SortType[java.lang.Long]("long", classOf[java.lang.Long], _.toString, java.lang.Long.valueOf),
    SortType[java.lang.Float]("float", classOf[java.lang.Float], _.toString, java.lang.Float.valueOf),
    SortType[java.lang.Double]("double", classOf[java.lang.Double], _.toString, java.lang.Double.valueOf),
    SortType[java.lang.Boolean]("boolean", classOf[java.lang.Boolean], _.toString, java.lang.Boolean.valueOf),
    SortType[Date]("date", classOf[Date], d => Instant.ofEpochMilli(d.getTime).toString, s => Date.from(Instant.parse(s))),
    SortType[UUID]("uuid", classOf[UUID], _.toString, UUID.fromString),
    SortType[Array[Byte]]("bytes", classOf[Array[Byte]], Base64.getEncoder.encodeToString, Base64.getDecoder.decode),
  )

  /**
   * Normalize a sort expression, for writing to file metadata or comparing with file metadata. The expression
   * used for sorting should be the one returned from `expression`, to ensure that it's consistent with the
   * expression that is recorded.
   *
   * @param expression sort expression
   * @return
   */
  def normalize(expression: Expression): String = {
    val cql = ECQL.toCQL(expression)
    // note: the sort is tracked as ECQL, so the expression has to survive being converted to a string and back
    try { ECQL.toCQL(ECQL.toExpression(cql)) } catch {
      case NonFatal(e) => throw new IllegalArgumentException(s"Sort expression can't be represented as ECQL: $cql", e)
    }
  }

  /**
   * Normalizes a sort expression, and validates that it can be used to sort a feature type
   *
   * @param sft simple feature type
   * @param expression sort expression
   * @return the normalized sort, as ECQL
   */
  def normalize(sft: SimpleFeatureType, expression: Expression): String = {
    val sort = normalize(expression)
    // note: we validate the normalized expression, as that's the one that gets used for sorting
    validate(sft, SortMetadata.expression(sort))
    sort
  }

  private def validate(sft: SimpleFeatureType, expression: Expression): Unit = {
    FilterHelper.propertyNames(expression, sft).foreach { name =>
      if (sft.indexOf(name) == -1) {
        throw new IllegalArgumentException(
          s"Sort expression references an attribute that is not in the schema: $name (in ${ECQL.toCQL(expression)})")
      }
    }
    // note: for functions we don't reliably know the type up front, so those are checked as they're evaluated
    expression match {
      case p: PropertyName => checkType(sft.getDescriptor(p.getPropertyName).getType.getBinding, expression)
      case _ => // no-op
    }
  }

  /**
   * Gets the sort value for a feature, using the cached value if there is one
   *
   * @param feature feature
   * @param expression sort expression
   * @return
   */
  def sortValue(feature: SimpleFeature, expression: Expression): AnyRef = {
    val cached = feature.getUserData.get(SortValueKey)
    if (cached != null || feature.getUserData.containsKey(SortValueNullKey)) { cached } else { expression.evaluate(feature) }
  }

  /**
   * Evaluates the sort value for a feature and caches it in the feature, so that it's not re-evaluated every
   * time the feature is compared. Also verifies that the value is a type that we can sort on.
   *
   * @param feature feature, must be mutable
   * @param expression sort expression
   * @return the feature
   */
  def cacheSortValue(feature: SimpleFeature, expression: Expression): SimpleFeature = {
    val value = expression.evaluate(feature)
    if (value == null) {
      feature.getUserData.put(SortValueNullKey, java.lang.Boolean.TRUE)
    } else {
      checkType(value.getClass, expression)
      feature.getUserData.put(SortValueKey, value)
    }
    feature
  }

  // note: we only sort on types that we can record bounds for, as the bounds are needed to merge files incrementally
  private def checkType(binding: Class[_], expression: Expression): Unit = {
    if (!Types.exists(_.binding.isAssignableFrom(binding))) {
      throw new IllegalArgumentException(
        s"Sort expression must evaluate to one of ${Types.map(_.name).mkString(", ")}, but got ${binding.getName}: " +
            ECQL.toCQL(expression))
    }
  }

  /**
   * Gets the expression for a sort
   *
   * @param sort sort, as ECQL
   * @return
   */
  def expression(sort: String): Expression = ECQL.toExpression(sort)

  /**
   * Read the sort metadata from a parquet file footer
   *
   * @param metadata file key-value metadata
   * @return
   */
  def read(metadata: java.util.Map[String, String]): Option[SortMetadata] = {
    Option(metadata.get(SortKey)).filter(s => Try(ECQL.toExpression(s)).isSuccess).map { sort =>
      val nulls = java.lang.Boolean.parseBoolean(metadata.get(SortNullsKey))
      val typed = for {
        name <- Option(metadata.get(SortTypeKey))
        min  <- Option(metadata.get(SortMinKey))
        max  <- Option(metadata.get(SortMaxKey))
        tpe  <- Types.find(_.name == name)
        lo   <- Try(tpe.decode(min)).toOption
        hi   <- Try(tpe.decode(max)).toOption
      } yield {
        SortBounds(Some(tpe.name), lo, if (nulls) { null } else { hi })
      }
      // note: if there's a type we can't read, then we don't know the bounds, even if there are nulls
      val bounds = typed.orElse(if (nulls && !metadata.containsKey(SortTypeKey)) { Some(SortBounds(None, null, null)) } else { None })
      SortMetadata(sort, bounds)
    }
  }

  /**
   * Tracks the bounds of the sort expression for the features written to a file
   *
   * @param sort sort expression, as ECQL
   */
  class SortObserver(sort: String) extends FileSystemObserver {

    private val expression = SortMetadata.expression(sort)

    private var tpe: SortType[AnyRef] = _
    private var min: AnyRef = _
    private var max: AnyRef = _
    private var nulls = false

    override def apply(feature: SimpleFeature): Unit = {
      val value = sortValue(feature, expression)
      if (value == null) {
        nulls = true
      } else if (tpe == null) {
        checkType(value.getClass, expression)
        tpe = Types.find(_.binding.isInstance(value)).get.asInstanceOf[SortType[AnyRef]]
        min = value
        max = value
      } else if (!tpe.binding.isInstance(value)) {
        throw new IllegalArgumentException(
          s"Sort expression evaluates to more than one type (${tpe.binding.getName} and ${value.getClass.getName}): $sort")
      } else if (SortValueOrdering.compare(min, value) > 0) {
        min = value
      } else if (SortValueOrdering.compare(max, value) < 0) {
        max = value
      }
    }

    /**
     * Gets the file metadata for the sort
     *
     * @return
     */
    def metadata(): java.util.Map[String, String] = {
      val map = new java.util.HashMap[String, String]()
      map.put(SortKey, sort)
      if (tpe != null) {
        map.put(SortTypeKey, tpe.name)
        map.put(SortMinKey, tpe.encode(min))
        map.put(SortMaxKey, tpe.encode(max))
      }
      if (nulls) {
        map.put(SortNullsKey, "true")
      }
      map
    }

    override def flush(): Unit = {}
    override def close(): Unit = {}
  }

  private case class SortType[T <: AnyRef](name: String, binding: Class[T], encode: T => String, decode: String => T)
}
