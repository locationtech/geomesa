/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.expression.{Expression, Function, Literal, PropertyName}
import org.geotools.factory.CommonFactoryFinder
import org.geotools.filter.text.ecql.ECQL
import org.locationtech.geomesa.features.SerializationOption
import org.locationtech.geomesa.features.kryo.KryoFeatureSerializer
import org.locationtech.geomesa.fs.staging.StagingConfig.Compression.Compression
import org.locationtech.geomesa.fs.staging.StagingConfig.Durability.Durability
import org.locationtech.geomesa.fs.staging.StagingConfig.SortConfig
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionScheme.TemporalScheme
import org.locationtech.geomesa.fs.storage.core.schemes.{PartitionScheme, PartitionSchemeFactory}
import org.locationtech.geomesa.fs.storage.core.{Partition, StorageKeys}
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.jts.geom.Point

import java.time.{Instant, ZoneOffset, ZonedDateTime}
import java.util.{Date, Locale}
import scala.util.control.NonFatal

/**
 * Configuration for a feature type
 *
 * @param sft simple feature type, including all the configuration as user data
 * @param schemes partition schemes
 * @param sort sort config, if any
 * @param durability durability
 * @param compression compression of large features
 */
class StagingConfig(
    val sft: SimpleFeatureType,
    val schemes: Seq[PartitionScheme],
    val sort: Option[SortConfig],
    val durability: Durability,
    val compression: Compression) {

  // note: the fid is stored in a separate column
  val serializer: KryoFeatureSerializer =
    KryoFeatureSerializer(sft, SerializationOption.builder.withUserData.withoutId.withoutFidHints.build())

  private val temporal = schemes.collectFirst { case s: TemporalScheme => s }.getOrElse {
    throw new IllegalArgumentException("At least one date-based partition scheme is required")
  }
  private val temporalIndex = sft.indexOf(temporal.attribute)

  /**
   * Gets the partition for a feature
   *
   * @param feature feature
   * @return
   */
  def partition(feature: SimpleFeature): Partition = {
    try { Partition(schemes.map(_.getPartition(feature))) } catch {
      case NonFatal(e) =>
        throw new IllegalArgumentException(
          s"Could not determine the partition for feature '${feature.getID}' - the attributes used for " +
              s"partitioning must not be null (${schemes.map(_.attribute).distinct.mkString(", ")})", e)
    }
  }

  /**
   * Gets the time bounds of the partition for a feature
   *
   * @param feature feature
   * @return (start inclusive, end exclusive)
   */
  def bounds(feature: SimpleFeature): (Instant, Instant) = {
    val date = feature.getAttribute(temporalIndex).asInstanceOf[Date]
    val bounds = temporal.partition(ZonedDateTime.ofInstant(date.toInstant, ZoneOffset.UTC))
    (bounds.start.toInstant, bounds.end.toInstant)
  }
}

object StagingConfig {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  /**
   * Partition schemes, comma-separated - uses the same key and syntax as the FileSystem data store
   */
  val SchemeKey: String = StorageKeys.SchemeKey

  /**
   * An ECQL expression that is evaluated against each feature as it is written, and used to sort the
   * features in a partition when they are read back out. Use an empty string to disable sorting
   */
  val SortKey = "geomesa.staging.sort"

  /**
   * Durability of writes, one of 'sync', 'async' or 'unlogged'
   */
  val DurabilityKey = "geomesa.staging.durability"

  /**
   * Compression used for large features, one of 'none', 'lz4' or 'pglz'
   */
  val CompressionKey = "geomesa.staging.compression"

  private val ff = CommonFactoryFinder.getFilterFactory

  /**
   * Compression of large features (generally over 2kB) - smaller features are never compressed
   */
  object Compression extends Enumeration {
    type Compression = Value

    /**
     * Features are not compressed, which is the fastest option but uses the most disk
     */
    val None: Value = Value("none")

    /**
     * Features are compressed with lz4 - requires PostgreSQL 14 or later, built with lz4 support
     */
    val Lz4: Value = Value("lz4")

    /**
     * Features are compressed with pglz, which is slower than lz4 but always available
     */
    val Pglz: Value = Value("pglz")
  }

  /**
   * Durability of writes
   */
  object Durability extends Enumeration {
    type Durability = Value

    /**
     * Writes are flushed to disk before returning - nothing is lost on a database crash
     */
    val Sync: Value = Value("sync")

    /**
     * Writes return before they have been flushed to disk - a database crash may lose the most recent
     * writes (generally less than a second), but tables are not corrupted
     */
    val Async: Value = Value("async")

    /**
     * Tables are not written to the write-ahead log - a database crash will lose everything that hasn't
     * been exported, and tables are not replicated
     */
    val Unlogged: Value = Value("unlogged")
  }

  /**
   * Type of a sort value, which determines the database column type
   */
  object SortType extends Enumeration {
    type SortType = Value
    val Text, Long, Double, Timestamp, Bytes = Value

    // note: we use the 'C' collation for text so that it sorts by byte value, which is faster than
    // locale-aware comparison and is the correct ordering for encoded index values
    def sql(sortType: SortType): String = sortType match {
      case Text      => "text COLLATE \"C\""
      case Long      => "bigint"
      case Double    => "double precision"
      case Timestamp => "timestamp with time zone"
      case Bytes     => "bytea"
    }
  }

  /**
   * Sort configuration
   *
   * @param ecql the ecql sort expression
   * @param expression the sort expression
   * @param sortType type of the sort values
   */
  case class SortConfig(ecql: String, expression: Expression, sortType: SortType.SortType) {

    private val binding: Class[_] = sortType match {
      case SortType.Text      => classOf[String]
      case SortType.Long      => classOf[java.lang.Long]
      case SortType.Double    => classOf[java.lang.Double]
      case SortType.Timestamp => classOf[Date]
      case SortType.Bytes     => classOf[Array[Byte]]
    }

    /**
     * Evaluate the sort value for a feature
     *
     * @param feature feature
     * @return value, may be null
     */
    def evaluate(feature: SimpleFeature): AnyRef = expression.evaluate(feature, binding).asInstanceOf[AnyRef]
  }

  /**
   * Load the configuration for a feature type
   *
   * @param sft simple feature type, with all configuration specified
   * @return
   */
  def apply(sft: SimpleFeatureType): StagingConfig = {
    val userData = sft.getUserData
    val names = Option(userData.get(SchemeKey).asInstanceOf[String]).map(_.split(",").map(_.trim).filter(_.nonEmpty).toSeq)
    if (names.forall(_.isEmpty)) {
      throw new IllegalArgumentException(s"Partition scheme must be specified with the user data key '$SchemeKey'")
    }
    // note: sort by name to match the partitions created by the file system data store
    val schemes = names.get.map(PartitionSchemeFactory.load(sft, _)).sortBy(_.name)
    if (!schemes.exists(_.isInstanceOf[TemporalScheme])) {
      throw new IllegalArgumentException(
        s"At least one date-based partition scheme is required, but found: ${names.get.mkString(",")}")
    }
    val sort = Option(userData.get(SortKey).asInstanceOf[String]).filter(_.trim.nonEmpty).map { ecql =>
      val expression = try { ECQL.toExpression(ecql) } catch {
        case NonFatal(e) => throw new IllegalArgumentException(s"Invalid sort expression '$ecql':", e)
      }
      SortConfig(ecql, expression, sortType(sft, expression))
    }
    val durability = Option(userData.get(DurabilityKey).asInstanceOf[String]) match {
      case None => Durability.Async
      case Some(d) =>
        Durability.values.find(_.toString == d.toLowerCase(Locale.US)).getOrElse {
          throw new IllegalArgumentException(
            s"Invalid durability '$d' - valid values are: ${Durability.values.mkString(", ")}")
        }
    }
    val compression = Option(userData.get(CompressionKey).asInstanceOf[String]) match {
      case scala.None => Compression.None
      case Some(c) =>
        Compression.values.find(_.toString == c.toLowerCase(Locale.US)).getOrElse {
          throw new IllegalArgumentException(
            s"Invalid compression '$c' - valid values are: ${Compression.values.mkString(", ")}")
        }
    }
    new StagingConfig(sft, schemes, sort, durability, compression)
  }

  /**
   * Validates the configuration for a feature type, and populates any defaults. The result contains everything
   * needed to re-create the configuration.
   *
   * @param sft simple feature type
   * @return
   */
  def withDefaults(sft: SimpleFeatureType): StagingConfig = {
    val copy = SimpleFeatureTypes.copy(sft)
    if (!copy.getUserData.containsKey(SortKey)) {
      copy.getUserData.put(SortKey, defaultSort(copy).map(ECQL.toCQL).getOrElse(""))
    }
    val config = StagingConfig(copy)
    // normalize the enumerated values
    copy.getUserData.put(DurabilityKey, config.durability.toString)
    copy.getUserData.put(CompressionKey, config.compression.toString)
    config
  }

  /**
   * Gets the default sort, which is a z3 or xz3 value (if the feature type has both a geometry and a date),
   * falling back to a z2 or xz2 value (if there is no date), or the date (if there is no geometry).
   *
   * @param sft simple feature type
   * @return
   */
  private def defaultSort(sft: SimpleFeatureType): Option[Expression] = {
    val geom = Option(sft.getGeometryDescriptor)
    val dtg = sft.getDtgField
    val isPoints = geom.exists(_.getType.getBinding == classOf[Point])
    (geom.map(g => ff.property(g.getLocalName)), dtg.map(ff.property)) match {
      case (Some(g), Some(d)) => Some(ff.function(if (isPoints) { "z3_bytes" } else { "xz3_bytes" }, g, d))
      case (Some(g), None)    => Some(ff.function(if (isPoints) { "z2" } else { "xz2" }, g))
      case (None, Some(d))    => Some(d)
      case (None, None)       => None
    }
  }

  /**
   * Gets the type of values returned by a sort expression
   *
   * @param sft simple feature type
   * @param expression expression
   * @return
   */
  private def sortType(sft: SimpleFeatureType, expression: Expression): SortType.SortType = {
    val binding: Class[_] = expression match {
      case p: PropertyName =>
        val descriptor = sft.getDescriptor(p.getPropertyName)
        if (descriptor == null) {
          throw new IllegalArgumentException(
            s"Invalid sort expression - attribute '${p.getPropertyName}' does not exist in the feature type")
        }
        descriptor.getType.getBinding

      case f: Function =>
        expression.accept(new org.geotools.filter.visitor.DefaultFilterVisitor() {
          override def visit(p: PropertyName, data: AnyRef): AnyRef = {
            if (sft.getDescriptor(p.getPropertyName) == null) {
              throw new IllegalArgumentException(
                s"Invalid sort expression - attribute '${p.getPropertyName}' does not exist in the feature type")
            }
            data
          }
        }, null)
        val returns = Option(f.getFunctionName).map(_.getReturn)
        returns.filter(_ != null).map(r => r.getType: Class[_]).getOrElse(classOf[AnyRef])

      case l: Literal => Option(l.getValue).map(_.getClass).getOrElse(classOf[AnyRef])

      // math expressions
      case _ => classOf[java.lang.Double]
    }
    if (classOf[String].isAssignableFrom(binding)) {
      SortType.Text
    } else if (Seq(classOf[java.lang.Integer], classOf[java.lang.Long], classOf[java.lang.Short], classOf[java.lang.Byte]).exists(_.isAssignableFrom(binding))) {
      SortType.Long
    } else if (classOf[Number].isAssignableFrom(binding)) {
      SortType.Double
    } else if (classOf[Date].isAssignableFrom(binding)) {
      SortType.Timestamp
    } else if (classOf[Array[Byte]].isAssignableFrom(binding)) {
      SortType.Bytes
    } else {
      throw new IllegalArgumentException(
        s"Invalid sort expression '${ECQL.toCQL(expression)}' - the expression must evaluate to a string, " +
            s"number, date or byte array, but evaluates to: ${binding.getName}")
    }
  }
}
