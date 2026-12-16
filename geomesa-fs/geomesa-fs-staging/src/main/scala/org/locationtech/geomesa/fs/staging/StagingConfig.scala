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
import org.geotools.filter.visitor.DuplicatingFilterVisitor
import org.locationtech.geomesa.features.SerializationOption
import org.locationtech.geomesa.features.kryo.KryoFeatureSerializer
import org.locationtech.geomesa.features.kryo.impl.KryoFeatureSerialization
import org.locationtech.geomesa.fs.staging.StagingConfig.Compression.Compression
import org.locationtech.geomesa.fs.staging.StagingConfig.Durability.Durability
import org.locationtech.geomesa.fs.staging.StagingConfig.SortConfig
import org.locationtech.geomesa.fs.staging.StagingConfig.Storage.Storage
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
 * @param tablespace tablespace used for new tables, if any
 * @param storage where features are stored in new tables
 */
class StagingConfig(
    val sft: SimpleFeatureType,
    val schemes: Seq[PartitionScheme],
    val sort: Option[SortConfig],
    val durability: Durability,
    val compression: Compression,
    val tablespace: Option[String],
    val storage: Storage) {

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

  /**
   * Tablespace used for the staging tables - the tablespace must already exist. This can be changed after the
   * schema has been created, which will only affect new tables
   */
  val TablespaceKey = "geomesa.staging.tablespace"

  /**
   * Where features are stored in the staging tables, one of 'external' or 'inline'. This can be changed after
   * the schema has been created, which will only affect new tables
   */
  val StorageKey = "geomesa.staging.storage"

  // keys that keep their existing value in a schema update, if they aren't specified
  // note: the partition schemes are handled separately, as they are kept in their resolved form
  private val ConfigKeys = Seq(SortKey, DurabilityKey, CompressionKey, TablespaceKey, StorageKey)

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
   * Where the serialized feature is stored in a staging table
   */
  object Storage extends Enumeration {
    type Storage = Value

    /**
     * Features that are still over about 2kB, after any compression, are stored out of line, in the table's
     * TOAST relation, and fetched one at a time when the table is read. Sorting moves only the sort key and a
     * pointer, so a large sort uses little memory, but reading the sorted features back is a random read per
     * feature.
     *
     * Note that this is where a feature is placed, and not the PostgreSQL column storage of the same name
     */
    val External: Value = Value("external")

    /**
     * Features are kept in the table's rows where they fit, after any compression, which is generally up to
     * about 8kB, so that a table is read sequentially. Sorting moves whole features, so
     * `staging.export.work.mem` should be large enough to hold a partition or the sort will spill to disk.
     * Features that don't fit in a row are still stored out of line
     */
    val Inline: Value = Value("inline")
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
    val names = Option(userData.get(SchemeKey).asInstanceOf[String]).filter(_.split(",").exists(_.trim.nonEmpty)).getOrElse {
      throw new IllegalArgumentException(s"Partition scheme must be specified with the user data key '$SchemeKey'")
    }
    val schemes = loadSchemes(sft, names)
    if (!schemes.exists(_.isInstanceOf[TemporalScheme])) {
      throw new IllegalArgumentException(s"At least one date-based partition scheme is required, but found: $names")
    }
    val sort = Option(userData.get(SortKey).asInstanceOf[String]).filter(_.trim.nonEmpty).map { ecql =>
      val expression = try { ECQL.toExpression(ecql) } catch {
        case NonFatal(e) => throw new IllegalArgumentException(s"Invalid sort expression '$ecql':", e)
      }
      SortConfig(ecql, expression, sortType(sft, expression))
    }
    val durability = enumerated(sft, DurabilityKey, "durability", Durability)(Durability.Async)
    val compression = enumerated(sft, CompressionKey, "compression", Compression)(Compression.None)
    val tablespace = Option(userData.get(TablespaceKey).asInstanceOf[String]).map(_.trim).filter(_.nonEmpty)
    val storage = enumerated(sft, StorageKey, "storage", Storage)(Storage.External)
    new StagingConfig(sft, schemes, sort, durability, compression, tablespace, storage)
  }

  /**
   * Gets an enumerated configuration value, ignoring case and surrounding whitespace
   *
   * @param sft simple feature type
   * @param key user data key
   * @param name name of the configuration, for error messages
   * @param enumeration valid values
   * @param default value to use if the key is missing or empty
   * @return
   */
  private def enumerated(sft: SimpleFeatureType, key: String, name: String, enumeration: Enumeration)
      (default: enumeration.Value): enumeration.Value = {
    Option(sft.getUserData.get(key).asInstanceOf[String]).map(_.trim).filter(_.nonEmpty).fold(default) { value =>
      enumeration.values.find(_.toString == value.toLowerCase(Locale.US)).getOrElse {
        throw new IllegalArgumentException(
          s"Invalid $name '$value' - valid values are: ${enumeration.values.mkString(", ")}")
      }
    }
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
    normalized(copy)
  }

  /**
   * Validates an update to a feature type, and populates any configuration that isn't specified in the update
   * with the existing values.
   *
   * Updates are restricted to changes that don't affect features that have already been written, which are
   * serialized by attribute position, or the tables that they are stored in:
   *
   *  - attributes may be appended to the end of the feature type
   *  - attributes may be renamed, other than the attributes that are used for partitioning (as the partitions
   *    are identified by attribute name)
   *  - the tablespace and the storage may be changed, which only affects new tables
   *  - user data that isn't used by the staging store may be changed
   *
   * @param existing existing configuration
   * @param update updated simple feature type
   * @throws UnsupportedOperationException if the update is not supported
   * @return
   */
  def update(existing: StagingConfig, update: SimpleFeatureType): StagingConfig = {
    val previous = existing.sft
    if (update.getTypeName != previous.getTypeName) {
      throw new UnsupportedOperationException(
        s"Renaming a feature type is not supported: '${previous.getTypeName}' changed to '${update.getTypeName}'")
    }
    if (update.getAttributeCount < previous.getAttributeCount) {
      throw new UnsupportedOperationException(
        "Removing attributes is not supported - attributes may only be renamed, or added to the end of the feature type")
    }
    // the existing attributes, with the corresponding attributes in the update
    val descriptors = Seq.tabulate(previous.getAttributeCount)(i => previous.getDescriptor(i) -> update.getDescriptor(i))
    // note: this includes changing to a more general type, as that may not work with the existing sort or partition schemes
    val types = descriptors.collect {
      case (from, to) if from.getType.getBinding != to.getType.getBinding =>
        s"${from.getLocalName} from ${from.getType.getBinding.getName} to ${to.getType.getBinding.getName}"
    }
    if (types.nonEmpty) {
      throw new UnsupportedOperationException(s"Changing the type of an attribute is not supported: ${types.mkString(", ")}")
    }
    // verify that features that have already been written can be read with the new type
    val serialization = descriptors.collect {
      case (from, to) if KryoFeatureSerialization.writer(from) != KryoFeatureSerialization.writer(to) => from.getLocalName
    }
    if (serialization.nonEmpty) {
      throw new UnsupportedOperationException(
        s"Changing the serialization of an attribute is not supported: ${serialization.mkString(", ")}")
    }
    val renames = descriptors.collect {
      case (from, to) if from.getLocalName != to.getLocalName => from.getLocalName -> to.getLocalName
    }.toMap
    // note: we check this up front, as the partition schemes can't be loaded if their attributes don't exist
    val partitioning = existing.schemes.map(_.attribute).distinct.filter(renames.contains)
    if (partitioning.nonEmpty) {
      throw new UnsupportedOperationException(
        "Renaming the attributes used for partitioning is not supported: " +
            partitioning.map(a => s"'$a' changed to '${renames(a)}'").mkString(", "))
    }
    // the existing sort, updated for any renamed attributes
    val sort = existing.sort.map(s => ECQL.toCQL(rename(s.expression, renames)))

    val copy = SimpleFeatureTypes.copy(update)
    ConfigKeys.foreach { key =>
      if (!copy.getUserData.containsKey(key) && previous.getUserData.containsKey(key)) {
        copy.getUserData.put(key, previous.getUserData.get(key))
      }
    }
    // note: as with the sort, an unchanged default date refers to the attribute name before it was renamed
    previous.getDtgField.filter(copy.getDtgField.contains).flatMap(renames.get).foreach(copy.setDtgField)
    // note: the existing schemes may have been configured without an attribute, in which case they use the default
    // date or geometry of the feature type. since those may not be the same in the update, we use the fully
    // resolved schemes, which always include the attribute. this applies if the schemes aren't specified in the
    // update, or if they're unchanged from the existing configuration but would now resolve differently -
    // otherwise, we don't modify the schemes as they were originally configured
    val schemes = existing.schemes.map(_.name)
    val resolve = Option(update.getUserData.get(SchemeKey)) match {
      case None => true
      case Some(s) if s == previous.getUserData.get(SchemeKey) =>
        try { loadSchemes(copy, s.asInstanceOf[String]).map(_.name) != schemes } catch { case NonFatal(_) => true }
      case Some(_) => false // the schemes have been changed, which is validated below
    }
    if (resolve) {
      copy.getUserData.put(SchemeKey, schemes.mkString(","))
    }
    // note: an unchanged sort refers to the attribute names before they were renamed. we only replace it if
    // it's affected by the renames, so that we don't modify the sort as it was originally configured
    if (copy.getUserData.get(SortKey) == previous.getUserData.get(SortKey) &&
        sort != existing.sort.map(s => ECQL.toCQL(s.expression))) {
      copy.getUserData.put(SortKey, sort.getOrElse(""))
    }

    val config = normalized(copy)

    if (config.schemes.map(_.name) != existing.schemes.map(_.name)) {
      throw new UnsupportedOperationException(
        "Changing the partition schemes is not supported: " +
            s"'${existing.schemes.map(_.name).mkString(",")}' changed to '${config.schemes.map(_.name).mkString(",")}'")
    }
    val updatedSort = config.sort.map(s => ECQL.toCQL(s.expression))
    if (updatedSort != sort || config.sort.map(_.sortType) != existing.sort.map(_.sortType)) {
      throw new UnsupportedOperationException(
        s"Changing the sort is not supported: '${sort.getOrElse("")}' changed to '${updatedSort.getOrElse("")}'")
    }
    if (config.durability != existing.durability) {
      throw new UnsupportedOperationException(
        s"Changing the durability is not supported: '${existing.durability}' changed to '${config.durability}'")
    }
    if (config.compression != existing.compression) {
      throw new UnsupportedOperationException(
        s"Changing the compression is not supported: '${existing.compression}' changed to '${config.compression}'")
    }
    config
  }

  /**
   * Loads the configuration for a feature type, and normalizes the enumerated values in its user data
   *
   * @param sft simple feature type, will be modified
   * @return
   */
  private def normalized(sft: SimpleFeatureType): StagingConfig = {
    val config = StagingConfig(sft)
    sft.getUserData.put(DurabilityKey, config.durability.toString)
    sft.getUserData.put(CompressionKey, config.compression.toString)
    sft.getUserData.put(StorageKey, config.storage.toString)
    config
  }

  /**
   * Loads partition schemes
   *
   * @param sft simple feature type
   * @param names comma-separated partition scheme names
   * @return
   */
  private def loadSchemes(sft: SimpleFeatureType, names: String): Seq[PartitionScheme] = {
    // note: sort by name to match the partitions created by the file system data store
    names.split(",").map(_.trim).filter(_.nonEmpty).toSeq.map(PartitionSchemeFactory.load(sft, _)).sortBy(_.name)
  }

  /**
   * Updates an expression for attributes that have been renamed
   *
   * @param expression expression
   * @param renames map of old attribute name to new attribute name
   * @return
   */
  private def rename(expression: Expression, renames: Map[String, String]): Expression = {
    if (renames.isEmpty) { expression } else {
      val visitor = new DuplicatingFilterVisitor() {
        override def visit(p: PropertyName, data: AnyRef): AnyRef =
          renames.get(p.getPropertyName).map(ff.property).getOrElse(super.visit(p, data))
      }
      expression.accept(visitor, null).asInstanceOf[Expression]
    }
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
