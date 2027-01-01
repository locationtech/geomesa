/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage

import com.google.gson._
import com.typesafe.config.ConfigFactory
import org.apache.iceberg.{DataFile, Table}
import org.geotools.api.feature.simple.SimpleFeatureType
import org.geotools.api.filter.expression.Expression
import org.locationtech.geomesa.fs.storage.core.parquet.BloomFilterConfig
import org.locationtech.geomesa.index.conf.QueryProperties
import org.locationtech.geomesa.utils.conf.GeoMesaSystemProperties.SystemProperty
import org.locationtech.geomesa.utils.io.IsCloseable
import org.locationtech.geomesa.utils.text.Suffixes.Memory
import pureconfig.generic.semiauto.deriveConvert
import pureconfig.{ConfigConvert, ConfigSource}

import java.io.Closeable
import java.lang.reflect.Type
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

package object core {

  val CacheDurationProperty: SystemProperty = SystemProperty("geomesa.fs.file.cache.duration", "15 minutes")
  val FileValidationEnabled: SystemProperty = SystemProperty("geomesa.fs.validate.file", "false")

  val GeoMesaPropertyPrefix = "geomesa."

  implicit val TableIsCloseable: IsCloseable[Table] = (obj: Table) => Try(Option(obj).collect { case c: Closeable => c.close() })

  private val gson =
    new GsonBuilder()
      .registerTypeAdapter(classOf[PartitionKey], PartitionKey.PartitionKeySerializer)
      .registerTypeAdapter(classOf[Partition], Partition.PartitionSerializer)
      .disableHtmlEscaping()
      .create()

  implicit class RichConf(val conf: Map[String, String]) extends AnyRef {
    def getWriterMaxOpenPartitions: Int =
      conf.get(FileSystemStorage.WriterMaxOpenPartitions).fold(FileSystemStorage.WriterMaxOpenPartitionsDefault)(_.toInt)
  }

  object Metadata {

    val PropertyPrefix = s"${GeoMesaPropertyPrefix}props."

    val TargetFileSize = "target-file-size"

    def get(table: Table, key: String): Option[String] = Option(table.properties().get(s"$PropertyPrefix$key"))
    def set(table: Table, key: String, value: String): Unit = {
      val update = table.updateProperties()
      if (value == null) {
        update.remove(s"$PropertyPrefix$key")
      } else {
        update.set(s"$PropertyPrefix$key", value)
      }
      update.commit()
    }
  }

  /**
   * A partition
   *
   * @param values set of dimensions that make up the partition
   */
  case class Partition(values: Seq[PartitionKey]) {
    override lazy val toString: String = gson.toJson(this)
  }

  object Partition {

    val None: Partition = Partition(Seq.empty[PartitionKey])

    /**
     * Create a partition from a json-encoded string
     *
     * @param encoded json representation of the partition
     * @return
     */
    def apply(encoded: String): Partition = {
      try { gson.fromJson(encoded, classOf[Partition]) } catch {
        case NonFatal(e) => throw new RuntimeException(s"Invalid partition json: $encoded", e)
      }
    }

    /**
     * Json serializer for partitions
     */
    object PartitionSerializer extends JsonSerializer[Partition] with JsonDeserializer[Partition] {

      override def serialize(src: Partition, typeOfSrc: Type, context: JsonSerializationContext): JsonElement = {
        val array = new JsonArray(src.values.size)
        src.values.foreach { value =>
          array.add(context.serialize(value))
        }
        array
      }

      override def deserialize(json: JsonElement, typeOfT: Type, context: JsonDeserializationContext): Partition = {
        val array = json.getAsJsonArray
        val values = Seq.newBuilder[PartitionKey]
        var i = 0
        while (i < array.size()) {
          values += context.deserialize(array.get(i), classOf[PartitionKey])
          i += 1
        }
        Partition(values.result())
      }
    }
  }

  /**
   * A partition tag. A set of tags makes up a partition
   *
   * @param name partition scheme
   * @param value partition value
   */
  case class PartitionKey(name: String, value: String) {
    override lazy val toString: String = gson.toJson(this)
  }

  object PartitionKey {

    /**
     * Create a partition key from a json-encoded string
     *
     * @param encoded json representation of the partition key
     * @return
     */
    def apply(encoded: String): PartitionKey = {
      try { gson.fromJson(encoded, classOf[PartitionKey]) } catch {
        case NonFatal(e) => throw new RuntimeException(s"Invalid partition key json: $encoded", e)
      }
    }

    /**
     * Json serializer for partition keys
     */
    object PartitionKeySerializer extends JsonSerializer[PartitionKey] with JsonDeserializer[PartitionKey] {

      override def serialize(src: PartitionKey, typeOfSrc: Type, context: JsonSerializationContext): JsonElement = {
        val obj = new JsonObject()
        obj.addProperty("name", src.name)
        obj.addProperty("value", src.value)
        obj
      }

      override def deserialize(json: JsonElement, typeOfT: Type, context: JsonDeserializationContext): PartitionKey = {
        val obj = json.getAsJsonObject
        val name = obj.getAsJsonPrimitive("name").getAsString
        val value = obj.getAsJsonPrimitive("value").getAsString
        PartitionKey(name, value)
      }
    }
  }

  private lazy implicit val SchemeOptionsConvert: ConfigConvert[SchemeOptions] = deriveConvert[SchemeOptions]
  private lazy implicit val NamedOptionsConvert: ConfigConvert[NamedOptions] = deriveConvert[NamedOptions]

  object StorageKeys {
    val SchemeKey    = "geomesa.fs.scheme"
    val FileSizeKey  = "geomesa.fs.file-size"
    val ObserversKey = "geomesa.fs.observers"
    val BloomFiltersKey = "geomesa.fs.bloom-filters"
  }

  /**
   * Options for compacting a partition. Each compaction does a limited amount of work, but repeated compactions will
   * converge on a partition where the files are the target size, and, if sorting, where the files are sorted and
   * don't overlap each other.
   *
   * @param sortBy expression used to sort the features in the compacted files, if any. The sort is recorded in the
   *               metadata of each file, under the key `geomesa.fs.sort`. Files that are already sorted by the
   *               expression, according to their metadata, are merged instead of being fully sorted. Note that
   *               files are not validated to be sorted, so files that declare a sort must be correctly sorted.
   *               The expression must evaluate to a string, number, boolean, date, UUID or byte array.
   * @param maxFiles max number of files to compact in one operation. Any remaining files are left for
   *                 subsequent compactions.
   * @param deleteThreshold files are always re-written if the fraction of their rows that have been deleted is
   *                        greater than this threshold, from 0 to 1. Deleted rows are also removed whenever a
   *                        file is compacted for another reason. Use 0 to re-write any file that has deletes.
   * @param idleTime if set, a partition that has had data added to it more recently than this is considered to
   *                 still be being written to. In that case, only small files of a similar size are merged, and the
   *                 more expensive steps of merging the remaining small files, and merging files that overlap, are
   *                 deferred until the partition is idle.
   * @param sortMemory max memory to use for sorting features, in bytes, before spilling to disk. Note that this
   *                   applies to each compaction, so it should be reduced if running compactions concurrently. By
   *                   default, uses the system property `geomesa.sort.memory.threshold`, or else an eighth of the
   *                   max heap size.
   */
  case class CompactionOptions(
      sortBy: Option[Expression] = None,
      maxFiles: Int = 100,
      deleteThreshold: Double = 0.1,
      idleTime: Option[FiniteDuration] = None,
      sortMemory: Long = CompactionOptions.defaultSortMemory) {
    require(maxFiles > 1, s"Max files must be greater than 1: $maxFiles")
    require(deleteThreshold >= 0d && deleteThreshold <= 1d, s"Delete threshold must be between 0 and 1: $deleteThreshold")
    require(sortMemory > 0, s"Sort memory must be a positive number: $sortMemory")
  }

  object CompactionOptions {

    /**
     * The default memory to use for sorting, in bytes. Note that the sort may hold the features that are being
     * spilled to disk along with the next batch, so the default allows for that.
     *
     * @return
     */
    def defaultSortMemory: Long = QueryProperties.SortMemoryThreshold.toBytes.getOrElse(Runtime.getRuntime.maxMemory() / 8)
  }

  /**
   * Result of a compaction
   *
   * @param removed files that were replaced
   * @param added files that replaced them
   * @param pending true if there may be more files to compact, in which case the compaction should be run again.
   *                Each compaction is limited in what it does, so this will be true whenever files were compacted -
   *                once a compaction finds nothing left to do, it will be false.
   */
  case class CompactionResult(removed: Seq[DataFile], added: Seq[DataFile], pending: Boolean)

  /**
   * Implicit methods to set/retrieve storage configuration options in SimpleFeatureType user data
   *
   * @param sft simple feature type
   */
  implicit class RichSimpleFeatureType(val sft: SimpleFeatureType) extends AnyVal {
    import StorageKeys._

    def setScheme(names: String): Unit = sft.getUserData.put(SchemeKey, names)
    def removeScheme(): Option[Seq[String]] = {
      remove(SchemeKey).map { scheme =>
        // back compatible check for old json-serialized schemes
        if (scheme.trim.startsWith("{")) {
          try {
            def result(name: String, options: Map[String, String]): Seq[String] = {
              val opts = options.map { case (k, v) => s"$k=$v" }.mkString(":")
              name.split(",").toSeq.map(n => s"$n:$opts")
            }
            val source = ConfigSource.fromConfig(ConfigFactory.parseString(scheme))
            source.load[SchemeOptions] match {
              case Right(o) => result(o.scheme, o.options)
              case Left(_) =>
                val n = source.loadOrThrow[NamedOptions]
                result(n.name, n.options)
            }
          } catch {
            case NonFatal(e) => throw new RuntimeException(s"Could not parse legacy scheme options: $scheme", e)
          }
        } else {
          scheme.split(",").toSeq
        }
      }
    }

    def setTargetFileSize(size: String): Unit = {
      // validate input
      Memory.bytes(size).failed.foreach(e => throw new IllegalArgumentException("Invalid file size", e))
      sft.getUserData.put(FileSizeKey, size)
    }
    def removeTargetFileSize(): Option[Long] = {
      remove(FileSizeKey).map { s =>
        Memory.bytes(s) match {
          case Success(b) => b
          case Failure(e) => throw new IllegalArgumentException("Invalid file size", e)
        }
      }
    }

    def setBloomFilters(spec: String): Unit = {
      // validate input
      BloomFilterConfig.parse(sft, spec)
      sft.getUserData.put(BloomFiltersKey, spec)
    }
    def removeBloomFilters(): Seq[BloomFilterConfig] = remove(BloomFiltersKey).toSeq.flatMap(BloomFilterConfig.parse(sft, _))

    def setObservers(names: Seq[String]): Unit = sft.getUserData.put(ObserversKey, names.mkString(","))
    def getObservers: Seq[String] = {
      val obs = sft.getUserData.get(ObserversKey).asInstanceOf[String]
      if (obs == null || obs.isEmpty) { Seq.empty } else { obs.split(",") }
    }

    private def remove(key: String): Option[String] = Option(sft.getUserData.remove(key).asInstanceOf[String])
  }

  // kept around for back compatibility with encoded partition schemes
  private case class SchemeOptions(scheme: String, options: Map[String, String] = Map.empty)
  private case class NamedOptions(name: String, options: Map[String, String] = Map.empty)
}
