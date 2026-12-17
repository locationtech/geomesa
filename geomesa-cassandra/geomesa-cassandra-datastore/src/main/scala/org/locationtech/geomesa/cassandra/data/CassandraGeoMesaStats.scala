/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.cql.{ResultSet, Row, SimpleStatement}
import com.datastax.oss.driver.api.core.{ConsistencyLevel, CqlSession}
import org.geotools.api.feature.simple.SimpleFeatureType
import org.locationtech.geomesa.index.api.IndexAdapter
import org.locationtech.geomesa.index.metadata.MetadataSerializer
import org.locationtech.geomesa.index.stats.GeoMesaStats.{GeoMesaStatWriter, StatUpdater}
import org.locationtech.geomesa.index.stats.MetadataBackedStats.{StatsMetadataSerializer, WritableStat}
import org.locationtech.geomesa.index.stats.{MetadataBackedStats, NoopStatUpdater, Stat}
import org.locationtech.geomesa.utils.geotools.GeoToolsDateFormat

import java.nio.ByteBuffer
import java.time.{Instant, ZoneOffset}
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import scala.util.control.NonFatal

/**
 * Cassandra stats implementation. Stats are stored in a separate table. They are calculated by `stats-analyze`
 * (i.e. `writer.analyze`), and are updated when features are written or deleted, unless the schema is configured to
 * only use `stats-analyze` - see `CassandraGeoMesaStats.StatsUpdateKey`.
 *
 * Ingest updates are only applied once a schema has complete stats, i.e. it was created with stats enabled, or
 * it has been analyzed since. Otherwise, the stats would only reflect the data written afterwards.
 *
 * Updates are merged with the stored values by reading and re-writing them. Merges are serialized within a data store
 * instance, but concurrent merges from different data store instances (e.g. separate processes) may lose an update.
 * Re-running `stats-analyze` corrects the stats.
 *
 * @param ds data store
 * @param metadata stats metadata
 */
class CassandraGeoMesaStats(ds: CassandraDataStore, val metadata: CassandraGeoMesaStats.CassandraStatsMetadata)
    extends MetadataBackedStats(ds, metadata) {

  import CassandraGeoMesaStats._
  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  // locks per schema, which serialize stats writes in this data store so that concurrent merges don't lose updates
  private val locks = new ConcurrentHashMap[String, AnyRef]()

  override val writer: GeoMesaStatWriter = new CassandraStatWriter()

  /**
   * Authoritative writes, i.e. from analyzing or renaming a schema. Existing values are overwritten, regardless of
   * the merge flag, and errors are propagated to the caller, so that e.g. a rename doesn't remove the source
   * values of a failed write
   *
   * @param typeName simple feature type name
   * @param stats stats to write
   */
  override protected def write(typeName: String, stats: Seq[WritableStat]): Unit = {
    locks.computeIfAbsent(typeName, _ => new Object()).synchronized {
      // note: keys are written one at a time - a single batch could exceed cassandra's batch size limit
      try { metadata.insert(typeName, stats.map(s => s.key -> s.stat).toMap) } catch {
        case NonFatal(e) => invalidate(typeName, stats); throw e
      }
    }
  }

  /**
   * Ingest updates, which are merged with the stored values. Errors are logged and the update is dropped, instead
   * of being retried by the updater, which could count the keys that were already written twice. `stats-analyze`
   * corrects the values
   *
   * @param sft simple feature type of the stat updater
   * @param stats stats to merge
   */
  override protected def update(sft: SimpleFeatureType, stats: Seq[WritableStat]): Unit = {
    val typeName = sft.getTypeName
    locks.computeIfAbsent(typeName, _ => new Object()).synchronized {
      try {
        // read every value before writing any of them
        val values = stats.map { s =>
          // read without the cache, so that we see the latest value, including writes from other data stores
          // deletes are merged as negative counts, which shouldn't result in negative values even if the stored
          // value is missing or incomplete (e.g. after a failed write). note: the clamp modifies the merged
          // stat in place, which is either a new object, or the updater's tracked stat (which is reset after
          // flushing)
          s.key -> nonNegative(metadata.read(typeName, s.key, cache = false).map(_ + s.stat).getOrElse(s.stat))
        }
        metadata.insert(typeName, values.toMap)
      } catch {
        case NonFatal(e) =>
          invalidate(typeName, stats)
          logger.error(s"Error updating stats for schema '$typeName':", e)
      }
    }
  }

  /**
   * Marks the stats of a schema as complete, i.e. calculated from the full data set (or empty, for a new schema),
   * so that they can be updated on ingest
   *
   * @param sft simple feature type
   */
  def markComplete(sft: SimpleFeatureType): Unit = {
    val date = GeoToolsDateFormat.format(Instant.now().atZone(ZoneOffset.UTC))
    val insert = s"INSERT INTO ${ds.config.catalog} (sft, key, value) VALUES (?, ?, ?)"
    marker(insert, sft.getTypeName, StatsCompleteKey, date)
  }

  /**
   * Removes the 'complete' marker, so that the stats aren't updated on ingest until the schema is analyzed again
   *
   * @param sft simple feature type
   */
  def clearComplete(sft: SimpleFeatureType): Unit =
    marker(s"DELETE FROM ${ds.config.catalog} WHERE sft = ? AND key = ?", sft.getTypeName, StatsCompleteKey)

  /**
   * Checks whether the stats for a schema are complete, i.e. calculated from the full data set and kept up to date
   * since then
   *
   * @param sft simple feature type
   * @return
   */
  private def isComplete(sft: SimpleFeatureType): Boolean = {
    val select = s"SELECT value FROM ${ds.config.catalog} WHERE sft = ? AND key = ?"
    marker(select, sft.getTypeName, StatsCompleteKey).one() != null
  }

  /**
   * Executes a statement on the 'complete' marker. The marker is stored in the catalog table, but is read and written
   * directly at LOCAL_QUORUM, like the stats, independent of the configured query consistency and without caching,
   * so that all writers agree on whether to update the stats
   *
   * @param cql statement
   * @param values bound values
   * @return
   */
  private def marker(cql: String, values: AnyRef*): ResultSet = {
    val result = ds.session.execute(SimpleStatement.newInstance(cql, values: _*).setConsistencyLevel(LocalQuorum))
    // the marker is also read through the catalog metadata (e.g. when renaming a schema), so clear any cached value
    ds.metadata.invalidateCache(values.head.toString, StatsCompleteKey)
    result
  }

  /**
   * Removes stats from the cache, in case they weren't written. The values are inserted into the cache before writing,
   * and the keys are written one at a time, so a failed write may leave cached values that weren't persisted
   *
   * @param typeName type name
   * @param stats stats
   */
  private def invalidate(typeName: String, stats: Seq[WritableStat]): Unit =
    stats.foreach(s => metadata.invalidateCache(typeName, s.key))

  class CassandraStatWriter extends MetadataStatWriter {

    override def analyze(sft: SimpleFeatureType): Seq[Stat] = {
      if (!sft.statsEnabled) {
        // stats are only cleared on schema removal if they are enabled, so don't write any
        logger.warn(s"Stats are disabled for schema '${sft.getTypeName}' - skipping analysis")
        Seq.empty
      } else {
        val stats = super.analyze(sft)
        // mark the stats as complete, i.e. calculated from the full data set
        markComplete(sft)
        stats
      }
    }

    override def updater(sft: SimpleFeatureType): StatUpdater = {
      if (!sft.statsEnabled) { NoopStatUpdater } else {
        try {
          if (!updateOnIngest(sft)) {
            NoopStatUpdater
          } else if (isComplete(sft)) {
            new CassandraStatUpdater(sft)
          } else {
            logger.debug(s"Not updating stats for schema '${sft.getTypeName}' until it has been analyzed")
            NoopStatUpdater
          }
        } catch {
          // stats are best-effort - don't fail the feature write
          case NonFatal(e) =>
            logger.error(s"Error configuring stats for schema '${sft.getTypeName}' - stats will not be updated:", e)
            NoopStatUpdater
        }
      }
    }
  }

  /**
   * Stat updater that logs errors instead of failing the feature write. The stats can be corrected by re-running
   * `stats-analyze`
   *
   * @param sft simple feature type
   */
  class CassandraStatUpdater(sft: SimpleFeatureType) extends MetadataStatUpdater(sft) {

    override def flush(): Unit = {
      try { super.flush() } catch {
        case NonFatal(e) => logger.error(s"Error updating stats for schema '${sft.getTypeName}':", e)
      }
    }

    override def close(): Unit = {
      try { super.close() } catch {
        case NonFatal(e) => logger.error(s"Error updating stats for schema '${sft.getTypeName}':", e)
      }
    }
  }
}

object CassandraGeoMesaStats {

  /**
   * Catalog metadata key recording that the stats for a schema are complete, i.e. calculated from the full data set
   * (by `stats-analyze`, or for an empty schema on creation) and kept up to date on ingest since then, with the time
   * they were calculated
   */
  val StatsCompleteKey = "stats-complete"

  private val LocalQuorum = ConsistencyLevel.LOCAL_QUORUM

  /**
   * Schema user data key that configures how stats are kept up to date:
   *
   *   - `ingest` (default): stats are updated when features are written or deleted, and `stats-analyze`
   *     re-calculates them
   *   - `analyze`: stats are only calculated by `stats-analyze`
   */
  val StatsUpdateKey = "geomesa.cassandra.stats.update"

  val StatsUpdateIngest = "ingest"
  val StatsUpdateAnalyze = "analyze"

  /**
   * Checks whether stats are updated on ingest, based on the schema user data
   *
   * @param sft simple feature type
   * @return
   */
  def updateOnIngest(sft: SimpleFeatureType): Boolean = updateMode(sft) == StatsUpdateIngest

  /**
   * Validates the stats update setting in the schema user data, and normalizes it (e.g. lower case)
   *
   * @param sft simple feature type
   */
  def normalizeUpdateMode(sft: SimpleFeatureType): Unit = {
    if (sft.getUserData.containsKey(StatsUpdateKey)) {
      sft.getUserData.put(StatsUpdateKey, updateMode(sft))
    }
  }

  private def updateMode(sft: SimpleFeatureType): String = {
    // schemas created before this setting existed default to ingest, once they have been analyzed
    Option(sft.getUserData.get(StatsUpdateKey)).map(_.toString.trim.toLowerCase(Locale.US)) match {
      case None | Some(StatsUpdateIngest) => StatsUpdateIngest
      case Some(StatsUpdateAnalyze) => StatsUpdateAnalyze
      case Some(v) =>
        throw new IllegalArgumentException(
          s"Invalid value for '$StatsUpdateKey': '$v' - expected '$StatsUpdateIngest' or '$StatsUpdateAnalyze'")
    }
  }

  def apply(ds: CassandraDataStore): CassandraGeoMesaStats = {
    val table = {
      val full = s"${ds.config.catalog}_stats"
      if (full.lengthCompare(CassandraIndexAdapter.TableNameLimit) <= 0) { full } else {
        IndexAdapter.truncateTableName(full, CassandraIndexAdapter.TableNameLimit)
      }
    }
    new CassandraGeoMesaStats(ds, new CassandraStatsMetadata(ds.session, table, new StatsMetadataSerializer(ds)))
  }

  /**
   * Stats table. Values are stored as blobs, and reads and writes use `LOCAL_QUORUM`, independent of the
   * configured query consistency. The table never expires rows, even if feature expiration is enabled
   *
   * @param session session
   * @param table table name
   * @param serializer serializer
   */
  class CassandraStatsMetadata(session: CqlSession, table: String, serializer: MetadataSerializer[Stat])
      extends CassandraBackedMetadata[Stat](session, table, serializer, Some(ConsistencyLevel.LOCAL_QUORUM)) {

    override protected def createBackup(table: String): CassandraBackedMetadata[Stat] =
      new CassandraStatsMetadata(session, table, serializer)

    override protected def valueType: String = "blob"

    override protected def tableOptions: String = " WITH default_time_to_live = 0"

    override protected def toColumn(value: Array[Byte]): AnyRef = ByteBuffer.wrap(value)

    override protected def fromColumn(row: Row): Array[Byte] = {
      val buffer = row.getByteBuffer("value")
      val bytes = Array.ofDim[Byte](buffer.remaining())
      buffer.duplicate().get(bytes)
      bytes
    }

    override protected def writeStatement(statement: SimpleStatement): SimpleStatement =
      statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)
  }
}
