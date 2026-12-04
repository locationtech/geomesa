/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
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

/**
 * Cassandra stats implementation. Stats are stored in a separate table, and are only written by
 * `stats-analyze` (i.e. `writer.analyze`) - ingest does not update them
 *
 * @param ds data store
 * @param metadata stats metadata
 */
class CassandraGeoMesaStats(ds: CassandraDataStore, val metadata: CassandraGeoMesaStats.CassandraStatsMetadata)
    extends MetadataBackedStats(ds, metadata) {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  override val writer: GeoMesaStatWriter = new CassandraStatWriter()

  override protected def write(typeName: String, stats: Seq[WritableStat]): Unit = {
    // stats are only written by analyze, which overwrites any existing values
    metadata.insert(typeName, stats.map(s => s.key -> s.stat).toMap)
  }

  class CassandraStatWriter extends MetadataStatWriter {

    override def analyze(sft: SimpleFeatureType): Seq[Stat] = {
      if (!sft.statsEnabled) {
        // stats are only cleared on schema removal if they are enabled, so don't write any
        logger.warn(s"Stats are disabled for schema '${sft.getTypeName}' - skipping analysis")
        Seq.empty
      } else {
        val stats = super.analyze(sft)
        // mark the stats as complete, i.e. calculated from the full data set
        val date = GeoToolsDateFormat.format(Instant.now().atZone(ZoneOffset.UTC))
        ds.metadata.insert(sft.getTypeName, CassandraGeoMesaStats.StatsAnalyzedKey, date)
        stats
      }
    }

    // stats are not updated on ingest - they are only calculated by analyze
    override def updater(sft: SimpleFeatureType): StatUpdater = NoopStatUpdater
  }
}

object CassandraGeoMesaStats {

  /**
   * Catalog metadata key recording when the stats for a schema were last calculated from the full data set
   */
  val StatsAnalyzedKey = "stats-analyzed"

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
