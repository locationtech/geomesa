/***********************************************************************
 * Copyright (c) 2017-2026 IBM
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core._
import org.geotools.api.data.Query
import org.geotools.api.feature.simple.SimpleFeatureType
import org.geotools.api.filter.Filter
import org.locationtech.geomesa.cassandra.data.CassandraDataStoreFactory.CassandraDataStoreConfig
import org.locationtech.geomesa.cassandra.schemaStatement
import org.locationtech.geomesa.index.geotools.GeoMesaDataStore
import org.locationtech.geomesa.index.index.attribute.AttributeIndex
import org.locationtech.geomesa.index.index.id.IdIndex
import org.locationtech.geomesa.index.index.z2.{XZ2Index, Z2Index}
import org.locationtech.geomesa.index.index.z3.{XZ3Index, Z3Index}
import org.locationtech.geomesa.index.metadata.{GeoMesaMetadata, MetadataStringSerializer}
import org.locationtech.geomesa.index.stats.MetadataBackedStats.StatsMetadataSerializer
import org.locationtech.geomesa.index.utils.DistributedLocking.LocalLocking
import org.locationtech.geomesa.index.utils.Explainer
import org.locationtech.geomesa.utils.concurrent.CachedThreadPool
import org.locationtech.geomesa.utils.conf.IndexId
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeOptions
import org.locationtech.geomesa.utils.geotools.converters.FastConverter
import org.locationtech.geomesa.utils.index.IndexCoverage

import scala.util.control.NonFatal

class CassandraDataStore(val session: CqlSession, override val config: CassandraDataStoreConfig)
    extends GeoMesaDataStore[CassandraDataStore](config) with LocalLocking {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  import scala.collection.JavaConverters._

  override val metadata: GeoMesaMetadata[String] =
    new CassandraBackedMetadata(session, config.catalog, MetadataStringSerializer, config.queries.consistency)

  override val adapter: CassandraIndexAdapter = new CassandraIndexAdapter(this)

  override val stats: CassandraGeoMesaStats = CassandraGeoMesaStats(this)

  override def getQueryPlan(query: Query, index: Option[String], explainer: Explainer): Seq[CassandraQueryPlan] =
    super.getQueryPlan(query, index, explainer).asInstanceOf[Seq[CassandraQueryPlan]]

  override private[geomesa] def getUpdateQuery(sft: SimpleFeatureType, filter: Filter): Query = {
    val query = super.getUpdateQuery(sft, filter)
    if (sft.isFeatureExpirationEnabled && sft.statsEnabled) {
      // the stats of features that expire are stored by expiration, so it's needed to remove features from the stats
      query.getHints.put(CassandraIndexAdapter.IncludeExpiration, java.lang.Boolean.TRUE)
    }
    query
  }

  override def delete(): Unit = {
    val tables = getTypeNames.flatMap(getAllIndexTableNames).distinct :+ config.catalog
    tables.toList.map(t => CachedThreadPool.submit(() => session.execute(schemaStatement(s"drop table $t")))).foreach(_.get)
    // the stats tables are only created once stats are written
    Seq(stats.metadata.catalog, stats.state.catalog).foreach { table =>
      session.execute(schemaStatement(s"drop table if exists $table"))
    }
  }

  override protected def preSchemaCreate(sft: SimpleFeatureType): Unit = {
    // feature ids are stored in a text column, so uuids can't be stored in their encoded (binary) form
    if (sft.isUuidEncoded) {
      logger.warn("UUID feature ID encoding is not supported by the Cassandra data store - disabling UUID encoding")
      sft.getUserData.put(SimpleFeatureTypes.Configs.FidsAreUuidEncoded, "false")
    }
    super.preSchemaCreate(sft)
    CassandraIndexAdapter.timeToLive(sft) // validate any feature expiration
    // update stats on ingest by default, and validate any configured value
    if (sft.statsEnabled && !sft.getUserData.containsKey(CassandraGeoMesaStats.StatsUpdateKey)) {
      sft.getUserData.put(CassandraGeoMesaStats.StatsUpdateKey, CassandraGeoMesaStats.StatsUpdateIngest)
    }
    CassandraGeoMesaStats.normalizeUpdateMode(sft)
  }

  override protected def onSchemaCreated(sft: SimpleFeatureType): Unit = {
    // a previous schema with the same name may have left a cached stats serializer, e.g. with other attributes
    resetStatsSerializer(sft.getTypeName)
    super.onSchemaCreated(sft)
    // remove any stats left from a previous schema with the same name, e.g. if removing it failed part way. this is
    // done for every new schema, as the stats are read even if they are disabled. if it fails, the schema is not
    // created, so its stats can't be marked as complete
    stats.clearComplete(sft.getTypeName)
    stats.writer.clear(sft)
    // the stats of a new schema are complete (i.e. empty), so they can be updated on ingest
    if (CassandraGeoMesaStats.ingestUpdates(sft)) {
      // create the stats table up front, instead of with the first ingest update of each writer
      stats.metadata.ensureTableExists()
      stats.markComplete(sft.getTypeName)
    }
  }

  override protected def preSchemaUpdate(sft: SimpleFeatureType, previous: SimpleFeatureType): Unit = {
    val rename = sft.getUserData.remove(SimpleFeatureTypes.Configs.UpdateRenameTables)
    if (FastConverter.convert(rename, classOf[java.lang.Boolean]) == java.lang.Boolean.TRUE) {
      logger.warn("Cassandra does not support renaming tables - disabling rename option")
    }
    sft.getUserData.put(SimpleFeatureTypes.Configs.UpdateRenameTables, java.lang.Boolean.FALSE)
    super.preSchemaUpdate(sft, previous)
    // keep the stats update setting if it isn't specified in the update, so it doesn't silently revert to the default
    if (!sft.getUserData.containsKey(CassandraGeoMesaStats.StatsUpdateKey)) {
      Option(previous.getUserData.get(CassandraGeoMesaStats.StatsUpdateKey))
          .foreach(sft.getUserData.put(CassandraGeoMesaStats.StatsUpdateKey, _))
    }
    CassandraGeoMesaStats.normalizeUpdateMode(sft)
    // validate any feature expiration - only if changed, so that existing schemas with an unsupported expiration
    // (e.g. shared tables) can still be updated
    if (sft.getFeatureExpiration != previous.getFeatureExpiration) {
      // noinspection ScalaDeprecation
      CassandraIndexAdapter.timeToLive(sft) // validates the expiration
      if (sft.isFeatureExpirationEnabled && sft.isTableSharing) {
        throw new IllegalArgumentException("Feature expiration is not supported for schemas with shared tables")
      }
    }
    // if the stats weren't being updated on ingest before, they are missing any changes since then, so wait for
    // them to be re-analyzed before updating them. this is done before the schema is updated, so that a failure
    // can't leave the schema updating stats that aren't complete. an analysis that started before the update
    // doesn't mark the stats as complete, as it wasn't analyzing a schema with ingest updates
    if (!CassandraGeoMesaStats.ingestUpdates(previous) && CassandraGeoMesaStats.ingestUpdates(sft)) {
      Seq(previous.getTypeName, sft.getTypeName).distinct.foreach(stats.clearComplete)
    }
  }

  override protected def onSchemaUpdated(sft: SimpleFeatureType, previous: SimpleFeatureType): Unit = {
    val names = Seq(previous.getTypeName, sft.getTypeName).distinct
    // re-load the stats serializer for the updated schema, e.g. with new attributes
    resetStatsSerializer(names: _*)
    try { super.onSchemaUpdated(sft, previous) } catch {
      case NonFatal(e) =>
        // the schema has been updated, but its stats may not have been moved to the new names yet, e.g. if
        // updating the indices failed, so stop updating them on ingest until the schema is analyzed again
        if (renamed(sft, previous)) {
          stats.clearCompleteAfter(e, names: _*)
        }
        throw e
    }
    // if the stats are no longer updated on ingest, remove the obsolete marker. if this fails, the marker is
    // ignored until it is removed when switching back to ingest updates
    if (!CassandraGeoMesaStats.ingestUpdates(sft) &&
        (CassandraGeoMesaStats.ingestUpdates(previous) || names.lengthCompare(1) > 0)) {
      names.foreach { name =>
        try { stats.clearComplete(name) } catch {
          case NonFatal(e) => logger.warn(s"Error removing the complete stats marker for schema '$name':", e)
        }
      }
    }
    // update the time-to-live of existing tables - note that this only affects rows written afterwards
    // this is done whenever an expiration is configured, so that tables created before expiration was supported
    // can be updated
    // noinspection ScalaDeprecation
    if ((sft.isFeatureExpirationEnabled || previous.isFeatureExpirationEnabled) && !sft.isTableSharing) {
      val ttl = CassandraIndexAdapter.timeToLive(sft)
      val keyspace = session.getKeyspace.flatMap(session.getMetadata.getKeyspace)
      manager.indices(sft).flatMap(_.getTableNames()).distinct.foreach { table =>
        if (keyspace.flatMap(_.getTable(table)).isPresent) {
          val alter = s"ALTER TABLE $table WITH default_time_to_live = $ttl"
          logger.debug(alter)
          session.execute(schemaStatement(alter))
        }
      }
    }
  }

  override protected def onSchemaDeleted(sft: SimpleFeatureType): Unit = {
    // remove the marker first, even if stats are disabled, so that a failure further on doesn't leave a schema
    // that updates stats which may have been partially removed
    try { stats.clearComplete(sft.getTypeName) } catch {
      case NonFatal(e) =>
        logger.error(s"Error removing the complete stats marker for schema '${sft.getTypeName}' - it will be " +
            "removed if a schema with the same name is created again:", e)
    }
    super.onSchemaDeleted(sft)
  }

  /**
   * Removes the cached stats serializers for the given type names, so that they're re-loaded from the current
   * schema. The serializers are cached per type name, and only see the attributes of the schema they were loaded for
   *
   * @param typeNames simple feature type names
   */
  private def resetStatsSerializer(typeNames: String*): Unit = {
    stats.metadata.serializer match {
      case s: StatsMetadataSerializer => typeNames.foreach(s.invalidate)
      case _ => // no-op
    }
  }

  /**
   * Checks whether a schema update renames the schema or any of its attributes
   *
   * @param sft updated simple feature type
   * @param previous previous simple feature type
   * @return
   */
  private def renamed(sft: SimpleFeatureType, previous: SimpleFeatureType): Boolean = {
    sft.getTypeName != previous.getTypeName ||
        previous.getAttributeDescriptors.asScala.zipWithIndex.exists { case (d, i) =>
          d.getLocalName != sft.getDescriptor(i).getLocalName
        }
  }

  override protected def transitionIndices(sft: SimpleFeatureType): Unit = {
    val dtg = sft.getDtgField.toSeq
    val geom = Option(sft.getGeomField).toSeq

    val indices = Seq.newBuilder[IndexId]
    val tableNameKeys = Seq.newBuilder[(String, String)]

    sft.getIndices.foreach {
      case id if id.name == IdIndex.name =>
        require(id.version == 1, s"Expected index version of 1 but got: $id")
        indices += id.copy(version = 3)
        tableNameKeys += ((s"table.${IdIndex.name}.v1", s"table.${IdIndex.name}.v3"))

      case id if id.name == Z3Index.name =>
        require(id.version <= 2, s"Expected index version of 1 or 2 but got: $id")
        indices += id.copy(attributes = geom ++ dtg, version = id.version + 3)
        tableNameKeys += ((s"table.${Z3Index.name}.v${id.version}", s"table.${Z3Index.name}.v${id.version + 3}"))

      case id if id.name == XZ3Index.name =>
        require(id.version == 1, s"Expected index version of 1 but got: $id")
        indices += id.copy(attributes = geom ++ dtg)

      case id if id.name == Z2Index.name =>
        require(id.version <= 2, s"Expected index version of 1 or 2 but got: $id")
        indices += id.copy(attributes = geom, version = id.version + 2)
        tableNameKeys += ((s"table.${Z2Index.name}.v${id.version}", s"table.${Z2Index.name}.v${id.version + 2}"))

      case id if id.name == XZ2Index.name =>
        require(id.version == 1, s"Expected index version of 1 but got: $id")
        indices += id.copy(attributes = geom)

      case id if id.name == AttributeIndex.name =>
        require(id.version <= 2, s"Expected index version of 1 or 2 but got: $id")
        val fields = geom ++ dtg
        sft.getAttributeDescriptors.asScala.foreach { d =>
          val index = d.getUserData.remove(AttributeOptions.OptIndex).asInstanceOf[String]
          if (index == null || index.equalsIgnoreCase("false") || index.equalsIgnoreCase(IndexCoverage.NONE.toString)) {
            // no-op
          } else if (java.lang.Boolean.valueOf(index) || index.equalsIgnoreCase(IndexCoverage.FULL.toString) ||
              index.equalsIgnoreCase(IndexCoverage.JOIN.toString)) {
            indices += id.copy(attributes = Seq(d.getLocalName) ++ fields, version = id.version + 4)
          } else {
            throw new IllegalStateException(s"Expected an index coverage or boolean but got: $index")
          }
        }
        tableNameKeys ++=
            Seq(s"table.${AttributeIndex.name}.v${id.version}", "tables.idx.attr.name")
                .map((_, s"table.${AttributeIndex.name}.v${id.version + 4}"))
    }

    sft.setIndices(indices.result)

    // update metadata keys for tables
    tableNameKeys.result.foreach { case (from, to) =>
      metadata.scan(sft.getTypeName, from, cache = false).foreach { case (key, name) =>
        metadata.insert(sft.getTypeName, to + key.substring(from.length), name)
        metadata.remove(sft.getTypeName, key)
      }
    }
  }
}
