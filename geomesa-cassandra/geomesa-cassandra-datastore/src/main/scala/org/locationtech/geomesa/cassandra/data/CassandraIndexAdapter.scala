/***********************************************************************
 * Copyright (c) 2017-2026 IBM
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
import com.datastax.oss.driver.api.core.servererrors.AlreadyExistsException
import com.datastax.oss.driver.api.querybuilder.QueryBuilder
import com.datastax.oss.driver.api.querybuilder.relation.Relation
import com.typesafe.scalalogging.{LazyLogging, StrictLogging}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.util.factory.Hints
import org.geotools.util.factory.Hints.ClassKey
import org.locationtech.geomesa.cassandra.{ColumnSelect, schemaStatement}
import org.locationtech.geomesa.cassandra.data.CassandraIndexAdapter.CassandraIndexWriter
import org.locationtech.geomesa.cassandra.data.CassandraQueryPlan.{EmptyPlan, StatementPlan}
import org.locationtech.geomesa.cassandra.index.CassandraColumnMapper
import org.locationtech.geomesa.cassandra.index.CassandraColumnMapper.{FeatureIdColumnName, SimpleFeatureColumnName}
import org.locationtech.geomesa.cassandra.utils.CassandraBatchScan.TimedRow
import org.locationtech.geomesa.features.SerializationOption
import org.locationtech.geomesa.features.kryo.KryoFeatureSerializer
import org.locationtech.geomesa.index.api.IndexAdapter.{BaseIndexWriter, RequiredVisibilityWriter}
import org.locationtech.geomesa.index.api.QueryPlan.IndexResultsToFeatures
import org.locationtech.geomesa.index.api.WritableFeature.FeatureWrapper
import org.locationtech.geomesa.index.api._
import org.locationtech.geomesa.index.planning.LocalQueryRunner.LocalProcessor
import org.locationtech.geomesa.index.utils.Explainer
import org.locationtech.geomesa.utils.conf.FeatureExpiration.{FeatureTimeExpiration, IngestTimeExpiration}
import org.locationtech.geomesa.utils.index.ByteArrays

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

class CassandraIndexAdapter(ds: CassandraDataStore) extends IndexAdapter[CassandraDataStore] with StrictLogging {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  override val tableNameLimit: Option[Int] = Some(CassandraIndexAdapter.TableNameLimit)

  override def createTable(
      index: GeoMesaFeatureIndex[_, _],
      partition: Option[String],
      splits: => Seq[Array[Byte]]): Unit = {
    val table = index.configureTableName(partition, tableNameLimit) // writes metadata for table name

    if (ds.session.getKeyspace.flatMap(ds.session.getMetadata.getKeyspace).flatMap(_.getTable(table)).isEmpty) {
      val columns = CassandraColumnMapper(index).columns
      require(columns.last.name == SimpleFeatureColumnName, s"Expected final column to be $SimpleFeatureColumnName")
      val (partitions, pks) = columns.dropRight(1).partition(_.partition) // drop serialized feature col
      val create = s"CREATE TABLE $table (${columns.map(c => s"${c.name} ${c.cType}").mkString(", ")}, " +
          s"PRIMARY KEY (${partitions.map(_.name).mkString("(", ", ", ")")}" +
          s"${if (pks.nonEmpty) { pks.map(_.name).mkString(", ", ", ", "")} else { "" }}))" +
          CassandraIndexAdapter.tableOptions(index.sft)
      logger.debug(create)
      try { ds.session.execute(schemaStatement(create)) } catch {
        case _: AlreadyExistsException => // ignore, another thread created it for us
      }
    }
  }

  override def renameTable(from: String, to: String): Unit =
    throw new UnsupportedOperationException("Cassandra does not support renaming tables")

  override def deleteTables(tables: Seq[String]): Unit = {
    tables.foreach { table =>
      val delete = s"DROP TABLE IF EXISTS $table"
      logger.debug(delete)
      ds.session.execute(schemaStatement(delete))
    }
  }

  override def clearTables(tables: Seq[String], prefix: Option[Array[Byte]]): Unit = {
    if (prefix.isDefined) {
      throw new IllegalArgumentException("Received a range in `clearTables` but table sharing should be disabled")
    }
    tables.foreach { table =>
      val truncate = s"TRUNCATE $table"
      logger.debug(truncate)
      ds.session.execute(schemaStatement(truncate))
    }
  }

  override def createQueryPlan(strategy: QueryStrategy): CassandraQueryPlan = {
    import org.locationtech.geomesa.index.conf.QueryHints.RichHints

    val processor = LocalProcessor(strategy.index.sft, strategy.hints, Some(ds.config.authProvider))

    val hints = strategy.hints

    if (strategy.keyRanges.isEmpty) { EmptyPlan(strategy, processor.reducer) } else {
      val mapper = CassandraColumnMapper(strategy.index)
      val selects = strategy.keyRanges.flatMap(mapper.select(_, strategy.tieredKeyRanges))
      // an unfiltered full table scan covers every other range, so only run it to avoid returning duplicate results
      val ranges = selects.find(_.clauses.isEmpty).map(Seq(_)).getOrElse(selects)
      // some ranges can't be selected in cassandra without 'allow filtering' (e.g. open-ended time periods), which
      // requires a full table scan - mark the strategy as a full table scan so that the query guards
      // (i.e. blocking full table scans) are applied to it
      val planStrategy = if (ranges.exists(r => r.clauses.isEmpty || r.allowFiltering)) {
        strategy.copy(keyRanges = CassandraIndexAdapter.FullTableKeyRange)
      } else {
        strategy
      }
      val tables = strategy.index.getTablesForQuery(strategy.filter.filter)
      val ks = Option(ds.session.getKeyspace.orElse(null)).map(_.asInternal())
      val expiration = CassandraIndexAdapter.includeExpiration(hints)
      val statements = tables.flatMap { table =>
        ranges.map { r =>
          val statement = CassandraIndexAdapter.statement(ks, table, r.clauses, r.allowFiltering, expiration)
          // if not configured, the driver default consistency will be used
          ds.config.queries.consistency.fold(statement)(statement.setConsistencyLevel)
        }
      }
      val threads = ds.config.queries.threads
      val project = hints.getProjection
      StatementPlan(ds, planStrategy, tables, statements, threads, strategy.ecql, processor, project)
    }
  }

  override def createWriter(
      sft: SimpleFeatureType,
      indices: Seq[GeoMesaFeatureIndex[_, _]],
      partition: Option[String],
      atomic: Boolean): CassandraIndexWriter = {
    require(!atomic, "Cassandra data store does not currently support atomic writes")
    val wrapper = WritableFeature.wrapper(sft, groups)
    if (sft.isVisibilityRequired) {
      new CassandraIndexWriter(ds, indices, wrapper, partition) with RequiredVisibilityWriter
    } else {
      new CassandraIndexWriter(ds, indices, wrapper, partition)
    }
  }

  override def getStrategyCost(strategy: FilterStrategy, explain: Explainer): Option[Long] =
    ds.stats.getCount(strategy.index.sft, strategy.primary.getOrElse(Filter.INCLUDE))
}

object CassandraIndexAdapter extends LazyLogging {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  val TableNameLimit = 48

  /**
   * Max time-to-live supported by Cassandra (20 years)
   */
  val MaxTimeToLive: Int = 20 * 365 * 24 * 60 * 60

  /**
   * Internal query hint to read when each feature expires, see `expires`
   */
  val IncludeExpiration = new ClassKey(classOf[java.lang.Boolean])

  // user data key that holds the expiration of a feature
  private val ExpirationKey = "geomesa.cassandra.expires"

  // column alias for the time-to-live of a feature
  private val TimeToLiveColumnName = "ttl"

  /**
   * Checks for the query hint to read when each feature expires
   *
   * @param hints query hints
   * @return
   */
  def includeExpiration(hints: Hints): Boolean = hints.get(IncludeExpiration) == java.lang.Boolean.TRUE

  /**
   * Gets the time that a feature expires, as stored in Cassandra. Only available for features that were queried with
   * the `IncludeExpiration` hint. Cassandra tracks expiration in whole seconds, based on the clock of the server, so
   * this may be off by a second or more if the feature was written or read across a tick, or if the clocks differ
   *
   * @param feature feature
   * @return expiration in millis since the java epoch, or None if the feature doesn't expire
   */
  def expires(feature: SimpleFeature): Option[Long] =
    Option(feature.getUserData.get(ExpirationKey).asInstanceOf[java.lang.Long]).map(_.longValue)

  /**
   * Gets the table-level time-to-live for a feature type, based on its feature expiration. Ingest-time
   * expiration maps to the Cassandra `default_time_to_live` table option. Attribute-based expiration doesn't use
   * a table-level time-to-live, as it's set per row when writing.
   *
   * @param sft simple feature type
   * @throws IllegalArgumentException if the feature expiration isn't supported
   * @return time-to-live in seconds, or 0 if no table-level expiration is configured
   */
  @throws(classOf[IllegalArgumentException])
  def timeToLive(sft: SimpleFeatureType): Int = {
    sft.getFeatureExpiration match {
      case None => 0
      case Some(IngestTimeExpiration(ttl)) =>
        // round up so that features never expire before the configured time
        val seconds = math.ceil(ttl.toMillis / 1000d).toLong
        if (seconds > MaxTimeToLive) {
          throw new IllegalArgumentException(
            s"Invalid feature expiration '$ttl': Cassandra supports a time-to-live of up to 20 years " +
                s"($MaxTimeToLive seconds)")
        }
        seconds.toInt
      case Some(_: FeatureTimeExpiration) => 0
      case Some(expiration) =>
        throw new IllegalArgumentException(s"Unexpected feature expiration: $expiration")
    }
  }

  /**
   * Gets the time-to-live for a feature with an attribute-based expiration.
   *
   * Note that expiration dates after 2038-01-19 are handled by the Cassandra expiration date overflow policy
   * (see CASSANDRA-14227), which rejects them by default for Cassandra versions before 5.0, or 5.0 running in a
   * storage compatibility mode
   *
   * @param expiration expiration
   * @param feature feature
   * @return time-to-live in seconds, capped at the max supported by Cassandra (20 years), or a non-positive value
   *         if the feature has already expired
   */
  def timeToLive(expiration: FeatureTimeExpiration, feature: SimpleFeature): Int = {
    val millis = expiration.expires(feature) - System.currentTimeMillis()
    // round up so that features never expire before the configured time
    math.min(math.ceil(millis / 1000d), MaxTimeToLive).toInt
  }

  /**
   * Table options used when creating index tables for a feature type
   *
   * @param sft simple feature type
   * @return CQL to append to a create table statement
   */
  private def tableOptions(sft: SimpleFeatureType): String = {
    sft.getFeatureExpiration match {
      // note: attribute-based expiration is set per row when writing
      case Some(_: IngestTimeExpiration) => s" WITH default_time_to_live = ${timeToLive(sft)}"
      case _ => ""
    }
  }

  // matches the key ranges that GeoMesaFeatureIndex uses to identify full table scans
  private val FullTableKeyRange: Seq[ScanRange[_]] = Seq(UnboundedRange(null))

  /**
   * Creates a select statement
   *
   * @param keyspace keyspace
   * @param table table
   * @param criteria where clauses
   * @param allowFiltering allow filtering
   * @param includeExpiration include the time-to-live of each feature
   * @return
   */
  def statement(
      keyspace: Option[String],
      table: String,
      criteria: Seq[ColumnSelect],
      allowFiltering: Boolean = false,
      includeExpiration: Boolean = false): SimpleStatement = {
    val from = QueryBuilder.selectFrom(keyspace.orNull, table)
    val columns = if (!includeExpiration) { from.all() } else {
      // note: cql doesn't support selecting a function along with '*'. these are the only columns that we read
      from.column(FeatureIdColumnName).column(SimpleFeatureColumnName)
        .ttl(SimpleFeatureColumnName).as(TimeToLiveColumnName)
    }
    val select = columns.where(
      criteria.flatMap { c =>
        val column = Relation.column(c.column.name)
        if (c.start == null) {
          if (c.end != null) {
            if (c.endInclusive) {
              Seq(column.isLessThanOrEqualTo(QueryBuilder.literal(c.end)))
            } else {
              Seq(column.isLessThan(QueryBuilder.literal(c.end)))
            }
          } else Seq.empty
        } else if (c.end == null) {
          if (c.startInclusive) {
            Seq(column.isGreaterThanOrEqualTo(QueryBuilder.literal(c.start)))
          } else {
            Seq(column.isGreaterThan(QueryBuilder.literal(c.start)))
          }
        } else if (c.start == c.end) {
          Seq(column.isEqualTo(QueryBuilder.literal(c.start)))
        } else {
          Seq(
            if (c.startInclusive) {
              column.isGreaterThanOrEqualTo(QueryBuilder.literal(c.start))
            } else {
              column.isGreaterThan(QueryBuilder.literal(c.start))
            },
            if (c.endInclusive) {
              column.isLessThanOrEqualTo(QueryBuilder.literal(c.end))
            } else {
              column.isLessThan(QueryBuilder.literal(c.end))
            }
          )
        }
      }: _*
    )
    if (allowFiltering) { select.allowFiltering().build() } else { select.build() }
  }

  /**
   * Converts rows to features, and adds the time that each feature expires. Rows must be selected with the
   * time-to-live, see `statement`
   *
   * @param toFeatures converts rows to features
   */
  class ExpirationToFeatures(toFeatures: Row => SimpleFeature) extends (TimedRow => SimpleFeature) {
    override def apply(result: TimedRow): SimpleFeature = {
      val feature = toFeatures(result.row)
      if (!result.row.isNull(TimeToLiveColumnName)) {
        // the time-to-live is relative to the current time in whole seconds, so drop the millis - otherwise, features
        // would always seem to expire later than they do
        val expires = (result.time / 1000 + result.row.getInt(TimeToLiveColumnName)) * 1000
        feature.getUserData.put(ExpirationKey, Long.box(expires))
      }
      feature
    }
  }

  class CassandraResultsToFeatures(_index: GeoMesaFeatureIndex[_, _], _sft: SimpleFeatureType)
      extends IndexResultsToFeatures[Row](_index, _sft) {

    def this() = this(null, null) // no-arg constructor required for serialization

    private var idSerializer: (Array[Byte], Int, Int, SimpleFeature) => String = _

    override def apply(result: Row): SimpleFeature = {
      val fid = {
        val bytes = result.get(FeatureIdColumnName, classOf[String]).getBytes(StandardCharsets.UTF_8)
        idSerializer.apply(bytes, 0, bytes.length, null)
      }
      val sf = result.getByteBuffer(SimpleFeatureColumnName)
      val bytes = Array.ofDim[Byte](sf.limit())
      sf.get(bytes)
      serializer.deserialize(fid, bytes)
    }

    override protected def createSerializer: KryoFeatureSerializer = {
      idSerializer = GeoMesaFeatureIndex.idFromBytes(index.sft)
      KryoFeatureSerializer(index.sft, SerializationOption.builder.`lazy`.withoutId.build())
    }
  }

  class CassandraIndexWriter(
      ds: CassandraDataStore,
      indices: Seq[GeoMesaFeatureIndex[_, _]],
      wrapper: FeatureWrapper[WritableFeature],
      partition: Option[String]
    ) extends BaseIndexWriter(indices, wrapper) with StrictLogging {

    // attribute-based expiration is set per row, while ingest-time expiration is a table option
    private val expiration = indices.headOption.flatMap(_.sft.getFeatureExpiration).collect {
      case e: FeatureTimeExpiration => e
    }

    private val mappers = indices.toArray.map { index =>
      val mapper = CassandraColumnMapper(index)
      // should always be writing to a single table here
      val table = index.getTableName(partition)
      val insert = mapper.insert(ds.session, table, ttl = expiration.isDefined)
      val delete = mapper.delete(ds.session, table)
      (mapper, insert, delete)
    }

    private var i = 0

    override protected def append(feature: WritableFeature, values: Array[RowKeyValue[_]]): Unit = {
      val ttl = expiration match {
        case None => Seq.empty
        case Some(e) =>
          val seconds = CassandraIndexAdapter.timeToLive(e, feature.feature)
          if (seconds <= 0) {
            logger.debug(s"Feature ${feature.feature.getID} has already expired and will not be written")
            return
          }
          Seq(Int.box(seconds))
      }
      i = 0
      while (i < values.length) {
        val (mapper, statement, _) = mappers(i)
        values(i) match {
          case kv: SingleRowKeyValue[_] =>
            val bindings = mapper.bind(kv) ++ ttl
            logger.trace(s"${statement.getQuery} : ${debug(bindings)}")
            ds.session.execute(statement.bind(bindings: _*))

          case mkv: MultiRowKeyValue[_] =>
            mkv.split.foreach { kv =>
              val bindings = mapper.bind(kv) ++ ttl
              logger.trace(s"${statement.getQuery} : ${debug(bindings)}")
              ds.session.execute(statement.bind(bindings: _*))
            }
        }
        i += 1
      }
    }

    override protected def update(
        feature: WritableFeature,
        values: Array[RowKeyValue[_]],
        previous: WritableFeature,
        previousValues: Array[RowKeyValue[_]]): Unit = {
      delete(previous, previousValues)
      append(feature, values)
    }

    override protected def delete(feature: WritableFeature, values: Array[RowKeyValue[_]]): Unit = {
      i = 0
      while (i < values.length) {
        val (mapper, _, statement) = mappers(i)
        values(i) match {
          case kv: SingleRowKeyValue[_] =>
            val bindings = mapper.bindDelete(kv)
            logger.trace(s"${statement.getQuery} : ${debug(bindings)}")
            ds.session.execute(statement.bind(bindings: _*))

          case mkv: MultiRowKeyValue[_] =>
            mkv.split.foreach { kv =>
              val bindings = mapper.bindDelete(kv)
              logger.trace(s"${statement.getQuery} : ${debug(bindings)}")
              ds.session.execute(statement.bind(bindings: _*))
            }
        }
        i += 1
      }
    }

    override def flush(): Unit = {}
    override def close(): Unit = {}
  }

  private def debug(bindings: Seq[AnyRef]): String =
    bindings.map {
      case null => "null"
      case b: ByteBuffer if b.hasArray => ByteArrays.toHex(b.array(), b.arrayOffset(), b.limit())
      case b => b.toString
    }.mkString(",")
}
