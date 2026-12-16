/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import com.typesafe.scalalogging.LazyLogging
import org.geotools.api.data._
import org.geotools.api.feature.`type`.Name
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.api.filter.identity.FeatureId
import org.geotools.data.DefaultServiceInfo
import org.geotools.data.simple.SimpleFeatureCollection
import org.geotools.feature.{FeatureCollection, FeatureTypes, NameImpl}
import org.geotools.filter.identity.FeatureIdImpl
import org.geotools.geometry.jts.ReferencedEnvelope
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.staging.StagingDataStore.{StagingFeatureStore, StagingFeatureWriter, StagingPartition, StagingReader}
import org.locationtech.geomesa.fs.staging.StagingWriter.WriterOptions
import org.locationtech.geomesa.fs.storage.core.Partition
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.io.{CloseWithLogging, WithClose}
import org.postgresql.PGConnection
import org.postgresql.copy.PGCopyInputStream

import java.awt.RenderingHints
import java.io.{BufferedInputStream, IOException}
import java.sql.{Connection, SQLException}
import java.time.Instant
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import javax.sql.DataSource
import scala.util.control.NonFatal

/**
 * Data store for staging features in PostgreSQL, before they are exported to the FileSystem data store.
 *
 * Features are partitioned using the same partition schemes as the FileSystem data store. Each partition is
 * stored in a separate table, without any indices. To export a partition, the partition is sealed, which
 * prevents any further writes to the table - subsequent writes to the partition will go to a new table. Once
 * the sealed table has been exported, it should be dropped.
 *
 * Through the GeoTools API, the store only supports managing schemas and appending features. Sealing, reading
 * and dropping partitions is done through the methods on this class, or directly in the database with SQL.
 *
 * @param dataSource data source - will be closed when this data store is disposed
 * @param schema database schema to use
 * @param options writer options
 * @param exportWorkMem work_mem to use for sorting features on export, if any, e.g. '1GB'
 */
class StagingDataStore(
    val dataSource: DataSource,
    val schema: String,
    options: WriterOptions,
    exportWorkMem: Option[String] = None
  ) extends DataStore with LazyLogging {

  import scala.collection.JavaConverters._

  private val sql = new StagingSql(schema)

  // cached configs, along with the spec that they were loaded from
  private val configs = new ConcurrentHashMap[String, (String, StagingConfig)]()
  // per-type locks for modifying the cached configs
  private val configLocks = new ConcurrentHashMap[String, AnyRef]()

  // partition management

  /**
   * Gets the tables for a feature type. Each partition may have an active table, which is being written to,
   * and/or a sealed table, which is ready for export.
   *
   * @param typeName feature type name
   * @return
   */
  def getPartitions(typeName: String): Seq[StagingPartition] = {
    config(typeName) // validate type exists
    val query =
      s"""SELECT partition, state, table_name, partition_start, partition_end, created, sealed, size_bytes
         |  FROM ${sql.qualified(StagingSql.PartitionsView)}
         |  WHERE type_name = ?
         |  ORDER BY partition, state;""".stripMargin
    WithClose(dataSource.getConnection) { cx =>
      WithClose(cx.prepareStatement(query)) { statement =>
        statement.setString(1, typeName)
        WithClose(statement.executeQuery()) { rs =>
          def instant(i: Int): Option[Instant] = Option(rs.getTimestamp(i)).map(_.toInstant)
          val result = Seq.newBuilder[StagingPartition]
          while (rs.next()) {
            result +=
                StagingPartition(
                  partition = Partition(rs.getString(1)),
                  isSealed = rs.getString(2) == StagingSql.Sealed,
                  table = rs.getString(3),
                  start = instant(4),
                  end = instant(5),
                  created = instant(6).orNull,
                  sealedAt = instant(7),
                  sizeBytes = rs.getLong(8)
                )
          }
          result.result()
        }
      }
    }
  }

  /**
   * Seals a partition so that it can be exported. This will wait for any in-flight writes to the partition
   * to complete - any subsequent writes will go to a new table.
   *
   * If the partition has already been sealed, then this method has no effect, and returns the existing sealed
   * table. The partition can't be sealed again until the sealed table has been dropped.
   *
   * @param typeName feature type name
   * @param partition partition
   * @return the sealed table, or None if there is nothing to export
   */
  def seal(typeName: String, partition: Partition): Option[String] = partitionFunction(sql.seal, typeName, partition)

  /**
   * Drops the sealed table for a partition, generally after it has been exported. This does not affect
   * any features that have been written since the partition was sealed.
   *
   * The table is only dropped if it is still the sealed table for the partition. If this method returns false,
   * then the table has already been dropped by another process, which has generally also exported it - in that
   * case, the caller's export is a duplicate.
   *
   * @param typeName feature type name
   * @param partition partition
   * @param table the sealed table that was exported, as returned by `seal`
   * @return true if the table was dropped, false if it is not the sealed table for the partition
   */
  def drop(typeName: String, partition: Partition, table: String): Boolean =
    partitionFunction(sql.drop, typeName, partition, table).isDefined

  /**
   * Reads all the features in a sealed partition, sorted by the sort expression configured for the feature type
   *
   * @param typeName feature type name
   * @param partition partition
   * @throws IllegalArgumentException if the partition has not been sealed
   * @return
   */
  def read(typeName: String, partition: Partition): CloseableIterator[SimpleFeature] = {
    val cx = dataSource.getConnection
    // set once we've started the read transaction
    var autoCommit: Option[Boolean] = None
    var copy: PGCopyInputStream = null
    try {
      // note: we can't use a cached config, as the schema may have been updated by another process, and we can't
      // read features that were written with attributes that we don't know about. since nothing can be written
      // to the table once it's sealed, the current schema will have all the attributes of any features in it.
      // the spec is loaded along with the sealed table, while holding the config lock - see `loadConfig`
      val (config, table) = configLock(typeName).synchronized {
        val result = try {
          WithClose(cx.prepareStatement(sql.sealedTableAndSpec)) { statement =>
            statement.setString(1, partition.toString)
            statement.setString(2, typeName)
            WithClose(statement.executeQuery())(rs => if (rs.next()) { Some(rs.getString(1) -> rs.getString(2)) } else { None })
          }
        } catch {
          // the shared tables haven't been created
          case e: SQLException if e.getSQLState == StagingSql.UndefinedTable => None
        }
        result match {
          case None => configs.remove(typeName); throw missing(typeName)
          case Some((spec, table)) => (cacheConfig(typeName, spec), table)
        }
      }
      if (table == null) {
        throw new IllegalArgumentException(s"Partition $partition of '$typeName' has not been sealed")
      }
      autoCommit = Some(cx.getAutoCommit)
      cx.setAutoCommit(false)
      exportWorkMem.foreach { mem =>
        WithClose(cx.prepareStatement("SELECT set_config('work_mem', ?, true);")) { statement =>
          statement.setString(1, mem)
          statement.execute()
        }
      }
      val order = if (config.sort.isDefined) { " ORDER BY sort NULLS LAST" } else { "" }
      val query = s"COPY (SELECT fid, data FROM ${sql.qualified(table)}$order) TO STDOUT (FORMAT binary)"
      copy = new PGCopyInputStream(cx.unwrap(classOf[PGConnection]), query)
      val rows = new CopyFormat.RowReader(new BufferedInputStream(copy, 1 << 16))
      new StagingReader(config, cx, autoCommit.get, copy, rows)
    } catch {
      case NonFatal(e) =>
        try { StagingDataStore.release(cx, autoCommit, Option(copy)) } catch {
          case NonFatal(suppressed) => e.addSuppressed(suppressed)
        }
        throw e
    }
  }

  private def partitionFunction(function: String, typeName: String, partition: Partition, args: String*): Option[String] = {
    config(typeName) // validate type exists
    WithClose(dataSource.getConnection) { cx =>
      WithClose(cx.prepareStatement(function)) { statement =>
        statement.setString(1, typeName)
        statement.setString(2, partition.toString)
        args.zipWithIndex.foreach { case (arg, i) => statement.setString(i + 3, arg) }
        WithClose(statement.executeQuery())(rs => if (rs.next()) { Option(rs.getString(1)) } else { None })
      }
    }
  }

  /**
   * Gets an appending writer for a feature type. Compared to the GeoTools feature writer, this is
   * thread-safe, can be flushed, and can track offsets.
   *
   * @param typeName feature type name
   * @return
   */
  def getWriter(typeName: String): StagingWriter = new StagingWriter(dataSource, sql, config(typeName), options)

  // schema management

  override def createSchema(sft: SimpleFeatureType): Unit = {
    val config = StagingConfig.withDefaults(sft)
    val typeName = config.sft.getTypeName
    val spec = SimpleFeatureTypes.encodeType(config.sft, includeUserData = true)
    val sortType = StagingConfig.SortType.sql(config.sort.map(_.sortType).getOrElse(StagingConfig.SortType.Text))
    val logged = config.durability != StagingConfig.Durability.Unlogged
    StagingSql.transaction(dataSource) { cx =>
      ensureInfrastructure(cx)
      val insert =
        s"""INSERT INTO ${sql.schemasTable} (type_name, spec, sort_type, logged, compression, tablespace, storage)
           |  VALUES (?, ?, ?, ?, ?, ?, ?)
           |  ON CONFLICT (type_name) DO NOTHING;""".stripMargin
      val created = WithClose(cx.prepareStatement(insert)) { statement =>
        statement.setString(1, typeName)
        statement.setString(2, spec)
        statement.setString(3, sortType)
        statement.setBoolean(4, logged)
        statement.setString(5, config.compression.toString)
        statement.setString(6, config.tablespace.orNull)
        statement.setString(7, config.storage.toString)
        statement.executeUpdate() > 0
      }
      if (created) {
        // verify that the tablespace can be used now, instead of failing every write later on
        config.tablespace.foreach(checkTablespace(cx, _))
        // verify that the database supports the compression now, instead of failing every write later on
        if (config.compression != StagingConfig.Compression.None) {
          try { WithClose(cx.createStatement())(_.execute(sql.checkCompression(config.compression.toString))) } catch {
            case e: SQLException =>
              throw new IllegalArgumentException(
                s"Compression '${config.compression}' is not supported by the database:", e)
          }
        }
      } else {
        val existing = loadSpec(cx, typeName).getOrElse {
          throw new IllegalArgumentException(s"Schema '$typeName' was removed while it was being created")
        }
        if (existing != spec) {
          // note: the schema may have been updated since it was created, so we allow older versions of it
          val current = SimpleFeatureTypes.createType(typeName, existing)
          try { StagingConfig.update(config, current) } catch {
            case NonFatal(e) =>
              throw new IllegalArgumentException(s"Schema '$typeName' already exists with a different configuration:", e)
          }
          // note: the tablespace may have been changed since the schema was created, so this isn't an error,
          // but the requested tablespace is not validated or used
          val actual = StagingConfig(current)
          if (actual.tablespace != config.tablespace) {
            logger.warn(
              s"Schema '$typeName' already exists with ${describe(actual.tablespace)} - ignoring the requested " +
                  s"${describe(config.tablespace)}. Use `updateSchema` to change the tablespace")
          }
          // note: as with the tablespace, the storage may have been changed since the schema was created - we
          // only check it if it was asked for, as otherwise the requested storage is just the default
          if (sft.getUserData.containsKey(StagingConfig.StorageKey) && actual.storage != config.storage) {
            logger.warn(
              s"Schema '$typeName' already exists with storage '${actual.storage}' - ignoring the requested " +
                  s"storage '${config.storage}'. Use `updateSchema` to change the storage")
          }
        }
      }
    }
    invalidate(typeName)
  }

  override def getTypeNames: Array[String] = {
    WithClose(dataSource.getConnection) { cx =>
      if (!exists(cx)) { Array.empty } else {
        WithClose(cx.createStatement()) { statement =>
          WithClose(statement.executeQuery(s"SELECT type_name FROM ${sql.schemasTable} ORDER BY type_name;")) { rs =>
            val names = Array.newBuilder[String]
            while (rs.next()) {
              names += rs.getString(1)
            }
            names.result()
          }
        }
      }
    }
  }

  override def getNames: java.util.List[Name] = getTypeNames.map(n => new NameImpl(n): Name).toList.asJava

  override def getSchema(name: Name): SimpleFeatureType = getSchema(name.getLocalPart)

  override def getSchema(typeName: String): SimpleFeatureType = loadConfig(typeName).map(_.sft).orNull

  override def removeSchema(name: Name): Unit = removeSchema(name.getLocalPart)

  override def removeSchema(typeName: String): Unit = {
    try {
      StagingSql.transaction(dataSource) { cx =>
        if (exists(cx)) {
          // wait for any writers to complete, and block any new writes
          WithClose(cx.prepareStatement(sql.lockType)) { statement =>
            statement.setString(1, typeName)
            statement.execute()
          }
          val tables = WithClose(cx.prepareStatement(s"SELECT table_name FROM ${sql.tablesTable} WHERE type_name = ?;")) { statement =>
            statement.setString(1, typeName)
            WithClose(statement.executeQuery()) { rs =>
              val tables = Seq.newBuilder[String]
              while (rs.next()) {
                tables += rs.getString(1)
              }
              tables.result()
            }
          }
          WithClose(cx.createStatement()) { statement =>
            tables.foreach(table => statement.execute(s"DROP TABLE IF EXISTS ${sql.qualified(table)};"))
          }
          Seq(sql.tablesTable, sql.offsetsTable, sql.schemasTable).foreach { table =>
            WithClose(cx.prepareStatement(s"DELETE FROM $table WHERE type_name = ?;")) { statement =>
              statement.setString(1, typeName)
              statement.executeUpdate()
            }
          }
        }
      }
    } finally {
      invalidate(typeName)
    }
  }

  override def updateSchema(name: Name, sft: SimpleFeatureType): Unit = updateSchema(name.getLocalPart, sft)

  /**
   * Updates a schema. Since features are serialized by attribute position, updates are restricted to changes
   * that are compatible with features that have already been written:
   *
   *  - attributes may be appended to the end of the feature type
   *  - attributes may be renamed, other than the attributes that are used for partitioning
   *  - the tablespace and the storage may be changed, which only affects new tables
   *  - user data that isn't used by the staging store may be changed
   *
   * Any staging configuration that isn't specified in the updated feature type will keep its existing value.
   *
   * Existing writers, and other data store instances that have already loaded the schema, will continue to
   * write features using the old schema until they are re-created. Those features will still be exported
   * correctly, with null values for any new attributes.
   *
   * @param typeName feature type name
   * @param sft updated simple feature type
   * @throws IllegalArgumentException if the schema does not exist
   * @throws UnsupportedOperationException if the update is not supported
   */
  override def updateSchema(typeName: String, sft: SimpleFeatureType): Unit = {
    try {
      StagingSql.transaction(dataSource) { cx =>
        if (!exists(cx)) {
          throw missing(typeName)
        }
        // the update writes to columns that may not exist yet, if the tables were created by an older version
        ensureInfrastructure(cx)
        // note: this locks the schema, so that concurrent updates are validated against each other
        val (spec, storage) = WithClose(cx.prepareStatement(sql.specForUpdate)) { statement =>
          statement.setString(1, typeName)
          WithClose(statement.executeQuery()) { rs =>
            if (rs.next()) { rs.getString(1) -> rs.getString(2) } else { throw missing(typeName) }
          }
        }
        // note: we compare the update to the spec as it was persisted, so that a storage that is missing from
        // the spec is written back to it
        val existing = StagingConfig(SimpleFeatureTypes.createType(typeName, withStorage(typeName, spec, storage)))
        val config = StagingConfig.update(existing, sft)
        val updated = SimpleFeatureTypes.encodeType(config.sft, includeUserData = true)
        if (updated != spec) {
          if (config.tablespace != existing.tablespace) {
            config.tablespace.foreach(checkTablespace(cx, _))
          }
          WithClose(cx.prepareStatement(sql.updateSpec)) { statement =>
            statement.setString(1, updated)
            statement.setString(2, config.tablespace.orNull)
            statement.setString(3, config.storage.toString)
            statement.setString(4, typeName)
            statement.executeUpdate()
          }
        }
      }
    } finally {
      invalidate(typeName)
    }
  }

  // reads and writes

  override def getFeatureSource(name: Name): SimpleFeatureSource = getFeatureSource(name.getLocalPart)

  override def getFeatureSource(typeName: String): SimpleFeatureSource = new StagingFeatureStore(this, config(typeName).sft)

  override def getFeatureReader(query: Query, transaction: Transaction): FeatureReader[SimpleFeatureType, SimpleFeature] =
    throw StagingDataStore.queriesNotSupported()

  override def getFeatureWriter(
      typeName: String,
      filter: Filter,
      transaction: Transaction): FeatureWriter[SimpleFeatureType, SimpleFeature] = {
    throw new UnsupportedOperationException("The staging store does not support modifying features, only appending")
  }

  override def getFeatureWriter(typeName: String, transaction: Transaction): FeatureWriter[SimpleFeatureType, SimpleFeature] =
    throw new UnsupportedOperationException("The staging store does not support modifying features, only appending")

  override def getFeatureWriterAppend(
      typeName: String,
      transaction: Transaction): FeatureWriter[SimpleFeatureType, SimpleFeature] = {
    if (transaction != null && transaction != Transaction.AUTO_COMMIT) {
      throw new UnsupportedOperationException("The staging store does not support transactions")
    }
    new StagingFeatureWriter(config(typeName).sft, getWriter(typeName))
  }

  override def getLockingManager: LockingManager = null

  override def getInfo: ServiceInfo = {
    val info = new DefaultServiceInfo()
    info.setDescription(s"Features from ${getClass.getSimpleName}")
    info.setSchema(FeatureTypes.DEFAULT_NAMESPACE)
    info
  }

  override def dispose(): Unit = {
    dataSource match {
      case c: AutoCloseable => CloseWithLogging(c)
      case _ => // no-op
    }
  }

  // gets the config for a feature type that must exist
  private def config(typeName: String): StagingConfig = loadConfig(typeName).getOrElse(throw missing(typeName))

  private def loadConfig(typeName: String): Option[StagingConfig] = {
    Option(configs.get(typeName)).map(_._2).orElse {
      WithClose(dataSource.getConnection)(cx => if (exists(cx)) { loadConfig(cx, typeName) } else { None })
    }
  }

  // loads the current config for a feature type from the database, and caches it
  private def loadConfig(cx: Connection, typeName: String): Option[StagingConfig] = {
    // note: the spec is loaded while holding the lock, so that the load is atomic with respect to the cache being
    // invalidated - otherwise, a spec that was loaded before a schema update could be cached after the update
    configLock(typeName).synchronized {
      loadSpec(cx, typeName) match {
        case None => configs.remove(typeName); None
        case Some(spec) => Some(cacheConfig(typeName, spec))
      }
    }
  }

  // gets the config for a spec that was just loaded from the database, and caches it
  // note: the spec must be loaded and cached while holding the config lock for the type, see `loadConfig`
  private def cacheConfig(typeName: String, spec: String): StagingConfig = {
    val cached = configs.get(typeName)
    if (cached != null && cached._1 == spec) { cached._2 } else {
      val config = StagingConfig(SimpleFeatureTypes.createType(typeName, spec))
      configs.put(typeName, spec -> config)
      config
    }
  }

  // removes any cached config for a feature type
  private def invalidate(typeName: String): Unit = configLock(typeName).synchronized(configs.remove(typeName))

  // note: we use a lock per type, so that a slow database call only blocks operations on the same type
  private def configLock(typeName: String): AnyRef = configLocks.computeIfAbsent(typeName, _ => new Object())

  private def loadSpec(cx: Connection, typeName: String): Option[String] = {
    WithClose(cx.prepareStatement(sql.spec)) { statement =>
      statement.setString(1, typeName)
      WithClose(statement.executeQuery()) { rs =>
        if (rs.next()) { Option(rs.getString(1)).map(withStorage(typeName, _, rs.getString(2))) } else { None }
      }
    }
  }

  /**
   * Gets the spec for a feature type with the storage that is used for its tables.
   *
   * The storage is persisted both in the spec, and in a column that is used to create tables. They are written
   * together, but the spec can also be replaced by a version of the code that doesn't know about the storage,
   * which leaves the column as it was. The column is what is used, so it takes precedence.
   *
   * @param typeName feature type name
   * @param spec persisted spec
   * @param storage persisted storage, may be null if the schema was created before the storage was configurable
   * @return
   */
  private def withStorage(typeName: String, spec: String, storage: String): String = {
    if (storage == null) { spec } else {
      val sft = SimpleFeatureTypes.createType(typeName, spec)
      if (sft.getUserData.get(StagingConfig.StorageKey) == storage) { spec } else {
        sft.getUserData.put(StagingConfig.StorageKey, storage)
        SimpleFeatureTypes.encodeType(sft, includeUserData = true)
      }
    }
  }

  private def checkTablespace(cx: Connection, tablespace: String): Unit = {
    // whether the tablespace can be used, if it exists
    val usable = WithClose(cx.prepareStatement(sql.tablespaceCheck)) { statement =>
      statement.setString(1, tablespace)
      WithClose(statement.executeQuery())(rs => if (rs.next()) { Some(rs.getBoolean(1)) } else { None })
    }
    usable match {
      case Some(true)  => // ok
      case Some(false) => throw new IllegalArgumentException(s"The database user can't create tables in tablespace '$tablespace'")
      case None        => throw new IllegalArgumentException(s"Tablespace '$tablespace' does not exist in the database")
    }
  }

  private def describe(tablespace: Option[String]): String =
    tablespace.map(t => s"tablespace '$t'").getOrElse("the default tablespace")

  private def missing(typeName: String): IllegalArgumentException =
    new IllegalArgumentException(s"Schema '$typeName' does not exist")

  /**
   * Creates or upgrades the shared tables, views and functions, if needed. Nothing is modified if they are
   * already up-to-date, or if they were installed by a newer version of the code.
   *
   * @param cx connection, in a transaction
   */
  private def ensureInfrastructure(cx: Connection): Unit = {
    def outdated(): Boolean = installedVersion(cx).forall(_ < StagingSql.Version)
    if (outdated()) {
      WithClose(cx.createStatement()) { statement =>
        statement.execute(s"SELECT pg_advisory_xact_lock(${StagingSql.InfrastructureLock});")
        // check again now that we have the lock, in case another process has just done the install
        if (outdated()) {
          logger.debug(s"Installing version ${StagingSql.Version} of the staging tables and functions in schema '$schema'")
          sql.create.foreach(statement.execute)
        }
      }
    }
  }

  // gets the version of the shared tables, views and functions, if they've been installed with a version
  private def installedVersion(cx: Connection): Option[Int] = {
    WithClose(cx.createStatement()) { statement =>
      val exists = WithClose(statement.executeQuery(sql.versionExists))(rs => rs.next() && rs.getString(1) != null)
      if (!exists) { None } else {
        WithClose(statement.executeQuery(sql.version))(rs => if (rs.next()) { Some(rs.getInt(1)) } else { None })
      }
    }
  }

  // checks if the shared tables have been created
  private def exists(cx: Connection): Boolean = {
    WithClose(cx.createStatement()) { statement =>
      WithClose(statement.executeQuery(sql.exists))(rs => rs.next() && rs.getString(1) != null)
    }
  }
}

object StagingDataStore {

  /**
   * A table holding the features for a partition
   *
   * @param partition partition
   * @param isSealed true if the table has been sealed for export, false if it is being written to
   * @param table name of the table
   * @param start start time of the partition, inclusive
   * @param end end time of the partition, exclusive
   * @param created time the table was created
   * @param sealedAt time the table was sealed, if it has been sealed
   * @param sizeBytes size of the table on disk, in bytes
   */
  case class StagingPartition(
      partition: Partition,
      isSealed: Boolean,
      table: String,
      start: Option[Instant],
      end: Option[Instant],
      created: Instant,
      sealedAt: Option[Instant],
      sizeBytes: Long
    )

  private def queriesNotSupported(): UnsupportedOperationException =
    new UnsupportedOperationException(
      "The staging store does not support queries - use StagingDataStore.read to export a sealed partition")

  /**
   * Ends a read and returns the connection to the pool, restoring the state of the connection. If the read
   * was not completed, the connection is closed instead of being re-used.
   *
   * @param cx connection
   * @param autoCommit auto-commit state to restore on the connection, if the read transaction was started
   * @param copy copy stream, if it was opened
   */
  private def release(cx: Connection, autoCommit: Option[Boolean], copy: Option[PGCopyInputStream]): Unit = {
    try {
      if (copy.exists(_.isActive)) {
        // the copy hasn't been fully read - closing the copy stream would send a cancel request to the database,
        // but leaves the rest of the copy response un-read, which causes any subsequent statements on the
        // connection to read the wrong responses. instead, we close the physical connection, which stops the
        // copy, and causes the connection to be discarded instead of being returned to the pool
        cx.unwrap(classOf[PGConnection]).asInstanceOf[Connection].close()
      } else {
        copy.foreach(_.close())
        autoCommit.foreach { ac =>
          // note: always try to restore auto-commit, even if the rollback fails
          try { cx.rollback() } finally { cx.setAutoCommit(ac) }
        }
      }
    } finally {
      cx.close()
    }
  }

  /**
   * Reads features from a copy stream
   *
   * @param config feature type config
   * @param cx connection
   * @param autoCommit auto-commit state to restore on the connection
   * @param copy copy stream
   * @param reader reader for the rows in the copy stream
   */
  private class StagingReader(
      config: StagingConfig,
      cx: Connection,
      autoCommit: Boolean,
      copy: PGCopyInputStream,
      reader: CopyFormat.RowReader
    ) extends CloseableIterator[SimpleFeature] {

    private var current: (String, Array[Byte]) = _
    private var done = false
    private var closed = false

    override def hasNext: Boolean = {
      if (current == null && !done) {
        current = reader.next()
        done = current == null
      }
      current != null
    }

    override def next(): SimpleFeature = {
      if (!hasNext) {
        throw new NoSuchElementException()
      }
      val (fid, bytes) = current
      current = null
      config.serializer.deserialize(fid, bytes)
    }

    override def close(): Unit = {
      if (!closed) {
        closed = true
        release(cx, Some(autoCommit), Some(copy))
      }
    }
  }

  /**
   * Appending feature writer
   *
   * @param sft simple feature type
   * @param writer delegate writer
   */
  private class StagingFeatureWriter(sft: SimpleFeatureType, writer: StagingWriter)
      extends FeatureWriter[SimpleFeatureType, SimpleFeature] {

    private var current: ScalaSimpleFeature = _

    override def getFeatureType: SimpleFeatureType = sft

    override def hasNext: Boolean = false

    override def next(): SimpleFeature = {
      current = new ScalaSimpleFeature(sft, "")
      current
    }

    override def write(): Unit = {
      if (current == null) {
        throw new IOException("No feature to write - call next() first")
      }
      writer.write(current)
      current = null
    }

    override def remove(): Unit =
      throw new UnsupportedOperationException("The staging store does not support modifying features, only appending")

    override def close(): Unit = writer.close()
  }

  /**
   * Feature store that only supports appending features
   *
   * @param ds data store
   * @param sft simple feature type
   */
  private class StagingFeatureStore(ds: StagingDataStore, sft: SimpleFeatureType) extends SimpleFeatureStore {

    override def addFeatures(features: FeatureCollection[SimpleFeatureType, SimpleFeature]): java.util.List[FeatureId] = {
      val ids = new java.util.ArrayList[FeatureId]()
      WithClose(ds.getWriter(sft.getTypeName)) { writer =>
        WithClose(features.features()) { iter =>
          while (iter.hasNext) {
            val feature = iter.next()
            // note: copies attributes by name, if the feature is a different type
            ids.add(new FeatureIdImpl(writer.write(ScalaSimpleFeature.retype(sft, feature))))
          }
        }
      }
      ids
    }

    override def getSchema: SimpleFeatureType = sft
    override def getName: Name = sft.getName
    override def getDataStore: DataAccess[SimpleFeatureType, SimpleFeature] = ds
    override def getTransaction: Transaction = Transaction.AUTO_COMMIT
    override def setTransaction(transaction: Transaction): Unit = {
      if (transaction != null && transaction != Transaction.AUTO_COMMIT) {
        throw new UnsupportedOperationException("The staging store does not support transactions")
      }
    }

    override def getInfo: ResourceInfo = new ResourceInfo() {
      override def getTitle: String = sft.getTypeName
      override def getName: String = sft.getTypeName
      override def getDescription: String = null
      override def getKeywords: java.util.Set[String] = Collections.emptySet()
      override def getSchema: java.net.URI = null
      override def getBounds: ReferencedEnvelope = null
      override def getCRS: org.geotools.api.referencing.crs.CoordinateReferenceSystem = sft.getCoordinateReferenceSystem
    }
    override def getQueryCapabilities: QueryCapabilities = new QueryCapabilities()
    override def getSupportedHints: java.util.Set[RenderingHints.Key] = Collections.emptySet()
    override def addFeatureListener(listener: FeatureListener): Unit = {}
    override def removeFeatureListener(listener: FeatureListener): Unit = {}

    // note: null bounds and -1 count indicate that the values are too expensive to calculate
    override def getBounds: ReferencedEnvelope = null
    override def getBounds(query: Query): ReferencedEnvelope = null
    override def getCount(query: Query): Int = -1

    override def getFeatures: SimpleFeatureCollection = throw queriesNotSupported()
    override def getFeatures(filter: Filter): SimpleFeatureCollection = throw queriesNotSupported()
    override def getFeatures(query: Query): SimpleFeatureCollection = throw queriesNotSupported()

    override def setFeatures(reader: FeatureReader[SimpleFeatureType, SimpleFeature]): Unit = throw modifyNotSupported()
    override def removeFeatures(filter: Filter): Unit = throw modifyNotSupported()
    override def modifyFeatures(names: Array[Name], values: Array[AnyRef], filter: Filter): Unit = throw modifyNotSupported()
    override def modifyFeatures(name: Name, value: AnyRef, filter: Filter): Unit = throw modifyNotSupported()
    override def modifyFeatures(name: String, value: AnyRef, filter: Filter): Unit = throw modifyNotSupported()
    override def modifyFeatures(names: Array[String], values: Array[AnyRef], filter: Filter): Unit = throw modifyNotSupported()

    private def modifyNotSupported(): UnsupportedOperationException =
      new UnsupportedOperationException("The staging store does not support modifying features, only appending")
  }
}
