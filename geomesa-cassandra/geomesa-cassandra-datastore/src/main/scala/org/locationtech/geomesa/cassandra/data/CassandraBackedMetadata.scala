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
import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException
import com.datastax.oss.driver.api.core.{ConsistencyLevel, CqlSession}
import com.datastax.oss.driver.api.querybuilder.QueryBuilder
import org.locationtech.geomesa.cassandra.schemaStatement
import org.locationtech.geomesa.index.api.IndexAdapter
import org.locationtech.geomesa.index.metadata._
import org.locationtech.geomesa.utils.collection.CloseableIterator

import java.nio.charset.StandardCharsets
import java.util.concurrent.{CompletableFuture, CompletionStage}
import scala.collection.JavaConverters._

/**
 * Cassandra-backed metadata
 *
 * @param session session
 * @param catalog catalog table
 * @param serializer serializer
 * @param consistency consistency level for reads - if not specified, the driver default will be used
 * @tparam T type param
 */
class CassandraBackedMetadata[T](
    val session: CqlSession,
    val catalog: String,
    val serializer: MetadataSerializer[T],
    consistency: Option[ConsistencyLevel] = None
  ) extends TableBasedMetadata[T] {

  // note: session gets closed by datastore dispose

  override protected def checkIfTableExists: Boolean = {
    session.getKeyspace
      .flatMap(session.getMetadata.getKeyspace)
      .flatMap(_.getTable(catalog))
      .isPresent
  }

  override protected def createTable(): Unit = {
    val create = s"CREATE TABLE IF NOT EXISTS $catalog (sft text, key text, value $valueType, PRIMARY KEY ((sft), key))"
    session.execute(schemaStatement(create + tableOptions))
  }

  override protected def createEmptyBackup(timestamp: String): CassandraBackedMetadata[T] = {
    val table = {
      val full = s"${catalog}_${timestamp}_bak"
      if (full.lengthCompare(CassandraIndexAdapter.TableNameLimit) <= 0) { full } else {
        IndexAdapter.truncateTableName(full, CassandraIndexAdapter.TableNameLimit)
      }
    }
    createBackup(table)
  }

  /**
   * Creates an instance of this metadata class that uses a different table
   *
   * @param table table name
   * @return
   */
  protected def createBackup(table: String): CassandraBackedMetadata[T] =
    new CassandraBackedMetadata(session, table, serializer, consistency)

  /**
   * The CQL type of the value column
   *
   * @return
   */
  protected def valueType: String = "text"

  /**
   * Options appended to the create table statement, e.g. " WITH ..."
   *
   * @return
   */
  protected def tableOptions: String = ""

  /**
   * Converts a serialized value to the value bound in the value column
   *
   * @param value serialized value
   * @return
   */
  protected def toColumn(value: Array[Byte]): AnyRef = new String(value, StandardCharsets.UTF_8)

  /**
   * Reads a serialized value from the value column
   *
   * @param row row
   * @return
   */
  protected def fromColumn(row: Row): Array[Byte] = row.getString("value").getBytes(StandardCharsets.UTF_8)

  /**
   * Hook to modify write and delete statements, e.g. to set a consistency level
   *
   * @param statement statement
   * @return
   */
  protected def writeStatement(statement: SimpleStatement): SimpleStatement = statement

  /**
   * Applies the configured consistency level to a read statement
   *
   * @param statement statement
   * @return
   */
  protected def readStatement(statement: SimpleStatement): SimpleStatement =
    consistency.fold(statement)(statement.setConsistencyLevel)

  /**
   * Gets the time-to-live for a row
   *
   * @param key key
   * @return time-to-live in seconds, or None if the row never expires. If it's not positive, the row has already
   *         expired, and isn't written
   */
  protected def timeToLive(key: String): Option[Int] = None

  /**
   * Reads a value from the table, without the cache. Unlike `read(cache = false)`, this always queries the table,
   * even if it didn't exist the last time this instance checked. The check is only repeated periodically, so it
   * may miss a table that was created by another data store instance since then. A missing table is treated
   * as empty
   *
   * @param typeName simple feature type name
   * @param key key
   * @return value, if it exists
   */
  def readFromTable(typeName: String, key: String): Option[T] =
    ifTableExists(scanValue(typeName, key), None).map(serializer.deserialize(typeName, _))

  /**
   * Deletes keys from the table. Unlike `remove`, this always deletes from the table, even if it didn't exist the
   * last time this instance checked - see `readFromTable`
   *
   * @param typeName simple feature type name
   * @param keys keys
   */
  def removeFromTable(typeName: String, keys: Seq[String]): Unit =
    try { ifTableExists(delete(typeName, keys), ()) } finally { keys.foreach(invalidateCache(typeName, _)) }

  /**
   * Deletes all the keys of a feature type from the table, as a single partition delete. Unlike `delete`, this
   * always deletes from the table, even if it didn't exist the last time this instance checked - see
   * `readFromTable`
   *
   * @param typeName simple feature type name
   */
  def deleteFromTable(typeName: String): Unit = {
    val query = QueryBuilder.deleteFrom(catalog).whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName)).build()
    // note: delete(typeName) clears the cached values of the type, after checking that no rows are left
    try { ifTableExists(session.execute(writeStatement(query)), ()) } finally { delete(typeName) }
  }

  /**
   * Lists the keys of a feature type directly from the table, without reading the values. Like `readFromTable`,
   * this always queries the table, even if it didn't exist the last time this instance checked
   *
   * @param typeName simple feature type name
   * @return the keys, or None if the table doesn't exist
   */
  def keysFromTable(typeName: String): Option[Seq[String]] = {
    val select = QueryBuilder.selectFrom(catalog).column("key")
      .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
      .build()
    ifTableExists(Some(session.execute(readStatement(select)).all().asScala.map(_.getString("key")).toList), None)
  }

  /**
   * Reads a serialized value from the table asynchronously. Unlike `readFromTable`, a missing table fails the read,
   * instead of being treated as empty. The value isn't deserialized, so that deserialization doesn't run on a
   * driver thread
   *
   * @param typeName simple feature type name
   * @param key key
   * @return serialized value, if it exists
   */
  def readBytesFromTableAsync(typeName: String, key: String): CompletionStage[Option[Array[Byte]]] = {
    val query = QueryBuilder.selectFrom(catalog).column("value")
      .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
      .whereColumn("key").isEqualTo(QueryBuilder.literal(key))
      .build()
    session.executeAsync(readStatement(query)).thenApply[Option[Array[Byte]]](rs => Option(rs.one()).map(fromColumn))
  }

  /**
   * Writes a serialized value to the table asynchronously. The table is not created if it doesn't exist, and the
   * cached value isn't updated, so the caller should invalidate it once the write is complete. Rows that have
   * already expired are not written
   *
   * @param typeName simple feature type name
   * @param key key
   * @param value serialized value
   * @return
   */
  def writeBytesToTableAsync(typeName: String, key: String, value: Array[Byte]): CompletionStage[Void] = {
    insertStatement(typeName, key, value) match {
      case None => CompletableFuture.completedFuture[Void](null)
      case Some(insert) => session.executeAsync(insert).thenApply[Void](_ => null)
    }
  }

  override protected def write(typeName: String, rows: Seq[(String, Array[Byte])]): Unit = {
    rows.foreach { case (key, value) => insertStatement(typeName, key, value).foreach(session.execute(_)) }
  }

  override protected def delete(typeName: String, keys: Seq[String]): Unit = {
    keys.foreach { key =>
      val query = QueryBuilder.deleteFrom(catalog)
        .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
        .whereColumn("key").isEqualTo(QueryBuilder.literal(key))
        .build()
      session.execute(writeStatement(query))
    }
  }

  override protected def scanValue(typeName: String, key: String): Option[Array[Byte]] = {
    val query = QueryBuilder.selectFrom(catalog).column("value")
      .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
      .whereColumn("key").isEqualTo(QueryBuilder.literal(key))
      .build()
    val rows = session.execute(readStatement(query)).all().asScala
    if (rows.length < 1) { None } else {
      Some(fromColumn(rows.head))
    }
  }

  override protected def scanValues(typeName: String, prefix: String): CloseableIterator[(String, Array[Byte])] = {
    val select = QueryBuilder.selectFrom(catalog).columns("key", "value")
      .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
      .build()
    val iter = session.execute(readStatement(select)).all().iterator.asScala.map { row =>
      (row.getString("key"), fromColumn(row))
    }
    if (prefix == null || prefix.isEmpty) {
      CloseableIterator(iter)
    } else {
      CloseableIterator(iter.filter { case (k, _) => k.startsWith(prefix) })
    }
  }

  override protected def scanKeys(): CloseableIterator[(String, String)] = {
    val select = QueryBuilder.selectFrom(catalog).columns("sft", "key").build()
    val values = session.execute(readStatement(select)).all().iterator.asScala.map(row => (row.getString("sft"), row.getString("key")))
    CloseableIterator(values)
  }

  // creates an insert statement, or None if the row has already expired
  private def insertStatement(typeName: String, key: String, value: Array[Byte]): Option[SimpleStatement] = {
    val insert = s"INSERT INTO $catalog (sft, key, value) VALUES (?, ?, ?)"
    val statement = timeToLive(key) match {
      case None => Some(SimpleStatement.newInstance(insert, typeName, key, toColumn(value)))
      case Some(ttl) if ttl <= 0 => None // note: a zero ttl would mean that the row never expires
      case Some(ttl) => Some(SimpleStatement.newInstance(s"$insert USING TTL $ttl", typeName, key, toColumn(value)))
    }
    statement.map(writeStatement)
  }

  /**
   * Executes an operation against the table, treating a missing table as empty. Errors are propagated if the
   * table exists
   *
   * @param op operation
   * @param missing result if the table doesn't exist
   * @tparam R result type
   * @return
   */
  private def ifTableExists[R](op: => R, missing: => R): R = {
    try { op } catch {
      case e: InvalidQueryException if !checkIfTableExists =>
        logger.debug(s"Table $catalog does not exist: ${e.getMessage}")
        missing
    }
  }
}
