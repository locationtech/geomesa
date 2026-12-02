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
import com.datastax.oss.driver.api.core.{ConsistencyLevel, CqlSession}
import com.datastax.oss.driver.api.querybuilder.QueryBuilder
import org.locationtech.geomesa.cassandra.schemaStatement
import org.locationtech.geomesa.index.api.IndexAdapter
import org.locationtech.geomesa.index.metadata._
import org.locationtech.geomesa.utils.collection.CloseableIterator

import java.nio.charset.StandardCharsets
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

  override protected def write(typeName: String, rows: Seq[(String, Array[Byte])]): Unit = {
    rows.foreach { case (key, value) =>
      val insert = SimpleStatement.newInstance(s"INSERT INTO $catalog (sft, key, value) VALUES (?, ?, ?)",
        typeName, key, toColumn(value))
      session.execute(writeStatement(insert))
    }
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
    val rows = session.execute(read(query)).all().asScala
    if (rows.length < 1) { None } else {
      Some(fromColumn(rows.head))
    }
  }

  override protected def scanValues(typeName: String, prefix: String): CloseableIterator[(String, Array[Byte])] = {
    val select = QueryBuilder.selectFrom(catalog).columns("key", "value")
      .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
      .build()
    val iter = session.execute(read(select)).all().iterator.asScala.map { row =>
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
    val values = session.execute(read(select)).all().iterator.asScala.map(row => (row.getString("sft"), row.getString("key")))
    CloseableIterator(values)
  }

  // applies the configured consistency level to a read statement
  private def read(statement: SimpleStatement): SimpleStatement = consistency.fold(statement)(statement.setConsistencyLevel)
}
