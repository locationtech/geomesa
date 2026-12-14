/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis.dialect
package tables

import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
import org.locationtech.geomesa.utils.io.WithClose

import java.sql.{Connection, SQLException}

/**
 * Stores feature type user data
 */
object UserDataTable extends UserDataTable with AdvisoryLockSql {
  override protected val lockId: Long = 8778078099312765227L
}

class UserDataTable extends Sql {

  // sql state for a table that doesn't exist
  private val UndefinedTable = "42P01"

  val Name: TableName = TableName("geomesa_userdata")

  override def create(info: TypeInfo)(implicit ex: ExecutionContext): Unit = {
    val table = TableIdentifier(info.schema.raw, Name.raw)
    val cName = TableName(Name.raw + "_pkey")
    val create =
      s"""CREATE TABLE IF NOT EXISTS ${table.qualified} (
         |  type_name text not null,
         |  key text not null,
         |  value text not null,
         |  mutable boolean default false
         |);""".stripMargin
    // migrate tables created before the mutable column was added
    // note: we check for the column first, as an ALTER TABLE requires an ACCESS EXCLUSIVE lock even if it's a no-op,
    // which will block behind (and then block) any partition maintenance that is reading from this table
    val alter =
      s"""DO $$$$
         |BEGIN
         |  IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = ${table.asRegclass} AND attname = 'mutable' AND NOT attisdropped) THEN
         |    ALTER TABLE ${table.qualified} ADD COLUMN IF NOT EXISTS mutable boolean default false;
         |  END IF;
         |END$$$$;""".stripMargin
    val constraint =
      s"""DO $$$$
         |BEGIN
         |  IF NOT EXISTS (SELECT FROM pg_constraint WHERE conname = ${cName.asLiteral} AND conrelid = ${table.asRegclass}) THEN
         |    ALTER TABLE ${table.qualified} ADD CONSTRAINT ${cName.quoted} PRIMARY KEY (type_name, key);
         |  END IF;
         |END$$$$;""".stripMargin

    Seq(create, alter, constraint).foreach(ex.execute)

    def insert(config: SftUserData[_], value: String): Unit = write(info.schema.raw, info.typeName, config, value)

    if (info.typeIdentifier != info.typeName) {
      insert(SftUserData.IdentAlias, info.typeIdentifier)
    }
    insert(SftUserData.FidColumn, info.cols.fid.raw)
    insert(SftUserData.DtgField, info.cols.dtg.raw)
    info.cols.geom.foreach(g => insert(SftUserData.GeomField, g.raw))
    insert(SftUserData.IntervalHours, String.valueOf(info.partitions.hoursPerPartition))
    if (info.partitions.pagesPerRange != SftUserData.PagesPerRange.default) {
      insert(SftUserData.PagesPerRange, String.valueOf(info.partitions.pagesPerRange))
    }
    info.partitions.maxPartitions.foreach(v => insert(SftUserData.MaxPartitions, String.valueOf(v)))
    info.partitions.cronMinute.foreach(v => insert(SftUserData.CronMinute, String.valueOf(v)))
    info.tables.writeAhead.tablespace.foreach(ts => insert(SftUserData.WriteAheadTableSpace, ts.raw))
    info.tables.writeAheadPartitions.tablespace.foreach(ts => insert(SftUserData.WriteAheadPartitionsTableSpace, ts.raw))
    info.tables.mainPartitions.tablespace.foreach(ts => insert(SftUserData.MainTableSpace, ts.raw))
    // note: all tables key off the same user data field for logged/unlogged
    if (!info.tables.mainPartitions.logged) {
      insert(SftUserData.WalLogEnabled, "false")
    }
    if (info.cols.vis.isDefined) {
      insert(SftUserData.VisEnabled, "true")
    }
    Seq(SftUserData.FilterWholeWorld, SftUserData.QueryInterceptors, SftUserData.ToastTupleTarget,
        SftUserData.WriteAheadToastTupleTarget, SftUserData.WriteAheadSort, SftUserData.MergeDistinct,
        SftUserData.CoveringDtgIndex, SftUserData.TypeName).foreach { config =>
      info.userData.get(config.key).foreach(v => insert(config, v))
    }
    // note: everything other than the functions is always re-created, so this is always our current version
    insert(SftUserData.SchemaVersion, String.valueOf(SchemaObjects.version))
    // note: we don't use the user data for this, as it may be stale if the previous generation has been retired
    info.previous.foreach(prev => insert(SftUserData.PreviousView, prev.typeName))
  }

  override def dropSql(info: TypeInfo): Seq[String] =
    Seq(deleteIfExists(TableIdentifier(info.schema.raw, Name.raw), s"type_name = ${literal(info.typeName)}"))

  /**
   * Write a single user data value
   *
   * @param schema database schema
   * @param typeName feature type name
   * @param config user data key
   * @param value user data value
   * @param ex execution context
   */
  def write(schema: String, typeName: String, config: SftUserData[_], value: String)(implicit ex: ExecutionContext): Unit =
    write(schema, Seq((typeName, config, value)))

  /**
   * Write user data values for multiple types, in a single statement
   *
   * @param schema database schema
   * @param values (feature type name, user data key, user data value)
   * @param ex execution context
   */
  def write(schema: String, values: Seq[(String, SftUserData[_], String)])(implicit ex: ExecutionContext): Unit = {
    ex.executeUpdate(
      s"INSERT INTO ${escape(schema)}.${Name.quoted} (type_name, key, value, mutable) VALUES " +
          values.map(_ => "(?, ?, ?, ?)").mkString(", ") +
          " ON CONFLICT (type_name, key) DO UPDATE SET value = EXCLUDED.value;",
      values.flatMap { case (typeName, config, value) => Seq(typeName, config.key, value, config.mutable) })
  }

  /**
   * Delete a single user data value
   *
   * @param schema database schema
   * @param typeName feature type name
   * @param config user data key
   * @param ex execution context
   */
  def delete(schema: String, typeName: String, config: SftUserData[_])(implicit ex: ExecutionContext): Unit = {
    ex.executeUpdate(
      s"DELETE FROM ${escape(schema)}.${Name.quoted} WHERE type_name = ? AND key = ?;", Seq(typeName, config.key))
  }

  /**
   * Delete all the user data for a type
   *
   * @param schema database schema
   * @param typeName feature type name
   * @param ex execution context
   */
  def delete(schema: String, typeName: String)(implicit ex: ExecutionContext): Unit =
    ex.executeUpdate(s"DELETE FROM ${escape(schema)}.${Name.quoted} WHERE type_name = ?;", Seq(typeName))

  /**
   * Read the values for particular user data keys, across all types
   *
   * @param cx connection
   * @param schema database schema
   * @param configs user data to read
   * @return (type name, key, value)
   */
  def read(cx: Connection, schema: String, configs: Seq[SftUserData[_]]): Seq[(String, String, String)] = {
    val table = TableIdentifier(schema, Name.raw)
    val select =
      s"SELECT type_name, key, value FROM ${table.qualified} WHERE key IN (${configs.map(c => literal(c.key)).mkString(", ")});"
    def query(): Seq[(String, String, String)] = {
      WithClose(cx.createStatement()) { st =>
        WithClose(st.executeQuery(select)) { rs =>
          Iterator.continually(rs).takeWhile(_.next()).map(r => (r.getString(1), r.getString(2), r.getString(3))).toList
        }
      }
    }
    if (cx.getAutoCommit) {
      // the table normally exists, so skip the check for it and handle the error if it doesn't
      try { query() } catch {
        case e: SQLException if e.getSQLState == UndefinedTable => Seq.empty
      }
    } else if (exists(cx, table)) {
      // note: we can't rely on the error in a transaction, as it would cause the transaction to be aborted
      query()
    } else {
      Seq.empty
    }
  }

  /**
   * Read user data for the given type
   *
   * @param cx connection
   * @param schema database schema
   * @param typeName feature type name
   * @return
   */
  def read(cx: Connection, schema: String, typeName: String): Map[String, String] = {
    val map = Map.newBuilder[String, String]
    val userDataSql = s"select key, value from ${escape(schema)}.${UserDataTable.Name.quoted} where type_name = ?"
    WithClose(cx.prepareStatement(userDataSql)) { statement =>
      statement.setString(1, typeName)
      WithClose(statement.executeQuery()) { rs =>
        while (rs.next()) {
          map += rs.getString(1) -> rs.getString(2)
        }
      }
    }
    map.result()
  }
}
