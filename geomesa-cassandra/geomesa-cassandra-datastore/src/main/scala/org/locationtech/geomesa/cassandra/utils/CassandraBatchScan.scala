/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.utils

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{ResultSet, Row, SimpleStatement}
import org.locationtech.geomesa.cassandra.data.CassandraQueryPlan
import org.locationtech.geomesa.cassandra.utils.CassandraBatchScan.{TimedRow, TimedRows}
import org.locationtech.geomesa.index.utils.AbstractBatchScan
import org.locationtech.geomesa.index.utils.ThreadManagement.{LowLevelScanner, ManagedScan, Timeout}
import org.locationtech.geomesa.utils.collection.CloseableIterator

private class CassandraBatchScan(session: CqlSession, ranges: Seq[SimpleStatement], threads: Int, buffer: Int)
    extends AbstractBatchScan[SimpleStatement, TimedRow](ranges, threads, buffer, CassandraBatchScan.Sentinel) {

  override protected def scan(range: SimpleStatement): CloseableIterator[TimedRow] =
    CloseableIterator(new TimedRows(session.execute(range)))
}

object CassandraBatchScan {

  private val Sentinel: TimedRow = TimedRow(null, 0L)

  /**
   * A row, along with the time that it was read. Rows may be buffered before they are used, so this has to be tracked
   * in order to interpret values that are relative to the current time, i.e. `ttl`
   *
   * @param row row
   * @param time time right before the row was requested, in millis since the java epoch
   */
  case class TimedRow(row: Row, time: Long)

  /**
   * Tracks the time that each row was read
   *
   * @param execute executes the query
   * @param clock current time, in millis since the java epoch
   */
  private[cassandra] class TimedRows(execute: => ResultSet, clock: () => Long = () => System.currentTimeMillis())
      extends Iterator[TimedRow] {

    // note: `time` has to be initialized before the query is executed
    private var time = clock()
    private val results = execute
    private val rows = results.iterator()

    override def hasNext: Boolean = {
      // the driver requests the next page once all the rows in the current page have been consumed
      if (results.getAvailableWithoutFetching == 0) {
        time = clock()
      }
      rows.hasNext
    }

    override def next(): TimedRow = TimedRow(rows.next(), time)
  }

  def apply(
      plan: CassandraQueryPlan,
      session: CqlSession,
      ranges: Seq[SimpleStatement],
      threads: Int,
      timeout: Option[Timeout]): CloseableIterator[TimedRow] = {
    val scanner = new CassandraBatchScan(session, ranges, threads, 100000)
    timeout match {
      case None => scanner.start()
      case Some(t) => new ManagedScan(new CassandraScanner(scanner), t, plan)
    }
  }

  private class CassandraScanner(scanner: CassandraBatchScan) extends LowLevelScanner[TimedRow] {
    override def iterator: Iterator[TimedRow] = scanner.start()
    override def close(): Unit = scanner.close()
  }
}
