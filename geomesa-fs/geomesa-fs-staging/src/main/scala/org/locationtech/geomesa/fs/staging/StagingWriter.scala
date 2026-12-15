/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import com.typesafe.scalalogging.LazyLogging
import org.geotools.api.feature.simple.SimpleFeature
import org.geotools.util.factory.Hints
import org.locationtech.geomesa.fs.staging.CopyFormat.RowBuffer
import org.locationtech.geomesa.fs.staging.StagingConfig.{Durability, SortType}
import org.locationtech.geomesa.fs.staging.StagingWriter.{OffsetConflictException, OffsetRange, PartitionBuffer, WriterOptions}
import org.locationtech.geomesa.fs.storage.core.Partition
import org.locationtech.geomesa.utils.io.WithClose
import org.postgresql.PGConnection

import java.io.{Closeable, Flushable, IOException}
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Executors, ScheduledExecutorService, ThreadFactory, TimeUnit}
import javax.sql.DataSource
import scala.util.control.NonFatal

/**
 * Appending writer. Features are buffered in memory, and periodically flushed to the database. Each flush
 * is a single transaction, which bulk loads each of the partitions that have been written to.
 *
 * If a flush fails, the features in that flush are discarded and an exception is thrown - note that the
 * exception may not be thrown until a subsequent call to `write`, `flush` or `close`.
 *
 * Features can optionally be associated with an offset in an ordered source, for example a Kafka topic and
 * partition. The last offset for each source is persisted in the same transaction as the features, and can be
 * retrieved with `getOffsets` in order to resume reading from the source without losing or duplicating any
 * features.
 *
 * The writer tracks the offset that it expects to find in the database for each source - the one that it last
 * persisted, or the one that it read with `getOffsets`. A flush will fail with an `OffsetConflictException` if
 * the database holds a different offset, which means that either another writer has written from the source, or
 * the database has lost writes that were committed. `getOffsets` must be called before any features with
 * offsets are written, and again after any failed flush that included offsets - until then, writing a feature
 * with an offset will fail with an `IOException`.
 *
 * This class is thread-safe. If a flush interval is configured, the writer uses a (daemon) thread for periodic
 * flushes, which is stopped when the writer is closed.
 *
 * @param dataSource data source
 * @param sql sql statements
 * @param config feature type config
 * @param options writer options
 */
class StagingWriter(
    dataSource: DataSource,
    sql: StagingSql,
    config: StagingConfig,
    options: WriterOptions
  ) extends Closeable with Flushable with LazyLogging {

  private val typeName = config.sft.getTypeName
  private val sortType = config.sort.map(_.sortType).getOrElse(SortType.Text)

  private val buffers = scala.collection.mutable.Map.empty[Partition, PartitionBuffer]
  // offsets for the features that are currently buffered, keyed by source
  private val offsets = scala.collection.mutable.Map.empty[String, OffsetRange]
  // the offset that we expect to find in the database for each source, which is either the offset that we last
  // persisted or the offset that we last read - we expect there not to be an offset for any other source
  private val pins = scala.collection.mutable.Map.empty[String, Long]
  // true if we know what's in the database, i.e. we've read the offsets and haven't had a failed flush since
  private var pinned = false
  // the failed flush that caused us to stop tracking the offsets, if any
  private var failure: Throwable = _

  private var count = 0
  private var bytes = 0L
  private var error: Throwable = _
  private var closed = false

  // each writer has its own flush thread, so that a flush that is blocked doesn't hold up any other writers
  private val executor: Option[ScheduledExecutorService] =
    if (options.flushMillis <= 0) { None } else {
      val executor = Executors.newSingleThreadScheduledExecutor(StagingWriter.Threads)
      val task: Runnable = () => backgroundFlush()
      executor.scheduleWithFixedDelay(task, options.flushMillis, options.flushMillis, TimeUnit.MILLISECONDS)
      Some(executor)
    }

  /**
   * Write a feature. Note that the feature may not be persisted until `flush` or `close` is called.
   *
   * The feature ID will be a random UUID, unless `Hints.PROVIDED_FID` or `Hints.USE_PROVIDED_FID` is set
   * in the feature user data.
   *
   * @param feature feature
   * @return the feature id
   */
  def write(feature: SimpleFeature): String = synchronized {
    checkState()
    buffer(feature)
  }

  /**
   * Write a feature that was read from an ordered source, for example a Kafka topic and partition. The offset
   * will be persisted in the same transaction as the feature, and can be retrieved with `getOffsets`.
   *
   * The persisted offsets must be read with `getOffsets` before any features with offsets are written, and
   * again after any failed flush that included offsets.
   *
   * Offsets for a source must be written in increasing order. When the feature is flushed, if the offset
   * persisted for the source is not the one that this writer last persisted or read, then the flush will fail
   * with an `OffsetConflictException`, and none of the features in the flush will be persisted. After any
   * failure, call `getOffsets` and re-read the source starting after the persisted offset.
   *
   * @param feature feature
   * @param source identifier for the source that the feature was read from, e.g. `my-topic-0`
   * @param offset offset of the feature in the source
   * @throws IllegalStateException if the persisted offsets have never been read with `getOffsets`
   * @throws IOException if the persisted offsets have not been read with `getOffsets` since a failed flush - the
   *                     cause is the failure from the flush
   * @throws IllegalArgumentException if the offset is not greater than the offsets already written for the source
   * @return the feature id
   */
  def write(feature: SimpleFeature, source: String, offset: Long): String = synchronized {
    checkState()
    if (!pinned) {
      // note: a failed flush is an i/o error and not a usage error, as it may have been seen by a different thread
      if (failure != null) {
        throw new IOException(
          s"A flush has failed for '$typeName', features have been lost - the persisted offsets must be re-read " +
              "with `getOffsets` before writing features with offsets", failure)
      }
      throw new IllegalStateException(
        "The persisted offsets must be read with `getOffsets` before writing features with offsets")
    }
    val range = offsets.get(source)
    range.foreach { r =>
      if (offset <= r.last) {
        throw new IllegalArgumentException(
          s"Offsets must be written in increasing order, but got offset $offset after offset ${r.last} " +
              s"for source '$source'")
      }
    }
    val fid = buffer(feature, flush = false)
    offsets.put(source, OffsetRange(source, range.fold(offset)(_.first), offset))
    flushIfNeeded()
    fid
  }

  /**
   * Reads the last offset persisted for each source, and pins this writer to them: the next flush
   * for a source will fail unless the database still holds the offset returned here (or still holds
   * no offset, for a source that is not returned).
   *
   * To resume reading from a source, start with the offset following the one returned here. A source that is
   * not returned here must be read from the beginning, as there is nothing to indicate whether it has been
   * written before - a first write that was lost by the database can't be detected.
   *
   * This must be called before any features with offsets are written, and again after any failed flush that
   * included offsets. It should also be called whenever the sources may have been written by someone else, for
   * example when Kafka partitions are assigned.
   *
   * Since the sources are expected to be re-read from the offsets returned here, this clears any error from a
   * background flush that has not been thrown yet.
   *
   * @throws IllegalStateException if features with offsets are buffered - flush first
   * @throws IllegalArgumentException if the feature type has been removed
   * @return map of source to the last offset persisted
   */
  def getOffsets(): Map[String, Long] = synchronized {
    if (closed) {
      throw new IOException("Writer has been closed")
    } else if (offsets.nonEmpty) {
      throw new IllegalStateException(
        s"Can't read offsets while there are features buffered for sources ${offsets.keys.toSeq.sorted.mkString("'", "', '", "'")}" +
            " - flush the writer first")
    }
    val result = WithClose(dataSource.getConnection) { cx =>
      val offsets = WithClose(cx.prepareStatement(sql.offsets)) { statement =>
        statement.setString(1, typeName)
        WithClose(statement.executeQuery()) { rs =>
          val result = Map.newBuilder[String, Long]
          while (rs.next()) {
            result += rs.getString(1) -> rs.getLong(2)
          }
          result.result()
        }
      }
      // note: check for the feature type after reading the offsets, as removing it deletes the offsets, which
      // would otherwise look like the sources have never been written
      val exists = WithClose(cx.prepareStatement(sql.spec)) { statement =>
        statement.setString(1, typeName)
        WithClose(statement.executeQuery())(_.next())
      }
      if (!exists) {
        throw new IllegalArgumentException(s"Schema '$typeName' does not exist")
      }
      offsets
    }
    pins.clear()
    pins ++= result
    pinned = true
    failure = null
    // any features lost by a background flush will be re-read from the offsets that we're returning
    error = null
    result
  }

  private def checkState(): Unit = {
    if (closed) {
      throw new IOException("Writer has been closed")
    }
    throwPendingError()
  }

  private def buffer(feature: SimpleFeature, flush: Boolean = true): String = {
    val partition = config.partition(feature)
    // note: evaluate everything that might fail before we create a buffer for the partition, as an empty
    // buffer would end up creating an empty table
    val sort = config.sort.map(_.evaluate(feature)).orNull
    val fid = StagingWriter.featureId(feature)
    val data = config.serializer.serialize(feature)
    val buffer = buffers.getOrElseUpdate(partition, {
      val (start, end) = config.bounds(feature)
      PartitionBuffer(partition.toString, start.toString, end.toString, new RowBuffer(sortType))
    })
    val before = buffer.rows.size
    try { buffer.rows.add(fid, sort, data) } catch {
      case NonFatal(e) =>
        if (buffer.rows.count == 0) {
          buffers.remove(partition)
        }
        throw e
    }
    count += 1
    bytes += buffer.rows.size - before
    if (flush) {
      flushIfNeeded()
    }
    fid
  }

  private def flushIfNeeded(): Unit = {
    if (count >= options.batchSize || bytes >= options.batchBytes) {
      flushBuffers()
    }
  }

  override def flush(): Unit = synchronized {
    throwPendingError()
    flushBuffers()
  }

  override def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      executor.foreach(_.shutdown())
      throwPendingError()
      flushBuffers()
    }
  }

  private def backgroundFlush(): Unit = synchronized {
    if (!closed && error == null) {
      try { flushBuffers() } catch {
        case NonFatal(e) =>
          logger.error(s"Error flushing features for '$typeName':", e)
          error = e
      }
    }
  }

  private def throwPendingError(): Unit = {
    if (error != null) {
      val e = error
      error = null
      e match {
        case conflict: OffsetConflictException => throw conflict
        case _ => throw new IOException("Error in background flush, features have been lost:", e)
      }
    }
  }

  private def flushBuffers(): Unit = {
    if (count == 0) {
      return
    }
    // note: sort the partitions so that we always take out our locks in a consistent order
    val batch = buffers.values.toArray.sortBy(_.partition)
    // note: sort the sources so that we always take out our locks in a consistent order
    val ranges = offsets.values.toArray.sortBy(_.source)
    val flushed = count
    buffers.clear()
    offsets.clear()
    count = 0
    bytes = 0L
    var committed = false
    try {
      StagingSql.transaction(dataSource) { cx =>
        if (config.durability == Durability.Async) {
          WithClose(cx.createStatement())(_.execute("SET LOCAL synchronous_commit = off"))
        }
        // note: this locks the offsets, so that only one writer at a time can write features from a source
        updateOffsets(cx, ranges)
        val tables = lookupTables(cx, batch)
        val copy = cx.unwrap(classOf[PGConnection]).getCopyAPI
        batch.foreach { buffer =>
          val table =
            tables.getOrElse(buffer.partition, throw new IllegalStateException(s"No table for partition ${buffer.partition}"))
          val in = copy.copyIn(s"COPY ${sql.qualified(table)} (fid, sort, data) FROM STDIN (FORMAT binary)")
          try {
            in.writeToCopy(CopyFormat.Header, 0, CopyFormat.Header.length)
            in.writeToCopy(buffer.rows.buffer, 0, buffer.rows.size)
            in.writeToCopy(CopyFormat.Trailer, 0, CopyFormat.Trailer.length)
            in.endCopy()
          } finally {
            if (in.isActive) {
              in.cancelCopy()
            }
          }
        }
      }
      committed = true
      // note: we only track the new offsets once they've been committed
      ranges.foreach(range => pins.put(range.source, range.last))
      logger.debug(s"Flushed $flushed features to ${batch.length} partitions for '$typeName'")
    } catch {
      case NonFatal(e) =>
        val failed = e match {
          case conflict: OffsetConflictException => conflict
          case _ => new IOException(s"Error writing $flushed features for '$typeName', features have been lost:", e)
        }
        if (ranges.nonEmpty) {
          failure = failed
        }
        throw failed
    } finally {
      // note: a flush without any offsets doesn't change what's in the database for our sources
      if (!committed && ranges.nonEmpty) {
        // the transaction may or may not have been applied, so we don't know what's in the database anymore
        pins.clear()
        pinned = false
      }
    }
  }

  /**
   * Persists the offsets for the features being written, verifying that the offset in the database for each
   * source is still the one that we last persisted or read
   *
   * @param cx connection
   * @param ranges offsets being written
   */
  private def updateOffsets(cx: Connection, ranges: Array[OffsetRange]): Unit = {
    if (ranges.nonEmpty) {
      // note: take the feature type lock before we lock any offset rows, as removing the feature type takes
      // the type lock and then deletes the offsets - otherwise the two can deadlock
      WithClose(cx.prepareStatement(sql.lockTypeShared)) { statement =>
        statement.setString(1, typeName)
        statement.execute()
      }
      WithClose(cx.prepareStatement(sql.updateOffsetExpected)) { update =>
        WithClose(cx.prepareStatement(sql.insertOffset)) { insert =>
          ranges.foreach { range =>
            val expected = pins.get(range.source)
            val updated = expected match {
              case Some(e) =>
                // note: if we're writing offsets that aren't newer than the expected one, then it's a conflict
                // regardless of what's in the database
                e < range.first && {
                  update.setLong(1, range.last)
                  update.setString(2, typeName)
                  update.setString(3, range.source)
                  update.setLong(4, e)
                  update.executeUpdate() == 1
                }

              case None =>
                insert.setString(1, typeName)
                insert.setString(2, range.source)
                insert.setLong(3, range.last)
                insert.executeUpdate() == 1
            }
            if (!updated) {
              val actual = WithClose(cx.prepareStatement(sql.offset)) { statement =>
                statement.setString(1, typeName)
                statement.setString(2, range.source)
                WithClose(statement.executeQuery())(rs => if (rs.next()) { Some(rs.getLong(1)) } else { None })
              }
              throw new OffsetConflictException(typeName, range.source, range.first, expected, actual)
            }
          }
        }
      }
    }
  }

  /**
   * Gets the active table for each partition, creating it if needed. This also takes out the locks that
   * prevent the tables from being sealed until our transaction completes
   *
   * @param cx connection
   * @param batch partitions being written
   * @return map of partition to table name
   */
  private def lookupTables(cx: Connection, batch: Array[PartitionBuffer]): Map[String, String] = {
    def array(values: Array[PartitionBuffer], value: PartitionBuffer => String): java.sql.Array =
      cx.createArrayOf("text", values.map(value(_).asInstanceOf[AnyRef]))
    WithClose(cx.prepareStatement(sql.tables)) { statement =>
      statement.setString(1, typeName)
      statement.setArray(2, array(batch, _.partition))
      statement.setArray(3, array(batch, _.start))
      statement.setArray(4, array(batch, _.end))
      WithClose(statement.executeQuery()) { rs =>
        val result = Map.newBuilder[String, String]
        while (rs.next()) {
          result += rs.getString(1) -> rs.getString(2)
        }
        result.result()
      }
    }
  }
}

object StagingWriter {

  /**
   * Writer options
   *
   * @param batchSize number of features to buffer before flushing
   * @param batchBytes size of features to buffer before flushing, in bytes
   * @param flushMillis interval at which to flush buffered features, in millis, or zero to disable
   */
  case class WriterOptions(batchSize: Int, batchBytes: Long, flushMillis: Long)

  private object Threads extends ThreadFactory {
    private val count = new AtomicInteger(0)
    override def newThread(r: Runnable): Thread = {
      val thread = new Thread(r, s"geomesa-staging-flush-${count.getAndIncrement()}")
      thread.setDaemon(true)
      thread
    }
  }

  /**
   * Indicates that features could not be written, as the offset persisted for their source is not the one that
   * the writer expected. Either:
   *
   *  - the offsets being written are not newer than the offset that the writer last persisted or read, which
   *    means that the source was not read starting after that offset
   *  - the persisted offset is ahead of what the writer expected or was writing, which means that another writer
   *    has written features from the same source
   *  - the persisted offset is behind what the writer expected, or is missing, which means that the database has
   *    lost writes that were committed - for example after a crash with `async` durability, a fail-over or a
   *    restore
   *
   * None of the features in the flush were persisted. In each case, the source should be re-read starting
   * after the offset returned by `StagingWriter.getOffsets`.
   *
   * @param typeName feature type name
   * @param source source of the features
   * @param offset first offset that was being written
   * @param expected the persisted offset that the writer expected, i.e. the one that it last persisted or read -
   *                 empty if the writer expected there not to be an offset
   * @param actual the persisted offset, if there is one
   */
  class OffsetConflictException(
      val typeName: String,
      val source: String,
      val offset: Long,
      val expected: Option[Long],
      val actual: Option[Long]
    ) extends IOException(OffsetConflictException.message(typeName, source, offset, expected, actual))

  object OffsetConflictException {
    private def message(
        typeName: String,
        source: String,
        offset: Long,
        expected: Option[Long],
        actual: Option[Long]): String = {
      val prefix = s"Could not write features for '$typeName' starting at offset $offset of source '$source', as"
      expected.filter(_ >= offset) match {
        case Some(e) =>
          // the offsets being written aren't newer than the expected one, regardless of what's in the database
          s"$prefix the writer has already persisted or read offset $e for this source - the source must be " +
              "read starting after the persisted offset"

        case None =>
          val found = actual.fold("there is no persisted offset")(a => s"the persisted offset is $a")
          val wanted = expected.fold("")(e => s" instead of the expected offset $e")
          // the persisted offset is ahead if it covers the offsets being written, or if it's newer than expected
          // (which includes any offset at all, if we didn't expect one)
          val ahead = actual.exists(a => a >= offset || expected.forall(_ < a))
          val cause =
            if (ahead) {
              "another writer has written features from this source"
            } else {
              "the database has lost writes that were committed (for example after a crash with async " +
                  "durability, a fail-over or a restore), or the offsets have been removed"
            }
          s"$prefix $found$wanted - $cause"
      }
    }
  }

  /**
   * Range of offsets for features that have been buffered
   *
   * @param source source of the features
   * @param first first offset buffered
   * @param last last offset buffered
   */
  private case class OffsetRange(source: String, first: Long, last: Long)

  /**
   * Buffered rows for a partition
   *
   * @param partition partition, as json
   * @param start start time of the partition
   * @param end end time of the partition
   * @param rows buffered rows
   */
  private case class PartitionBuffer(partition: String, start: String, end: String, rows: RowBuffer)

  /**
   * Gets the id to use for a feature
   *
   * @param feature feature
   * @return
   */
  private def featureId(feature: SimpleFeature): String = {
    val provided = feature.getUserData.get(Hints.PROVIDED_FID)
    if (provided != null) {
      provided.toString
    } else if (feature.getUserData.get(Hints.USE_PROVIDED_FID) == java.lang.Boolean.TRUE && feature.getID != null && feature.getID.nonEmpty) {
      feature.getID
    } else {
      UUID.randomUUID().toString
    }
  }
}
