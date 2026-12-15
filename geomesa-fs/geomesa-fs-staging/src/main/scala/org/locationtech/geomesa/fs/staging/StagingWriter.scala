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
 * retrieved with `StagingDataStore.getOffsets` in order to resume reading from the source without losing or
 * duplicating any features.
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
   * will be persisted in the same transaction as the feature, and can be retrieved with
   * `StagingDataStore.getOffsets`.
   *
   * Offsets for a source must be written in increasing order. When the feature is flushed, if a newer offset
   * has already been persisted for the source (generally by another writer), then the flush will fail with an
   * `OffsetConflictException`, and none of the features in the flush will be persisted. After any failure,
   * the source should be re-read starting after the persisted offset.
   *
   * @param feature feature
   * @param source identifier for the source that the feature was read from, e.g. `my-topic-0`
   * @param offset offset of the feature in the source
   * @throws IllegalArgumentException if the offset is not greater than the offsets already written for the source
   * @return the feature id
   */
  def write(feature: SimpleFeature, source: String, offset: Long): String = synchronized {
    checkState()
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
      logger.debug(s"Flushed $flushed features to ${batch.length} partitions for '$typeName'")
    } catch {
      case e: OffsetConflictException => throw e
      case NonFatal(e) => throw new IOException(s"Error writing $flushed features for '$typeName', features have been lost:", e)
    }
  }

  /**
   * Persists the offsets for the features being written, verifying that there haven't been any newer offsets
   * written for each source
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
      WithClose(cx.prepareStatement(sql.updateOffset)) { statement =>
        ranges.foreach { range =>
          statement.setString(1, typeName)
          statement.setString(2, range.source)
          statement.setLong(3, range.last)
          statement.setLong(4, range.first)
          if (statement.executeUpdate() < 1) {
            throw new OffsetConflictException(typeName, range.source, range.first)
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
   * Indicates that features could not be written, as newer features from the same source have already been
   * written (generally by another writer). None of the features in the flush were persisted. The source should
   * be re-read starting after the offset returned by `StagingDataStore.getOffsets`.
   *
   * @param typeName feature type name
   * @param source source of the features
   * @param offset first offset that was being written
   */
  class OffsetConflictException(val typeName: String, val source: String, val offset: Long)
      extends IOException(
        s"Could not write features for '$typeName' starting at offset $offset of source '$source', " +
            "as that offset has already been written")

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
