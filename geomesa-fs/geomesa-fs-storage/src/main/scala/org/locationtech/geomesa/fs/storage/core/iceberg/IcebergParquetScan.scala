/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.iceberg

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg._
import org.apache.iceberg.data.parquet.GenericParquetReaders
import org.apache.iceberg.data.{GenericDeleteFilter, InternalRecordWrapper, Record}
import org.apache.iceberg.expressions.{Evaluator, Expression, Expressions}
import org.apache.iceberg.parquet.Parquet
import org.geotools.api.feature.simple.SimpleFeature
import org.locationtech.geomesa.fs.storage.core.iceberg.IcebergFilterConverter.ReferenceVisitor
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.concurrent.CachedThreadPool
import org.locationtech.geomesa.utils.io.IsCloseableImplicits.ExecutorServiceIsCloseable
import org.locationtech.geomesa.utils.io.{CloseWithLogging, IsCloseable, WithClose}

import java.io.Closeable
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import scala.util.control.NonFatal

/**
 * Reads parquet files based on an iceberg table scan
 *
 * @param table table to scan
 * @param schema read schema
 * @param filter filter
 * @param threads number of threads used to execute
 * @param fileFilter optional filter for restricting the files that are scanned
 * @param snapshotId optional snapshot to pin the scan to
 */
class IcebergParquetScan(
    table: Table,
    schema: SimpleFeatureIcebergSchema,
    filter: Expression,
    threads: Int,
    fileFilter: Option[String => Boolean] = None,
    snapshotId: Option[Long] = None
  ) extends CloseableIterator[SimpleFeature] with LazyLogging {

  import scala.collection.JavaConverters._

  private val queue = new LinkedBlockingQueue[StructLike](10000)
  private val closed = new AtomicBoolean(false)
  private val failure = new AtomicReference[Throwable]()

  private val row = StructSimpleFeature(schema)

  // WithClose here shuts down the executor service, but already submitted tasks will still be executed
  // note: we have to be explicit, as starting with Java 19 ExecutorService extends AutoCloseable which means two implicits match
  private implicit val exIsCloseable: ExecutorServiceIsCloseable = IsCloseable.executorServiceIsCloseable
  private val ex =
    WithClose(new CachedThreadPool(threads)) { pool =>
      // note: exclude z2 cols even if there's no transform
      // note: scans are immutable, each refinement returns a new scan
      val scan = snapshotId.foldLeft(table.newScan().caseSensitive(false).project(schema.schema).filter(filter)) {
        case (scan, id) => scan.useSnapshot(id)
      }
      try {
        WithClose(scan.planTasks()) { plan =>
          WithClose(plan.iterator()) { tasks =>
            var taskCount = 0
            var fileCount = 0
            logger.debug("Submitting tasks")
            tasks.forEachRemaining { task =>
              val fileTasks = task.files().asScala.toSeq
              val filteredTasks = fileFilter match {
                case None => fileTasks
                case Some(filt) =>
                  fileTasks.filter { fileTask =>
                    val res = filt.apply(fileTask.file().location())
                    if (!res) {
                      logger.debug(
                        s"Skipping file ${fileTask.file().location()} [${fileTask.start()}:${fileTask.length()}] due to file filter")
                    }
                    res
                  }
              }
              if (filteredTasks.nonEmpty) {
                logger.trace(s"Submitting task with ${filteredTasks.size} file(s)")
                pool.submit(new TaskRunnable(filteredTasks))
                taskCount += 1
                fileCount += filteredTasks.size
              }
            }
            logger.debug(s"Submitted $taskCount tasks (scanning $fileCount total files) using $threads threads")
          }
        }
      } finally {
        CloseWithLogging(Option(scan).collect { case c: Closeable => c })
      }
      pool
    }

  private var current: StructLike = _

  override def hasNext: Boolean = {
    Option(failure.get()).foreach(e => throw new RuntimeException("Error reading Iceberg data", e))
    if (current != null) {
      return true
    }
    current = queue.poll()
    if (current != null) {
      return true
    }

    if (closed.get()) {
      false
    } else if (ex.isTerminated) {
      Option(failure.get()).foreach(e => throw new RuntimeException("Error reading Iceberg data", e))
      current = queue.poll()
      current != null
    } else {
      while (current == null && !ex.isTerminated) {
        current = queue.poll(100, TimeUnit.MILLISECONDS)
      }
      Option(failure.get()).foreach(e => throw new RuntimeException("Error reading Iceberg data", e))
      current != null
    }
  }

  override def next(): SimpleFeature = {
    if (hasNext) {
      row.setRow(current)
      current = null
      row
    } else {
      Iterator.empty.next
    }
  }

  override def close(): Unit = {
    if (closed.compareAndSet(false, true)) {
      ex.shutdownNow()
      ex.awaitTermination(1, TimeUnit.SECONDS)
    }
  }

  private class TaskRunnable(tasks: Seq[FileScanTask]) extends Runnable {
    override def run(): Unit = {
      try {
        tasks.foreach { task =>
          if (!closed.get()) {
            WithClose(IcebergParquetScan.read(table, schema, task))(_.foreach(queue.put))
          }
        }
      } catch {
        case e: Throwable =>
          // submit captures all throwables in its Future. Publish even fatal failures to the reader so
          // a failed task cannot appear to be an empty input (and cause compaction to discard its rows).
          failure.compareAndSet(null, e)
          if (NonFatal(e)) {
            logger.error("Error running scan task:", e)
          } else {
            throw e
          }
      }
    }
  }
}

object IcebergParquetScan extends LazyLogging {

  import scala.collection.JavaConverters._

  /**
   * Reads a single file on the calling thread, returning rows in the order they are stored in the file. Note that
   * the returned feature is re-used for each row.
   *
   * @param table table
   * @param schema read schema
   * @param task file to read, generally from `planFiles` so that the file is not split up
   * @return
   */
  def sequential(table: Table, schema: SimpleFeatureIcebergSchema, task: FileScanTask): CloseableIterator[SimpleFeature] = {
    val row = StructSimpleFeature(schema)
    read(table, schema, task).map { r => row.setRow(r); row }
  }

  /**
   * Reads a file, applying any deletes and residual filters
   *
   * @param table table
   * @param schema read schema
   * @param task file task
   * @return
   */
  private def read(table: Table, schema: SimpleFeatureIcebergSchema, task: FileScanTask): CloseableIterator[StructLike] = {
    val deleteFilter = if (task.deletes().isEmpty) { None } else {
      val filter = new GenericDeleteFilter(table.io(), task, table.schema(), schema.schema)
      require(!filter.hasEqDeletes,
        s"Only positional deletes are supported, but got equality deletes: ${task.deletes().asScala.map(_.location()).mkString(", ")}")
      Some(filter).filter(_.hasPosDeletes)
    }
    val residual = task.residual()
    // we sometimes get residuals that aren't part of the filter, e.g. due to partition spec changes - add them here
    val projection = withResidualColumns(table, deleteFilter.fold(schema.schema)(_.requiredSchema()), residual)
    val iter = readFile(table, task, projection)
    try {
      val withDeletes = deleteFilter.fold[CloseableIterator[StructLike]](iter) { deletes =>
        val index = deletes.deletedRowPositions()
        val position = projection.accessorForField(MetadataColumns.ROW_POSITION.fieldId())
        iter.filterNot(r => index.isDeleted(position.get(r).asInstanceOf[java.lang.Long]))
      }
      if (residual == null || residual == Expressions.alwaysTrue()) { withDeletes } else {
        val filter = new Evaluator(projection.asStruct(), residual, false)
        val wrapper = new InternalRecordWrapper(projection.asStruct())
        withDeletes.filter(r => filter.eval(wrapper.wrap(r)))
      }
    } catch {
      case NonFatal(e) => CloseWithLogging(iter); throw e
    }
  }

  private def readFile(table: Table, task: FileScanTask, projection: Schema): CloseableIterator[StructLike] = {
    logger.debug(s"Reading file ${task.file().location()} [${task.start()}:${task.length()}] with filter: ${task.residual()}")
    val inputFile = table.io().newInputFile(task.file())
    // we have to pass in the file path as a constant
    val idToConstant = java.util.Map.of[Integer, Any](MetadataColumns.FILE_PATH_COLUMN_ID, inputFile.location())
    // note: can't reuse containers b/c we put everything onto the queue - reading row-by-row with reused containers is much slower
    val reader =
      Parquet.read(inputFile)
        .project(projection)
        .split(task.start(), task.length())
        .caseSensitive(false)
        .filter(task.residual())
        .createReaderFunc(fileSchema => GenericParquetReaders.buildReader(projection, fileSchema, idToConstant))
        .build[Record]()
    val iter = reader.iterator()
    CloseableIterator(iter.asScala, CloseWithLogging(Seq(iter, reader)))
  }

  private def withResidualColumns(table: Table, projection: Schema, residual: Expression): Schema = {
    if (residual == null) {
      return projection
    }
    val columns = projection.columns().asScala
    val columnNames = columns.map(_.name()).toSet
    val toAdd = ReferenceVisitor(residual).flatMap { reference =>
      val column = reference.takeWhile(_ != '.')
      if (columnNames.contains(column)) { None } else { Option(table.schema().findField(column)) }
    }
    if (toAdd.isEmpty) {
      projection
    } else {
      new Schema((columns ++ toAdd).asJava, projection.getAliases, projection.identifierFieldIds())
    }
  }
}
