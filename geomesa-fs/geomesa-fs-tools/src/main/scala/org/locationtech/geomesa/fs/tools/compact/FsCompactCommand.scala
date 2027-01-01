/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.tools.compact

import com.beust.jcommander.{Parameter, ParameterException, Parameters}
import com.typesafe.scalalogging.LazyLogging
import org.geotools.filter.text.ecql.ECQL
import org.locationtech.geomesa.fs.data.FileSystemDataStore
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SortMetadata
import org.locationtech.geomesa.fs.storage.core.CompactionOptions
import org.locationtech.geomesa.fs.tools.FsDataStoreCommand
import org.locationtech.geomesa.fs.tools.FsDataStoreCommand.{FsParams, PartitionParam}
import org.locationtech.geomesa.fs.tools.compact.FsCompactCommand.CompactParams
import org.locationtech.geomesa.index.conf.QueryProperties
import org.locationtech.geomesa.tools.Command.CommandException
import org.locationtech.geomesa.tools._
import org.locationtech.geomesa.tools.utils.TerminalCallback
import org.locationtech.geomesa.utils.text.TextTools

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, Executors}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.control.NonFatal

class FsCompactCommand extends FsDataStoreCommand with LazyLogging {

  override val name: String = "compact"
  override val params = new CompactParams

  override def execute(): Unit = withDataStore(compact)

  def compact(ds: FileSystemDataStore): Unit = {
    Command.user.info("Beginning compaction process...")

    val storage = ds.storage(params.featureName)

    val toCompact = if (params.loadedPartitions.isEmpty) { storage.metadata.partitions() } else {
      val filtered = params.loadedPartitions.filter(storage.metadata.files().forPartition(_).scan().nonEmpty)
      if (filtered.isEmpty) {
        throw new ParameterException(s"Partition(s) did not match any files: ${params.loadedPartitions.mkString(", ")}")
      } else if (filtered.size != params.loadedPartitions.size) {
        val unmatched = params.loadedPartitions.filterNot(filtered.contains)
        Command.user.warn(s"Some partition did not match any files: ${unmatched.mkString(", ")}")
      }
      filtered
    }

    Command.user.info(s"Compacting ${toCompact.size} partitions")

    val options = try { params.options } catch {
      case NonFatal(e) => throw new ParameterException(s"Invalid compaction options: ${e.getMessage}", e)
    }
    try { options.sortBy.foreach(SortMetadata.normalize(storage.sft, _)) } catch {
      case NonFatal(e) => throw new ParameterException(s"Invalid sort expression: ${e.getMessage}", e)
    }
    val pending = new AtomicInteger(0)

    val start = System.currentTimeMillis()
    val status = TerminalCallback()

    val total = toCompact.length
    val latch = new CountDownLatch(total)
    val failure = new AtomicReference[Throwable]()
    val threads = math.max(1, math.min(params.threads, total))
    val executor = Executors.newFixedThreadPool(threads)
    // each thread may sort features in memory, so split up the available memory between them
    val threadOptions =
      if (QueryProperties.SortMemoryThreshold.option.isDefined) { options } else {
        options.copy(sortMemory = math.max(1L, options.sortMemory / threads))
      }

    try {
      toCompact.foreach { p =>
        executor.submit(
          new Runnable() {
            override def run(): Unit = {
              try {
                logger.info(s"Compacting $p")
                if (storage.metadata.compact(p, threadOptions).pending) {
                  pending.incrementAndGet()
                }
              } catch {
                // note: we track any failure, including out of memory errors, as otherwise it would be
                // swallowed by the executor, and the command would appear to succeed
                case e: Throwable =>
                  failure.compareAndSet(null, e)
                  logger.error(s"Error processing partition '$p':", e)
              } finally {
                latch.countDown()
              }
            }
          }
        )
      }
    } finally {
      executor.shutdown()
    }

    while (latch.getCount > 0) {
      Thread.sleep(1000)
      status("", 1f - latch.getCount.toFloat / total, Seq.empty, done = false)
    }
    status("", 1f, Seq.empty, done = true)
    Option(failure.get()).foreach(e => throw new CommandException("Compaction failed").initCause(e))
    Command.user.info(s"Compaction complete in ${TextTools.getTime(start)}")
    if (pending.get > 0) {
      Command.user.info(s"${pending.get} partition(s) were compacted, and may have more files to compact - run the command again to continue")
    }
  }
}

object FsCompactCommand {

  @Parameters(commandDescription = "Compact partitions")
  class CompactParams extends FsParams
      with RequiredTypeNameParam with PartitionParam {

    @Parameter(names = Array("-t", "--threads"), description = "Number of threads to use for compaction")
    var threads: Integer = 4

    @Parameter(names = Array("--sort-by"), description = "ECQL expression used to sort the features in each file")
    var sortBy: String = _

    @Parameter(names = Array("--max-files"), description = "Max number of files to compact at once in each partition")
    var maxFiles: Integer = 100

    @Parameter(
      names = Array("--delete-threshold"),
      description = "Always re-write files where the fraction of deleted features is greater than this threshold, from 0 to 1")
    var deleteThreshold: java.lang.Double = 0.1

    @Parameter(
      names = Array("--idle-time"),
      description =
        "Only merge small files of a similar size in partitions that have been added to more recently than this, e.g. '2 days'")
    var idleTime: String = _

    /**
     * Gets the compaction options
     *
     * @return
     */
    def options: CompactionOptions = {
      val idle = Option(idleTime).map(Duration(_)).map {
        case d: FiniteDuration => d
        case d => throw new IllegalArgumentException(s"Idle time must be a finite duration: $d")
      }
      CompactionOptions(Option(sortBy).map(ECQL.toExpression), maxFiles, deleteThreshold, idle)
    }
  }
}
