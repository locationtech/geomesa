/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.utils

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg.{DataFile, FileScanTask}
import org.apache.parquet.hadoop.ParquetFileReader
import org.geotools.api.feature.simple.SimpleFeature
import org.geotools.api.filter.expression.Expression
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.iceberg.IcebergParquetScan
import org.locationtech.geomesa.fs.storage.core.observer.FileSystemObserverFactory.NoOpObserver
import org.locationtech.geomesa.fs.storage.core.parquet.io.{IcebergInputFile, ParquetFileSystemWriter}
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SortMetadata
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SortMetadata.{SortBounds, SortValueOrdering}
import org.locationtech.geomesa.fs.storage.core.schema.SimpleFeatureSchema
import org.locationtech.geomesa.fs.storage.core.{CompactionOptions, CompactionResult, FileSystemStorage, Partition}
import org.locationtech.geomesa.index.utils.SortingSimpleFeatureIterator
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.io.{CloseQuietly, WithClose}

import java.util.UUID
import java.util.concurrent.{ExecutionException, Executors}
import scala.collection.mutable.ArrayBuffer
import scala.util.Try
import scala.util.control.NonFatal

/**
 * Stages complete replacement files before publishing a single validated Iceberg rewrite.
 *
 * @param storage storage
 * @param partition partition to compact
 * @param target target file size, if any
 * @param options compaction options
 */
class FileSystemCompaction(storage: FileSystemStorage, partition: Partition, target: Option[Long], options: CompactionOptions)
    extends LazyLogging {

  import FileSystemCompaction._

  import scala.collection.JavaConverters._

  private val sort = options.sortBy.map(SortMetadata.normalize(storage.sft, _))
  // note: we sort by the normalized expression, so that the sort is consistent with what's recorded in the file metadata

  def compact(): CompactionResult = {
    val plans = ArrayBuffer.empty[Plan]
    val outputs = ArrayBuffer.empty[Output]
    try {
      plan().foreach { planned =>
        var plan = planned
        var output: Output = null
        while (output == null) {
          try { output = prepare(plan) } catch {
            case e: UnsortedFileException if !plan.unsorted.contains(e.file) =>
              // files aren't validated when they're written, so treat the file as unsorted (which will sort it), and try
              // the group again. note: each attempt excludes another file, so this won't keep re-trying indefinitely
              logger.warn(s"${e.getMessage} - the file will be sorted again")
              val metadata = Option(storage.fileMetadata.getIfPresent(e.file)).getOrElse(FileMetadata(None, None))
              storage.fileMetadata.put(e.file, metadata.copy(sort = None))
              plan = plan.copy(unsorted = plan.unsorted + e.file)
          }
        }
        plans += plan
        outputs += output
      }
    } catch {
      // note: we want to try to clean up for any failure, including out of memory errors
      case e: Throwable =>
        // clean up the files that were already staged, as nothing is going to be committed
        outputs.flatMap(_.paths).foreach { path =>
          try { storage.table.io().deleteFile(path) } catch { case NonFatal(cleanup) => e.addSuppressed(cleanup) }
        }
        throw e
    }
    val added = commit(plans.toSeq, outputs.toSeq)
    // note: each compaction is limited in what it does, so there may be more to do. we don't check for that here, as
    // it would mean planning again - instead, the next compaction will plan, and find that there's nothing left to do.
    // we only indicate that there may be more to do if we made progress, so that callers can safely loop until there's
    // nothing pending - for example, we may not be able to split up a file if the file size estimate is off
    val pending = plans.zip(outputs).exists { case (plan, output) =>
      val in = plan.files.length
      val out = output.paths.length
      out < in || (in == 1 && out > 1) || plan.overlaps || (plan.sort.isDefined && !plan.sorted) ||
          plan.files.exists(f => plan.tasks.get(f.location()).exists(hasDeletes))
    }
    CompactionResult(plans.flatMap(_.files).toSeq, added, pending)
  }

  private[core] def plan(): Seq[Plan] = {
    storage.table.refresh()
    require(storage.schema.schema.sameSchema(storage.table.schema()), "Reload storage after a table schema change")
    require(storage.partitionSpecId == storage.table.spec().specId(), "Reload storage after a partition spec change")
    Option(storage.table.currentSnapshot()).toSeq.flatMap { snapshot =>
      // snapshots by sequence number, used to determine when a file was added
      lazy val snapshots = storage.table.snapshots().asScala.map(s => s.sequenceNumber() -> s).toMap
      // note: we only want to plan the partitions being compacted, but we don't want the filter applied to the rows
      // note: if the partition doesn't correspond to the partition schemes, for example if the partitioning has been
      // changed, then we don't filter the scan, so that we will detect and reject any incompatible files
      val filter = Some(storage.schemes).filter(_.lengthCompare(partition.values.length) == 0).flatMap(FileScan.partitionFilter(_, partition))
      val scan = filter.foldLeft(storage.table.newScan().useSnapshot(snapshot.snapshotId()))(_.filter(_)).ignoreResiduals()
      val inputs = WithClose(scan.planFiles()) { tasks =>
        tasks.asScala.filter { task =>
          require(storage.table.spec().compatibleWith(storage.table.specs().get(task.file().specId())),
            "Compaction requires input files with a compatible partition spec")
          storage.metadata.partition(task.file()) == partition
        }.map { task =>
          // the snapshot that added the file, if it hasn't been expired
          val snapshot = Option(task.file().fileSequenceNumber()).map(s => snapshots.get(s.longValue()))
          // when the data in the file was originally added - if the file was written by a compaction, then the time is
          // carried forward from the files that were compacted
          // note: if the snapshot has been expired, then we assume that the file is old
          val dataTime = snapshot.map(_.fold(0L)(s => Option(s.summary().get(DataTimeProperty)).fold(s.timestampMillis())(_.toLong)))
          Input(task, hasDeletes(task), dataTime)
        }.toList
      }
      plan(inputs).map { case Group(files, unsorted, overlaps, sort) =>
        val schemaId = storage.table.schema().schemaId()
        val tasks = files.map(f => f.file.location() -> f.task).toMap
        val times = files.map(_.dataTime)
        val dataTime = if (times.forall(_.isDefined)) { Some(times.flatten.max) } else { None }
        Plan(snapshot.snapshotId(), schemaId, storage.table.spec().specId(), partition, files.map(_.file),
          unsorted.map(_.file.location()).toSet, overlaps, tasks, dataTime, sort)
      }
    }
  }

  /**
   * Plans the next steps for compacting a partition. Each compaction does a limited amount of work, but repeated
   * compactions will converge on a partition where the files are the target size, and, if sorting, where the files
   * are sorted and don't overlap each other. In order:
   *
   *  1. Small files are merged
   *  1. If sorting, files that aren't sorted are sorted, and files that overlap each other are merged
   *  1. Large files are split
   *  1. Files with deletes are re-written
   *
   * If a partition is still being written to, then only small files of a similar size are merged, and the steps
   * that would merge the remaining small files and any overlapping files are deferred.
   *
   * @param inputs files in the partition
   * @return
   */
  private def plan(inputs: Seq[Input]): Seq[Group] = {
    val budget = new Budget(options.maxFiles)
    val groups = ArrayBuffer.empty[Group]
    def grouped: Set[Input] = groups.flatMap(_.files).toSet

    val active = isActive(inputs)
    // note: when we're not sorting, the files don't count as unsorted
    val metadata = sort.fold(Map.empty[Input, Option[SortMetadata]])(_ => inputs.zip(readMetadata(inputs.map(_.file)).map(_.sort)).toMap)
    def isSorted(f: Input): Boolean = sort.forall(s => metadata(f).exists(_.sortedBy(s)))
    // files that are sorted, but that we don't have any bounds for, are merged along with the unsorted files
    val (unbounded, bounded) = inputs.partition(f => sort.isDefined && (!isSorted(f) || metadata(f).forall(_.bounds.isEmpty)))
    def group(files: Seq[Input], overlaps: Boolean = false): Group = {
      sort match {
        case Some(_) => Group(files, files.filterNot(isSorted), overlaps, sort)
        case None =>
          // we're not sorting, but if the files are all already sorted the same way, then we keep them sorted
          val sorts = readMetadata(files.map(_.file)).map(_.sort.flatMap(_.normalized))
          val existing = Some(sorts.flatten.distinct).filter(s => s.lengthCompare(1) == 0 && sorts.forall(_.isDefined)).map(_.head)
          // note: make sure that the sort is still valid for the feature type
          existing.filter(s => Try(SortMetadata.normalize(storage.sft, SortMetadata.expression(s))).isSuccess) match {
            case None => Group(files, files, overlaps, None)
            case s => Group(files, Seq.empty, overlaps, s)
          }
      }
    }

    val small = inputs.filter(isSmall)
    if (active || sort.isEmpty) {
      // merge small files - if the partition is being written to, only merge files that are a similar size,
      // so that we don't keep re-writing the same data every time a new file is added
      val merges = if (!active) { Seq(small) } else {
        small.groupBy(f => tier(f.file.fileSizeInBytes())).toSeq.sortBy(_._1).map(_._2).filter(_.lengthCompare(TierMinFiles) >= 0)
      }
      // note: only merge the files if it will reduce the number of files
      merges.foreach(merge => budget.take(merge, reduces).foreach(groups += group(_)))
    } else {
      // files that aren't sorted (or don't have bounds) could overlap anything, so they have to be sorted first -
      // they are sorted by themselves, so that we only have to re-write the files that they turn out to overlap
      budget.take(unbounded, _.nonEmpty).foreach(groups += group(_, overlaps = true))
      // merge files that overlap, along with any small files that are next to each other
      val (overlapping, adjacent) = planSorted(bounded.map(f => f -> metadata(f).get.bounds.get))
      // note: taking the first files in each group ensures that they overlap, so that merging them makes progress
      overlapping.foreach(g => budget.take(g, _.lengthCompare(1) > 0, prioritize = false).foreach(groups += group(_, overlaps = true)))
      adjacent.foreach(g => budget.take(g, reduces, prioritize = false).foreach(groups += group(_)))
    }
    // split up large files, and remove deletes - these files are re-written by themselves
    val rewrites = inputs.filter(f => isLarge(f) || f.deletes).filterNot(grouped.contains)
    groups ++= budget.take(rewrites).map(f => group(Seq(f)))
    groups.toSeq
  }

  /**
   * Groups sorted files that need to be merged, so that they don't overlap each other. The files in each group
   * are ordered by their bounds, so that the low end of the sort range can be merged first.
   *
   * @param inputs sorted files, with their bounds
   * @return groups of files that overlap each other, and groups of small files that are next to each other
   */
  private def planSorted(inputs: Seq[(Input, SortBounds)]): (Seq[Seq[Input]], Seq[Seq[Input]]) = {
    require(inputs.flatMap(_._2.binding).distinct.lengthCompare(1) <= 0,
      s"Files are sorted by different types of values: ${inputs.flatMap(_._2.binding).distinct.mkString(", ")}")
    // note: ordering by bounds ensures that any file that doesn't overlap any other files will
    // cleanly divide the files that come before it from the files that come after it
    val ordered = inputs.sortWith { case ((_, b1), (_, b2)) =>
      val c = SortValueOrdering.compare(b1.min, b2.min)
      c < 0 || (c == 0 && SortValueOrdering.compare(b1.max, b2.max) < 0)
    }.toIndexedSeq
    // consecutive files that all overlap another file, and consecutive small files that don't overlap anything
    val overlapping = ArrayBuffer(ArrayBuffer.empty[Input])
    val adjacent = ArrayBuffer(ArrayBuffer.empty[Input])
    // the largest max bound of the files that come before the current file
    var max: AnyRef = null
    var i = 0
    while (i < ordered.length) {
      val (input, b) = ordered(i)
      // note: since the files are ordered, a file overlaps an earlier file if it starts before the largest
      // max bound so far, and it overlaps a later file if the next file starts before it ends
      val overlaps = (i > 0 && SortValueOrdering.compare(b.min, max) < 0) ||
          (i < ordered.length - 1 && SortValueOrdering.compare(ordered(i + 1)._2.min, b.max) < 0)
      if (overlaps) {
        overlapping.last += input
        adjacent += ArrayBuffer.empty[Input]
      } else {
        overlapping += ArrayBuffer.empty[Input]
        if (isSmall(input)) { adjacent.last += input } else { adjacent += ArrayBuffer.empty[Input] }
      }
      if (i == 0 || SortValueOrdering.compare(b.max, max) > 0) {
        max = b.max
      }
      i += 1
    }
    (overlapping.filter(_.nonEmpty).map(_.toSeq).toSeq, adjacent.filter(_.nonEmpty).map(_.toSeq).toSeq)
  }

  /**
   * Checks if a partition is still being written to, based on the idle time
   *
   * @param inputs files in the partition
   * @return
   */
  private def isActive(inputs: Seq[Input]): Boolean = {
    options.idleTime.exists { idle =>
      // note: we go by when the data was originally added, as compactions re-write the files in new snapshots
      val times = inputs.flatMap(_.dataTime)
      times.nonEmpty && System.currentTimeMillis() - times.max < idle.toMillis
    }
  }

  /**
   * Checks if merging files will result in fewer files
   *
   * @param files files to merge
   * @return
   */
  private def reduces(files: Seq[Input]): Boolean = {
    files.lengthCompare(1) > 0 && target.forall { t =>
      // note: if the files were all written together by a compaction, with the same target size, then we already
      // tried to merge them, and trying again would just re-write them
      lazy val merged = {
        val compacted = readMetadata(files.map(_.file)).map(_.compacted)
        compacted.forall(_.exists(_.target.contains(t))) && compacted.flatMap(_.map(_.id)).distinct.lengthCompare(1) == 0
      }
      math.ceil(files.map(_.file.fileSizeInBytes()).sum.toDouble / t) < files.length && !merged
    }
  }

  // tier used for grouping files of a similar size
  private def tier(size: Long): Int = math.floor(math.log(math.max(1L, size).toDouble) / math.log(TierRatio)).toInt

  /**
   * Checks if a file has enough deleted rows that it needs to be re-written
   *
   * @param task file task
   * @return
   */
  private def hasDeletes(task: FileScanTask): Boolean = {
    !task.deletes().isEmpty && {
      // note: this may over-count legacy position delete files, which can apply to more than one data file
      val deleted = math.max(1L, task.deletes().asScala.map(_.recordCount()).sum)
      deleted.toDouble / math.max(1L, task.file().recordCount()) > options.deleteThreshold
    }
  }

  // note: we follow iceberg's approach, and only consider files to be too small or too big if they're well outside
  // of the target size, as otherwise we'd spend a lot of effort re-writing files for a marginal benefit, and splitting
  // a file that is only a bit too big would just create a small file that would then need to be merged again

  // files that are small enough that they should be merged
  private def isSmall(input: Input): Boolean = target.forall(t => input.file.fileSizeInBytes() < t * MinFileSizeRatio)

  // files that are big enough that they should be split up - note that if a file was written by a compaction with
  // the same target size, then we already tried to split it, and trying again would just re-write it
  private def isLarge(input: Input): Boolean =
    target.exists { t =>
      input.file.fileSizeInBytes() > t * MaxFileSizeRatio &&
          !readMetadata(Seq(input.file)).head.compacted.exists(_.target.contains(t))
    }

  /**
   * Reads the metadata from the footer of each file
   *
   * @param files files
   * @return
   */
  private def readMetadata(files: Seq[DataFile]): Seq[FileMetadata] = {
    // note: files are immutable, so we can cache the metadata
    def read(file: DataFile): FileMetadata = {
      storage.fileMetadata.get(file.location(), _ => {
        try {
          WithClose(ParquetFileReader.open(new IcebergInputFile(storage.table.io().newInputFile(file)))) { reader =>
            val metadata = reader.getFileMetaData.getKeyValueMetaData
            val compacted = Option(metadata.get(SimpleFeatureSchema.CompactionKey)).map { id =>
              Compacted(id, Option(metadata.get(SimpleFeatureSchema.CompactionSizeKey)).flatMap(s => Try(s.toLong).toOption))
            }
            FileMetadata(SortMetadata.read(metadata), compacted)
          }
        } catch {
          // make sure that a missing dependency is handled as a regular failure
          case e: LinkageError => throw new RuntimeException("Error reading Iceberg data", e)
        }
      })
    }
    val uncached = files.count(f => storage.fileMetadata.getIfPresent(f.location()) == null)
    if (uncached < 2) { files.map(read) } else {
      // read the file footers in parallel, as each one is a separate request
      val executor = Executors.newFixedThreadPool(math.min(uncached, FooterThreads))
      try {
        val futures = files.map(f => executor.submit(() => read(f)))
        futures.map { f =>
          try { f.get() } catch { case e: ExecutionException => throw e.getCause }
        }
      } finally {
        executor.shutdownNow()
      }
    }
  }

  /**
   * Tracks the number of files that we can compact in a partition
   *
   * @param max max files to compact
   */
  private class Budget(max: Int) {

    private var remaining = max

    /**
     * Takes as many files as allowed
     *
     * @param inputs candidate files
     * @return
     */
    def take(inputs: Seq[Input]): Seq[Input] = take(inputs, _ => true).getOrElse(Seq.empty)

    /**
     * Takes as many files as allowed, if they're worth compacting
     *
     * @param inputs candidate files
     * @param accept checks if the files that we're allowed to take are worth compacting
     * @param prioritize if there are too many files, take files with deletes first, followed by the smallest files,
     *                   instead of going by the order of the inputs
     * @return
     */
    def take(inputs: Seq[Input], accept: Seq[Input] => Boolean, prioritize: Boolean = true): Option[Seq[Input]] = {
      val result = if (inputs.lengthCompare(remaining) <= 0) { inputs } else {
        val ordered = if (prioritize) { inputs.sortBy(f => (!f.deletes, f.file.fileSizeInBytes())) } else { inputs }
        ordered.take(remaining)
      }
      if (result.isEmpty || !accept(result)) { None } else {
        remaining -= result.length
        Some(result)
      }
    }
  }

  /** Writes all live rows without applying the caller's authorizations. No files are registered here. */
  private[core] def prepare(plan: Plan): Output = {
    validateSchema(plan.schemaId, plan.specId)
    val paths = ArrayBuffer.empty[String]
    val readSchema = storage.schema.read(None, None, Set.empty).schema
    // note: the files were already planned, with any deletes, against the snapshot being compacted
    val tasks = plan.files.map { file =>
      plan.tasks.getOrElse(file.location(), throw new IllegalArgumentException(s"Compaction input was not planned: ${file.location()}"))
    }
    // note: the sort is only declared per-writer, it can't be configured for the storage as a whole
    val writeConf = (storage.conf - SimpleFeatureSchema.SortKey) ++
      ParquetFileSystemWriter.icebergBloomFilterConf(storage.table.properties()) ++
      Map(SimpleFeatureSchema.PartitionKey -> plan.partition.toString) ++
      plan.sort.map(SimpleFeatureSchema.SortKey -> _) ++
      // note: we track the files that are written together, and the target size, so that we can tell if we've
      // already tried to split up or merge the files
      Map(SimpleFeatureSchema.CompactionKey -> UUID.randomUUID().toString) ++
      target.map(t => SimpleFeatureSchema.CompactionSizeKey -> t.toString)
    // note: we sort by the normalized expression, so that the sort is consistent with what's recorded in the file metadata
    val sortExpression = plan.sort.map(SortMetadata.expression)
    val ordering = sortExpression.map(new ExpressionOrdering(_))
    val estimator = target.map(storage.sizer.estimator)
    var writer: ParquetFileSystemWriter = null
    var rows = 0L
    var totalBytes = 0L
    var remaining = estimator.fold(Long.MaxValue)(_.estimate(0L))

    def closeWriter(): Unit = if (writer != null) {
      writer.close()
      totalBytes += writer.size
      writer = null
    }

    try {
      // note: files are read one at a time, on this thread, which returns the rows in each file in order
      def read(tasks: Seq[FileScanTask]): CloseableIterator[SimpleFeature] = {
        CloseableIterator(tasks.iterator).flatMap { task =>
          try { IcebergParquetScan.sequential(storage.table, readSchema, task) } catch {
            // make sure that a missing dependency is handled as a regular failure, so that we clean up any staged files
            case e: LinkageError => throw new RuntimeException("Error reading Iceberg data", e)
          }
        }
      }
      val reader = ordering match {
        case None => read(tasks)
        case Some(ordering) =>
          val (unsorted, sorted) = tasks.partition(t => plan.unsorted.contains(t.file().location()))
          val streams = ArrayBuffer.empty[CloseableIterator[SimpleFeature]]
          try {
            // note: have to copy the features since sorting will not just be sequential access - the sort value is
            // evaluated once, and cached in the copy, which also verifies that we can sort on it
            def copy(tasks: Seq[FileScanTask]): CloseableIterator[SimpleFeature] =
              read(tasks).map(f => SortMetadata.cacheSortValue(ScalaSimpleFeature.copy(f), sortExpression.get))
            // files that are already sorted are merged, which only pulls from one file at a time
            sorted.foreach(t => streams += new SortedIterator(copy(Seq(t)), ordering, t.file().location()))
            // files that aren't sorted are sorted together, then merged with the sorted files
            if (unsorted.nonEmpty) {
              // note: we always limit the memory used for sorting, spilling to disk if needed
              streams += new SortingSimpleFeatureIterator(copy(unsorted), ordering, Some(options.sortMemory))
            }
            if (streams.lengthCompare(1) == 0) { streams.head } else { SortingSimpleFeatureIterator.merge(streams.toSeq, ordering) }
          } catch {
            case NonFatal(e) => CloseQuietly(streams.toSeq).foreach(e.addSuppressed); throw e
          }
      }
      WithClose(reader) { features =>
        features.foreach { feature =>
          if (writer == null) {
            val path = storage.newFilePath()
            paths += path
            writer = ParquetFileSystemWriter(storage.schema, writeConf, storage.table.io(), path, NoOpObserver)
          }
          writer.write(feature)
          rows += 1
          remaining -= 1
          if (remaining <= 0) {
            closeWriter()
            estimator.foreach(_.update(totalBytes, rows))
            remaining = estimator.fold(Long.MaxValue)(_.estimate(0L))
          }
        }
      }
      closeWriter()
      // Do not update table properties while files are merely staged.
      Output(plan.partition, paths.toList, rows)
    } catch {
      // note: we want to try to clean up for any failure, including out of memory errors
      case e: Throwable =>
        CloseQuietly(Option(writer)).foreach(e.addSuppressed)
        paths.foreach { path =>
          try { storage.table.io().deleteFile(path) } catch { case NonFatal(cleanup) => e.addSuppressed(cleanup) }
        }
        throw e
    }
  }

  /**
   * The compaction reader applies positional deletes, including deletion vectors,
   * so replacement files contain only surviving rows.
   * Iceberg removes deletion-vector entries for rewritten inputs during commit.
   * Legacy positional-delete entries may remain until sequence-number cleanup removes them.
   * Physical files remain available to retained snapshots until snapshot expiration
   * can safely remove them.
   */
  private[core] def commit(plans: Seq[Plan], outputs: Seq[Output]): Seq[DataFile] = {
    if (plans.isEmpty) return Seq.empty
    require(plans.map(_.snapshotId).distinct.size == 1, "Compaction plans must share one snapshot")
    require(outputs.map(_.partition).toSet == plans.map(_.partition).toSet && outputs.size == plans.size,
      "Compaction results must cover every planned partition exactly once")
    require(plans.map(_.schemaId).distinct.size == 1 && plans.map(_.specId).distinct.size == 1,
      "Compaction plans must share one schema and partition spec")
    validateSchema(plans.head.schemaId, plans.head.specId)
    require(outputs.flatMap(_.paths).distinct.size == outputs.map(_.paths.size).sum,
      "Compaction results contain duplicate output paths")
    val spec = storage.table.specs().get(plans.head.specId)
    val replacements = outputs.flatMap { output =>
      val files = output.paths.map(storage.toDataFile(_, output.partition, spec))
      require(output.rows >= 0 && files.map(_.recordCount()).sum == output.rows,
        "Compaction result row counts do not match replacement files")
      files
    }
    validateSchema(plans.head.schemaId, plans.head.specId)
    val rewrite = storage.table.newRewrite().validateFromSnapshot(plans.head.snapshotId)
    plans.flatMap(_.files).foreach(rewrite.deleteFile)
    replacements.foreach(rewrite.addFile)
    // Iceberg validates both missing source files and concurrent row-level deletes during commit.
    // Leave staged files for orphan cleanup if commit fails: its final status can be unknown.
    // track when the data was originally added, since the files being added will be associated with this snapshot
    if (plans.forall(_.dataTime.isDefined)) {
      rewrite.set(DataTimeProperty, plans.flatMap(_.dataTime).max.toString)
    }
    rewrite.commit()
    replacements
  }

  private def validateSchema(schemaId: Int, specId: Int): Unit = {
    storage.table.refresh()
    require(storage.table.schema().schemaId() == schemaId && storage.table.spec().specId() == specId,
      "Table schema or partition spec changed during compaction")
  }
}

private[core] object FileSystemCompaction {

  // snapshot summary property that tracks when the data in a compaction was originally added, in millis
  val DataTimeProperty = "geomesa.compaction.data-time"

  // files are considered to be the target size if they're between these ratios of the target size - these are the
  // same as the defaults that iceberg uses for re-writing data files
  val MinFileSizeRatio = 0.75
  val MaxFileSizeRatio = 1.8

  // when a partition is being written to, we only merge files in the same tier, once there are enough of them
  private val TierMinFiles = 4
  private val TierRatio = 4d

  // number of threads used to read file footers
  private val FooterThreads = 16

  /**
   * A group of files to be compacted together
   *
   * @param snapshotId snapshot the files were read from
   * @param schemaId table schema id
   * @param specId table partition spec id
   * @param partition partition
   * @param files files to compact
   * @param unsorted locations of the files that are not already sorted by the compaction sort order
   * @param overlaps true if the files are being merged because they overlap each other
   * @param tasks scan tasks for reading the files, keyed by file location
   * @param dataTime when the data in the files was originally added, if known
   * @param sort the sort for the compacted files, if any, as normalized ECQL
   */
  case class Plan(
      snapshotId: Long,
      schemaId: Int,
      specId: Int,
      partition: Partition,
      files: Seq[DataFile],
      unsorted: Set[String] = Set.empty,
      overlaps: Boolean = false,
      tasks: Map[String, FileScanTask] = Map.empty,
      dataTime: Option[Long] = None,
      sort: Option[String] = None) {

    /**
     * Are the files all already sorted by the compaction sort order
     *
     * @return
     */
    def sorted: Boolean = !files.exists(f => unsorted.contains(f.location()))
  }

  case class Output(partition: Partition, paths: Seq[String], rows: Long)

  /**
   * A candidate file for compaction
   *
   * @param task scan task for the file
   * @param deletes true if the file has enough deletes that it needs to be re-written
   * @param dataTime when the data in the file was originally added, if known
   */
  private case class Input(task: FileScanTask, deletes: Boolean, dataTime: Option[Long]) {
    def file: DataFile = task.file()
  }

  /**
   * Files to compact together
   *
   * @param files files
   * @param unsorted the files that are not already sorted by the compaction sort order
   * @param overlaps true if the files are being merged because they overlap each other
   * @param sort the sort for the compacted files, if any, as normalized ECQL
   */
  private case class Group(files: Seq[Input], unsorted: Seq[Input], overlaps: Boolean, sort: Option[String])

  /**
   * File-level metadata that is used for planning compactions
   *
   * @param sort how the file is sorted, if it is
   * @param compacted the compaction that wrote the file, if any
   */
  case class FileMetadata(sort: Option[SortMetadata], compacted: Option[Compacted])

  /**
   * A compaction that wrote a file
   *
   * @param id identifier for the files that were written together by the compaction
   * @param target the target file size used, if any
   */
  case class Compacted(id: String, target: Option[Long])

  /**
   * Indicates that a file is marked as sorted, but isn't
   *
   * @param file file location
   */
  class UnsortedFileException(val file: String)
      extends IllegalStateException(s"File is marked as sorted, but its features are out of order: $file")

  /**
   * Verifies that the features in a file are sorted, as files are not validated when they're written. Merging
   * a file that isn't actually sorted would produce files that are out of order.
   *
   * @param features features from a single file
   * @param ordering sort order
   * @param file file being read
   */
  private class SortedIterator(features: CloseableIterator[SimpleFeature], ordering: Ordering[SimpleFeature], file: String)
      extends CloseableIterator[SimpleFeature] {

    private var last: SimpleFeature = _

    override def hasNext: Boolean = features.hasNext

    override def next(): SimpleFeature = {
      val next = features.next()
      if (last != null && ordering.compare(last, next) > 0) {
        throw new UnsortedFileException(file)
      }
      last = next
      next
    }

    override def close(): Unit = features.close()
  }

  /**
   * Orders features by the result of evaluating an expression, with nulls sorted last
   *
   * @param expression expression, must evaluate to a comparable type or a byte array
   */
  class ExpressionOrdering(expression: Expression) extends Ordering[SimpleFeature] {
    override def compare(x: SimpleFeature, y: SimpleFeature): Int =
      SortValueOrdering.compare(SortMetadata.sortValue(x, expression), SortMetadata.sortValue(y, expression))
  }
}
