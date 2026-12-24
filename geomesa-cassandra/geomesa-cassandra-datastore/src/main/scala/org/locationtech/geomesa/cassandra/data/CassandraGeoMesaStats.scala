/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
import com.datastax.oss.driver.api.core.servererrors.WriteTimeoutException
import com.datastax.oss.driver.api.core.{ConsistencyLevel, CqlSession, DriverTimeoutException}
import com.datastax.oss.driver.api.querybuilder.QueryBuilder
import org.geotools.api.data.{Query, Transaction}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.locationtech.geomesa.index.api.IndexAdapter
import org.locationtech.geomesa.index.metadata.{MetadataSerializer, MetadataStringSerializer}
import org.locationtech.geomesa.index.stats.GeoMesaStats.{GeoMesaStatWriter, StatUpdater}
import org.locationtech.geomesa.index.stats.MetadataBackedStats.{StatsMetadataSerializer, WritableStat}
import org.locationtech.geomesa.index.stats.impl.{MinMax, SeqStat}
import org.locationtech.geomesa.index.stats.{MetadataBackedStats, NoopStatUpdater, Stat}
import org.locationtech.geomesa.utils.geotools.{GeoToolsDateFormat, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.{CloseWithLogging, WithClose}

import java.nio.ByteBuffer
import java.time.{Instant, ZoneOffset}
import java.util.Locale
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{CompletableFuture, CompletionException, CompletionStage, ConcurrentHashMap, ExecutionException, Semaphore}
import java.util.concurrent.locks.ReentrantReadWriteLock
import scala.collection.mutable
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/**
 * Cassandra stats implementation. Stats are stored in a separate table. They are calculated by `stats-analyze`
 * (i.e. `writer.analyze`), and are updated when features are written or deleted, unless the schema is configured to
 * only use `stats-analyze` - see `CassandraGeoMesaStats.StatsUpdateKey`.
 *
 * Ingest updates are merged into a baseline, so they are only applied while the stats of a schema are marked as
 * complete, i.e. the schema was created with ingest updates, or it has been analyzed with ingest updates since.
 * Otherwise, the stats would only reflect the data written afterwards. The marker is stored in a separate state
 * table, and is read and written at `LOCAL_QUORUM` without caching, so that all writers agree on it.
 *
 * Updates are merged with the stored values by reading and re-writing them. Merges are serialized within a data store
 * instance, but concurrent merges from different data store instances (e.g. separate processes) may lose an update.
 * Re-running `stats-analyze` corrects the stats. Within a merge, the values are read concurrently, and then written
 * concurrently, with a limit on the number of requests in flight.
 *
 * A writer that is opened before the stats are complete doesn't track any features, until it is flushed after the
 * stats are complete. A writer that is opened before its schema is updated stops updating the stats if the update
 * renames the schema or its attributes, or stops the ingest updates, but not if it keeps the existing attributes
 * (e.g. appends attributes or adds an index).
 *
 * If the features of a schema expire, their stats are split into time slices, based on when each feature expires.
 * Each slice is stored in separate rows that expire at the end of the slice, so the stats of expired features are
 * removed along with them - see `CassandraStatsSlices`. The stats of features that never expire, e.g. as they were
 * written before the expiration was configured, are stored without a slice. Reading a stat combines all of its rows.
 *
 * @param ds data store
 * @param metadata stats metadata
 * @param state stats state metadata, which holds the marker for complete stats
 * @param minSliceLength minimum length of the time slices, in seconds - only intended to be changed for testing, as
 *                       all the clients of a catalog have to use the same slices
 */
class CassandraGeoMesaStats(
    ds: CassandraDataStore,
    val metadata: CassandraGeoMesaStats.CassandraStatsMetadata,
    val state: CassandraGeoMesaStats.CassandraStatsStateMetadata,
    minSliceLength: Long = CassandraStatsSlices.MinLength
  ) extends MetadataBackedStats(ds, metadata) {

  import CassandraGeoMesaStats._
  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  // locks per schema, which serialize stats writes in this data store so that concurrent merges don't lose updates
  private val locks = new ConcurrentHashMap[String, AnyRef]()

  // counts the authoritative writes per schema, so that a failed analysis can tell if it modified the stored stats
  private val writes = new ConcurrentHashMap[String, AtomicLong]()

  // read/write locks per schema. writers check if the stats are complete under the read lock, and renames hold the
  // write lock, so that a writer that is opened during a rename sees its outcome
  private val renameLocks = new ConcurrentHashMap[String, ReentrantReadWriteLock]()

  // writer schemas that are no longer compatible with the stored schema, which have already been logged
  private val stale = ConcurrentHashMap.newKeySet[String]()

  // schemas where updates from open writers were dropped as the stats weren't complete, which have been logged
  private val incomplete = ConcurrentHashMap.newKeySet[String]()

  override val writer: GeoMesaStatWriter = new CassandraStatWriter()

  /**
   * Authoritative writes, i.e. from analyzing or renaming a schema. Existing values are overwritten, regardless of
   * the merge flag, and errors are propagated to the caller, so that e.g. a rename doesn't remove the source
   * values of a failed write
   *
   * @param typeName simple feature type name
   * @param stats stats to write
   */
  override protected def write(typeName: String, stats: Seq[WritableStat]): Unit = {
    withLock(typeName) {
      writeCount(typeName).incrementAndGet()
      // note: keys are written one at a time - a single batch could exceed cassandra's batch size limit
      metadata.insert(typeName, stats.map(s => s.key -> s.stat).toMap)
    }
  }

  // lists the keys without reading the values, which may not be readable with the current schema, e.g. after a failed
  // attribute rename, so that analyzing the schema can remove them
  override protected def storedKeys(typeName: String): Seq[String] =
    metadata.keysFromTable(typeName).getOrElse(Seq.empty)

  // the end of the slice, for stats of features that expire
  override protected def keySuffix(key: String): String =
    CassandraStatsSlices.split(key)._2.fold("")(CassandraStatsSlices.suffix)

  /**
   * Calculates the stats for each slice, if the features of the schema expire. The slices are based on the
   * time-to-live that is stored with each feature, as the ingest time of a feature isn't known otherwise, and as
   * the expiration may have been added or changed after the feature was written
   *
   * @param sft simple feature type
   * @param query stat string
   * @return stats by slice
   */
  override protected def calculate(sft: SimpleFeatureType, query: String): Map[String, SeqStat] = {
    CassandraStatsSlices(sft, minSliceLength) match {
      case None => super.calculate(sft, query)
      case Some(slices) =>
        def create(): SeqStat = Stat(sft, query) match {
          case s: SeqStat => s
          case s => new SeqStat(sft, Seq(s))
        }
        // always write the stats of the features that never expire, even if there aren't any, so that the count is
        // zero instead of unknown once all of the features have expired
        val stats = mutable.Map[Option[Long], SeqStat](None -> create())
        val q = new Query(sft.getTypeName, Filter.INCLUDE)
        q.getHints.put(CassandraIndexAdapter.IncludeExpiration, java.lang.Boolean.TRUE)
        WithClose(ds.getFeatureReader(q, Transaction.AUTO_COMMIT)) { reader =>
          while (reader.hasNext) {
            val feature = reader.next()
            stats.getOrElseUpdate(slices.stored(feature), create()).observe(feature)
          }
        }
        stats.map { case (slice, stat) => slice.fold("")(CassandraStatsSlices.suffix) -> stat }.toMap
    }
  }

  override protected def removeStats(typeName: String, keys: Seq[String]): Unit = {
    withLock(typeName) {
      writeCount(typeName).incrementAndGet()
      metadata.removeFromTable(typeName, keys)
    }
  }

  /**
   * Ingest updates, which are merged with the stored values. Errors are logged and the update is dropped, instead
   * of being retried by the updater, which could count the keys that were already written twice. `stats-analyze`
   * corrects the values
   *
   * @param sft simple feature type of the stat updater
   * @param stats stats to merge
   */
  override protected def update(sft: SimpleFeatureType, stats: Seq[WritableStat]): Unit = {
    val typeName = sft.getTypeName
    withLock(typeName) {
      try {
        // check the schema and the marker for each update, so that open writers stop updating stats after the
        // schema was updated, or if the stats are no longer complete, e.g. after a failed rename
        if (!compatible(sft)) {
          if (stale.add(s"$typeName:${SimpleFeatureTypes.encodeType(sft)}")) {
            logger.warn(s"Dropping stats updates for schema '$typeName' from a writer that was opened before the " +
                "schema was updated - re-open the writer to update the stats")
          }
        } else if (!isComplete(typeName)) {
          if (incomplete.add(typeName)) {
            logger.warn(s"Dropping stats updates for schema '$typeName', as its stats are not complete - " +
                "run stats-analyze to update them on ingest again")
          } else {
            logger.debug(s"Dropping stats update for schema '$typeName' until it has been analyzed")
          }
        } else {
          incomplete.remove(typeName)
          merge(typeName, stats)
        }
      } catch {
        case NonFatal(e) => logger.error(s"Error updating stats for schema '$typeName':", e)
      }
    }
  }

  /**
   * Merges stats into the stored values. All the values are read and serialized before any of them are written. If
   * any read fails, nothing is written. If any write fails, the remaining keys are not written. Failed updates are
   * not retried, as the outcome of a timed-out write is unknown.
   *
   * A missing stats table fails the update, instead of being treated as empty: complete stats are always stored in
   * an existing table (it's created with the schema, or by the analysis), so a missing table means that the stats
   * were lost, and writing the update would replace them with a partial value
   *
   * @param typeName simple feature type name
   * @param stats stats to merge
   */
  private def merge(typeName: String, stats: Seq[WritableStat]): Unit = {
    // read directly from the table, so that we see the latest value, including writes from other data
    // stores, even if the table was created after this data store last checked for it
    val reads = bounded(stats)(s => metadata.readBytesFromTableAsync(typeName, s.key))
    val readFailures = reads.collect { case Failure(e) if e ne NotSent.exception => e }
    readFailures.headOption.foreach { e =>
      readFailures.tail.foreach(e.addSuppressed)
      throw e
    }
    if (reads.exists(_.isFailure)) {
      // some reads weren't sent, without a failure, i.e. we were interrupted
      throw new IllegalStateException(s"Interrupted reading the stats of schema '$typeName'")
    }
    val values = stats.zip(reads).map { case (s, read) =>
      // deletes are merged as negative counts, which shouldn't result in negative values even if the stored
      // value is missing or incomplete (e.g. after a failed write). note: the clamp modifies the merged
      // stat in place, which is either a new object, or the updater's tracked stat (which is reset after
      // flushing)
      val stored = read.get.map(metadata.serializer.deserialize(typeName, _))
      s.key -> nonNegative(stored.map(_ + s.stat).getOrElse(s.stat))
    }
    // serialize every value before writing any of them
    val serialized = values.map { case (k, v) => k -> metadata.serializer.serialize(typeName, v) }
    val writes = try { bounded(serialized) { case (k, v) => metadata.writeBytesToTableAsync(typeName, k, v) } } finally {
      values.foreach { case (k, _) => metadata.invalidateCache(typeName, k) }
    }
    val failures = writes.collect { case Failure(e) if e ne NotSent.exception => e }
    val notSent = writes.count { case Failure(e) => e eq NotSent.exception; case _ => false }
    if (failures.nonEmpty || notSent > 0) {
      // note: values are only not sent after a failure, or if we were interrupted
      val unknown = failures.count(isTimeout)
      logger.error(s"Error updating stats for schema '$typeName' - of ${writes.length} values, " +
          s"${writes.count(_.isSuccess)} were written, ${failures.length - unknown} failed, $unknown timed out and " +
          s"may have been written, and $notSent were not sent. Re-run stats-analyze to correct the stats:",
        failures.headOption.getOrElse(new IllegalStateException("Interrupted writing the stats")))
    }
  }

  /**
   * Runs asynchronous requests with a limit on the number in flight, and waits for all of them to complete. Once
   * a request fails, the remaining requests are not sent
   *
   * @param inputs inputs
   * @param request creates a request for an input
   * @tparam T input type
   * @tparam R result type
   * @return the outcome of each request, in order
   */
  private def bounded[T, R](inputs: Seq[T])(request: T => CompletionStage[R]): Seq[Try[R]] = {
    val permits = new Semaphore(MaxRequestsInFlight)
    val failed = new AtomicBoolean(false)
    def acquire(): Boolean = {
      try { permits.acquire(); true } catch {
        case _: InterruptedException => Thread.currentThread().interrupt(); failed.set(true); false
      }
    }
    val futures = inputs.map { input =>
      if (failed.get || !acquire()) {
        NotSent.future.asInstanceOf[CompletableFuture[R]]
      } else if (failed.get) {
        permits.release()
        NotSent.future.asInstanceOf[CompletableFuture[R]]
      } else {
        val future = try { request(input).toCompletableFuture } catch {
          case NonFatal(e) => val f = new CompletableFuture[R](); f.completeExceptionally(e); f
        }
        future.whenComplete((_, e) => { if (e != null) { failed.set(true) }; permits.release() })
        future
      }
    }
    // wait for every request, including after a failure or an interrupt, so that none are still running once we
    // release the merge lock
    futures.map { f =>
      try { Success(f.join()) } catch {
        case e: CompletionException => Failure(unwrap(e))
        case e: java.util.concurrent.CancellationException => Failure(e)
      }
    }
  }

  /**
   * Marks the stats of a schema as complete, i.e. calculated from the full data set (or empty, for a new schema),
   * so that they can be updated on ingest
   *
   * @param typeName simple feature type name
   */
  def markComplete(typeName: String): Unit =
    state.insert(typeName, StatsCompleteKey, GeoToolsDateFormat.format(Instant.now().atZone(ZoneOffset.UTC)))

  /**
   * Removes the 'complete' marker, so that the stats aren't updated on ingest until the schema is analyzed again
   *
   * @param typeName simple feature type name
   */
  def clearComplete(typeName: String): Unit = state.removeFromTable(typeName, Seq(StatsCompleteKey))

  /**
   * Removes the 'complete' marker after a failure. Errors are logged and added to the original failure
   *
   * @param failure the original failure
   * @param typeNames simple feature type names
   */
  def clearCompleteAfter(failure: Throwable, typeNames: String*): Unit = {
    typeNames.distinct.foreach { typeName =>
      try { clearComplete(typeName) } catch {
        case NonFatal(e) =>
          failure.addSuppressed(e)
          logger.error(s"Error removing the complete stats marker for schema '$typeName' - stats may be updated on " +
              "ingest even though they are incomplete. Run stats-analyze once the error is resolved:", e)
      }
    }
  }

  /**
   * Checks whether the stats for a schema are complete, i.e. calculated from the full data set and kept up to date
   * since then
   *
   * @param typeName simple feature type name
   * @return
   */
  def isComplete(typeName: String): Boolean = state.readFromTable(typeName, StatsCompleteKey).isDefined

  override def close(): Unit = {
    try { super.close() } finally {
      CloseWithLogging(state)
    }
  }

  /**
   * Checks if stats tracked with a writer's schema can be merged with the stored stats. The schema must still exist
   * with the same name and update stats on ingest, and its attributes must not have been renamed or changed, but
   * new attributes may have been appended. Note that the stored schema may have been updated by another data store
   * instance without this instance knowing about it yet.
   *
   * @param sft simple feature type of the writer
   * @return
   */
  private def compatible(sft: SimpleFeatureType): Boolean = {
    val current = ds.getSchema(sft.getTypeName)
    current != null && ingestUpdates(current) && current.getAttributeCount >= sft.getAttributeCount &&
        Iterator.range(0, sft.getAttributeCount).forall { i =>
          val d = sft.getDescriptor(i)
          val c = current.getDescriptor(i)
          d.getLocalName == c.getLocalName && d.getType.getBinding == c.getType.getBinding
        }
  }

  private def writeCount(typeName: String): AtomicLong = writes.computeIfAbsent(typeName, _ => new AtomicLong())

  private def renameLock(typeName: String): ReentrantReadWriteLock =
    renameLocks.computeIfAbsent(typeName, _ => new ReentrantReadWriteLock())

  private def withRenameReadLock[T](typeName: String)(fn: => T): T = {
    val lock = renameLock(typeName).readLock()
    lock.lock()
    try { fn } finally {
      lock.unlock()
    }
  }

  // acquires the locks in a consistent order, to avoid deadlocks
  private def withRenameWriteLocks[T](typeNames: Seq[String])(fn: => T): T = {
    typeNames.distinct.sorted.foldRight(() => fn) { case (typeName, inner) =>
      () => {
        val lock = renameLock(typeName).writeLock()
        lock.lock()
        try { inner() } finally {
          lock.unlock()
        }
      }
    }.apply()
  }

  private def withLock[T](typeName: String)(fn: => T): T =
    locks.computeIfAbsent(typeName, _ => new Object()).synchronized(fn)

  // acquires the locks in a consistent order, to avoid deadlocks
  private def withLocks[T](typeNames: Seq[String])(fn: => T): T = {
    typeNames.distinct.sorted.foldRight(() => fn) { case (typeName, inner) => () => withLock(typeName)(inner()) }.apply()
  }

  class CassandraStatWriter extends MetadataStatWriter {

    override def analyze(sft: SimpleFeatureType): Seq[Stat] = {
      if (!sft.statsEnabled) {
        // stats are only cleared on schema removal if they are enabled, so don't write any
        logger.warn(s"Stats are disabled for schema '${sft.getTypeName}' - skipping analysis")
        Seq.empty
      } else {
        val typeName = sft.getTypeName
        // check the update mode of the schema being analyzed, before analyzing it. only an analysis of a schema that
        // updates its stats on ingest marks the stats as complete, so that an analysis that overlaps a switch from
        // 'analyze' to 'ingest' can't enable ingest updates of stats that are missing the writes since the switch
        val complete = ingestUpdates(sft)
        // the stats table may have been created or dropped by another data store since we last checked for it, so
        // check again, so that the analysis creates the table if needed
        metadata.resetCache()
        val count = writeCount(typeName).get
        val stats = try { super.analyze(sft) } catch {
          case NonFatal(e) =>
            if (writeCount(typeName).get != count) {
              // the stats may have been partially overwritten - don't update them on ingest until analyzed again
              clearCompleteAfter(e, typeName)
            }
            throw e
        }
        if (complete) {
          markComplete(typeName)
        }
        stats
      }
    }

    override def updater(sft: SimpleFeatureType): StatUpdater = {
      try {
        if (ingestUpdates(sft)) { new CassandraStatUpdater(sft) } else { NoopStatUpdater }
      } catch {
        // stats are best-effort - don't fail the feature write
        case NonFatal(e) =>
          logger.error(s"Error configuring stats for schema '${sft.getTypeName}' - stats will not be updated:", e)
          NoopStatUpdater
      }
    }

    // note: this doesn't change the complete marker, so that an empty schema with complete stats stays complete
    override def clear(sft: SimpleFeatureType): Unit =
      withLock(sft.getTypeName)(metadata.deleteFromTable(sft.getTypeName))

    /**
     * Moves the stats to a renamed schema or attributes. Ingest updates of both names are stopped before moving
     * any stats. If the stats were complete before, they are marked as complete again once all of them have been
     * moved, but only if the new name didn't have any stats already. Otherwise, the schema needs to be analyzed
     * before its stats are updated on ingest again.
     *
     * Ingest updates and new writers in this data store instance wait for the move. Writers in other processes
     * should be stopped while a schema is updated, and re-opened afterwards.
     *
     * @param sft simple feature type
     * @param previous previous simple feature type
     */
    override def rename(sft: SimpleFeatureType, previous: SimpleFeatureType): Unit = {
      val names = Seq(previous.getTypeName, sft.getTypeName).distinct
      withRenameWriteLocks(names)(withLocks(names) {
        // the stats table may have been created by another data store since we last checked for it, which would
        // hide the stats to move
        metadata.resetCache()
        val complete = isComplete(previous.getTypeName)
        names.foreach(clearComplete)
        // complete stats are always stored in an existing table - if it's missing, the stats were lost, so the
        // marker can't be restored
        val verified = keys(previous.getTypeName).isDefined
        val clean = sft.getTypeName == previous.getTypeName || keys(sft.getTypeName).exists(_.isEmpty)
        try { super.rename(sft, previous) } catch {
          case NonFatal(e) =>
            // the stats may have been partially moved - keep the original error
            clearCompleteAfter(e, names: _*)
            throw e
        }
        if (complete && ingestUpdates(previous) && ingestUpdates(sft)) {
          if (!verified) {
            logger.warn(s"Could not read the stats of schema '${previous.getTypeName}' before renaming it, or the " +
                s"stats table doesn't exist - stats will not be updated on ingest until the schema is analyzed")
          } else if (!clean) {
            logger.warn(s"Found existing stats for schema '${sft.getTypeName}' before renaming " +
                s"'${previous.getTypeName}', or couldn't check for them - stats will not be updated on ingest until " +
                "the schema is analyzed")
          } else {
            try { markComplete(sft.getTypeName) } catch {
              case NonFatal(e) =>
                logger.warn(s"Error marking the stats of schema '${sft.getTypeName}' as complete after renaming it " +
                    "- stats may not be updated on ingest until the schema is analyzed:", e)
            }
          }
        }
      })
    }

    // lists the stored keys for a type name, or None if the table doesn't exist or the keys can't be read
    private def keys(typeName: String): Option[Seq[String]] = {
      try { metadata.keysFromTable(typeName) } catch {
        case NonFatal(e) => logger.warn(s"Error reading the stats of schema '$typeName':", e); None
      }
    }
  }

  /**
   * Stat updater that only tracks features once the stats of the schema are complete. Until then, it's dormant:
   * it ignores features, and checks the stats again when it's flushed. Features written before that are not
   * included in the stats. Errors are logged instead of failing the feature write. The stats can be corrected by
   * re-running `stats-analyze`
   *
   * @param sft simple feature type
   */
  class CassandraStatUpdater(sft: SimpleFeatureType) extends StatUpdater {

    // note: creating the delegate reads the stored bounds, so a dormant updater doesn't create it
    private var delegate: Option[StatUpdater] = activate()

    override def add(sf: SimpleFeature): Unit = delegate.foreach(_.add(sf))

    override def remove(sf: SimpleFeature): Unit = delegate.foreach(_.remove(sf))

    override def flush(): Unit = {
      delegate match {
        case None => delegate = activate()
        case Some(d) =>
          try { d.flush() } catch {
            case NonFatal(e) => logger.error(s"Error updating stats for schema '${sft.getTypeName}':", e)
          }
      }
    }

    override def close(): Unit = {
      delegate.foreach { d =>
        try { d.close() } catch {
          case NonFatal(e) => logger.error(s"Error updating stats for schema '${sft.getTypeName}':", e)
        }
      }
    }

    private def activate(): Option[StatUpdater] = {
      try {
        withRenameReadLock(sft.getTypeName) {
          if (!compatible(sft)) {
            logger.debug(s"Not updating stats for schema '${sft.getTypeName}', as the schema has been updated")
            None
          } else if (!isComplete(sft.getTypeName)) {
            logger.debug(s"Not updating stats for schema '${sft.getTypeName}' until it has been analyzed")
            None
          } else {
            CassandraStatsSlices(sft, minSliceLength) match {
              case None => Some(new MetadataStatUpdater(sft))
              case Some(slices) => Some(new SlicedStatUpdater(sft, slices))
            }
          }
        }
      } catch {
        case NonFatal(e) =>
          logger.warn(s"Error checking the stats of schema '${sft.getTypeName}' - stats will not be updated until " +
              "the writer is flushed:", e)
          None
      }
    }
  }

  /**
   * Stat updater for features that expire, which tracks the stats of each slice separately
   *
   * @param sft simple feature type
   * @param slices slices
   */
  private class SlicedStatUpdater(sft: SimpleFeatureType, slices: CassandraStatsSlices) extends StatUpdater {

    private var query = buildStatsFor(sft, getMinMax(sft, _))

    // stats by slice, or None for features that never expire
    private val stats = mutable.Map.empty[Option[Long], Stat]

    override def add(sf: SimpleFeature): Unit = {
      val slice = slices.slice(sf)
      // features that have already expired aren't written, so don't count them
      if (slice.isDefined) {
        tracked(slice).observe(sf)
      }
    }

    // note: use the expiration that is stored with the feature, which may be different from the current one
    override def remove(sf: SimpleFeature): Unit = tracked(slices.stored(sf)).unobserve(sf)

    override def flush(): Unit = {
      save()
      if (stats.nonEmpty) {
        // reload the trackers with the histogram ranges that we've seen so far, see `MetadataStatUpdater`
        query = buildStatsFor(sft, bounds)
        stats.clear()
      }
    }

    override def close(): Unit = save()

    private def tracked(slice: Option[Long]): Stat = stats.getOrElseUpdate(slice, Stat(sft, query))

    // note: the slices are merged as a single update, so that they're read and written concurrently
    private def save(): Unit = {
      val updates = stats.toSeq.collect { case (slice, stat) if !stat.isEmpty =>
        getStatsForWrite(stat, sft, merge = true, slice.fold("")(CassandraStatsSlices.suffix))
      }
      if (updates.nonEmpty) {
        update(sft, updates.flatten)
      }
    }

    private def bounds(attribute: String): Option[MinMax[Any]] = {
      val all = stats.values.toSeq.collect { case s: SeqStat => s.stats }.flatten
      Stat.combine(all.collect { case m: MinMax[Any] @unchecked if m.property == attribute => m })
    }
  }
}

object CassandraGeoMesaStats {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  import scala.collection.JavaConverters._

  /**
   * Max number of concurrent reads or writes when merging a stats update
   */
  private val MaxRequestsInFlight = 32

  // placeholder for requests that weren't sent, after an earlier request failed
  private object NotSent {
    val exception = new IllegalStateException("Not sent, as an earlier request failed")
    val future: CompletableFuture[Any] = { val f = new CompletableFuture[Any](); f.completeExceptionally(exception); f }
  }

  // unwraps the exceptions from a completion stage
  private def unwrap(e: Throwable): Throwable = e match {
    case c: CompletionException if c.getCause != null => unwrap(c.getCause)
    case c: ExecutionException if c.getCause != null => unwrap(c.getCause)
    case _ => e
  }

  // checks if a request timed out, in which case it may have been applied
  private def isTimeout(e: Throwable): Boolean =
    e.isInstanceOf[DriverTimeoutException] || e.isInstanceOf[WriteTimeoutException]

  /**
   * State table key recording that the stats for a schema are complete, i.e. calculated from the full data set
   * (by `stats-analyze`, or for an empty schema on creation) and kept up to date on ingest since then, with the time
   * they were marked. Its presence allows ingest updates to be merged into the stored stats - it doesn't imply
   * that the stats are exact
   */
  val StatsCompleteKey = "stats-complete"

  /**
   * Schema user data key that configures how stats are kept up to date:
   *
   *   - `ingest` (default): stats are updated when features are written or deleted, and `stats-analyze`
   *     re-calculates them
   *   - `analyze`: stats are only calculated by `stats-analyze`
   */
  val StatsUpdateKey = "geomesa.cassandra.stats.update"

  val StatsUpdateIngest = "ingest"
  val StatsUpdateAnalyze = "analyze"

  /**
   * Checks whether stats are updated on ingest, based on the schema user data
   *
   * @param sft simple feature type
   * @return
   */
  def updateOnIngest(sft: SimpleFeatureType): Boolean = updateMode(sft) == StatsUpdateIngest

  /**
   * Checks whether stats are enabled and updated on ingest
   *
   * @param sft simple feature type
   * @return
   */
  def ingestUpdates(sft: SimpleFeatureType): Boolean = sft.statsEnabled && updateOnIngest(sft)

  /**
   * Validates the stats update setting in the schema user data, and normalizes it (e.g. lower case)
   *
   * @param sft simple feature type
   */
  def normalizeUpdateMode(sft: SimpleFeatureType): Unit = {
    if (sft.getUserData.containsKey(StatsUpdateKey)) {
      sft.getUserData.put(StatsUpdateKey, updateMode(sft))
    }
  }

  private def updateMode(sft: SimpleFeatureType): String = {
    // schemas created before this setting existed default to ingest, once they have been analyzed
    Option(sft.getUserData.get(StatsUpdateKey)).map(_.toString.trim.toLowerCase(Locale.US)) match {
      case None | Some(StatsUpdateIngest) => StatsUpdateIngest
      case Some(StatsUpdateAnalyze) => StatsUpdateAnalyze
      case Some(v) =>
        throw new IllegalArgumentException(
          s"Invalid value for '$StatsUpdateKey': '$v' - expected '$StatsUpdateIngest' or '$StatsUpdateAnalyze'")
    }
  }

  def apply(
      ds: CassandraDataStore,
      minSliceLength: Long = CassandraStatsSlices.MinLength): CassandraGeoMesaStats = {
    val metadata = new CassandraStatsMetadata(ds.session, tableName(ds, "stats"), new StatsMetadataSerializer(ds))
    val state = new CassandraStatsStateMetadata(ds.session, tableName(ds, "stats_state"))
    new CassandraGeoMesaStats(ds, metadata, state, minSliceLength)
  }

  // gets the name of a table for the catalog, truncated to the max table name length
  private def tableName(ds: CassandraDataStore, suffix: String): String = {
    val full = s"${ds.config.catalog}_$suffix"
    if (full.lengthCompare(CassandraIndexAdapter.TableNameLimit) <= 0) { full } else {
      IndexAdapter.truncateTableName(full, CassandraIndexAdapter.TableNameLimit)
    }
  }

  /**
   * Stats table. Values are stored as blobs, and reads and writes use `LOCAL_QUORUM`, independent of the
   * configured query consistency.
   *
   * Rows only expire if their key has a slice. Reading a key without a slice combines the values of all its slices,
   * while the methods that write, delete or list rows, or that read directly from the table asynchronously, only
   * consider the row with the given key.
   *
   * @param session session
   * @param table table name
   * @param serializer serializer
   */
  class CassandraStatsMetadata(session: CqlSession, table: String, serializer: MetadataSerializer[Stat])
      extends CassandraBackedMetadata[Stat](session, table, serializer, Some(ConsistencyLevel.LOCAL_QUORUM)) {

    override protected def createBackup(table: String): CassandraBackedMetadata[Stat] =
      new CassandraStatsMetadata(session, table, serializer)

    override protected def valueType: String = "blob"

    // note: queries that list the stats of a schema also read any expired slices, until they are older than the grace
    // period, and fail if there are too many of them. the default grace period of 10 days could retain more than 1000
    // slices for each stat
    override protected def tableOptions: String = " WITH default_time_to_live = 0 AND gc_grace_seconds = 86400"

    override protected def timeToLive(key: String): Option[Int] = CassandraStatsSlices.timeToLive(key)

    // note: this doesn't cache the values, as the cache holds the combined value of a stat
    override def insert(typeName: String, kvPairs: Map[String, Stat]): Unit = {
      ensureTableExists()
      val rows = kvPairs.toSeq.map { case (k, v) => k -> serializer.serialize(typeName, v) }
      // the rows are written one at a time, so if there's an error some of them may still have been written
      try { write(typeName, rows) } finally { rows.foreach { case (k, _) => invalidateCache(typeName, k) } }
    }

    override def remove(typeName: String, keys: Seq[String]): Unit =
      try { super.remove(typeName, keys) } finally { keys.foreach(invalidateCache(typeName, _)) }

    override def invalidateCache(typeName: String, key: String): Unit =
      super.invalidateCache(typeName, CassandraStatsSlices.split(key)._1)

    override protected def scanValue(typeName: String, key: String): Option[Array[Byte]] = {
      val (start, end) = CassandraStatsSlices.range(key)
      val select = QueryBuilder.selectFrom(catalog).columns("key", "value")
        .whereColumn("sft").isEqualTo(QueryBuilder.literal(typeName))
        .whereColumn("key").isGreaterThanOrEqualTo(QueryBuilder.literal(start))
        .whereColumn("key").isLessThan(QueryBuilder.literal(end))
        .build()
      val slices = session.execute(readStatement(select)).all().asScala.collect {
        case row if CassandraStatsSlices.split(row.getString("key"))._1 == key => fromColumn(row)
      }
      val values = super.scanValue(typeName, key).toSeq ++ slices
      if (values.lengthCompare(2) < 0) { values.headOption } else {
        Stat.combine(values.map(serializer.deserialize(typeName, _))).map(serializer.serialize(typeName, _))
      }
    }

    override protected def toColumn(value: Array[Byte]): AnyRef = ByteBuffer.wrap(value)

    override protected def fromColumn(row: Row): Array[Byte] = {
      val buffer = row.getByteBuffer("value")
      val bytes = Array.ofDim[Byte](buffer.remaining())
      buffer.duplicate().get(bytes)
      bytes
    }

    override protected def writeStatement(statement: SimpleStatement): SimpleStatement =
      statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)
  }

  /**
   * Stats state table, which holds the marker for complete stats. It's separate from the catalog table, so that
   * the marker isn't copied with the other schema metadata when a schema is renamed. Reads and writes use
   * `LOCAL_QUORUM`, independent of the configured query consistency, and the table never expires rows
   *
   * @param session session
   * @param table table name
   */
  class CassandraStatsStateMetadata(session: CqlSession, table: String)
      extends CassandraBackedMetadata[String](session, table, MetadataStringSerializer, Some(ConsistencyLevel.LOCAL_QUORUM)) {

    override protected def createBackup(table: String): CassandraBackedMetadata[String] =
      new CassandraStatsStateMetadata(session, table)

    override protected def tableOptions: String = " WITH default_time_to_live = 0"

    override protected def writeStatement(statement: SimpleStatement): SimpleStatement =
      statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)
  }
}
