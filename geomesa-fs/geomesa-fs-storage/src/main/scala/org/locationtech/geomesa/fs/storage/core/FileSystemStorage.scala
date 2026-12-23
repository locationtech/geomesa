/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core

import com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import com.typesafe.scalalogging.{LazyLogging, StrictLogging}
import io.micrometer.core.instrument.Tags
import org.apache.commons.codec.digest.MurmurHash3
import org.apache.hadoop.fs.Path
import org.apache.iceberg._
import org.apache.iceberg.exceptions.{CleanableFailure, ValidationException}
import org.apache.iceberg.parquet.ParquetUtil
import org.apache.iceberg.types.{Conversions, Types}
import org.apache.iceberg.util.LocationUtil
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetReader}
import org.geotools.api.data.Query
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.api.filter.expression.Expression
import org.geotools.filter.text.ecql.ECQL
import org.geotools.geometry.jts.ReferencedEnvelope
import org.locationtech.geomesa.features.{ScalaSimpleFeature, TransformSimpleFeature}
import org.locationtech.geomesa.filter.factory.FastFilterFactory
import org.locationtech.geomesa.fs.storage.core.StorageTransaction.{ConflictException, TableTransaction}
import org.locationtech.geomesa.fs.storage.core.fs.ObjectStore
import org.locationtech.geomesa.fs.storage.core.iceberg.FileBoundsParser.StringParser
import org.locationtech.geomesa.fs.storage.core.iceberg._
import org.locationtech.geomesa.fs.storage.core.observer.FileSystemObserverFactory.{CompositeObserver, NoOpObserver}
import org.locationtech.geomesa.fs.storage.core.observer.{FileSystemObserver, FileSystemObserverFactory}
import org.locationtech.geomesa.fs.storage.core.parquet.io.{IcebergInputFile, ParquetFileSystemWriter}
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SortMetadata
import org.locationtech.geomesa.fs.storage.core.schema.{BoundingBoxField, ColumnName, SimpleFeatureSchema}
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionScheme
import org.locationtech.geomesa.fs.storage.core.utils.FileScan.FluentScan
import org.locationtech.geomesa.fs.storage.core.utils.FileSize.UpdatingFileSizeEstimator
import org.locationtech.geomesa.fs.storage.core.utils.{FileScan, FileSize, FileSystemCompaction, MultiPartitionWriter}
import org.locationtech.geomesa.index.planning.QueryRunner
import org.locationtech.geomesa.index.stats.impl.MinMax.MinMaxDefaults
import org.locationtech.geomesa.index.utils.SortingSimpleFeatureIterator
import org.locationtech.geomesa.metrics.micrometer.utils.TagUtils
import org.locationtech.geomesa.security.{AuthProviderParam, AuthUtils, AuthorizationsProvider, AuthsParam, SecurityUtils, VisibilityChecker, VisibilityUtils}
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.{RequiredAttributes, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.{CloseQuietly, CloseWithLogging, WithClose}
import org.locationtech.jts.geom.Geometry

import java.io.{Closeable, Flushable}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.{Locale, UUID}
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

/**
 * Persists simple features to a file system and provides query access
 *
 * @param table iceberg table
 * @param schemes partition scheme
 * @param schema data file schema
 * @param conf configuration
 */
case class FileSystemStorage(
    table: Table,
    schemes: Seq[PartitionScheme],
    schema: SimpleFeatureIcebergSchema,
    conf: Map[String, String],
  ) extends Closeable with StrictLogging {

  import org.locationtech.geomesa.fs.storage.core.FileSystemStorage.FileOps.{AttributeBoundsFileOps, BoundsFileOps, CountFileOps}
  import org.locationtech.geomesa.fs.storage.core.FileSystemStorage._
  import org.locationtech.geomesa.index.conf.QueryHints.RichHints

  import scala.collection.JavaConverters._

  val sft: SimpleFeatureType = SimpleFeatureTypes.immutable(schema.sft)
  private[core] val partitionSpecId: Int = table.spec().specId()
  val sizer: FileSize = new FileSize(table)
  val metadata: DataFiles = new FsDataFiles()

  // cache of file-level metadata used for compactions, by file location - note that files are immutable, so entries don't go stale
  private[core] lazy val fileMetadata: Cache[String, FileSystemCompaction.FileMetadata] =
    Caffeine.newBuilder().maximumSize(10000).build()

  // common metrics tags for this storage instance
  val tags: Tags =
    Tags.of("store", getClass.getSimpleName.toLowerCase(Locale.US), "catalog", table.name()).and(TagUtils.typeNameTag(sft.getTypeName))

  protected val authProvider: AuthorizationsProvider =
    AuthUtils.getProvider(
      conf.get(AuthProviderParam.key).map(p => AuthProviderParam.key -> p).toMap.asJava,
      conf.getOrElse(AuthsParam.key, "").split(",").toSeq.filter(_.nonEmpty)
    )

  // don't require observers if we never write any data
  private lazy val observers = {
    val builder = Seq.newBuilder[FileSystemObserverFactory]
    sft.getObservers.foreach { c =>
      try {
        // use the context classloader if defined, so that child classloaders can be accessed, as per SPI loading
        val cl = Option(Thread.currentThread.getContextClassLoader).getOrElse(ClassLoader.getSystemClassLoader)
        // noinspection ScalaDeprecation
        val observer = cl.loadClass(c).getDeclaredConstructor().newInstance() match {
          case o: FileSystemObserverFactory => o
          case o => throw new IllegalArgumentException(s"Expected a FileSystemObserverFactory but got: ${o.getClass.getName}")
        }
        builder += observer
        observer.init(this)
      } catch {
        case NonFatal(e) => CloseQuietly(builder.result).foreach(e.addSuppressed); throw e
      }
    }
    if (FileValidationEnabled.toBoolean.get) {
      builder += FileValidationObserverFactory
    }
    builder.result
  }

  private lazy val metricsConfig: MetricsConfig = MetricsConfig.forTable(table)

  private lazy val baseWritePath =
    Option(table.properties().get(TableProperties.WRITE_DATA_LOCATION))
      .map(LocationUtil.stripTrailingSlash)
      .getOrElse(s"${LocationUtil.stripTrailingSlash(table.location())}/data")

  /**
   * Get a reader for all relevant partitions
   *
   * @param query query
   * @param threads suggested threads used for reading data files
   * @return reader
   */
  def getReader(query: Query, threads: Int): CloseableIterator[SimpleFeature] = getReader(query, threads, forUpdate = false)

  /**
   * Gets a reader
   *
   * @param query query
   * @param threads read threads
   * @param forUpdate include row and file data required for positional deletes
   * @param snapshotId snapshot to read, instead of the current table state
   * @return
   */
  private[core] def getReader(
      query: Query,
      threads: Int,
      forUpdate: Boolean,
      snapshotId: Option[Long] = None): CloseableIterator[SimpleFeature] = {
    val configured = QueryRunner.configureQuery(sft, query)
    val filter = Option(configured.getFilter).getOrElse(Filter.INCLUDE)
    val icebergFilter = IcebergFilterConverter(schema, schemes, filter)
    val visFilter = VisibilityUtils.visible(authProvider) // TODO can optimize out on a per-file basis based on metadata
    val transform = configured.getHints.getTransform
    val includeFids = configured.getHints.isIncludeFid
    val sort = configured.getHints.getSortFields
    val max = configured.getHints.getMaxFeatures
    val readSchema = schema.read(transform, icebergFilter.remainder, icebergFilter.columns, includeFids, forUpdate)

    logger.debug(s"Running query '${query.getTypeName}' ${ECQL.toCQL(filter)}")
    logger.debug(s"  Original filter: ${ECQL.toCQL(query.getFilter)}")
    logger.debug(s"  Push-down filter: ${icebergFilter.expression}")
    logger.debug(s"  Client-side filter: ${icebergFilter.remainder.fold("none")(ECQL.toCQL)}")
    logger.debug(s"  Transforms: ${transform.fold("none") { case (t, _) => if (t.isEmpty) { "empty" } else { t }}}, with${if (includeFids) { "" } else { "out" }} FIDs")
    logger.debug(s"  Read schema: ${readSchema.schema.schema}")
    logger.debug(s"  Sort: ${sort.fold("none") { fields => fields.map { case (f, rev) => s"$f ${if (rev) "descending" else ""}"}.mkString(", ")}}")
    logger.debug(s"  Max features: ${max.getOrElse("none")}")

    val remainingFilter = icebergFilter.remainder.map(FastFilterFactory.optimize(readSchema.schema.sft, _))
    val transformer = readSchema.transforms.map { case (tsft, transforms) => new TransformSimpleFeature(tsft, transforms) }

    val scan = new IcebergParquetScan(table, readSchema.schema, icebergFilter.expression, threads, snapshotId = snapshotId)
    try {
      val visible = scan.filter(visFilter.apply)
      val filtered = remainingFilter.fold(visible)(f => visible.filter(f.evaluate))
      val transformed = transformer.fold(filtered)(t => filtered.map(t.setFeature))
      // note - have to copy the features since sorting will not just be sequential access
      val sorted = sort.fold(transformed)(new SortingSimpleFeatureIterator(transformed.map(ScalaSimpleFeature.copy), _))
      val limited = max.fold(sorted)(m => sorted.take(m))
      limited
    } catch {
      case NonFatal(e) => CloseWithLogging(scan); throw e
    }
  }

  /**
   * Gets the count of matching records.
   *
   * Note: may not be an exact count, depending on the filter. For an exact count, run a normal scan and count the results
   *
   * @param filter filter
   * @param threads number of threads to use for any scans
   * @return
   */
  def getCount(filter: Filter, threads: Int): Long = fileOps(filter, threads, new CountFileOps())

  /**
   * Gets the spatial bounds of matching records.
   *
   * Note: does not always account for deleted records
   *
   * @param filter filter
   * @return
   */
  def getBounds(filter: Filter, threads: Int): ReferencedEnvelope = fileOps(filter, threads, new BoundsFileOps(schema))

  /**
   * Gets the attribute bounds (min/max) of matching records.
   *
   * Note: does not always account for deleted records
   *
   * @param filter filter
   * @return
   */
  def getBounds[T](attribute: String, filter: Filter, threads: Int): (T, T) = {
    require(sft.indexOf(attribute) != -1,
      s"Attribute '$attribute' does not exist in the schema: ${sft.getTypeName} ${SimpleFeatureTypes.encodeType(sft)}")
    fileOps(filter, threads, new AttributeBoundsFileOps(schema, attribute))
  }

  /**
   * Read data files with visibilities. For optimized cases, operate directly on files that are wholly visible to the user.
   * For other cases, we have to read the file and evaluate row-by-row.
   *
   * @param filter filter
   * @param threads read threads
   * @param ops operations to run
   */
  private def fileOps[T](filter: Filter, threads: Int, ops: FileOps[T]): T = {
    val remainingFiles = ArrayBuffer.empty[String]
    val visFieldId = schema.schema.findField(SimpleFeatureSchema.VisibilitiesField).fieldId()
    val visFilter = VisibilityUtils.check(authProvider)

    val query = QueryRunner.configureQuery(sft, new Query(sft.getTypeName, filter, ops.readAttributes: _*))

    metadata.files().includeFileStats().forFilter(query.getFilter).scan().foreach { task =>
      val file = task.file()
      val nullValueCount = file.nullValueCounts().get(visFieldId)
      if (nullValueCount != null && nullValueCount == file.valueCounts().get(visFieldId)) {
        // all nulls
        if (!ops.fileOp(file, task.deletes().asScala.toSeq)) {
          remainingFiles += file.location()
        }
      } else {
        val lowerBound = StringParser.apply(file.lowerBounds().get(visFieldId))
        if (lowerBound != null && lowerBound == StringParser.apply(file.upperBounds().get(visFieldId))) {
          // only one vis marking, we can evaluate it here
          if (visFilter.apply(lowerBound)) {
            if (!ops.fileOp(file, task.deletes().asScala.toSeq)) {
              remainingFiles += file.location()
            }
          }
        } else {
          // TODO can read vis metadata from the footer and potentially apply the file-level op
          remainingFiles += file.location()
        }
      }
    }

    if (remainingFiles.nonEmpty) {
      val icebergFilter = IcebergFilterConverter(schema, schemes, query.getFilter)
      val transform = query.getHints.getTransform
      val readSchema = schema.read(transform, icebergFilter.remainder, icebergFilter.columns, includeFids = false)
      val fileFilter: Option[String => Boolean] = Some(remainingFiles.contains)
      WithClose(new IcebergParquetScan(table, readSchema.schema, icebergFilter.expression, threads, fileFilter)) { scan =>
        val features = icebergFilter.remainder.fold[CloseableIterator[SimpleFeature]](scan)(f => scan.filter(f.evaluate))
        features.foreach { f =>
          if (visFilter.apply(SecurityUtils.getVisibility(f))) {
            ops.featureOp(f)
          }
        }
      }
    }

    ops.result
  }

  /**
   * Starts a new transaction. Writers created with the transaction will not modify the table until the transaction
   * is committed, at which point all of their changes are published atomically. A transaction can only be
   * committed or rolled back once.
   *
   * @return
   */
  def newTransaction(): StorageTransaction = new TableTransaction(this)

  /**
   * Get an appending writer for a given partition. This method is thread-safe and can be called multiple times,
   * but a given feature can only be appended/modified in a single thread, otherwise the behavior is undefined.
   *
   * Data is not visible until the writer is closed and the transaction is committed. With auto-commit, data is
   * committed atomically when the writer is closed.
   *
   * @param partition partitions
   * @param transaction transaction
   * @param sortBy declares that the features will be written in sorted order, according to the expression. The sort
   *               is recorded in the metadata of each file, under the key `geomesa.fs.sort`, and is used to speed up
   *               sorted compactions. Note that the features are not sorted or validated by the writer, so they
   *               must be written in the correct order
   * @return writer
   */
  def getWriter(
      partition: Partition,
      transaction: StorageTransaction = StorageTransaction.AutoCommit,
      sortBy: Option[Expression] = None): FileSystemWriter = {
    val sort = sortBy.map(SortMetadata.normalize(sft, _))
    transaction match {
      case StorageTransaction.AutoCommit =>
        val tx = new TableTransaction(this)
        new AutoCommitWriter(newWriter(partition, tx, sort), tx)

      case tx: TableTransaction =>
        newWriter(partition, validate(tx), sort)
    }
  }

  /**
   * Get an appending writer that will write to multiple partitions, based on the features being written.
   * Note that this writer does not support the `size` method.
   *
   * Data is not visible until the writer is closed and the transaction is committed. With auto-commit, data is
   * committed atomically when the writer is closed.
   *
   * @param transaction transaction
   * @return
   */
  def getMultiPartitionWriter(transaction: StorageTransaction = StorageTransaction.AutoCommit): FileSystemWriter = {
    transaction match {
      case StorageTransaction.AutoCommit =>
        val tx = new TableTransaction(this)
        new AutoCommitWriter(new MultiPartitionWriter(this, tx, conf.getWriterMaxOpenPartitions), tx)

      case tx: TableTransaction =>
        new MultiPartitionWriter(this, validate(tx), conf.getWriterMaxOpenPartitions)
    }
  }

  /**
   * Gets a modifying writer. This method is thread-safe and can be called multiple times, but a given feature
   * can only be appended/modified in a single thread, otherwise the behavior is undefined. There is no guarantee
   * that any concurrent modifications will be reflected in the returned writer.
   *
   * Modifications are not visible until the writer is closed and the transaction is committed. With auto-commit,
   * modifications are committed atomically when the writer is closed.
   *
   * The writer will not return any uncommitted changes made in the transaction, and a given feature can only be
   * modified once per transaction.
   *
   * @param filter the filter used to select features for modification
   * @param threads suggested threads used for reading data files
   * @param transaction transaction
   * @return
   */
  def getUpdateWriter(
      filter: Filter,
      threads: Int,
      transaction: StorageTransaction = StorageTransaction.AutoCommit): FileSystemUpdateWriter = {
    transaction match {
      case StorageTransaction.AutoCommit =>
        val tx = new TableTransaction(this)
        new AutoCommitUpdateWriter(IcebergUpdateWriter(this, tx, filter, threads, conf.getWriterMaxOpenPartitions), tx)

      case tx: TableTransaction =>
        IcebergUpdateWriter(this, validate(tx), filter, threads, conf.getWriterMaxOpenPartitions)
    }
  }

  /**
   * Creates a writer for a partition that adds its files to a transaction
   *
   * @param partition partition
   * @param transaction transaction
   * @param sort normalized sort order of the features being written, if any
   * @return
   */
  private def newWriter(partition: Partition, transaction: TableTransaction, sort: Option[String]): FileSystemWriter = {
    val conf = writerConf(partition, sort)
    transaction.opened()

    def newFileWriter(): FileSystemWriter = {
      val path = newFilePath()
      val observer = if (observers.isEmpty) { NoOpObserver } else { CompositeObserver.merge(observers.map(_.apply(path))) }
      new DataFileWriter(ParquetFileSystemWriter(schema, conf, table.io(), path, observer), path, partition, transaction)
    }

    val writer = try {
      sizer.targetSize match {
        case None => newFileWriter()
        case Some(s) =>
          // note: the file size estimate is persisted in the table metadata, so it's only updated after the data is
          // committed, and only with the most recent estimate from the transaction
          new ChunkedFileSystemWriter(
            Iterator.continually(newFileWriter()), sizer.estimator(s), transaction.afterCommit(FileSizeCallbackKey, _))
      }
    } catch {
      case NonFatal(e) => transaction.closed(); throw e
    }
    new TrackedWriter(writer, transaction)
  }

  private def validate(transaction: TableTransaction): TableTransaction = {
    require(transaction.table.eq(table), "Transaction was created by a different storage instance")
    transaction
  }

  /**
   * Deletes a file that isn't part of the table, logging any failure
   *
   * @param path file path
   */
  private[core] def deleteQuietly(path: String): Unit = {
    try { table.io().deleteFile(path) } catch {
      case NonFatal(e) => logger.warn(s"Error deleting file, it will need to be cleaned up as an orphan: $path", e)
    }
  }

  override def close(): Unit = CloseQuietly.raise(table)

  /**
   * Helper for accessing metadata on files and partitions
   */
  private class FsDataFiles extends DataFiles {

    private val schemesWithIndex = schemes.zipWithIndex

    override def files(): FluentScan = FileScan(table, schema, schemes)

    override def partitions(): Seq[Partition] = files().scan().map(t => partition(t.file())).distinct

    override def partitions(filter: Filter): Seq[Partition] = files().forFilter(filter).scan().map(t => partition(t.file())).distinct

    override def register(files: Map[Partition, Seq[URI]]): Seq[DataFile] = register(None, files)

    override def register(files: Seq[URI]): Seq[DataFile] = register(None, byPartition(files))

    override def register(id: String, files: Map[Partition, Seq[URI]]): Seq[DataFile] = register(Option(id), files)

    override def register(id: String, files: Seq[URI]): Seq[DataFile] = register(Option(id), byPartition(files))

    private def register(id: Option[String], files: Map[Partition, Seq[URI]]): Seq[DataFile] = {
      id.foreach { id =>
        require(id != null && id.trim.nonEmpty, "Registration id must not be empty")
        require(!id.startsWith(GeoMesaPropertyPrefix), s"Registration id must not start with '$GeoMesaPropertyPrefix': $id")
        // fail fast, before copying any files - note that the id is checked again when the files are committed
        table.refresh()
        if (table.properties().containsKey(id)) {
          throw new DuplicateRegistrationException(id, null)
        }
      }

      // copy files into the table location, without adding them to the table
      val dataFiles = files.toSeq.flatMap { case (partition, paths) =>
        paths.map { path =>
          val destination = newFilePath()
          logger.debug(s"Copying $path to $destination")
          val uri = URI.create(destination)
          WithClose(ObjectStore(uri.getScheme, conf))(_.copy(path, uri))
          toDataFile(destination, partition)
        }
      }
      if (dataFiles.nonEmpty) {
        // set if the commit is rejected because the id has already been registered
        var duplicate = false
        try {
          id match {
            case None =>
              val append = table.newAppend()
              dataFiles.foreach(append.appendFile)
              append.commit()

            case Some(id) =>
              // the id is committed atomically with the files
              val tx = table.newTransaction()
              // note: the validation is run against the latest state of the table each time the commit is tried,
              // so if another process registers the same id concurrently, then our commit will conflict with
              // their commit, and when it's re-tried the validation will see their id and fail
              val validator = new SnapshotAncestryValidator() {
                override def validate(baseSnapshots: java.lang.Iterable[Snapshot]): Boolean = {
                  duplicate = tx.table().properties().containsKey(id)
                  !duplicate
                }
                override def errorMessage(): String = s"Registration id has already been used: $id"
              }
              val append = tx.newAppend().validateWith(validator)
              dataFiles.foreach(append.appendFile)
              append.commit()
              // note: snapshot needs to be evaluated after committing the file append
              tx.updateProperties().set(id, tx.table().currentSnapshot().snapshotId().toString).commit()
              tx.commitTransaction()
          }
        } catch {
          case NonFatal(e) =>
            // CleanableFailure indicates that cleanup is safe,
            // otherwise we can't be certain if the files are referenced by the table or not, so leave them for orphan cleanup
            if (e.isInstanceOf[CleanableFailure]) {
              dataFiles.foreach(f => deleteQuietly(f.location()))
            }
            if (duplicate && e.isInstanceOf[ValidationException]) {
              throw new DuplicateRegistrationException(id.orNull, e)
            }
            throw e
        }
      }
      dataFiles
    }

    /**
     * Groups files by the partition stored in their parquet footers
     *
     * @param files files
     * @return
     */
    private def byPartition(files: Seq[URI]): Map[Partition, Seq[URI]] = {
      val partitioned = scala.collection.mutable.Map.empty[String, ArrayBuffer[URI]]
      files.foreach { file =>
        WithClose(ParquetFileReader.open(new IcebergInputFile(table.io().newInputFile(file.toString)))) { reader =>
          val partition = reader.getFileMetaData.getKeyValueMetaData.get(SimpleFeatureSchema.PartitionKey)
          if (partition == null) {
            throw new RuntimeException(s"Could not load partition key from Parquet footer for file: $file")
          }
          partitioned.getOrElseUpdate(partition, ArrayBuffer.empty) += file
        }
      }

      partitioned.map { case (k, v) => Partition(k) -> v.toSeq }.toMap
    }

    override def compactManifests(): Unit = table.rewriteManifests().clusterBy(f => partition(f).toString).commit()

    override def compact(partition: Partition, options: CompactionOptions): CompactionResult =
      new FileSystemCompaction(FileSystemStorage.this, partition, sizer.targetSize, options).compact()

    override def partition(file: DataFile): Partition =
      Partition(schemesWithIndex.map { case (s, i) => s.getPartition(file.partition(), i) })

    override def partition(partition: Partition): PartitionData = partitionData(partition, table.spec())
  }

  /**
   * Gets the configuration for writing a data file, including the file-level metadata
   *
   * @param partition partition that the file is in
   * @param sort normalized sort order of the features being written, if any
   * @return
   */
  private[core] def writerConf(partition: Partition, sort: Option[String]): Map[String, String] = {
    // note: the sort is only declared per-writer, it can't be configured for the storage as a whole
    (conf - SimpleFeatureSchema.SortKey) ++ Map(SimpleFeatureSchema.PartitionKey -> partition.toString) ++
      sort.map(SimpleFeatureSchema.SortKey -> _)
  }

  private[core] def newFilePath(ext: String = "parquet"): String =
    s"$baseWritePath/${FileSystemStorage.newFilePath(sft.getTypeName, ext)}"

  /**
   * Reads the parquet metadata for a path and creates a data file
   *
   * @param path file path
   * @param partition file partition
   * @return
   */
  private[core] def toDataFile(path: String, partition: Partition): DataFile =
    toDataFile(path, partition, table.spec())

  private[core] def toDataFile(path: String, partition: Partition, spec: PartitionSpec): DataFile = {
    val inputFile = table.io().newInputFile(path)
    val metrics = ParquetUtil.fileMetrics(inputFile, metricsConfig, null)
    DataFiles.builder(spec)
      .withFormat(FileFormat.PARQUET)
      .withPath(inputFile.location())
      .withFileSizeInBytes(inputFile.getLength)
      .withPartition(partitionData(partition, spec))
      .withMetrics(metrics)
      .build()
  }

  private def partitionData(partition: Partition, spec: PartitionSpec): PartitionData = {
    val data = new PartitionData(spec.partitionType())
    partition.values.zipWithIndex.foreach { case (value, i) =>
      data.set(i, Conversions.fromPartitionString(data.getType(i), value.value))
    }
    data
  }

  /**
   * Writes a single data file, and adds it to a transaction once it has been successfully closed
   *
   * @param delegate file writer
   * @param path file path
   * @param partition file partition
   * @param transaction transaction
   */
  private class DataFileWriter(
      delegate: FileSystemWriter,
      path: String,
      partition: Partition,
      transaction: TableTransaction
    ) extends FileSystemWriter with VisibilityChecker {

    private var empty = true
    private var closed = false

    // note: explicit to avoid a conflict with the implicit class of the same name in this package
    private val requireVis =
      new org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType(schema.sft).isVisibilityRequired

    private val required = new RequiredAttributes(schema.sft)

    override def write(feature: SimpleFeature): Unit = {
      if (requireVis) {
        // check up front, so that an invalid feature is rejected without failing the transaction
        requireVisibilities(feature)
      }
      // same as above, check up front - a failure in the parquet writer aborts the file
      required.validate(feature)
      try { delegate.write(feature) } catch {
        // the file may be missing features or have a partial write, so the transaction can't be committed
        case NonFatal(e) => transaction.failed(e); throw e
      }
      empty = false
    }

    override def size: Long = delegate.size

    override def flush(): Unit = delegate.flush()

    override def close(): Unit = {
      if (!closed) {
        closed = true
        try {
          // note: this closes any observers, so the file is only added if they all succeed
          delegate.close()
          if (empty) {
            logger.debug(s"Not adding empty data file: $path")
            deleteQuietly(path)
          } else {
            // TODO this is reading the file footer again, could we track this during write instead?
            logger.debug(s"Adding new data file: $path")
            transaction.add(toDataFile(path, partition))
          }
        } catch {
          case NonFatal(e) =>
            // the transaction can't be committed if it's missing a file
            transaction.failed(e)
            deleteQuietly(path)
            throw e
        }
      }
    }
  }
}

object FileSystemStorage extends LazyLogging {

  val ParquetCompressionOpt   = "parquet.compression"
  // row group ("block") size of written parquet files, as bytes or a size such as `128MB`; parquet's default if unset
  val ParquetRowGroupSizeOpt  = "parquet.block.size"
  val WriterMaxOpenPartitions = "fs.writer.partitions.max.open"
  val WriterMaxOpenPartitionsDefault = 32

  // key for the after-commit callback that persists the file size estimate
  private val FileSizeCallbackKey = "file-size"

  /**
   * Writes files up to a given size, then starts a new file
   *
   * @param writers iterator of files to write
   * @param estimator target file size estimator
   * @param onClose invoked with the estimator when this writer is closed, by default closes the estimator
   */
  // noinspection ScalaWeakerAccess
  class ChunkedFileSystemWriter(
      writers: Iterator[FileSystemWriter],
      estimator: UpdatingFileSizeEstimator,
      onClose: UpdatingFileSizeEstimator => Unit = _.close()
    ) extends FileSystemWriter {

    private var totalCount = 0L // total number of features written across all chunks
    private var totalBytes = 0L // sum size of all finished chunks
    private var remaining = estimator.estimate(0L)
    private var writer: FileSystemWriter = _

    override def write(feature: SimpleFeature): Unit = {
      if (writer == null) {
        writer = writers.next()
      }
      writer.write(feature)
      totalCount += 1
      remaining -= 1
      if (remaining == 0) {
        val dataSize = writer.size
        if (estimator.done(dataSize)) {
          writer.close()
          totalBytes += writer.size // re-calculate now that writer is closed, so we get the final, accurate size
          writer = null
          // adjust our estimate to account for the actual bytes written
          estimator.update(totalBytes, totalCount)
          remaining = estimator.estimate(0L)
        } else {
          remaining = math.max(100L, estimator.estimate(dataSize))
        }
      }
    }

    override def size: Long = totalBytes + Option(writer).fold(0L)(_.size)

    override def flush(): Unit = if (writer != null) { writer.flush() }

    override def close(): Unit = {
      if (writer != null) {
        writer.close()
      }
      onClose(estimator)
    }
  }

  /**
   * Tracks an open writer in a transaction
   *
   * @param delegate writer
   * @param transaction transaction
   */
  private class TrackedWriter(delegate: FileSystemWriter, transaction: TableTransaction) extends FileSystemWriter {

    private val closed = new AtomicBoolean(false)

    override def write(feature: SimpleFeature): Unit = delegate.write(feature)
    override def size: Long = delegate.size
    override def flush(): Unit = delegate.flush()
    override def close(): Unit = {
      if (closed.compareAndSet(false, true)) {
        try { delegate.close() } finally {
          transaction.closed()
        }
      }
    }
  }

  /**
   * Commits a transaction when the writer is closed
   *
   * @param delegate writer
   * @param transaction transaction
   */
  private class AutoCommitWriter(delegate: FileSystemWriter, transaction: TableTransaction) extends FileSystemWriter {

    private val closed = new AtomicBoolean(false)

    override def write(feature: SimpleFeature): Unit = delegate.write(feature)
    override def size: Long = delegate.size
    override def flush(): Unit = delegate.flush()
    override def close(): Unit = {
      if (closed.compareAndSet(false, true)) {
        transaction.autoCommit(delegate.close())
      }
    }
  }

  /**
   * Commits a transaction when the update writer is closed
   *
   * @param delegate writer
   * @param transaction transaction
   */
  private class AutoCommitUpdateWriter(delegate: FileSystemUpdateWriter, transaction: TableTransaction)
      extends FileSystemUpdateWriter {

    private val closed = new AtomicBoolean(false)

    override def hasNext: Boolean = delegate.hasNext
    override def next(): SimpleFeature = delegate.next()
    override def write(): Unit = delegate.write()
    override def remove(): Unit = delegate.remove()
    override def flush(): Unit = delegate.flush()
    override def close(): Unit = {
      if (closed.compareAndSet(false, true)) {
        transaction.autoCommit(delegate.close())
      }
    }
  }

  private case object FileValidationObserverFactory extends FileSystemObserverFactory {
    override def init(storage: FileSystemStorage): Unit = {}
    override def apply(path: String): FileSystemObserver = FileValidationObserver(path)
    override def close(): Unit = {}
  }

  /**
   * Validate a file by reading it back
   *
   * @param file file to validate
   */
  case class FileValidationObserver(file: String) extends FileSystemObserver {
    override def apply(feature: SimpleFeature): Unit = {}
    override def flush(): Unit = {}
    override def close(): Unit = {
      try {
        WithClose(ParquetReader.builder(new GroupReadSupport(), new Path(file)).build()) { reader =>
          var record = reader.read()
          while (record != null) {
            // Process the record
            record = reader.read()
          }
          logger.trace(s"$file is a valid Parquet file")
        }
      } catch {
        case NonFatal(e) => throw new RuntimeException(s"File appears to be corrupted: $file", e)
      }
    }
  }

  /**
   * Get the path for a new data file, using Iceberg FileContent semantics
   *
   * @param typeName simple feature type name
   * @return
   */
  def newFilePath(typeName: String, ext: String = "parquet"): String = {
    val filename = s"${ColumnName.encode(typeName).take(20)}_${UUID.randomUUID().toString.replaceAllLiterally("-", "")}.$ext"
    // partitioning logic taken from Apache Iceberg: https://iceberg.apache.org/docs/nightly/aws/#object-store-file-layout
    val hash = {
      val bytes = filename.getBytes(StandardCharsets.UTF_8)
      val hash = MurmurHash3.hash32x86(bytes, 0, bytes.length, 0)
      // Integer#toBinaryString excludes leading zeros, which we want to preserve
      Integer.toBinaryString(hash | Integer.MIN_VALUE)
    }
    s"${hash.substring(0, 4)}/${hash.substring(4, 8)}/${hash.substring(8, 12)}/${hash.substring(12, 20)}/$filename"
  }

  /**
   * Append writer
   */
  trait FileSystemWriter extends Closeable with Flushable {

    /**
      * Write a feature
      *
      * @param feature feature
      */
    def write(feature: SimpleFeature): Unit

    /**
     * Gets the size of the data written so far, in bytes. May not be accurate until the writer is
     * closed, due to buffering, etc
     *
     * @return
     */
    def size: Long
  }

  /**
   * Update writer
   *
   */
  trait FileSystemUpdateWriter extends CloseableIterator[SimpleFeature] with Flushable {

    /**
     * Writes a modification to the last feature returned by `next`
     *
     * @throws ConflictException if the feature has already been modified in the same transaction
     */
    @throws(classOf[ConflictException])
    def write(): Unit

    /**
     * Deletes the last feature returned by `next`
     *
     * @throws ConflictException if the feature has already been modified in the same transaction
     */
    @throws(classOf[ConflictException])
    def remove(): Unit
  }

  /**
   * Reader trait
   */
  trait FileSystemPathReader {

    /**
     * Reads a file
     *
     * @param file file, relative to the root path
     * @return
     */
    def read(file: URI): CloseableIterator[SimpleFeature]
  }

  /**
   * Indicates that files were not registered, as the registration id has already been used. None of the
   * files were added to the table.
   *
   * @param id registration id
   * @param cause cause
   */
  class DuplicateRegistrationException(val id: String, cause: Throwable)
      extends RuntimeException(s"Registration id has already been used: $id", cause)

  /**
   * Helper trait for accessing metadata on files and partitions
   */
  trait DataFiles {

    /**
     * Gets files in this storage instance
     *
     * @return
     */
    def files(): FluentScan

    /**
     * Gets all partitions in this storage instance
     *
     * @return
     */
    def partitions(): Seq[Partition]

    /**
     * Gets all partitions in this storage instance
     *
     * @return
     */
    def partitions(filter: Filter): Seq[Partition]

    /**
     * Register new files with this storage instance. The files must already be in a compatible format.
     *
     * @param files files to register
     * @return registered files
     */
    def register(files: Map[Partition, Seq[URI]]): Seq[DataFile]

    /**
     * Register new files with this storage instance. The files must already be in a compatible format.
     *
     * @param files files to register
     * @return registered file
     */
    def register(files: Seq[URI]): Seq[DataFile]

    /**
     * Register a new file with this storage instance. The file must already be in a compatible format
     *
     * @param file file to register
     * @return registered file
     */
    def register(file: URI): DataFile = register(Seq(file)).head

    /**
     * Register new files with this storage instance, and identify them with a table property. The files must
     * already be in a compatible format.
     *
     * The identifier is used as the name of a table property, which is set to the id of the snapshot that adds the
     * files. The property is committed atomically with the files - either both are applied, or neither is.
     *
     * An identifier can only be registered once. If the table property already exists, then the registration
     * fails with a `DuplicateRegistrationException`, and no files are added. This holds even if the same
     * identifier is registered concurrently by different processes - only one of them will succeed. This can be
     * used to ensure that a set of files is only added once, across re-tries. The files that were added by an
     * earlier registration can be found through the snapshot referenced by the property, for example with
     * `table.snapshot(table.properties().get(id).toLong)`. The property can be removed through the table once
     * it's no longer needed, after which the identifier may be registered again.
     *
     * As it's used as-is, the identifier should be namespaced so that it doesn't conflict with any other table
     * properties, including the ones defined by Iceberg. Nothing is committed if there are no files to register,
     * in which case the identifier is not recorded.
     *
     * @param id identifier for the files, used as the name of a table property - must not start with `geomesa.`
     * @param files files to register
     * @throws DuplicateRegistrationException if the identifier has already been registered
     * @return registered files
     */
    @throws(classOf[DuplicateRegistrationException])
    def register(id: String, files: Map[Partition, Seq[URI]]): Seq[DataFile]

    /**
     * Register new files with this storage instance, and identify them with a table property. The files must
     * already be in a compatible format.
     *
     * @see `register(id: String, files: Map[Partition, Seq[URI]])` for details
     * @param id identifier for the files, used as the name of a table property - must not start with `geomesa.`
     * @param files files to register
     * @throws DuplicateRegistrationException if the identifier has already been registered
     * @return registered files
     */
    @throws(classOf[DuplicateRegistrationException])
    def register(id: String, files: Seq[URI]): Seq[DataFile]

    /**
     * Compact manifest files to improve query performance
     */
    def compactManifests(): Unit

    /**
     * Compact a partition, merging or splitting data files according to the target file size and compaction options.
     *
     * Reads a pinned snapshot and atomically replaces the selected files. Concurrent rewrites or
     * row-level deletes affecting those files fail validation. Concurrent appends are preserved.
     * Replaced files remain available to retained snapshots.
     *
     * @param partition partition to compact
     * @param options compaction options
     * @return the files that were replaced, and whether there is more to compact
     */
    def compact(partition: Partition, options: CompactionOptions = CompactionOptions()): CompactionResult

    /**
     * Extract the partition from a data file
     *
     * @param file data file
     * @return
     */
    def partition(file: DataFile): Partition

    /**
     * Creates an iceberg partition from a geomesa partition
     *
     * @param partition partition
     * @return
     */
    def partition(partition: Partition): PartitionData
  }

  /**
   * Trait for executing metadata ops on data files
   */
  private trait FileOps[T] {

    /**
     * Result of the operation
     *
     * @return
     */
    def result: T

    /**
     * Operation for whole files - return true to indicate the file was handled, false to read the file row-by-row
     *
     * @param file data file
     * @param deletes delete markers
     * @return
     */
    def fileOp(file: DataFile, deletes: Seq[DeleteFile]): Boolean

    /**
     * Operation for individual records from a file
     *
     * @param feature feature
     */
    def featureOp(feature: SimpleFeature): Unit

    /**
     * Any attributes that are needed to evaluate the featureOp
     *
     * @return
     */
    def readAttributes: Seq[String]
  }

  private object FileOps {

    /**
     * Counts records
     */
    class CountFileOps extends FileOps[Long] {

      private var count: Long = 0

      override def result: Long = count

      override def fileOp(file: DataFile, deletes: Seq[DeleteFile]): Boolean = {
        var fileCount = file.recordCount()
        deletes.foreach { d =>
          fileCount -= d.recordCount()
        }
        if (fileCount > 0) {
          count += fileCount
        }
        true
      }

      override def featureOp(feature: SimpleFeature): Unit = count += 1

      override def readAttributes: Seq[String] = Seq.empty
    }

    /**
     * Reads spatial bounds
     *
     * @param schema schema
     */
    class BoundsFileOps(schema: SimpleFeatureIcebergSchema) extends FileOps[ReferencedEnvelope] {

      private val envelope = new ReferencedEnvelope(org.locationtech.geomesa.utils.geotools.CRS_EPSG_4326)

      private val geomAttribute = schema.sft.getGeometryDescriptor.getLocalName
      private val bboxField = schema.schema.findField(BoundingBoxField.groupName(ColumnName.encode(geomAttribute))).`type`().asStructType()
      private val (minFieldIds, maxFieldIds) =
        Seq(BoundingBoxField.XMin, BoundingBoxField.YMin, BoundingBoxField.XMax, BoundingBoxField.YMax)
          .map(f => bboxField.field(f).fieldId())
          .splitAt(2)

      override def result: ReferencedEnvelope = envelope

      override def fileOp(file: DataFile, deletes: Seq[DeleteFile]): Boolean = {
        val minBuffers = minFieldIds.map(file.lowerBounds().get)
        val maxBuffers = maxFieldIds.map(file.upperBounds().get)
        if (minBuffers.contains(null) || maxBuffers.contains(null)) {
          false
        } else {
          val Seq(xmin, ymin) = minBuffers.map(Conversions.fromByteBuffer[Float](Types.FloatType.get(), _))
          val Seq(xmax, ymax) = maxBuffers.map(Conversions.fromByteBuffer[Float](Types.FloatType.get(), _))
          envelope.expandToInclude(xmin, ymin)
          envelope.expandToInclude(xmax, ymax)
          true
        }
      }

      override def featureOp(feature: SimpleFeature): Unit = {
        val geom = feature.getAttribute(geomAttribute).asInstanceOf[Geometry]
        if (geom != null) {
          envelope.expandToInclude(geom.getEnvelopeInternal)
        }
      }

      override def readAttributes: Seq[String] = Seq(geomAttribute)
    }

    /**
     * Read attribute bounds (min/max)
     *
     * @param schema schema
     * @param attribute attribute name
     * @tparam T attribute type binding
     */
    class AttributeBoundsFileOps[T](schema: SimpleFeatureIcebergSchema, attribute: String) extends FileOps[(T, T)] {

      private val field = schema.schema.findField(ColumnName.encode(attribute))
      private val fieldId = field.fieldId()

      private val descriptor = schema.sft.getDescriptor(attribute)
      private val parser = FileBoundsParser[T](descriptor, field.`type`()).orNull
      private val defaults = MinMaxDefaults[T](descriptor.getType.getBinding)
      private var min = defaults.max
      private var max = defaults.min

      override def result: (T, T) = (min, max)

      override def fileOp(file: DataFile, deletes: Seq[DeleteFile]): Boolean = {
        if (parser == null) { false } else {
          val localMin = parser(file.lowerBounds().get(fieldId))
          val localMax = parser(file.upperBounds().get(fieldId))
          if (localMin == null || localMax == null) {
            false
          } else {
            min = defaults.min(min, localMin)
            max = defaults.max(max, localMax)
            true
          }
        }

      }

      override def featureOp(feature: SimpleFeature): Unit = {
        val value = feature.getAttribute(attribute).asInstanceOf[T]
        if (value != null) {
          min = defaults.min(min, value)
          max = defaults.max(max, value)
        }
      }

      override def readAttributes: Seq[String] = Seq(attribute)
    }
  }
}
