/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.utils

import org.apache.iceberg.expressions.{Expression, Expressions}
import org.apache.iceberg.{FileScanTask, Table, TableScan}
import org.geotools.api.filter.Filter
import org.locationtech.geomesa.fs.storage.core.Partition
import org.locationtech.geomesa.fs.storage.core.iceberg.{IcebergFilterConverter, SimpleFeatureIcebergSchema}
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionScheme
import org.locationtech.geomesa.utils.io.WithClose

/**
 * Fluent builder for scanning files from an iceberg table
 *
 * @param tableScan underlying scan
 */
class FileScan(protected val tableScan: TableScan) {

  import scala.collection.JavaConverters._

  /**
   * Return the selected files
   *
   * @return
   */
  def scan(): Seq[FileScanTask] = WithClose(tableScan.planFiles())(_.asScala.toList)
}

object FileScan {

  type FluentScan = FileScan with RetrieveMetadata[FilterScan[FileScan]] with FilterScan[RetrieveMetadata[FileScan]]

  /**
   * A step in the scan builder that allows for selecting metadata (e.g. column-level stats) to be retrieved
   */
  trait RetrieveMetadata[T <: FileScan] extends FileScan {
    protected def tableScan: TableScan
    protected def metadataStep(scan: TableScan): T

    /**
     * Include column stats in the returned files
     *
     * @return
     */
    def includeFileStats(): T = metadataStep(tableScan.includeColumnStats())
  }

  /**
   * A step in the scan builder that allows for filtering the returned files based on a CQL filter or partition
   */
  trait FilterScan[T <: FileScan] extends FileScan {

    protected def schema: SimpleFeatureIcebergSchema
    protected def schemes: Seq[PartitionScheme]
    protected def filterStep(scan: TableScan): T

    /**
     * Filter results based on CQL
     *
     * @param filter filter
     * @return
     */
    def forFilter(filter: Filter): FileScan =
      filterStep(tableScan.filter(IcebergFilterConverter(schema, schemes, filter).expression))

    /**
     * Filter results based on a partition
     *
     * @param partition partition
     * @return
     */
    def forPartition(partition: Partition): T =
      filterStep(FileScan.partitionFilter(schemes, partition).foldLeft(tableScan)(_.filter(_)))
  }

  /**
   * Gets a filter that covers a partition. Note that the filter may match files from other partitions.
   *
   * @param schemes partition schemes
   * @param partition partition
   * @return filter, if the table is partitioned
   */
  def partitionFilter(schemes: Seq[PartitionScheme], partition: Partition): Option[Expression] = {
    if (schemes.lengthCompare(partition.values.length) != 0) {
      // the partition doesn't correspond to the partition schemes, so it won't match any files
      Some(Expressions.alwaysFalse())
    } else {
      schemes.zip(partition.values).map { case (s, p) => s.getCoveringExpression(p) }.reduceOption(Expressions.and)
    }
  }

  /**
   * Create a new fluent file scan builder
   *
   * @param table table
   * @param schema table schema
   * @param schemes partition schemes
   * @return
   */
  def apply(table: Table, schema: SimpleFeatureIcebergSchema, schemes: Seq[PartitionScheme]): FluentScan =
    new InitialScan(table.newScan().caseSensitive(false), schema, schemes)

  // fluent class implementations to enforce scan building steps

  private class InitialScan(scan: TableScan, protected val schema: SimpleFeatureIcebergSchema, protected val schemes: Seq[PartitionScheme])
      extends FileScan(scan)
        with RetrieveMetadata[FilterScan[FileScan]]
        with FilterScan[RetrieveMetadata[FileScan]] {
    override protected def metadataStep(scan: TableScan): FilterableScan = new FilterableScan(scan, schema, schemes)
    override protected def filterStep(scan: TableScan): OptionalMetadataScan = new OptionalMetadataScan(scan)
  }

  private class FilterableScan(scan: TableScan, protected val schema: SimpleFeatureIcebergSchema, protected val schemes: Seq[PartitionScheme])
      extends FileScan(scan) with FilterScan[FileScan] {
    override protected def filterStep(scan: TableScan): FileScan = new FileScan(scan)
  }

  private class OptionalMetadataScan(scan: TableScan) extends FileScan(scan) with RetrieveMetadata[FileScan] {
    override protected def metadataStep(scan: TableScan): FileScan = new FileScan(scan)
  }
}
