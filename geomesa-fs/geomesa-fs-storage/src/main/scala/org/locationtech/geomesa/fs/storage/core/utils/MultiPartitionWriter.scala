/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.utils

import org.geotools.api.feature.simple.SimpleFeature
import org.locationtech.geomesa.fs.storage.core.FileSystemStorage.FileSystemWriter
import org.locationtech.geomesa.fs.storage.core.StorageTransaction.TableTransaction
import org.locationtech.geomesa.fs.storage.core.{FileSystemStorage, Partition}
import org.locationtech.geomesa.utils.geotools.RequiredAttributes

import java.util.concurrent.atomic.AtomicBoolean

/**
 * Multi partition writer
 *
 * @param storage storage instance
 * @param transaction transaction that files will be added to
 * @param maxOpenPartitions max open partition writers
 */
class MultiPartitionWriter(storage: FileSystemStorage, transaction: TableTransaction, maxOpenPartitions: Int)
    extends MultiPartitionAction[FileSystemWriter, Partition](storage, maxOpenPartitions) with FileSystemWriter {

  private val closed = new AtomicBoolean(false)

  transaction.opened()

  private val required = new RequiredAttributes(storage.sft)

  override def write(feature: SimpleFeature): Unit = {
    // check this up front, as the partition can't be determined for an attribute that is null
    required.validate(feature)
    apply(feature)
  }

  override def size: Long = throw new UnsupportedOperationException("MultiPartitionWriter creates multiple files")

  override def close(): Unit = {
    if (closed.compareAndSet(false, true)) {
      try { super.close() } finally {
        transaction.closed()
      }
    }
  }

  override protected def apply(writer: FileSystemWriter, feature: SimpleFeature): Unit = writer.write(feature)
  override protected def createAction(partition: Partition): FileSystemWriter = storage.getWriter(partition, transaction)
  override protected def grouping(feature: SimpleFeature): Partition = Partition(storage.schemes.map(_.getPartition(feature)))
}
