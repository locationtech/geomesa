/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.parquet.io

import org.apache.parquet.io.{DelegatingSeekableInputStream, InputFile, SeekableInputStream}

/**
 * Parquet input file that wraps an iceberg input file
 *
 * @param original iceberg input file
 */
class IcebergInputFile(val original: org.apache.iceberg.io.InputFile) extends InputFile {

  override def getLength: Long = original.getLength

  override def newStream(): SeekableInputStream = {
    val stream = original.newStream()
    new DelegatingSeekableInputStream(stream) {
      override def getPos: Long = stream.getPos
      override def seek(newPos: Long): Unit = stream.seek(newPos)
    }
  }
}
