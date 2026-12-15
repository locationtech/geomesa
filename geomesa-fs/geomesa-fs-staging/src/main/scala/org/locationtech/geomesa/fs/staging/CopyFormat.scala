/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.locationtech.geomesa.fs.staging.StagingConfig.SortType
import org.locationtech.geomesa.fs.staging.StagingConfig.SortType.SortType

import java.io.{ByteArrayOutputStream, DataInputStream, DataOutputStream, EOFException, IOException, InputStream}
import java.nio.charset.StandardCharsets
import java.util.Date

/**
 * Support for the postgres binary copy format, which is the fastest way to bulk load and unload data
 *
 * @see https://www.postgresql.org/docs/current/sql-copy.html#id-1.9.3.55.9.4
 */
object CopyFormat {

  private val Signature: Array[Byte] = Array[Byte]('P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xff.toByte, '\r', '\n', 0)

  // signature, followed by flags (int) and the header extension length (int)
  val Header: Array[Byte] = Signature ++ Array.fill[Byte](8)(0)

  // a tuple with a field count of -1
  val Trailer: Array[Byte] = Array[Byte](-1, -1)

  // postgres timestamps are microseconds since 2000-01-01
  private val PostgresEpochMillis = 946684800000L

  /**
   * Buffer for rows being written. The rows consist of feature id, sort value and serialized feature.
   *
   * @param sortType type of sort values
   */
  class RowBuffer(sortType: SortType) {

    private val bytes = new ExposedByteArrayOutputStream()
    private val out = new DataOutputStream(bytes)

    private var rows = 0

    /**
     * Add a row
     *
     * @param fid feature id
     * @param sort sort value, may be null
     * @param data serialized feature
     */
    def add(fid: String, sort: AnyRef, data: Array[Byte]): Unit = {
      out.writeShort(3) // number of fields
      val id = fid.getBytes(StandardCharsets.UTF_8)
      out.writeInt(id.length)
      out.write(id)
      if (sort == null) {
        out.writeInt(-1)
      } else {
        sortType match {
          case SortType.Text =>
            val value = sort.asInstanceOf[String].getBytes(StandardCharsets.UTF_8)
            out.writeInt(value.length)
            out.write(value)

          case SortType.Long =>
            out.writeInt(8)
            out.writeLong(sort.asInstanceOf[Number].longValue())

          case SortType.Double =>
            out.writeInt(8)
            out.writeDouble(sort.asInstanceOf[Number].doubleValue())

          case SortType.Timestamp =>
            out.writeInt(8)
            out.writeLong((sort.asInstanceOf[Date].getTime - PostgresEpochMillis) * 1000)

          case SortType.Bytes =>
            val value = sort.asInstanceOf[Array[Byte]]
            out.writeInt(value.length)
            out.write(value)
        }
      }
      out.writeInt(data.length)
      out.write(data)
      rows += 1
    }

    /**
     * Number of rows in the buffer
     */
    def count: Int = rows

    /**
     * Size of the buffer, in bytes
     */
    def size: Int = bytes.size()

    /**
     * The encoded rows - only the first `size` bytes are valid
     */
    def buffer: Array[Byte] = bytes.buffer
  }

  /**
   * Reads rows from a binary copy stream. The rows must consist of the feature id and serialized feature.
   *
   * @param in input stream
   */
  class RowReader(in: InputStream) {

    private val data = new DataInputStream(in)

    private var done = false

    readHeader()

    /**
     * Read the next row
     *
     * @return (feature id, serialized feature), or null if there are no more rows
     */
    def next(): (String, Array[Byte]) = {
      if (done) {
        return null
      }
      val fields = data.readShort()
      if (fields == -1) {
        done = true
        null
      } else if (fields != 2) {
        throw new IOException(s"Unexpected number of fields in row, expected 2 but got $fields")
      } else {
        val fid = readField()
        val bytes = readField()
        (if (fid == null) { null } else { new String(fid, StandardCharsets.UTF_8) }, bytes)
      }
    }

    private def readField(): Array[Byte] = {
      val length = data.readInt()
      if (length == -1) { null } else {
        val bytes = Array.ofDim[Byte](length)
        data.readFully(bytes)
        bytes
      }
    }

    private def readHeader(): Unit = {
      val signature = Array.ofDim[Byte](Signature.length)
      try { data.readFully(signature) } catch {
        case _: EOFException => throw new IOException("Unexpected end of copy stream")
      }
      if (!java.util.Arrays.equals(signature, Signature)) {
        throw new IOException("Invalid copy stream, expected binary format")
      }
      data.readInt() // flags
      val extension = data.readInt()
      if (extension > 0) {
        data.readFully(Array.ofDim[Byte](extension))
      }
    }
  }

  private class ExposedByteArrayOutputStream extends ByteArrayOutputStream(8192) {
    def buffer: Array[Byte] = buf
  }
}
