/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.locationtech.geomesa.utils.geotools.GeoMesaParam

import scala.concurrent.duration.Duration

object StagingDataStoreParams {

  val DbType = "postgres-staging"

  val DbTypeParam =
    new GeoMesaParam[String](
      "dbtype",
      s"Type of data store, must be '$DbType'",
      optional = false,
      enumerations = Seq(DbType)
    )

  val HostParam =
    new GeoMesaParam[String](
      "host",
      "Database host",
      default = "localhost"
    )

  val PortParam =
    new GeoMesaParam[Integer](
      "port",
      "Database port",
      default = Int.box(5432)
    )

  val DatabaseParam =
    new GeoMesaParam[String](
      "database",
      "Database name",
      optional = false
    )

  val SchemaParam =
    new GeoMesaParam[String](
      "schema",
      "Database schema - must already exist",
      default = "public"
    )

  val UserParam =
    new GeoMesaParam[String](
      "user",
      "Database user",
      optional = false
    )

  val PasswordParam =
    new GeoMesaParam[String](
      "passwd",
      "Database password",
      password = true
    )

  val MaxConnectionsParam =
    new GeoMesaParam[Integer](
      "max connections",
      "Maximum number of open database connections",
      default = Int.box(10)
    )

  val BatchSizeParam =
    new GeoMesaParam[Integer](
      "staging.write.batch.size",
      "Number of features to buffer in a writer before they are flushed to the database",
      default = Int.box(10000)
    )

  val FlushIntervalParam =
    new GeoMesaParam[Duration](
      "staging.write.flush.interval",
      "Interval at which buffered features are flushed to the database, regardless of the batch size, " +
        "e.g. '1 second'. Use 'Inf' to disable",
      default = Duration("1 second")
    )

  val ExportWorkMemParam =
    new GeoMesaParam[String](
      "staging.export.work.mem",
      "Value for the PostgreSQL 'work_mem' setting used when sorting a partition for export, e.g. '1GB'. " +
        "If not specified, the database default is used"
    )
}

