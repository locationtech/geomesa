/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.apache.commons.dbcp2.BasicDataSource
import org.geotools.api.data.DataAccessFactory.Param
import org.geotools.api.data.{DataStore, DataStoreFactorySpi}
import org.locationtech.geomesa.fs.staging.StagingWriter.WriterOptions
import org.locationtech.geomesa.utils.geotools.GeoMesaParam

import java.awt.RenderingHints
import java.util.Collections

/**
 * Factory for the staging data store
 */
class StagingDataStoreFactory extends DataStoreFactorySpi {

  import StagingDataStoreFactory._
  import StagingDataStoreParams._

  override def createDataStore(params: java.util.Map[String, _]): DataStore = {
    val dataSource = new BasicDataSource()
    dataSource.setDriverClassName("org.postgresql.Driver")
    dataSource.setUrl(s"jdbc:postgresql://${HostParam.lookup(params)}:${PortParam.lookup(params)}/${DatabaseParam.lookup(params)}")
    dataSource.setUsername(UserParam.lookup(params))
    PasswordParam.lookupOpt(params).foreach(dataSource.setPassword)
    dataSource.setMaxTotal(MaxConnectionsParam.lookup(params))
    // identifies our connections in pg_stat_activity
    dataSource.addConnectionProperty("ApplicationName", "geomesa-staging")
    // required for accessing the copy api
    dataSource.setAccessToUnderlyingConnectionAllowed(true)

    val options =
      WriterOptions(
        batchSize = BatchSizeParam.lookup(params),
        batchBytes = MaxBatchBytes,
        flushMillis = FlushIntervalParam.lookupOpt(params).filter(_.isFinite).map(_.toMillis).getOrElse(0L)
      )

    new StagingDataStore(dataSource, SchemaParam.lookup(params), options, ExportWorkMemParam.lookupOpt(params))
  }

  override def createNewDataStore(params: java.util.Map[String, _]): DataStore = createDataStore(params)

  override def getDisplayName: String = DisplayName

  override def getDescription: String = Description

  override def getParametersInfo: Array[Param] = ParameterInfo.toArray

  override def canProcess(params: java.util.Map[String, _]): Boolean = StagingDataStoreFactory.canProcess(params)

  override def isAvailable: Boolean = true

  override def getImplementationHints: java.util.Map[RenderingHints.Key, _] = Collections.emptyMap()
}

object StagingDataStoreFactory {

  import StagingDataStoreParams._

  val DisplayName = "PostgreSQL Staging (GeoMesa)"

  val Description = "Stages features in PostgreSQL, for export to the GeoMesa FileSystem data store"

  // a flush is forced if this much data is buffered, regardless of the batch size
  private val MaxBatchBytes = 64L * 1024 * 1024

  val ParameterInfo: Seq[GeoMesaParam[_ <: AnyRef]] =
    Seq(
      DbTypeParam,
      HostParam,
      PortParam,
      DatabaseParam,
      SchemaParam,
      UserParam,
      PasswordParam,
      MaxConnectionsParam,
      BatchSizeParam,
      FlushIntervalParam,
      ExportWorkMemParam
    )

  // note: we check the raw dbtype value, as looking up the param throws an exception if it's missing or
  // if it's for a different store, and this method gets invoked for every data store lookup
  def canProcess(params: java.util.Map[String, _]): Boolean =
    DbType == params.get(DbTypeParam.key) && DatabaseParam.exists(params) && UserParam.exists(params)
}
