/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.tools

import org.locationtech.geomesa.cassandra.data.{CassandraDataStore, CassandraDataStoreFactory}
import org.locationtech.geomesa.tools.{CatalogParam, DataStoreCommand}

trait CassandraDataStoreCommand extends DataStoreCommand[CassandraDataStore] {

  override def params: BaseCassandraConnectionParams with CatalogParam

  override def connection: Map[String, String] = Map(
    CassandraDataStoreFactory.Params.CatalogParam.getName          -> params.catalog,
    CassandraDataStoreFactory.Params.KeySpaceParam.getName         -> params.keySpace,
    CassandraDataStoreFactory.Params.ContactPointParam.getName     -> params.contactPoint,
    CassandraDataStoreFactory.Params.LocalDatacenterParam.getName  -> params.localDatacenter,
    CassandraDataStoreFactory.Params.UserNameParam.getName         -> params.user,
    CassandraDataStoreFactory.Params.PasswordParam.getName         -> params.password,
    CassandraDataStoreFactory.Params.QueryConsistencyParam.getName -> params.consistency
  )
}

object CassandraDataStoreCommand {
  trait CassandraDataStoreParams extends CassandraConnectionParams with CatalogParam
}
