/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.tools.stats

import com.beust.jcommander.{Parameter, Parameters}
import org.locationtech.geomesa.cassandra.data.CassandraDataStore
import org.locationtech.geomesa.cassandra.tools.{BaseCassandraConnectionParams, CassandraDataStoreCommand}
import org.locationtech.geomesa.cassandra.tools.stats.CassandraStatsTopKCommand.CassandraStatsTopKParams
import org.locationtech.geomesa.tools.{CatalogParam, RequiredTypeNameParam}
import org.locationtech.geomesa.tools.stats.StatsTopKCommand
import org.locationtech.geomesa.tools.stats.StatsTopKCommand.StatsTopKParams

class CassandraStatsTopKCommand extends StatsTopKCommand[CassandraDataStore] with CassandraDataStoreCommand {
  override val params = new CassandraStatsTopKParams
}

object CassandraStatsTopKCommand {
  @Parameters(commandDescription = "Enumerate the most frequent values in a GeoMesa feature type")
  class CassandraStatsTopKParams extends StatsTopKParams
      with BaseCassandraConnectionParams with CatalogParam with RequiredTypeNameParam {
    // '-k' is used for the number of top values, so the key space only has the long form
    @Parameter(names = Array("--key-space"), description = "Cassandra key space (must already exist)", required = true)
    var keySpace: String = _
  }
}
