/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.tools

import org.locationtech.geomesa.cassandra.tools.commands._
import org.locationtech.geomesa.cassandra.tools.export.{CassandraExportCommand, CassandraPlaybackCommand}
import org.locationtech.geomesa.tools.{Command, Runner}

object CassandraRunner extends Runner {

  override val name: String = "geomesa-cassandra"

  override protected def commands: Seq[Command] = {
    super.commands ++ Seq(
      new CassandraGetTypeNamesCommand,
      new CassandraDescribeSchemaCommand,
      new CassandraGetSftConfigCommand,
      new CassandraCreateSchemaCommand,
      new CassandraRemoveSchemaCommand,
      new CassandraDeleteFeaturesCommand,
      new CassandraIngestCommand,
      new CassandraExportCommand,
      new CassandraPlaybackCommand,
      new CassandraExplainCommand,
      new CassandraUpdateSchemaCommand,
      new stats.CassandraStatsAnalyzeCommand,
      new stats.CassandraStatsBoundsCommand,
      new stats.CassandraStatsCountCommand,
      new stats.CassandraStatsTopKCommand,
      new stats.CassandraStatsHistogramCommand
    )
  }
}
