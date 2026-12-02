/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.tools

import org.junit.runner.RunWith
import org.locationtech.geomesa.cassandra.data.CassandraDataStoreFactory.Params
import org.locationtech.geomesa.cassandra.tools.stats._
import org.locationtech.geomesa.tools.Command
import org.locationtech.geomesa.tools.stats.StatsAnalyzeCommand.StatsAnalyzeParams
import org.locationtech.geomesa.tools.stats.StatsParams
import org.locationtech.geomesa.tools.stats.StatsTopKCommand.StatsTopKParams
import org.specs2.matcher.MatchResult
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

@RunWith(classOf[JUnitRunner])
class CassandraRunnerTest extends Specification {

  private def args(keySpace: String): Seq[String] =
    Seq("-P", "localhost:9042", "--local-datacenter", "datacenter1", keySpace, "geomesa", "-c", "test", "-f", "points",
      "--no-cache", "-q", "name = 'a'")

  private def verify(command: Command, name: String): MatchResult[Any] = {
    command.name mustEqual name
    val params = command.params.asInstanceOf[StatsParams]
    params.featureName mustEqual "points"
    params.exact must beTrue
    params.cqlFilter must not(beNull)
    val connection = command.asInstanceOf[CassandraDataStoreCommand].connection
    connection.get(Params.KeySpaceParam.getName) must beSome("geomesa")
    connection.get(Params.CatalogParam.getName) must beSome("test")
  }

  "CassandraRunner" should {
    "parse the stats commands" in {
      val commands = Seq(
        "stats-bounds"    -> classOf[CassandraStatsBoundsCommand],
        "stats-count"     -> classOf[CassandraStatsCountCommand],
        "stats-histogram" -> classOf[CassandraStatsHistogramCommand]
      )
      foreach(commands) { case (name, clas) =>
        val command = CassandraRunner.parseCommand((name +: args("-k")).toArray)
        command.getClass mustEqual clas
        verify(command, name)
      }
    }
    "parse the stats analyze command" in {
      val args = Seq("stats-analyze", "-P", "localhost:9042", "--local-datacenter", "datacenter1", "-k", "geomesa",
        "-c", "test", "-f", "points")
      val command = CassandraRunner.parseCommand(args.toArray)
      command must beAnInstanceOf[CassandraStatsAnalyzeCommand]
      command.params.asInstanceOf[StatsAnalyzeParams].featureName mustEqual "points"
      val connection = command.asInstanceOf[CassandraDataStoreCommand].connection
      connection.get(Params.KeySpaceParam.getName) must beSome("geomesa")
      connection.get(Params.CatalogParam.getName) must beSome("test")
    }
    "parse the top-k stats command, where '-k' is the number of values" in {
      val command = CassandraRunner.parseCommand(("stats-top-k" +: (args("--key-space") ++ Seq("-k", "5"))).toArray)
      command must beAnInstanceOf[CassandraStatsTopKCommand]
      verify(command, "stats-top-k")
      command.params.asInstanceOf[StatsTopKParams].k mustEqual 5
    }
  }
}
