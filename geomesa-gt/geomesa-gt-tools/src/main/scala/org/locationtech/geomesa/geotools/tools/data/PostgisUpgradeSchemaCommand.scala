/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.geotools.tools.data

import com.beust.jcommander.{Parameter, Parameters}
import org.locationtech.geomesa.geotools.tools.GeoToolsDataStoreCommand
import org.locationtech.geomesa.geotools.tools.GeoToolsDataStoreCommand.GeoToolsDataStoreParams
import org.locationtech.geomesa.geotools.tools.data.PostgisUpgradeSchemaCommand.PostgisUpgradeSchemaParams
import org.locationtech.geomesa.gt.partition.postgis.PartitionedPostgisDataStore
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.FunctionVersion
import org.locationtech.geomesa.gt.partition.postgis.dialect.SchemaObjects
import org.locationtech.geomesa.tools.Command.CommandException
import org.locationtech.geomesa.tools.{Command, RequiredTypeNameParam}

class PostgisUpgradeSchemaCommand extends GeoToolsDataStoreCommand {

  override val params = new PostgisUpgradeSchemaParams()

  override val name: String = "partition-upgrade"

  override def execute(): Unit = withDataStore { case ds: PartitionedPostgisDataStore =>
    if (params.check) { check(ds) } else { upgrade(ds) }
  }

  private def check(ds: PartitionedPostgisDataStore): Unit = {
    val typeName = params.featureName
    val versions = ds.getFunctionVersions(typeName)
    logNewer(typeName, versions)
    if (versions.exists(isPending)) {
      Command.user.info(s"An upgrade would update the following for schema '$typeName':")
      logPending(versions)
      // note: this results in a distinct exit code, so that scripts can tell that an upgrade is required
      throw new CommandException(s"Schema '$typeName' is not up-to-date", PostgisUpgradeSchemaCommand.NotUpToDateExitCode)
    } else {
      Command.user.info(s"Schema '$typeName' is up-to-date - an upgrade would not change anything")
    }
  }

  private def upgrade(ds: PartitionedPostgisDataStore): Unit = {
    val typeName = params.featureName
    // note: the versions are checked again for each function as part of the upgrade, so this is just informational
    val versions = ds.getFunctionVersions(typeName)
    logNewer(typeName, versions)
    if (versions.exists(isPending)) {
      Command.user.info(s"Running upgrade on schema '$typeName':")
      logPending(versions)
    } else {
      Command.user.info(s"Running upgrade on schema '$typeName', which is already up-to-date")
    }
    ds.upgrade(ds.getSchema(typeName))
    Command.user.info("Upgrade complete")
  }

  // everything other than the functions is covered by a single version
  private def isSchemaObjects(version: FunctionVersion): Boolean = version.name == SchemaObjects.Name

  // note: functions that are newer are left as they are by an upgrade, but everything else is always re-created
  private def isPending(version: FunctionVersion): Boolean =
    !version.isCurrent && (!version.isNewer || isSchemaObjects(version))

  private def logPending(versions: Seq[FunctionVersion]): Unit = {
    versions.filter(isPending).foreach { v =>
      val installed = if (!v.exists) { "missing" } else { v.installed.fold("unknown version")(i => s"version $i") }
      Command.user.info(s"  ${v.name}: $installed -> version ${v.latest}")
      v.pending.foreach(c => Command.user.info(s"    ${c.version}: ${c.description}"))
    }
  }

  private def logNewer(typeName: String, versions: Seq[FunctionVersion]): Unit = {
    versions.find(v => isSchemaObjects(v) && v.isNewer).foreach { v =>
      Command.user.warn(
        s"The ${v.name} for schema '$typeName' were created or upgraded by a newer version of GeoMesa (version " +
            s"${v.installed.getOrElse(-1)}, current version ${v.latest}) - an upgrade will revert them")
    }
    val newer = versions.filter(v => v.isNewer && !isSchemaObjects(v))
    if (newer.nonEmpty) {
      Command.user.warn(
        s"The following functions for schema '$typeName' were created or upgraded by a newer version of " +
            "GeoMesa - an upgrade will not change them:")
      newer.foreach { v =>
        Command.user.warn(s"  ${v.name}: version ${v.installed.getOrElse(-1)} (current version ${v.latest})")
      }
    }
  }
}

object PostgisUpgradeSchemaCommand {

  // exit code used by `--check` when the schema is not up-to-date, to distinguish it from an error (which is 1)
  val NotUpToDateExitCode = 2

  @Parameters(commandDescription = "Update the GeoMesa partitioning functions to the latest version")
  class PostgisUpgradeSchemaParams extends GeoToolsDataStoreParams with RequiredTypeNameParam {
    @Parameter(
      names = Array("--check"),
      description = "Check if the schema is up-to-date, and show what an upgrade would change, without making any " +
          "changes - exits with a status of 2 if the schema is not up-to-date")
    var check: Boolean = false
  }
}
