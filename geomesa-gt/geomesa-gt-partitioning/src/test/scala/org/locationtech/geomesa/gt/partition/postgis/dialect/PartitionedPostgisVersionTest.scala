/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis.dialect

import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.VisCol
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.specs2.mock.Mockito
import org.specs2.mutable.SpecificationWithJUnit

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Connection
import scala.collection.mutable.ArrayBuffer

class PartitionedPostgisVersionTest extends SpecificationWithJUnit with Mockito {

  // hash of the sql that is generated for each versioned function, for our sample feature types, along with the
  // version that it was generated for
  //
  // if a hash changes, then the function that is stored in the database has changed. verify whether existing
  // schemas should be upgraded in order to pick up the change, and if so bump the version of the function by
  // adding an entry describing the change to its `changelog`. either way, update the hash (and version) here
  private val Versions: Map[String, (Int, String)] = Map(
    "AnalyzePartitions"          -> (1, "087f02e5e182d22dc8021847ced5fc6f0296a9df27ac650331f2cab2ab24b8bb"),
    "CleanAgedOffPartitions"     -> (1, "73032ccc77fc1b29deb9ef862bf8c350fc475a3cff845ab0c9afd04577fc4049"),
    "CleanWriteAheadMigrations"  -> (1, "988aed4751019353bcf07fbe3e9a19c3ffff403e56ce9fd2b876160a0210b788"),
    "CleanWriteAheadRetirements" -> (2, "bf892cbe6f575a742a8983555f1cd43c32cf631b06d1347b5507aa04afb52bfd"),
    "CompactPartitions"          -> (1, "a2dd3be71c5bbcb260275b7f30e59e1d9192b2209c65d5346f23ffb34158a353"),
    "DeleteTrigger"              -> (1, "6e52bf7301057e2d08662d4a068fc7070d6750da59a2ab0365c0b3816519a8a2"),
    "DropAgedOffPartitions"      -> (1, "684d52218a4516370b3685e5658c3b10b9286eaabfb7fe51124b03f4ce70ac26"),
    "InsertTrigger"              -> (1, "74f6b605988edabc1ef521e3324571a70489cd8c02036ed161013bf8ddde4190"),
    "LogCleaner"                 -> (1, "83f1049ed430f4be1020ea3b5925700ae48b15d92cde86e27af9c86b243bcaf0"),
    "MergeWriteAheadPartitions"  -> (2, "6f8fa7464d55a4102195b326332969f81dfeb5830cce1e78bd9274b4e3c23690"),
    "PartitionMaintenance"       -> (1, "1b940c8bc31516329beb1a1c6e5bc6a5d1747254ece4c7170336198ff22749a4"),
    "PartitionWriteAheadLog"     -> (2, "0a68239a4b8ae9d57966aee98d5d3534fa0b21d1f56aafb6e8d88caa63120ad7"),
    "RetirePreviousGeneration"   -> (1, "3646f358d8fe88f7e20cbc7b0ca6b99b1215f69c8c7ea1082441785f7c0ba6c7"),
    "RollWriteAheadLog"          -> (1, "e7b826c15cb471969553f4d8844585af3689e0393c9c68f608d4233e369409ad"),
    "TruncateToPartition"        -> (1, "e9d087a4285fe5de55ab3883fcd13c7bbc7339f8b4d2a644e2fdd8f41eea70ff"),
    "TruncateToTenMinutes"       -> (1, "e212261bad4ff077d6646afc89e16345446aaf0165a61c2082824d52b37909e8"),
    "UpdateTrigger"              -> (1, "3252dd55a5b2957fc89005c6e3bd4ae118780a8f4633755531d9e8d9b26bb115"),
    "WriteAheadTrigger"          -> (1, "87c96e0d5b193108b198b6f0380c030bfb6a603937ebd2d2ed408175e6592b7c"),
  )

  // version and hash of the rest of the sql that is generated for our sample feature types (tables, views,
  // triggers, cron schedules, etc), which is covered by a single version
  //
  // if the hash changes, verify whether existing schemas need to pick up the change, and if so bump the version
  // by adding an entry describing the change to `SchemaObjects.changelog`. either way, update the hash (and
  // version) here
  private val SchemaObjectsVersion: (Int, String) =
    (1, "e22eba27553a3212d73e4022f5dcc291ef697cb1dce15902fa7b253e6199bb1d")

  // feature types that cover the different branches in the generated sql
  private val specs = Seq(
    "points"   -> "name:String:index=true,props:String:json=true:index=true,tags:List[String],dtg:Date,*geom:Point:srid=4326",
    "polygons" -> "name:String,dtg:Date,geom:Point:srid=4326,*area:Polygon:srid=4326",
    "vis"      -> s"name:String,dtg:Date,*geom:Point:srid=4326,$VisCol:String;pg.partitions.dtg-index.covering=true",
    "nogeom"   -> "name:String,dtg:Date",
    "config"   -> ("name:String,dtg:Date,*geom:Point:srid=4326;pg.partitions.interval.hours=2,pg.partitions.max=10," +
        "pg.partitions.cron.minute=3,pg.partitions.pages-per-range=64,pg.wal.enabled=false," +
        "pg.partitions.toast-tuple-target=256,pg.partitions.wa.toast-tuple-target=4096,pg.partitions.wa.sort=false," +
        "pg.partitions.merge.distinct=false,pg.partitions.tablespace.wa=wa,pg.partitions.tablespace.wa-partitions=wap," +
        "pg.partitions.tablespace.main=main"),
    "an_extra_long_type_name_that_requires_an_alias" -> "name:String,dtg:Date,*geom:Point:srid=4326;pg.ident.alias=alias_0001",
  )

  private def info(typeName: String, spec: String): TypeInfo =
    TypeInfo("public", SimpleFeatureTypes.createType(typeName, spec))

  private lazy val infos: Seq[TypeInfo] =
    specs.map { case (name, spec) => info(name, spec) } ++ Seq(
      // a feature type that has had attributes added to it
      info("generation_0001", "name:String,age:Int,dtg:Date,*geom:Point:srid=4326;pg.type.name=generation")
        .copy(previous = Some(info("generation", "name:String,dtg:Date,*geom:Point:srid=4326")))
    )

  private def label(command: Sql): String = command.getClass.getSimpleName.stripSuffix("$")

  /**
   * Gets all the sql that would be executed when creating our sample feature types, grouped by the
   * command that generates it
   *
   * @return
   */
  private def generatedSql(): Seq[(Sql, Seq[String])] = {
    PartitionedPostgisDialect.Commands.map { command =>
      val capture = new SqlCapture()
      infos.foreach(command.create(_)(capture))
      command -> capture.sql.toSeq
    }
  }

  /**
   * Gets the hash of the sql for each versioned function, and the hash for everything else
   *
   * @return
   */
  private def hashes(): (Map[String, String], String) = {
    val (versioned, unversioned) = generatedSql().partition(_._1.isInstanceOf[SqlVersioned])
    (versioned.map { case (command, sql) => label(command) -> hash(sql) }.toMap, hash(unversioned.flatMap(_._2)))
  }

  private def hash(sql: Seq[String]): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    sql.foreach { s =>
      digest.update(s.getBytes(StandardCharsets.UTF_8))
      digest.update(0.toByte)
    }
    digest.digest().map(b => f"$b%02x").mkString
  }

  "PartitionedPostgisDialect" should {

    "flag changes to the generated sql, in case a version needs to be bumped" in {
      val sql = generatedSql()
      // sanity checks that we're capturing everything
      sql.flatMap(_._2).count(_.contains("CREATE OR REPLACE PROCEDURE")) must beGreaterThan(specs.length * 10)
      PartitionedPostgisDialect.Versioned must haveLength(18)
      PartitionedPostgisDialect.Versioned.map(label).distinct must haveLength(18)

      val (versioned, unversioned) = hashes()
      val actual = PartitionedPostgisDialect.Versioned.map(f => label(f) -> (f.version, versioned(label(f)))).toMap
      val changed = (actual.keySet ++ Versions.keySet).toSeq.sorted.filter(k => actual.get(k) != Versions.get(k))
      def entry(label: String, values: Map[String, (Int, String)]): String =
        values.get(label).fold(s"(none) $label") { case (v, h) => s""""$label" -> ($v, "$h"),""" }
      if (changed.nonEmpty) {
        ko(
          s"""The sql generated for the following functions has changed, and/or their versions have been bumped:
             |
             |  ${changed.mkString(", ")}
             |
             |For each function, verify whether the version needs to be bumped, i.e. whether existing schemas should
             |be upgraded in order to pick up the change. If so, add an entry describing the change to the `changelog`
             |for the function. Either way, update `Versions` in this test with the new values:
             |
             |  ${changed.map(entry(_, actual)).mkString("\n  ")}
             |
             |Previous values:
             |
             |  ${changed.map(entry(_, Versions)).mkString("\n  ")}
             |""".stripMargin)
      } else if ((SchemaObjects.version, unversioned) != SchemaObjectsVersion) {
        ko(
          s"""The sql generated for partitioned feature types has changed, outside of the functions and procedures
             |that are versioned individually, and/or the version has been bumped.
             |
             |Verify whether the version needs to be bumped, i.e. whether existing schemas should be upgraded in
             |order to pick up the change. If so, add an entry describing the change to `SchemaObjects.changelog`.
             |Either way, update this test with the new values:
             |
             |  private val SchemaObjectsVersion: (Int, String) =
             |    (${SchemaObjects.version}, "$unversioned")
             |
             |Previous values:
             |
             |  private val SchemaObjectsVersion: (Int, String) =
             |    (${SchemaObjectsVersion._1}, "${SchemaObjectsVersion._2}")
             |""".stripMargin)
      } else {
        ok
      }
    }

    "generate the same sql each time" in {
      hashes() mustEqual hashes()
    }

    "have a valid changelog for each function" in {
      foreach(PartitionedPostgisDialect.Versioned) { function =>
        val changelog = function.changelog
        changelog must not(beEmpty)
        // versions are sequential, starting at 1
        changelog.map(_.version) mustEqual Seq.range(1, changelog.length + 1)
        foreach(changelog)(_.description.trim must not(beEmpty))
        function.version mustEqual changelog.last.version
      }
    }

    "include the version in the source of each function" in {
      foreach(generatedSql().collect { case (f: SqlVersioned, sql) => f -> sql }) { case (function, sql) =>
        val statements = sql.filter(s => s.startsWith("CREATE OR REPLACE FUNCTION") || s.startsWith("CREATE OR REPLACE PROCEDURE"))
        // note: the procedure to retire the previous generation is only created if there is a previous generation
        statements must haveLength(if (function.optional) { 1 } else { infos.length })
        foreach(statements) { statement =>
          SqlVersioned.version(statement) must beSome(function.version)
          // the version is on the first line of the body, ahead of any other functions embedded in the source
          statement.linesIterator.dropWhile(!_.trim.startsWith("$")).drop(1).next().trim mustEqual
              SqlVersioned.comment(function.version)
        }
      }
    }

    "use distinct names for each function" in {
      foreach(infos) { info =>
        val names = PartitionedPostgisDialect.Versioned.map(_.name(info).raw)
        names.distinct must haveLength(names.length)
      }
    }

    "read the version from the source of a function" in {
      SqlVersioned.version(s"BEGIN\n  ${SqlVersioned.comment(3)}\n  NULL;\nEND;") must beSome(3)
      SqlVersioned.version(s"${SqlVersioned.comment(12)}  \r\nSELECT 1;") must beSome(12)
      // the first version is used, if a function contains the source of other functions
      SqlVersioned.version(s"\n${SqlVersioned.comment(2)}\nEXECUTE '\n${SqlVersioned.comment(5)}\n';") must beSome(2)
      SqlVersioned.version("BEGIN\n  NULL;\nEND;") must beNone
      SqlVersioned.version("") must beNone
      SqlVersioned.version(s"SELECT '${SqlVersioned.comment(1)}';") must beNone
      SqlVersioned.version("-- geomesa-version: 1.0") must beNone
      SqlVersioned.version("-- geomesa-version: foo") must beNone
    }

    "list the changes since an installed version" in {
      foreach(PartitionedPostgisDialect.Versioned) { function =>
        val changelog = function.changelog
        val current = function.version
        // if the installed version isn't known, we get everything
        function.changes(None) mustEqual changelog
        function.changes(Some(0)) mustEqual changelog
        function.changes(Some(current)) must beEmpty
        // a newer version than ours
        function.changes(Some(current + 1)) must beEmpty
        foreach(changelog) { change =>
          function.changes(Some(change.version - 1)).headOption must beSome(change)
          function.changes(Some(change.version)) mustEqual changelog.drop(change.version)
        }
        function.changes(Some(current - 1)) mustEqual Seq(VersionChange(current, changelog.last.description))
      }
    }
  }

  /**
   * Records sql statements instead of executing them
   */
  // note: creating a function checks the installed version, so we use deep stubs to return an empty result set
  class SqlCapture extends ExecutionContext(org.mockito.Mockito.mock(classOf[Connection], org.mockito.Mockito.RETURNS_DEEP_STUBS)) {
    val sql: ArrayBuffer[String] = ArrayBuffer.empty
    override def execute(sql: String): Unit = this.sql += sql
    override def execute(sql: String, args: Seq[Any]): Unit = this.sql += s"$sql, ${args.mkString(", ")}"
    override def executeUpdate(sql: String, args: Seq[Any]): Unit = this.sql += s"$sql, ${args.mkString(", ")}"
  }
}
