/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis

import org.apache.commons.codec.digest.MurmurHash3
import org.geotools.api.data._
import org.geotools.data._
import org.geotools.feature.NameImpl
import org.geotools.jdbc.JDBCDataStore
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.{FunctionVersion, SftUserData}
import org.locationtech.geomesa.gt.partition.postgis.dialect._
import org.locationtech.geomesa.gt.partition.postgis.dialect.procedures._
import org.locationtech.geomesa.gt.partition.postgis.dialect.tables.{PartitionTablespacesTable, PrimaryKeyTable, SequenceTable, UserDataTable}
import org.locationtech.geomesa.security.SecurityUtils
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.concurrent.CachedThreadPool
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose
import org.specs2.matcher.MatchResult

import java.nio.charset.StandardCharsets
import java.util.concurrent._
import scala.collection.mutable.ArrayBuffer
import scala.util.Try

class PartitionedPostgisDataStoreDdlTest extends TestWithSharedPostgisContainer {

  import scala.collection.JavaConverters._

  "PartitionedPostgisDataStore" should {

    "fail with a useful error message if type name is too long" in {
      WithClose(datastore()) { ds =>
        // This sft name exceeds 63 characters, so it should fail
        val typeName = "abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz"
        ds.createSchema(SimpleFeatureTypes.createType(typeName, spec)) must throwAn[java.io.IOException].like {
          case e => e.getCause.getMessage mustEqual "Can't create schema: type name exceeds max supported Postgres identifier length of 63"
        }
      }
    }

    "serialize concurrent schema creation" in {
      WithClose(datastore()) { ds =>
        val sft = this.sft("concurrent-schema-create")
        val lockId = {
          val bytes = s"$schema.${sft.getTypeName}".getBytes(StandardCharsets.UTF_8)
          MurmurHash3.hash128x64(bytes, 0, bytes.length, 0).head
        }
        WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
          WithClose(cx.createStatement())(_.execute(s"SELECT pg_advisory_lock($lockId)"))
          var future: Future[_] = null
          try {
            future = CachedThreadPool.submit(() => WithClose(datastore())(_.createSchema(sft)) )
            var waiting = false
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
            while (!waiting && System.nanoTime() < deadline) {
              WithClose(cx.prepareStatement(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype = 'advisory' AND classid::int = ? " +
                    "AND objid::int = ? AND NOT granted)")) { st =>
                st.setInt(1, (lockId >>> 32).toInt) // the lock id gets split into two ints in the pg_locks table
                st.setInt(2, lockId.toInt)
                WithClose(st.executeQuery()) { rs =>
                  rs.next()
                  waiting = rs.getBoolean(1)
                }
              }
              if (!waiting) {
                Thread.sleep(10)
              }
            }
            waiting must beTrue
            future.isDone must beFalse
          } finally {
            WithClose(cx.createStatement())(_.execute(s"SELECT pg_advisory_unlock($lockId)"))
          }
          future.get(10, TimeUnit.SECONDS)
          future.isDone must beTrue
        }
        ds.getTypeNames.toSeq must contain(sft.getTypeName)
      }
    }

    "create schemas without blocking on readers of the user data table" in {
      WithClose(datastore()) { ds =>
        // ensures that the user data table exists
        testSchema(ds, "userdata-lock-existing") { _ =>
          val sft = this.sft("userdata-lock-create")
          try {
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              // simulates a long-running partition maintenance call, which reads from the user data table
              cx.setAutoCommit(false)
              var future: Future[_] = null
              try {
                WithClose(cx.createStatement()) { st =>
                  st.execute(s"""LOCK TABLE "$schema".${UserDataTable.Name.quoted} IN ACCESS SHARE MODE""")
                }
                future = CachedThreadPool.submit(() => WithClose(datastore())(_.createSchema(sft)))
                future.get(30, TimeUnit.SECONDS) must not(throwA[TimeoutException])
              } finally {
                cx.rollback()
                cx.setAutoCommit(true)
                // if the create was blocked, wait for it to finish so that it doesn't run concurrently with our cleanup
                if (future != null) {
                  Try(future.get(30, TimeUnit.SECONDS))
                }
              }
            }
            ds.getTypeNames.toSeq must contain(sft.getTypeName)
          } finally {
            Try(ds.removeSchema(sft.getTypeName))
          }
        }
      }
    }

    "migrate user data tables that don't have a mutable column" in {
      val schema = "userdata_migrate" // use a separate schema so that we don't interfere with other tests
      val info = TypeInfo(schema, this.sft("userdata-migrate"))
      WithClose(datastore()) { ds =>
        WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
          def columns(): Seq[String] = {
            WithClose(cx.getMetaData.getColumns(null, schema, UserDataTable.Name.raw, null)) { rs =>
              Iterator.continually(rs).takeWhile(_.next()).map(_.getString("COLUMN_NAME")).toList
            }
          }
          WithClose(cx.createStatement())(_.execute(s"""CREATE SCHEMA "$schema""""))
          try {
            implicit val ex: ExecutionContext = new ExecutionContext(cx)
            try {
              UserDataTable.create(info)
              columns() must contain("mutable")
              ex.execute(s"""ALTER TABLE "$schema".${UserDataTable.Name.quoted} DROP COLUMN mutable""")
              columns() must not(contain("mutable"))
              UserDataTable.create(info)
              columns() must contain("mutable")
              UserDataTable.read(cx, schema, info.typeName) must
                  havePair(SftUserData.IntervalHours.key -> String.valueOf(hours))
            } finally {
              ex.close()
            }
          } finally {
            WithClose(cx.createStatement())(_.execute(s"""DROP SCHEMA "$schema" CASCADE"""))
          }
        }
      }
    }

    "re-create functions" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "recreate") { sft =>
          val features = writeFeatures(ds, sft)

          // verify data comes back
          WithClose(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)) { reader =>
            val result = CloseableIterator(reader).toList
            result.sortBy(_.getID).map(compFromDb) mustEqual features.map(compWithFid(_, sft))
          }

          val typeInfo = TypeInfo(this.schema, sft)

          // replace the age-off function so that we can verify it gets updated later
          val oldAgeOff = DropAgedOffPartitions.name(typeInfo)
          val body =
            s"""    BEGIN
               |      SELECT value::int FROM ${typeInfo.schema.quoted}.${UserDataTable.Name.quoted};
               |    END;""".stripMargin
          val sql =
            s"""CREATE OR REPLACE PROCEDURE ${oldAgeOff.quoted}(cur_time timestamp without time zone) LANGUAGE plpgsql AS
               |  $$BODY$$
               |$body
               |  $$BODY$$;
               |""".stripMargin

          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareStatement(sql))(_.executeUpdate())
            WithClose(cx.prepareStatement(s"SELECT prosrc FROM pg_proc WHERE proname = ${oldAgeOff.asLiteral};")) { st =>
              WithClose(st.executeQuery()) { rs =>
                rs.next() must beTrue
                rs.getString(1).trim mustEqual body.trim
              }
            }
            // now drop the main view
            WithClose(cx.prepareStatement(s"""DROP VIEW "${sft.getTypeName}""""))(_.executeUpdate())
          }

          // verify the feature type no longer returns
          ds.getTypeNames.toSeq must not(contain(sft.getTypeName))
          // re-create the schema, adding some extra user data
          sft.getUserData.put("pg.partitions.max", "2")
          // we have to get a new data store so that it doesn't use the cached entry...
          WithClose(datastore()) { ds =>
            ds.createSchema(sft)
            val schema = Try(ds.getSchema(sft.getTypeName)).getOrElse(null)
            schema must not(beNull)
            schema.getUserData.asScala must containAllOf(sft.getUserData.asScala.toSeq)

            // verify data still comes back
            WithClose(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)) { reader =>
              val result = CloseableIterator(reader).toList
              result.sortBy(_.getID).map(compFromDb) mustEqual features.map(compWithFid(_, sft))
            }
          }

          // verify that the age-off function was re-created
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareStatement(s"SELECT prosrc FROM pg_proc WHERE proname = ${oldAgeOff.asLiteral};")) { st =>
              WithClose(st.executeQuery()) { rs =>
                rs.next() must beTrue
                rs.getString(1).trim must not(beEqualTo(body.trim))
              }
            }
          }
        }
      }
    }

    "track the versions of the installed functions and procedures" in {
      WithClose(datastore()) { ds =>
        val sft = this.sft("installed-version")
        val typeName = sft.getTypeName
        val info = TypeInfo(this.schema, sft)
        // note: there isn't a previous generation, so we don't have the (optional) procedure to retire it
        val latest = PartitionedPostgisDialect.Versioned.filterNot(_.optional).map(f => f.name(info).raw -> f.version).toMap
        latest must haveSize(PartitionedPostgisDialect.Versioned.length - 1)
        val maintenance = PartitionMaintenance.name(info).raw
        val rollWal = RollWriteAheadLog.name(info).raw

        // the installed versions, for functions that have one
        // note: the version for everything other than the functions is checked separately
        def functions(ds: PartitionedPostgisDataStore): Seq[FunctionVersion] =
          ds.getFunctionVersions(typeName).filter(_.name != SchemaObjects.Name)
        def installed(ds: PartitionedPostgisDataStore): Map[String, Int] =
          functions(ds).flatMap(v => v.installed.map(v.name -> _)).toMap
        def pending(ds: PartitionedPostgisDataStore): Map[String, Seq[VersionChange]] =
          ds.getFunctionVersions(typeName).collect { case v if v.pending.nonEmpty => v.name -> v.pending }.toMap
        def schemaObjects(ds: PartitionedPostgisDataStore): FunctionVersion =
          ds.getFunctionVersions(typeName).last
        def setSchemaVersion(version: Option[Int]): Unit = {
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val table = s""""${this.schema}"."${UserDataTable.Name.raw}""""
            val key = SftUserData.SchemaVersion.key
            val sql = version match {
              case None => s"DELETE FROM $table WHERE type_name = '$typeName' AND key = '$key';"
              case Some(v) => s"UPDATE $table SET value = '$v' WHERE type_name = '$typeName' AND key = '$key';"
            }
            WithClose(cx.createStatement())(_.executeUpdate(sql)) mustEqual 1
          }
        }

        ds.getFunctionVersions(typeName) must throwAn[java.io.IOException]

        ds.createSchema(sft)
        try {
          val versions = ds.getFunctionVersions(typeName)
          versions.map(_.name) mustEqual latest.keys.toSeq.sorted :+ SchemaObjects.Name
          foreach(versions) { v =>
            v.exists must beTrue
            v.installed must beSome(v.latest)
            v.pending must beEmpty
            v.isCurrent must beTrue
            v.isNewer must beFalse
          }
          installed(ds) mustEqual latest
          // the functions that are shared between feature types are included
          installed(ds).keys must containAllOf(Seq("truncate_to_partition", "truncate_to_ten_minutes", "cron_log_cleaner"))

          // functions that were created before we tracked versions
          setFunctionVersion(ds, maintenance, None)
          setFunctionVersion(ds, rollWal, None)
          installed(ds) mustEqual latest - maintenance - rollWal
          pending(ds) mustEqual Map(maintenance -> PartitionMaintenance.changelog, rollWal -> RollWriteAheadLog.changelog)
          functions(ds).filterNot(_.isCurrent).map(v => (v.name, v.exists, v.installed)) must
              containTheSameElementsAs(Seq((maintenance, true, None), (rollWal, true, None)))
          // a different data store instance, without anything cached
          WithClose(datastore()) { ds2 =>
            installed(ds2) mustEqual latest - maintenance - rollWal
          }
          ds.upgrade(sft)
          installed(ds) mustEqual latest
          pending(ds) must beEmpty

          // a function that was created with an older version
          setFunctionVersion(ds, maintenance, Some(0))
          installed(ds) mustEqual latest + (maintenance -> 0)
          pending(ds) mustEqual Map(maintenance -> PartitionMaintenance.changelog)
          ds.upgrade(ds.getSchema(typeName))
          installed(ds) mustEqual latest
          pending(ds) must beEmpty

          // a function that has been dropped is distinguished from one that doesn't have a version
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.createStatement())(_.execute(s"""DROP PROCEDURE "${this.schema}"."$rollWal";"""))
          }
          ds.getFunctionVersions(typeName).filterNot(_.isCurrent).map(v => (v.name, v.exists, v.installed)) mustEqual
              Seq((rollWal, false, None))
          pending(ds) mustEqual Map(rollWal -> RollWriteAheadLog.changelog)
          ds.upgrade(ds.getSchema(typeName))
          installed(ds) mustEqual latest
          ds.getFunctionVersions(typeName).map(_.exists) must not(contain(false))

          // the version for everything other than the functions is tracked in the user data
          schemaObjects(ds) mustEqual FunctionVersion(SchemaObjects.Name, exists = true, Some(SchemaObjects.version), SchemaObjects.version, Seq.empty)
          // a schema that was created before we tracked versions
          setSchemaVersion(None)
          schemaObjects(ds).installed must beNone
          schemaObjects(ds).isCurrent must beFalse
          pending(ds) mustEqual Map(SchemaObjects.Name -> SchemaObjects.changelog)
          ds.upgrade(ds.getSchema(typeName))
          schemaObjects(ds).isCurrent must beTrue
          // everything other than the functions is always re-created, even if it's newer
          setSchemaVersion(Some(SchemaObjects.version + 1))
          schemaObjects(ds).isNewer must beTrue
          ds.upgrade(ds.getSchema(typeName))
          schemaObjects(ds).isCurrent must beTrue
          // the version is internal, so it can't be set by a user
          val spoofed = ds.getSchema(typeName)
          spoofed.getUserData.put(SftUserData.SchemaVersion.key, "100")
          ds.upgrade(spoofed)
          schemaObjects(ds).isCurrent must beTrue

          // a function that was created with a newer version is not replaced
          val newer = latest + (maintenance -> (PartitionMaintenance.version + 1))
          setFunctionVersion(ds, maintenance, newer.get(maintenance))
          installed(ds) mustEqual newer
          pending(ds) must beEmpty
          ds.getFunctionVersions(typeName).filter(_.isNewer).map(_.name) mustEqual Seq(maintenance)
          ds.upgrade(ds.getSchema(typeName))
          installed(ds) mustEqual newer
          // changing the configuration doesn't replace it, either
          val config = ds.getSchema(typeName)
          config.getUserData.put(SftUserData.MaxPartitions.key, "10")
          ds.updateSchema(typeName, config)
          installed(ds) mustEqual newer
        } finally {
          ds.removeSchema(typeName)
        }
        ds.getFunctionVersions(typeName) must throwAn[java.io.IOException]
      }
    }

    "clear removed schemas from the jdbc store's cache" in {
      // note: this validates the reflective call that's used to clear feature types from the jdbc store, which only
      // logs a warning if it fails - if this test fails after upgrading geotools, then the reflective call in
      // PartitionedPostgisDataStore.evict needs to be updated
      WithClose(datastore()) { ds =>
        val sft = this.sft("evict-cached")
        val jdbc = ds.unwrap(classOf[JDBCDataStore])
        jdbc must not(beNull)
        val name = new NameImpl(jdbc.getNamespaceURI, sft.getTypeName)
        ds.createSchema(sft)
        try {
          ds.getSchema(sft.getTypeName) must not(beNull)
          jdbc.getEntry(name) must not(beNull)
        } finally {
          ds.removeSchema(sft.getTypeName)
        }
        jdbc.getEntry(name) must beNull
        // the jdbc store won't re-create a feature type that it still has cached
        ds.createSchema(sft)
        try {
          ds.getSchema(sft.getTypeName) must not(beNull)
          jdbc.getEntry(name) must not(beNull)
        } finally {
          ds.removeSchema(sft.getTypeName)
        }
        jdbc.getEntry(name) must beNull
      }
    }

    "drop all associated tables on removeSchema" in {
      WithClose(datastore()) { ds =>

        // get all the tables associated with the schema
        def getTablesAndIndices: Seq[String] = {
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.getMetaData.getTables(null, null, "dropme%", null)) { rs =>
              Iterator.continually(rs).takeWhile(_.next()).map(_.getString(3)).toList
            }
          }
        }
        // get all the procedures and functions associated with the schema
        def getFunctions: Seq[String] = {
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val procedures = WithClose(cx.getMetaData.getProcedures(null, null, "%dropme%")) { rs =>
              Iterator.continually(rs).takeWhile(_.next()).map(_.getString(3)).toList
            }
            val functions = WithClose(cx.getMetaData.getFunctions(null, null, "%dropme%")) { rs =>
              Iterator.continually(rs).takeWhile(_.next()).map(_.getString(3)).toList
            }
            procedures ++ functions
          }
        }
        // get all the scheduled cron jobs associated with the schema
        def getCrons: Seq[String] = {
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareStatement("SELECT command from cron.job where command like '%dropme%';")) { st =>
              WithClose(st.executeQuery()) { rs =>
                Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1)).toList
              }
            }
          }
        }
        // get all the user data and other associated metadata
        def getMeta: Map[String, Seq[String]] = {
          val meta = WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            Seq(
              (UserDataTable.Name, "type_name", "key"),
              (SequenceTable.Name, "type_name", "value"),
              (PrimaryKeyTable.Name, "table_name", "pk_column"),
              (PartitionTablespacesTable.Name, "type_name", "table_type")
            ).map { case (table, where, select) =>
              if (WithClose(cx.getMetaData.getTables(null, null, table.raw, null))(_.next())) {
                WithClose(cx.prepareStatement(s"SELECT $select FROM ${table.quoted} WHERE $where like 'dropme%';")) { st =>
                  WithClose(st.executeQuery()) { rs =>
                    table.raw -> Iterator.continually(rs).takeWhile(_.next()).map(rs => s"${table.raw} ${rs.getString(1)}").toList
                  }
                }
              } else {
                table.raw -> List.empty
              }
            }
          }
          meta.filter(_._2.nonEmpty).toMap
        }

        foreach(Seq("dropme-test", "dropmetest")) { name =>
          testSchema(ds, name) { sft =>
            writeFeatures(ds, sft)
            // _wa, _wa_partition, _partition, _spill tables + dtg, pk, geom indices for each
            // _analyze_queue, _sort_queue, _wa_000, _wa_migrations, _age_off_queue, _wa_retirements, main view
            getTablesAndIndices must haveLength(28)
            // delete/insert/update/wa triggers
            // analyze_partitions, clean_wa_migrations, clean_wa_retirements, clean_age_off, compact, drop_age_off, merge_wa, part_maintenance, part_wa, roll_wa,
            getFunctions must haveLength(14)
            // log_cleaner, analyze_partitions, clean_wa_migrations, clean_wa_retirements, clean_age_off, roll_wa, partition_maintenance
            getCrons must haveLength(7)
            // 6 user data (including the version), 1 seq count, 1 primary key
            val meta = getMeta
            meta must haveSize(3)
            meta.get(UserDataTable.Name.raw) must beSome(haveLength[Seq[String]](6))
            meta.get(SequenceTable.Name.raw) must beSome(haveLength[Seq[String]](1))
            meta.get(PrimaryKeyTable.Name.raw) must beSome(haveLength[Seq[String]](1))
          }
          getTablesAndIndices must beEmpty
          getFunctions must beEmpty
          getCrons must beEmpty
          getMeta must beEmpty
        }
      }
    }

    "create child partitions logged or unlogged according to pg.wal.enabled" in {
      WithClose(datastore()) { ds =>
        foreach(Seq(true, false)) { logged =>
          val name = s"child_wal_${if (logged) "logged" else "unlogged"}"
          val spec = if (logged) { this.spec } else { s"${this.spec},${SftUserData.WalLogEnabled.key}=false" }
          testSchema(ds, name, spec) { sft =>
            writeFeatures(ds, sft)
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val typeInfo = TypeInfo(this.schema, sft)
              WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(typeInfo).quoted}();"))(_.execute())
              WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(typeInfo).quoted}();"))(_.execute())

              // the tables that hold the rows, i.e. the children of the partitioned parents
              def persistence(parent: TableConfig): Seq[String] = {
                val sql =
                  s"""SELECT c.relpersistence FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                     |  WHERE i.inhparent = ${parent.name.asRegclass}""".stripMargin
                WithClose(cx.createStatement().executeQuery(sql)) { rs =>
                  Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1)).toList
                }
              }
              val expected = if (logged) { "p" } else { "u" }
              // the features span 20 to 200 minutes ago: the older ones go straight to main partitions, the
              // newer ones to write ahead partitions
              val writeAhead = persistence(typeInfo.tables.writeAheadPartitions)
              val direct = persistence(typeInfo.tables.mainPartitions)
              writeAhead must not(beEmpty)
              direct must not(beEmpty)
              foreach(writeAhead ++ direct)(_ mustEqual expected)

              // most main partitions are made by merging write ahead partitions once they pass the cutoff - run
              // it as if a few hours had passed
              WithClose(cx.prepareCall(s"call ${MergeWriteAheadPartitions.name(typeInfo).quoted}(now()::timestamp + interval '3 hours');"))(_.execute())
              val deferred = persistence(typeInfo.tables.writeAheadPartitions)
              deferred must not(beEmpty)
              foreach(deferred)(_ mustEqual expected)
              val merged = persistence(typeInfo.tables.mainPartitions)
              merged.length must beGreaterThan(direct.length)
              foreach(merged)(_ mustEqual expected)
            }
          }
        }
      }
    }

    "create logged tables" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "logged_test") { sft =>
          val typeInfo = TypeInfo(this.schema, sft)
          val tables =
            Seq(
              typeInfo.tables.mainPartitions.name.raw,
              typeInfo.tables.writeAheadPartitions.name.raw,
              typeInfo.tables.spillPartitions.name.raw,
              typeInfo.tables.analyzeQueue.name.raw,
              typeInfo.tables.sortQueue.name.raw,
            )
          forall(tables) { tableName =>
            val sql = isTableLoggedQuery(tableName, "public")
            // verify that the table is logged
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              WithClose(cx.createStatement()) { st =>
                WithClose(st.executeQuery(sql)) { rs =>
                  rs.next() must beTrue
                  val tableType = rs.getString("table_type")
                  logger.debug(s"Table ${rs.getString("table_name")} is $tableType")
                  tableType mustEqual "permanent"
                }
              }
            }
          }
        }
      }
    }

    "create unlogged tables" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "unlogged_test", s"$spec,${SftUserData.WalLogEnabled.key}=false") { sft =>
          SftUserData.WalLogEnabled.get(sft) must beFalse

          val typeInfo = TypeInfo(this.schema, sft)
          val tables =
            Seq(
              typeInfo.tables.mainPartitions.name.raw,
              typeInfo.tables.writeAheadPartitions.name.raw,
              // typeInfo.tables.writeAhead.name.raw, write ahead table is created with PartitionedPostgisDialect#encodePostCreateTable
              //  which doesn't have access to the user data, should be ok because the write ahead main table doesn't have any data
              typeInfo.tables.spillPartitions.name.raw,
              typeInfo.tables.analyzeQueue.name.raw,
              typeInfo.tables.sortQueue.name.raw,
            )
          forall(tables) { tableName =>
            val sql = isTableLoggedQuery(tableName, "public")
            // verify that the table is unlogged
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              WithClose(cx.createStatement()) { st =>
                WithClose(st.executeQuery(sql)) { rs =>
                  rs.next() must beTrue
                  val tableType = rs.getString("table_type")
                  logger.debug(s"Table ${rs.getString("table_name")} is $tableType")
                  tableType mustEqual "unlogged"
                }
              }
            }
          }
        }
      }
    }

    "create child partitions with the configured toast target and covering dtg index" in {
      WithClose(datastore()) { ds =>
        foreach(Seq(false, true)) { covering =>
          val opts =
            s"${SftUserData.ToastTupleTarget.key}=512,${SftUserData.VisEnabled.key}=true,${SftUserData.CoveringDtgIndex.key}=$covering"
          testSchema(ds, s"child_storage_$covering", s"$spec,$opts") { sft =>
            SftUserData.ToastTupleTarget.get(sft) must beSome(512)
            SftUserData.CoveringDtgIndex.get(sft) mustEqual covering
            // the schema filters on visibility, which every written feature has to carry
            val features = this.features(sft).map(SecurityUtils.setFeatureVisibility(_, "user"))
            WithClose(new DefaultTransaction()) { tx =>
              WithClose(ds.getFeatureWriterAppend(sft.getTypeName, tx)) { writer =>
                features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
              }
              tx.commit()
            }

            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val typeInfo = TypeInfo(this.schema, sft)
              WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(typeInfo).quoted}();"))(_.execute())
              WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(typeInfo).quoted}();"))(_.execute())

              // the features span 20 to 200 minutes ago, so there are both main and write ahead partitions
              def children(parent: TableConfig): Seq[(String, String)] = {
                val sql =
                  s"""SELECT c.relname, array_to_string(c.reloptions, ',')
                     |  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                     |  WHERE i.inhparent = ${parent.name.asRegclass}""".stripMargin
                WithClose(cx.createStatement().executeQuery(sql)) { rs =>
                  val result = ArrayBuffer.empty[(String, String)]
                  while (rs.next()) {
                    result += ((rs.getString(1), Option(rs.getString(2)).getOrElse("")))
                  }
                  result.toSeq
                }
              }

              val writeAhead = children(typeInfo.tables.writeAheadPartitions)
              writeAhead must not(beEmpty)
              foreach(writeAhead) { case (_, opts) => opts must not(contain("toast_tuple_target")) }
              val partitioned = children(typeInfo.tables.mainPartitions)
              partitioned must not(beEmpty)

              // main partitions are also created by merging the write ahead partitions once they age past the
              // cutoff, which is how most of them are made - run it as if a few hours had passed
              WithClose(cx.prepareCall(s"call ${MergeWriteAheadPartitions.name(typeInfo).quoted}(now()::timestamp + interval '3 hours');"))(_.execute())
              WithClose(cx.createStatement()) { st =>
                st.execute("SELECT set_config('geomesa.auths', 'user', false)")
                WithClose(st.executeQuery(s"SELECT count(*) FROM ${typeInfo.tables.view.name.qualified}")) { rs =>
                  rs.next() must beTrue
                  rs.getInt(1) mustEqual features.length
                }
              }
              val main = children(typeInfo.tables.mainPartitions)
              main.map(_._1) must containAllOf(partitioned.map(_._1))
              main.length must beGreaterThan(partitioned.length)
              foreach(main) { case (_, opts) => opts must contain("toast_tuple_target=512") }

              val expectedIndex = if (covering) {
                "(dtg, _vis) INCLUDE (geom)"
              } else {
                "(dtg, _vis)"
              }

              def checkIndex(partition: String): MatchResult[_] = {
                val sql =
                  s"SELECT indexdef FROM pg_indexes WHERE schemaname = '${this.schema}' AND tablename = '$partition'" +
                    s" AND indexdef LIKE '%USING btree (dtg%';"
                WithClose(cx.createStatement().executeQuery(sql)) { rs =>
                  rs.next() must beTrue
                  rs.getString(1) must endWith(expectedIndex)
                }
              }

              foreach(main.map(_._1))(checkIndex)

              // rebuilding a partition must keep the date/visibility keys and optional geometry payload
              val compactDate = new java.sql.Timestamp(features.last.getAttribute("dtg").asInstanceOf[java.util.Date].getTime)
              WithClose(cx.prepareCall(s"call ${CompactPartitions.name(typeInfo).quoted}(?);")) { st =>
                st.setTimestamp(1, compactDate)
                st.execute()
              }
              count(cx, typeInfo.tables.mainPartitions) mustEqual features.length
              foreach(children(typeInfo.tables.mainPartitions)) { case (partition, opts) =>
                opts must contain("toast_tuple_target=512")
                checkIndex(partition)
              }

              // visibility keys and included geometry aren't independently indexed attributes
              def parentIndices: Seq[String] = {
                val sql = s"SELECT indexdef FROM pg_indexes WHERE schemaname = '${this.schema}'" +
                  s" AND tablename = '${typeInfo.tables.mainPartitions.name.raw}' ORDER BY 1"
                WithClose(cx.createStatement().executeQuery(sql)) { rs =>
                  Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1)).toList
                }
              }

              val before = parentIndices
              before must contain(endWith(expectedIndex))
              ds.getSchema(sft.getTypeName).getDescriptor(PartitionedPostgisDialect.VisCol) must beNull // user-facing
              ds.upgrade(ds.getSchema(sft.getTypeName))
              parentIndices mustEqual before
            }
          }
        }
      }
    }

    "create write ahead tables with their own toast target, and skip the write ahead sort and the merge distinct" in {
      WithClose(datastore()) { ds =>
        foreach(Seq(true, false)) { sort =>
          val opts = s"${SftUserData.WriteAheadToastTupleTarget.key}=8160,${SftUserData.WriteAheadSort.key}=$sort," +
              s"${SftUserData.MergeDistinct.key}=$sort"
          testSchema(ds, s"wa_storage_$sort", s"$spec,$opts") { sft =>
            SftUserData.WriteAheadToastTupleTarget.get(sft) must beSome(8160)
            SftUserData.WriteAheadSort.get(sft) mustEqual sort
            SftUserData.MergeDistinct.get(sft) mustEqual sort
            val features = this.features(sft)
            WithClose(new DefaultTransaction()) { tx =>
              WithClose(ds.getFeatureWriterAppend(sft.getTypeName, tx)) { writer =>
                features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
              }
              tx.commit()
            }

            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val typeInfo = TypeInfo(this.schema, sft)

              def options(sql: String): Seq[String] = {
                WithClose(cx.createStatement().executeQuery(sql)) { rs =>
                  Iterator.continually(rs).takeWhile(_.next()).map(r => Option(r.getString(1)).getOrElse("")).toList
                }
              }
              def children(parent: TableConfig): Seq[String] =
                options(
                  s"""SELECT array_to_string(c.reloptions, ',')
                     |  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                     |  WHERE i.inhparent = ${parent.name.asRegclass}""".stripMargin)

              // the table that's receiving writes, and the one that replaces it
              foreach(children(typeInfo.tables.writeAhead))(_ must contain("toast_tuple_target=8160"))
              WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(typeInfo).quoted}();"))(_.execute())
              foreach(children(typeInfo.tables.writeAhead))(_ must contain("toast_tuple_target=8160"))

              WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(typeInfo).quoted}();"))(_.execute())
              // the features span 20 to 200 minutes ago, so there are both main and write ahead partitions
              val writeAhead = children(typeInfo.tables.writeAheadPartitions)
              writeAhead must not(beEmpty)
              foreach(writeAhead)(_ must contain("toast_tuple_target=8160"))
              // the main partitions keep their own setting, which isn't set here
              val main = children(typeInfo.tables.mainPartitions)
              main must not(beEmpty)
              foreach(main)(_ must not(contain("toast_tuple_target")))

              // the flags are read from the user data table each time the procedures run
              val userData = options(
                s"""SELECT key || '=' || value FROM ${typeInfo.schema.quoted}.${UserDataTable.Name.quoted}
                   |  WHERE type_name = ${literal(sft.getTypeName)}""".stripMargin)
              userData must contain(s"${SftUserData.WriteAheadSort.key}=$sort", s"${SftUserData.MergeDistinct.key}=$sort")

              // only the copy into a write ahead partition is unsorted - main and spill partitions are always sorted
              val proc = options(
                s"""SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                   |  WHERE n.nspname = '${this.schema}' AND p.proname = '${PartitionWriteAheadLog.name(typeInfo).raw}'""".stripMargin)
              proc must haveLength(1)
              proc.head must contain(s"sort_clause := ' ORDER BY ${typeInfo.cols.sort}';")
              proc.head must contain(s"wa_sort_clause := ' ORDER BY ${typeInfo.cols.sort}';")
              proc.head must contain("sort_clause := wa_sort_clause;")

              // a new main partition is always sorted, with or without removing duplicates
              val merge = options(
                s"""SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                   |  WHERE n.nspname = '${this.schema}' AND p.proname = '${MergeWriteAheadPartitions.name(typeInfo).raw}'""".stripMargin)
              merge must haveLength(1)
              merge.head must contain(s"distinct_clause := 'DISTINCT ON (${typeInfo.cols.distinct}) ';")
              merge.head must contain("AS SELECT ' || distinct_clause || '* FROM ' ||")

              // merging the write ahead partitions keeps every row, whether or not they were sorted
              WithClose(cx.prepareCall(s"call ${MergeWriteAheadPartitions.name(typeInfo).quoted}(now()::timestamp + interval '3 hours');"))(_.execute())
              WithClose(cx.createStatement().executeQuery(s"SELECT count(*) FROM ${typeInfo.tables.view.name.qualified}")) { rs =>
                rs.next() must beTrue
                rs.getInt(1) mustEqual features.length
              }
              count(cx, typeInfo.tables.mainPartitions) mustEqual features.length
              children(typeInfo.tables.mainPartitions).length must beGreaterThan(main.length)
            }
          }
        }
      }
    }
  }

  def isTableLoggedQuery(tableName: String, schemaName: String): String = {
    s"""
       |SELECT
       |    n.nspname AS schema_name,
       |    c.relname AS table_name,
       |    CASE c.relpersistence
       |        WHEN 'u' THEN 'unlogged'
       |        WHEN 'p' THEN 'permanent'
       |        WHEN 't' THEN 'temporary'
       |        ELSE 'unknown'
       |    END AS table_type
       |FROM
       |    pg_class c
       |JOIN
       |    pg_namespace n ON n.oid = c.relnamespace
       |WHERE
       |    c.relname = '$tableName'
       |    AND n.nspname = '$schemaName';
       |""".stripMargin
  }
}
