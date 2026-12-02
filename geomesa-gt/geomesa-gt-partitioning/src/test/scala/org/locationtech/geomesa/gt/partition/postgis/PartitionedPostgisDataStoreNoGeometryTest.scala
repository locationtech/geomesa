/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis

import org.geotools.api.data._
import org.geotools.api.feature.`type`.GeometryDescriptor
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.data.DefaultTransaction
import org.geotools.feature.simple.SimpleFeatureBuilder
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
import org.locationtech.geomesa.gt.partition.postgis.dialect._
import org.locationtech.geomesa.gt.partition.postgis.dialect.procedures._
import org.locationtech.geomesa.gt.partition.postgis.dialect.tables.UserDataTable
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose

import java.sql.Connection

/**
 * Tests for feature types that don't have a geometry
 */
class PartitionedPostgisDataStoreNoGeometryTest extends TestWithSharedPostgisContainer {

  import scala.collection.JavaConverters._

  private val userData = Seq(s"pg.partitions.interval.hours=$hours", "pg.partitions.cron.minute=0").mkString(",")

  private val noGeomSpec = s"name:String:index=true,age:Int,dtg:Date;$userData"

  private def noGeomFeatures(sft: SimpleFeatureType): Seq[SimpleFeature] = Seq.tabulate(10) { i =>
    val builder = new SimpleFeatureBuilder(sft)
    builder.set("name", s"name$i")
    builder.set("age", i)
    builder.set("dtg", new java.util.Date(now - ((i + 1) * 20 * 60 * 1000))) // 20 minutes
    val sf = builder.buildFeature(s"fid$i")
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf
  }

  private def write(ds: DataStore, typeName: String, features: Seq[SimpleFeature]): Unit = {
    WithClose(new DefaultTransaction()) { tx =>
      WithClose(ds.getFeatureWriterAppend(typeName, tx)) { writer =>
        features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
      }
      tx.commit()
    }
  }

  private def query(ds: DataStore, typeName: String, filter: String = "INCLUDE"): Seq[SimpleFeature] =
    WithClose(CloseableIterator(ds.getFeatureReader(new Query(typeName, ECQL.toFilter(filter)), Transaction.AUTO_COMMIT))) { reader =>
      reader.toList.sortBy(_.getID)
    }

  private def strings(cx: Connection, sql: String): Seq[String] =
    WithClose(cx.createStatement()) { st =>
      WithClose(st.executeQuery(sql)) { rs =>
        Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1)).toList
      }
    }

  /**
   * Runs a test with the scheduled jobs for a feature type disabled, so that they can't run the maintenance
   * procedures while the test is running them. The jobs are made inactive as they're inserted, which covers the
   * jobs created with the schema and any jobs that the procedures schedule later on. Disabling the jobs after
   * they've been created would leave a window where they could run.
   *
   * @param ds data store
   * @param typeName feature type name, which must not have been created yet
   * @param fn test
   */
  private def withoutScheduledJobs[T](ds: PartitionedPostgisDataStore, typeName: String)(fn: => T): T = {
    val id = typeName.replaceAll("[^a-zA-Z0-9]", "_")
    def execute(statements: String*): Unit =
      WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
        WithClose(cx.createStatement())(st => statements.foreach(st.execute))
      }
    execute(
      s"""CREATE OR REPLACE FUNCTION "${this.schema}"."${id}_disable_jobs"() RETURNS trigger LANGUAGE plpgsql AS
         |  $$BODY$$
         |    BEGIN
         |      IF NEW.jobname LIKE '$typeName-%' THEN
         |        NEW.active := false;
         |      END IF;
         |      RETURN NEW;
         |    END;
         |  $$BODY$$;""".stripMargin,
      s"""CREATE TRIGGER "${id}_disable_jobs" BEFORE INSERT OR UPDATE ON cron.job
         |  FOR EACH ROW EXECUTE FUNCTION "${this.schema}"."${id}_disable_jobs"();""".stripMargin
    )
    try { fn } finally {
      execute(
        s"""DROP TRIGGER IF EXISTS "${id}_disable_jobs" ON cron.job;""",
        s"""DROP FUNCTION IF EXISTS "${this.schema}"."${id}_disable_jobs"();"""
      )
    }
  }

  // the names of the main partition tables, in order
  private def partitions(cx: Connection, info: TypeInfo): Seq[String] =
    strings(cx,
      "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid " +
          s"WHERE i.inhparent = ${info.tables.mainPartitions.name.asRegclass} ORDER BY 1")

  "PartitionedPostgisDataStore" should {

    "create a schema without a geometry" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "no-geom-create", noGeomSpec) { sft =>
          sft.getGeometryDescriptor must beNull
          sft.getAttributeDescriptors.asScala.map(_.getLocalName) mustEqual Seq("name", "age", "dtg")
          foreach(sft.getAttributeDescriptors.asScala)(_ must not(beAnInstanceOf[GeometryDescriptor]))
          val info = TypeInfo(this.schema, sft)
          info.cols.geom must beNone
          info.cols.sort mustEqual "\"dtg\""
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            // no default geometry is recorded
            UserDataTable.read(cx, this.schema, sft.getTypeName).get(SftUserData.GeomField.key) must beNone
            // the tables don't have any spatial indices
            val tables = Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions,
              info.tables.spillPartitions).map(t => s"'${t.name.raw}'")
            val indices = strings(cx,
              s"SELECT indexdef FROM pg_indexes WHERE schemaname = '${this.schema}' " +
                  s"AND tablename IN (${tables.mkString(", ")})")
            indices must not(beEmpty)
            foreach(indices)(_ must not(contain("gist")))
            foreach(indices)(_ must not(contain("brin")))
            // the partitions are sorted by date
            val procedures = Seq(PartitionWriteAheadLog, MergeWriteAheadPartitions, CompactPartitions).map(_.name(info).raw)
            foreach(procedures) { procedure =>
              val source = strings(cx,
                "SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace " +
                    s"WHERE n.nspname = '${this.schema}' AND p.proname = '$procedure'")
              source must haveLength(1)
              source.head must contain("ORDER BY \"dtg\"")
              source.head must not(contain("_st_sortablehash"))
            }
          }
        }
      }
    }

    "write, partition, compact, query and delete features without a geometry" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "no-geom-lifecycle", noGeomSpec) { sft =>
          val typeName = sft.getTypeName
          val features = noGeomFeatures(sft)
          write(ds, typeName, features)

          def verify(): org.specs2.execute.Result = {
            query(ds, typeName).map(compFromDb) mustEqual features.map(compWithFid(_, sft))
            query(ds, typeName, "name = 'name3'").map(_.getID) mustEqual Seq("fid3")
            query(ds, typeName, "age > 6").map(_.getID) mustEqual Seq("fid7", "fid8", "fid9")
            val dtg = features(4).getAttribute("dtg").asInstanceOf[java.util.Date].toInstant
            query(ds, typeName, s"dtg DURING ${dtg.minusSeconds(1)}/${dtg.plusSeconds(1)}").map(_.getID) mustEqual Seq("fid4")
            ds.getFeatureSource(typeName).getCount(new Query(typeName)) mustEqual 10
          }

          verify()

          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, sft)
            // initially everything is in the write ahead log
            foreach(Seq(info.tables.view, info.tables.writeAhead))(table => count(cx, table) mustEqual 10)
            foreach(Seq(info.tables.writeAheadPartitions, info.tables.mainPartitions))(table => count(cx, table) mustEqual 0)
            // manually invoke the scheduled crons so we don't have to wait
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            // verify that data was sorted into the appropriate tables based on dtg
            count(cx, info.tables.view) mustEqual 10
            count(cx, info.tables.writeAhead) mustEqual 0
            count(cx, info.tables.writeAheadPartitions) must beGreaterThan(0)
            val partitioned = count(cx, info.tables.mainPartitions)
            partitioned must beGreaterThan(0)
            verify()

            // rebuild each partition, which sorts it
            val before = partitions(cx, info)
            before must not(beEmpty)
            val dates = strings(cx,
              s"SELECT DISTINCT date_trunc('hour', ${info.cols.dtg.quoted})::text FROM ${info.tables.mainPartitions.name.qualified}")
            dates must not(beEmpty)
            foreach(dates) { date =>
              WithClose(cx.prepareCall(s"call ${CompactPartitions.name(info).quoted}(?);")) { st =>
                st.setTimestamp(1, java.sql.Timestamp.valueOf(date))
                st.execute()
              }
              ok
            }
            partitions(cx, info) mustEqual before
            count(cx, info.tables.mainPartitions) mustEqual partitioned
            count(cx, info.tables.view) mustEqual 10
            // the rows in each partition are stored in date order
            foreach(before) { partition =>
              val stored = strings(cx, s"""SELECT ${info.cols.dtg.quoted}::text FROM "${this.schema}"."$partition" ORDER BY ctid""")
              stored must not(beEmpty)
              stored mustEqual stored.sorted
            }
          }

          verify()

          // modify a feature in a partition
          WithClose(ds.getFeatureWriter(typeName, ECQL.toFilter("IN('fid9')"), Transaction.AUTO_COMMIT)) { writer =>
            writer.hasNext must beTrue
            writer.next().setAttribute("age", 99)
            writer.write()
          }
          query(ds, typeName, "age = 99").map(_.getID) mustEqual Seq("fid9")

          features.foreach { feature =>
            WithClose(ds.getFeatureWriter(typeName, ECQL.toFilter(s"IN('${feature.getID}')"), Transaction.AUTO_COMMIT)) { writer =>
              writer.hasNext must beTrue
              writer.next()
              writer.remove()
            }
          }
          query(ds, typeName) must beEmpty
        }
      }
    }

    "merge write ahead partitions and compact spill partitions without a geometry" in {
      WithClose(datastore()) { ds =>
        withoutScheduledJobs(ds, "no-geom-merge") {
        testSchema(ds, "no-geom-merge", noGeomSpec) { sft =>
          val typeName = sft.getTypeName
          val info = TypeInfo(this.schema, sft)
          info.typeIdentifier mustEqual typeName // the scheduled jobs are named after the type identifier
          // fixed dates, so that we control which tables the rows end up in. the procedures take the current time
          // as an argument - rows that are more than a partition older go to the main partitions, and anything
          // more recent goes to the (10 minute) write ahead partitions
          def feature(id: String, minute: Int, second: Int): SimpleFeature = {
            val builder = new SimpleFeatureBuilder(sft)
            builder.set("name", id)
            builder.set("age", minute)
            builder.set("dtg", java.util.Date.from(java.time.Instant.parse(f"2020-01-01T00:$minute%02d:$second%02d.000Z")))
            val sf = builder.buildFeature(id)
            sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
            sf
          }
          // note: written out of date order, so that we can verify that the procedures sort them
          val first = Seq(feature("a", 45, 0), feature("b", 5, 0), feature("c", 35, 0), feature("d", 15, 0), feature("e", 25, 0))
          val late = Seq(feature("f", 50, 0), feature("g", 10, 0), feature("h", 30, 0))
          val latest = Seq(feature("i", 40, 0), feature("j", 20, 0))
          val last = Seq(feature("k", 55, 0), feature("l", 2, 0))
          val mainPartition = s"${info.tables.mainPartitions.name.raw}_2020_01_01_00"
          val spillPartition = s"${info.tables.spillPartitions.name.raw}_2020_01_01_00"

          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            def call(sql: String): Unit = WithClose(cx.createStatement())(_.execute(sql))
            def children(parent: TableConfig): Seq[String] =
              strings(cx,
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid " +
                    s"WHERE i.inhparent = ${parent.name.asRegclass} ORDER BY 1")
            // the feature ids in a table, in the order that they're stored
            def stored(table: String): Seq[String] =
              strings(cx, s"""SELECT ${info.cols.fid.quoted} FROM "${this.schema}"."$table" ORDER BY ctid""")
            def roll(): Unit = call(s"CALL ${info.schema.quoted}.${RollWriteAheadLog.name(info).quoted}()")
            def partition(time: String): Unit =
              call(s"CALL ${info.schema.quoted}.${PartitionWriteAheadLog.name(info).quoted}('$time')")
            def merge(time: String): Unit =
              call(s"CALL ${info.schema.quoted}.${MergeWriteAheadPartitions.name(info).quoted}('$time')")
            def sortQueue(): Seq[String] =
              strings(cx, s"SELECT partition_name FROM ${info.tables.sortQueue.name.qualified} ORDER BY 1")
            def ids(): Seq[String] = query(ds, typeName).map(_.getID)
            // the scheduled jobs would run the procedures with the current time, which would move our rows - they're
            // created inactive (see withoutScheduledJobs), including the ones that the procedures schedule
            def jobs(): Seq[String] =
              strings(cx, s"SELECT jobname FROM cron.job WHERE jobname LIKE '${info.typeIdentifier}-%' ORDER BY 1")
            def activeJobs(): Seq[String] =
              strings(cx, s"SELECT jobname FROM cron.job WHERE jobname LIKE '${info.typeIdentifier}-%' AND active ORDER BY 1")
            // write ahead partitions that have been merged are detached and dropped by a scheduled job, and nothing
            // else is merged into their main partition until they're gone - do that directly so we don't have to wait
            def cleanMigrations(): Unit = {
              val attached = strings(cx,
                s"SELECT m.source_partition FROM ${info.tables.writeAheadMigrations.name.qualified} m " +
                    "JOIN pg_inherits i ON i.inhrelid = to_regclass(m.source_partition) " +
                    s"WHERE i.inhparent = ${info.tables.writeAheadPartitions.name.asRegclass} ORDER BY 1")
              attached.foreach { source =>
                call(s"ALTER TABLE ${info.tables.writeAheadPartitions.name.qualified} DETACH PARTITION $source")
              }
              call(s"CALL ${info.schema.quoted}.${CleanWriteAheadMigrations.name(info).quoted}()")
            }

            jobs() must not(beEmpty)
            activeJobs() must beEmpty

            // 1. the rows are too recent for a main partition, so they go to write ahead partitions
            write(ds, typeName, first)
            roll()
            partition("2020-01-01 01:30:00")
            count(cx, info.tables.writeAhead) mustEqual 0
            count(cx, info.tables.writeAheadPartitions) mustEqual 5
            children(info.tables.writeAheadPartitions) must haveLength(5)
            children(info.tables.mainPartitions) must beEmpty
            ids() mustEqual Seq("a", "b", "c", "d", "e")

            // 2. the write ahead partitions are merged into a new main partition, in date order
            // (CREATE TABLE AS SELECT DISTINCT ON ... ORDER BY)
            merge("2020-01-01 02:30:00")
            children(info.tables.mainPartitions) mustEqual Seq(mainPartition)
            stored(mainPartition) mustEqual Seq("b", "d", "e", "c", "a")
            count(cx, info.tables.view) mustEqual 5
            ids() mustEqual Seq("a", "b", "c", "d", "e")
            sortQueue() must beEmpty
            // merging schedules a job to detach the write ahead partitions
            jobs() must contain(CleanWriteAheadMigrations.detachJobName(info).raw)
            activeJobs() must beEmpty

            // 3. rows that show up after their main partition was created go to a new spill partition, so that the
            // main partition stays sorted (CREATE TABLE AS SELECT ... ORDER BY)
            write(ds, typeName, late)
            roll()
            partition("2020-01-01 02:30:00")
            children(info.tables.spillPartitions) mustEqual Seq(spillPartition)
            stored(spillPartition) mustEqual Seq("g", "h", "f")
            stored(mainPartition) mustEqual Seq("b", "d", "e", "c", "a")
            sortQueue() mustEqual Seq(spillPartition)
            count(cx, info.tables.view) mustEqual 8
            ids() mustEqual Seq("a", "b", "c", "d", "e", "f", "g", "h")

            // 4. further rows are added to the existing spill partition (INSERT ... ORDER BY ... ON CONFLICT DO NOTHING)
            write(ds, typeName, latest)
            roll()
            partition("2020-01-01 02:30:00")
            children(info.tables.spillPartitions) mustEqual Seq(spillPartition)
            stored(spillPartition) mustEqual Seq("g", "h", "f", "j", "i")
            count(cx, info.tables.view) mustEqual 10
            ids() mustEqual Seq("a", "b", "c", "d", "e", "f", "g", "h", "i", "j")

            // 5. write ahead partitions are merged into the existing spill partition
            // (INSERT ... SELECT ... ORDER BY ... ON CONFLICT DO NOTHING, from the merge procedure)
            cleanMigrations()
            count(cx, info.tables.writeAheadPartitions) mustEqual 0
            write(ds, typeName, last)
            roll()
            partition("2020-01-01 01:30:00")
            count(cx, info.tables.writeAheadPartitions) mustEqual 2
            stored(spillPartition) mustEqual Seq("g", "h", "f", "j", "i")
            merge("2020-01-01 02:30:00")
            activeJobs() must beEmpty
            children(info.tables.spillPartitions) mustEqual Seq(spillPartition)
            stored(spillPartition) mustEqual Seq("g", "h", "f", "j", "i", "l", "k")
            stored(mainPartition) mustEqual Seq("b", "d", "e", "c", "a")
            count(cx, info.tables.view) mustEqual 12
            ids() mustEqual Seq("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l")

            // 6. compacting the partition merges in the spill partition, and sorts all the rows by date
            WithClose(cx.prepareCall(s"call ${CompactPartitions.name(info).quoted}(?);")) { st =>
              st.setTimestamp(1, java.sql.Timestamp.valueOf("2020-01-01 00:30:00"))
              st.execute()
            }
            children(info.tables.mainPartitions) mustEqual Seq(mainPartition)
            children(info.tables.spillPartitions) must beEmpty
            stored(mainPartition) mustEqual Seq("l", "b", "g", "d", "j", "e", "h", "c", "i", "a", "f", "k")
            count(cx, info.tables.mainPartitions) mustEqual 12
            count(cx, info.tables.view) mustEqual 12
          }

          // the features are unchanged, and can still be queried and modified
          val expected = (first ++ late ++ latest ++ last).sortBy(_.getID)
          query(ds, typeName).map(compFromDb) mustEqual expected.map(compWithFid(_, sft))
          query(ds, typeName, "age < 20").map(_.getID) mustEqual Seq("b", "d", "g", "l")
          query(ds, typeName, "dtg DURING 2020-01-01T00:19:00.000Z/2020-01-01T00:31:00.000Z").map(_.getID) mustEqual Seq("e", "h", "j")
          WithClose(ds.getFeatureWriter(typeName, ECQL.toFilter("IN('g')"), Transaction.AUTO_COMMIT)) { writer =>
            writer.hasNext must beTrue
            writer.next()
            writer.remove()
          }
          query(ds, typeName).map(_.getID) mustEqual expected.map(_.getID).filter(_ != "g")
        }
        }
      }
    }

    "age-off features without a geometry" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "no-geom-age-off", s"$noGeomSpec,${SftUserData.MaxPartitions.key}=2") { sft =>
          write(ds, sft.getTypeName, noGeomFeatures(sft))
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, sft)
            count(cx, info.tables.view) mustEqual 10
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            // verify that data was aged off appropriately - exact age-off depends on time test was run
            count(cx, info.tables.view) must beOneOf(6, 7, 8)
          }
        }
      }
    }

    "enforce visibilities on features without a geometry" in {
      WithClose(datastore(params + ("geomesa.security.auths" -> "user"))) { ds =>
        testSchema(ds, "no-geom-vis", s"$noGeomSpec,${SftUserData.VisEnabled.key}=true") { sft =>
          val features = noGeomFeatures(sft)
          features.zipWithIndex.foreach { case (f, i) =>
            f.getUserData.put("geomesa.feature.visibility", if (i % 2 == 0) { "user" } else { "admin" })
          }
          write(ds, sft.getTypeName, features)
          def visible(): Seq[String] = query(ds, sft.getTypeName).map(_.getID)
          visible() mustEqual Seq("fid0", "fid2", "fid4", "fid6", "fid8")
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, ds.getSchema(sft.getTypeName))
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
          }
          visible() mustEqual Seq("fid0", "fid2", "fid4", "fid6", "fid8")
        }
      }
    }

    "update a schema without a geometry" in {
      WithClose(datastore()) { ds =>
        val typeName = "no-geom-update"
        val sft = this.sft(typeName, noGeomSpec)
        ds.createSchema(sft)
        try {
          val features = noGeomFeatures(ds.getSchema(typeName))
          write(ds, typeName, features)

          // a geometry can't be added, as a default geometry or otherwise
          val withGeometry = Seq(
            s"name:String:index=true,age:Int,dtg:Date,*geom:Point:srid=4326;$userData",
            s"name:String:index=true,age:Int,dtg:Date,geom:Point:srid=4326;$userData",
            s"name:String:index=true,age:Int,dtg:Date,count:Long,area:Polygon:srid=4326;$userData",
          )
          foreach(withGeometry) { spec =>
            ds.updateSchema(typeName, SimpleFeatureTypes.createType(typeName, spec)) must
                throwAn[UnsupportedOperationException]("Adding a geometry attribute to a schema that was created without one")
          }
          ds.getSchema(typeName).getAttributeDescriptors.asScala.map(_.getLocalName) mustEqual Seq("name", "age", "dtg")

          // configuration can be updated, which re-creates the procedures
          val config = SimpleFeatureTypes.createType(typeName, s"$noGeomSpec,${SftUserData.MaxPartitions.key}=100")
          ds.updateSchema(typeName, config)
          SftUserData.MaxPartitions.get(ds.getSchema(typeName)) must beSome(100)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            UserDataTable.read(cx, this.schema, typeName).get(SftUserData.GeomField.key) must beNone
          }
          ds.upgrade(ds.getSchema(typeName))

          // an attribute can be added, which creates a new generation of the schema
          val added = SimpleFeatureTypes.createType(typeName, s"name:String:index=true,age:Int,dtg:Date,count:Long;$userData")
          ds.updateSchema(typeName, added)
          val updated = ds.getSchema(typeName)
          updated.getAttributeDescriptors.asScala.map(_.getLocalName) mustEqual Seq("name", "age", "dtg", "count")
          updated.getGeometryDescriptor must beNull
          val current = TypeInfo(this.schema, updated)
          current.cols.geom must beNone

          val builder = new SimpleFeatureBuilder(updated)
          builder.set("name", "name10")
          builder.set("age", 10)
          builder.set("dtg", new java.util.Date(now - 5 * 60 * 1000))
          builder.set("count", 10L)
          val feature = builder.buildFeature("fid10")
          feature.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          write(ds, typeName, Seq(feature))

          // the existing features are still there, and the new generation can be partitioned
          def ids(): Seq[String] = query(ds, typeName).map(_.getID).sortBy(_.drop(3).toInt)
          ids() mustEqual features.map(_.getID) :+ "fid10"
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(current).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(current).quoted}();"))(_.execute())
          }
          ids() mustEqual features.map(_.getID) :+ "fid10"
          query(ds, typeName, "count = 10").map(_.getID) mustEqual Seq("fid10")
        } finally {
          ds.removeSchema(typeName)
        }
      }
    }

    "require a geometry attribute for the default geometry that was recorded" in {
      val sft = SimpleFeatureTypes.createType("no-geom-recorded", s"$noGeomSpec,${SftUserData.GeomField.key}=name")
      TypeInfo(this.schema, sft) must throwAn[IllegalArgumentException]("Default geometry 'name' is not a geometry-type attribute")
    }
  }
}
