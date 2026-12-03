/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis

import org.geotools.api.data._
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.data.DefaultTransaction
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.filter.text.ecql.ECQL
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.gt.partition.postgis.dialect._
import org.locationtech.geomesa.gt.partition.postgis.dialect.procedures._
import org.locationtech.geomesa.security.SecurityUtils
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.geomesa.utils.text.WKTUtils

import java.sql.Connection

/**
 * Tests for non-nillable attributes, which are enforced with `NOT NULL` columns
 */
class PartitionedPostgisDataStoreNotNullTest extends TestWithSharedPostgisContainer {

  import scala.collection.JavaConverters._

  private val userData = Seq(s"pg.partitions.interval.hours=$hours", "pg.partitions.cron.minute=0").mkString(",")

  private val attributes =
    "name:String:nillable=false,tags:List[String]:nillable=false,props:String:json=true:nillable=false," +
        "age:Int,dtg:Date:nillable=false,*geom:Point:srid=4326:nillable=false"

  private val notNullSpec = s"$attributes;$userData"

  private val required = Seq("name", "tags", "props", "dtg", "geom")

  // note: we don't use a feature builder, as it replaces nulls with default values for non-nillable attributes
  private def feature(sft: SimpleFeatureType, i: Int): ScalaSimpleFeature = {
    val dtg = new java.util.Date(now - ((i + 1) * 20 * 60 * 1000)) // 20 minutes
    val values = sft.getAttributeDescriptors.asScala.map(_.getLocalName).map {
      case "name" => s"name$i"
      case "tags" => java.util.List.of(s"tag$i", s"alt$i")
      case "props" => s"""{"age": $i}""" // note: formatted so that the compare with sql works
      case "age"  => Int.box(i)
      case "dtg"  => dtg
      case "geom" => WKTUtils.read(s"POINT(0 $i)")
      case _      => null
    }
    ScalaSimpleFeature.create(sft, s"fid$i", values.toSeq: _*)
  }

  private def write(ds: DataStore, typeName: String, features: Seq[SimpleFeature]): Unit = {
    WithClose(new DefaultTransaction()) { tx =>
      try {
        WithClose(ds.getFeatureWriterAppend(typeName, tx)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        tx.commit()
      } catch {
        case e: Throwable => tx.rollback(); throw e
      }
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

  // the names of the user columns in a table that are marked as 'not null'
  private def notNullColumns(cx: Connection, table: String): Seq[String] =
    strings(cx,
      "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid " +
          "JOIN pg_namespace n ON n.oid = c.relnamespace " +
          s"WHERE n.nspname = '${this.schema}' AND c.relname = '$table' " +
          "AND a.attnum > 0 AND NOT a.attisdropped AND a.attnotnull AND a.attname <> 'fid' ORDER BY a.attnum")

  // the names of the tables that inherit from (or are partitions of) a table
  private def children(cx: Connection, table: TableConfig): Seq[String] =
    strings(cx,
      "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid " +
          s"WHERE i.inhparent = ${table.name.asRegclass} ORDER BY 1")

  // the names of the tables that hold rows for a feature type, including the current write ahead partition
  private def tables(cx: Connection, info: TypeInfo): Seq[String] = {
    val parents =
      Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions)
    val writes = children(cx, info.tables.writeAhead)
    writes must not(beEmpty)
    parents.map(_.name.raw) ++ writes
  }

  private def nillable(sft: SimpleFeatureType): Map[String, Boolean] =
    sft.getAttributeDescriptors.asScala.map(d => d.getLocalName -> d.isNillable).toMap

  private val expectedNillable =
    Map("name" -> false, "tags" -> false, "props" -> false, "age" -> true, "dtg" -> false, "geom" -> false)

  "PartitionedPostgisDataStore" should {

    "create not null columns for non-nillable attributes" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-create", notNullSpec) { sft =>
          nillable(sft) mustEqual expectedNillable
          foreach(required)(name => sft.getDescriptor(name).getMinOccurs mustEqual 1)
          sft.getDescriptor("age").getMinOccurs mustEqual 0
          // verify that the attribute types aren't affected by the constraints
          sft.getDescriptor("geom").getType.getBinding mustEqual classOf[org.locationtech.jts.geom.Point]
          sft.getDescriptor("tags").getType.getBinding mustEqual classOf[java.util.List[_]]
          sft.getDescriptor("props").getUserData.get("json") mustEqual "true"
          // verify that the flags are loaded from the database, and not just cached
          WithClose(datastore()) { ds2 =>
            nillable(ds2.getSchema(sft.getTypeName)) mustEqual expectedNillable
          }
          val info = TypeInfo(this.schema, sft)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val parents =
              Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions)
            foreach(parents)(table => notNullColumns(cx, table.name.raw) mustEqual required)
            val writes = children(cx, info.tables.writeAhead)
            writes must haveLength(1)
            notNullColumns(cx, writes.head) mustEqual required
            val types = strings(cx,
              "SELECT a.attname || ' ' || format_type(a.atttypid, a.atttypmod) FROM pg_attribute a " +
                  s"WHERE a.attrelid = ${info.tables.writeAhead.name.asRegclass} AND a.attnum > 0 ORDER BY a.attnum")
            types mustEqual Seq(
              "fid character varying",
              "name character varying",
              "tags character varying[]",
              "props jsonb",
              "age integer",
              "dtg timestamp without time zone",
              "geom geometry(Point,4326)"
            )
          }
        }
      }
    }

    "only make the default date not null by default" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-defaults") { sft =>
          foreach(sft.getAttributeDescriptors.asScala)(_.isNillable must beTrue)
          val info = TypeInfo(this.schema, sft)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            // the write ahead table doesn't have any constraints
            notNullColumns(cx, info.tables.writeAhead.name.raw) must beEmpty
            // the date is part of the primary key for everything else
            val tables =
              Seq(info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions).map(_.name.raw) ++
                  children(cx, info.tables.writeAhead)
            foreach(tables)(table => notNullColumns(cx, table) mustEqual Seq("dtg"))
          }
          // nulls are allowed, other than for the default date
          val feature = this.features(sft).head
          Seq("name", "props", "age", "geom").foreach(feature.setAttribute(_, null))
          write(ds, sft.getTypeName, Seq(feature))
          query(ds, sft.getTypeName).map(compFromDb) mustEqual Seq(compWithFid(feature, sft))
          val noDate = this.features(sft).last
          noDate.setAttribute("dtg", null)
          write(ds, sft.getTypeName, Seq(noDate)) must throwAn[Exception]
          query(ds, sft.getTypeName).map(_.getID) mustEqual Seq(feature.getID)
        }
      }
    }

    "reject null values for non-nillable attributes" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-writes", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          val valid = Seq.tabulate(3)(feature(sft, _))
          // nillable attributes can still be null
          valid.head.setAttribute("age", null)
          write(ds, typeName, valid)
          query(ds, typeName).map(compFromDb) mustEqual valid.map(compWithFid(_, sft))

          // appends
          foreach(required) { name =>
            val invalid = feature(sft, 5)
            invalid.setAttribute(name, null)
            write(ds, typeName, Seq(invalid)) must throwAn[Exception]
            // a failure rolls back the whole batch
            write(ds, typeName, Seq(feature(sft, 4), invalid)) must throwAn[Exception]
          }
          query(ds, typeName).map(compFromDb) mustEqual valid.map(compWithFid(_, sft))

          // updates through a feature store
          val store = ds.getFeatureSource(typeName)
          foreach(required) { name =>
            store.modifyFeatures(name, null, ECQL.toFilter("IN('fid1')")) must throwAn[Exception]
          }
          store.modifyFeatures("age", null, ECQL.toFilter("IN('fid1')"))
          valid(1).setAttribute("age", null)
          query(ds, typeName).map(compFromDb) mustEqual valid.map(compWithFid(_, sft))

          // updates through a feature writer
          foreach(required) { name =>
            def update(): Unit = {
              WithClose(new DefaultTransaction()) { tx =>
                try {
                  WithClose(ds.getFeatureWriter(typeName, ECQL.toFilter("IN('fid2')"), tx)) { writer =>
                    writer.hasNext must beTrue
                    writer.next().setAttribute(name, null)
                    writer.write()
                  }
                  tx.commit()
                } catch {
                  case e: Throwable => tx.rollback(); throw e
                }
              }
            }
            update() must throwAn[Exception]
          }
          query(ds, typeName).map(compFromDb) mustEqual valid.map(compWithFid(_, sft))

          // direct inserts into the view, which bypass any checks in the data store
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, sft)
            val values = Map(
              "fid"  -> "'fid9'",
              "name" -> "'name9'",
              "tags" -> "ARRAY['tag9']",
              "props" -> "'{}'::jsonb",
              "age"  -> "9",
              "dtg"  -> "now()",
              "geom" -> "ST_GeomFromText('POINT(0 9)', 4326)"
            )
            def insert(nulls: String*): Boolean = {
              val cols = values.keys.toSeq
              val vals = cols.map(c => if (nulls.contains(c)) { "NULL" } else { values(c) })
              val sql =
                s"INSERT INTO ${info.tables.view.name.qualified} (${cols.map(c => s""""$c"""").mkString(", ")}) " +
                    s"VALUES (${vals.mkString(", ")})"
              WithClose(cx.createStatement())(_.execute(sql))
            }
            foreach(required)(name => insert(name) must throwA[java.sql.SQLException])
            insert("age")
          }
          query(ds, typeName).map(_.getID) mustEqual valid.map(_.getID) ++ Seq("fid9")
        }
      }
    }

    "retain not null columns through partition maintenance" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-lifecycle", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          val features = Seq.tabulate(10)(feature(sft, _))
          write(ds, typeName, features)

          def verify(): org.specs2.execute.Result = {
            query(ds, typeName).map(compFromDb) mustEqual features.map(compWithFid(_, sft))
            query(ds, typeName, "name = 'name3'").map(_.getID) mustEqual Seq("fid3")
            query(ds, typeName, "bbox(geom,-1,6.5,1,10)").map(_.getID) mustEqual Seq("fid7", "fid8", "fid9")
          }

          verify()

          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, sft)
            def partitions(): Seq[String] =
              Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions)
                  .flatMap(children(cx, _))
            def checkNotNull(): org.specs2.execute.Result =
              foreach(partitions())(table => notNullColumns(cx, table) mustEqual required)

            // manually invoke the scheduled crons so we don't have to wait
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            count(cx, info.tables.view) mustEqual 10
            count(cx, info.tables.writeAhead) mustEqual 0
            count(cx, info.tables.writeAheadPartitions) must beGreaterThan(0)
            val partitioned = count(cx, info.tables.mainPartitions)
            partitioned must beGreaterThan(0)
            children(cx, info.tables.writeAheadPartitions) must not(beEmpty)
            children(cx, info.tables.mainPartitions) must not(beEmpty)
            checkNotNull()
            verify()

            // write time-latent data, which gets merged into the existing partitions
            val latent = Seq.tabulate(10)(i => feature(sft, i + 10)).map { f =>
              f.setAttribute("dtg", features(f.getAttribute("age").asInstanceOf[Int] - 10).getAttribute("dtg"))
              f
            }
            write(ds, typeName, latent)
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            count(cx, info.tables.view) mustEqual 20
            checkNotNull()

            // rebuild each partition, which sorts it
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
            count(cx, info.tables.view) mustEqual 20
            checkNotNull()

            // nulls are still rejected once the data has been partitioned
            val store = ds.getFeatureSource(typeName)
            foreach(features.map(_.getID)) { id =>
              foreach(required) { name =>
                store.modifyFeatures(name, null, ECQL.toFilter(s"IN('$id')")) must throwAn[Exception]
              }
            }
          }
          query(ds, typeName).map(_.getID) mustEqual Seq.tabulate(20)(i => s"fid$i").sorted
          query(ds, typeName, "age < 10").map(compFromDb) mustEqual features.map(compWithFid(_, sft))
        }
      }
    }

    "partition data when the write ahead table doesn't match the partition tables" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-drift", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, sft)
            // drop a constraint from the write ahead table, but not from the tables that the partitions are attached to
            WithClose(cx.createStatement()) { st =>
              st.execute(s"""ALTER TABLE ${info.tables.writeAhead.name.qualified} ALTER COLUMN "name" DROP NOT NULL""")
            }
            notNullColumns(cx, info.tables.writeAhead.name.raw) mustEqual required.filter(_ != "name")
            notNullColumns(cx, info.tables.mainPartitions.name.raw) mustEqual required

            write(ds, typeName, Seq.tabulate(10)(feature(sft, _)))
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            count(cx, info.tables.view) mustEqual 10
            count(cx, info.tables.mainPartitions) must beGreaterThan(0)
            // the partitions have the constraints of the table that they're attached to
            val partitions = Seq(info.tables.writeAheadPartitions, info.tables.mainPartitions).flatMap(children(cx, _))
            partitions must not(beEmpty)
            foreach(partitions)(table => notNullColumns(cx, table) mustEqual required)
          }
          query(ds, typeName).map(_.getID) mustEqual Seq.tabulate(10)(i => s"fid$i")
        }
      }
    }

    "retain not null columns when updating a schema" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-update", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          val features = Seq.tabulate(3)(feature(sft, _))
          write(ds, typeName, features)

          // new attributes must be nillable
          val unsupported = SimpleFeatureTypes.createType(typeName, s"$attributes,count:Long:nillable=false;$userData")
          ds.updateSchema(typeName, unsupported) must throwAn[UnsupportedOperationException]
          nillable(ds.getSchema(typeName)) mustEqual expectedNillable

          // updating the configuration, without creating a new generation
          val config = SimpleFeatureTypes.createType(typeName, s"$attributes;$userData,pg.partitions.max=10")
          ds.updateSchema(typeName, config)
          nillable(ds.getSchema(typeName)) mustEqual expectedNillable
          ds.getCurrentView(typeName) mustEqual typeName

          // round-trip the schema that is returned by the data store, to create a new generation
          val builder = new org.geotools.feature.simple.SimpleFeatureTypeBuilder()
          builder.init(ds.getSchema(typeName))
          builder.minOccurs(0).nillable(true).add("count", classOf[java.lang.Long])
          val added = builder.buildFeatureType()
          added.getUserData.putAll(ds.getSchema(typeName).getUserData)
          ds.updateSchema(typeName, added)

          val updated = ds.getSchema(typeName)
          nillable(updated) mustEqual expectedNillable + ("count" -> true)
          WithClose(datastore()) { ds2 =>
            nillable(ds2.getSchema(typeName)) mustEqual expectedNillable + ("count" -> true)
          }
          val view = ds.getCurrentView(typeName)
          view must not(beEqualTo(typeName))
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val info = TypeInfo(this.schema, SimpleFeatureTypes.renameSft(updated, view))
            val tables =
              Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions)
            foreach(tables)(table => notNullColumns(cx, table.name.raw) mustEqual required)
            foreach(children(cx, info.tables.writeAhead))(table => notNullColumns(cx, table) mustEqual required)
          }

          // nulls are rejected in the new generation
          foreach(required) { name =>
            val invalid = feature(updated, 5)
            invalid.setAttribute(name, null)
            write(ds, typeName, Seq(invalid)) must throwAn[Exception]
          }
          val more = Seq(3, 4).map(feature(updated, _))
          more.head.setAttribute("count", Long.box(3))
          write(ds, typeName, more)
          // nulls are rejected for the features in the previous generation
          val store = ds.getFeatureSource(typeName)
          foreach(required) { name =>
            store.modifyFeatures(name, null, ECQL.toFilter("IN('fid1')")) must throwAn[Exception]
          }
          val expected = features.map(compWithFid(_, sft) ++ Seq(null)) ++ more.map(compWithFid(_, updated))
          query(ds, typeName).map(compFromDb) mustEqual expected
        }
      }
    }

    "change whether attributes are nillable when updating a schema" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-change", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          val features = Seq.tabulate(3)(feature(sft, _))
          write(ds, typeName, features)

          def notNull(view: String): Seq[Seq[String]] = {
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val info = TypeInfo(this.schema, SimpleFeatureTypes.renameSft(ds.getSchema(typeName), view))
              val tables =
                Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions, info.tables.spillPartitions)
              val partitions = children(cx, info.tables.writeAhead)
              partitions must not(beEmpty)
              (tables.map(_.name.raw) ++ partitions).map(notNullColumns(cx, _))
            }
          }

          // make a required attribute nillable, and a nillable attribute required
          val spec =
            attributes.replace("name:String:nillable=false", "name:String").replace("age:Int", "age:Int:nillable=false")
          ds.updateSchema(typeName, SimpleFeatureTypes.createType(typeName, s"$spec;$userData"))

          val changed = expectedNillable ++ Map("name" -> true, "age" -> false)
          val updated = ds.getSchema(typeName)
          nillable(updated) mustEqual changed
          updated.getDescriptor("name").getMinOccurs mustEqual 0
          updated.getDescriptor("age").getMinOccurs mustEqual 1
          WithClose(datastore()) { ds2 =>
            nillable(ds2.getSchema(typeName)) mustEqual changed
          }
          // the change is made through a new generation, and the previous generation is not modified
          val view = ds.getCurrentView(typeName)
          view must not(beEqualTo(typeName))
          foreach(notNull(view))(_ mustEqual Seq("tags", "props", "age", "dtg", "geom"))
          foreach(notNull(typeName))(_ mustEqual required)

          // existing features are not affected
          query(ds, typeName).map(compFromDb) mustEqual features.map(compWithFid(_, sft))

          // new features are checked against the updated constraints
          val noAge = feature(updated, 3)
          noAge.setAttribute("age", null)
          write(ds, typeName, Seq(noAge)) must throwAn[Exception]
          val noName = feature(updated, 3)
          noName.setAttribute("name", null)
          write(ds, typeName, Seq(noName))
          query(ds, typeName).map(compFromDb) mustEqual (features ++ Seq(noName)).map(compWithFid(_, updated))
          query(ds, typeName, "name IS NULL").map(_.getID) mustEqual Seq("fid3")

          // existing features are checked against the updated constraints when they're modified
          val store = ds.getFeatureSource(typeName)
          store.modifyFeatures("age", null, ECQL.toFilter("IN('fid1')")) must throwAn[Exception]
          store.modifyFeatures("name", null, ECQL.toFilter("IN('fid1')"))
          features(1).setAttribute("name", null)
          query(ds, typeName).map(compFromDb) mustEqual (features ++ Seq(noName)).map(compWithFid(_, updated))

          // the same feature type doesn't create another generation
          ds.updateSchema(typeName, SimpleFeatureTypes.createType(typeName, s"$spec;$userData"))
          ds.getCurrentView(typeName) mustEqual view
          ds.updateSchema(typeName, ds.getSchema(typeName))
          ds.getCurrentView(typeName) mustEqual view
          // the default date can never be null, so changing whether it's nillable doesn't create another generation
          val nillableDtg = spec.replace("dtg:Date:nillable=false", "dtg:Date")
          ds.updateSchema(typeName, SimpleFeatureTypes.createType(typeName, s"$nillableDtg;$userData"))
          ds.getCurrentView(typeName) mustEqual view
          nillable(ds.getSchema(typeName)) mustEqual changed

          // change it back, along with adding an attribute - the existing features with nulls are not checked
          ds.updateSchema(typeName, SimpleFeatureTypes.createType(typeName, s"$attributes,count:Long;$userData"))
          val reverted = ds.getSchema(typeName)
          nillable(reverted) mustEqual expectedNillable + ("count" -> true)
          ds.getCurrentView(typeName) must not(beEqualTo(view))
          foreach(notNull(ds.getCurrentView(typeName)))(_ mustEqual required)
          query(ds, typeName).map(_.getID) mustEqual Seq("fid0", "fid1", "fid2", "fid3")
          query(ds, typeName, "name IS NULL").map(_.getID) mustEqual Seq("fid1", "fid3")
          // modifying a feature that doesn't satisfy the current constraints fails
          val current = ds.getFeatureSource(typeName)
          current.modifyFeatures("age", Int.box(10), ECQL.toFilter("IN('fid3')")) must throwAn[Exception]
          current.modifyFeatures(Array("name", "age"), Array[AnyRef]("name3", Int.box(10)), ECQL.toFilter("IN('fid3')"))
          query(ds, typeName, "name IS NULL").map(_.getID) mustEqual Seq("fid1")
          query(ds, typeName, "age = 10").map(_.getAttribute("name")) mustEqual Seq("name3")
        }
      }
    }

    "report non-nillable attributes in feature sources, readers and writers" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-types", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          write(ds, typeName, Seq.tabulate(3)(feature(sft, _)))
          def verify(ds: DataStore): org.specs2.execute.Result = {
            nillable(ds.getFeatureSource(typeName).getSchema) mustEqual expectedNillable
            nillable(ds.getFeatureSource(typeName).getFeatures.getSchema) mustEqual expectedNillable
            WithClose(ds.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)) { writer =>
              nillable(writer.getFeatureType) mustEqual expectedNillable
            }
            WithClose(ds.getFeatureWriter(typeName, Transaction.AUTO_COMMIT)) { writer =>
              nillable(writer.getFeatureType) mustEqual expectedNillable
            }
            val results = query(ds, typeName)
            results must haveLength(3)
            foreach(results)(f => nillable(f.getFeatureType) mustEqual expectedNillable)
          }
          verify(ds)
          // verify that the flags are loaded from the database, and not just cached
          WithClose(datastore())(verify)
        }
      }
    }

    "enforce non-nillable attributes with visibilities" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-vis", s"$notNullSpec,pg.vis.enabled=true") { sft =>
          val typeName = sft.getTypeName
          sft.indexOf(PartitionedPostgisDialect.VisCol) mustEqual -1
          nillable(sft) mustEqual expectedNillable
          nillable(ds.getFeatureSource(typeName).getSchema) mustEqual expectedNillable
          val info = TypeInfo(this.schema, sft)
          def visible(i: Int): ScalaSimpleFeature = {
            val f = feature(sft, i)
            SecurityUtils.setFeatureVisibility(f, "user")
            f
          }
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            // note: the visibility column is not affected
            foreach(tables(cx, info))(table => notNullColumns(cx, table) mustEqual required)
            write(ds, typeName, Seq.tabulate(3)(visible))
            foreach(required) { name =>
              val invalid = visible(5)
              invalid.setAttribute(name, null)
              write(ds, typeName, Seq(invalid)) must throwAn[Exception]
            }
            count(cx, info.tables.writeAhead) mustEqual 3
          }
        }
      }
    }

    "reject null values written through a feature store" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "not-null-store", notNullSpec) { sft =>
          val typeName = sft.getTypeName
          val store = ds.getFeatureSource(typeName)
          foreach(required) { name =>
            val invalid = feature(sft, 5)
            invalid.setAttribute(name, null)
            store.addFeatures(new ListFeatureCollection(sft, Seq[SimpleFeature](invalid).asJava)) must throwAn[Exception]
          }
          query(ds, typeName) must beEmpty
          val valid = Seq.tabulate[SimpleFeature](3)(feature(sft, _))
          // nillable attributes can still be null
          valid.head.setAttribute("age", null)
          store.addFeatures(new ListFeatureCollection(sft, valid.asJava))
          query(ds, typeName).map(_.getAttribute("name")) must containTheSameElementsAs(Seq("name0", "name1", "name2"))
          query(ds, typeName, "age IS NULL").map(_.getAttribute("name")) mustEqual Seq("name0")
        }
      }
    }

    "retain not null columns when upgrading or renaming a schema" in {
      WithClose(datastore()) { ds =>
        val sft = this.sft("not-null-upgrade", notNullSpec)
        this.sft("not-null-upgrade-renamed") // reserve the name
        ds.createSchema(sft)
        var typeName = sft.getTypeName
        try {
          val info = TypeInfo(this.schema, ds.getSchema(typeName))
          def verify(): org.specs2.execute.Result = {
            val schema = ds.getSchema(typeName)
            nillable(schema) mustEqual expectedNillable
            nillable(ds.getFeatureSource(typeName).getSchema) mustEqual expectedNillable
            // the existing tables are still used
            ds.getCurrentView(typeName) mustEqual sft.getTypeName
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              foreach(tables(cx, info))(table => notNullColumns(cx, table) mustEqual required)
            }
            foreach(required) { name =>
              val invalid = feature(schema, 5)
              invalid.setAttribute(name, null)
              write(ds, typeName, Seq(invalid)) must throwAn[Exception]
            }
            query(ds, typeName) must beEmpty
          }
          verify()
          // note: all the attributes are nillable in the feature type passed in, but attributes are ignored in an upgrade
          ds.upgrade(SimpleFeatureTypes.createType(typeName, s"${attributes.replace(":nillable=false", "")};$userData"))
          verify()
          // rename
          val renamed = SimpleFeatureTypes.createType(s"$typeName-renamed", notNullSpec)
          ds.updateSchema(typeName, renamed)
          typeName = renamed.getTypeName
          verify()
        } finally {
          ds.removeSchema(typeName)
        }
      }
    }

    "require geometries other than the default geometry" in {
      val geoms = Seq(
        "not-null-geom-after"  -> "*geom:Point:srid=4326,other:Point:srid=4326:nillable=false",
        "not-null-geom-before" -> "other:Point:srid=4326:nillable=false,*geom:Point:srid=4326"
      )
      foreach(geoms) { case (name, geoms) =>
        WithClose(datastore()) { ds =>
          testSchema(ds, name, s"name:String,age:Int,dtg:Date,$geoms;$userData") { sft =>
            val typeName = sft.getTypeName
            sft.getGeometryDescriptor.getLocalName mustEqual "geom"
            nillable(sft) mustEqual Map("name" -> true, "age" -> true, "dtg" -> true, "geom" -> true, "other" -> false)
            nillable(ds.getFeatureSource(typeName).getSchema) mustEqual nillable(sft)
            val info = TypeInfo(this.schema, sft)
            // a feature with both geometries
            def feature(i: Int): ScalaSimpleFeature = {
              val f = this.feature(sft, i)
              f.setAttribute("other", f.getAttribute("geom"))
              f
            }
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              notNullColumns(cx, info.tables.writeAhead.name.raw) mustEqual Seq("other")
              foreach(tables(cx, info).drop(1))(table => notNullColumns(cx, table) mustEqual Seq("dtg", "other"))
              val columnType = strings(cx,
                "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a " +
                    s"WHERE a.attrelid = ${info.tables.writeAhead.name.asRegclass} AND a.attname = 'other'")
              columnType mustEqual Seq("geometry(Point,4326)")

              val invalid = feature(10)
              invalid.setAttribute("other", null)
              write(ds, typeName, Seq(invalid)) must throwAn[Exception]
              query(ds, typeName) must beEmpty

              // the default geometry isn't required
              val features = Seq.tabulate(10)(feature)
              features.head.setAttribute("geom", null)
              write(ds, typeName, features)

              // partitions can be created with the constraint
              WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
              WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
              count(cx, info.tables.writeAhead) mustEqual 0
              count(cx, info.tables.mainPartitions) must beGreaterThan(0)
              val partitions = Seq(info.tables.writeAheadPartitions, info.tables.mainPartitions).flatMap(children(cx, _))
              partitions must not(beEmpty)
              foreach(partitions)(table => notNullColumns(cx, table) mustEqual Seq("dtg", "other"))
            }
            val results = query(ds, typeName)
            results.map(_.getID) mustEqual Seq.tabulate(10)(i => s"fid$i")
            foreach(results) { f =>
              f.getAttribute("other") must not(beNull)
              f.getDefaultGeometry mustEqual f.getAttribute("geom")
            }
            query(ds, typeName, "geom IS NULL").map(_.getID) mustEqual Seq("fid0")
          }
        }
      }
    }
  }
}
