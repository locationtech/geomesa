/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis

import org.geotools.api.data._
import org.geotools.api.feature.`type`.AttributeDescriptor
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.data.DefaultTransaction
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.feature.AttributeTypeBuilder
import org.geotools.feature.simple.SimpleFeatureTypeBuilder
import org.geotools.util.factory.Hints
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
import org.locationtech.geomesa.gt.partition.postgis.dialect._
import org.locationtech.geomesa.gt.partition.postgis.dialect.procedures._
import org.locationtech.geomesa.security.SecurityUtils
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose

import java.sql.{Connection, SQLException}

/**
 * Tests that the default geometry of a feature type is required in every feature
 */
class PartitionedPostgisDataStoreRequiredGeometryTest extends TestWithSharedPostgisContainer {

  import scala.collection.JavaConverters._

  // note: attributes created from a spec string are nillable
  private val twoGeomSpec = spec.replace("*geom:Point:srid=4326", "*geom:Point:srid=4326,other:Point:srid=4326")
  private val secondGeomSpec = spec.replace("*geom:Point:srid=4326", "other:Point:srid=4326,*geom:Point:srid=4326")

  private def nullable(d: AttributeDescriptor): Boolean = d.getMinOccurs <= 0 || d.isNillable

  // features with a null value for an attribute
  private def withNull(sft: SimpleFeatureType, attribute: String): Seq[SimpleFeature] = {
    features(sft).map { f =>
      f.setAttribute(attribute, null)
      f
    }
  }

  // copies of features with different ids
  private def withPrefix(prefix: String, features: Seq[SimpleFeature]): Seq[SimpleFeature] = {
    features.map { f =>
      val copy = ScalaSimpleFeature.copy(f)
      copy.setId(s"$prefix-${f.getID}")
      copy.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
      copy
    }
  }

  private def messages(e: Throwable): Seq[String] =
    if (e == null) { Seq.empty } else { Seq(String.valueOf(e.getMessage)) ++ messages(e.getCause) }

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

  private def query(ds: DataStore, typeName: String): Seq[SimpleFeature] =
    WithClose(CloseableIterator(ds.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT))) { reader =>
      reader.toList.sortBy(_.getID)
    }

  // the tables that hold rows for a feature type, including the current write ahead partition
  private def tables(cx: Connection, info: TypeInfo): Seq[TableIdentifier] = {
    val writeAhead =
      WithClose(cx.createStatement()) { st =>
        val sql =
          "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid " +
              s"WHERE i.inhparent = ${info.tables.writeAhead.name.asRegclass}"
        WithClose(st.executeQuery(sql)) { rs =>
          Iterator.continually(rs).takeWhile(_.next()).map(r => TableIdentifier(this.schema, r.getString(1))).toList
        }
      }
    writeAhead must not(beEmpty)
    Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions,
      info.tables.spillPartitions).map(_.name) ++ writeAhead
  }

  // whether a column has a not-null constraint
  private def notNull(cx: Connection, table: TableIdentifier, column: String): Boolean = {
    val sql = s"SELECT attnotnull FROM pg_attribute WHERE attrelid = ${table.asRegclass} AND attname = '$column'"
    WithClose(cx.createStatement()) { st =>
      WithClose(st.executeQuery(sql)) { rs =>
        rs.next() must beTrue
        rs.getBoolean(1)
      }
    }
  }

  // the type of a column, including any type modifiers
  private def columnType(cx: Connection, table: TableIdentifier, column: String): String = {
    val sql =
      s"SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = ${table.asRegclass} AND attname = '$column'"
    WithClose(cx.createStatement()) { st =>
      WithClose(st.executeQuery(sql)) { rs =>
        rs.next() must beTrue
        rs.getString(1)
      }
    }
  }

  // gets the type info for the current generation of a feature type
  private def typeInfo(ds: PartitionedPostgisDataStore, typeName: String): TypeInfo =
    TypeInfo(this.schema, SimpleFeatureTypes.renameSft(ds.getSchema(typeName), ds.getCurrentView(typeName)))

  // adds an attribute to a feature type, creating a new generation
  private def addAttribute(ds: DataStore, typeName: String): Unit = {
    val builder = new SimpleFeatureTypeBuilder()
    builder.init(ds.getSchema(typeName))
    builder.add("added", classOf[String])
    val update = builder.buildFeatureType()
    update.getUserData.putAll(ds.getSchema(typeName).getUserData)
    ds.updateSchema(typeName, update)
  }

  // removes the constraint on a column, to mimic a feature type that was created before the default geometry was required
  private def dropNotNull(ds: PartitionedPostgisDataStore, info: TypeInfo, column: String): Unit = {
    WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
      // note: the write ahead partitions inherit the change from the write ahead table
      val tables = Seq(info.tables.writeAhead, info.tables.writeAheadPartitions, info.tables.mainPartitions,
        info.tables.spillPartitions)
      WithClose(cx.createStatement()) { st =>
        tables.foreach(t => st.execute(s"""ALTER TABLE ${t.name.qualified} ALTER COLUMN "$column" DROP NOT NULL"""))
      }
    }
  }

  "PartitionedPostgisDataStore" should {

    "create the default geometry as not null" in {
      WithClose(datastore()) { ds =>
        val typeName = "required-geom-create"
        // verify that the attribute is nillable in the feature type being created
        nullable(SimpleFeatureTypes.createType(typeName, spec).getGeometryDescriptor) must beTrue
        testSchema(ds, typeName) { sft =>
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            foreach(tables(cx, TypeInfo(this.schema, sft))) { table =>
              notNull(cx, table, "geom") must beTrue
              columnType(cx, table, "geom") mustEqual "geometry(Point,4326)"
            }
          }
          // the flag used to load the constraint isn't exposed
          sft.getGeometryDescriptor.getUserData.asScala.keys must not(contain(PartitionedPostgisDialect.RequiredKey: AnyRef))
        }
      }
    }

    "report the default geometry as required" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-schema") { sft =>
          def verify(sft: SimpleFeatureType) = {
            sft.getGeometryDescriptor.getLocalName mustEqual "geom"
            sft.getGeometryDescriptor.isNillable must beFalse
            sft.getGeometryDescriptor.getMinOccurs mustEqual 1
            // other attributes are not affected
            foreach(Seq("name", "props", "age", "dtg"))(a => nullable(sft.getDescriptor(a)) must beTrue)
          }
          verify(sft)
          verify(ds.getSchema(sft.getTypeName))
          verify(ds.getFeatureSource(sft.getTypeName).getSchema)
          writeFeatures(ds, sft)
          val results = query(ds, sft.getTypeName)
          results must haveLength(10)
          foreach(results)(f => verify(f.getFeatureType))
          WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT))(w => verify(w.getFeatureType))
          // verify that the constraint is loaded from the database
          WithClose(datastore()) { ds2 =>
            verify(ds2.getSchema(sft.getTypeName))
            verify(ds2.getFeatureSource(sft.getTypeName).getSchema)
            foreach(query(ds2, sft.getTypeName))(f => verify(f.getFeatureType))
          }
        }
      }
    }

    "report the default geometry as required with visibilities" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-vis", s"$spec,pg.vis.enabled=true") { sft =>
          def verify(sft: SimpleFeatureType) = {
            sft.indexOf(PartitionedPostgisDialect.VisCol) mustEqual -1
            nullable(sft.getGeometryDescriptor) must beFalse
          }
          verify(sft)
          verify(ds.getFeatureSource(sft.getTypeName).getSchema)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            foreach(tables(cx, TypeInfo(this.schema, sft)))(notNull(cx, _, "geom") must beTrue)
          }
          def visible(features: Seq[SimpleFeature]): Seq[SimpleFeature] =
            features.map { f => SecurityUtils.setFeatureVisibility(f, "user"); f }
          write(ds, sft.getTypeName, visible(features(sft)))
          write(ds, sft.getTypeName, visible(withPrefix("null", withNull(sft, "geom")))) must throwAn[Exception]
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            count(cx, TypeInfo(this.schema, sft).tables.writeAhead) mustEqual 10
          }
        }
      }
    }

    "reject features without a default geometry" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-write") { sft =>
          // the jdbc store checks the feature type, and fails before the features are sent to the database
          write(ds, sft.getTypeName, withNull(sft, "geom")) must throwAn[Exception].like { case e =>
            messages(e) must contain(beMatching("(?is).*null value.*not null column geom.*"))
          }
          query(ds, sft.getTypeName) must beEmpty
          // the database rejects anything that doesn't go through the data store
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.createStatement()) { st =>
              val insert = s"""INSERT INTO "${sft.getTypeName}" ("fid", "dtg") VALUES ('sql', now())"""
              st.execute(insert) must throwA[SQLException].like { case e =>
                e.getMessage must beMatching("(?is).*null value in column \"geom\".*violates not-null constraint.*")
              }
            }
          }
          query(ds, sft.getTypeName) must beEmpty
          // the feature store rejects them, too
          val collection = new ListFeatureCollection(sft, withNull(sft, "geom").asJava)
          ds.getFeatureSource(sft.getTypeName).addFeatures(collection) must throwAn[Exception]
          query(ds, sft.getTypeName) must beEmpty
          // an existing feature can't be updated to remove the geometry
          writeFeatures(ds, sft)
          def update(): Unit = {
            WithClose(ds.getFeatureWriter(sft.getTypeName, Filter.INCLUDE, Transaction.AUTO_COMMIT)) { writer =>
              while (writer.hasNext) {
                writer.next().setAttribute("geom", null)
                writer.write()
              }
            }
          }
          update() must throwAn[Exception]
          val results = query(ds, sft.getTypeName)
          results must haveLength(10)
          foreach(results)(_.getDefaultGeometry must not(beNull))
        }
      }
    }

    "create partitions with the default geometry as not null" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-partitions") { sft =>
          val info = TypeInfo(this.schema, sft)
          val features = writeFeatures(ds, sft)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            def call(procedure: String): Unit = WithClose(cx.prepareCall(s"call $procedure;"))(_.execute())
            def children(parent: TableConfig): Seq[TableIdentifier] = {
              val sql =
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid " +
                    s"WHERE i.inhparent = ${parent.name.asRegclass} ORDER BY 1"
              WithClose(cx.createStatement()) { st =>
                WithClose(st.executeQuery(sql)) { rs =>
                  Iterator.continually(rs).takeWhile(_.next()).map(r => TableIdentifier(this.schema, r.getString(1))).toList
                }
              }
            }
            def verify(partitions: Seq[TableIdentifier]) = {
              partitions must not(beEmpty)
              foreach(partitions) { partition =>
                notNull(cx, partition, "geom") must beTrue
                columnType(cx, partition, "geom") mustEqual "geometry(Point,4326)"
              }
            }

            // the features span 20 to 200 minutes ago, so there are both main and write ahead partitions
            call(s"${RollWriteAheadLog.name(info).quoted}()")
            call(s"${PartitionMaintenance.name(info).quoted}()")
            verify(children(info.tables.writeAheadPartitions))
            val partitioned = children(info.tables.mainPartitions)
            verify(partitioned)

            // main partitions are also created by merging the write ahead partitions, once they age past the cutoff
            call(s"${MergeWriteAheadPartitions.name(info).quoted}(now()::timestamp + interval '3 hours')")
            val merged = children(info.tables.mainPartitions)
            merged.length must beGreaterThan(partitioned.length)
            verify(merged)
            count(cx, info.tables.mainPartitions) mustEqual features.length

            // compacting a partition re-creates it
            val date = new java.sql.Timestamp(features.last.getAttribute("dtg").asInstanceOf[java.util.Date].getTime)
            WithClose(cx.prepareCall(s"call ${CompactPartitions.name(info).quoted}(?);")) { st =>
              st.setTimestamp(1, date)
              st.execute()
            }
            children(info.tables.mainPartitions) mustEqual merged
            verify(merged)
            count(cx, info.tables.mainPartitions) mustEqual features.length
          }
          query(ds, sft.getTypeName).map(compFromDb) mustEqual features.sortBy(_.getID).map(compWithFid(_, sft))
        }
      }
    }

    "allow nulls in geometries other than the default geometry" in {
      foreach(Seq("required-geom-other" -> twoGeomSpec, "required-geom-second" -> secondGeomSpec)) { case (typeName, spec) =>
        WithClose(datastore()) { ds =>
          testSchema(ds, typeName, spec) { sft =>
            sft.getGeometryDescriptor.getLocalName mustEqual "geom"
            nullable(sft.getGeometryDescriptor) must beFalse
            nullable(sft.getDescriptor("other")) must beTrue
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val info = typeInfo(ds, sft.getTypeName)
              info.cols.geom.map(_.raw) must beSome("geom")
              foreach(tables(cx, info)) { table =>
                notNull(cx, table, "geom") must beTrue
                notNull(cx, table, "other") must beFalse
              }
            }
            write(ds, sft.getTypeName, withNull(sft, "other"))
            val results = query(ds, sft.getTypeName)
            results must haveLength(10)
            foreach(results) { f =>
              f.getAttribute("other") must beNull
              f.getAttribute("geom") must not(beNull)
              f.getDefaultGeometry mustEqual f.getAttribute("geom")
              nullable(f.getFeatureType.getGeometryDescriptor) must beFalse
            }
            // the default geometry is still required
            val missing = features(sft).map { f =>
              f.setAttribute("other", f.getAttribute("geom"))
              f.setAttribute("geom", null)
              f
            }
            write(ds, sft.getTypeName, withPrefix("null", missing)) must throwAn[Exception]
            query(ds, sft.getTypeName) must haveLength(10)
          }
        }
      }
    }

    "follow the nillable flag for geometries other than the default geometry" in {
      WithClose(datastore()) { ds =>
        val typeName = "required-geom-other-required"
        val nillable = sft(typeName, twoGeomSpec)
        val other = new AttributeTypeBuilder()
        other.init(nillable.getDescriptor("other"))
        other.setNillable(false)
        other.setMinOccurs(1)
        val builder = new SimpleFeatureTypeBuilder()
        builder.init(nillable)
        builder.set("other", other.buildDescriptor("other", nillable.getDescriptor("other").getType))
        val create = builder.buildFeatureType()
        create.getUserData.putAll(nillable.getUserData)
        nullable(create.getDescriptor("other")) must beFalse
        ds.createSchema(create)
        try {
          val sft = ds.getSchema(typeName)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            foreach(tables(cx, TypeInfo(this.schema, sft))) { table =>
              notNull(cx, table, "geom") must beTrue
              notNull(cx, table, "other") must beTrue
              columnType(cx, table, "other") mustEqual "geometry(Point,4326)"
            }
          }
          write(ds, typeName, withNull(sft, "other")) must throwAn[Exception]
          query(ds, typeName) must beEmpty
          // partitions can be created for columns that are not null
          val features = this.features(sft).map { f =>
            f.setAttribute("other", f.getAttribute("geom"))
            f
          }
          write(ds, typeName, features)
          val info = TypeInfo(this.schema, sft)
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(info).quoted}();"))(_.execute())
            WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(info).quoted}();"))(_.execute())
            count(cx, info.tables.mainPartitions) must beGreaterThan(0)
            count(cx, info.tables.writeAhead) mustEqual 0
          }
          query(ds, typeName) must haveLength(10)
        } finally {
          ds.removeSchema(typeName)
        }
      }
    }

    "keep the default geometry required when adding attributes" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-update") { sft =>
          val typeName = sft.getTypeName
          writeFeatures(ds, sft)
          val original = TypeInfo(this.schema, sft)
          // note: the default geometry is nillable in the update
          val update = {
            val builder = new SimpleFeatureTypeBuilder()
            builder.init(SimpleFeatureTypes.createType(typeName, spec))
            builder.add("added", classOf[String])
            val update = builder.buildFeatureType()
            update.getUserData.putAll(sft.getUserData)
            update
          }
          nullable(update.getGeometryDescriptor) must beTrue
          ds.updateSchema(typeName, update)
          def verify(ds: PartitionedPostgisDataStore) = {
            val updated = ds.getSchema(typeName)
            updated.getAttributeDescriptors.asScala.map(_.getLocalName) must contain("added")
            nullable(updated.getGeometryDescriptor) must beFalse
            nullable(ds.getFeatureSource(typeName).getSchema.getGeometryDescriptor) must beFalse
            val info = typeInfo(ds, typeName)
            info.tables.view.name.raw must not(beEqualTo(original.tables.view.name.raw))
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              foreach(tables(cx, info) ++ tables(cx, original))(notNull(cx, _, "geom") must beTrue)
            }
            write(ds, typeName, withPrefix("null", withNull(updated, "geom"))) must throwAn[Exception]
            val results = query(ds, typeName)
            results must haveLength(10)
            foreach(results)(f => nullable(f.getFeatureType.getGeometryDescriptor) must beFalse)
          }
          verify(ds)
          WithClose(datastore())(verify)
          // a second generation, based off the feature type that was loaded from the database
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(ds.getSchema(typeName))
          builder.add("added2", classOf[String])
          val second = builder.buildFeatureType()
          second.getUserData.putAll(ds.getSchema(typeName).getUserData)
          ds.updateSchema(typeName, second)
          nullable(ds.getSchema(typeName).getGeometryDescriptor) must beFalse
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            foreach(tables(cx, typeInfo(ds, typeName)))(notNull(cx, _, "geom") must beTrue)
          }
        }
      }
    }

    "keep the default geometry required when upgrading or renaming" in {
      WithClose(datastore()) { ds =>
        val sft = this.sft("required-geom-upgrade")
        this.sft("required-geom-upgrade-renamed") // reserve the name
        ds.createSchema(sft)
        var typeName = sft.getTypeName
        try {
          val info = TypeInfo(this.schema, ds.getSchema(typeName))
          def verify() = {
            nullable(ds.getSchema(typeName).getGeometryDescriptor) must beFalse
            nullable(ds.getFeatureSource(typeName).getSchema.getGeometryDescriptor) must beFalse
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              foreach(tables(cx, info))(notNull(cx, _, "geom") must beTrue)
            }
            write(ds, typeName, withNull(ds.getSchema(typeName), "geom")) must throwAn[Exception]
            query(ds, typeName) must beEmpty
          }
          verify()
          // note: the default geometry is nillable in the feature type passed in
          ds.upgrade(SimpleFeatureTypes.createType(typeName, spec))
          verify()
          // update the configuration, which re-creates the procedures
          val config = SimpleFeatureTypes.createType(typeName, spec)
          config.getUserData.put(SftUserData.MaxPartitions.key, "5")
          ds.updateSchema(typeName, config)
          SftUserData.MaxPartitions.get(ds.getSchema(typeName)) must beSome(5)
          verify()
          // rename
          val renamed = SimpleFeatureTypes.createType(s"$typeName-renamed", spec)
          ds.updateSchema(typeName, renamed)
          typeName = renamed.getTypeName
          verify()
        } finally {
          ds.removeSchema(typeName)
        }
      }
    }

    "not require the default geometry for existing tables that allow nulls" in {
      WithClose(datastore()) { ds =>
        testSchema(ds, "required-geom-legacy") { sft =>
          val typeName = sft.getTypeName
          val original = TypeInfo(this.schema, sft)
          dropNotNull(ds, original, "geom")
          WithClose(datastore()) { ds =>
            val legacy = ds.getSchema(typeName)
            nullable(legacy.getGeometryDescriptor) must beTrue
            nullable(ds.getFeatureSource(typeName).getSchema.getGeometryDescriptor) must beTrue
            write(ds, typeName, withNull(legacy, "geom"))
            query(ds, typeName).map(_.getDefaultGeometry) mustEqual Seq.fill(10)(null)
            // upgrading doesn't alter the existing tables
            ds.upgrade(legacy)
            nullable(ds.getSchema(typeName).getGeometryDescriptor) must beTrue
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              foreach(tables(cx, original))(notNull(cx, _, "geom") must beFalse)
              // partition maintenance still works for features without a geometry
              WithClose(cx.prepareCall(s"call ${RollWriteAheadLog.name(original).quoted}();"))(_.execute())
              WithClose(cx.prepareCall(s"call ${PartitionMaintenance.name(original).quoted}();"))(_.execute())
              count(cx, original.tables.mainPartitions) must beGreaterThan(0)
              count(cx, original.tables.writeAhead) mustEqual 0
            }
            query(ds, typeName).map(_.getDefaultGeometry) mustEqual Seq.fill(10)(null)
            // a new generation doesn't start requiring the geometry, as the existing features may not have one
            addAttribute(ds, typeName)
            val updated = ds.getSchema(typeName)
            updated.getAttributeDescriptors.asScala.map(_.getLocalName) must contain("added")
            nullable(updated.getGeometryDescriptor) must beTrue
            val info = typeInfo(ds, typeName)
            info.tables.view.name.raw must not(beEqualTo(original.tables.view.name.raw))
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              foreach(tables(cx, info) ++ tables(cx, original))(notNull(cx, _, "geom") must beFalse)
            }
            write(ds, typeName, withPrefix("more", withNull(updated, "geom")))
            // existing features can be updated through the new generation, which moves them into it
            WithClose(ds.getFeatureWriter(typeName, Filter.INCLUDE, Transaction.AUTO_COMMIT)) { writer =>
              while (writer.hasNext) {
                writer.next().setAttribute("added", "updated")
                writer.write()
              }
            }
            val results = query(ds, typeName)
            results must haveLength(20)
            foreach(results) { f =>
              f.getDefaultGeometry must beNull
              f.getAttribute("added") mustEqual "updated"
            }
          }
        }
      }
    }
  }
}
