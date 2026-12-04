/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.iceberg

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.schema.Type.Repetition
import org.geotools.api.data.Query
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.FileSystemStorageTest.{IcebergRestContainer, SeaweedFsContainer}
import org.locationtech.geomesa.fs.storage.core.fs.S3ObjectStore
import org.locationtech.geomesa.fs.storage.core.parquet.s3.S3InputFile
import org.locationtech.geomesa.fs.storage.core.{FileSystemStorage, StorageCatalog}
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.io.WithClose
import org.specs2.mutable.SpecificationWithJUnit
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.containers.Network

import java.net.URI
import java.util.concurrent.atomic.AtomicInteger

/**
 * Tests for non-nillable attributes, which are stored as required columns
 */
class IcebergRequiredColumnsTest extends SpecificationWithJUnit with BeforeAfterAll {

  import scala.collection.JavaConverters._

  private val paths = new AtomicInteger()

  private val network = Network.newNetwork()

  private val s3 = new SeaweedFsContainer().withNetwork(network)

  private val iceberg = new IcebergRestContainer().withNetwork(network)

  private lazy val s3Conf = Map(
    "fs.s3.region" -> "us-east-1",
    "fs.s3.endpoint" -> s3.getS3URL,
    "fs.s3.access-key-id" -> "admin",
    "fs.s3.secret-access-key" -> "admin",
    "fs.s3.force-path-style" -> "true",
  )

  private val structuralType =
    """{"type":"record","name":"properties","fields":[{"name":"count","type":"int"},{"name":"name","type":"string"}]}"""

  private val spec =
    "name:String:nillable=false,age:Int,tags:List[String]:nillable=false," +
        s"json:String:json=true:json-schema='$structuralType':nillable=false,props:String:json=true:nillable=false," +
        "height:Double,*geom:Point:srid=4326:nillable=false,dtg:Date:nillable=false"

  private val sft = SimpleFeatureTypes.createType("required-test", spec)

  private val required = Seq("name", "tags", "json", "props", "geom", "dtg")
  private val optional = Seq("age", "height")

  private def feature(sft: SimpleFeatureType, i: Int): ScalaSimpleFeature = {
    val sf = new ScalaSimpleFeature(sft, i.toString)
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf.setAttribute("name", s"name$i")
    sf.setAttribute("age", s"$i")
    sf.setAttribute("tags", java.util.Collections.singletonList(s"tag$i"))
    sf.setAttribute("json", s"""{"count":$i,"name":"${i}name"}""")
    if (sft.indexOf("props") != -1) {
      sf.setAttribute("props", s"""{"count":$i}""")
    }
    sf.setAttribute("height", s"$i.5")
    sf.setAttribute("geom", s"POINT(4${i % 10} 5${i % 10})")
    sf.setAttribute("dtg", f"2014-01-${(i % 28) + 1}%02dT00:00:01.000Z")
    sf
  }

  private val features = Seq.tabulate(10)(feature(sft, _))

  override def beforeAll(): Unit = {
    s3.start()
    iceberg.start()
  }

  override def afterAll(): Unit = {
    iceberg.stop()
    s3.stop()
    network.close()
  }

  // make a valid, unique namespace for each test
  private def newPath(): Map[String, String] = {
    val path = f"${paths.getAndIncrement()}%03d"
    s3Conf ++ Map(
      "type" -> "rest",
      "uri" -> s"http://${iceberg.getHost}:${iceberg.getFirstMappedPort}/",
      "iceberg.namespace" -> path,
    )
  }

  private def withCatalog[T](
      partitions: Seq[String] = Seq("z2:bits=8", "day"),
      sft: SimpleFeatureType = this.sft)(
      fn: StorageCatalog => T): T = {
    WithClose(StorageCatalog(newPath())) { catalog =>
      WithClose(catalog.create(sft, partitions)) { storage =>
        WithClose(storage.getMultiPartitionWriter())(writer => Seq.tabulate(10)(feature(sft, _)).foreach(writer.write))
      }
      fn(catalog)
    }
  }

  private def write(storage: FileSystemStorage, features: SimpleFeature*): Unit =
    WithClose(storage.getMultiPartitionWriter())(writer => features.foreach(writer.write))

  private def query(storage: FileSystemStorage, filter: String = "INCLUDE"): Seq[Seq[AnyRef]] = {
    val query = new Query(storage.sft.getTypeName, ECQL.toFilter(filter))
    comp(CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList)
  }

  // gets the id and attributes of each feature, for comparisons
  // note: variants aren't read back as strings, so we only check if they're null
  private def comp(features: Seq[SimpleFeature]): Seq[Seq[AnyRef]] = {
    features.sortBy(_.getID).map { feature =>
      Seq[AnyRef](feature.getID) ++ feature.getFeatureType.getAttributeDescriptors.asScala.map { d =>
        feature.getAttribute(d.getLocalName) match {
          case null => null
          case _ if d.getLocalName == "props" => "<variant>"
          case v => v
        }
      }
    }
  }

  private def nillable(sft: SimpleFeatureType): Map[String, Boolean] =
    sft.getAttributeDescriptors.asScala.map(d => d.getLocalName -> d.isNillable).toMap

  // whether each (top-level) iceberg column is optional
  private def columns(storage: FileSystemStorage): Map[String, Boolean] =
    storage.table.schema().columns().asScala.map(c => c.name() -> c.isOptional).toMap

  private val expectedNillable = (required.map(_ -> false) ++ optional.map(_ -> true)).toMap

  private val expectedColumns =
    expectedNillable ++ Map("__fid__" -> false, "__vis__" -> true, "__geom_bbox__" -> false, "__geom_z2__" -> false)

  private def descriptor(name: String, nillable: Boolean) = {
    val attribute = spec.split(",(?=[*a-z]+:)").find(_.replace("*", "").startsWith(s"$name:")).get.replace(":nillable=false", "")
    SimpleFeatureTypes.createDescriptor(if (nillable) { attribute } else { s"$attribute:nillable=false" })
  }

  "FileSystemStorage" should {

    "create required columns for non-nillable attributes" in {
      withCatalog() { catalog =>
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable
          columns(storage) mustEqual expectedColumns
          // the data files are written with required columns
          val files = storage.metadata.files().scan().map(_.file().location())
          files must not(beEmpty)
          WithClose(S3ObjectStore(s3Conf)) { fs =>
            foreach(files) { f =>
              val schema = WithClose(ParquetFileReader.open(new S3InputFile(fs, URI.create(f))))(_.getFooter.getFileMetaData.getSchema)
              val repetitions = schema.getFields.asScala.map(f => f.getName -> (f.getRepetition == Repetition.OPTIONAL)).toMap
              repetitions mustEqual expectedColumns
            }
          }
          query(storage) mustEqual comp(features)
          foreach(required)(name => query(storage, s"$name IS NULL") must beEmpty)
          // a json null is considered a null, for both structural types and variants
          foreach(Seq("json", "props")) { name =>
            foreach(Seq("null", " null\n")) { value =>
              val invalid = feature(sft, 10)
              invalid.setAttribute(name, value)
              write(storage, invalid) must throwAn[IllegalArgumentException](s"required attribute '$name'")
            }
          }
          query(storage) mustEqual comp(features)
        }
      }
    }

    "create optional columns by default" in {
      val sft = SimpleFeatureTypes.createType("optional-test", spec.replace(":nillable=false", ""))
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq.empty)) { storage =>
          foreach(sft.getAttributeDescriptors.asScala)(_.isNillable must beTrue)
          columns(storage) mustEqual expectedColumns.map { case (k, v) => k -> (v || k != "__fid__") }
          val nulls = new ScalaSimpleFeature(sft, "nulls")
          write(storage, nulls)
          query(storage) mustEqual Seq(Seq("nulls") ++ Seq.fill(sft.getAttributeCount)(null))
        }
      }
    }

    "reject null values for non-nillable attributes" in {
      // note: we don't include a variant, as features with variants can't currently be updated
      val sft = SimpleFeatureTypes.createType("required-test", spec.replace("props:String:json=true:nillable=false,", ""))
      val required = this.required.filter(_ != "props")
      val features = Seq.tabulate(10)(feature(sft, _))
      withCatalog(Seq.empty, sft) { catalog =>
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          // appends
          foreach(required) { name =>
            val invalid = feature(sft, 10)
            invalid.setAttribute(name, null)
            write(storage, invalid) must throwAn[IllegalArgumentException](s"required attribute '$name'")
          }
          // a json null is stored as a null for structural types
          val jsonNull = feature(sft, 10)
          jsonNull.setAttribute("json", "null")
          write(storage, jsonNull) must throwAn[IllegalArgumentException]("required attribute 'json'")
          // nillable attributes can still be null
          val valid = feature(sft, 10)
          optional.foreach(valid.setAttribute(_, null))
          // an invalid feature doesn't prevent other features from being written
          WithClose(storage.getMultiPartitionWriter()) { writer =>
            val invalid = feature(sft, 11)
            invalid.setAttribute("name", null)
            writer.write(invalid) must throwAn[IllegalArgumentException]
            writer.write(valid)
          }
          query(storage) mustEqual comp(features ++ Seq(valid))

          // updates
          foreach(required) { name =>
            WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('1')"), 1)) { updater =>
              updater.hasNext must beTrue
              updater.next().setAttribute(name, null)
              updater.write() must throwAn[IllegalArgumentException](s"required attribute '$name'")
            }
          }
          WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('1')"), 1)) { updater =>
            updater.hasNext must beTrue
            updater.next().setAttribute("age", null)
            updater.write()
          }
          val updated = ScalaSimpleFeature.copy(features(1))
          updated.setAttribute("age", null)
          query(storage, "IN('1')") mustEqual comp(Seq(updated))
          query(storage).map(_.head) mustEqual (features ++ Seq(valid)).map(_.getID).sorted
        }
      }
    }

    "use the columns to determine if attributes are nillable" in {
      withCatalog(Seq.empty) { catalog =>
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          // modify the column directly, so that the attribute spec is out of sync
          storage.table.updateSchema().makeColumnOptional("name").commit()
        }
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable + ("name" -> true)
          val noName = feature(storage.sft, 10)
          noName.setAttribute("name", null)
          write(storage, noName)
          query(storage, "name IS NULL").map(_.head) mustEqual Seq("10")
          // a column that is made required outside of geomesa is still enforced
          storage.table.updateSchema().allowIncompatibleChanges().requireColumn("age").commit()
        }
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable ++ Map("name" -> true, "age" -> false)
          val noAge = feature(storage.sft, 11)
          noAge.setAttribute("age", null)
          write(storage, noAge) must throwAn[IllegalArgumentException]("required attribute 'age'")
        }
      }
    }

    "not allow non-nillable attributes to be added" in {
      withCatalog() { catalog =>
        catalog.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("count:Long:nillable=false")) must
            throwAn[UnsupportedOperationException]
        catalog.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("count:Long")).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable + ("count" -> true)
          columns(storage) mustEqual expectedColumns + ("count" -> true)
          // the new column is null for the existing data, so it can't be made required
          catalog.update(sft.getTypeName).columns().update(SimpleFeatureTypes.createDescriptor("count:Long:nillable=false")) must
              throwAn[UnsupportedOperationException]
        }
      }
    }

    "make non-nillable attributes nillable" in {
      withCatalog() { catalog =>
        val update = catalog.update(sft.getTypeName)
        required.foreach(name => update.columns().update(descriptor(name, nillable = true)))
        update.apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          foreach(storage.sft.getAttributeDescriptors.asScala)(_.isNillable must beTrue)
          columns(storage) mustEqual expectedColumns.map { case (k, v) => k -> (v || k != "__fid__") }
          // the existing files (which have required columns) can still be read
          query(storage) mustEqual comp(features)
          // note: the partitioned attributes still have to be populated in order to determine the partition
          val nulls = feature(storage.sft, 10)
          Seq("name", "tags", "json", "props").foreach(nulls.setAttribute(_, null))
          write(storage, nulls)
          query(storage) mustEqual comp(features ++ Seq(nulls))
          query(storage, "name IS NULL") mustEqual comp(Seq(nulls))
          query(storage, "name = 'name3'") mustEqual comp(features.slice(3, 4))
          query(storage, "bbox(geom,38,48,52,62)").map(_.head) mustEqual (features ++ Seq(nulls)).map(_.getID).sorted
        }
      }
    }

    "not make nillable attributes non-nillable" in {
      withCatalog() { catalog =>
        // note: the existing data doesn't contain any nulls
        foreach(optional) { name =>
          catalog.update(sft.getTypeName).columns().update(descriptor(name, nillable = false)) must
              throwAn[UnsupportedOperationException]("can't be changed from optional to required")
        }
        // a geometry can be made nillable, along with its derived columns, but not required again
        catalog.update(sft.getTypeName).columns().update(descriptor("geom", nillable = true)).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable + ("geom" -> true)
          foreach(Seq("geom", "__geom_bbox__", "__geom_z2__"))(name => columns(storage).get(name) must beSome(true))
          storage.sft.getGeometryDescriptor.getLocalName mustEqual "geom"
        }
        catalog.update(sft.getTypeName).columns().update(descriptor("geom", nillable = false)) must
            throwAn[UnsupportedOperationException]("can't be changed from optional to required")
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          nillable(storage.sft) mustEqual expectedNillable + ("geom" -> true)
          columns(storage) mustEqual expectedColumns ++ Seq("geom", "__geom_bbox__", "__geom_z2__").map(_ -> true)
          query(storage) mustEqual comp(features)
        }
      }
    }

    "require a geometry that isn't the default geometry" in {
      val sft =
        SimpleFeatureTypes.createType("required-track",
          "name:String,*geom:Point:srid=4326,track:LineString:srid=4326:nillable=false,dtg:Date")
      def feature(id: String, geom: String, track: String): SimpleFeature = {
        val sf = ScalaSimpleFeature.create(sft, id, s"name$id", geom, track, "2014-01-01T00:00:01.000Z")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      // note: the default geometry is nillable, and isn't used for partitioning
      val features = Seq(
        feature("0", "POINT(40 50)", "LINESTRING(40 50, 41 51)"),
        feature("1", null, "LINESTRING(42 52, 43 53)"),
      )
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("xz2:attribute=track:bits=8"))) { storage =>
          nillable(storage.sft) mustEqual Map("name" -> true, "geom" -> true, "track" -> false, "dtg" -> true)
          storage.sft.getGeometryDescriptor.getLocalName mustEqual "geom"
          val cols = columns(storage)
          foreach(Seq("geom", "__geom_bbox__", "__geom_z2__"))(name => cols.get(name) must beSome(true))
          foreach(Seq("track", "__track_bbox__", "__track_xz2__"))(name => cols.get(name) must beSome(false))
          write(storage, features: _*)
          write(storage, feature("2", "POINT(44 54)", null)) must throwAn[IllegalArgumentException]("required attribute 'track'")
          query(storage) mustEqual comp(features)
          query(storage, "geom IS NULL") mustEqual comp(features.drop(1))
          query(storage, "track IS NULL") must beEmpty
          query(storage, "bbox(track,41.5,51.5,44,54)") mustEqual comp(features.drop(1))
        }
      }
    }

    "fail with a clear error when a spatial partition can't be determined" in {
      // note: a nillable geometry that's used for partitioning still has to be populated
      val sft = SimpleFeatureTypes.createType("optional-geom", "name:String,*geom:Point:srid=4326,track:LineString:srid=4326,dtg:Date")
      def feature(sft: SimpleFeatureType, id: String, geom: String, track: String): SimpleFeature = {
        val sf = ScalaSimpleFeature.create(sft, id, s"name$id", geom, track, "2014-01-01T00:00:01.000Z")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("z2:bits=8"))) { storage =>
          foreach(storage.sft.getAttributeDescriptors.asScala)(_.isNillable must beTrue)
          val features = Seq.tabulate(3)(i => feature(sft, s"$i", s"POINT(4$i 5$i)", null))
          // an invalid feature doesn't prevent other features from being written
          WithClose(storage.getMultiPartitionWriter()) { writer =>
            writer.write(features.head)
            writer.write(feature(sft, "missing", null, "LINESTRING(40 50, 41 51)")) must
                throwAn[IllegalArgumentException]("null value for attribute 'geom', which is required for partitioning")
            features.tail.foreach(writer.write)
          }
          query(storage) mustEqual comp(features)
        }
        val xz2 = SimpleFeatureTypes.renameSft(sft, "optional-geom-xz2")
        WithClose(catalog.create(xz2, Seq("xz2:attribute=track:bits=8"))) { storage =>
          // the default geometry isn't used for partitioning
          val valid = feature(xz2, "0", null, "LINESTRING(40 50, 41 51)")
          WithClose(storage.getMultiPartitionWriter()) { writer =>
            writer.write(feature(xz2, "missing", "POINT(45 55)", null)) must
                throwAn[IllegalArgumentException]("null value for attribute 'track', which is required for partitioning")
            writer.write(valid)
          }
          query(storage) mustEqual comp(Seq(valid))
        }
      }
    }

    "retain non-nillable attributes when renaming and reordering" in {
      withCatalog() { catalog =>
        catalog.update(sft.getTypeName).columns().rename("name", "title").columns().rename("tags", "labels")
            .columns().rename("geom", "location").columns().reorder("dtg", 0).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          val renames = Map("name" -> "title", "tags" -> "labels", "geom" -> "location")
          nillable(storage.sft) mustEqual expectedNillable.map { case (k, v) => renames.getOrElse(k, k) -> v }
          foreach(Seq("title", "labels", "location", "__location_bbox__", "__location_z2__", "dtg")) { name =>
            columns(storage).get(name) must beSome(false)
          }
          val invalid = ScalaSimpleFeature.retype(storage.sft, features.head).asInstanceOf[ScalaSimpleFeature]
          invalid.setId("10")
          invalid.setAttribute("title", null)
          write(storage, invalid) must throwAn[IllegalArgumentException]("required attribute 'title'")
          query(storage).map(_.head) mustEqual features.map(_.getID)
        }
      }
    }
  }
}
