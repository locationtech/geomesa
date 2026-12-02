/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core

import org.apache.iceberg.catalog.{Namespace, SupportsNamespaces, TableIdentifier}
import org.apache.iceberg.{CatalogUtil, PartitionSpec, TableProperties}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.Type.Repetition
import org.geotools.api.data.Query
import org.geotools.api.feature.`type`.AttributeDescriptor
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.FileSystemStorageTest.{IcebergRestContainer, SeaweedFsContainer}
import org.locationtech.geomesa.fs.storage.core.fs.S3ObjectStore
import org.locationtech.geomesa.fs.storage.core.iceberg.{IcebergCatalog, SimpleFeatureIcebergSchema}
import org.locationtech.geomesa.fs.storage.core.parquet.io.ParquetFileSystemReader
import org.locationtech.geomesa.fs.storage.core.parquet.s3.S3InputFile
import org.locationtech.geomesa.fs.storage.core.schema.ColumnName
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionSchemeFactory
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.jts.geom.Geometry
import org.specs2.mutable.SpecificationWithJUnit
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.containers.Network

import java.io.Closeable
import java.net.URI
import java.util.concurrent.atomic.AtomicInteger

/**
 * Tests that the default geometry of a feature type, and the columns derived from it, are required in every feature
 */
class RequiredGeometryTest extends SpecificationWithJUnit with BeforeAfterAll {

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

  // note: attributes created from a spec string are nillable
  private val sft =
    SimpleFeatureTypes.createType("required-geom", "name:String,*geom:Point:srid=4326,other:LineString:srid=4326,dtg:Date")

  private val geomCols = Seq("geom", "__geom_bbox__", "__geom_z2__")
  private val otherCols = Seq("other", "__other_bbox__", "__other_xz2__")

  private val features = Seq.tabulate(10)(i => feature(sft, s"$i", s"POINT(4$i 5$i)", s"LINESTRING(4$i 5$i, 4$i.5 5$i.5)"))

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

  private def feature(sft: SimpleFeatureType, id: String, geom: String, other: String): SimpleFeature = {
    val sf = new ScalaSimpleFeature(sft, id)
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf.setAttribute("name", s"name$id")
    Option(sft.getGeometryDescriptor).foreach(d => sf.setAttribute(d.getLocalName, geom))
    if (sft.indexOf("other") != -1) {
      sf.setAttribute("other", other)
    }
    sf.setAttribute("dtg", "2014-01-01T00:00:01.000Z")
    sf
  }

  private def nullable(d: AttributeDescriptor): Boolean = d.getMinOccurs <= 0 || d.isNillable

  /**
   * Creates a table the way that it was created before the default geometry was required, i.e. with an optional
   * geometry, bounding box and z-value
   *
   * @param catalog catalog
   * @param sft simple feature type
   * @param partitions partition schemes
   * @return
   */
  private def createLegacy(catalog: StorageCatalog, sft: SimpleFeatureType, partitions: Seq[String]): FileSystemStorage = {
    val props = Map("io-impl" -> "org.apache.iceberg.aws.s3.S3FileIO", "file-format" -> "PARQUET") ++ catalog.conf
    val delegate = CatalogUtil.buildIcebergCatalog("geomesa", props.asJava, null)
    try {
      val namespace = Namespace.of(ColumnName.encode(catalog.conf("iceberg.namespace")))
      delegate match {
        case sn: SupportsNamespaces if !sn.namespaceExists(namespace) => sn.createNamespace(namespace)
        case _ => // no-op
      }
      val schema = SimpleFeatureIcebergSchema.create(sft, requireDefaultGeometry = false)
      val spec =
        partitions.map(PartitionSchemeFactory.load(sft, _)).sortBy(_.name)
          .foldLeft(PartitionSpec.builderFor(schema))((b, s) => s.spec(b)).build()
      val tableProps = IcebergCatalog.sftTableProperties(sft) ++ Map(TableProperties.FORMAT_VERSION -> "3")
      delegate.createTable(TableIdentifier.of(namespace, ColumnName.encode(sft.getTypeName)), schema, spec, null, tableProps.asJava)
    } finally {
      delegate match {
        case c: Closeable => c.close()
        case _ => // no-op
      }
    }
    catalog.load(sft.getTypeName)
  }

  private def required(storage: FileSystemStorage, columns: Seq[String]): Seq[Boolean] = {
    // check the table itself, in addition to the schema that we loaded from it
    foreach(columns)(c => storage.table.schema().findField(c).isRequired mustEqual storage.schema.schema.findField(c).isRequired)
    columns.map(storage.table.schema().findField(_).isRequired)
  }

  // the parquet schemas of the data files in a table
  private def fileSchemas(storage: FileSystemStorage): Seq[MessageType] = {
    val files = storage.metadata.files().scan()
    files must not(beEmpty)
    WithClose(S3ObjectStore(s3Conf)) { fs =>
      files.map { f =>
        WithClose(ParquetFileReader.open(new S3InputFile(fs, URI.create(f.file().location()))))(_.getFileMetaData.getSchema)
      }
    }
  }

  private def repetitions(schema: MessageType, columns: Seq[String]): Seq[Repetition] =
    columns.map(c => schema.getFields.get(schema.getFieldIndex(c)).getRepetition)

  private def query(storage: FileSystemStorage, filter: String = "INCLUDE", transforms: Array[String] = null): Seq[SimpleFeature] = {
    val query = new Query(storage.sft.getTypeName, ECQL.toFilter(filter), transforms: _*)
    WithClose(CloseableIterator(storage.getReader(query, 1)))(_.map(ScalaSimpleFeature.copy).toList.sortBy(_.getID))
  }

  private def write(storage: FileSystemStorage, features: Seq[SimpleFeature]): Unit =
    WithClose(storage.getMultiPartitionWriter())(writer => features.foreach(writer.write))

  private def verifyRequired(storage: FileSystemStorage, geom: String = "geom") = {
    storage.schema.requiredGeometry must beSome(geom)
    storage.sft.getGeometryDescriptor.getLocalName mustEqual geom
    nullable(storage.sft.getGeometryDescriptor) must beFalse
    storage.sft.getGeometryDescriptor.getMinOccurs mustEqual 1
    // other attributes are not affected
    foreach(storage.sft.getAttributeDescriptors.asScala.filter(_.getLocalName != geom))(d => nullable(d) must beTrue)
    required(storage, Seq(geom, s"__${geom}_bbox__", s"__${geom}_z2__")) mustEqual Seq(true, true, true)
    if (storage.sft.indexOf("other") == -1) { ok } else {
      required(storage, otherCols) mustEqual Seq(false, false, false)
    }
  }

  private def verifyOptional(storage: FileSystemStorage) = {
    storage.schema.requiredGeometry must beNone
    foreach(storage.sft.getAttributeDescriptors.asScala)(d => nullable(d) must beTrue)
    required(storage, geomCols ++ otherCols).distinct mustEqual Seq(false)
  }

  // verifies that features without a default geometry are rejected, without affecting the valid features being written
  private def verifyRejected(storage: FileSystemStorage, prefix: String, geom: String = "geom") = {
    val sft = storage.sft
    val existing = query(storage).map(_.getID)
    val valid = Seq.tabulate(2)(i => feature(sft, s"$prefix-valid$i", s"POINT(4$i 5$i)", s"LINESTRING(4$i 5$i, 4$i.5 5$i.5)"))
    val invalid = feature(sft, s"$prefix-invalid", null, "LINESTRING(40 50, 41 51)")
    def verify(e: Throwable) = {
      e.getMessage must contain(s"'$prefix-invalid'")
      e.getMessage must contain(s"'$geom'")
      e.getMessage must contain("default geometry is required")
    }
    // multi-partition writer
    WithClose(storage.getMultiPartitionWriter()) { writer =>
      writer.write(valid.head)
      writer.write(invalid) must throwAn[IllegalArgumentException].like { case e => verify(e) }
      writer.write(valid.last)
    }
    query(storage).map(_.getID) mustEqual (existing ++ valid.map(_.getID)).sorted
    // single partition writer
    val partition = Partition(storage.schemes.map(_.getPartition(valid.head)))
    val more = feature(sft, s"$prefix-valid2", valid.head.getAttribute(geom).toString, "LINESTRING(40 50, 41 51)")
    WithClose(storage.getWriter(partition)) { writer =>
      writer.write(invalid) must throwAn[IllegalArgumentException].like { case e => verify(e) }
      writer.write(more)
    }
    query(storage).map(_.getID) mustEqual (existing ++ valid.map(_.getID) ++ Seq(more.getID)).sorted
    // update writer
    WithClose(storage.getUpdateWriter(ECQL.toFilter(s"IN('$prefix-valid0', '$prefix-valid1')"), 1)) { writer =>
      writer.hasNext must beTrue
      while (writer.hasNext) {
        val feature = writer.next()
        if (feature.getID == s"$prefix-valid0") {
          feature.setAttribute(geom, null)
          writer.write() must throwAn[IllegalArgumentException]
        } else {
          feature.setAttribute("name", "updated")
          writer.write()
        }
      }
    }
    val results = query(storage)
    results.map(_.getID) mustEqual (existing ++ valid.map(_.getID) ++ Seq(more.getID)).sorted
    foreach(results)(_.getAttribute(geom) must not(beNull))
    results.find(_.getID == s"$prefix-valid0").map(_.getAttribute("name")) must beSome[AnyRef](s"name$prefix-valid0")
    results.find(_.getID == s"$prefix-valid1").map(_.getAttribute("name")) must beSome[AnyRef]("updated")
  }

  "FileSystemStorage" should {

    "create the default geometry and its derived columns as required" in {
      nullable(sft.getGeometryDescriptor) must beTrue
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("z2:bits=8")))(verifyRequired(_))
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          verifyRequired(storage)
          write(storage, features)
          // the data files declare the same columns as required
          foreach(fileSchemas(storage)) { schema =>
            repetitions(schema, geomCols) mustEqual Seq.fill(3)(Repetition.REQUIRED)
            repetitions(schema, otherCols) mustEqual Seq.fill(3)(Repetition.OPTIONAL)
          }
          // the data files can be read on their own, outside of the table
          val standalone = WithClose(S3ObjectStore(s3Conf)) { fs =>
            storage.metadata.files().scan().flatMap { f =>
              WithClose(ParquetFileSystemReader.builder(fs, URI.create(f.file().location())).build()) { reader =>
                Iterator.continually(reader.read()).takeWhile(_ != null).map(ScalaSimpleFeature.copy).toList
              }
            }
          }
          standalone.sortBy(_.getID).map(_.getAttributes) mustEqual features.map(_.getAttributes)
          query(storage).map(_.getAttributes) mustEqual features.map(_.getAttributes)
          foreach(query(storage))(f => nullable(f.getFeatureType.getGeometryDescriptor) must beFalse)
          // spatial predicates are evaluated against the derived columns
          query(storage, "bbox(geom,41.5,51.5,44.5,54.5)").map(_.getID) mustEqual Seq("2", "3", "4")
          query(storage, "bbox(geom,41.5,51.5,44.5,54.5)", Array("name")).map(_.getID) mustEqual Seq("2", "3", "4")
          query(storage, "bbox(other,41.2,51.2,42.2,52.2)").map(_.getID) mustEqual Seq("1", "2")
          storage.getBounds(ECQL.toFilter("INCLUDE"), 1).getMinX mustEqual 40d
          storage.metadata.partitions() must haveLength(3)
        }
      }
    }

    "reject features without a default geometry" in {
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("z2:bits=8"))) { storage =>
          write(storage, features)
          verifyRejected(storage, "a")
        }
        // without a spatial partition
        WithClose(catalog.create(SimpleFeatureTypes.renameSft(sft, "required-geom-day"), Seq("day"))) { storage =>
          verifyRequired(storage)
          verifyRejected(storage, "b")
        }
      }
    }

    "allow nulls in geometries other than the default geometry" in {
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("z2:bits=8"))) { storage =>
          val missing = features.map { f =>
            val copy = ScalaSimpleFeature.copy(f)
            copy.setAttribute("other", null)
            copy
          }
          write(storage, missing)
          val results = query(storage)
          results.map(_.getAttributes) mustEqual missing.map(_.getAttributes)
          foreach(results)(_.getAttribute("other") must beNull)
          query(storage, "bbox(other,0,0,90,90)") must beEmpty
          query(storage, "bbox(geom,41.5,51.5,44.5,54.5)").map(_.getID) mustEqual Seq("2", "3", "4")
        }
      }
    }

    "require the default geometry and not the first geometry" in {
      val sft = SimpleFeatureTypes.createType("required-geom-second", "name:String,other:LineString:srid=4326,*geom:Point:srid=4326,dtg:Date")
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("xz2:attribute=other:bits=8"))) { storage =>
          verifyRequired(storage)
          val features = this.features.map(ScalaSimpleFeature.retype(storage.sft, _))
          write(storage, features)
          query(storage).map(_.getAttributes) mustEqual features.map(_.getAttributes)
          val invalid = feature(storage.sft, "invalid", null, "LINESTRING(40 50, 41 51)")
          WithClose(storage.getMultiPartitionWriter()) { writer =>
            writer.write(invalid) must throwAn[IllegalArgumentException]
          }
          query(storage).map(_.getID) mustEqual features.map(_.getID)
        }
      }
    }

    "not require a geometry for feature types that don't have one" in {
      val sft = SimpleFeatureTypes.createType("required-geom-none", "name:String,dtg:Date")
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("day"))) { storage =>
          storage.schema.requiredGeometry must beNone
          storage.sft.getGeometryDescriptor must beNull
          write(storage, Seq(feature(storage.sft, "0", null, null)))
          query(storage).map(_.getID) mustEqual Seq("0")
        }
        // a geometry that's added later can't be required, as the existing features don't have one
        catalog.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("*geom:Point:srid=4326")).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          storage.sft.getGeometryDescriptor.getLocalName mustEqual "geom"
          storage.schema.requiredGeometry must beNone
          nullable(storage.sft.getGeometryDescriptor) must beTrue
          required(storage, geomCols) mustEqual Seq(false, false, false)
          write(storage, Seq(feature(storage.sft, "1", null, null), feature(storage.sft, "2", "POINT(45 55)", null)))
          query(storage).map(_.getID) mustEqual Seq("0", "1", "2")
          query(storage, "bbox(geom,40,50,50,60)").map(_.getID) mustEqual Seq("2")
        }
      }
    }

    "keep the default geometry required when a table is updated" in {
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, Seq("z2:bits=8")))(write(_, features))
        val ids = features.map(_.getID)

        catalog.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("height:Float")).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          verifyRequired(storage)
          storage.sft.indexOf("height") mustEqual 4
          verifyRejected(storage, "add")
        }

        // note: the update is nillable, and is the default geometry of its own (temporary) feature type
        catalog.update(sft.getTypeName).columns().update(SimpleFeatureTypes.createDescriptor("other:Geometry:srid=4326")).apply()
        catalog.update(sft.getTypeName).columns().update(SimpleFeatureTypes.createDescriptor("*geom:Point:srid=4326:index=true")).apply()
        catalog.update(sft.getTypeName).columns().reorder("geom", 0).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          verifyRequired(storage)
          storage.sft.indexOf("geom") mustEqual 0
          storage.sft.getDescriptor("other").getType.getBinding mustEqual classOf[Geometry]
          verifyRejected(storage, "update")
          storage.metadata.partitions().foreach(storage.metadata.compact)
          verifyRequired(storage)
          query(storage).map(_.getID) must containAllOf(ids)
        }

        catalog.update(sft.getTypeName).table().setPartitions(Seq("z2:bits=4", "day")).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          verifyRequired(storage)
          storage.table.spec().fields().asScala.map(_.transform().toString) must contain("truncate[1]")
          verifyRejected(storage, "partition")
        }

        catalog.update(sft.getTypeName).columns().rename("geom", "location").apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          verifyRequired(storage, "location")
          verifyRejected(storage, "rename", "location")
          foreach(fileSchemas(storage)) { schema =>
            // note: the files written before the rename still use the old column names
            val cols = if (schema.containsField("location")) { Seq("location", "__location_bbox__", "__location_z2__") } else { geomCols }
            repetitions(schema, cols) mustEqual Seq.fill(3)(Repetition.REQUIRED)
          }
          query(storage, "bbox(location,41.5,51.5,44.5,54.5)").map(_.getID) mustEqual Seq("2", "3", "4")
          query(storage).map(_.getID) must containAllOf(ids)
        }

        catalog.update(sft.getTypeName).table().rename("required-geom-renamed").apply()
        WithClose(catalog.load("required-geom-renamed")) { storage =>
          verifyRequired(storage, "location")
          verifyRejected(storage, "table", "location")
          query(storage).map(_.getID) must containAllOf(ids)
        }
      }
    }

    "not require the default geometry for existing tables that allow nulls" in {
      WithClose(StorageCatalog(newPath())) { catalog =>
        val missing = Seq.tabulate(3)(i => feature(sft, s"missing$i", null, s"LINESTRING(4$i 5$i, 4$i.5 5$i.5)"))
        WithClose(createLegacy(catalog, sft, Seq("day"))) { storage =>
          verifyOptional(storage)
          write(storage, features ++ missing)
          foreach(fileSchemas(storage)) { schema =>
            repetitions(schema, geomCols ++ otherCols).distinct mustEqual Seq(Repetition.OPTIONAL)
          }
          val results = query(storage)
          results.map(_.getID) mustEqual (features ++ missing).map(_.getID).sorted
          foreach(results)(f => f.getAttribute("geom") == null mustEqual f.getID.startsWith("missing"))
          query(storage, "bbox(geom,41.5,51.5,44.5,54.5)").map(_.getID) mustEqual Seq("2", "3", "4")
          query(storage, "geom IS NULL").map(_.getID) mustEqual missing.map(_.getID)
          // existing features can be updated to remove the geometry
          WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('0')"), 1)) { writer =>
            writer.hasNext must beTrue
            writer.next().setAttribute("geom", null)
            writer.write()
          }
          query(storage, "geom IS NULL").map(_.getID) mustEqual Seq("0") ++ missing.map(_.getID)
          storage.metadata.partitions().foreach(storage.metadata.compact)
          query(storage, "geom IS NULL").map(_.getID) mustEqual Seq("0") ++ missing.map(_.getID)
        }

        // updates don't start requiring the geometry
        catalog.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("height:Float")).apply()
        catalog.update(sft.getTypeName).columns().rename("geom", "location").apply()
        catalog.update(sft.getTypeName).table().setPartitions(Seq("hour")).apply()
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          storage.schema.requiredGeometry must beNone
          storage.sft.getGeometryDescriptor.getLocalName mustEqual "location"
          foreach(storage.sft.getAttributeDescriptors.asScala)(d => nullable(d) must beTrue)
          required(storage, Seq("location", "__location_bbox__", "__location_z2__") ++ otherCols).distinct mustEqual Seq(false)
          write(storage, Seq(feature(storage.sft, "missing3", null, null)))
          query(storage, "location IS NULL").map(_.getID) mustEqual Seq("0") ++ missing.map(_.getID) ++ Seq("missing3")
          query(storage).map(_.getID) must haveLength(features.length + missing.length + 1)
        }
      }
    }
  }
}
