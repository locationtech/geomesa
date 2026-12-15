/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core

import com.google.gson.JsonParser
import com.typesafe.scalalogging.LazyLogging
import org.apache.commons.io.IOUtils
import org.apache.parquet.column.values.bloomfilter.BloomFilter
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetFileWriter}
import org.apache.parquet.io.{LocalInputFile, LocalOutputFile}
import org.everit.json.schema.Schema
import org.everit.json.schema.loader.SchemaLoader
import org.geotools.api.data.Query
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.filter.text.ecql.ECQL
import org.geotools.geometry.jts.ReferencedEnvelope
import org.geotools.util.factory.Hints
import org.json.{JSONObject, JSONTokener}
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.FileSystemStorage.{DuplicateRegistrationException, FileSystemWriter}
import org.locationtech.geomesa.fs.storage.core.FileSystemStorageTest.{IcebergRestContainer, SeaweedFsContainer}
import org.locationtech.geomesa.fs.storage.core.fs.S3ObjectStore
import org.locationtech.geomesa.fs.storage.core.parquet.BloomFilterConfig
import org.locationtech.geomesa.fs.storage.core.parquet.io.ParquetFileSystemWriter
import org.locationtech.geomesa.fs.storage.core.parquet.s3.S3InputFile
import org.locationtech.geomesa.fs.storage.core.parquet.schema.{GeoParquetMetadata, SimpleFeatureParquetSchema}
import org.locationtech.geomesa.fs.storage.core.parquet.schema.GeometrySchema.GeometryEncoding
import org.locationtech.geomesa.fs.storage.core.utils.TestObserverFactory
import org.locationtech.geomesa.index.conf.QueryHints
import org.locationtech.geomesa.security.{AuthsParam, DefaultAuthorizationsProvider, SecurityUtils, VisibilityUtils}
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.{CRS_EPSG_4326, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeOptions
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.jts.geom.{Geometry, Point}
import org.specs2.matcher.MatchResult
import org.specs2.mutable.SpecificationWithJUnit
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.containers.{GenericContainer, Network}
import org.testcontainers.utility.DockerImageName

import java.io.FileOutputStream
import java.net.URI
import java.nio.file.Files
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import java.util.{Locale, UUID}

class FileSystemStorageTest extends SpecificationWithJUnit with BeforeAfterAll with LazyLogging {

  import scala.collection.JavaConverters._

  // 8 bits resolution creates 3 partitions with our test data
  val schemes = Seq("z2:bits=8")

  private val paths = new AtomicInteger()

  lazy val geoParquetSchema = WithClose(getClass.getClassLoader.getResourceAsStream("geoparquet-1.1.0-schema.json")) { is =>
    WithClose(getClass.getClassLoader.getResourceAsStream("projjson.schema.json")) { projjson =>
      SchemaLoader.builder()
        .schemaJson(new JSONObject(new JSONTokener(is)))
        .registerSchemaByURI(new URI("https://proj.org/schemas/v0.7/projjson.schema.json"), new JSONObject(new JSONTokener(projjson)))
        .build()
        .load()
        .build()
        .asInstanceOf[Schema]
    }
  }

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
  def newPath(): Map[String, String] = {
    val path = f"${paths.getAndIncrement()}%03d"
    s3Conf ++ Map(
      "type" -> "rest",
      "uri" -> s"http://${iceberg.getHost}:${iceberg.getFirstMappedPort}/",
      "iceberg.namespace" -> path,
    )
  }

  private val bloomSpec = "name:String,code:String,*geom:Point:srid=4326,dtg:Date"

  // distinct values, so parquet doesn't keep them dictionary encoded (which suppresses the filter)
  private def bloomFeatures(sft: SimpleFeatureType): Seq[SimpleFeature] = Seq.tabulate(200) { i =>
    val sf = ScalaSimpleFeature.create(sft, i.toString, f"name-$i%05d", f"code-$i%05d", "POINT(45 55)", "2014-01-01T00:00:01.000Z")
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf
  }

  // bloom filters in the first row group, by column path
  private def readBlooms(reader: ParquetFileReader): Map[String, BloomFilter] = {
    val columns = reader.getFooter.getBlocks.asScala.head.getColumns.asScala
    columns.flatMap(c => Option(reader.readBloomFilter(c)).map(c.getPath.toDotString -> _)).toMap
  }

  // writes the bloom features through the storage, and returns the bloom filters of each file written
  private def writeBlooms(storage: FileSystemStorage): Seq[Map[String, BloomFilter]] = {
    val features = bloomFeatures(storage.sft)
    WithClose(storage.getWriter(Partition(storage.schemes.map(_.getPartition(features.head)))))(w => features.foreach(w.write))
    val files = storage.metadata.files().scan()
    files must not(beEmpty)
    WithClose(S3ObjectStore(s3Conf)) { fs =>
      files.map(f => WithClose(ParquetFileReader.open(new S3InputFile(fs, URI.create(f.file().location()))))(readBlooms))
    }
  }

  "FileSystemStorage" should {
    "read and write features" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "name:String,age:Int,*geom:Point:srid=4326,dtg:Date")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name$i")
        sf.setAttribute(1, s"$i")
        sf.setAttribute(2, s"POINT(4$i 5$i)")
        sf.setAttribute(3, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf
      }

      val encoding = GeometryEncoding.GeoParquetWkb
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          storage.metadata.partitions() must haveLength(writers.size)

          val transformsList = Seq(null, Array("name", "dtg", "geom"), Array("geom"), Array("geom", "dtg"), Array("geom", "name"))

          val doTest = testQuery(storage, sft) _

          foreach(transformsList) { transforms =>
            doTest("INCLUDE", transforms, features)
            doTest("IN('0', '2')", transforms, Seq(features.head, features(2)))
            doTest("bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2))
            doTest("bbox(geom,42,48,52,62) and dtg DURING 2013-12-15T00:00:00.000Z/2014-01-15T00:00:00.000Z", transforms, features.drop(2))
            doTest("bbox(geom,42,48,52,62)", transforms, features.drop(2))
            doTest("dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2))
            doTest("name = 'name5' and bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.slice(5, 6))
            doTest("name < 'name5'", transforms, features.take(5))
            doTest("name = 'name5'", transforms, features.slice(5, 6))
            doTest("age < 5", transforms, features.take(5))
          }

          // verify we can load an existing storage
          WithClose(catalog.load(sft.getTypeName))(testQuery(_, sft)("INCLUDE", null, features))

          // verify GeoParquet metadata - look for partition e1 so we can verify the expected bounds
          val firstPartitionFile =
            storage.metadata.files().forPartition(Partition(Seq(PartitionKey(storage.schemes.head.name, "e1")))).scan().headOption.orNull
          firstPartitionFile must not(beNull)
          WithClose(S3ObjectStore(s3Conf)) { fs =>
            WithClose(ParquetFileReader.open(new S3InputFile(fs, URI.create(firstPartitionFile.file().location())))) { reader =>
              val meta = reader.getFileMetaData.getKeyValueMetaData
              val geo = Option(meta.get(GeoParquetMetadata.GeoParquetMetadataKey)).map(new JSONObject(_)).orNull
              geo must not(beNull)
              geoParquetSchema.validate(geo) must not(throwAn[Exception])
              val col = geo.getJSONObject("columns").getJSONObject("geom")
              val expectedEncoding = encoding match {
                case GeometryEncoding.GeoParquetWkb => "WKB"
                case _ => "point"
              }
              col.getString("encoding") mustEqual expectedEncoding
              col.getJSONArray("geometry_types").asScala.toSeq mustEqual Seq("Point")
              // first partition contains first 5 features
              col.getJSONArray("bbox").asScala.map(_.asInstanceOf[Number].doubleValue()) mustEqual Seq(40d, 50d, 44d, 54d)
              val covering = col.getJSONObject("covering").getJSONObject("bbox")
              foreach(Seq("xmin", "ymin", "xmax", "ymax")) { corner =>
                covering.getJSONArray(corner).toString mustEqual s"""["__geom_bbox__","$corner"]"""
              }
            }
          }
        }
      }
    }

    "write bloom filters configured through iceberg table properties" in {
      val sft = SimpleFeatureTypes.createType("parquet-test-bloom", bloomSpec)
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { created =>
          // set externally, as another iceberg client (e.g. trino) would
          created.table.updateProperties()
            .set("write.parquet.bloom-filter-enabled.column.name", "true")
            .set("write.parquet.bloom-filter-ndv.column.name", "200")
            .commit()
        }
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          foreach(writeBlooms(storage)) { blooms =>
            blooms.keySet mustEqual Set("name")
            blooms("name").getBitsetSize must beLessThan(1024 * 1024)
          }
        }
      }
    }

    "persist bloom filters as iceberg table properties when created" in {
      val sft = SimpleFeatureTypes.createType("parquet-test-bloom-create", bloomSpec)
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes, None, Seq(BloomFilterConfig("name", ndv = Some(200), fpp = Some(0.05))))) { created =>
          created.table.properties().asScala.filter(_._1.contains("bloom-filter")) mustEqual Map(
            "write.parquet.bloom-filter-enabled.column.name" -> "true",
            "write.parquet.bloom-filter-ndv.column.name" -> "200",
            "write.parquet.bloom-filter-fpp.column.name" -> "0.05",
          )
        }
        // the persisted properties are read back when the table is loaded, and applied when writing
        WithClose(catalog.load(sft.getTypeName)) { storage =>
          foreach(writeBlooms(storage)) { blooms =>
            blooms.keySet mustEqual Set("name")
            blooms("name").getBitsetSize must beLessThan(1024 * 1024)
          }
        }
      }
    }

    "require explicit writer configuration for bloom filters set in the storage configuration" in {
      val sft = SimpleFeatureTypes.createType("parquet-test-bloom-conf", bloomSpec)
      val bloomConf = Map("parquet.bloom.filter.enabled#name" -> "true")
      WithClose(StorageCatalog(newPath() ++ bloomConf)) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage.conf must containAllOf(bloomConf.toSeq)

          // the geomesa writer applies the bloom filter options from the configuration
          foreach(writeBlooms(storage))(_.keySet mustEqual Set("name"))

          // a parquet writer given the same configuration ignores them, as ParquetWriter.Builder only reads bloom filter
          // options set through its own methods (unlike ParquetOutputFormat, which parses them out of the configuration)
          val file = Files.createTempFile("geomesa-bloom-conf", ".parquet")
          try {
            val conf = new PlainParquetConfiguration((storage.conf ++ SimpleFeatureParquetSchema.sftConf(storage.sft)).asJava)
            val builder =
              new ParquetFileSystemWriter.Builder(new LocalOutputFile(file))
                .withConf(conf)
                .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
            WithClose(builder.build())(w => bloomFeatures(storage.sft).foreach(w.write))
            WithClose(ParquetFileReader.open(new LocalInputFile(file)))(readBlooms) must beEmpty
          } finally {
            Files.deleteIfExists(file)
          }
        }
      }
    }

    "read and write complex features" in {
      val sft = SimpleFeatureTypes.createType("parquet-test-complex",
        "name:String,age:Int,time:Long,height:Float,weight:Double,bool:Boolean," +
            "uuid:UUID,bytes:Bytes,list:List[Int],map:Map[String,Long]," +
            "line:LineString,mpt:MultiPoint,poly:Polygon,mline:MultiLineString,mpoly:MultiPolygon,g:Geometry," +
            "dtg:Date,*geom:Point:srid=4326")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute("name", s"name$i")
        sf.setAttribute("age", s"$i")
        sf.setAttribute("time", s"$i")
        sf.setAttribute("height", s"$i")
        sf.setAttribute("weight", s"$i")
        sf.setAttribute("bool", Boolean.box(i < 5))
        sf.setAttribute("uuid", UUID.fromString(s"00000000-0000-0000-0000-00000000000$i"))
        sf.setAttribute("bytes", Array.tabulate[Byte](i)(i => i.toByte))
        sf.setAttribute("list", Seq.tabulate[Integer](i)(i => Int.box(i * 2)))
        sf.setAttribute("map", (0 until i).map(i => i.toString -> Long.box(i)).toMap)
        sf.setAttribute("line", s"LINESTRING(0 $i, 2 $i, 8 ${10 - i})")
        sf.setAttribute("mpt", s"MULTIPOINT(0 $i, 2 3)")
        sf.setAttribute("poly",
          if (i == 5) {
            // polygon example with holes from wikipedia
            "POLYGON ((35 10, 45 45, 15 40, 10 20, 35 10),(20 30, 35 35, 30 20, 20 30))"
          } else {
            s"POLYGON((40 3$i, 42 3$i, 42 2$i, 40 2$i, 40 3$i))"
          }
        )
        sf.setAttribute("mline", s"MULTILINESTRING((0 2, 2 $i, 8 6),(0 $i, 2 $i, 8 ${10 - i}))")
        sf.setAttribute("mpoly", s"MULTIPOLYGON(((-1 0, 0 $i, 1 0, 0 -1, -1 0)), ((-2 6, 1 6, 1 3, -2 3, -2 6), (-1 5, 2 5, 2 2, -1 2, -1 5)))")
        sf.setAttribute("g", sf.getAttribute(Seq("line", "mpt", "poly", "mline", "mpoly").drop(i % 5).head))
        sf.setAttribute("dtg", f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute("geom", s"POINT(4$i 5$i)")
        sf
      }

      val encoding: GeometryEncoding = GeometryEncoding.GeoParquetWkb
      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          storage.metadata.partitions() must haveLength(writers.size)

          val transformsList = Seq(null, Array("geom"), Array("geom", "dtg"), Array("geom", "name"))

          val doTest = testQuery(storage, sft) _

          transformsList.foreach { transforms =>
            doTest("INCLUDE", transforms, features)
            doTest("IN('0', '2')", transforms, Seq(features(0), features(2)))
            doTest("bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2))
            doTest("bbox(geom,42,48,52,62) and dtg DURING 2013-12-15T00:00:00.000Z/2014-01-15T00:00:00.000Z", transforms, features.drop(2))
            doTest("bbox(geom,42,48,52,62)", transforms, features.drop(2))
            doTest("dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2))
            doTest("name = 'name5' and bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.slice(5, 6))
            doTest("name < 'name5'", transforms, features.take(5))
            doTest("name = 'name5'", transforms, features.slice(5, 6))
            doTest("age < 5", transforms, features.take(5))
            doTest("age > 5", transforms, features.drop(6))
          }

          val firstPartitionFile =
            storage.metadata.files().forPartition(Partition(Seq(PartitionKey(storage.schemes.head.name, "e1")))).scan().headOption.orNull
          firstPartitionFile must not(beNull)
          // copy to a local file
          val tmpFile = Files.createTempFile("fs", ".parquet")
          try {
            WithClose(S3ObjectStore(s3Conf)) { fs =>
              WithClose(new FileOutputStream(tmpFile.toFile)) { os =>
                WithClose(fs.read(URI.create(firstPartitionFile.file().location())).orNull) { is =>
                  IOUtils.copy(is, os)
                }
              }
            }

            // verify 3rd party integration by reading with DuckDB
            if (encoding == GeometryEncoding.GeoParquetWkb) {
              val geoms = Seq("line", "mpt", "poly", "mline", "mpoly", "g", "geom")
              WithClose(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
                WithClose(conn.createStatement())(_.execute("INSTALL spatial;LOAD spatial;"))
                WithClose(conn.prepareStatement(s"SELECT ${geoms.map(g => s"ST_AsText($g)").mkString(", ")} FROM '${tmpFile.toFile.getAbsolutePath}';")) { ps =>
                  WithClose(ps.executeQuery()) { rs =>
                    rs.next() must beTrue
                    val data = Seq.tabulate(geoms.length)(i => rs.getObject(i + 1))
                    // jts adds parens around multipoints, duckdb does not... apparently both are valid
                    data mustEqual geoms.map(g => features.head.getAttribute(g).toString.replace("MULTIPOINT ((0 0), (2 3))", "MULTIPOINT (0 0, 2 3)"))
                  }
                }
              }
            } else if (encoding == GeometryEncoding.GeoParquetNative) {
              // TODO find a 3rd party java library we can verify native encoding with
              // geopandas seems to be the only thing that currently reads GeoParquet native encoding
            }

            // verify GeoParquet metadata
            WithClose(ParquetFileReader.open(new LocalInputFile(tmpFile))) { reader =>
              val meta = reader.getFileMetaData.getKeyValueMetaData
              val geo = Option(meta.get(GeoParquetMetadata.GeoParquetMetadataKey)).map(new JSONObject(_)).orNull
              geo must not(beNull)
              geoParquetSchema.validate(geo) must not(throwAn[Exception])
              val cols = geo.getJSONObject("columns")
              cols.length() mustEqual 7
              val geoms = Seq("line", "mpt", "poly", "mline", "mpoly", "g", "geom")
              foreach(geoms) { geom =>
                val binding = sft.getDescriptor(geom).getType.getBinding
                val col = cols.getJSONObject(geom)
                if (encoding == GeometryEncoding.GeoParquetWkb || binding == classOf[Geometry]) {
                  col.getString("encoding") mustEqual "WKB"
                } else {
                  col.getString("encoding") mustEqual binding.getSimpleName.toLowerCase(Locale.US)
                }
                if (binding == classOf[Geometry]) {
                  col.getJSONArray("geometry_types").asScala.toSeq must beEmpty
                } else {
                  col.getJSONArray("geometry_types").asScala.toSeq mustEqual Seq(binding.getSimpleName)
                }
                val covering = col.getJSONObject("covering").getJSONObject("bbox")
                foreach(Seq("xmin", "ymin", "xmax", "ymax")) { corner =>
                  covering.getJSONArray(corner).toString mustEqual s"""["__${geom}_bbox__","$corner"]"""
                }
                val bbox = col.getJSONArray("bbox").asScala.toSeq
                bbox must haveLength(4)
                foreach(bbox)(_ must beAnInstanceOf[Number])
              }
            }
          } finally {
            Files.delete(tmpFile)
          }
        }
      }
    }

    "read and write structural json features" in {
      val avro =
        """{
          |  "type": "record",
          |  "name": "props",
          |  "fields": [
          |    { "name": "name", "type": ["null", "string"], "default": null },
          |    { "name": "age", "type": "int" },
          |    { "name": "tags", "type": { "type": "array", "items": "string" } },
          |    { "name": "scores", "type": { "type": "map", "values": "long" } },
          |    { "name": "nested", "type": ["null", {
          |        "type": "record",
          |        "name": "nested",
          |        "fields": [ { "name": "flag", "type": "boolean" } ]
          |    }], "default": null }
          |  ]
          |}""".stripMargin

      val sft = SimpleFeatureTypes.createType("json-test", "props:String:json=true,dtg:Date,*geom:Point:srid=4326")
      sft.getDescriptor("props").getUserData.put(AttributeOptions.OptJsonSchema, avro)

      val jsonValues = Seq(
        """{"name":"alice","age":30,"tags":["a","b"],"scores":{"x":1,"y":2},"nested":{"flag":true}}""",
        // omitted optional fields (name, nested), empty array and map
        """{"age":7,"tags":[],"scores":{}}""",
        // explicit nulls for optional fields
        """{"name":null,"age":99,"tags":["z"],"scores":{"k":42},"nested":null}""",
        """{"name":"dave","age":11,"tags":["p","q","r"],"scores":{"a":10,"x":1},"nested":{"flag":false}}""",
        null // null json value -> null attribute
      )

      val features = jsonValues.zipWithIndex.map { case (json, i) =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute("props", json)
        sf.setAttribute("dtg", f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute("geom", s"POINT(4$i 5$i)")
        sf
      }

      // structural round-trip drops explicit nulls for optional fields, so normalize the expected json
      def normalize(json: String): String = {
        if (json == null) { null } else {
          val tree = JsonParser.parseString(json).getAsJsonObject
          val nullKeys = tree.entrySet().asScala.collect { case e if e.getValue.isJsonNull => e.getKey }.toSeq
          nullKeys.foreach(tree.remove)
          tree.toString
        }
      }

      val filters = Seq(
        Filter.INCLUDE -> features,
        ECQL.toFilter(""""$.props.name" = 'alice'""") -> features.take(1),
        ECQL.toFilter(""""$.props.age" > 20""") -> (features.take(1) ++ features.slice(2, 3)),
        ECQL.toFilter(""""$.props.scores.x" = 1""") -> (features.take(1) ++ features.slice(3, 4)),
        ECQL.toFilter(""""$.props.*" = 'alice'""") -> features.take(1),
        ECQL.toFilter(""""$.props.*.flag" = true""") -> features.take(1),
        ECQL.toFilter("""jsonPath('$.props.nested[?(@.flag == true)].flag') = true""") -> features.take(1),
      )
      val pathTransform = """"$.props.name""""
      val transforms = Seq(null: Array[String], Array("props", "geom"), Array(pathTransform, "dtg", "geom"))

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]
          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }
          writers.foreach(_._2.close())

          foreach(filters) { case (filter, expected) =>
            foreach(transforms) { transform =>
              val query = new Query(sft.getTypeName, filter, transform: _*)
              val result = CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList
              result must haveSize(expected.size)
              val byId = result.map(f => f.getID -> f).toMap
              foreach(expected) { expected =>
                val actual = byId.get(expected.getID)
                actual must beSome
                if (transform == null || transform.contains("props")) {
                  val expectedJson = expected.getAttribute("props").asInstanceOf[String]
                  val actualJson = actual.get.getAttribute("props").asInstanceOf[String]
                  if (expectedJson == null) {
                    actualJson must beNull
                  } else {
                    // compare parsed trees so key ordering / whitespace don't matter
                    JsonParser.parseString(actualJson) mustEqual JsonParser.parseString(normalize(expectedJson))
                  }
                } else if (transform.contains(pathTransform)) {
                  val expectedJson = expected.getAttribute("props").asInstanceOf[String]
                  val actualJson = actual.get.getAttribute(pathTransform.replace("\"", "")).asInstanceOf[String]
                  if (expectedJson == null) {
                    actualJson must beNull
                  } else {
                    val name = JsonParser.parseString(normalize(expectedJson)).getAsJsonObject.get("name")
                    if (name == null || name.isJsonNull) {
                      actualJson must beNull
                    } else {
                      // compare parsed trees so key ordering / whitespace don't matter
                      JsonParser.parseString(actualJson) mustEqual name
                    }
                  }
                } else {
                  ko("Unexpected transform")
                }
              }
            }
          }

          storage.getReader(new Query(sft.getTypeName, ECQL.toFilter(""""$.props.scores" = '{"x":1,"y":2}'""")), 1) must
            throwAn[UnsupportedOperationException]
        }
      }
    }

    "read and write variant json features" in {
      val sft = SimpleFeatureTypes.createType("variant-test", "props:String:json=true,dtg:Date,*geom:Point:srid=4326")

      val jsonValues = Seq(
        """{"name":"alice","age":30,"tags":["a","b"],"nested":{"flag":true}}""",
        """{"age":7.5,"tags":[]}""",
        """["a",1,null]""",
        null // null json value -> null attribute
      )

      val features = jsonValues.zipWithIndex.map { case (json, i) =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute("props", json)
        sf.setAttribute("dtg", f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute("geom", s"POINT(4$i 5$i)")
        sf
      }

      def read(storage: FileSystemStorage, filter: String, transform: String*): Seq[SimpleFeature] = {
        // note: an empty transform would return no attributes
        val props = if (transform.isEmpty) { null } else { transform.toArray }
        val query = new Query(sft.getTypeName, ECQL.toFilter(filter), props: _*)
        CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID)
      }
      // compare parsed trees so key ordering / whitespace don't matter
      def parsed(features: Seq[SimpleFeature], attribute: String = "props"): Seq[AnyRef] =
        features.map(f => Option(f.getAttribute(attribute).asInstanceOf[String]).map(JsonParser.parseString).orNull)

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          WithClose(storage.getMultiPartitionWriter())(writer => features.foreach(writer.write))

          parsed(read(storage, "INCLUDE")) mustEqual parsed(features)
          parsed(read(storage, "INCLUDE", "props", "geom")) mustEqual parsed(features)
          read(storage, "props IS NULL").map(_.getID) mustEqual Seq("3")
          read(storage, """"$.props.name" = 'alice'""").map(_.getID) mustEqual Seq("0")
          read(storage, """"$.props.age" > 20""").map(_.getID) mustEqual Seq("0")
          read(storage, "INCLUDE", """"$.props.name"""", "geom").map(_.getAttribute("$.props.name")) mustEqual
              Seq("alice", null, null, null)

          // a json null is read back as a null attribute
          val jsonNull = ScalaSimpleFeature.copy(features.head)
          jsonNull.setId("4")
          jsonNull.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          jsonNull.setAttribute("props", "null")
          WithClose(storage.getMultiPartitionWriter())(_.write(jsonNull))
          read(storage, "IN('4')").map(_.getAttribute("props")) mustEqual Seq(null)

          // variants are read back as strings, so they can be updated
          WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('1', '3')"), 1)) { updater =>
            while (updater.hasNext) {
              val update = updater.next()
              if (update.getID == "1") {
                update.getAttribute("props") must beAnInstanceOf[String]
                update.setAttribute("dtg", "2014-01-02T12:00:01.000Z")
              } else {
                update.setAttribute("props", """{"name":"bob"}""")
              }
              updater.write()
            }
          }
          val updated = read(storage, "IN('0', '1', '2', '3')")
          parsed(updated) mustEqual parsed(features.take(3)) ++ Seq(JsonParser.parseString("""{"name":"bob"}"""))
          updated.map(_.getAttribute("dtg")).apply(1) mustEqual java.util.Date.from(java.time.Instant.parse("2014-01-02T12:00:01.000Z"))
        }
      }
    }

    "read and write structural json with a top-level array of records" in {
      val avro =
        """{
          |  "type": "array",
          |  "items": {
          |    "type": "record",
          |    "name": "item",
          |    "fields": [
          |      { "name": "id", "type": "int" },
          |      { "name": "label", "type": ["null", "string"], "default": null }
          |    ]
          |  }
          |}""".stripMargin

      val sft = SimpleFeatureTypes.createType("json-array-test", "props:String:json=true,dtg:Date,*geom:Point:srid=4326")
      sft.getDescriptor("props").getUserData.put(AttributeOptions.OptJsonSchema, avro)

      val jsonValues = Seq(
        """[{"id":1,"label":"a"},{"id":2,"label":"b"}]""",
        "[]", // empty array
        // omitted optional field on the record
        """[{"id":42}]""",
        null // null json value -> null attribute
      )

      val features = jsonValues.zipWithIndex.map { case (json, i) =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute("props", json)
        sf.setAttribute("dtg", f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute("geom", s"POINT(4$i 5$i)")
        sf
      }

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]
          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }
          writers.foreach(_._2.close())

          val query = new Query(sft.getTypeName, Filter.INCLUDE)
          val result = CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList
          result must haveSize(features.size)
          val byId = result.map(f => f.getID -> f).toMap
          foreach(features) { expected =>
            val actual = byId.get(expected.getID)
            actual must beSome
            val expectedJson = expected.getAttribute("props").asInstanceOf[String]
            val actualJson = actual.get.getAttribute("props").asInstanceOf[String]
            if (expectedJson == null) {
              actualJson must beNull
            } else {
              // compare parsed trees so key ordering / whitespace don't matter
              JsonParser.parseString(actualJson) mustEqual JsonParser.parseString(expectedJson)
            }
          }
        }
      }
    }

    "read and write features with visibilities" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "*geom:Point:srid=4326,name:String,age:Int,dtg:Date")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(1, s"name$i")
        sf.setAttribute(2, s"$i")
        sf.setAttribute(3, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute(0, s"POINT(4$i 5$i)")
        SecurityUtils.setFeatureVisibility(sf, if (i % 2 == 0) "user" else "user&admin")
        sf
      }

      val testCases = Seq(null, Array("geom"), Array("geom", "dtg"), Array("geom", "name")).flatMap { transforms =>
        Seq(
          ("INCLUDE", transforms, features),
          ("IN('0', '2')", transforms, Seq(features.head, features(2))),
          ("bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2)),
          ("bbox(geom,42,48,52,62) and dtg DURING 2013-12-15T00:00:00.000Z/2014-01-15T00:00:00.000Z", transforms, features.drop(2)),
          ("bbox(geom,42,48,52,62)", transforms, features.drop(2)),
          ("dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.dropRight(2)),
          ("name = 'name5' and bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, features.slice(5, 6)),
          ("name < 'name5'", transforms, features.take(5)),
          ("name = 'name5'", transforms, features.slice(5, 6)),
          ("age < 5", transforms, features.take(5)),
        )
      }

      val context = newPath()
      WithClose(StorageCatalog(context ++ Map(AuthsParam.key -> "user,admin"))) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          foreach(testCases) { case (filter, transforms, expected) =>
            testQuery(storage, sft)(filter, transforms, expected)
          }
        }
      }
      // verify we can load an existing storage, without specifying vis
      foreach(Seq("user", "")) { auths =>
        WithClose(StorageCatalog(context ++ Map(AuthsParam.key -> auths))) { catalog =>
          WithClose(catalog.load(sft.getTypeName)) { storage =>
            foreach(testCases) { case (filter, transforms, expected) =>
              val isVisible = VisibilityUtils.visible(new DefaultAuthorizationsProvider(auths.split(",").filter(_.nonEmpty)))
              testQuery(storage, sft)(filter, transforms, expected.filter(isVisible))
            }
          }
        }
      }
    }

    "accurately count and bound features with visibilities" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "*geom:Point:srid=4326,name:String,age:Int,dtg:Date")

      val authTests = Seq(
        "user,admin" -> (296, new ReferencedEnvelope(CRS_EPSG_4326)),
        "user"       -> (247, new ReferencedEnvelope(CRS_EPSG_4326)),
        ""           -> (99, new ReferencedEnvelope(CRS_EPSG_4326)),
      )

      val features = Seq.tabulate(300) { i =>
        val sf = new ScalaSimpleFeature(sft, f"$i%03d")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(1, s"name$i")
        sf.setAttribute(2, s"$i")
        sf.setAttribute(3, f"2014-01-${(i % 31) + 1}%02dT00:00:01.000Z")
        // split our features up by file to test various count optimizations
        if (i < 100) {
          sf.setAttribute(0, "POINT(10 10)")
          SecurityUtils.setFeatureVisibility(sf, null)
          authTests.foreach(_._2._2.expandToInclude(sf.getAttribute(0).asInstanceOf[Point].getCoordinate))
        } else if (i < 200) {
          sf.setAttribute(0, "POINT(40 50)")
          SecurityUtils.setFeatureVisibility(sf, "user")
          authTests.take(2).foreach(_._2._2.expandToInclude(sf.getAttribute(0).asInstanceOf[Point].getCoordinate))
        } else {
          val isUser = i % 2 == 0
          sf.setAttribute(0, s"POINT(-40 -50)")
          SecurityUtils.setFeatureVisibility(sf, if (isUser) "user" else "user&admin")
          authTests.take(if (isUser) 2 else 1).foreach(_._2._2.expandToInclude(sf.getAttribute(0).asInstanceOf[Point].getCoordinate))
        }
        sf
      }

      val context = newPath()
      foreach(authTests) { case (auths, (visible, envelope)) =>
        WithClose(StorageCatalog(context ++ Map(AuthsParam.key -> auths))) { catalog =>
          if (!catalog.getTypeNames.contains(sft.getTypeName)) {
            WithClose(catalog.create(sft, schemes)) { storage =>
              storage must not(beNull)

              val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

              features.foreach { f =>
                val partition = Partition(storage.schemes.map(_.getPartition(f)))
                val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
                writer.write(f)
              }

              writers.foreach(_._2.close())
              writers must haveLength(3)

              logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

              // verify deletes are tracked in counts
              WithClose(storage.getUpdateWriter(ECQL.toFilter("IN ('000','100','200','201')"), 1)) { writer =>
                while (writer.hasNext) {
                  writer.next()
                  writer.remove()
                }
              }
            }
          }
          WithClose(catalog.load(sft.getTypeName)) { storage =>
            storage must not(beNull)
            storage.getCount(Filter.INCLUDE, 1) mustEqual visible
            storage.getBounds(Filter.INCLUDE, 1) mustEqual envelope
          }
        }
      }
    }

    "modify and delete features" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "*geom:Point:srid=4326,name:String,age:Int,dtg:Date")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(1, s"name$i")
        sf.setAttribute(2, s"$i")
        sf.setAttribute(3, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute(0, s"POINT(4$i 5$i)")
        sf
      }
      val context = newPath()
      WithClose(StorageCatalog(context)) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          testQuery(storage, sft)("INCLUDE", null, features)

          // do this in two passes to validate merging delete vectors
          WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('0', '1')"), 1)) { updater =>
            updater.hasNext must beTrue
            while (updater.hasNext) {
              val feature = updater.next
              if (feature.getID == "0") {
                updater.remove()
              }
            }
          }
          WithClose(storage.getUpdateWriter(ECQL.toFilter("IN('1')"), 1)) { updater =>
            updater.hasNext must beTrue
            while (updater.hasNext) {
              val feature = updater.next
              if (feature.getID == "1") {
                feature.setAttribute(1, "name-updated")
                updater.write()
              }
            }
          }

          val updates = features.drop(2) :+ {
            val mod = ScalaSimpleFeature.copy(features.drop(1).head)
            mod.setAttribute("name", "name-updated")
            mod
          }

          testQuery(storage, sft)("INCLUDE", null, updates)
        }
      }
    }

    "not return fids" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "name:String,age:Int,*geom:Point:srid=4326,dtg:Date")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, (99999 + i).toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name$i")
        sf.setAttribute(1, s"$i")
        sf.setAttribute(2, s"POINT(4$i 5$i)")
        sf.setAttribute(3, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf
      }

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          storage.metadata.partitions() must haveLength(writers.size)

          val filter = "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z"
          val transform = Array("name", "dtg", "geom")
          val query = new Query(sft.getTypeName, ECQL.toFilter(filter), transform: _*)
          query.getHints.put(QueryHints.INCLUDE_FID, false)

          val results = CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList
          results must haveLength(8)

          results.map(_.getID).intersect(features.map(_.getID)) must beEmpty

          val expected = features.dropRight(2).map(f => transform.map(f.getAttribute).toSeq)

          forall(results) { result =>
            expected must contain(result.getAttributes.asScala)
          }
        }
      }
    }

    "use custom file observers" in {
      val userData = s"${StorageKeys.ObserversKey}='${classOf[TestObserverFactory].getName}'"
      val sft = SimpleFeatureTypes.createType("parquet-test",
        s"*geom:Point:srid=4326,name:String,age:Int,dtg:Date;$userData")

      val features = Seq.tabulate(10) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(1, s"name$i")
        sf.setAttribute(2, s"$i")
        sf.setAttribute(3, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute(0, s"POINT(4$i 5$i)")
        sf
      }

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          TestObserverFactory.observers must haveSize(3) // 3 partitions due to our data and scheme
          forall(TestObserverFactory.observers)(_.closed must beFalse)

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          forall(TestObserverFactory.observers)(_.closed must beTrue)
          TestObserverFactory.observers.flatMap(_.features) must containTheSameElementsAs(features)

          TestObserverFactory.observers.clear()
          val updater = storage.getUpdateWriter(Filter.INCLUDE, 1)

          updater.hasNext must beTrue
          while (updater.hasNext) {
            val feature = updater.next()
            if (feature.getID == "0") {
              updater.remove()
            } else if (feature.getID == "5") {
              feature.setAttribute(1, "name-updated")
              updater.write()
            }
          }

          TestObserverFactory.observers must haveSize(1) // 1 partition was updated (deletes are not passed to observers)
          forall(TestObserverFactory.observers)(_.closed must beFalse)

          updater.close()

          forall(TestObserverFactory.observers)(_.closed must beTrue)
          TestObserverFactory.observers.flatMap(_.features) must haveLength(1)
        }
      }
    }

    "register files atomically with an identifying table property" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "name:String,age:Int,*geom:Point:srid=4326,dtg:Date")

      val features = Seq.tabulate(10) { i =>
        val sf = ScalaSimpleFeature.create(sft, i.toString, s"name$i", s"$i", "POINT(45 55)", "2014-01-01T00:00:01.000Z")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }

      // write a file in one storage instance, to register in another
      val (partition, source) = WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          val partition = Partition(storage.schemes.map(_.getPartition(features.head)))
          WithClose(storage.getWriter(partition))(w => features.foreach(w.write))
          val files = storage.metadata.files().scan()
          files must haveLength(1)
          (partition, URI.create(files.head.file().location()))
        }
      }

      // example of an idempotent registration, which checks for the id before registering
      def registerOnce(storage: FileSystemStorage, id: String): Seq[String] = {
        storage.table.refresh()
        val files = Option(storage.table.properties().get(id)) match {
          case Some(snapshot) => storage.table.snapshot(snapshot.toLong).addedDataFiles(storage.table.io()).asScala.toSeq
          case None => storage.metadata.register(id, Map(partition -> Seq(source)))
        }
        files.map(_.location())
      }

      val path = newPath()
      WithClose(StorageCatalog(path)) { catalog =>
        WithClose(catalog.create(sft, schemes)) { storage =>
          def paths(): Seq[String] = storage.metadata.files().scan().map(_.file().location())
          def ids(): Seq[String] = CloseableIterator(storage.getReader(new Query(sft.getTypeName), 1)).map(_.getID).toList

          // invalid ids are rejected up front, without copying any files
          val listing = s"${storage.table.location()}/data"
          // note: the listing is not recursive, and may include (empty) directories, including the one being listed
          def listFiles(fs: S3ObjectStore, dir: URI): Seq[URI] = {
            val (dirs, files) = WithClose(fs.list(dir))(_.toList).partition(_.toString.endsWith("/"))
            files ++ dirs.filter(_.toString.length > dir.toString.length + 1).flatMap(listFiles(fs, _))
          }
          def copied(): Seq[URI] = WithClose(S3ObjectStore(s3Conf))(listFiles(_, URI.create(listing)))
          storage.metadata.register("geomesa.test", Map(partition -> Seq(source))) must throwAn[IllegalArgumentException]
          storage.metadata.register("geomesa.test", Seq(source)) must throwAn[IllegalArgumentException]
          storage.metadata.register("", Map(partition -> Seq(source))) must throwAn[IllegalArgumentException]
          storage.table.refresh()
          paths() must beEmpty
          copied() must beEmpty

          val registered = registerOnce(storage, "test.batch-1")
          registered must haveLength(1)
          paths() mustEqual registered
          ids() must containTheSameElementsAs(features.map(_.getID))
          // the property tracks the snapshot that added the files
          storage.table.properties().get("test.batch-1") mustEqual storage.table.currentSnapshot().snapshotId().toString

          // checking the id first makes registration a no-op, and returns the original files
          registerOnce(storage, "test.batch-1") mustEqual registered
          paths() mustEqual registered

          // an id can only be registered once
          storage.metadata.register("test.batch-1", Seq(source)) must throwA[DuplicateRegistrationException]
          storage.metadata.register("test.batch-1", Map(partition -> Seq(source))) must throwA[DuplicateRegistrationException]
          storage.table.refresh()
          paths() mustEqual registered
          copied() must haveLength(1)

          // the partition is read out of the file footer
          storage.metadata.register("test.batch-2", Seq(source)) must haveLength(1)
          paths() must haveLength(2)
          storage.table.properties().get("test.batch-2") mustEqual storage.table.currentSnapshot().snapshotId().toString

          // concurrent registrations each keep their properties
          val threads = 4
          val pool = java.util.concurrent.Executors.newFixedThreadPool(threads)
          try {
            val start = new java.util.concurrent.CountDownLatch(1)
            val futures = Seq.tabulate(threads) { i =>
              pool.submit(new java.util.concurrent.Callable[Seq[String]]() {
                override def call(): Seq[String] = {
                  // use separate table instances, as if run from different processes
                  WithClose(StorageCatalog(path)) { catalog =>
                    WithClose(catalog.load(sft.getTypeName)) { storage =>
                      start.await()
                      registerOnce(storage, s"test.concurrent-$i")
                    }
                  }
                }
              })
            }
            start.countDown()
            val results = futures.map(_.get(2, java.util.concurrent.TimeUnit.MINUTES))
            storage.table.refresh()
            results.flatten.distinct must haveLength(threads)
            paths() must containAllOf(results.flatten)
            paths() must haveLength(2 + threads)
            foreach(0 until threads)(i => storage.table.properties().asScala must haveKey(s"test.concurrent-$i"))

            // concurrent registrations of the same id only succeed once
            val barrier = new java.util.concurrent.CyclicBarrier(threads)
            val duplicates = Seq.fill(threads) {
              pool.submit(new java.util.concurrent.Callable[scala.util.Try[Seq[String]]]() {
                override def call(): scala.util.Try[Seq[String]] = {
                  WithClose(StorageCatalog(path)) { catalog =>
                    WithClose(catalog.load(sft.getTypeName)) { storage =>
                      barrier.await()
                      scala.util.Try(storage.metadata.register("test.duplicate", Map(partition -> Seq(source))).map(_.location()))
                    }
                  }
                }
              })
            }
            val attempts = duplicates.map(_.get(2, java.util.concurrent.TimeUnit.MINUTES))
            val (succeeded, failed) = attempts.partition(_.isSuccess)
            succeeded must haveLength(1)
            foreach(failed)(_.failed.get must beAnInstanceOf[DuplicateRegistrationException])
            storage.table.refresh()
            paths() must haveLength(3 + threads)
            paths() must containAllOf(succeeded.head.get)
            // the files copied by the failed registrations are cleaned up
            copied() must haveLength(3 + threads)
            val snapshot = storage.table.snapshot(storage.table.properties().get("test.duplicate").toLong)
            snapshot.addedDataFiles(storage.table.io()).asScala.map(_.location()).toSeq mustEqual succeeded.head.get
          } finally {
            pool.shutdownNow()
          }

          // the property can be removed through the table, without affecting the files
          storage.table.updateProperties().remove("test.batch-1").commit()
          storage.table.properties().asScala must not(haveKey("test.batch-1"))
          paths() must haveLength(3 + threads)
          // once the property is removed, the id can be registered again
          storage.metadata.register("test.batch-1", Seq(source)) must haveLength(1)
        }
      }
    }

    "write files with a target size" in {
      val sft = SimpleFeatureTypes.createType("parquet-test", "name:String,age:Int,dtg:Date,*geom:Point:srid=4326")

      val features = Seq.tabulate(10000) { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name${i % 10}")
        sf.setAttribute(1, s"${i % 10}")
        sf.setAttribute(2, f"2014-01-${i % 10 + 1}%02dT00:00:01.000Z")
        sf.setAttribute(3, s"POINT(4${i % 10} 5${i % 10})")
        sf
      }

      // note: this is somewhat of a magic number, in that it works the first time through with no remainder
      val targetSize = 3800L

      WithClose(StorageCatalog(newPath())) { catalog =>
        WithClose(catalog.create(sft, schemes, Some(targetSize))) { storage =>
          storage must not(beNull)

          val writers = scala.collection.mutable.Map.empty[Partition, FileSystemWriter]

          features.foreach { f =>
            val partition = Partition(storage.schemes.map(_.getPartition(f)))
            val writer = writers.getOrElseUpdate(partition, storage.getWriter(partition))
            writer.write(f)
          }

          writers.foreach(_._2.close())

          logger.debug(s"wrote to ${writers.size} partitions for ${features.length} features")

          val partitions = storage.metadata.partitions()
          partitions must haveLength(writers.size)
          foreach(partitions) { partition =>
            val paths = storage.metadata.files().forPartition(partition).scan()
            paths.size must beGreaterThan(1)
            foreach(paths) { p =>
              storage.table.io().newInputFile(p.file().location()).getLength must beCloseTo(targetSize, targetSize / 10)
            }
          }
        }
      }
    }
  }

  def testQuery(storage: FileSystemStorage, sft: SimpleFeatureType)
      (filter: String, transforms: Array[String], results: Seq[SimpleFeature]): MatchResult[Any] = {
    val query = new Query(sft.getTypeName, ECQL.toFilter(filter), transforms: _*)
    val features = CloseableIterator(storage.getReader(query, 1)).map(ScalaSimpleFeature.copy).toList
    val attributes = Option(transforms).getOrElse(sft.getAttributeDescriptors.asScala.map(_.getLocalName).toArray)
    features.map(_.getID) must containTheSameElementsAs(results.map(_.getID))
    forall(features) { feature =>
      feature.getAttributes must haveLength(attributes.length)
      forall(attributes.zipWithIndex) { case (attribute, i) =>
        feature.getAttribute(attribute) mustEqual feature.getAttribute(i)
        feature.getAttribute(attribute) mustEqual results.find(_.getID == feature.getID).get.getAttribute(attribute)
      }
      SecurityUtils.getVisibility(feature) mustEqual SecurityUtils.getVisibility(results.find(_.getID == feature.getID).get)
    }
  }
}

object FileSystemStorageTest {

  val IcebergRestImage = DockerImageName.parse("apache/iceberg-rest-fixture").withTag(sys.props("iceberg.rest.docker.tag"))

  class IcebergRestContainer extends GenericContainer[IcebergRestContainer](IcebergRestImage) {
    withExposedPorts(8181)
    withEnv("CATALOG_WAREHOUSE", "s3://geomesa/iceberg/")
    withEnv("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
    withEnv("CATALOG_S3_ENDPOINT", "http://seaweed:8333")
    withEnv("CATALOG_S3_PATH__STYLE__ACCESS", "true")
    withEnv("AWS_REGION", "us-east-1")
    withEnv("AWS_ACCESS_KEY_ID", "admin")
    withEnv("AWS_SECRET_ACCESS_KEY", "admin")
  }

  val SeaweedFsImage = DockerImageName.parse("chrislusf/seaweedfs").withTag(sys.props("seaweed.docker.tag"))

  class SeaweedFsContainer extends GenericContainer[SeaweedFsContainer](SeaweedFsImage) {
    withExposedPorts(8333)
    withCommand("mini", "-dir=/tmp/data")
    withEnv("AWS_ACCESS_KEY_ID", "admin")
    withEnv("AWS_SECRET_ACCESS_KEY", "admin")
    withEnv("S3_BUCKET", "geomesa")
    waitingFor(Wait.forHttp("/status").forPort(8333).forStatusCode(200))
    withNetworkAliases("seaweed")

    def getS3URL: String = s"http://$getHost:$getFirstMappedPort/"
  }
}
