/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.data

import com.google.gson.JsonParser
import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.LazyLogging
import org.geotools.api.data.{DataStoreFinder, Query, SimpleFeatureStore, Transaction}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.api.filter.sort.SortOrder
import org.geotools.data.DefaultTransaction
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.filter.text.ecql.ECQL
import org.geotools.geometry.jts.ReferencedEnvelope
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.filter.FilterHelper
import org.locationtech.geomesa.fs.data.container.FsContainerTest
import org.locationtech.geomesa.fs.storage.core.StorageKeys
import org.locationtech.geomesa.fs.storage.core.StorageTransaction.ConflictException
import org.locationtech.geomesa.index.conf.QueryHints
import org.locationtech.geomesa.security.SecurityUtils
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeOptions
import org.locationtech.geomesa.utils.geotools.{CRS_EPSG_4326, FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.jts.geom.Geometry
import org.specs2.matcher.{MatchResult, Matcher}
import org.specs2.mutable.SpecificationWithJUnit

import java.io.{File, IOException}
import java.util.Date
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.JavaConverters._
import scala.concurrent.duration.DurationInt

class FileSystemDataStoreTest extends SpecificationWithJUnit with FsContainerTest with LazyLogging {

  import org.locationtech.geomesa.fs.storage.core.RichSimpleFeatureType

  private val sftCounter = new AtomicInteger(0)

  def createFormat(geom: String = "Point", createGeom: Int => String = createPoint): (SimpleFeatureType, Seq[SimpleFeature]) = {
    val sft = SimpleFeatureTypes.createType("parquet", s"name:String,age:Int,dtg:Date,*geom:$geom:srid=4326")
    sft.setScheme("daily")
    val features = Seq.tabulate(10) { i =>
      val sf = ScalaSimpleFeature.create(sft, s"$i", s"test$i", 100 + i, s"2017-06-0${5 + (i % 3)}T04:03:02.0001Z", createGeom(i))
      sf.getUserData.put("geomesa.feature.visibility", "user")
      sf
    }
    (sft, features)
  }

  private def createPoint(i: Int): String = s"POINT(10 10.$i)"
  private def createLine(i: Int): String = s"LINESTRING(10 10, 11 12.$i)"
  private def createPolygon(i: Int): String = s"POLYGON((3$i 28, 41 28, 41 29, 3$i 29, 3$i 28))"

  private def newParams(): Map[String, String] = dsParams(s"geomesa${sftCounter.getAndIncrement()}")

  private val beUUID: Matcher[Any] = (
    (_: Any) match {
      case s: String =>
        try {
          java.util.UUID.fromString(s); true
        } catch {
          case _: IllegalArgumentException => false
        }
      case _ => false
    },
    (_: Any) + " is not valid UUID"
  )

  private val (sft, features) = createFormat()

  private val filters = Seq(
    "INCLUDE",
    s"name IN ${(0 until 10).mkString("('test", "','test", "')")}",
    "bbox(geom, 5, 5, 15, 15)",
    "dtg DURING 2017-06-05T04:03:00.0000Z/2017-06-07T04:04:00.0000Z",
    "dtg > '2017-06-05T04:03:00.0000Z' AND dtg < '2017-06-07T04:04:00.0000Z'",
    "dtg DURING 2017-06-05T04:03:00.0000Z/2017-06-07T04:04:00.0000Z and bbox(geom, 5, 5, 15, 15)"
  ).map(ECQL.toFilter)

  "FileSystemDataStore" should {
    "load deprecated hadoop configs" in {
      val params = newParams() ++ Map(
        "fs.config.xml" -> "<configuration><property><name>config.xml</name><value>test</value></property></configuration>",
        "fs.config.paths" -> new File(getClass.getClassLoader.getResource("test-site.xml").toURI).getAbsolutePath,
      )
      WithClose(DataStoreFinder.getDataStore(params.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(sft)
        ds.storage(sft.getTypeName).conf must containAllOf(
          Map(
            "config.xml" -> "test", // from direct data store param
            "test-site" -> "bar", // from test-site.xml
            "geomesa.test" -> "foo", // auto-loaded from core-site.xml on classpath
          ).toSeq
        )
      }
    }

    "persist bloom filters from the user data" in {
      val bloomSft = SimpleFeatureTypes.copy(sft)
      bloomSft.setBloomFilters("name:ndv=1000")
      WithClose(DataStoreFinder.getDataStore(newParams().asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(bloomSft)
        val properties = ds.storage(sft.getTypeName).table.properties().asScala
        properties.get("write.parquet.bloom-filter-enabled.column.name") must beSome("true")
        properties.get("write.parquet.bloom-filter-ndv.column.name") must beSome("1000")
        ds.getSchema(sft.getTypeName).getUserData.containsKey(StorageKeys.BloomFiltersKey) must beFalse
      }
    }

    "create a DS" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(sft)

        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }

        val expected = Set(Seq("2017-06-05"), Seq("2017-06-06"), Seq("2017-06-07"))
        val storage = ds.storage(sft.getTypeName)
        val partitions = storage.metadata.files().scan().map(f => storage.metadata.partition(f.file())).toSet
        partitions must haveLength(3)
        partitions.map(_.values.map(_.value)) mustEqual expected

        ds.getTypeNames must have size 1
        val fs = ds.getFeatureSource(sft.getTypeName)
        fs must not(beNull)

        // This shows that the FeatureSource doing the writing has an up-to-date view of the metadata
        fs.getCount(Query.ALL) must beEqualTo(10)
        compareBounds(fs.getBounds, new ReferencedEnvelope(10.0, 10.0, 10.0, 10.9, CRS_EPSG_4326))

        val results = CloseableIterator(fs.getFeatures(new Query(sft.getTypeName)).features()).map(ScalaSimpleFeature.copy).toList
        results.sortBy(_.getID) mustEqual features

        // This shows that a new FeatureSource has a correct view of the metadata on disk
        WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds2 =>
          val fs2 = ds2.getFeatureSource(sft.getTypeName)
          fs2.getCount(Query.ALL) must beEqualTo(10)
          compareBounds(fs2.getBounds, new ReferencedEnvelope(10.0, 10.0, 10.0, 10.9, CRS_EPSG_4326))
        }

        // test stats queries
        ds.stats.getCount(sft) must beSome(10L)
        ds.stats.getCount(sft, exact = true) must beSome(10L)
        // test bounds queries
        val minMaxName = ds.stats.getMinMax[String](sft, "name").orNull
        minMaxName must not(beNull)
        minMaxName.min mustEqual "test0"
        minMaxName.max mustEqual "test9"
        val minMaxDtg = ds.stats.getMinMax[Date](sft, "dtg").orNull
        minMaxDtg must not(beNull)
        minMaxDtg.min mustEqual features.head.getAttribute("dtg")
        minMaxDtg.max mustEqual features(2).getAttribute("dtg") // dates are modulo 3
      }
    }

    "not require any attributes by default" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(sft)
        def verify(sft: SimpleFeatureType): MatchResult[Any] =
          foreach(sft.getAttributeDescriptors.asScala)(d => (d.isNillable, d.getMinOccurs) mustEqual ((true, 0)))
        verify(ds.getSchema(sft.getTypeName))
        verify(ds.getFeatureSource(sft.getTypeName).getSchema)
        // half of the features don't have a geometry
        val missing = features.map { f =>
          val copy = ScalaSimpleFeature.copy(f)
          if (f.getID.toInt % 2 == 0) {
            copy.setAttribute("geom", null)
          }
          copy
        }
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          missing.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds2 =>
          verify(ds2.getSchema(sft.getTypeName))
          val fs = ds2.getFeatureSource(sft.getTypeName)
          def results(filter: String): List[SimpleFeature] = {
            val query = new Query(sft.getTypeName, ECQL.toFilter(filter))
            CloseableIterator(fs.getFeatures(query).features()).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID)
          }
          results("INCLUDE") mustEqual missing
          results("bbox(geom, 5, 5, 15, 15)") mustEqual missing.filter(_.getDefaultGeometry != null)
          results("geom IS NULL") mustEqual missing.filter(_.getDefaultGeometry == null)
          fs.getCount(Query.ALL) mustEqual 10
        }
      }
    }

    "require non-nillable attributes in every feature" in {
      // the same feature type, with a required date and geometry, as a spec string and as a type config
      val fromSpec =
        SimpleFeatureTypes.createType("parquet", "name:String,age:Int,dtg:Date:nillable=false,*geom:Point:srid=4326:nillable=false")
      val fromConfig = SimpleFeatureTypes.createType(ConfigFactory.parseString(
        """{
          |  type-name = "parquet"
          |  attributes = [
          |    { name = "name", type = "String" }
          |    { name = "age",  type = "Int" }
          |    { name = "dtg",  type = "Date", nillable = "false" }
          |    { name = "geom", type = "Point", srid = "4326", default = "true", nillable = "false" }
          |  ]
          |}""".stripMargin), path = None)
      foreach(Seq(fromSpec, fromConfig)) { sft =>
        sft.setScheme("daily")
        val params = newParams()
        WithClose(DataStoreFinder.getDataStore(params.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
          ds.createSchema(sft)
          def verify(sft: SimpleFeatureType): MatchResult[Any] = {
            sft.getGeometryDescriptor.getLocalName mustEqual "geom"
            foreach(Seq("dtg", "geom"))(a => (sft.getDescriptor(a).isNillable, sft.getDescriptor(a).getMinOccurs) mustEqual ((false, 1)))
            foreach(Seq("name", "age"))(a => (sft.getDescriptor(a).isNillable, sft.getDescriptor(a).getMinOccurs) mustEqual ((true, 0)))
          }
          verify(ds.getSchema(sft.getTypeName))
          verify(ds.getFeatureSource(sft.getTypeName).getSchema)
          WithClose(DataStoreFinder.getDataStore(params.asJava))(ds2 => verify(ds2.getSchema(sft.getTypeName)))

          def missing(attribute: String): SimpleFeature = {
            val missing = ScalaSimpleFeature.copy(features.head)
            missing.setId("missing")
            missing.setAttribute(attribute, null)
            missing
          }
          // an invalid feature doesn't prevent other features from being written
          WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
            verify(writer.getFeatureType)
            FeatureUtils.write(writer, features.head, useProvidedFid = true)
            foreach(Seq("dtg", "geom")) { attribute =>
              FeatureUtils.write(writer, missing(attribute), useProvidedFid = true) must throwAn[IllegalArgumentException].like { case e =>
                e.getMessage must contain("'missing'")
                e.getMessage must contain(s"'$attribute'")
              }
            }
            features.tail.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
          }
          val fs = ds.getFeatureSource(sft.getTypeName)
          fs.asInstanceOf[SimpleFeatureStore].addFeatures(new ListFeatureCollection(sft, missing("geom"))) must throwAn[Exception]

          def results(): List[SimpleFeature] =
            CloseableIterator(fs.getFeatures(new Query(sft.getTypeName)).features()).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID)
          results() mustEqual features
          foreach(results())(f => verify(f.getFeatureType))

          // an existing feature can't be updated to remove a required attribute
          WithClose(ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter("IN ('0', '1')"), Transaction.AUTO_COMMIT)) { writer =>
            while (writer.hasNext) {
              val feature = writer.next()
              if (feature.getID == "0") {
                feature.setAttribute("geom", null)
                writer.write() must throwAn[IllegalArgumentException]
              } else {
                feature.setAttribute("name", "updated")
                writer.write()
              }
            }
          }
          results().map(_.getAttribute("name")) mustEqual Seq("test0", "updated") ++ features.drop(2).map(_.getAttribute("name"))
          foreach(results())(_.getDefaultGeometry must not(beNull))
          // updating the schema doesn't remove the requirement
          ds.update(sft.getTypeName).columns().add(SimpleFeatureTypes.createDescriptor("height:Float")).apply()
          verify(ds.getSchema(sft.getTypeName))
          ds.getSchema(sft.getTypeName).getDescriptor("height") must not(beNull)
        }
      }
    }

    "not modify feature type in create schema" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(sft)
        sft.getUserData.get(StorageKeys.SchemeKey) mustEqual "daily"
      }
    }

    "create a second ds with the same path" in {
      val params = newParams().asJava
      WithClose(DataStoreFinder.getDataStore(params)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
      }
      WithClose(DataStoreFinder.getDataStore(params)) { ds =>
        ds.getTypeNames.toList must containTheSameElementsAs(Seq(sft.getTypeName))
        val results =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results must containTheSameElementsAs(features)
      }
    }

    "query with multiple threads" in {
      WithClose(DataStoreFinder.getDataStore((newParams() ++ Map("geomesa.query.threads" -> "4")).asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        val results =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results must containTheSameElementsAs(features)
      }
    }

    "support namespaces" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
      }
      WithClose(DataStoreFinder.getDataStore((params ++ Map("namespace" -> "ns0")).asJava)) { dsWithNs =>
        val name = dsWithNs.getSchema(sft.getTypeName).getName
        name.getNamespaceURI mustEqual "ns0"
        name.getLocalPart mustEqual sft.getTypeName

        val queries = Seq(
          new Query(sft.getTypeName),
          new Query(sft.getTypeName, Filter.INCLUDE, "geom")
        )
        foreach(queries) { query =>
          val reader = dsWithNs.getFeatureReader(query, Transaction.AUTO_COMMIT)
          reader.getFeatureType.getName mustEqual name
          val result = CloseableIterator(reader).map(ScalaSimpleFeature.copy).toList
          result must haveLength(features.size)
          foreach(result)(_.getFeatureType.getName mustEqual name)
        }
      }
    }

    "enforce authorizations" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        val results =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results must containTheSameElementsAs(features)
      }
      WithClose(DataStoreFinder.getDataStore(params.filter(_._1 != "geomesa.security.auths").asJava)) { ds =>
        val results =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results must beEmpty
      }
    }

    "enforce visibilities on write" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        val sft = SimpleFeatureTypes.copy(this.sft)
        sft.getUserData.put(SimpleFeatureTypes.Configs.RequireVisibility, java.lang.Boolean.TRUE)
        ds.createSchema(sft)

        val features = this.features.map(ScalaSimpleFeature.copy(sft, _))
        features.head.getUserData.remove(SecurityUtils.FEATURE_VISIBILITY)

        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          FeatureUtils.write(writer, features.head, useProvidedFid = true) must throwAn[IllegalArgumentException]
          features.tail.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }

        CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT))
          .map(ScalaSimpleFeature.copy).toList.sortBy(_.getID) mustEqual features.tail

        WithClose(ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter(s"IN ('${features(1).getID}')"), Transaction.AUTO_COMMIT)) { writer =>
          writer.hasNext must beTrue
          val next = writer.next()
          next.getUserData.remove(SecurityUtils.FEATURE_VISIBILITY)
          next.setAttribute("name", "fail")
          writer.write() must throwAn[IllegalArgumentException]
        }

        CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT))
          .map(ScalaSimpleFeature.copy).toList.sortBy(_.getID) mustEqual features.tail
      }
    }

    "support query timeouts" in {
      val params = newParams() ++ Map("geomesa.query.threads" -> "2", "geomesa.query.timeout" -> "200ms")
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        val reader = ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)
        try {
          eventually(10, 200.millis) {
            reader.hasNext must beTrue
            reader.next() must throwA[RuntimeException]
          }
        } finally {
          reader.close()
        }
      }
    }

    "call create schema on existing type" in {
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        ds.createSchema(sft)
      }
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        val sameSft = SimpleFeatureTypes.createType(sft.getTypeName, "name:String,age:Int,dtg:Date,*geom:Point:srid=4326")
        ds.createSchema(sameSft) must not(throwA[Throwable])
      }
    }

    "reject schemas with reserved words" in {
      val reserved = SimpleFeatureTypes.createType("reserved", "dtg:Date,*point:Point:srid=4326")
      reserved.setScheme("daily")
      val params = newParams()
      WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
        ds.createSchema(reserved) must throwAn[IllegalArgumentException]
        ds.getSchema(reserved.getTypeName) must throwAn[IOException] // content data store schema does not exist
      }
    }

    "support transforms" in {
      val transforms = Seq(null, Array("name"), Array("dtg", "geom"))
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        foreach(filters) { filter =>
          foreach(transforms) { transform =>
            val query = new Query(sft.getTypeName, filter, transform: _*)
            val results = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
            results must haveLength(features.length)
            if (transform == null) {
              results must containTheSameElementsAs(features)
            } else {
              results.map(_.getID) must containTheSameElementsAs(features.map(_.getID))
              foreach(results) { result =>
                result.getAttributeCount mustEqual transform.length
                val matched = features.find(_.getID == result.getID).get
                foreach(transform)(t => result.getAttribute(t) mustEqual matched.getAttribute(t))
              }
            }
          }
        }
      }
    }

    "support sorting and limiting" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        foreach(Seq(SortOrder.ASCENDING, SortOrder.DESCENDING)) { sortOrder =>
          val query = new Query(sft.getTypeName)
          query.setSortBy(FilterHelper.ff.sort("name", sortOrder))
          query.setMaxFeatures(1)
          val results = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
          results must haveSize(1)
          if (sortOrder == SortOrder.ASCENDING) {
            results.head.getID mustEqual "0"
          } else {
            results.head.getID mustEqual "9"
          }
        }
      }
    }

    "support not returning FID" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        val query = new Query(sft.getTypeName)
        query.getHints.put(QueryHints.INCLUDE_FID, false)
        val results1 = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        val results2 = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results1 must haveSize(10)
        results2 must haveSize(10)
        results1.map(_.getID).intersect(results2.map(_.getID)) must beEmpty
      }
    }

    "support append without fid" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach { feature =>
            val featureWithEmptyFid = ScalaSimpleFeature.copy(feature)
            featureWithEmptyFid.setId(null)
            FeatureUtils.write(writer, featureWithEmptyFid)
          }
        }
        val results =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
        results.map(_.getID) must contain(allOf(beUUID))
      }
    }

    "support updates" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
        WithClose(ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter("IN ('0', '1', '2')"), Transaction.AUTO_COMMIT)) { writer =>
          def modify(f: SimpleFeature): Unit = {
            f.getID match {
              case "0" => writer.remove()
              case "1" => f.setAttribute("dtg", "2017-06-05T04:03:02.0001Z"); writer.write() // note: move partition
              case "2" => f.setAttribute("name", "test0"); writer.write()
            }
          }
          foreach(0 to 2) { _ =>
            writer.hasNext must beTrue
            modify(writer.next)
            ok
          }
          writer.hasNext must beFalse
        }

        val expected = features.drop(1).map(ScalaSimpleFeature.copy)
        expected.head.setAttribute("dtg", "2017-06-05T04:03:02.0001Z")
        expected(1).setAttribute("name", "test0")

        foreach(filters) { filter =>
          val query = new Query(sft.getTypeName, filter)
          val results =
            CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID)
          results mustEqual expected
        }
      }
    }

    "support transactions" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        ds.createSchema(sft)

        def read(tx: Transaction): Seq[SimpleFeature] =
          CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), tx)).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID)

        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.take(5).foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }

        val expected = features.drop(1).map(ScalaSimpleFeature.copy)
        expected.head.setAttribute("name", "updated")

        WithClose(new DefaultTransaction()) { tx =>
          WithClose(ds.getFeatureWriterAppend(sft.getTypeName, tx)) { writer =>
            features.drop(5).foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
          }
          WithClose(ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter("IN ('0', '1')"), tx)) { writer =>
            foreach(0 to 1) { _ =>
              writer.hasNext must beTrue
              val f = writer.next
              f.getID match {
                case "0" => writer.remove()
                case "1" => f.setAttribute("name", "updated"); writer.write()
              }
              ok
            }
            writer.hasNext must beFalse
          }
          // uncommitted changes are not visible, inside or outside the transaction
          read(tx) mustEqual features.take(5)
          read(Transaction.AUTO_COMMIT) mustEqual features.take(5)

          tx.commit()

          read(tx) mustEqual expected
          read(Transaction.AUTO_COMMIT) mustEqual expected

          // verify feature store methods, and rollback
          val store = ds.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore]
          store.setTransaction(tx)
          store.removeFeatures(ECQL.toFilter("IN ('2')"))
          store.modifyFeatures("name", "updated", ECQL.toFilter("IN ('3')"))
          read(Transaction.AUTO_COMMIT) mustEqual expected

          tx.rollback()

          read(Transaction.AUTO_COMMIT) mustEqual expected

          store.removeFeatures(ECQL.toFilter("IN ('2')"))
          tx.commit()

          read(Transaction.AUTO_COMMIT) mustEqual expected.filterNot(_.getID == "2")

          // conflicting changes are rejected
          store.removeFeatures(ECQL.toFilter("IN ('3')"))
          WithClose(ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter("IN ('3')"), Transaction.AUTO_COMMIT)) { writer =>
            writer.hasNext must beTrue
            writer.next.setAttribute("name", "conflict")
            writer.write()
          }
          tx.commit() must throwA[ConflictException]
          tx.rollback()

          // a feature can only be modified once per transaction
          store.removeFeatures(ECQL.toFilter("IN ('4')"))
          store.removeFeatures(ECQL.toFilter("IN ('4')")) must throwA[ConflictException]
          store.modifyFeatures("name", "updated", ECQL.toFilter("IN ('4')")) must throwA[ConflictException]
          tx.rollback()

          // conflicts with auto-commit are raised when the writer is closed
          val writer = ds.getFeatureWriter(sft.getTypeName, ECQL.toFilter("IN ('4')"), Transaction.AUTO_COMMIT)
          try {
            writer.hasNext must beTrue
            writer.next.setAttribute("name", "conflict")
            ds.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore]
              .modifyFeatures("name", "updated", ECQL.toFilter("IN ('4')"))
            writer.write()
          } finally {
            writer.close() must throwA[ConflictException]
          }

          // changes that aren't committed are discarded when the transaction is closed
          store.removeFeatures(ECQL.toFilter("IN ('4')"))
        }

        val result = read(Transaction.AUTO_COMMIT)
        result.map(_.getID) mustEqual expected.map(_.getID).filterNot(_ == "2")
        result.find(_.getID == "3").map(_.getAttribute("name")) must beSome[AnyRef]("conflict")
        result.find(_.getID == "4").map(_.getAttribute("name")) must beSome[AnyRef]("updated")
      }
    }

    "raise conflicts in transactions with multiple feature types" in {
      WithClose(DataStoreFinder.getDataStore(newParams().asJava)) { ds =>
        val typeNames = Seq("parquet", "parquet2")
        typeNames.foreach { typeName =>
          ds.createSchema(SimpleFeatureTypes.renameSft(sft, typeName))
          WithClose(ds.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)) { writer =>
            features.take(2).foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
          }
        }

        def ids(typeName: String): Seq[String] =
          CloseableIterator(ds.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT)).map(_.getID).toList.sorted

        WithClose(new DefaultTransaction()) { tx =>
          val stores = typeNames.map { typeName =>
            val store = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
            store.setTransaction(tx)
            store
          }
          // both types conflict
          foreach(typeNames.zip(stores)) { case (typeName, store) =>
            store.removeFeatures(ECQL.toFilter("IN ('0')"))
            ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].modifyFeatures("name", "conflict", ECQL.toFilter("IN ('0')"))
            ok
          }
          tx.commit() must throwA[ConflictException]
          tx.rollback()

          // only one type conflicts - the other is committed, and isn't re-applied by a re-try
          stores.head.removeFeatures(ECQL.toFilter("IN ('1')"))
          stores.last.removeFeatures(ECQL.toFilter("IN ('1')"))
          ds.getFeatureSource(typeNames.last).asInstanceOf[SimpleFeatureStore].modifyFeatures("name", "conflict", ECQL.toFilter("IN ('1')"))
          tx.commit() must throwA[ConflictException]
          ids(typeNames.head) mustEqual Seq("0")
          ids(typeNames.last) mustEqual Seq("0", "1")
          tx.commit() must throwA[ConflictException]
          tx.rollback()
          tx.commit()
        }
        ids(typeNames.head) mustEqual Seq("0")
        ids(typeNames.last) mustEqual Seq("0", "1")
      }
    }

    "support different geometry types" in {
      val types = Seq(
        ("LineString", createLine _),
        ("Polygon",    createPolygon _),
        ("Geometry",   (i: Int) => if (i % 2 == 0) { createLine(i) } else { createPoint(i) })
      )

      val all = types.map { case (geom, createGeom) =>
        val (sft, features) = createFormat(geom, createGeom)
        sft.getUserData.put("geomesa.mixed.geometries", "true")
        val renamed = SimpleFeatureTypes.renameSft(sft, geom)
        val renamedFeatures = features.map(ScalaSimpleFeature.copy(renamed, _))
        (renamed, renamedFeatures)
      }

      val params = newParams()
      foreach(all) { case (sft, features) =>
        WithClose(DataStoreFinder.getDataStore(params.asJava)) { ds =>
          ds must not(beNull)
          ds.getTypeNames.toSeq must not(contain(sft.getTypeName))
          ds.createSchema(sft)
          WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
            features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
          }

          val fs = ds.getFeatureSource(sft.getTypeName)
          fs must not(beNull)

          // verify metadata - count and bounds
          fs.getCount(Query.ALL) mustEqual 10
          val env = new ReferencedEnvelope(CRS_EPSG_4326)
          features.foreach(f => env.expandToInclude(f.getDefaultGeometry.asInstanceOf[Geometry].getEnvelopeInternal))
          compareBounds(fs.getBounds, env, 10) // xz2 inversion is not very precise...

          foreach(Seq("INCLUDE", s"bbox(geom,${env.getMinX},${env.getMinY},${env.getMaxX},${env.getMaxY})")) { filter =>
            val query = new Query(sft.getTypeName, ECQL.toFilter(filter))
            CloseableIterator(fs.getFeatures(query).features()).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID) mustEqual features
            val transform = new Query(sft.getTypeName, ECQL.toFilter(filter), "dtg", "geom")
            val transformSft = SimpleFeatureTypes.createType(sft.getTypeName,
              s"dtg:Date,*geom:${sft.getGeometryDescriptor.getType.getBinding.getSimpleName}")
            CloseableIterator(fs.getFeatures(transform).features()).map(ScalaSimpleFeature.copy).toList.sortBy(_.getID) mustEqual
              features.map(ScalaSimpleFeature.retype(transformSft, _))
          }
        }
      }
    }

    "query structural json features with json-path filters and projections" in {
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

      val sft = SimpleFeatureTypes.createType("json-query", "props:String:json=true,dtg:Date,*geom:Point:srid=4326")
      sft.getDescriptor("props").getUserData.put(AttributeOptions.OptJsonSchema, avro)
      sft.setScheme("daily")

      val jsonValues = Seq(
        """{"name":"alice","age":30,"tags":["a","b"],"scores":{"x":1,"y":2},"nested":{"flag":true}}""",
        """{"age":7,"tags":[],"scores":{}}""",
        """{"name":null,"age":99,"tags":["z"],"scores":{"k":42},"nested":null}""",
        """{"name":"dave","age":11,"tags":["p","q","r"],"scores":{"a":10},"nested":{"flag":false}}""",
        null // null json value -> null attribute
      )

      val features = jsonValues.zipWithIndex.map { case (json, i) =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(org.geotools.util.factory.Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.getUserData.put("geomesa.feature.visibility", "user")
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

      WithClose(DataStoreFinder.getDataStore(newParams().asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.createSchema(sft)
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }

        val filters = Seq(
          ECQL.toFilter("INCLUDE") -> features,
          ECQL.toFilter(""""$.props.name" = 'alice'""") -> features.take(1),
          ECQL.toFilter(""""$.props.age" > 20""") -> (features.take(1) ++ features.slice(2, 3)),
          ECQL.toFilter(""""$.props.age" = 7""") -> features.slice(1, 2),
          ECQL.toFilter(""""$.props.nested.flag" = true""") -> features.take(1),
          ECQL.toFilter("""jsonPath('$.props.nested[?(@.flag == true)].flag') = true""") -> features.take(1),
        )
        val pathTransform = """"$.props.name""""
        val transforms = Seq(null, Array("props", "geom"), Array(pathTransform, "dtg", "geom"))

        foreach(filters) { case (filter, expected) =>
          foreach(transforms) { transform =>
            val query = new Query(sft.getTypeName, filter, transform: _*)
            val results =
              CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).map(ScalaSimpleFeature.copy).toList
            results.map(_.getID).sorted mustEqual expected.map(_.getID)
            val byId = results.map(f => f.getID -> f).toMap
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
      }
    }
  }

  private def compareBounds(bounds: ReferencedEnvelope, expected: ReferencedEnvelope, delta: Double = 0.01): MatchResult[_] = {
    def toSeq(b: ReferencedEnvelope): Seq[Double] = Seq(b.getMinX, b.getMinY, b.getMaxX, b.getMaxY)
    foreach(toSeq(bounds).zip(toSeq(expected))) { case (b, e) =>
      b must beCloseTo(e, delta)
    }
  }
}
