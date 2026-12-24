/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.{AllNodesFailedException, DefaultConsistencyLevel}
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import com.datastax.oss.driver.api.core.servererrors.UnavailableException
import org.geotools.api.data._
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.feature.simple.SimpleFeatureTypeBuilder
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.junit.runner.RunWith
import org.locationtech.geomesa.cassandra.data.CassandraDataStoreFactory.Params
import org.locationtech.geomesa.cassandra.utils.CassandraBatchScan.TimedRows
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.filter.FilterHelper
import org.locationtech.geomesa.index.conf.{QueryHints, QueryProperties}
import org.locationtech.geomesa.index.geotools.GeoMesaDataStoreFactory.LooseBBoxParam
import org.locationtech.geomesa.index.metadata.{GeoMesaMetadata, TableBasedMetadata}
import org.locationtech.geomesa.index.stats.MetadataBackedStats.CountKey
import org.locationtech.geomesa.index.stats.impl.CountStat
import org.locationtech.geomesa.index.utils.{ExplainString, Explainer}
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.concurrent.CachedThreadPool
import org.locationtech.geomesa.utils.conf.FeatureExpiration.FeatureTimeExpiration
import org.locationtech.geomesa.utils.geotools.converters.FastConverter
import org.locationtech.geomesa.utils.geotools.sft.SimpleFeatureSpecParser
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SchemaBuilder, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.CloseWithLogging
import org.slf4j.LoggerFactory
import org.specs2.matcher.MatchResult
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.cassandra.{CassandraContainer, CassandraDatabaseDelegate}
import org.testcontainers.containers.BindMode
import org.testcontainers.containers.output.Slf4jLogConsumer
import org.testcontainers.utility.{DockerImageName, MountableFile}

import java.io.IOException
import scala.concurrent.duration.DurationInt

@RunWith(classOf[JUnitRunner])
class CassandraDataStoreTest extends Specification with BeforeAfterAll {

  import scala.collection.JavaConverters._

  sequential

  protected def createContainer(): CassandraContainer = {
    new CassandraContainer(DockerImageName.parse("cassandra").withTag(sys.props.getOrElse("cassandra.docker.tag", "5.0.9")))
      // skip fsyncs of the system tables, which speeds up schema changes
      .withEnv("JVM_EXTRA_OPTS", "-Dcassandra.unsafesystem=true")
      .withLogConsumer(new Slf4jLogConsumer(LoggerFactory.getLogger("cassandra")))
      .withFileSystemBind(MountableFile.forClasspathResource("init.cql").getResolvedPath, "/init.cql", BindMode.READ_ONLY)
  }

  val container: CassandraContainer = createContainer()

  lazy val params: Map[String, String] = Map(
    Params.ContactPointParam.getName -> s"${container.getContactPoint.getHostString}:${container.getContactPoint.getPort}",
    Params.LocalDatacenterParam.getName -> "datacenter1",
    Params.KeySpaceParam.getName -> "geomesa_cassandra",
    Params.CatalogParam.getName -> "test_sft"
  )
  var ds: CassandraDataStore = _

  override def beforeAll(): Unit = {
    container.start()
    // re-create initScript logic without using copyFileToContainer (which fails with rootless docker)
    new CassandraDatabaseDelegate(container).execute(null, "/init.cql", -1, false, false)
    ds = DataStoreFinder.getDataStore(params.asJava).asInstanceOf[CassandraDataStore]
  }

  override def afterAll(): Unit = {
    CloseWithLogging(ds)
    container.close()
  }

  "CassandraDataStore" should {

    "throw meaningful exceptions for invalid parameters" in {
      DataStoreFinder.getDataStore(Map(
        Params.ContactPointParam.getName -> "localhost",
        Params.LocalDatacenterParam.getName -> "datacenter1",
        Params.KeySpaceParam.getName -> "geomesa_cassandra",
        Params.CatalogParam.getName -> "test_sft"
      ).asJava) must throwAn[IllegalArgumentException](s"Invalid parameter '${Params.ContactPointParam.key}'")
      DataStoreFinder.getDataStore(Map(
        Params.ContactPointParam.getName -> "localhost:foo",
        Params.LocalDatacenterParam.getName -> "datacenter1",
        Params.KeySpaceParam.getName -> "geomesa_cassandra",
        Params.CatalogParam.getName -> "test_sft"
      ).asJava) must throwAn[IllegalArgumentException](s"Invalid parameter '${Params.ContactPointParam.key}'")
    }

    "work with points" in {
      val typeName = "testpoints"

      ds.getSchema(typeName) must beNull

      ds.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))

      val sft = ds.getSchema(typeName)

      sft must not(beNull)

      val ns = DataStoreFinder.getDataStore((params ++
          Map(CassandraDataStoreFactory.Params.NamespaceParam.key -> "ns0")).asJava).getSchema(typeName).getName
      ns.getNamespaceURI mustEqual "ns0"
      ns.getLocalPart mustEqual typeName

      val fs = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]

      val toAdd = (0 until 10).map { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name$i")
        sf.setAttribute(1, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute(2, s"POINT(4$i 5$i)")
        sf: SimpleFeature
      }

      val ids = fs.addFeatures(new ListFeatureCollection(sft, toAdd.asJava))
      ids.asScala.map(_.getID) must containTheSameElementsAs((0 until 10).map(_.toString))

      forall(Seq(true, false)) { loose =>
        val ds = DataStoreFinder.getDataStore((params ++ Map(LooseBBoxParam.getName -> loose)).asJava).asInstanceOf[CassandraDataStore]
        forall(Seq(null, Array("geom"), Array("geom", "dtg"), Array("geom", "name"))) { transforms =>
          testQuery(ds, typeName, "INCLUDE", transforms, toAdd)
          testQuery(ds, typeName, "IN('0', '2')", transforms, Seq(toAdd(0), toAdd(2)))
          testQuery(ds, typeName, "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, toAdd.dropRight(2))
          testQuery(ds, typeName, "bbox(geom,42,48,52,62)", transforms, toAdd.drop(2))
          testQuery(ds, typeName, "name < 'name5'", transforms, toAdd.take(5))
          testQuery(ds, typeName, "name = 'name5' OR name = 'name7'", transforms, Seq(toAdd(5), toAdd(7)))
          testQuery(ds, typeName, "(name = 'name5' OR name = 'name6') and bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", transforms, Seq(toAdd(5), toAdd(6)))
          // open-ended time filters
          testQuery(ds, typeName, "dtg AFTER 2014-01-05T12:00:00.000Z", transforms, toAdd.drop(5))
          testQuery(ds, typeName, "dtg BEFORE 2014-01-05T12:00:00.000Z", transforms, toAdd.take(5))
          testQuery(ds, typeName, "dtg > '2014-01-08T00:00:00.000Z'", transforms, toAdd.drop(7))
          testQuery(ds, typeName, "dtg BEFORE 2014-01-02T12:00:00.000Z OR dtg AFTER 2014-01-08T12:00:00.000Z", transforms,
            toAdd.take(2) ++ toAdd.drop(8))
        }
      }

      // open-ended time filter with a spatial filter, forced to use the z3 index (the z values are only applied
      // client-side for the open-ended periods)
      foreach(Seq("dtg AFTER 2014-01-05T12:00:00.000Z", "dtg BEFORE 2014-01-05T12:00:00.000Z")) { time =>
        val query = new Query(typeName, ECQL.toFilter(s"bbox(geom,42,48,52,62) AND $time"))
        query.getHints.put(QueryHints.QUERY_INDEX, "z3")
        val expected = if (time.contains("AFTER")) { toAdd.drop(5) } else { toAdd.slice(2, 5) }
        val ids = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).toList.map(_.getID)
        ids must haveLength(expected.length)
        ids must containTheSameElementsAs(expected.map(_.getID))
      }

      def testTransforms(ds: CassandraDataStore) = {
        val transforms = Array("derived=strConcat('hello',name)", "geom")
        forall(Seq(("INCLUDE", toAdd), ("bbox(geom,42,48,52,62)", toAdd.drop(2)))) { case (filter, results) =>
          val fr = ds.getFeatureReader(new Query(typeName, ECQL.toFilter(filter), transforms: _*), Transaction.AUTO_COMMIT)
          val features = CloseableIterator(fr).toList
          features.headOption.map(f => SimpleFeatureTypes.encodeType(f.getFeatureType)) must
              beSome("derived:String,*geom:Point:srid=4326")
          features.map(_.getID) must containTheSameElementsAs(results.map(_.getID))
          forall(features) { feature =>
            feature.getAttribute("derived") mustEqual s"helloname${feature.getID}"
            feature.getAttribute("geom") mustEqual results.find(_.getID == feature.getID).get.getAttribute("geom")
          }
        }
      }

      testTransforms(ds)

      def testLooseBbox(ds: CassandraDataStore, loose: Boolean): MatchResult[Option[String]] = {
        val filter = ECQL.toFilter("dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z")
        val out = new ExplainString
        ds.getQueryPlan(new Query(typeName, filter), explainer = out)
        val filterLine = "Client-side filter: "
        val clientSideFilter = out.toString.split("\n").map(_.trim).find(_.startsWith(filterLine)).map(_.substring(filterLine.length))
        if (loose) {
          clientSideFilter must beSome("none")
        } else {
          clientSideFilter must beSome(FilterHelper.toString(filter))
        }
      }

      // test default loose bbox config
      testLooseBbox(ds, loose = false)

      forall(Seq(true, "true", java.lang.Boolean.TRUE)) { loose =>
        val ds = DataStoreFinder.getDataStore((params ++ Map(LooseBBoxParam.getName -> loose)).asJava).asInstanceOf[CassandraDataStore]
        testLooseBbox(ds, loose = true)
      }

      forall(Seq(false, "false", java.lang.Boolean.FALSE)) { loose =>
        val ds = DataStoreFinder.getDataStore((params ++ Map(LooseBBoxParam.getName -> loose)).asJava).asInstanceOf[CassandraDataStore]
        testLooseBbox(ds, loose = false)
      }

      ds.getFeatureSource(typeName).removeFeatures(ECQL.toFilter(toAdd.map(_.getID).mkString("IN('", "','", "')")))

      forall(Seq("INCLUDE",
        "IN('0', '2')",
        "bbox(geom,42,48,52,62)",
        "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z",
        "(name = 'name5' OR name = 'name6') and bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z",
        "name < 'name5'",
        "name = 'name5'")) { filter =>
        val fr = ds.getFeatureReader(new Query(typeName, ECQL.toFilter(filter)), Transaction.AUTO_COMMIT)
        CloseableIterator(fr).toList must beEmpty
      }
    }

    "handle bounds exclusivity" in {
      val typeName = "testquerybounds"

      ds.getSchema(typeName) must beNull

      ds.createSchema(SimpleFeatureTypes.createType(typeName, "dtg:Date,*geom:Point:srid=4326"))

      val sft = ds.getSchema(typeName)

      val feature = ScalaSimpleFeature.create(sft, "0", "2019-03-18T00:00:00.000Z", "POINT (-122.32876 47.75205)")
      feature.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)

      val ids = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
          .addFeatures(new ListFeatureCollection(sft, feature))
      ids.asScala.map(_.getID) mustEqual Seq("0")

      val filter = ECQL.toFilter("dtg = '2019-03-18T00:00:00.000Z' AND " +
          "bbox(geom, -122.33072251081467,47.75143951177597,-122.32643097639084,47.753048837184906)")

      val query = new Query(typeName, filter)
      val results = CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).toList
      results mustEqual Seq(feature)
    }

    "work with polys" in {
      val typeName = "testpolys"

      ds.getSchema(typeName) must beNull

      ds.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Polygon:srid=4326"))

      val sft = ds.getSchema(typeName)

      sft must not(beNull)

      val fs = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]

      val toAdd = (0 until 10).map { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name$i")
        sf.setAttribute(1, s"2014-01-01T0$i:00:01.000Z")
        sf.setAttribute(2, s"POLYGON((-120 4$i, -120 50, -125 50, -125 4$i, -120 4$i))")
        sf: SimpleFeature
      }

      val ids = fs.addFeatures(new ListFeatureCollection(sft, toAdd.asJava))
      ids.asScala.map(_.getID) must containTheSameElementsAs((0 until 10).map(_.toString))

      testQuery(ds, typeName, "INCLUDE", null, toAdd)
      testQuery(ds, typeName, "IN('0', '2')", null, Seq(toAdd(0), toAdd(2)))
      testQuery(ds, typeName, "bbox(geom,-126,38,-119,52) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-01T07:59:59.000Z", null, toAdd.dropRight(2))
      testQuery(ds, typeName, "bbox(geom,-126,42,-119,45)", null, toAdd.dropRight(4))
      testQuery(ds, typeName, "name < 'name5'", null, toAdd.take(5))
      testQuery(ds, typeName, "(name = 'name5' OR name = 'name6') and bbox(geom,-126,38,-119,52) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-01T07:59:59.000Z", null, Seq(toAdd(5), toAdd(6)))
      // open-ended time filters
      testQuery(ds, typeName, "dtg AFTER 2014-01-01T04:30:00.000Z", null, toAdd.drop(5))
      testQuery(ds, typeName, "dtg BEFORE 2014-01-01T04:30:00.000Z", null, toAdd.take(5))
    }

    "apply full table scan blocks to open-ended time filters" in {
      val typeName = "testblockfulltable"

      ds.getSchema(typeName) must beNull

      ds.createSchema(SimpleFeatureTypes.createType(typeName, "dtg:Date,*geom:Point:srid=4326"))

      val sft = ds.getSchema(typeName)

      val toAdd = (0 until 10).map { i =>
        val sf = ScalaSimpleFeature.create(sft, i.toString, f"2014-01-${i + 1}%02dT00:00:01.000Z", s"POINT(4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf: SimpleFeature
      }

      ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].addFeatures(new ListFeatureCollection(sft, toAdd.asJava))

      // open-ended periods are selected with a single 'allow filtering' statement (not one per shard),
      // while the boundary period still uses the index
      foreach(Seq("dtg AFTER 2014-01-05T12:00:00.000Z", "dtg BEFORE 2014-01-05T12:00:00.000Z")) { filter =>
        val plans = ds.getQueryPlan(new Query(typeName, ECQL.toFilter(filter)))
        val statements = plans.flatMap(_.asInstanceOf[CassandraQueryPlan].ranges).map(_.getQuery)
        val (filtering, indexed) = statements.partition(_.contains("ALLOW FILTERING"))
        filtering must haveLength(1)
        filtering.head must not(contain("shard"))
        indexed must not(beEmpty)
      }

      def blocked(filter: String): MatchResult[Any] = {
        val query = new Query(typeName, ECQL.toFilter(filter))
        CloseableIterator(ds.getFeatureReader(query, Transaction.AUTO_COMMIT)).toList must throwA[RuntimeException].like {
          case e => Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" ") must
              contain("Full-table scans are disabled")
        }
      }

      QueryProperties.BlockFullTableScans.threadLocalValue.set("true")
      try {
        // bounded time filters can use the index
        testQuery(ds, typeName, "dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", null, toAdd.take(8))
        // open-ended time filters fall back to a full table scan in cassandra, so they should be blocked
        blocked("dtg AFTER 2014-01-05T12:00:00.000Z")
        blocked("dtg BEFORE 2014-01-05T12:00:00.000Z")
        // unless max features is set
        val limited = new Query(typeName, ECQL.toFilter("dtg AFTER 2014-01-05T12:00:00.000Z"), 10, null: Array[String], null)
        CloseableIterator(ds.getFeatureReader(limited, Transaction.AUTO_COMMIT)).toList.map(_.getID) must
            containTheSameElementsAs(toAdd.drop(5).map(_.getID))
      } finally {
        QueryProperties.BlockFullTableScans.threadLocalValue.remove()
      }

      // now they should go through
      testQuery(ds, typeName, "dtg AFTER 2014-01-05T12:00:00.000Z", null, toAdd.drop(5))
      testQuery(ds, typeName, "dtg BEFORE 2014-01-05T12:00:00.000Z", null, toAdd.take(5))
    }

    "apply the configured query consistency to reads" in {
      val typeName = "testconsistency"

      ds.getSchema(typeName) must beNull

      ds.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))

      val sft = ds.getSchema(typeName)

      val toAdd = (0 until 10).map { i =>
        val sf = ScalaSimpleFeature.create(sft, i.toString, s"name$i", f"2014-01-${i + 1}%02dT00:00:01.000Z", s"POINT(4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf: SimpleFeature
      }

      ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].addFeatures(new ListFeatureCollection(sft, toAdd.asJava))

      // covers full table scans, id, attribute, z3 with multiple ranges/shards and 'allow filtering' statements
      val filters = Seq(
        "INCLUDE",
        "IN('0', '2')",
        "name < 'name5'",
        "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z",
        "dtg AFTER 2014-01-05T12:00:00.000Z"
      )

      def statements(store: CassandraDataStore, filter: String): Seq[SimpleStatement] =
        store.getQueryPlan(new Query(typeName, ECQL.toFilter(filter))).flatMap(_.asInstanceOf[CassandraQueryPlan].ranges)

      def withConsistency[T](level: String)(fn: CassandraDataStore => T): T = {
        val params = this.params ++ Map(Params.QueryConsistencyParam.getName -> level)
        val store = DataStoreFinder.getDataStore(params.asJava).asInstanceOf[CassandraDataStore]
        try { fn(store) } finally { store.dispose() }
      }

      // by default, the consistency is not set and the driver default is used
      foreach(filters) { filter =>
        val ranges = statements(ds, filter)
        ranges must not(beEmpty)
        foreach(ranges)(_.getConsistencyLevel must beNull)
      }

      // when configured, it's applied to every query statement
      withConsistency("LOCAL_QUORUM") { store =>
        foreach(filters) { filter =>
          val ranges = statements(store, filter)
          ranges must not(beEmpty)
          foreach(ranges)(_.getConsistencyLevel mustEqual DefaultConsistencyLevel.LOCAL_QUORUM)
        }
        testQuery(store, typeName, "INCLUDE", null, toAdd)
      }

      // the test keyspace has a replication factor of 1, so it can't satisfy 'TWO' - this verifies that the
      // configured level is sent to cassandra for metadata reads
      withConsistency("TWO")(_.getTypeNames.toSeq) must throwAn[Exception].like { case e =>
        // the driver retries on the next node, so the error is reported per-node in an AllNodesFailedException
        val errors = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq.flatMap {
          case all: AllNodesFailedException => all +: all.getAllErrors.asScala.values.flatMap(_.asScala).toSeq
          case t => Seq(t)
        }
        errors must contain(beAnInstanceOf[UnavailableException])
      }

      // invalid values and levels that don't apply to regular reads are rejected
      foreach(Seq("ANY", "SERIAL", "LOCAL_SERIAL", "quorum", "FOO")) { level =>
        val params = this.params ++ Map(Params.QueryConsistencyParam.getName -> level)
        new CassandraDataStoreFactory().createDataStore(params.asJava) must throwAn[IOException].like { case e =>
          e.getMessage must contain(s"Invalid property for parameter '${Params.QueryConsistencyParam.getName}'")
          e.getMessage must contain("Accepted values are: ONE, TWO, THREE, QUORUM, ALL, LOCAL_ONE, LOCAL_QUORUM, EACH_QUORUM")
        }
      }
    }

    "disable uuid encoding of feature ids" in {
      import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

      // the fid column is text, so uuids can't be stored in their encoded (binary) form
      val configs = Seq(
        "testuuids" -> Map(SimpleFeatureTypes.Configs.FidsAreUuids -> "true"),
        "testuuidsencoded" ->
            Map(SimpleFeatureTypes.Configs.FidsAreUuids -> "true", SimpleFeatureTypes.Configs.FidsAreUuidEncoded -> "true")
      )

      foreach(configs) { case (typeName, userData) =>
        ds.getSchema(typeName) must beNull

        val toCreate = SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326")
        userData.foreach { case (k, v) => toCreate.getUserData.put(k, v) }
        toCreate.isUuidEncoded must beTrue
        ds.createSchema(toCreate)

        val sft = ds.getSchema(typeName)
        sft.isUuid must beTrue
        sft.isUuidEncoded must beFalse

        // include uuids with bytes that aren't valid utf-8 when encoded
        val ids = Seq(
          "2f1c3d4e-5a6b-4c7d-8e9f-0a1b2c3d4e5f",
          "9b8a7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d",
          "ffffffff-ffff-4fff-bfff-ffffffffffff",
          "00000000-0000-4000-8000-000000000000"
        )

        val toAdd = ids.zipWithIndex.map { case (id, i) =>
          val sf = ScalaSimpleFeature.create(sft, id, s"name$i", f"2014-01-${i + 1}%02dT00:00:01.000Z", s"POINT(4$i 5$i)")
          sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          sf: SimpleFeature
        }

        val fs = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
        fs.addFeatures(new ListFeatureCollection(sft, toAdd.asJava)).asScala.map(_.getID) must containTheSameElementsAs(ids)

        // query each index
        testQuery(ds, typeName, "INCLUDE", null, toAdd)
        testQuery(ds, typeName, s"IN('${ids(0)}', '${ids(2)}')", null, Seq(toAdd(0), toAdd(2)))
        testQuery(ds, typeName, "name = 'name1'", null, Seq(toAdd(1)))
        testQuery(ds, typeName, "bbox(geom,38,48,52,62)", null, toAdd)
        testQuery(ds, typeName, "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", null, toAdd)

        // deletes have to remove the rows from each index
        fs.removeFeatures(ECQL.toFilter(s"IN('${ids(1)}')"))
        val remaining = toAdd.filterNot(_.getID == ids(1))
        testQuery(ds, typeName, "INCLUDE", null, remaining)
        testQuery(ds, typeName, s"IN('${ids(1)}')", null, Seq.empty)
        testQuery(ds, typeName, "name = 'name1'", null, Seq.empty)
        testQuery(ds, typeName, "bbox(geom,38,48,52,62) and dtg DURING 2014-01-01T00:00:00.000Z/2014-01-08T12:00:00.000Z", null, remaining)

        ds.removeSchema(typeName)
        ds.getSchema(typeName) must beNull
      }
    }

    "delete schemas" in {
      val typeName = "testdelete"

      ds.getSchema(typeName) must beNull

      val inputsft =
        SchemaBuilder.builder()
          .addString("name")
          .addDate("dtg")
          .addPoint("geom", default = true)
          .userData.indices(List("z3"))
          .build(typeName)

      ds.createSchema(inputsft)

      val sft = ds.getSchema(typeName)

      sft must not(beNull)

      val fs = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]

      val toAdd = (0 until 2).map { i =>
        val sf = new ScalaSimpleFeature(sft, i.toString)
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf.setAttribute(0, s"name$i")
        sf.setAttribute(1, f"2014-01-${i + 1}%02dT00:00:01.000Z")
        sf.setAttribute(2, s"POINT(4$i 5$i)")
        sf: SimpleFeature
      }

      val ids = fs.addFeatures(new ListFeatureCollection(sft, toAdd.asJava))
      ids.asScala.map(_.getID) must containTheSameElementsAs((0 until 2).map(_.toString))

      val filters = Seq("INCLUDE", "IN('0', '1')", "name = 'name0' OR name = 'name1'", "bbox(geom, 39, 49, 42, 52)",
        "bbox(geom, 39, 49, 42, 52) AND dtg during 2014-01-01T00:00:00.000Z/2014-01-03T00:00:00.000Z")

      forall(filters) { f =>
        CloseableIterator(fs.getFeatures(ECQL.toFilter(f)).features()).toList must containTheSameElementsAs(toAdd)
      }

      val fw = ds.getFeatureWriter(typeName, ECQL.toFilter("IN('1')"), Transaction.AUTO_COMMIT)
      fw.hasNext must beTrue
      fw.next
      fw.remove()
      fw.hasNext must beFalse
      fw.close()

      forall(filters) { f =>
        CloseableIterator(fs.getFeatures(ECQL.toFilter(f)).features()).toList mustEqual Seq(toAdd.head)
      }

      ds.removeSchema(typeName)

      ds.getSchema(typeName) must beNull
    }

    "support long attribute names" in {
      val long = "testsftverylongnaaaaaaaaaaammmmmmmeeeeeeeee"
      val spec = s"$long:String:index=true,dtg:Date,*geom:Point:srid=4326"
      foreach(Seq("testnames", long)) { typeName =>
        ds.getSchema(typeName) must beNull
        ds.createSchema(SimpleFeatureTypes.createType(typeName, spec)) must not(throwAn[Exception])
      }
    }

    "support ingest-time feature expiry" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "testexpiry"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      def ttl(table: String): Int = {
        val cql = "SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?"
        ds.session.execute(SimpleStatement.newInstance(cql, "geomesa_cassandra", table)).one().getInt(0)
      }
      def ttls(): Seq[Int] = ds.getAllIndexTableNames(typeName).map(ttl)
      def update(expiry: String): Unit = {
        val sft = SimpleFeatureTypes.copy(ds.getSchema(typeName))
        sft.getUserData.put(FeatureExpiration, expiry) // an empty value removes the expiry
        ds.updateSchema(typeName, sft)
      }
      def query(filter: String): Seq[SimpleFeature] =
        CloseableIterator(ds.getFeatureReader(new Query(typeName, ECQL.toFilter(filter)), Transaction.AUTO_COMMIT)).toList

      ds.getSchema(typeName) must beNull
      ds.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$FeatureExpiration='5 seconds'"))
      val sft = ds.getSchema(typeName)
      sft must not(beNull)

      ds.getAllIndexTableNames(typeName) must haveLength(4) // id, z3, z2, attr
      ttls() must contain(beEqualTo(5)).forall
      ttl(params(Params.CatalogParam.getName)) mustEqual 0 // the catalog table should never expire

      val features = (0 until 2).map { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"name$i", "2024-01-01T00:00:00.000Z", s"POINT(4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf: SimpleFeature
      }
      ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
          .addFeatures(new ListFeatureCollection(sft, features.asJava))

      val filters = Seq("INCLUDE", "IN('0', '1')", "name = 'name0' OR name = 'name1'", "bbox(geom, 39, 49, 42, 52)",
        "bbox(geom, 39, 49, 42, 52) AND dtg during 2023-12-31T00:00:00.000Z/2024-01-02T00:00:00.000Z")

      foreach(filters)(f => query(f) must containTheSameElementsAs(features))
      eventually(40, 500.millis)(foreach(filters)(f => query(f) must beEmpty))

      // update the expiry on the existing tables
      update("1 day")
      ttls() must contain(beEqualTo(86400)).forall
      // remove the expiry
      update("")
      ttls() must contain(beEqualTo(0)).forall

      // switching to attribute-based expiration removes the table-level ttl
      update("1 day")
      ttls() must contain(beEqualTo(86400)).forall
      // updating with the same expiration re-applies the ttl, e.g. for tables created before expiration was supported
      ds.getAllIndexTableNames(typeName).foreach { table =>
        ds.session.execute(org.locationtech.geomesa.cassandra.schemaStatement(s"ALTER TABLE $table WITH default_time_to_live = 0"))
      }
      ttls() must contain(beEqualTo(0)).forall
      update("1 day")
      ttls() must contain(beEqualTo(86400)).forall
      update("dtg(1 day)")
      ttls() must contain(beEqualTo(0)).forall

      // unsupported expirations
      update("7301 days") must throwAn[IllegalArgumentException]
      ds.getSchema(typeName).getUserData.get(FeatureExpiration) mustEqual "dtg(1 day)"
      val unsupported = SimpleFeatureTypes.createType("testexpiryinvalid", s"$spec;$FeatureExpiration='7301 days'")
      ds.createSchema(unsupported) must throwAn[IllegalArgumentException]
      ds.getSchema("testexpiryinvalid") must beNull

      ds.removeSchema(typeName)
      ds.getSchema(typeName) must beNull
    }

    "support attribute-based feature expiry" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "testattributeexpiry"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      def query(filter: String): Seq[SimpleFeature] =
        CloseableIterator(ds.getFeatureReader(new Query(typeName, ECQL.toFilter(filter)), Transaction.AUTO_COMMIT)).toList

      ds.getSchema(typeName) must beNull
      // only update the stats through analyze
      ds.createSchema(SimpleFeatureTypes.createType(typeName,
        s"$spec;$FeatureExpiration='dtg(5 seconds)',${CassandraGeoMesaStats.StatsUpdateKey}=analyze"))
      val sft = ds.getSchema(typeName)
      sft must not(beNull)

      val tables = ds.getAllIndexTableNames(typeName)
      tables must haveLength(4) // id, z3, z2, attr
      // no table-level ttl, as it's set per row
      foreach(tables) { table =>
        val cql = "SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?"
        ds.session.execute(SimpleStatement.newInstance(cql, "geomesa_cassandra", table)).one().getInt(0) mustEqual 0
      }

      val now = System.currentTimeMillis()
      val dates = Seq(
        new java.util.Date(now), // expires in 5 seconds
        new java.util.Date(now - 86400000L), // already expired, not written
        null, // no date to expire from, expired like in other data stores
        new java.util.Date(now + 365L * 86400000L) // expires in a year
      )
      val features = dates.zipWithIndex.map { case (date, i) =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"name$i", date, s"POINT(4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf: SimpleFeature
      }
      ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
          .addFeatures(new ListFeatureCollection(sft, features.asJava))

      val filters = Seq("INCLUDE", "IN('0', '1', '2', '3')", "name IN ('name0', 'name1', 'name2', 'name3')",
        "bbox(geom, 39, 49, 44, 54)")

      foreach(filters)(f => query(f).map(_.getID) must containTheSameElementsAs(Seq("0", "3")))

      // check the ttl on the stored rows
      foreach(tables) { table =>
        val ttl = ds.session.execute(s"SELECT TTL(sf) FROM $table").all().asScala.map(_.getInt(0))
        ttl must haveLength(2)
        ttl.max must beBetween(365 * 86400 - 60, 365 * 86400 + 5)
        ttl.min must beBetween(1, 5)
      }

      // ttls are capped at the max supported by cassandra
      val expiration = FeatureTimeExpiration("dtg", sft.indexOf("dtg"), 5.seconds)
      val farFuture = ScalaSimpleFeature.create(sft, "4", "name4", new java.util.Date(now + 100L * 365 * 86400000L),
        "POINT(44 54)")
      CassandraIndexAdapter.timeToLive(expiration, farFuture) mustEqual CassandraIndexAdapter.MaxTimeToLive

      eventually(40, 500.millis)(foreach(filters)(f => query(f).map(_.getID) mustEqual Seq("3")))

      // updating the feature recalculates the ttl - an expired date removes it
      val writer = ds.getFeatureWriter(typeName, ECQL.toFilter("IN('3')"), Transaction.AUTO_COMMIT)
      try {
        writer.hasNext must beTrue
        writer.next().setAttribute("dtg", new java.util.Date(now - 86400000L))
        writer.write()
      } finally {
        writer.close()
      }
      foreach(filters)(f => query(f) must beEmpty)

      ds.removeSchema(typeName)
      ds.getSchema(typeName) must beNull
    }

    "cache stats calculated by analyze" in {
      import SimpleFeatureTypes.Configs.{FeatureExpiration, StatsEnabled}

      val typeName = "teststats"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val statsTable = ds.stats.metadata.catalog

      def write(sft: SimpleFeatureType, ids: Range): Unit = {
        val features = ids.map { i =>
          val sf = ScalaSimpleFeature.create(sft, s"$i", s"name$i", f"2014-01-${i + 1}%02dT00:00:00.000Z", s"POINT(4$i 5$i)")
          sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          sf: SimpleFeature
        }
        val fs = ds.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore]
        fs.addFeatures(new ListFeatureCollection(sft, features.asJava))
      }
      def statRows(typeName: String): Seq[String] = {
        val cql = s"SELECT key FROM $statsTable WHERE sft = ?"
        ds.session.execute(SimpleStatement.newInstance(cql, typeName)).all().asScala.map(_.getString(0)).toSeq
      }
      // the generic date of the last analysis, which is also written when the schema is created
      def generated(typeName: String): java.util.Date =
        date(ds.metadata.read(typeName, GeoMesaMetadata.StatsGenerationKey, cache = false).orNull)
      def date(value: String): java.util.Date = FastConverter.convert(value, classOf[java.util.Date])

      ds.getSchema(typeName) must beNull
      // only update the stats through analyze
      ds.createSchema(SimpleFeatureTypes.createType(typeName,
        s"$spec;$FeatureExpiration='365 days',${CassandraGeoMesaStats.StatsUpdateKey}=analyze"))
      var sft = ds.getSchema(typeName)
      sft must not(beNull)

      write(sft, 0 until 4)

      // no cached stats before analyze
      ds.stats.getCount(sft) must beNone
      ds.stats.getCount(sft, ECQL.toFilter("bbox(geom,39,49,44,54) AND name = 'name1'")) must beNone
      ds.stats.getMinMax[String](sft, "name", exact = false) must beNone
      complete(ds, typeName) must beNone
      val created = generated(typeName)

      ds.stats.writer.analyze(sft) must not(beEmpty)
      // the stats are a snapshot, which isn't marked as complete for ingest updates
      complete(ds, typeName) must beNone
      generated(typeName).after(created) must beTrue

      ds.stats.getCount(sft) must beSome(4L)
      ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name3"))
      ds.stats.getMinMax[java.util.Date](sft, "dtg", exact = false).map(_.bounds) must
          beSome((date("2014-01-01T00:00:00.000Z"), date("2014-01-04T00:00:00.000Z")))
      val bounds = ds.getFeatureSource(typeName).getBounds
      (bounds.getMinX, bounds.getMinY, bounds.getMaxX, bounds.getMaxY) mustEqual ((40d, 50d, 43d, 53d))
      ds.stats.getTopK[String](sft, "name", exact = false).map(_.topK(10).map(_._1).toSeq) must
          beSome(containTheSameElementsAs(Seq("name0", "name1", "name2", "name3")))
      ds.getFeatureSource(typeName).getCount(Query.ALL) mustEqual 4

      // the stats table doesn't have a default time-to-live - rows expire based on the features in them
      val options = ds.session.execute(SimpleStatement.newInstance("SELECT default_time_to_live, gc_grace_seconds " +
          "FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", "geomesa_cassandra", statsTable)).one()
      (options.getInt(0), options.getInt(1)) mustEqual ((0, 86400))

      // with 'analyze', ingest doesn't update the stats - they are a snapshot until the next analyze
      write(sft, 4 until 6)
      ds.stats.getCount(sft) must beSome(4L)

      // deletes are reflected after re-analyzing
      val fw = ds.getFeatureWriter(typeName, ECQL.toFilter("IN('0')"), Transaction.AUTO_COMMIT)
      try {
        fw.hasNext must beTrue
        fw.next
        fw.remove()
      } finally {
        fw.close()
      }
      ds.stats.getCount(sft) must beSome(4L)
      ds.stats.writer.analyze(sft)
      ds.stats.getCount(sft) must beSome(5L)
      ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name1", "name5"))

      // rename the schema and an attribute
      ds.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, "teststats2"))
      sft = ds.getSchema("teststats2")
      sft must not(beNull)
      ds.stats.getCount(sft) must beSome(5L)
      statRows(typeName) must beEmpty
      complete(ds, "teststats2") must beNone

      val builder = new SimpleFeatureTypeBuilder()
      builder.init(sft)
      builder.set(0, SimpleFeatureSpecParser.parseAttribute("label:String:index=true").toDescriptor)
      val update = builder.buildFeatureType()
      update.getUserData.putAll(sft.getUserData)
      ds.updateSchema("teststats2", update)
      sft = ds.getSchema("teststats2")
      ds.stats.getCount(sft) must beSome(5L)
      ds.stats.getMinMax[String](sft, "label", exact = false).map(_.bounds) must beSome(("name1", "name5"))

      // removing the schema clears the stats
      statRows("teststats2") must not(beEmpty)
      ds.removeSchema("teststats2")
      ds.getSchema("teststats2") must beNull
      statRows("teststats2") must beEmpty
      complete(ds, "teststats2") must beNone

      // schemas with stats disabled are not analyzed
      ds.createSchema(SimpleFeatureTypes.createType("teststatsdisabled", s"$spec;$StatsEnabled=false"))
      sft = ds.getSchema("teststatsdisabled")
      write(sft, 0 until 2)
      ds.stats.writer.analyze(sft) must beEmpty
      statRows("teststatsdisabled") must beEmpty
      complete(ds, "teststatsdisabled") must beNone
      ds.removeSchema("teststatsdisabled")
      ds.getSchema("teststatsdisabled") must beNull
    }

    "update cached stats on ingest" in {
      import CassandraGeoMesaStats.{StatsCompleteKey, StatsUpdateKey}
      import SimpleFeatureTypes.Configs.StatsEnabled
      import org.locationtech.geomesa.index.stats.MetadataBackedStats.{CountKey, HistogramKeyPrefix, TopKKeyPrefix}
      import org.locationtech.geomesa.index.stats.impl.Histogram

      val typeName = "teststatsingest"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      def features(sft: SimpleFeatureType, ids: Range): Seq[SimpleFeature] = ids.map { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"name${i % 10}", f"2014-01-${i % 28 + 1}%02dT00:00:00.000Z",
          s"POINT(4${i % 10} 5${i % 10})")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      def write(sft: SimpleFeatureType, ids: Range): Unit = {
        val fs = ds.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore]
        fs.addFeatures(new ListFeatureCollection(sft, features(sft, ids).asJava))
      }
      def remove(sft: SimpleFeatureType, filter: String): Unit =
        ds.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore].removeFeatures(ECQL.toFilter(filter))
      def complete(typeName: String): Option[String] = CassandraDataStoreTest.this.complete(ds, typeName)
      def update(typeName: String, mode: Option[String], stats: Boolean = true): SimpleFeatureType = {
        val update = SimpleFeatureTypes.copy(ds.getSchema(typeName))
        mode match {
          case Some(m) => update.getUserData.put(StatsUpdateKey, m)
          case None    => update.getUserData.remove(StatsUpdateKey)
        }
        update.getUserData.put(StatsEnabled, String.valueOf(stats))
        ds.updateSchema(typeName, update)
        ds.getSchema(typeName)
      }
      def topK(sft: SimpleFeatureType): Map[String, Long] =
        ds.stats.getTopK[String](sft, "name", exact = false).map(_.topK(10).toMap).getOrElse(Map.empty)

      ds.getSchema(typeName) must beNull
      ds.createSchema(SimpleFeatureTypes.createType(typeName, spec))
      var sft = ds.getSchema(typeName)
      sft must not(beNull)
      try {
        // new schemas update stats on ingest, and their (empty) stats are complete
        sft.getUserData.get(StatsUpdateKey) mustEqual "ingest"
        complete(typeName) must beSome
        // an invalid update doesn't affect the stats
        update(typeName, Some("foo")) must throwAn[IllegalArgumentException]
        complete(typeName) must beSome

        write(sft, 0 until 4)
        ds.stats.getCount(sft) must beSome(4L)
        ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name3"))
        topK(sft).keySet mustEqual Set("name0", "name1", "name2", "name3")
        val bounds = ds.getFeatureSource(typeName).getBounds
        (bounds.getMinX, bounds.getMinY, bounds.getMaxX, bounds.getMaxY) mustEqual ((40d, 50d, 43d, 53d))

        // deletes decrement the count and top-k, but bounds never shrink until re-analyzed
        remove(sft, "IN('0')")
        ds.stats.getCount(sft) must beSome(3L)
        topK(sft) mustEqual Map("name1" -> 1L, "name2" -> 1L, "name3" -> 1L)
        ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name3"))

        // many concurrent writers in one data store don't lose updates
        val threads = 8
        val writers = 25
        val perWriter = 40
        val pool = java.util.concurrent.Executors.newFixedThreadPool(threads)
        try {
          val futures = (0 until threads).map { t =>
            pool.submit(new Runnable() {
              override def run(): Unit = {
                (0 until writers).foreach { w =>
                  val start = 100 + (t * writers + w) * perWriter
                  write(sft, start until start + perWriter)
                }
              }
            })
          }
          futures.foreach(_.get())
        } finally {
          pool.shutdown()
        }
        val total = 3L + threads * writers * perWriter
        ds.stats.getCount(sft) must beSome(total)
        // each name is written threads * writers * perWriter / 10 times, plus names 1-3 from above
        val perName = threads * writers * perWriter / 10L
        topK(sft) mustEqual (0 until 10).map(i => s"name$i" -> (if (i >= 1 && i <= 3) { perName + 1 } else { perName })).toMap
        ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name9"))

        // analyze replaces the stats with exact values
        ds.stats.writer.analyze(sft)
        ds.stats.getCount(sft) must beSome(total)

        // with 'analyze', ingest doesn't update the stats
        sft = update(typeName, Some("analyze"))
        write(sft, 20000 until 20010)
        ds.stats.getCount(sft) must beSome(total)
        // an update without the setting keeps it, instead of reverting to the default
        sft = update(typeName, None)
        sft.getUserData.get(StatsUpdateKey) mustEqual "analyze"
        // values are validated and normalized
        update(typeName, Some("foo")) must throwAn[IllegalArgumentException]
        sft = update(typeName, Some(" Analyze "))
        sft.getUserData.get(StatsUpdateKey) mustEqual "analyze"

        // switching back to 'ingest' waits for the next analyze, as the stats are missing the writes since then
        sft = update(typeName, Some("ingest"))
        complete(typeName) must beNone
        write(sft, 20010 until 20020)
        ds.stats.getCount(sft) must beSome(total)
        ds.stats.writer.analyze(sft)
        ds.stats.getCount(sft) must beSome(total + 20)
        write(sft, 20020 until 20030)
        ds.stats.getCount(sft) must beSome(total + 30)

        // schemas without complete stats aren't updated until analyzed again. keys in the catalog table that were
        // written by earlier versions of this change ('stats-analyzed' and 'stats-complete') are ignored
        ds.stats.clearComplete(typeName)
        ds.metadata.insert(typeName, "stats-analyzed", "2026-12-01T00:00:00.000Z")
        ds.metadata.insert(typeName, StatsCompleteKey, "2026-12-01T00:00:00.000Z")
        write(sft, 20030 until 20040)
        ds.stats.getCount(sft) must beSome(total + 30)
        ds.stats.writer.analyze(sft)
        ds.stats.getCount(sft) must beSome(total + 40)

        // stats don't go negative if deletes aren't matched by the stored values, e.g. after a failed write
        ds.stats.metadata.remove(typeName, Seq(CountKey, s"$TopKKeyPrefix-name", s"$HistogramKeyPrefix-dtg"))
        remove(sft, "IN('1')")
        ds.stats.getCount(sft) must beSome(0L)
        topK(sft) must beEmpty
        ds.stats.metadata.read(typeName, s"$HistogramKeyPrefix-dtg", cache = false) must beLike {
          case Some(h: Histogram[_]) => (0 until h.length).map(h.count).min mustEqual 0L
        }

        // renaming the schema keeps updating the stats
        ds.stats.writer.analyze(sft)
        ds.stats.getCount(sft) must beSome(total + 39)
        ds.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2"))
        sft = ds.getSchema(s"${typeName}2")
        complete(s"${typeName}2") must beSome
        write(sft, 20040 until 20050)
        ds.stats.getCount(sft) must beSome(total + 49)
      } finally {
        Seq(typeName, s"${typeName}2").filter(t => ds.getSchema(t) != null).foreach(ds.removeSchema)
      }
      ds.getSchema(s"${typeName}2") must beNull

      // invalid values are rejected
      ds.createSchema(SimpleFeatureTypes.createType("teststatsinvalid", s"$spec;$StatsUpdateKey=foo")) must
          throwAn[IllegalArgumentException]
      ds.getSchema("teststatsinvalid") must beNull

      // schemas with stats disabled don't get the setting, and aren't updated
      ds.createSchema(SimpleFeatureTypes.createType("teststatsoff", s"$spec;$StatsEnabled=false"))
      try {
        sft = ds.getSchema("teststatsoff")
        sft.getUserData.containsKey(StatsUpdateKey) must beFalse
        write(sft, 0 until 2)
        ds.stats.getCount(sft) must beNone
        // enabling stats waits for an analyze, as the existing data isn't included
        sft = update("teststatsoff", None)
        complete("teststatsoff") must beNone
        write(sft, 2 until 4)
        ds.stats.getCount(sft) must beNone
        ds.stats.writer.analyze(sft)
        ds.stats.getCount(sft) must beSome(4L)
        write(sft, 4 until 6)
        ds.stats.getCount(sft) must beSome(6L)
      } finally {
        ds.removeSchema("teststatsoff")
      }
      ds.getSchema("teststatsoff") must beNull
    }

    "update cached stats after removing features and re-analyzing" in {
      val typeName = "teststatsremove"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val statsTable = ds.stats.metadata.catalog
      val start = java.time.Instant.parse("2014-01-01T00:00:00.000Z")

      def dtg(i: Int): java.util.Date = java.util.Date.from(start.plus(7L * i, java.time.temporal.ChronoUnit.DAYS))
      def statRows(): Seq[String] = {
        val cql = s"SELECT key FROM $statsTable WHERE sft = ?"
        ds.session.execute(SimpleStatement.newInstance(cql, typeName)).all().asScala.map(_.getString(0)).toSeq
      }

      ds.getSchema(typeName) must beNull
      // only update the stats through analyze
      ds.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;${CassandraGeoMesaStats.StatsUpdateKey}=analyze"))
      val sft = ds.getSchema(typeName)
      sft must not(beNull)
      val fs = ds.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]

      // one feature per week, so the per-week stats are split into separate rows
      val features = (0 until 6).map { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"name$i", dtg(i), s"POINT(4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf: SimpleFeature
      }
      fs.addFeatures(new ListFeatureCollection(sft, features.asJava))

      ds.stats.writer.analyze(sft)
      ds.stats.getCount(sft) must beSome(6L)
      ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name5"))
      val rows = statRows()

      // remove the first and last features by id, and one by attribute
      fs.removeFeatures(ECQL.toFilter("IN('0', '5')"))
      fs.removeFeatures(ECQL.toFilter("name = 'name2'"))
      CloseableIterator(ds.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT)).toList.map(_.getID) must
          containTheSameElementsAs(Seq("1", "3", "4"))

      // the stats are a snapshot until re-analyzed
      ds.stats.getCount(sft) must beSome(6L)
      ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name5"))

      ds.stats.writer.analyze(sft)
      ds.stats.getCount(sft) must beSome(3L)
      ds.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name1", "name4"))
      ds.stats.getMinMax[java.util.Date](sft, "dtg", exact = false).map(_.bounds) must beSome((dtg(1), dtg(4)))
      ds.stats.getTopK[String](sft, "name", exact = false).map(_.topK(10).map(_._1).toSeq) must
          beSome(containTheSameElementsAs(Seq("name1", "name3", "name4")))
      val bounds = fs.getBounds
      (bounds.getMinX, bounds.getMinY, bounds.getMaxX, bounds.getMaxY) mustEqual ((41d, 51d, 44d, 54d))
      ds.getFeatureSource(typeName).getCount(Query.ALL) mustEqual 3
      // the per-week stats of the weeks without any features are removed
      val remaining = statRows()
      remaining.size must beLessThan(rows.size)
      remaining must contain(beOneOf(rows: _*)).forall

      // removing all features and re-analyzing clears the stats, instead of keeping the previous values
      fs.removeFeatures(ECQL.toFilter("IN('1', '3', '4')"))
      ds.stats.getCount(sft) must beSome(3L)
      ds.stats.writer.analyze(sft)
      ds.stats.getCount(sft).getOrElse(0L) mustEqual 0L
      ds.stats.getMinMax[String](sft, "name", exact = false) must beNone
      ds.stats.getTopK[String](sft, "name", exact = false) must beNone
      ds.getFeatureSource(typeName).getCount(Query.ALL) mustEqual 0

      // removing all features with Filter.INCLUDE truncates the tables, which clears the stats right away
      fs.addFeatures(new ListFeatureCollection(sft, features.asJava))
      ds.stats.writer.analyze(sft)
      ds.stats.getCount(sft) must beSome(6L)
      fs.removeFeatures(Filter.INCLUDE)
      ds.stats.getCount(sft) must beNone
      statRows() must beEmpty

      ds.removeSchema(typeName)
      ds.getSchema(typeName) must beNull
      statRows() must beEmpty
    }

    "expire analyzed stats along with the features" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "teststatsttl"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      withMetadataExpiry("1 second") {
        val (store, _) = interceptedStore("test_stats_ttl", minSliceLength = 1)
        def ids(): Seq[String] =
          CloseableIterator(store.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT)).toList.map(_.getID)
        try {
          // only update the stats through analyze
          store.createSchema(SimpleFeatureTypes.createType(typeName,
            s"$spec;$FeatureExpiration='dtg(5 seconds)',${CassandraGeoMesaStats.StatsUpdateKey}=analyze"))
          val sft = store.getSchema(typeName)

          val now = System.currentTimeMillis()
          val dates = Seq(
            new java.util.Date(now), // expires in 5 seconds
            new java.util.Date(now), // expires in 5 seconds
            new java.util.Date(now + 30L * 86400000L), // expires in 30 days
            new java.util.Date(now + 60L * 86400000L) // expires in 60 days
          )
          writeFeatures(store, sft, testFeatures(sft, 0 until 4).zip(dates).map { case (f, d) => f.setAttribute("dtg", d); f })

          val analyzed = store.stats.writer.analyze(sft)
          analyzed.collect { case c: CountStat => c.count } mustEqual Seq(4L)
          store.stats.getCount(sft) must beSome(4L)
          store.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name0", "name3"))
          val rows = statKeys(store, typeName)

          eventually(40, 500.millis)(ids() must containTheSameElementsAs(Seq("2", "3")))

          // cassandra expires the features without going through geomesa, but the stats expire as well
          eventually(40, 500.millis)(store.stats.getCount(sft) must beSome(2L))
          store.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name2", "name3"))
          store.stats.getMinMax[java.util.Date](sft, "dtg", exact = false).map(_.bounds) must beSome((dates(2), dates(3)))
          store.stats.getTopK[String](sft, "name", exact = false).map(_.topK(10).map(_._1).toSeq) must
              beSome(containTheSameElementsAs(Seq("name2", "name3")))
          val bounds = store.getFeatureSource(typeName).getBounds
          (bounds.getMinX, bounds.getMinY, bounds.getMaxX, bounds.getMaxY) mustEqual ((42d, 52d, 43d, 53d))
          statKeys(store, typeName).size must beLessThan(rows.size)

          // the result is the same as analyzing again
          store.stats.writer.analyze(sft)
          store.stats.getCount(sft) must beSome(2L)
          store.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name2", "name3"))

          // expire the remaining features, by updating them with an expired date
          val writer = store.getFeatureWriter(typeName, Filter.INCLUDE, Transaction.AUTO_COMMIT)
          try {
            while (writer.hasNext) {
              writer.next().setAttribute("dtg", new java.util.Date(now - 86400000L))
              writer.write()
            }
          } finally {
            writer.close()
          }
          ids() must beEmpty

          // with 'analyze', this isn't reflected until the next analyze
          storedCount(store, typeName) must beSome(2L)
          store.stats.writer.analyze(sft)
          store.stats.getCount(sft) must beSome(0L)
          store.stats.getMinMax[String](sft, "name", exact = false) must beNone
          store.stats.getTopK[String](sft, "name", exact = false) must beNone

          store.removeSchema(typeName)
          statKeys(store, typeName) must beEmpty
        } finally {
          store.delete()
          store.dispose()
        }
      }
    }

    "expire ingested stats along with the features" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      withMetadataExpiry("1 second") {
        val (store, _) = interceptedStore("test_stats_ingest_ttl", minSliceLength = 1)
        try {
          foreach(Seq("testingestttl" -> "8 seconds", "testattributettl" -> "dtg(8 seconds)")) { case (typeName, expiry) =>
            store.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$FeatureExpiration='$expiry'"))
            val sft = store.getSchema(typeName)
            def write(ids: Range): Unit = {
              val features = testFeatures(sft, ids)
              features.foreach(_.setAttribute("dtg", new java.util.Date()))
              writeFeatures(store, sft, features)
            }
            write(0 until 3)
            storedCount(store, typeName) must beSome(3L)
            // features that expire later
            Thread.sleep(4000)
            write(3 until 5)
            storedCount(store, typeName) must beSome(5L)
            // all of the stats expire
            foreach(statKeys(store, typeName))(k => CassandraStatsSlices.split(k)._2 must beSome)

            eventually(80, 100.millis)(storedCount(store, typeName) must beSome(2L))
            store.stats.getMinMax[String](sft, "name", exact = false).map(_.bounds) must beSome(("name3", "name4"))
            eventually(40, 500.millis)(storedCount(store, typeName) must beNone)
            statKeys(store, typeName) must beEmpty
            // the stats are still updated on ingest
            complete(store, typeName) must beSome
            write(5 until 6)
            storedCount(store, typeName) must beSome(1L)
          }
        } finally {
          store.delete()
          store.dispose()
        }
      }
    }

    "update the stats of features that expire" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val day = 86400000L

      val (store, _) = interceptedStore("test_stats_slices")

      // every row must expire at the end of its slice
      def checkTtls(typeName: String): MatchResult[Any] = {
        val now = System.currentTimeMillis() / 1000
        foreach(statTtls(store, typeName)) { case (key, ttl) =>
          CassandraStatsSlices.split(key)._2 match {
            case None => ttl must beNone
            case Some(end) => ttl.map(now + _) must beSome(beBetween(end - 10, end + 10))
          }
        }
      }
      def rowCount(typeName: String, key: String): Option[Long] = storedRowCount(store, typeName, key)
      def countKeys(typeName: String): Seq[String] = statKeys(store, typeName).filter(_.startsWith(CountKey))
      def remove(typeName: String, id: Int): Unit =
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].removeFeatures(ECQL.toFilter(s"IN('$id')"))

      try {
        // expiration based on an attribute
        store.createSchema(SimpleFeatureTypes.createType("testslices", s"$spec;$FeatureExpiration='dtg(30 days)'"))
        var sft = store.getSchema("testslices")
        val now = System.currentTimeMillis()
        def features(ids: Range, date: Long): Seq[SimpleFeature] =
          testFeatures(sft, ids).map { f => f.setAttribute("dtg", new java.util.Date(date)); f }

        writeFeatures(store, sft, features(0 until 4, now) ++ features(4 until 6, now - 10 * day))
        storedCount(store, "testslices") must beSome(6L)
        val slices = countKeys("testslices")
        slices.flatMap(rowCount("testslices", _)) must containTheSameElementsAs(Seq(4L, 2L))
        checkTtls("testslices")

        // features that have already expired aren't written, so they aren't counted
        writeFeatures(store, sft, features(6 until 8, now - 31 * day))
        storedCount(store, "testslices") must beSome(6L)

        // updates are merged into the existing slices, without extending their time-to-live
        Thread.sleep(1000)
        writeFeatures(store, sft, features(8 until 9, now) ++ features(9 until 10, now - 10 * day))
        countKeys("testslices") must containTheSameElementsAs(slices)
        slices.flatMap(rowCount("testslices", _)) must containTheSameElementsAs(Seq(5L, 3L))
        checkTtls("testslices")

        // deletes are removed from the slice that the feature was added to
        remove("testslices", 0)
        slices.flatMap(rowCount("testslices", _)) must containTheSameElementsAs(Seq(4L, 3L))
        countKeys("testslices") must containTheSameElementsAs(slices)

        // reads combine the slices
        store.stats.getCount(sft) must beSome(7L)
        store.stats.getTopK[String](sft, "name", exact = false).map(_.topK(20).toMap) must
            beSome(beEqualTo(Seq(1, 2, 3, 4, 5, 8, 9).map(i => s"name$i" -> 1L).toMap))
        store.stats.getMinMax[java.util.Date](sft, "dtg", exact = false).map(_.bounds) must
            beSome((new java.util.Date(now - 10 * day), new java.util.Date(now)))
        store.stats.getFrequency[String](sft, "name", 0, exact = false).map(_.count("name4")) must beSome(1L)

        // renames keep the slices
        val builder = new SimpleFeatureTypeBuilder()
        builder.init(sft)
        builder.setName("testslices2")
        builder.set(0, SimpleFeatureSpecParser.parseAttribute("label:String:index=true").toDescriptor)
        val update = builder.buildFeatureType()
        update.getUserData.putAll(sft.getUserData)
        store.updateSchema("testslices", update)
        sft = store.getSchema("testslices2")
        statKeys(store, "testslices") must beEmpty
        countKeys("testslices2") must containTheSameElementsAs(slices)
        slices.flatMap(rowCount("testslices2", _)) must containTheSameElementsAs(Seq(4L, 3L))
        store.stats.getCount(sft) must beSome(7L)
        store.stats.getTopK[String](sft, "label", exact = false).map(_.topK(20).size) must beSome(7)
        checkTtls("testslices2")

        // analyzing uses the same slices, plus the features that never expire
        store.stats.writer.analyze(sft).collect { case c: CountStat => c.count } mustEqual Seq(7L)
        countKeys("testslices2") must containTheSameElementsAs(slices :+ CountKey)
        slices.flatMap(rowCount("testslices2", _)) must containTheSameElementsAs(Seq(4L, 3L))
        rowCount("testslices2", CountKey) must beSome(0L)
        store.stats.getCount(sft) must beSome(7L)
        checkTtls("testslices2")

        // expiration based on ingest time, for a schema that already has features
        store.createSchema(SimpleFeatureTypes.createType("testslicesadd", spec))
        sft = store.getSchema("testslicesadd")
        writeFeatures(store, sft, 0 until 2)
        countKeys("testslicesadd") mustEqual Seq(CountKey)
        def expire(expiry: String): Unit = {
          val update = SimpleFeatureTypes.mutable(store.getSchema("testslicesadd"))
          update.getUserData.put(FeatureExpiration, expiry) // an empty value removes the expiry
          store.updateSchema("testslicesadd", update)
          sft = store.getSchema("testslicesadd")
        }
        expire("30 days")
        writeFeatures(store, sft, 2 until 5)
        storedCount(store, "testslicesadd") must beSome(5L)
        countKeys("testslicesadd") must haveLength(2)
        val slice = countKeys("testslicesadd").filter(_ != CountKey).head
        Seq(CountKey, slice).map(rowCount("testslicesadd", _)) mustEqual Seq(Some(2L), Some(3L))

        // deletes are based on the expiration that is stored with each feature
        remove("testslicesadd", 0)
        Seq(CountKey, slice).map(rowCount("testslicesadd", _)) mustEqual Seq(Some(1L), Some(3L))
        remove("testslicesadd", 2)
        Seq(CountKey, slice).map(rowCount("testslicesadd", _)) mustEqual Seq(Some(1L), Some(2L))
        store.stats.writer.analyze(sft)
        Seq(CountKey, slice).map(rowCount("testslicesadd", _)) mustEqual Seq(Some(1L), Some(2L))
        store.stats.getCount(sft) must beSome(3L)
        checkTtls("testslicesadd")

        // without an expiration, analyzing replaces the slices
        expire("")
        store.stats.getCount(sft) must beSome(3L)
        store.stats.writer.analyze(sft)
        countKeys("testslicesadd") mustEqual Seq(CountKey)
        store.stats.getCount(sft) must beSome(3L)
        checkTtls("testslicesadd")

        // stats that were stored without slices don't expire until the schema is analyzed, even if the features do
        expire("30 days")
        complete(store, "testslicesadd") must beSome
        writeFeatures(store, sft, 5 until 6)
        storedCount(store, "testslicesadd") must beSome(4L)
        rowCount("testslicesadd", CountKey) must beSome(3L)
        store.stats.writer.analyze(sft)
        rowCount("testslicesadd", CountKey) must beSome(1L)
        countKeys("testslicesadd").filter(_ != CountKey).flatMap(rowCount("testslicesadd", _)).sum mustEqual 3L
        store.stats.getCount(sft) must beSome(4L)
        checkTtls("testslicesadd")
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "remove features that expire at the end of a slice from the stats" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "testsliceend"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val day = 86400000L

      val (store, _) = interceptedStore("test_stats_slice_end")
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$FeatureExpiration='dtg(30 days)'"))
        val sft = store.getSchema(typeName)
        // slices are one day long, and end at midnight
        val ends = Seq(10, 11).map(i => (System.currentTimeMillis() / day + i) * day)
        val slices = ends.map(end => CountKey + CassandraStatsSlices.suffix(end / 1000))
        def counts: Seq[Option[Long]] = slices.map(storedRowCount(store, typeName, _))
        def remove(id: Int): Unit =
          store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].removeFeatures(ECQL.toFilter(s"IN('$id')"))

        // two features that expire at the end of the first slice, and two at the end of the second one
        writeFeatures(store, sft, testFeatures(sft, 0 until 4).zip(Seq(0, 0, 1, 1)).map { case (f, i) =>
          f.setAttribute("dtg", new java.util.Date(ends(i) - 30 * day))
          f
        })
        counts mustEqual Seq(Some(2L), Some(2L))
        store.stats.writer.analyze(sft)
        counts mustEqual Seq(Some(2L), Some(2L))
        remove(0)
        counts mustEqual Seq(Some(1L), Some(2L))
        remove(1)
        counts mustEqual Seq(Some(0L), Some(2L))
        storedCount(store, typeName) must beSome(2L)

        // once the first slice expires, the features in the second one are still counted
        val delete = s"DELETE FROM ${store.stats.metadata.catalog} WHERE sft = ? AND key = ?"
        ds.session.execute(SimpleStatement.newInstance(delete, typeName, slices.head))
        storedCount(store, typeName) must beSome(2L)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "store stats for the time that features expire, after changing the expiration of a schema" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "testslicechange"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"

      val (store, _) = interceptedStore("test_stats_slice_change", minSliceLength = 10)
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$FeatureExpiration='dtg(60 seconds)'"))
        var sft = store.getSchema(typeName)
        // the end of a 10 second slice, 20 to 30 seconds from now. the features expire in the middle of the slice, so
        // that any rounding doesn't matter
        val end = (System.currentTimeMillis() / 10000 + 3) * 10
        val date = new java.util.Date((end - 5 - 60) * 1000)
        writeFeatures(store, sft, testFeatures(sft, 0 until 3).map { f => f.setAttribute("dtg", date); f })
        // the features would already have expired with the new expiration
        val update = SimpleFeatureTypes.mutable(sft)
        update.getUserData.put(FeatureExpiration, "dtg(10 seconds)")
        store.updateSchema(typeName, update)
        sft = store.getSchema(typeName)

        val slice = CountKey + CassandraStatsSlices.suffix(end)
        def counts: Seq[(String, Option[Long])] =
          statKeys(store, typeName).filter(_.startsWith(CountKey)).sorted.map(k => k -> storedRowCount(store, typeName, k))

        counts mustEqual Seq(slice -> Some(3L))
        // existing features are removed from the slice that they were added to
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].removeFeatures(ECQL.toFilter("IN('0')"))
        counts mustEqual Seq(slice -> Some(2L))
        // the stored stats match the result of the analysis, and don't expire before the features
        store.stats.writer.analyze(sft).collect { case c: CountStat => c.count } mustEqual Seq(2L)
        counts mustEqual Seq(CountKey -> Some(0L), slice -> Some(2L))
        store.stats.getCount(sft) must beSome(2L)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "use the same slices in data stores with different cache settings" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val catalog = "test_stats_slice_clients"
      val typeName = "testsliceclients"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val minute = 60000L

      val (store, _) = interceptedStore(catalog)
      def withOtherStore[T](fn: CassandraDataStore => T): T = {
        withMetadataExpiry("1 minute") {
          val (other, _) = interceptedStore(catalog)
          try { fn(other) } finally { other.dispose() }
        }
      }
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$FeatureExpiration='dtg(1 hour)'"))
        // the end of a 10 minute slice, 20 to 30 minutes from now
        val end = (System.currentTimeMillis() / (10 * minute) + 3) * 10 * minute
        def write(store: CassandraDataStore, id: Int, expires: Long): Unit = {
          val sft = store.getSchema(typeName)
          writeFeatures(store, sft, testFeatures(sft, id until id + 1).map { f =>
            f.setAttribute("dtg", new java.util.Date(expires - 60 * minute))
            f
          })
        }
        def counts: Seq[(String, Option[Long])] =
          statKeys(store, typeName).filter(_.startsWith(CountKey)).sorted.map(k => k -> storedRowCount(store, typeName, k))
        val slice = CountKey + CassandraStatsSlices.suffix(end / 1000)

        withOtherStore(write(_, 0, end - 7 * minute))
        write(store, 1, end - minute)
        counts mustEqual Seq(slice -> Some(2L))
        // the feature is removed from the slice that the other store added it to
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].removeFeatures(ECQL.toFilter("IN('0')"))
        counts mustEqual Seq(slice -> Some(1L))
        withOtherStore(s => s.stats.writer.analyze(s.getSchema(typeName)))
        counts mustEqual Seq(CountKey -> Some(0L), slice -> Some(1L))
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "track when each page of results is read" in {
      val query = SimpleStatement.newInstance("SELECT column_name FROM system_schema.columns WHERE keyspace_name = 'system_schema'")
      var clock = 0L
      val rows = new TimedRows(ds.session.execute(query.setPageSize(2)), () => { clock += 1; clock }).toList
      rows must haveLength(ds.session.execute(query).all().size())
      rows.head.time mustEqual 1L
      rows.map(_.time) must beSorted
      foreach(rows.groupBy(_.time).values)(_.size must beLessThanOrEqualTo(2))
    }

    "read when features expire, regardless of when the results are consumed" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val typeName = "testreadexpiry"
      val retention = 30 * 86400000L

      val (store, _) = interceptedStore("test_read_expiry")
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName,
          s"name:String,dtg:Date,*geom:Point:srid=4326;$FeatureExpiration='30 days'"))
        val start = System.currentTimeMillis()
        writeFeatures(store, store.getSchema(typeName), 0 until 2)
        val end = System.currentTimeMillis()

        val query = new Query(typeName)
        query.getHints.put(CassandraIndexAdapter.IncludeExpiration, java.lang.Boolean.TRUE)
        val reader = store.getFeatureReader(query, Transaction.AUTO_COMMIT)
        try {
          reader.hasNext must beTrue
          val first = CassandraIndexAdapter.expires(reader.next())
          // leave the second row in the client-side buffer for a while
          Thread.sleep(4000)
          reader.hasNext must beTrue
          val second = CassandraIndexAdapter.expires(reader.next())
          // the time-to-live is in seconds, so allow for rounding when it's written and when it's read
          foreach(Seq(first, second))(_ must beSome(beBetween(start + retention - 2000, end + retention + 1000)))
        } finally {
          reader.close()
        }
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "store stats for attributes with names that look like a slice" in {
      import SimpleFeatureTypes.Configs.FeatureExpiration

      val names = Seq("sensor", "sensor#000000000001", "sensor#009999999999")
      val spec = s"${names.map(n => s"$n:String:keep-stats=true").mkString(",")},dtg:Date,*geom:Point:srid=4326"

      val (store, _) = interceptedStore("test_stats_names")
      try {
        foreach(Seq("testnames" -> "", "testnamesttl" -> s";$FeatureExpiration='30 days'")) { case (typeName, expiry) =>
          store.createSchema(SimpleFeatureTypes.createType(typeName, spec + expiry))
          var sft = store.getSchema(typeName)
          def bounds(attributes: Seq[String]): Seq[Option[(String, String)]] =
            attributes.map(a => store.stats.getMinMax[String](sft, a, exact = false).map(_.bounds))
          def write(ids: Range): Unit = {
            writeFeatures(store, sft, ids.map { i =>
              val sf = ScalaSimpleFeature.create(sft, s"$i", s"a$i", s"b$i", s"c$i", "2014-01-01T00:00:00.000Z", "POINT(45 55)")
              sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
              sf
            })
          }
          def checkTtls(): MatchResult[Any] =
            foreach(statTtls(store, typeName)) { case (_, ttl) => ttl must (if (expiry.isEmpty) { beNone } else { beSome }) }

          write(0 until 2)
          bounds(names) mustEqual Seq(Some(("a0", "a1")), Some(("b0", "b1")), Some(("c0", "c1")))
          checkTtls()
          write(2 until 3)
          bounds(names) mustEqual Seq(Some(("a0", "a2")), Some(("b0", "b2")), Some(("c0", "c2")))

          // rename one of the attributes
          val renamed = names.updated(1, "sensor#000000000002")
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.set(1, SimpleFeatureSpecParser.parseAttribute(s"${renamed(1)}:String:keep-stats=true").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          store.updateSchema(typeName, update)
          sft = store.getSchema(typeName)
          bounds(renamed) mustEqual Seq(Some(("a0", "a2")), Some(("b0", "b2")), Some(("c0", "c2")))
          checkTtls()
        }
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "not fail feature writes if the stats can't be updated" in {
      val catalog = "test_stats_errors"
      val typeName = "teststatserrors"
      val store = DataStoreFinder.getDataStore((params + (Params.CatalogParam.getName -> catalog)).asJava)
          .asInstanceOf[CassandraDataStore]
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        def write(ids: Range): Unit = {
          val features = ids.map { i =>
            val sf = ScalaSimpleFeature.create(sft, s"$i", s"name$i", "2014-01-01T00:00:00.000Z", s"POINT(4$i 5$i)")
            sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
            sf: SimpleFeature
          }
          store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
              .addFeatures(new ListFeatureCollection(sft, features.asJava))
        }
        def ids(): Seq[String] =
          CloseableIterator(store.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT)).toList.map(_.getID)

        write(0 until 2)
        store.stats.getCount(sft) must beSome(2L)

        // make the stats writes fail
        store.session.execute(SimpleStatement.newInstance(s"DROP TABLE ${store.stats.metadata.catalog}"))

        // the features are still written, and the stats update is dropped
        write(2 until 4) must not(throwAn[Exception])
        ids() must containTheSameElementsAs(Seq("0", "1", "2", "3"))
        // analyze checks for the table again, and re-creates the stats
        store.stats.writer.analyze(sft)
        storedCount(store, typeName) must beSome(4L)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "keep the source stats when a rename fails to write them" in {
      val catalog = "test_stats_rename_fail"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsmove"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)
        store.stats.writer.analyze(sft)
        val analyzed = statKeys(store, typeName)
        analyzed.size must beGreaterThan(2)

        // fail the second stats write to the new name, before it's sent
        val writes = new java.util.concurrent.atomic.AtomicInteger(0)
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ") &&
              InterceptingSession.values(s).headOption.contains(s"${typeName}2") && writes.incrementAndGet() == 2) {
            throw new RuntimeException("test failure")
          }
        }
        store.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2")) must
            throwA[RuntimeException](message = "test failure")
        intercepting.reset()

        // the key that was moved before the failure was removed from the source, but the failed key and the
        // keys that weren't moved yet are still there
        val moved = statKeys(store, s"${typeName}2")
        moved must haveLength(1)
        statKeys(store, typeName) must containTheSameElementsAs(analyzed.filterNot(moved.contains))

        // the partially moved stats aren't updated on ingest, until analyzed again
        complete(store, typeName) must beNone
        complete(store, s"${typeName}2") must beNone
        val renamed = store.getSchema(s"${typeName}2")
        writeFeatures(store, renamed, 4 until 6)
        storedCount(store, s"${typeName}2") must not(beSome(6L))
        store.stats.writer.analyze(renamed)
        complete(store, s"${typeName}2") must beSome
        storedCount(store, s"${typeName}2") must beSome(6L)
        writeFeatures(store, renamed, 6 until 7)
        storedCount(store, s"${typeName}2") must beSome(7L)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "only mark stats as complete from an analysis with ingest updates" in {
      import CassandraGeoMesaStats.StatsUpdateKey

      val catalog = "test_stats_transition"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsswitch"
      val spec = s"name:String:index=true,dtg:Date,*geom:Point:srid=4326;$StatsUpdateKey=analyze"
      def update(sft: SimpleFeatureType, mode: String): Unit = {
        val update = SimpleFeatureTypes.copy(sft)
        update.getUserData.put(StatsUpdateKey, mode)
        store.updateSchema(typeName, update)
      }
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
        val analyzeSft = store.getSchema(typeName)
        writeFeatures(store, analyzeSft, 0 until 4)
        store.stats.writer.analyze(analyzeSft)
        storedCount(store, typeName) must beSome(4L)
        complete(store, typeName) must beNone

        // a failure after the stats are invalidated leaves the snapshot in place
        intercepting.intercept { s =>
          val q = InterceptingSession.query(s)
          if (q.startsWith(s"CREATE TABLE IF NOT EXISTS ${catalog}_") && q.contains("_bak ")) {
            throw new RuntimeException("test failure")
          }
        }
        update(analyzeSft, "ingest") must throwA[RuntimeException](message = "test failure")
        intercepting.reset()
        store.getSchema(typeName).getUserData.get(StatsUpdateKey) mustEqual "analyze"
        store.stats.getCount(store.getSchema(typeName)) must beSome(4L)
        complete(store, typeName) must beNone

        // an analysis of the snapshot schema that is paused during the switch doesn't mark the stats as complete
        val paused = new java.util.concurrent.CountDownLatch(1)
        val resume = new java.util.concurrent.CountDownLatch(1)
        val once = new java.util.concurrent.atomic.AtomicBoolean(true)
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ") &&
              once.compareAndSet(true, false)) {
            paused.countDown()
            resume.await(60, java.util.concurrent.TimeUnit.SECONDS)
          }
        }
        val analysis = CachedThreadPool.submit(() => store.stats.writer.analyze(analyzeSft))
        paused.await(60, java.util.concurrent.TimeUnit.SECONDS) must beTrue
        update(analyzeSft, "ingest")
        val ingestSft = store.getSchema(typeName)
        ingestSft.getUserData.get(StatsUpdateKey) mustEqual "ingest"
        resume.countDown()
        analysis.get(60, java.util.concurrent.TimeUnit.SECONDS)
        intercepting.reset()
        complete(store, typeName) must beNone
        writeFeatures(store, ingestSft, 4 until 6)
        storedCount(store, typeName) must beSome(4L)

        // an analysis of the snapshot schema that starts after the stats are invalidated, but before the new schema
        // is written, doesn't mark the stats as complete either
        update(ingestSft, "analyze")
        val blocked = new java.util.concurrent.CountDownLatch(1)
        val unblock = new java.util.concurrent.CountDownLatch(1)
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO $catalog ") &&
              InterceptingSession.values(s).lift(1).contains(GeoMesaMetadata.AttributesKey)) {
            blocked.countDown()
            unblock.await(60, java.util.concurrent.TimeUnit.SECONDS)
          }
        }
        val switching = CachedThreadPool.submit(() => update(analyzeSft, "ingest"))
        blocked.await(60, java.util.concurrent.TimeUnit.SECONDS) must beTrue
        store.stats.writer.analyze(analyzeSft) must not(beEmpty)
        unblock.countDown()
        switching.get(60, java.util.concurrent.TimeUnit.SECONDS)
        intercepting.reset()
        complete(store, typeName) must beNone
        storedCount(store, typeName) must beSome(6L)

        // an analysis of the new schema marks the stats as complete
        store.stats.writer.analyze(store.getSchema(typeName))
        complete(store, typeName) must beSome
        writeFeatures(store, store.getSchema(typeName), 6 until 8)
        storedCount(store, typeName) must beSome(8L)
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "read and write the stats marker at LOCAL_QUORUM" in {
      import CassandraGeoMesaStats.StatsUpdateKey
      import com.datastax.oss.driver.api.core.ConsistencyLevel

      val catalog = "test_stats_consistency"
      val session = new InterceptingSession(ds.session)
      // read the catalog at ONE, which shouldn't affect the marker
      val config = ds.config.copy(catalog = catalog, audit = None,
        queries = ds.config.queries.copy(consistency = Some(DefaultConsistencyLevel.ONE)))
      val store = new CassandraDataStore(session.session, config)
      val statements = new java.util.concurrent.CopyOnWriteArrayList[(String, ConsistencyLevel)]()
      session.intercept { s =>
        val q = InterceptingSession.query(s)
        if (q.contains(store.stats.state.catalog) && !q.startsWith("CREATE ") && !q.startsWith("DROP ")) {
          statements.add(q -> s.getConsistencyLevel)
        }
      }
      val typeName = "teststatsquorum"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String,dtg:Date,*geom:Point:srid=4326"))
        var sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 2)
        val update = SimpleFeatureTypes.copy(sft)
        update.getUserData.put(StatsUpdateKey, "analyze")
        store.updateSchema(typeName, update)
        update.getUserData.put(StatsUpdateKey, "ingest")
        store.updateSchema(typeName, update)
        sft = store.getSchema(typeName)
        store.stats.writer.analyze(sft)
        store.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2"))
        store.removeSchema(s"${typeName}2")

        val recorded = statements.asScala.toSeq
        recorded.map(_._1.takeWhile(_ != ' ')).distinct must containTheSameElementsAs(Seq("SELECT", "INSERT", "DELETE"))
        forall(recorded) { case (_, level) => level mustEqual DefaultConsistencyLevel.LOCAL_QUORUM }
      } finally {
        session.reset()
        store.delete()
        store.dispose()
      }
    }

    "update stats from a data store opened before the stats tables existed" in {
      import CassandraGeoMesaStats.StatsUpdateKey
      import SimpleFeatureTypes.Configs.StatsEnabled

      val catalog = "test_stats_cold"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      val (store, _) = interceptedStore(catalog)
      try {
        // create the catalog table, but not the stats tables
        store.createSchema(SimpleFeatureTypes.createType("teststatsoff", s"$spec;$StatsEnabled=false"))
        tableExists(store.stats.metadata.catalog) must beFalse
        tableExists(store.stats.state.catalog) must beFalse
        // open a second data store, before the stats tables are created
        val (cold, _) = interceptedStore(catalog)
        try {
          val typeName = "teststatscold"
          store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
          tableExists(store.stats.metadata.catalog) must beTrue
          tableExists(store.stats.state.catalog) must beTrue
          writeFeatures(store, store.getSchema(typeName), 0 until 4)
          storedCount(store, typeName) must beSome(4L)

          // the second data store sees the stats, instead of overwriting them
          val sft = cold.getSchema(typeName)
          writeFeatures(cold, sft, 4 until 6)
          storedCount(store, typeName) must beSome(6L)

          // switching the schema to 'analyze' removes the marker
          val update = SimpleFeatureTypes.copy(sft)
          update.getUserData.put(StatsUpdateKey, "analyze")
          cold.updateSchema(typeName, update)
          complete(store, typeName) must beNone

          // clearing the stats removes the stored values
          cold.stats.writer.clear(sft)
          statKeys(store, typeName) must beEmpty
        } finally {
          cold.dispose()
        }
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "manage the stats marker over the schema lifecycle" in {
      import SimpleFeatureTypes.Configs.StatsEnabled

      // the table names are truncated with long catalog names
      val catalog = "test_stats_lifecycle_with_a_long_catalog_name"
      val (store, _) = interceptedStore(catalog)
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      try {
        store.stats.state.catalog must not(beEqualTo(s"${catalog}_stats_state"))
        store.stats.state.catalog must not(beEqualTo(store.stats.metadata.catalog))

        val typeName = "teststatslifecycle"
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
        val sft = store.getSchema(typeName)
        complete(store, typeName) must beSome
        // the state table never expires rows
        val ttl = "SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?"
        ds.session.execute(SimpleStatement.newInstance(ttl, "geomesa_cassandra", store.stats.state.catalog))
            .one().getInt(0) mustEqual 0

        // truncating the schema clears the stats, but the empty stats are still complete
        writeFeatures(store, sft, 0 until 4)
        storedCount(store, typeName) must beSome(4L)
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore].removeFeatures(Filter.INCLUDE)
        statKeys(store, typeName) must beEmpty
        complete(store, typeName) must beSome
        writeFeatures(store, sft, 0 until 3)
        storedCount(store, typeName) must beSome(3L)

        // renaming to a name with existing stats doesn't restore the marker
        val leftover = ds.session.execute(SimpleStatement.newInstance(
          s"SELECT value FROM ${store.stats.metadata.catalog} WHERE sft = ? AND key = ?", typeName, CountKey)).one()
            .getByteBuffer(0)
        ds.session.execute(SimpleStatement.newInstance(
          s"INSERT INTO ${store.stats.metadata.catalog} (sft, key, value) VALUES (?, ?, ?)",
          s"${typeName}2", "stats-count-leftover", leftover))
        store.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2"))
        val renamed = store.getSchema(s"${typeName}2")
        complete(store, typeName) must beNone
        complete(store, s"${typeName}2") must beNone
        storedCount(store, s"${typeName}2") must beSome(3L)
        // analyzing removes the leftover stats and marks the stats as complete
        store.stats.writer.analyze(renamed)
        statKeys(store, s"${typeName}2") must not(contain("stats-count-leftover"))
        complete(store, s"${typeName}2") must beSome

        // removing a schema removes its marker, even if stats are disabled
        store.createSchema(SimpleFeatureTypes.createType("teststatsoff", s"$spec;$StatsEnabled=false"))
        complete(store, "teststatsoff") must beNone
        store.stats.markComplete("teststatsoff")
        complete(store, "teststatsoff") must beSome
        store.removeSchema("teststatsoff")
        complete(store, "teststatsoff") must beNone

        store.removeSchema(s"${typeName}2")
        complete(store, s"${typeName}2") must beNone
        statKeys(store, s"${typeName}2") must beEmpty
      } finally {
        store.delete()
        store.dispose()
      }
      tableExists(store.stats.metadata.catalog) must beFalse
      tableExists(store.stats.state.catalog) must beFalse
    }

    "restore the stats marker after renaming a schema" in {
      import CassandraGeoMesaStats.StatsUpdateKey

      val catalog = "test_stats_rename"
      val (store, intercepting) = interceptedStore(catalog)
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      def rename(sft: SimpleFeatureType, attribute: String, to: String): SimpleFeatureType = {
        val builder = new SimpleFeatureTypeBuilder()
        builder.init(sft)
        val i = sft.indexOf(attribute)
        builder.set(i, SimpleFeatureSpecParser.parseAttribute(s"$to:String:index=true").toDescriptor)
        val update = builder.buildFeatureType()
        update.getUserData.putAll(sft.getUserData)
        update
      }
      try {
        // renaming an attribute keeps the stats complete, under the new attribute name
        store.createSchema(SimpleFeatureTypes.createType("teststatsattr", spec))
        var sft = store.getSchema("teststatsattr")
        writeFeatures(store, sft, 0 until 4)
        store.updateSchema("teststatsattr", rename(sft, "name", "label"))
        sft = store.getSchema("teststatsattr")
        complete(store, "teststatsattr") must beSome
        writeFeatures(store, sft, 4 until 6)
        storedCount(store, "teststatsattr") must beSome(6L)
        store.stats.getTopK[String](sft, "label", exact = false).map(_.topK(10).map(_._1).toSet) must
            beSome(beEqualTo(Set("name0", "name1", "name2", "name3", "name4", "name5")))

        // renaming the schema keeps the stats complete under the new name
        store.updateSchema("teststatsattr", SimpleFeatureTypes.renameSft(sft, "teststatsattr2"))
        sft = store.getSchema("teststatsattr2")
        complete(store, "teststatsattr") must beNone
        complete(store, "teststatsattr2") must beSome
        writeFeatures(store, sft, 6 until 7)
        storedCount(store, "teststatsattr2") must beSome(7L)

        // a schema without complete stats doesn't get them by renaming it
        store.stats.clearComplete("teststatsattr2")
        store.updateSchema("teststatsattr2", SimpleFeatureTypes.renameSft(sft, "teststatsattr3"))
        sft = store.getSchema("teststatsattr3")
        complete(store, "teststatsattr3") must beNone
        writeFeatures(store, sft, 7 until 8)
        storedCount(store, "teststatsattr3") must beSome(7L)

        // renaming a schema while switching to ingest updates doesn't mark the stats as complete
        store.createSchema(SimpleFeatureTypes.createType("teststatssnap", s"$spec;$StatsUpdateKey=analyze"))
        sft = store.getSchema("teststatssnap")
        writeFeatures(store, sft, 0 until 2)
        store.stats.writer.analyze(sft)
        val update = SimpleFeatureTypes.renameSft(sft, "teststatssnap2")
        update.getUserData.put(StatsUpdateKey, "ingest")
        store.updateSchema("teststatssnap", update)
        complete(store, "teststatssnap2") must beNone
        storedCount(store, "teststatssnap2") must beSome(2L)

        // failures before the stats are moved also stop the ingest updates: an attribute rename...
        store.createSchema(SimpleFeatureTypes.createType("teststatsfail", spec))
        sft = store.getSchema("teststatsfail")
        complete(store, "teststatsfail") must beSome
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO $catalog ") &&
              InterceptingSession.values(s).lift(1).exists(_.toString.contains("label"))) {
            throw new RuntimeException("test failure")
          }
        }
        store.updateSchema("teststatsfail", rename(sft, "name", "label")) must
            throwA[RuntimeException](message = "test failure")
        intercepting.reset()
        complete(store, "teststatsfail") must beNone

        // ... and a schema rename that adds an indexed attribute
        store.stats.markComplete("teststatsfail")
        sft = store.getSchema("teststatsfail")
        val indexed = {
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.setName("teststatsfail2")
          builder.add(SimpleFeatureSpecParser.parseAttribute("extra:String:index=true").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          update
        }
        intercepting.intercept { s =>
          val q = InterceptingSession.query(s)
          if (q.startsWith("CREATE TABLE ") && !q.startsWith("CREATE TABLE IF NOT EXISTS")) {
            throw new RuntimeException("test failure")
          }
        }
        // note: the error may be wrapped, as the tables are created in parallel
        store.updateSchema("teststatsfail", indexed) must throwAn[Exception](message = "test failure")
        intercepting.reset()
        complete(store, "teststatsfail") must beNone
        complete(store, "teststatsfail2") must beNone
        // note: delete doesn't handle missing tables, which removing a schema does
        store.removeSchema("teststatsfail2")
        store.getSchema("teststatsfail2") must beNull
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "propagate analysis errors and stop ingest updates of partially written stats" in {
      val catalog = "test_stats_analyze_fail"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsanalyzefail"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)
        store.stats.writer.analyze(sft)
        val analyzed = statKeys(store, typeName)
        complete(store, typeName) must beSome

        // a failed query doesn't modify the stats, which stay complete
        val metadataTables = Seq(catalog, store.stats.metadata.catalog, store.stats.state.catalog)
        intercepting.intercept { s =>
          val q = InterceptingSession.query(s)
          if (q.startsWith("SELECT") && !metadataTables.exists(t => q.contains(s"FROM $t "))) {
            throw new RuntimeException("test failure")
          }
        }
        store.stats.writer.analyze(sft) must throwA[RuntimeException]
        intercepting.reset()
        complete(store, typeName) must beSome
        statKeys(store, typeName) must containTheSameElementsAs(analyzed)
        storedCount(store, typeName) must beSome(4L)

        // a failed write propagates, and the partially written stats aren't updated on ingest until analyzed again
        writeFeatures(store, sft, 4 until 6)
        val writes = new java.util.concurrent.atomic.AtomicInteger(0)
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ") &&
              writes.incrementAndGet() == 2) {
            throw new RuntimeException("test failure")
          }
        }
        store.stats.writer.analyze(sft) must throwA[RuntimeException](message = "test failure")
        intercepting.reset()
        complete(store, typeName) must beNone
        writeFeatures(store, sft, 6 until 7)
        store.stats.writer.analyze(sft)
        complete(store, typeName) must beSome
        storedCount(store, typeName) must beSome(7L)
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "remove stats left by a previous schema with the same name" in {
      import CassandraGeoMesaStats.{StatsCompleteKey, StatsUpdateKey}

      val catalog = "test_stats_reuse"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsreuse"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      def leftovers(count: java.nio.ByteBuffer): Unit = {
        ds.session.execute(SimpleStatement.newInstance(
          s"INSERT INTO ${store.stats.metadata.catalog} (sft, key, value) VALUES (?, ?, ?)", typeName, CountKey, count))
        ds.session.execute(SimpleStatement.newInstance(
          s"INSERT INTO ${store.stats.state.catalog} (sft, key, value) VALUES (?, ?, ?)", typeName, StatsCompleteKey,
          "2026-12-01T00:00:00.000Z"))
      }
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
        writeFeatures(store, store.getSchema(typeName), 0 until 4)
        val count = ds.session.execute(SimpleStatement.newInstance(
          s"SELECT value FROM ${store.stats.metadata.catalog} WHERE sft = ? AND key = ?", typeName, CountKey))
            .one().getByteBuffer(0)

        // removing a schema continues if its marker can't be removed
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"DELETE FROM ${store.stats.state.catalog} ")) {
            throw new RuntimeException("test failure")
          }
        }
        store.removeSchema(typeName)
        intercepting.reset()
        store.getSchema(typeName) must beNull
        complete(store, typeName) must beSome

        // a new schema with the same name doesn't use any leftover stats or marker. it has a different indexed
        // attribute, so its stats can't be written with the cached stats serializer of the previous schema
        leftovers(count)
        statKeys(store, typeName) mustEqual Seq(CountKey)
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec.replace("name:", "label:")))
        statKeys(store, typeName) must beEmpty
        complete(store, typeName) must beSome
        val recreated = store.getSchema(typeName)
        writeFeatures(store, recreated, 0 until 2)
        storedCount(store, typeName) must beSome(2L)
        store.stats.getMinMax[String](recreated, "label", exact = false).map(_.bounds) must beSome(("name0", "name1"))

        store.removeSchema(typeName)
        complete(store, typeName) must beNone
        leftovers(count)
        store.createSchema(SimpleFeatureTypes.createType(typeName, s"$spec;$StatsUpdateKey=analyze"))
        complete(store, typeName) must beNone
        store.stats.getCount(store.getSchema(typeName)) must beNone
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "only track features in writers once the stats are complete" in {
      val catalog = "test_stats_dormant"
      val (store, _) = interceptedStore(catalog)
      val typeName = "teststatsdormant"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
        val sft = store.getSchema(typeName)
        store.stats.clearComplete(typeName)
        // written before the analysis
        writeFeatures(store, sft, 0 until 2)
        storedCount(store, typeName) must beNone

        // a writer in another data store doesn't read any stats while it's dormant
        val (other, intercepting) = interceptedStore(catalog)
        try {
          val reads = new java.util.concurrent.atomic.AtomicInteger(0)
          intercepting.intercept { s =>
            val q = InterceptingSession.query(s)
            if (q.startsWith("SELECT") && q.contains(s"FROM ${other.stats.metadata.catalog} ")) {
              reads.incrementAndGet()
            }
          }
          val writer = other.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)
          try {
            store.stats.writer.analyze(sft)
            storedCount(store, typeName) must beSome(2L)
            // written after the analysis, but before the writer checks the stats again
            writeFeatures(writer, sft, 2 until 5)
            reads.get mustEqual 0
            writer.asInstanceOf[java.io.Flushable].flush()
            // written after the writer checked the stats again
            writeFeatures(writer, sft, 5 until 9)
          } finally {
            writer.close()
          }
          reads.get must beGreaterThan(0)
        } finally {
          other.dispose()
        }
        // the stats include the features written before the analysis, and after the writer checked the stats again
        storedCount(store, typeName) must beSome(6L)
        CloseableIterator(store.getFeatureReader(new Query(typeName), Transaction.AUTO_COMMIT)).toList must haveLength(9)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "stop updating stats from writers opened before a schema update" in {
      import CassandraGeoMesaStats.StatsUpdateKey
      import SimpleFeatureTypes.Configs.StatsEnabled

      val catalog = "test_stats_stale"
      val (store, _) = interceptedStore(catalog)
      val typeName = "teststatsstale"
      def update(mode: Option[String], stats: Boolean = true): Unit = {
        val update = SimpleFeatureTypes.copy(store.getSchema(typeName))
        mode.foreach(update.getUserData.put(StatsUpdateKey, _))
        update.getUserData.put(StatsEnabled, String.valueOf(stats))
        store.updateSchema(typeName, update)
      }
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)

        // appending an attribute doesn't affect open writers
        var writer = store.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)
        val appended = {
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.add(SimpleFeatureSpecParser.parseAttribute("extra:String").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          update
        }
        store.updateSchema(typeName, appended)
        writeFeatures(writer, sft, 4 until 6)
        writer.close()
        storedCount(store, typeName) must beSome(6L)

        // switching to 'analyze' stops the updates of open writers
        writer = store.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)
        update(Some("analyze"))
        writeFeatures(writer, sft, 6 until 8)
        writer.close()
        storedCount(store, typeName) must beSome(6L)

        update(Some("ingest"))
        store.stats.writer.analyze(store.getSchema(typeName))
        storedCount(store, typeName) must beSome(8L)

        // disabling stats stops the updates of open writers
        writer = store.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)
        update(None, stats = false)
        writeFeatures(writer, sft, 8 until 10)
        writer.close()
        storedCount(store, typeName) must beNone
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "wait for renames before updating stats in the same data store" in {
      val catalog = "test_stats_contention"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatscontention"
      def stats(s: com.datastax.oss.driver.api.core.cql.Statement[_], name: String): Boolean =
        InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ") &&
            InterceptingSession.values(s).headOption.contains(name)
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)

        // opening a writer doesn't wait for a merge in progress
        val mergeBlocked = new java.util.concurrent.CountDownLatch(1)
        val releaseMerge = new java.util.concurrent.CountDownLatch(1)
        val once = new java.util.concurrent.atomic.AtomicBoolean(true)
        intercepting.intercept { s =>
          if (stats(s, typeName) && once.compareAndSet(true, false)) {
            mergeBlocked.countDown()
            releaseMerge.await(60, java.util.concurrent.TimeUnit.SECONDS)
          }
        }
        val merging = CachedThreadPool.submit(() => writeFeatures(store, sft, 4 until 6))
        mergeBlocked.await(60, java.util.concurrent.TimeUnit.SECONDS) must beTrue
        val opened = CachedThreadPool.submit(() => store.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT).close())
        opened.get(60, java.util.concurrent.TimeUnit.SECONDS) must not(throwAn[Exception])
        releaseMerge.countDown()
        merging.get(60, java.util.concurrent.TimeUnit.SECONDS)
        storedCount(store, typeName) must beSome(6L)

        // a writer opened before the rename, with the old schema
        val old = store.getFeatureWriterAppend(typeName, Transaction.AUTO_COMMIT)
        writeFeatures(old, sft, 6 until 8)

        val moveBlocked = new java.util.concurrent.CountDownLatch(1)
        val releaseMove = new java.util.concurrent.CountDownLatch(1)
        val once2 = new java.util.concurrent.atomic.AtomicBoolean(true)
        intercepting.intercept { s =>
          if (stats(s, s"${typeName}2") && once2.compareAndSet(true, false)) {
            moveBlocked.countDown()
            releaseMove.await(60, java.util.concurrent.TimeUnit.SECONDS)
          }
        }
        val renaming =
          CachedThreadPool.submit(() => store.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2")))
        moveBlocked.await(60, java.util.concurrent.TimeUnit.SECONDS) must beTrue

        // a new writer waits for the stats to be moved
        val opener = new Thread(() => {
          val writer = store.getFeatureWriterAppend(s"${typeName}2", Transaction.AUTO_COMMIT)
          try { writeFeatures(writer, store.getSchema(s"${typeName}2"), 8 until 11) } finally { writer.close() }
        })
        opener.start()
        blockedIn(opener, "java.util.concurrent.locks.ReentrantReadWriteLock") must beTrue
        // the writer with the old schema waits for the move as well
        val closer = new Thread(() => old.close())
        closer.start()
        blockedIn(closer, classOf[CassandraGeoMesaStats].getName) must beTrue

        releaseMove.countDown()
        renaming.get(60, java.util.concurrent.TimeUnit.SECONDS)
        opener.join(60000)
        closer.join(60000)
        intercepting.reset()
        // the new writer updated the moved stats, but the update of the old writer was dropped
        storedCount(store, s"${typeName}2") must beSome(9L)
        complete(store, s"${typeName}2") must beSome
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "merge stats with a bounded number of concurrent requests" in {
      val catalog = "test_stats_bounded"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsbounded"
      // features spread over a year, so that an update has more keys than the max number of requests in flight
      def write(sft: SimpleFeatureType, ids: Range): Unit = {
        val features = ids.map { i =>
          val dtg = java.time.Instant.parse("2014-01-01T00:00:00Z").plus(java.time.Duration.ofDays((i % 52) * 7L))
          val sf = ScalaSimpleFeature.create(sft, s"$i", s"name${i % 10}", dtg.toString, s"POINT(4${i % 10} 5${i % 10})")
          sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          sf: SimpleFeature
        }
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
            .addFeatures(new ListFeatureCollection(sft, features.asJava))
      }
      def stats(s: com.datastax.oss.driver.api.core.cql.Statement[_], op: String): Boolean = {
        val q = InterceptingSession.query(s)
        q.startsWith(op) && q.contains(s" ${store.stats.metadata.catalog} ") &&
            (q.contains(s"'$typeName'") || InterceptingSession.values(s).headOption.contains(typeName))
      }
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        intercepting.reset()
        write(sft, 0 until 104)
        storedCount(store, typeName) must beSome(104L)
        statKeys(store, typeName).length must beGreaterThan(64)
        intercepting.peakInFlight must beBetween(2, 32)

        // a failed read doesn't write anything
        val reads = new java.util.concurrent.atomic.AtomicInteger(0)
        val inserts = new java.util.concurrent.atomic.AtomicInteger(0)
        intercepting.intercept { s =>
          if (stats(s, "SELECT") && reads.incrementAndGet() == 40) {
            throw new RuntimeException("test failure")
          } else if (stats(s, "INSERT")) {
            inserts.incrementAndGet()
          }
        }
        write(sft, 104 until 208) must not(throwAn[Exception])
        reads.get must beGreaterThanOrEqualTo(40)
        inserts.get mustEqual 0
        storedCount(store, typeName) must beSome(104L)

        // a failed write stops the remaining writes, and the update isn't retried
        inserts.set(0)
        intercepting.intercept { s =>
          if (stats(s, "INSERT") && inserts.incrementAndGet() == 5) {
            throw new RuntimeException("test failure")
          }
        }
        write(sft, 208 until 312) must not(throwAn[Exception])
        inserts.get mustEqual 5
        intercepting.reset()
        store.stats.writer.analyze(sft)
        storedCount(store, typeName) must beSome(312L)

        // the merge waits for every request in flight, even after a failure
        inserts.set(0)
        val latch = new java.util.concurrent.CountDownLatch(1)
        val first = new java.util.concurrent.atomic.AtomicBoolean(true)
        intercepting.delayAsync(s => if (stats(s, "INSERT") && first.compareAndSet(true, false)) { Some(latch) } else { None })
        intercepting.intercept { s =>
          if (stats(s, "INSERT") && inserts.incrementAndGet() == 3) {
            throw new RuntimeException("test failure")
          }
        }
        val returned = new java.util.concurrent.atomic.AtomicBoolean(false)
        val writer = new Thread(() => { write(sft, 312 until 416); returned.set(true) })
        writer.start()
        // wait for the failure first, as the merge also blocks for a short time when it reads the stored values
        eventually(100, 100.millis)(inserts.get must beGreaterThanOrEqualTo(3))
        blockedIn(writer, "java.util.concurrent.CompletableFuture", "join") must beTrue
        returned.get must beFalse
        latch.countDown()
        writer.join(60000)
        returned.get must beTrue
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "recover from a failed attribute rename by analyzing" in {
      val catalog = "test_stats_attr_fail"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsattrfail"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)
        complete(store, typeName) must beSome

        // fail the first stats write for the renamed attribute
        val update = {
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.set(0, SimpleFeatureSpecParser.parseAttribute("label:String:index=true").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          update
        }
        intercepting.intercept { s =>
          if (InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ") &&
              InterceptingSession.values(s).lift(1).exists(_.toString.contains("label"))) {
            throw new RuntimeException("test failure")
          }
        }
        store.updateSchema(typeName, update) must throwA[RuntimeException](message = "test failure")
        intercepting.reset()
        complete(store, typeName) must beNone
        // the stats of the old attribute name are still there, and can't be read with the new schema
        statKeys(store, typeName).filter(_.contains("-name")) must not(beEmpty)
      } finally {
        intercepting.reset()
        store.dispose()
      }

      // analyzing the schema in a new data store replaces the stats, and resumes the ingest updates
      val (reopened, _) = interceptedStore(catalog)
      try {
        val sft = reopened.getSchema(typeName)
        reopened.stats.writer.analyze(sft) must not(beEmpty)
        statKeys(reopened, typeName).filter(_.contains("-name")) must beEmpty
        statKeys(reopened, typeName).filter(_.contains("-label")) must not(beEmpty)
        complete(reopened, typeName) must beSome
        reopened.stats.getTopK[String](sft, "label", exact = false).map(_.topK(10).map(_._1).toSet) must
            beSome(beEqualTo(Set("name0", "name1", "name2", "name3")))
        writeFeatures(reopened, sft, 4 until 5)
        storedCount(reopened, typeName) must beSome(5L)
      } finally {
        reopened.delete()
        reopened.dispose()
      }
    }

    "not replace lost stats with partial updates" in {
      val catalog = "test_stats_lost"
      val (store, _) = interceptedStore(catalog)
      val typeName = "teststatslost"
      val spec = "name:String:index=true,dtg:Date,*geom:Point:srid=4326"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, spec))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)
        storedCount(store, typeName) must beSome(4L)

        // lose the stats table, but keep the marker
        ds.session.execute(SimpleStatement.newInstance(s"DROP TABLE ${store.stats.metadata.catalog}"))
        complete(store, typeName) must beSome

        // a new writer doesn't create a new count from its update
        writeFeatures(store, sft, 4 until 5) must not(throwAn[Exception])
        tableExists(store.stats.metadata.catalog) must beFalse

        // renaming the schema doesn't restore the marker, as the stats can't be verified
        store.updateSchema(typeName, SimpleFeatureTypes.renameSft(sft, s"${typeName}2"))
        val renamed = store.getSchema(s"${typeName}2")
        complete(store, typeName) must beNone
        complete(store, s"${typeName}2") must beNone
        writeFeatures(store, renamed, 5 until 6)
        tableExists(store.stats.metadata.catalog) must beFalse

        // analyzing re-creates the stats
        store.stats.writer.analyze(renamed)
        storedCount(store, s"${typeName}2") must beSome(6L)
        complete(store, s"${typeName}2") must beSome

        // renaming an empty schema keeps its (empty) stats complete
        store.createSchema(SimpleFeatureTypes.createType("teststatsempty", spec))
        store.updateSchema("teststatsempty", SimpleFeatureTypes.renameSft(store.getSchema("teststatsempty"), "teststatsempty2"))
        complete(store, "teststatsempty2") must beSome
        writeFeatures(store, store.getSchema("teststatsempty2"), 0 until 2)
        storedCount(store, "teststatsempty2") must beSome(2L)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "update stats of attributes added to a schema" in {
      import org.locationtech.geomesa.index.stats.MetadataBackedStats.StatsMetadataSerializer
      import org.locationtech.geomesa.index.stats.Stat
      import org.locationtech.geomesa.index.stats.impl.Z3Histogram

      val catalog = "test_stats_append"
      val (store, intercepting) = interceptedStore(catalog)
      val typeName = "teststatsappend"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        val sft = store.getSchema(typeName)
        writeFeatures(store, sft, 0 until 4)

        // append an indexed attribute, which adds new stats
        val update = {
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.add(SimpleFeatureSpecParser.parseAttribute("extra:String:index=true").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          update
        }
        store.updateSchema(typeName, update)
        val appended = store.getSchema(typeName)
        val features = testFeatures(sft, 4 until 6).map { f =>
          val sf = ScalaSimpleFeature.create(appended, f.getID, (f.getAttributes.asScala :+ s"extra${f.getID}").toSeq: _*)
          sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
          sf: SimpleFeature
        }
        store.getFeatureSource(typeName).asInstanceOf[SimpleFeatureStore]
            .addFeatures(new ListFeatureCollection(appended, features.asJava))
        storedCount(store, typeName) must beSome(6L)
        store.stats.getMinMax[String](appended, "extra", exact = false).map(_.bounds) must beSome(("extra4", "extra5"))

        // a value that can't be serialized fails the update before anything is written
        val failing = new StatsMetadataSerializer(store) {
          override def serialize(typeName: String, value: Stat): Array[Byte] = value match {
            case _: Z3Histogram => throw new RuntimeException("test failure")
            case _ => super.serialize(typeName, value)
          }
        }
        val metadata =
          new CassandraGeoMesaStats.CassandraStatsMetadata(intercepting.session, store.stats.metadata.catalog, failing)
        try {
          val stats = new CassandraGeoMesaStats(store, metadata, store.stats.state)
          val inserts = new java.util.concurrent.atomic.AtomicInteger(0)
          intercepting.intercept { s =>
            if (InterceptingSession.query(s).startsWith(s"INSERT INTO ${store.stats.metadata.catalog} ")) {
              inserts.incrementAndGet()
            }
          }
          val updater = stats.writer.updater(appended)
          testFeatures(appended, 6 until 8).foreach(updater.add)
          updater.close() must not(throwAn[Exception])
          inserts.get mustEqual 0
          storedCount(store, typeName) must beSome(6L)
        } finally {
          intercepting.reset()
          CloseWithLogging(metadata)
        }
      } finally {
        intercepting.reset()
        store.delete()
        store.dispose()
      }
    }

    "keep frequencies by time period when renaming the date attribute" in {
      val catalog = "test_stats_dtg_rename"
      val (store, _) = interceptedStore(catalog)
      val typeName = "teststatsdtg"
      try {
        store.createSchema(SimpleFeatureTypes.createType(typeName, "name:String:index=true,dtg:Date,*geom:Point:srid=4326"))
        var sft = store.getSchema(typeName)
        // features over two weeks
        writeFeatures(store, sft, 0 until 14)
        def frequencies(): Seq[String] = statKeys(store, typeName).filter(_.startsWith("stats-freq-name-")).sorted
        val keys = frequencies()
        keys.length must beGreaterThan(1)
        def counts(dtg: String): Seq[Long] = {
          Seq("2014-01-02T00:00:00Z/2014-01-08T23:59:59Z", "2014-01-09T00:00:00Z/2014-01-15T23:59:59Z").map { during =>
            store.stats.getFrequency[String](sft, "name", 0, ECQL.toFilter(s"$dtg DURING $during"), exact = false)
                .map(_.count("name1")).getOrElse(0L)
          }
        }
        val before = counts("dtg")
        forall(before)(_ must beGreaterThan(0L))

        // rename only the date attribute
        val update = {
          val builder = new SimpleFeatureTypeBuilder()
          builder.init(sft)
          builder.set(1, SimpleFeatureSpecParser.parseAttribute("eventTime:Date").toDescriptor)
          val update = builder.buildFeatureType()
          update.getUserData.putAll(sft.getUserData)
          update.getUserData.put(SimpleFeatureTypes.Configs.DefaultDtgField, "eventTime")
          update
        }
        store.updateSchema(typeName, update)
        sft = store.getSchema(typeName)
        frequencies() mustEqual keys
        counts("eventTime") mustEqual before
        complete(store, typeName) must beSome

        // the frequencies are still updated on ingest
        writeFeatures(store, sft, 31 until 32) // name1, 2014-01-04
        counts("eventTime") mustEqual Seq(before.head + 1, before.last)
      } finally {
        store.delete()
        store.dispose()
      }
    }

    "drop the stats table on delete" in {
      val catalog = "test_stats_delete"
      val store = DataStoreFinder.getDataStore((params + (Params.CatalogParam.getName -> catalog)).asJava)
          .asInstanceOf[CassandraDataStore]
      try {
        def exists(table: String): Boolean = {
          val cql = "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?"
          store.session.execute(SimpleStatement.newInstance(cql, "geomesa_cassandra", table)).one() != null
        }
        store.createSchema(SimpleFeatureTypes.createType("teststatsdelete", "name:String,dtg:Date,*geom:Point:srid=4326"))
        store.stats.writer.analyze(store.getSchema("teststatsdelete"))
        exists(s"${catalog}_stats") must beTrue
        exists(s"${catalog}_stats_state") must beTrue
        store.delete()
        exists(s"${catalog}_stats") must beFalse
        exists(s"${catalog}_stats_state") must beFalse
        exists(catalog) must beFalse
      } finally {
        store.dispose()
      }
    }
  }

  /**
   * Creates a data store with a new catalog, sharing the session of the main data store through a session that
   * can intercept statements
   *
   * @param catalog catalog table
   * @param minSliceLength minimum length of the time slices for the stats of features that expire, in seconds
   * @return
   */
  def interceptedStore(
      catalog: String,
      minSliceLength: Long = CassandraStatsSlices.MinLength): (CassandraDataStore, InterceptingSession) = {
    val session = new InterceptingSession(ds.session)
    // note: don't share the audit writer, which is closed on dispose
    val config = ds.config.copy(catalog = catalog, audit = None)
    val store = if (minSliceLength == CassandraStatsSlices.MinLength) { new CassandraDataStore(session.session, config) } else {
      new CassandraDataStore(session.session, config) {
        override val stats: CassandraGeoMesaStats = CassandraGeoMesaStats(this, minSliceLength)
      }
    }
    (store, session)
  }

  /**
   * Runs a function with a different expiry for cached metadata. Only affects data stores that are created by the
   * function
   *
   * @param expiry metadata expiry
   * @param fn function to run
   */
  def withMetadataExpiry[T](expiry: String)(fn: => T): T = {
    TableBasedMetadata.Expiry.threadLocalValue.set(expiry)
    try { fn } finally { TableBasedMetadata.Expiry.threadLocalValue.remove() }
  }

  /**
   * Writes features
   *
   * @param store data store
   * @param sft simple feature type
   * @param features features
   */
  def writeFeatures(store: CassandraDataStore, sft: SimpleFeatureType, features: Seq[SimpleFeature]): Unit = {
    store.getFeatureSource(sft.getTypeName).asInstanceOf[SimpleFeatureStore]
        .addFeatures(new ListFeatureCollection(sft, features.asJava))
  }

  /**
   * Writes features with ids from the given range
   *
   * @param store data store
   * @param sft simple feature type
   * @param ids feature ids
   */
  def writeFeatures(store: CassandraDataStore, sft: SimpleFeatureType, ids: Range): Unit =
    writeFeatures(store, sft, testFeatures(sft, ids))

  /**
   * Writes features with ids from the given range to an open feature writer
   *
   * @param writer feature writer
   * @param sft simple feature type
   * @param ids feature ids
   */
  def writeFeatures(writer: FeatureWriter[SimpleFeatureType, SimpleFeature], sft: SimpleFeatureType, ids: Range): Unit =
    testFeatures(sft, ids).foreach(FeatureUtils.write(writer, _, useProvidedFid = true))

  /**
   * Creates features with ids from the given range, for the first three attributes of the schema
   * (name, dtg, geom)
   *
   * @param sft simple feature type
   * @param ids feature ids
   * @return
   */
  def testFeatures(sft: SimpleFeatureType, ids: Range): Seq[SimpleFeature] = ids.map { i =>
    val sf = ScalaSimpleFeature.create(sft, s"$i", s"name${i % 10}", f"2014-01-${i % 28 + 1}%02dT00:00:00.000Z",
      s"POINT(4${i % 10} 5${i % 10})")
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf
  }

  /**
   * Waits until a thread is blocked in a method of the given class
   *
   * @param thread thread
   * @param frame class name of the blocking method, or a prefix of it
   * @return true if the thread is blocked
   */
  def blockedIn(thread: Thread, frame: String, method: String = null): Boolean = {
    val end = System.currentTimeMillis() + 60000
    def blocked: Boolean = {
      val state = thread.getState
      (state == Thread.State.WAITING || state == Thread.State.BLOCKED || state == Thread.State.TIMED_WAITING) &&
          thread.getStackTrace.exists(f => f.getClassName.startsWith(frame) && (method == null || f.getMethodName == method))
    }
    while (!blocked && thread.isAlive && System.currentTimeMillis() < end) {
      Thread.sleep(10)
    }
    blocked
  }

  /**
   * Reads the stored stat keys of a schema directly, without any caching
   *
   * @param store data store
   * @param typeName type name
   * @return
   */
  def statKeys(store: CassandraDataStore, typeName: String): Seq[String] = {
    val cql = s"SELECT key FROM ${store.stats.metadata.catalog} WHERE sft = ?"
    ds.session.execute(SimpleStatement.newInstance(cql, typeName)).all().asScala.map(_.getString(0)).toSeq
  }

  /**
   * Reads the time-to-live of the stored stats of a schema
   *
   * @param store data store
   * @param typeName type name
   * @return stat keys, and their time-to-live in seconds if they expire
   */
  def statTtls(store: CassandraDataStore, typeName: String): Seq[(String, Option[Int])] = {
    val cql = s"SELECT key, ttl(value) FROM ${store.stats.metadata.catalog} WHERE sft = ?"
    ds.session.execute(SimpleStatement.newInstance(cql, typeName)).all().asScala.toSeq.map { row =>
      row.getString(0) -> (if (row.isNull(1)) { None } else { Some(row.getInt(1)) })
    }
  }

  /**
   * Reads the complete stats marker of a schema directly, without any caching
   *
   * @param store data store
   * @param typeName type name
   * @return
   */
  def complete(store: CassandraDataStore, typeName: String): Option[String] = {
    if (!tableExists(store.stats.state.catalog)) { None } else {
      val cql = s"SELECT value FROM ${store.stats.state.catalog} WHERE sft = ? AND key = ?"
      val row = ds.session.execute(SimpleStatement.newInstance(cql, typeName, CassandraGeoMesaStats.StatsCompleteKey)).one()
      Option(row).map(_.getString(0))
    }
  }

  /**
   * Reads the stored count of a schema, without any caching
   *
   * @param store data store
   * @param typeName type name
   * @return
   */
  def storedCount(store: CassandraDataStore, typeName: String): Option[Long] =
    store.stats.metadata.readFromTable(typeName, CountKey).collect { case c: CountStat => c.count }

  /**
   * Reads the count that is stored in a single row, without any caching
   *
   * @param store data store
   * @param typeName type name
   * @param key count key, which may include a slice
   * @return
   */
  def storedRowCount(store: CassandraDataStore, typeName: String, key: String): Option[Long] = {
    store.stats.metadata.readBytesFromTableAsync(typeName, key).toCompletableFuture.get
        .map(store.stats.metadata.serializer.deserialize(typeName, _)).collect { case c: CountStat => c.count }
  }

  /**
   * Checks if a table exists
   *
   * @param table table name
   * @return
   */
  def tableExists(table: String): Boolean = {
    val cql = "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?"
    ds.session.execute(SimpleStatement.newInstance(cql, "geomesa_cassandra", table)).one() != null
  }

  def testQuery(ds: CassandraDataStore,
                typeName: String,
                filter: String,
                transforms: Array[String],
                results: Seq[SimpleFeature],
                explain: Option[Explainer] = None): MatchResult[Traversable[SimpleFeature]] = {
    val query = new Query(typeName, ECQL.toFilter(filter), transforms: _*)
    explain.foreach(e => ds.getQueryPlan(query, explainer = e))
    val fr = ds.getFeatureReader(query, Transaction.AUTO_COMMIT)
    val features = CloseableIterator(fr).toList
    val attributes = Option(transforms).getOrElse(ds.getSchema(typeName).getAttributeDescriptors.asScala.map(_.getLocalName).toArray)
    features.map(_.getID) must containTheSameElementsAs(results.map(_.getID))
    features must haveLength(results.length) // no duplicates
    forall(features) { feature =>
      feature.getAttributes must haveLength(attributes.length)
      forall(attributes.zipWithIndex) { case (attribute, i) =>
        feature.getAttribute(attribute) mustEqual feature.getAttribute(i)
        feature.getAttribute(attribute) mustEqual results.find(_.getID == feature.getID).get.getAttribute(attribute)
      }
    }
  }
}
