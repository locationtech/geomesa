/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.geotools.api.data.{DataStoreFinder, Query, Transaction}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.feature.simple.SimpleFeatureTypeBuilder
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.junit.runner.RunWith
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.Partition
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SortMetadata
import org.locationtech.geomesa.security.SecurityUtils
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.containers.PostgreSQLContainer
import org.postgresql.PGConnection
import org.postgresql.copy.PGCopyInputStream
import org.testcontainers.utility.DockerImageName

import java.io.BufferedInputStream
import java.sql.{Connection, SQLException}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future, TimeoutException}
import scala.util.Try

@RunWith(classOf[JUnitRunner])
class StagingDataStoreTest extends Specification with BeforeAfterAll {

  import scala.collection.JavaConverters._

  sequential

  private var container: PostgreSQLContainer[_] = _

  private lazy val params = Map(
    "dbtype"   -> "postgres-staging",
    "host"     -> container.getHost,
    "port"     -> container.getMappedPort(5432).toString,
    "database" -> container.getDatabaseName,
    "user"     -> container.getUsername,
    "passwd"   -> container.getPassword
  )

  private lazy val ds = DataStoreFinder.getDataStore(params.asJava).asInstanceOf[StagingDataStore]

  private val spec = "name:String,age:Int,dtg:Date,*geom:Point:srid=4326"

  override def beforeAll(): Unit = {
    val image = DockerImageName.parse("postgres").withTag(sys.props.getOrElse("postgres.docker.tag", "15.1"))
    container = new PostgreSQLContainer(image)
    container.start()
  }

  override def afterAll(): Unit = {
    if (ds != null) {
      ds.dispose()
    }
    if (container != null) {
      container.stop()
    }
  }

  private def createType(name: String, spec: String = spec, userData: Map[String, String] = Map.empty): SimpleFeatureType = {
    val sft = SimpleFeatureTypes.createType(name, spec)
    sft.getUserData.put(StagingConfig.SchemeKey, "daily")
    userData.foreach { case (k, v) => sft.getUserData.put(k, v) }
    ds.createSchema(sft)
    ds.getSchema(name)
  }

  // creates an update to a feature type, with new attributes and/or user data
  private def updated(sft: SimpleFeatureType, spec: String, userData: Map[String, String] = Map.empty): SimpleFeatureType = {
    val update = SimpleFeatureTypes.createType(sft.getTypeName, spec)
    update.getUserData.putAll(sft.getUserData)
    userData.foreach { case (k, v) => update.getUserData.put(k, v) }
    update
  }

  // features alternate between two days, with different locations
  private def features(sft: SimpleFeatureType, range: Range): Seq[SimpleFeature] = range.map { i =>
    val day = if (i % 2 == 0) { "2026-01-01" } else { "2026-01-02" }
    val sf = ScalaSimpleFeature.create(sft, s"fid$i", s"name$i", Int.box(100 - i), s"${day}T0${i % 10}:00:00.000Z", s"POINT(${(i * 37) % 170} ${(i * 13) % 80})")
    sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
    sf
  }

  private def write(sft: SimpleFeatureType, features: Seq[SimpleFeature]): Unit = {
    WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
      features.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
    }
  }

  private def read(typeName: String, partition: Partition): List[SimpleFeature] =
    WithClose(ds.read(typeName, partition))(_.toList)

  private def partition(typeName: String, day: String): Partition =
    ds.getPartitions(typeName).map(_.partition).find(partitionValues(_) == day).getOrElse(throw new RuntimeException(s"No partition $day"))

  // the values of a partition, joined with '/'
  private def partitionValues(partition: Partition): String = partition.values.map(_.value).mkString("/")

  private def withConnection[T](fn: Connection => T): T = WithClose(ds.dataSource.getConnection)(fn)

  private def queryString(sql: String): String = withConnection { cx =>
    WithClose(cx.createStatement()) { st =>
      WithClose(st.executeQuery(sql))(rs => if (rs.next()) { rs.getString(1) } else { null })
    }
  }

  // gets the persisted offset for each source
  private def offsets(typeName: String): Map[String, Long] = withConnection { cx =>
    WithClose(cx.prepareStatement("SELECT source, source_offset FROM geomesa_staging_offsets WHERE type_name = ?")) { st =>
      st.setString(1, typeName)
      WithClose(st.executeQuery()) { rs =>
        val result = Map.newBuilder[String, Long]
        while (rs.next()) {
          result += rs.getString(1) -> rs.getLong(2)
        }
        result.result()
      }
    }
  }

  private def update(sql: String): Unit = withConnection(cx => WithClose(cx.createStatement())(_.executeUpdate(sql)))

  // simulates the database losing (or gaining) writes, by changing the persisted offset for a source
  private def setOffset(typeName: String, source: String, offset: Long): Unit =
    update(s"UPDATE geomesa_staging_offsets SET source_offset = $offset WHERE type_name = '$typeName' AND source = '$source'")

  private def deleteOffset(typeName: String, source: String): Unit =
    update(s"DELETE FROM geomesa_staging_offsets WHERE type_name = '$typeName' AND source = '$source'")

  // seals, counts and drops all the features that have been written
  private def drain(typeName: String): Int = {
    val partitions = ds.getPartitions(typeName).map(_.partition).flatMap(p => ds.seal(typeName, p).map(p -> _))
    try { partitions.map { case (p, _) => read(typeName, p).length }.sum } finally {
      partitions.foreach { case (p, table) => ds.drop(typeName, p, table) }
    }
  }

  private def conflict(fn: => Unit): StagingWriter.OffsetConflictException =
    try { fn; throw new AssertionError("Expected an offset conflict") } catch {
      case e: StagingWriter.OffsetConflictException => e
    }

  "StagingDataStore" should {
    "be loaded through the data store finder" in {
      ds must not(beNull)
      ds.getTypeNames must beEmpty
      ds.getSchema("foo") must beNull
    }

    "create schemas with a default sort" in {
      val sft = createType("defaults")
      ds.getTypeNames.toSeq mustEqual Seq("defaults")
      SimpleFeatureTypes.encodeType(sft) mustEqual SimpleFeatureTypes.encodeType(SimpleFeatureTypes.createType("defaults", spec))
      sft.getUserData.get(StagingConfig.SchemeKey) mustEqual "daily"
      sft.getUserData.get(StagingConfig.SortKey) mustEqual "z3_bytes(geom,dtg)"
      sft.getUserData.get(StagingConfig.DurabilityKey) mustEqual "async"
      sft.getUserData.get(StagingConfig.CompressionKey) mustEqual "none"
      // creating the same schema again is a no-op
      ds.createSchema(sft) must not(throwAn[Exception])
      // creating a different schema with the same name fails
      val other = SimpleFeatureTypes.createType("defaults", "name:String,dtg:Date,*geom:Point:srid=4326")
      other.getUserData.put(StagingConfig.SchemeKey, "daily")
      ds.createSchema(other) must throwAn[IllegalArgumentException]

      val lines = createType("lines", "name:String,dtg:Date,*geom:LineString:srid=4326")
      lines.getUserData.get(StagingConfig.SortKey) mustEqual "xz3_bytes(geom,dtg)"
      val noGeom = createType("nogeom", "name:String,dtg:Date")
      noGeom.getUserData.get(StagingConfig.SortKey) mustEqual "dtg"
      ds.removeSchema("lines")
      ds.removeSchema("nogeom")
      ds.getTypeNames.toSeq mustEqual Seq("defaults")
    }

    "validate schema configuration" in {
      def create(userData: (String, String)*): Unit = {
        val sft = SimpleFeatureTypes.createType("invalid", spec)
        userData.foreach { case (k, v) => sft.getUserData.put(k, v) }
        ds.createSchema(sft)
      }
      // no partition scheme
      create() must throwAn[IllegalArgumentException]
      // no date-based partition scheme
      create(StagingConfig.SchemeKey -> "hash:attribute=name:buckets=4") must throwAn[IllegalArgumentException]
      // invalid sort expressions
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.SortKey -> "foo") must throwAn[IllegalArgumentException]
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.SortKey -> "geom") must throwAn[IllegalArgumentException]
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.SortKey -> "z3_bytes(geom") must throwAn[IllegalArgumentException]
      // invalid durability
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.DurabilityKey -> "foo") must throwAn[IllegalArgumentException]
      // invalid compression
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.CompressionKey -> "foo") must throwAn[IllegalArgumentException]
      // invalid storage
      create(StagingConfig.SchemeKey -> "daily", StagingConfig.StorageKey -> "foo") must throwAn[IllegalArgumentException]
      ds.getSchema("invalid") must beNull
      // enumerated values ignore case and whitespace, and an empty value is the default
      val sft = createType("enumerated", userData = Map(
        StagingConfig.DurabilityKey -> " SYNC ", StagingConfig.CompressionKey -> "", StagingConfig.StorageKey -> " "))
      sft.getUserData.get(StagingConfig.DurabilityKey) mustEqual "sync"
      sft.getUserData.get(StagingConfig.CompressionKey) mustEqual "none"
      sft.getUserData.get(StagingConfig.StorageKey) mustEqual "external"
    }

    "write, seal, read and drop partitions" in {
      val sft = createType("lifecycle")
      val all = features(sft, 0 until 20)
      all.take(3).foreach(SecurityUtils.setFeatureVisibility(_, "user&admin"))
      write(sft, all)

      val partitions = ds.getPartitions("lifecycle")
      partitions.map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-01", "2026-01-02")
      partitions.map(_.partition.toString) mustEqual
          Seq("2026-01-01", "2026-01-02").map(d => s"""[{"name":"days:attribute=dtg","value":"$d"}]""")
      partitions.map(_.isSealed) mustEqual Seq(false, false)
      partitions.map(_.start.map(_.toString)) mustEqual Seq(Some("2026-01-01T00:00:00Z"), Some("2026-01-02T00:00:00Z"))
      partitions.map(_.end.map(_.toString)) mustEqual Seq(Some("2026-01-02T00:00:00Z"), Some("2026-01-03T00:00:00Z"))
      partitions.map(_.sizeBytes) must contain(beGreaterThan(0L)).forall
      partitions.map(_.partition.values.map(_.value)) mustEqual Seq(Seq("2026-01-01"), Seq("2026-01-02"))

      val day1 = partitions.head.partition

      // can't read a partition until it's sealed
      read("lifecycle", day1) must throwAn[IllegalArgumentException]

      ds.seal("lifecycle", day1) must beSome(partitions.head.table)
      ds.getPartitions("lifecycle").map(_.isSealed) mustEqual Seq(true, false)
      ds.getPartitions("lifecycle").head.sealedAt must beSome

      val result = read("lifecycle", day1)
      val expected = all.filter(_.getAttribute("dtg").toString.contains("Jan 01"))
      expected must haveLength(10)
      result must containTheSameElementsAs(expected)
      // verify user data is persisted
      result.map(SecurityUtils.getVisibility).filter(_ != null) must haveLength(2)
      // verify the results are sorted by z3
      val sort = ECQL.toExpression("z3_bytes(geom,dtg)")
      val values = result.map(sort.evaluate(_).asInstanceOf[Array[Byte]])
      foreach(values.sliding(2).toSeq) { case Seq(a, b) => java.util.Arrays.compareUnsigned(a, b) must beLessThan(0) }

      ds.drop("lifecycle", day1, partitions.head.table) must beTrue
      ds.getPartitions("lifecycle").map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-02")
      // dropping again is a no-op
      ds.drop("lifecycle", day1, partitions.head.table) must beFalse
      // sealing a partition with no data is a no-op
      ds.seal("lifecycle", day1) must beNone
      queryString(s"SELECT to_regclass('${partitions.head.table}')") must beNull

      // the partition is re-created by new writes
      write(sft, features(sft, 20 until 24))
      val recreated = ds.getPartitions("lifecycle")
      recreated.map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-01", "2026-01-02")
      recreated.head.table must not(beEqualTo(partitions.head.table))
      ds.seal("lifecycle", day1) must beSome(recreated.head.table)
      read("lifecycle", day1).map(_.getID) must containTheSameElementsAs(Seq("fid20", "fid22"))
    }

    "rotate writes to a new table when a partition is sealed" in {
      val sft = createType("rotate")
      write(sft, features(sft, 0 until 10))
      val day1 = partition("rotate", "2026-01-01")
      val sealed1 = ds.seal("rotate", day1)
      sealed1 must beSome

      // writes continue to work, and go to a new table
      write(sft, features(sft, 10 until 20))
      val partitions = ds.getPartitions("rotate").filter(p => partitionValues(p.partition) == "2026-01-01")
      partitions.map(_.isSealed) mustEqual Seq(false, true)
      partitions.map(_.table).distinct must haveLength(2)

      // sealing again doesn't have any effect until the sealed table is dropped
      ds.seal("rotate", day1) mustEqual sealed1
      read("rotate", day1).map(_.getID) must containTheSameElementsAs((0 until 10 by 2).map(i => s"fid$i"))
      ds.getPartitions("rotate").filter(p => partitionValues(p.partition) == "2026-01-01").map(_.isSealed) mustEqual Seq(false, true)

      ds.drop("rotate", day1, sealed1.get) must beTrue
      val sealed2 = ds.seal("rotate", day1)
      sealed2 must beSome
      sealed2 must not(beEqualTo(sealed1))
      // a stale drop of the first table doesn't drop the table that has been sealed since then
      ds.drop("rotate", day1, sealed1.get) must beFalse
      ds.seal("rotate", day1) mustEqual sealed2
      read("rotate", day1) must not(beEmpty)
      read("rotate", day1).map(_.getID) must containTheSameElementsAs((10 until 20 by 2).map(i => s"fid$i"))
    }

    "wait for in-flight writes when sealing a partition" in {
      val sft = createType("inflight")
      write(sft, features(sft, 0 until 2))
      val day1 = partition("inflight", "2026-01-01")
      val executor = Executors.newSingleThreadExecutor()
      try {
        withConnection { cx =>
          cx.setAutoCommit(false)
          // simulate a writer that has started its transaction
          WithClose(cx.createStatement()) { st =>
            st.execute(s"SELECT geomesa_staging_table('inflight', '$day1', NULL, NULL)")
          }
          val seal = Future(ds.seal("inflight", day1))(ExecutionContext.fromExecutor(executor))
          Await.result(seal, Duration(1, TimeUnit.SECONDS)) must throwA[TimeoutException]
          cx.commit()
          cx.setAutoCommit(true)
          Await.result(seal, Duration(10, TimeUnit.SECONDS)) must beSome
        }
      } finally {
        executor.shutdownNow()
      }
    }

    "prevent modifications to sealed tables" in {
      val sft = createType("guard")
      write(sft, features(sft, 0 until 2))
      val table = ds.seal("guard", partition("guard", "2026-01-01"))
      table must beSome
      withConnection { cx =>
        WithClose(cx.createStatement()) { st =>
          st.execute(s"""INSERT INTO "${table.get}" (fid) VALUES ('foo')""") must throwA[SQLException]
          st.execute(s"""DELETE FROM "${table.get}"""") must throwA[SQLException]
        }
      }
      read("guard", partition("guard", "2026-01-01")) must haveLength(1)
    }

    "support listing, sealing and dropping partitions through sql" in {
      val sft = createType("sql")
      write(sft, features(sft, 0 until 10))
      def list(): Seq[(String, String, String)] = withConnection { cx =>
        WithClose(cx.createStatement()) { st =>
          val query =
            "SELECT partition, state, table_name FROM geomesa_staging_partitions " +
                "WHERE type_name = 'sql' ORDER BY partition, state"
          WithClose(st.executeQuery(query)) { rs =>
            Iterator.continually(rs).takeWhile(_.next()).map(r => (r.getString(1), r.getString(2), r.getString(3))).toList
          }
        }
      }
      def json(day: String): String = s"""[{"name":"days:attribute=dtg","value":"$day"}]"""
      val initial = list()
      // partitions are json, in the same format used by the file system data store
      initial.map(p => Partition(p._1)) mustEqual Seq("2026-01-01", "2026-01-02").map(d => Partition(json(d)))
      initial.map(_._2) mustEqual Seq("active", "active")
      // invalid json is rejected
      queryString("SELECT geomesa_staging_seal('sql', '2026-01-01')") must throwA[SQLException]
      // a partition that doesn't exist is a no-op
      queryString(s"SELECT geomesa_staging_seal('sql', '${json("2026-01-03")}')") must beNull
      queryString(s"SELECT geomesa_staging_seal('sql', '${json("2026-01-01")}')") mustEqual initial.head._3
      list().map(_._2) mustEqual Seq("sealed", "active")
      // the data store sees the partition sealed through sql
      read("sql", partition("sql", "2026-01-01")) must haveLength(5)
      // the table must match the sealed table
      queryString(s"SELECT geomesa_staging_drop('sql', '${json("2026-01-01")}', 'other')") must beNull
      queryString(s"SELECT geomesa_staging_drop('sql', '${json("2026-01-01")}', '${initial.head._3}')") mustEqual initial.head._3
      list().map(p => partitionValues(Partition(p._1))) mustEqual Seq("2026-01-02")
      queryString(s"SELECT geomesa_staging_drop('sql', '${json("2026-01-01")}', '${initial.head._3}')") must beNull
      // an active partition can't be dropped
      queryString(s"SELECT geomesa_staging_drop('sql', '${json("2026-01-02")}', '${initial.last._3}')") must beNull
      list().map(p => partitionValues(Partition(p._1))) mustEqual Seq("2026-01-02")
    }

    "only allow one partition to be sealed per transaction through sql" in {
      val sft = createType("sealone")
      write(sft, features(sft, 0 until 10))
      def json(day: String): String = s"""[{"name":"days:attribute=dtg","value":"$day"}]"""
      def states(): Seq[Boolean] = ds.getPartitions("sealone").map(_.isSealed)
      // sealing multiple partitions in a single statement
      queryString("SELECT geomesa_staging_seal(type_name, partition) FROM geomesa_staging_partitions " +
          "WHERE type_name = 'sealone'") must throwA[SQLException]
      states() mustEqual Seq(false, false)
      // sealing multiple partitions in a single transaction
      withConnection { cx =>
        cx.setAutoCommit(false)
        try {
          WithClose(cx.createStatement()) { st =>
            st.execute(s"SELECT geomesa_staging_seal('sealone', '${json("2026-01-01")}')")
            // sealing the same partition again is ok
            st.execute(s"SELECT geomesa_staging_seal('sealone', '${json("2026-01-01")}')")
            st.execute(s"SELECT geomesa_staging_seal('sealone', '${json("2026-01-02")}')") must throwA[SQLException]
          }
        } finally {
          cx.rollback()
          cx.setAutoCommit(true)
        }
      }
      states() mustEqual Seq(false, false)
      // sealing multiple partitions in separate transactions
      queryString(s"SELECT geomesa_staging_seal('sealone', '${json("2026-01-01")}')") must not(beNull)
      queryString(s"SELECT geomesa_staging_seal('sealone', '${json("2026-01-02")}')") must not(beNull)
      states() mustEqual Seq(true, true)
    }

    "support multiple partition schemes" in {
      val sft = createType("multi", userData = Map(StagingConfig.SchemeKey -> "daily,hash:attribute=name:buckets=2"))
      write(sft, features(sft, 0 until 20))
      val partitions = ds.getPartitions("multi")
      partitions.map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-01/0", "2026-01-01/1", "2026-01-02/0", "2026-01-02/1")
      foreach(partitions)(_.partition.values must haveLength(2))
      val results = partitions.flatMap { p =>
        ds.seal("multi", p.partition) must beSome(p.table)
        val result = read("multi", p.partition)
        ds.drop("multi", p.partition, p.table) must beTrue
        result
      }
      results must containTheSameElementsAs(features(sft, 0 until 20))
      ds.getPartitions("multi") must beEmpty

      // the order of the elements in a partition, and the formatting of the json, doesn't matter
      write(sft, features(sft, 0 until 20))
      val table = ds.getPartitions("multi").find(p => partitionValues(p.partition) == "2026-01-01/1").map(_.table)
      table must beSome
      val reordered =
        """[ { "value" : "1", "name" : "hash:attribute=name:buckets=2" }, { "value" : "2026-01-01", "name" : "days:attribute=dtg" } ]"""
      queryString(s"SELECT geomesa_staging_seal('multi', '$reordered')") mustEqual table.get
      val reversed = Partition(partition("multi", "2026-01-01/1").values.reverse)
      ds.seal("multi", reversed) mustEqual table
      read("multi", reversed) must not(beEmpty)
      queryString(s"SELECT geomesa_staging_drop('multi', '$reordered', '${table.get}')") mustEqual table.get
      ds.getPartitions("multi").map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-01/0", "2026-01-02/0", "2026-01-02/1")
    }

    "support custom sorts" in {
      val sft = createType("sorted", userData = Map(StagingConfig.SortKey -> "age"))
      write(sft, features(sft, 0 until 20))
      val day1 = partition("sorted", "2026-01-01")
      ds.seal("sorted", day1) must beSome
      val ages = read("sorted", day1).map(_.getAttribute("age").asInstanceOf[Int])
      ages must haveLength(10)
      ages mustEqual ages.sorted

      val byName = createType("sortedname", userData = Map(StagingConfig.SortKey -> "strToUpperCase(name)"))
      write(byName, features(byName, 0 until 20))
      ds.seal("sortedname", partition("sortedname", "2026-01-01")) must beSome
      val names = read("sortedname", partition("sortedname", "2026-01-01")).map(_.getAttribute("name").asInstanceOf[String])
      names must haveLength(10)
      names mustEqual names.sorted

      val byDate = createType("sorteddate", userData = Map(StagingConfig.SortKey -> "dtg"))
      write(byDate, features(byDate, 0 until 20))
      ds.seal("sorteddate", partition("sorteddate", "2026-01-01")) must beSome
      val dates = read("sorteddate", partition("sorteddate", "2026-01-01")).map(_.getAttribute("dtg").asInstanceOf[java.util.Date].getTime)
      dates must haveLength(10)
      dates mustEqual dates.sorted

      // the export order matches the order expected when compacting sorted files in the filesystem data store
      val ordered = createType("sortedorder", userData = Map(StagingConfig.SortKey -> "name"))
      // note: nulls are sorted last, and strings are sorted by code point - a char from U+E000 to U+FFFF sorts after a
      // surrogate pair, but its code point sorts before it
      val values = Seq("b", null, "a\uD83D\uDE00", "a", null, "a\uE000", "B")
      write(ordered, values.zipWithIndex.map { case (name, i) =>
        val sf = ScalaSimpleFeature.create(ordered, s"fid$i", name, Int.box(i), "2026-01-01T00:00:00.000Z", "POINT(0 0)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      })
      ds.seal("sortedorder", partition("sortedorder", "2026-01-01")) must beSome
      val exported = read("sortedorder", partition("sortedorder", "2026-01-01")).map(_.getAttribute("name"))
      exported mustEqual Seq("B", "a", "a\uE000", "a\uD83D\uDE00", "b", null, null)
      foreach(exported.sliding(2).toSeq) { case Seq(a, b) => SortMetadata.SortValueOrdering.compare(a, b) must beLessThanOrEqualTo(0) }

      val unsorted = createType("unsorted", userData = Map(StagingConfig.SortKey -> ""))
      write(unsorted, features(unsorted, 0 until 20))
      ds.seal("unsorted", partition("unsorted", "2026-01-01")) must beSome
      read("unsorted", partition("unsorted", "2026-01-01")) must haveLength(10)
    }

    "support durability levels" in {
      foreach(Seq("sync" -> "p", "async" -> "p", "unlogged" -> "u")) { case (durability, persistence) =>
        val sft = createType(s"durability_$durability", userData = Map(StagingConfig.DurabilityKey -> durability))
        write(sft, features(sft, 0 until 4))
        val partitions = ds.getPartitions(sft.getTypeName)
        partitions must haveLength(2)
        foreach(partitions) { p =>
          queryString(s"SELECT relpersistence FROM pg_class WHERE relname = '${p.table}'") mustEqual persistence
        }
      }
    }

    "support compression of large features" in {
      // storage: e = external (uncompressed), x = extended (compressed) - compression: l = lz4, p = pglz
      foreach(Seq("none" -> "e", "lz4" -> "xl", "pglz" -> "xp")) { case (compression, expected) =>
        val sft = createType(s"compression_$compression", userData = Map(StagingConfig.CompressionKey -> compression))
        val large = features(sft, 0 until 4)
        large.foreach(_.setAttribute("name", "abcdefghij" * 1000))
        write(sft, large)
        val partitions = ds.getPartitions(sft.getTypeName)
        partitions must haveLength(2)
        foreach(partitions) { p =>
          val column =
            "SELECT attstorage::text || attcompression::text FROM pg_attribute " +
                s"WHERE attrelid = '${p.table}'::regclass AND attname = 'data'"
          queryString(column) mustEqual expected
        }
        ds.seal(sft.getTypeName, partitions.head.partition) must beSome
        val result = read(sft.getTypeName, partitions.head.partition)
        result must haveLength(2)
        foreach(result)(_.getAttribute("name") mustEqual "abcdefghij" * 1000)
      }
    }

    "append features through the feature store api" in {
      val sft = createType("store")
      val store = ds.getFeatureSource("store").asInstanceOf[org.geotools.api.data.SimpleFeatureStore]
      val ids = store.addFeatures(new ListFeatureCollection(sft, features(sft, 0 until 4).asJava))
      ids.asScala.map(_.getID) mustEqual Seq("fid0", "fid1", "fid2", "fid3")
      // without the provided fid hint, ids are generated
      val generated = features(sft, 4 until 6)
      generated.foreach(_.getUserData.remove(Hints.USE_PROVIDED_FID))
      val generatedIds = store.addFeatures(new ListFeatureCollection(sft, generated.asJava)).asScala.map(_.getID)
      generatedIds must haveLength(2)
      generatedIds must not(contain("fid4"))
      ds.seal("store", partition("store", "2026-01-01")) must beSome
      read("store", partition("store", "2026-01-01")).map(_.getID) must containTheSameElementsAs(Seq("fid0", "fid2", generatedIds.head))
    }

    "align features by attribute name when appending through the feature store api" in {
      val sft = createType("align")
      val store = ds.getFeatureSource("align").asInstanceOf[org.geotools.api.data.SimpleFeatureStore]
      // same attributes, in a different order
      val reordered = SimpleFeatureTypes.createType("align", "*geom:Point:srid=4326,dtg:Date,age:Int,name:String")
      val sf = ScalaSimpleFeature.create(reordered, "fid0", "POINT(10 20)", "2026-01-01T00:00:00.000Z", Int.box(30), "name0")
      sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
      store.addFeatures(new ListFeatureCollection(reordered, Seq[SimpleFeature](sf).asJava))
      ds.seal("align", partition("align", "2026-01-01")) must beSome
      val result = read("align", partition("align", "2026-01-01"))
      result must haveLength(1)
      result.head.getFeatureType mustEqual sft
      foreach(Seq("name", "age", "dtg", "geom")) { attribute =>
        result.head.getAttribute(attribute) mustEqual sf.getAttribute(attribute)
      }
    }

    "complete the copy and restore the connection when reading a partition" in {
      val sft = createType("copy")
      write(sft, features(sft, 0 until 10))
      val day1 = partition("copy", "2026-01-01")
      // reading an unsealed partition fails cleanly, without trying to roll back a transaction that wasn't started
      val unsealed = Try(ds.read("copy", day1))
      unsealed must beAFailedTry
      unsealed.failed.get must beAnInstanceOf[IllegalArgumentException]
      unsealed.failed.get.getSuppressed must beEmpty
      val table = ds.seal("copy", day1)
      table must beSome
      // once all the rows have been read, the copy operation is complete, so that closing it doesn't send a
      // cancel request to the database
      withConnection { cx =>
        val query = s"""COPY (SELECT fid, data FROM "${table.get}") TO STDOUT (FORMAT binary)"""
        val copy = new PGCopyInputStream(cx.unwrap(classOf[PGConnection]), query)
        try {
          val reader = new CopyFormat.RowReader(new BufferedInputStream(copy, 1 << 16))
          Iterator.continually(reader.next()).takeWhile(_ != null).length mustEqual 5
          copy.isActive must beFalse
        } finally {
          copy.close()
        }
      }
      // connections are returned to the pool in auto-commit mode, after full, partial and failed reads
      read("copy", day1) must haveLength(5)
      WithClose(ds.read("copy", day1))(_.next() must not(beNull))
      Try(ds.read("copy", partition("copy", "2026-01-02"))) must beAFailedTry
      val pool = ds.dataSource.asInstanceOf[org.apache.commons.dbcp2.BasicDataSource]
      val connections = Seq.fill(pool.getMaxTotal)(pool.getConnection)
      try { foreach(connections)(_.getAutoCommit must beTrue) } finally {
        connections.foreach(_.close())
      }
    }

    "order partition schemes consistently, regardless of the database collation" in {
      // note: 'Name' sorts before 'age' in the jvm, but after it in most database collations
      val sft =
        createType(
          "collate",
          "Name:String,age:Int,dtg:Date,*geom:Point:srid=4326",
          Map(StagingConfig.SchemeKey -> "daily,hash:attribute=Name:buckets=2,hash:attribute=age:buckets=2"))
      val written = features(sft, 0 until 20)
      write(sft, written)
      val config = StagingConfig(sft)
      val expected = written.map(config.partition).distinct
      expected.head.values.map(_.name) mustEqual
          Seq("days:attribute=dtg", "hash:attribute=Name:buckets=2", "hash:attribute=age:buckets=2")
      ds.getPartitions("collate").map(_.partition) must containTheSameElementsAs(expected)
    }

    "not create tables for features that can't be written" in {
      val sft = createType("invalid")
      val valid = features(sft, 0 until 2)
      // not a valid int, so the feature can't be serialized
      val invalid = new org.geotools.feature.simple.SimpleFeatureImpl(
        Array[AnyRef]("name", "not-an-int", valid.head.getAttribute("dtg"), valid.head.getAttribute("geom")),
        sft,
        new org.geotools.filter.identity.FeatureIdImpl("invalid"),
        false)
      invalid.setAttribute("dtg", "2026-01-05T00:00:00.000Z")
      WithClose(ds.getWriter("invalid")) { writer =>
        writer.write(invalid) must throwAn[Exception]
        valid.foreach(writer.write)
      }
      ds.getPartitions("invalid").map(p => partitionValues(p.partition)) mustEqual Seq("2026-01-01", "2026-01-02")
    }

    "discard the connection when a read is closed before all the rows have been read" in {
      val sft = createType("early")
      // note: enough data that the database is still sending rows when the reader is closed
      val large = features(sft, 0 until 8000)
      large.foreach(_.setAttribute("name", "abcdefghij" * 1000))
      write(sft, large)
      val day1 = partition("early", "2026-01-01")
      ds.seal("early", day1) must beSome
      WithClose(ds.read("early", day1))(_.next() must not(beNull))
      // all the connections in the pool are usable, and return the results for the correct statement
      val pool = ds.dataSource.asInstanceOf[org.apache.commons.dbcp2.BasicDataSource]
      val connections = Seq.fill(pool.getMaxTotal)(pool.getConnection)
      try {
        foreach(connections.zipWithIndex) { case (cx, i) =>
          cx.getAutoCommit must beTrue
          WithClose(cx.createStatement()) { st =>
            WithClose(st.executeQuery(s"SELECT $i"))(rs => if (rs.next()) { rs.getInt(1) } else { -1 }) mustEqual i
          }
        }
      } finally {
        connections.foreach(_.close())
      }
      // the partition can still be read
      read("early", day1) must haveLength(4000)
    }

    "only install the shared tables and functions when they are missing or out of date" in {
      // note: the transaction id of a function changes whenever it's replaced
      def installed(): String = queryString("SELECT xmin::text FROM pg_proc WHERE proname = 'geomesa_staging_seal'")
      def version(): String = queryString("SELECT geomesa_staging_version()")
      def setVersion(v: Int): Unit = withConnection { cx =>
        WithClose(cx.createStatement()) { st =>
          st.execute(s"CREATE OR REPLACE FUNCTION geomesa_staging_version() RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $v'")
        }
      }
      createType("version1")
      version() mustEqual StagingSql.Version.toString
      val initial = installed()
      // nothing is re-installed if the version is current
      createType("version2")
      createType("version1")
      installed() mustEqual initial
      try {
        // nothing is replaced if the installed version is newer
        setVersion(StagingSql.Version + 1)
        createType("version3")
        installed() mustEqual initial
        version() mustEqual (StagingSql.Version + 1).toString
        // everything is re-installed if the installed version is older
        setVersion(StagingSql.Version - 1)
        createType("version4")
        installed() must not(beEqualTo(initial))
        version() mustEqual StagingSql.Version.toString
        // everything is installed if there isn't a version
        val upgraded = installed()
        withConnection(cx => WithClose(cx.createStatement())(_.execute("DROP FUNCTION geomesa_staging_version()")))
        createType("version5")
        installed() must not(beEqualTo(upgraded))
        version() mustEqual StagingSql.Version.toString
      } finally {
        setVersion(StagingSql.Version)
      }
      ds.getTypeNames.toSeq must containAllOf((1 to 5).map(i => s"version$i"))
    }

    "update schemas by adding and renaming attributes" in {
      val sft = createType("update", userData = Map(StagingConfig.SortKey -> "age", "geomesa.custom" -> "foo"))
      // a second data store, which caches the original schema
      val stale = DataStoreFinder.getDataStore(params.asJava).asInstanceOf[StagingDataStore]
      try {
        stale.getSchema("update").getAttributeCount mustEqual 4
        write(sft, features(sft, 0 until 10))

        val updatedSpec = "title:String,years:Int,dtg:Date,*geom:Point:srid=4326,count:Long,tags:List[String]"
        ds.updateSchema("update", updated(sft, updatedSpec, Map("geomesa.custom" -> "bar")))
        val update = ds.getSchema("update")
        SimpleFeatureTypes.encodeType(update) mustEqual
            SimpleFeatureTypes.encodeType(SimpleFeatureTypes.createType("update", updatedSpec))
        // the sort is updated for the renamed attribute
        update.getUserData.get(StagingConfig.SortKey) mustEqual "years"
        update.getUserData.get(StagingConfig.SchemeKey) mustEqual "daily"
        update.getUserData.get("geomesa.custom") mustEqual "bar"
        ds.getFeatureSource("update").getSchema mustEqual update
        // applying the same update again is a no-op
        ds.updateSchema("update", update) must not(throwAn[Exception])

        // write to the existing tables with the new schema
        val added = (10 until 20).map { i =>
          val sf = ScalaSimpleFeature.create(update, s"fid$i", s"name$i", Int.box(100 - i), s"2026-01-0${i % 2 + 1}T00:00:00.000Z", s"POINT($i $i)", Long.box(i), null)
          sf.setAttribute("tags", java.util.Arrays.asList(s"tag$i"))
          sf
        }
        write(update, added)
        // the other data store will keep writing with the old schema
        stale.getSchema("update").getAttributeCount mustEqual 4
        WithClose(stale.getFeatureWriterAppend("update", Transaction.AUTO_COMMIT)) { writer =>
          features(sft, 20 until 30).foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }

        ds.getPartitions("update") must haveLength(2)
        val day1 = partition("update", "2026-01-01")
        ds.seal("update", day1) must beSome
        // reads always use the latest schema, even if an older one has been cached
        foreach(Seq(ds, stale)) { store =>
          val result = WithClose(store.read("update", day1))(_.toList)
          result must haveLength(15)
          foreach(result)(f => SimpleFeatureTypes.encodeType(f.getFeatureType) mustEqual SimpleFeatureTypes.encodeType(update))
          // sorted by years, which is the inverse of the feature number
          result.map(_.getID) mustEqual Seq.range(28, -1, -2).map(i => s"fid$i")
          foreach(result) { f =>
            val i = f.getID.substring(3).toInt
            f.getAttribute("title") mustEqual s"name$i"
            f.getAttribute("years") mustEqual 100 - i
            f.getAttribute("dtg") must not(beNull)
            f.getAttribute("geom") must not(beNull)
            if (i >= 10 && i < 20) {
              f.getAttribute("count") mustEqual i.toLong
              f.getAttribute("tags") mustEqual java.util.Arrays.asList(s"tag$i")
            } else {
              f.getAttribute("count") must beNull
              f.getAttribute("tags") must beNull
            }
          }
        }
        stale.getSchema("update").getAttributeCount mustEqual 6

        // creating the schema with the original feature type is still a no-op
        ds.createSchema(sft) must not(throwAn[Exception])
        SimpleFeatureTypes.encodeType(ds.getSchema("update"), includeUserData = true) mustEqual
            SimpleFeatureTypes.encodeType(update, includeUserData = true)
        // but not with an incompatible feature type, or a newer version of the feature type
        ds.createSchema(updated(sft, "name:String,age:Long,dtg:Date,*geom:Point:srid=4326")) must throwAn[IllegalArgumentException]
        ds.createSchema(updated(sft, s"$updatedSpec,extra:String")) must throwAn[IllegalArgumentException]
        ds.createSchema(updated(sft, spec, Map(StagingConfig.SortKey -> "name"))) must throwAn[IllegalArgumentException]
      } finally {
        stale.dispose()
      }

      // an update without any changes keeps the sort as it was originally specified, even if it is not normalized
      val noop = createType("update-noop", userData = Map(StagingConfig.SortKey -> "strConcat( name, 'a' )"))
      ds.updateSchema("update-noop", noop)
      SimpleFeatureTypes.encodeType(ds.getSchema("update-noop"), includeUserData = true) mustEqual
          SimpleFeatureTypes.encodeType(noop, includeUserData = true)
      ds.updateSchema("update-noop", updated(noop, "title:String,age:Int,dtg:Date,*geom:Point:srid=4326"))
      ds.getSchema("update-noop").getUserData.get(StagingConfig.SortKey) mustEqual "strConcat(title,'a')"

      // renaming the default date, which isn't used for partitioning
      val dates = SimpleFeatureTypes.createType("update-dtg", "name:String,dtg:Date,created:Date,*geom:Point:srid=4326")
      dates.getUserData.put(StagingConfig.SchemeKey, "daily:attribute=created")
      ds.createSchema(dates)
      ds.getSchema("update-dtg").getUserData.get("geomesa.index.dtg") mustEqual "dtg"
      ds.updateSchema("update-dtg", updated(ds.getSchema("update-dtg"), "name:String,date:Date,created:Date,*geom:Point:srid=4326"))
      val renamed = ds.getSchema("update-dtg")
      renamed.getUserData.get("geomesa.index.dtg") mustEqual "date"
      // the default sort uses the default date
      renamed.getUserData.get(StagingConfig.SortKey).toString must contain("date")
      renamed.getUserData.get(StagingConfig.SortKey).toString must not(contain("dtg"))
    }

    "not allow incompatible schema updates" in {
      val sft = createType("incompatible", userData = Map(StagingConfig.DurabilityKey -> "sync"))
      def update(spec: String = spec, userData: Map[String, String] = Map.empty): Unit =
        ds.updateSchema("incompatible", updated(sft, spec, userData))

      // removing attributes
      update("name:String,dtg:Date,*geom:Point:srid=4326") must throwAn[UnsupportedOperationException]
      // re-ordering attributes
      update("age:Int,name:String,dtg:Date,*geom:Point:srid=4326") must throwAn[UnsupportedOperationException]
      // changing attribute types
      update("name:String,age:Long,dtg:Date,*geom:Point:srid=4326") must throwAn[UnsupportedOperationException]
      update("name:String,age:Int,dtg:Date,*geom:Geometry:srid=4326") must throwAn[UnsupportedOperationException]
      // changing how attributes are serialized
      update("name:String:json=true,age:Int,dtg:Date,*geom:Point:srid=4326") must throwAn[UnsupportedOperationException]
      update("name:String,age:Int,dtg:Date,*geom:Point:srid=4326:precision=6") must throwAn[UnsupportedOperationException]
      // renaming an attribute used for partitioning
      update("name:String,age:Int,date:Date,*geom:Point:srid=4326") must throwAn[UnsupportedOperationException]
      update("name:String,age:Int,date:Date,*geom:Point:srid=4326", Map("geomesa.index.dtg" -> "date")) must
          throwAn[UnsupportedOperationException]
      // changing the configuration
      update(userData = Map(StagingConfig.SchemeKey -> "hourly")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.SchemeKey -> "daily,z2:bits=4")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.SortKey -> "name")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.SortKey -> "")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.DurabilityKey -> "async")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.CompressionKey -> "pglz")) must throwAn[UnsupportedOperationException]
      update(userData = Map(StagingConfig.TablespaceKey -> "missing")) must throwAn[IllegalArgumentException]
      // renaming the feature type
      val renamed = SimpleFeatureTypes.createType("renamed", spec)
      renamed.getUserData.putAll(sft.getUserData)
      ds.updateSchema("incompatible", renamed) must throwAn[UnsupportedOperationException]
      ds.getSchema("renamed") must beNull
      // schema doesn't exist
      ds.updateSchema("missing", sft) must throwAn[IllegalArgumentException]

      SimpleFeatureTypes.encodeType(ds.getSchema("incompatible"), includeUserData = true) mustEqual
          SimpleFeatureTypes.encodeType(sft, includeUserData = true)

      // any configuration that isn't specified keeps its existing value
      // note: the update doesn't have any user data, including the default date used by the partition scheme
      val builder = new SimpleFeatureTypeBuilder()
      builder.init(sft)
      builder.add("extra", classOf[String])
      ds.updateSchema("incompatible", builder.buildFeatureType())
      val extended = ds.getSchema("incompatible")
      extended.getAttributeCount mustEqual 5
      extended.getUserData.get(StagingConfig.SchemeKey) mustEqual "days:attribute=dtg"
      foreach(Seq(StagingConfig.SortKey, StagingConfig.DurabilityKey, StagingConfig.CompressionKey)) { key =>
        extended.getUserData.get(key) mustEqual sft.getUserData.get(key)
      }
      write(extended, features(extended, 0 until 10))
      ds.getPartitions("incompatible") must haveLength(2)

      // unchanged partition schemes keep using their existing attributes, even if the default date is changed
      val redated = createType("redated")
      ds.updateSchema("redated", updated(redated, s"$spec,other:Date", Map("geomesa.index.dtg" -> "other")))
      ds.getSchema("redated").getUserData.get(StagingConfig.SchemeKey) mustEqual "days:attribute=dtg"
      ds.getSchema("redated").getUserData.get(StagingConfig.SortKey) mustEqual redated.getUserData.get(StagingConfig.SortKey)
    }

    "support tablespaces" in {
      val mkdir = container.execInContainer("sh", "-c", "mkdir -p /tmp/staging_ts && chown postgres:postgres /tmp/staging_ts")
      mkdir.getExitCode mustEqual 0
      withConnection { cx =>
        WithClose(cx.createStatement())(_.execute("CREATE TABLESPACE staging_ts LOCATION '/tmp/staging_ts'"))
      }
      // note: null indicates the default tablespace
      def tablespace(table: String): String =
        queryString(s"SELECT t.spcname FROM pg_class c JOIN pg_tablespace t ON t.oid = c.reltablespace WHERE c.relname = '$table'")
      def active(typeName: String, day: String): String =
        ds.getPartitions(typeName).find(p => !p.isSealed && partitionValues(p.partition) == day).map(_.table).orNull

      // the tablespace must exist
      createType("tablespace", userData = Map(StagingConfig.TablespaceKey -> "missing")) must throwAn[IllegalArgumentException]
      // the global tablespace is reserved for system catalogs
      createType("tablespace", userData = Map(StagingConfig.TablespaceKey -> "pg_global")) must throwAn[IllegalArgumentException]
      ds.getSchema("tablespace") must beNull

      val sft = createType("tablespace", userData = Map(StagingConfig.TablespaceKey -> "staging_ts"))
      sft.getUserData.get(StagingConfig.TablespaceKey) mustEqual "staging_ts"
      write(sft, features(sft, 0 until 10))
      val day1 = partition("tablespace", "2026-01-01")
      val tables = Seq("2026-01-01", "2026-01-02").map(active("tablespace", _))
      foreach(tables)(tablespace(_) mustEqual "staging_ts")

      // changing the tablespace only affects new tables
      ds.updateSchema("tablespace", updated(sft, spec, Map(StagingConfig.TablespaceKey -> "")))
      ds.seal("tablespace", day1) must beSome(tables.head)
      write(sft, features(sft, 10 until 20))
      active("tablespace", "2026-01-01") must not(beOneOf(tables.head, null))
      tablespace(active("tablespace", "2026-01-01")) must beNull
      active("tablespace", "2026-01-02") mustEqual tables.last
      tablespace(tables.last) mustEqual "staging_ts"
      read("tablespace", day1) must haveLength(5)
      ds.drop("tablespace", day1, tables.head) must beTrue

      ds.updateSchema("tablespace", updated(sft, spec, Map(StagingConfig.TablespaceKey -> "staging_ts")))
      ds.getSchema("tablespace").getUserData.get(StagingConfig.TablespaceKey) mustEqual "staging_ts"
      ds.seal("tablespace", day1) must beSome
      write(sft, features(sft, 20 until 30))
      tablespace(active("tablespace", "2026-01-01")) mustEqual "staging_ts"
    }

    "support storing features inline" in {
      // note: storage is 'e' for external and 'm' for main, and the toast options are null by default
      def schemaStorage(typeName: String): String =
        queryString(s"SELECT storage FROM geomesa_staging_schemas WHERE type_name = '$typeName'")
      // the compression of a stored feature, null if it isn't compressed
      def compression(table: String, fid: String): String =
        queryString(s"SELECT pg_column_compression(data) FROM $table WHERE fid = '$fid'")
      def storage(table: String): String =
        queryString(s"SELECT a.attstorage::text FROM pg_attribute a WHERE a.attrelid = '$table'::regclass AND a.attname = 'data'")
      def options(table: String): String =
        queryString(s"SELECT array_to_string(c.reloptions, ',') FROM pg_class c WHERE c.oid = '$table'::regclass")
      def toastSize(table: String): String =
        queryString(s"SELECT pg_relation_size(c.reltoastrelid)::text FROM pg_class c WHERE c.oid = '$table'::regclass")
      def active(typeName: String, day: String): String =
        ds.getPartitions(typeName).find(p => !p.isSealed && partitionValues(p.partition) == day).map(_.table).orNull

      createType("storage", userData = Map(StagingConfig.StorageKey -> "nowhere")) must throwAn[IllegalArgumentException]
      ds.getSchema("storage") must beNull

      // features of about 3kB, which are moved out of a row by default
      val large = "name:String,payload:String,dtg:Date,*geom:Point:srid=4326"
      def big(sft: SimpleFeatureType, ids: Range): Seq[SimpleFeature] = ids.map { i =>
        val payload = new scala.util.Random(i).alphanumeric.take(3000).mkString
        ScalaSimpleFeature.create(sft, s"big$i", s"name$i", payload, "2026-01-01T00:00:00.000Z", "POINT (0 0)")
      }

      // the default is external
      val sft = createType("storage", large)
      sft.getUserData.get(StagingConfig.StorageKey) mustEqual "external"
      write(sft, big(sft, 0 until 20))
      val day = partition("storage", "2026-01-01")
      val external = active("storage", "2026-01-01")
      storage(external) mustEqual "e"
      toastSize(external).toLong must beGreaterThan(0L)

      // changing the storage only affects new tables
      ds.updateSchema("storage", updated(sft, large, Map(StagingConfig.StorageKey -> "inline")))
      ds.getSchema("storage").getUserData.get(StagingConfig.StorageKey) mustEqual "inline"
      ds.seal("storage", day) must beSome(external)
      write(sft, big(sft, 20 until 40))
      val inline = active("storage", "2026-01-01")
      inline must not(beOneOf(external, null))
      // without compression, features are kept in a row until it fills a page
      storage(external) mustEqual "e"
      storage(inline) mustEqual "e"
      options(inline) must contain("toast_tuple_target=8160")
      toastSize(inline) mustEqual "0"
      compression(inline, "big20") must beNull
      // a feature that doesn't fit in a row is moved out of line, without being compressed
      val huge = ScalaSimpleFeature.create(sft, "huge", "huge", "abcdefghij" * 2000, "2026-01-01T00:00:00.000Z", "POINT (0 0)")
      write(sft, Seq(huge))
      toastSize(inline).toLong must beGreaterThan(0L)
      compression(inline, "huge") must beNull
      // both are read back the same
      read("storage", day).map(_.getID) must containTheSameElementsAs((0 until 20).map(i => s"big$i"))
      ds.drop("storage", day, external) must beTrue
      ds.seal("storage", day) must beSome(inline)
      val reread = read("storage", day)
      reread.map(_.getID) must containTheSameElementsAs((20 until 40).map(i => s"big$i") :+ "huge")
      foreach(reread.filter(_.getID != "huge"))(f => f.getAttribute("payload").asInstanceOf[String] must haveLength(3000))

      // creating a schema that already exists doesn't change its storage
      createType("storage", large, Map(StagingConfig.StorageKey -> "external"))
          .getUserData.get(StagingConfig.StorageKey) mustEqual "inline"
      schemaStorage("storage") mustEqual "inline"

      // the storage that is used for new tables takes precedence over the spec, which is replaced without the
      // storage by a schema update from a version of the code that doesn't know about it
      val outdated = SimpleFeatureTypes.createType("storage", queryString("SELECT spec FROM geomesa_staging_schemas WHERE type_name = 'storage'"))
      outdated.getUserData.remove(StagingConfig.StorageKey) mustEqual "inline"
      withConnection { cx =>
        WithClose(cx.prepareStatement("UPDATE geomesa_staging_schemas SET spec = ? WHERE type_name = 'storage'")) { st =>
          st.setString(1, SimpleFeatureTypes.encodeType(outdated, includeUserData = true))
          st.executeUpdate() mustEqual 1
        }
      }
      ds.updateSchema("storage", outdated)
      ds.getSchema("storage").getUserData.get(StagingConfig.StorageKey) mustEqual "inline"
      schemaStorage("storage") mustEqual "inline"
      queryString("SELECT spec FROM geomesa_staging_schemas WHERE type_name = 'storage'") must contain("geomesa.staging.storage=\"inline\"")

      // a schema created with inline storage, compressed - features are compressed over about 2kB, and
      // kept in a row until it doesn't fit in a page
      val compressed =
        createType("storagepglz", large, Map(StagingConfig.StorageKey -> " INLINE ", StagingConfig.CompressionKey -> "pglz"))
      compressed.getUserData.get(StagingConfig.StorageKey) mustEqual "inline"
      // note: the first feature is compressible, and the others are not
      val repeated = ScalaSimpleFeature.create(compressed, "repeated", "repeated", "abcdefghij" * 300, "2026-01-01T00:00:00.000Z", "POINT (0 0)")
      write(compressed, Seq(repeated) ++ big(compressed, 0 until 20))
      val pglz = active("storagepglz", "2026-01-01")
      storage(pglz) mustEqual "m"
      options(pglz) must not(contain("toast_tuple_target"))
      compression(pglz, "repeated") mustEqual "pglz"
      toastSize(pglz) mustEqual "0"
      val compressedDay = partition("storagepglz", "2026-01-01")
      ds.seal("storagepglz", compressedDay) must beSome
      val uncompressed = read("storagepglz", compressedDay)
      uncompressed must haveLength(21)
      uncompressed.find(_.getID == "repeated").map(_.getAttribute("payload")) must beSome("abcdefghij" * 300)
    }

    "update schemas in a database that was created by an older version" in {
      def storageColumn(): String =
        queryString("SELECT attname::text FROM pg_attribute WHERE attrelid = 'geomesa_staging_schemas'::regclass AND attname = 'storage' AND NOT attisdropped")
      def setVersion(v: Int): Unit = withConnection { cx =>
        WithClose(cx.createStatement()) { st =>
          st.execute(s"CREATE OR REPLACE FUNCTION geomesa_staging_version() RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $v'")
        }
      }
      val sft = createType("upgrade")
      try {
        // go back to version 1, which didn't have the storage
        withConnection(cx => WithClose(cx.createStatement())(_.execute("ALTER TABLE geomesa_staging_schemas DROP COLUMN storage")))
        setVersion(1)
        storageColumn() must beNull
        // schemas can still be read, without upgrading anything
        val other = DataStoreFinder.getDataStore(params.asJava)
        try {
          other.getTypeNames.toSeq must contain("upgrade")
          other.getSchema("upgrade").getUserData.get(StagingConfig.StorageKey) mustEqual "external"
        } finally {
          other.dispose()
        }
        storageColumn() must beNull
        // updating a schema upgrades the tables
        ds.updateSchema("upgrade", updated(sft, spec, Map("geomesa.custom" -> "bar")))
        storageColumn() mustEqual "storage"
        queryString("SELECT geomesa_staging_version()") mustEqual StagingSql.Version.toString
        ds.getSchema("upgrade").getUserData.get("geomesa.custom") mustEqual "bar"
        ds.getSchema("upgrade").getUserData.get(StagingConfig.StorageKey) mustEqual "external"
        ds.updateSchema("upgrade", updated(sft, spec, Map(StagingConfig.StorageKey -> "inline")))
        ds.getSchema("upgrade").getUserData.get(StagingConfig.StorageKey) mustEqual "inline"
        queryString("SELECT storage FROM geomesa_staging_schemas WHERE type_name = 'upgrade'") mustEqual "inline"
      } finally {
        if (storageColumn() == null) {
          withConnection(cx => WithClose(cx.createStatement())(_.execute("ALTER TABLE geomesa_staging_schemas ADD COLUMN storage text")))
        }
        setVersion(StagingSql.Version)
      }
    }

    "not process parameters for other data stores" in {
      val factory = new StagingDataStoreFactory()
      factory.canProcess(params.asJava) must beTrue
      factory.canProcess((params - "dbtype").asJava) must beFalse
      factory.canProcess((params + ("dbtype" -> "postgis")).asJava) must beFalse
    }

    "not support queries or modifications" in {
      createType("unsupported")
      ds.getFeatureReader(new Query("unsupported"), Transaction.AUTO_COMMIT) must throwAn[UnsupportedOperationException]
      ds.getFeatureSource("unsupported").getFeatures must throwAn[UnsupportedOperationException]
      ds.getFeatureWriter("unsupported", Transaction.AUTO_COMMIT) must throwAn[UnsupportedOperationException]
      ds.getFeatureSource("missing") must throwAn[IllegalArgumentException]
    }

    "not lose or duplicate features when sealing during concurrent writes" in {
      val sft = createType("concurrent")
      val threads = 4
      val perThread = 2000
      val executor = Executors.newFixedThreadPool(threads)
      val done = new CountDownLatch(threads)
      val exported = scala.collection.mutable.ArrayBuffer.empty[String]
      def export(): Unit = {
        ds.getPartitions("concurrent").map(_.partition).distinct.foreach { p =>
          ds.seal("concurrent", p).foreach { table =>
            exported ++= read("concurrent", p).map(_.getID)
            ds.drop("concurrent", p, table)
          }
        }
      }
      try {
        (0 until threads).foreach { t =>
          executor.submit(new Runnable() {
            override def run(): Unit = {
              try {
                // note: use the thread-safe writer directly, so that we can flush small batches
                WithClose(ds.getWriter("concurrent")) { writer =>
                  features(sft, 0 until perThread).foreach { f =>
                    f.getUserData.put(Hints.PROVIDED_FID, s"$t-${f.getID}")
                    writer.write(f)
                    if (f.getAttribute("age").asInstanceOf[Int] % 50 == 0) {
                      writer.flush()
                    }
                  }
                }
              } finally {
                done.countDown()
              }
            }
          })
        }
        // continually seal, export and drop partitions while the writers are running
        while (!done.await(10, TimeUnit.MILLISECONDS)) {
          export()
        }
        export()
      } finally {
        executor.shutdownNow()
      }
      ds.getPartitions("concurrent") must beEmpty
      exported must haveLength(threads * perThread)
      exported.distinct must haveLength(threads * perThread)
    }

    "track source offsets" in {
      val sft = createType("offsets")
      offsets("offsets") must beEmpty
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets")) { writer =>
        // offsets must be read before they can be written
        writer.write(all.head, "topic-0", 100L) must throwAn[IllegalStateException]
        writer.getOffsets() must beEmpty
        all.take(10).zipWithIndex.foreach { case (f, i) => writer.write(f, s"topic-${i % 2}", 100L + i) }
        // offsets aren't persisted until the features are flushed
        offsets("offsets") must beEmpty
        writer.flush()
        offsets("offsets") mustEqual Map("topic-0" -> 108L, "topic-1" -> 109L)
        // offsets must be increasing
        writer.write(all(10), "topic-0", 110L)
        writer.write(all(11), "topic-0", 110L) must throwAn[IllegalArgumentException]
        writer.write(all(11), "topic-0", 105L) must throwAn[IllegalArgumentException]
        // features without offsets can be mixed in
        writer.write(all(11))
      }
      offsets("offsets") mustEqual Map("topic-0" -> 110L, "topic-1" -> 109L)
      drain("offsets") mustEqual 12

      // a writer that tries to write offsets that have already been written is rejected
      val stale = ds.getWriter("offsets")
      stale.getOffsets() mustEqual Map("topic-0" -> 110L, "topic-1" -> 109L)
      stale.write(all(12), "topic-1", 110L) // this offset is ok
      stale.write(all(13), "topic-0", 110L) // this offset has already been written
      stale.flush() must throwA[StagingWriter.OffsetConflictException]
      stale.close()
      // none of the features in the flush are written, and the offsets are not changed
      offsets("offsets") mustEqual Map("topic-0" -> 110L, "topic-1" -> 109L)
      ds.getPartitions("offsets") must beEmpty

      // a writer that resumes after the persisted offsets is accepted
      WithClose(ds.getWriter("offsets")) { writer =>
        writer.getOffsets().foreach { case (source, offset) =>
          writer.write(all(if (source == "topic-0") { 14 } else { 15 }), source, offset + 1)
        }
      }
      offsets("offsets") mustEqual Map("topic-0" -> 111L, "topic-1" -> 110L)
      drain("offsets") mustEqual 2

      // offsets are removed with the schema
      ds.removeSchema("offsets")
      queryString("SELECT count(*) FROM geomesa_staging_offsets WHERE type_name = 'offsets'") mustEqual "0"
    }

    "fail a flush if the persisted offset is behind the last offset written" in {
      val sft = createType("offsets_behind")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_behind")) { writer =>
        writer.getOffsets() must beEmpty
        all.take(10).zipWithIndex.foreach { case (f, i) => writer.write(f, "topic-0", 101L + i) }
        writer.flush()
        offsets("offsets_behind") mustEqual Map("topic-0" -> 110L)
        drain("offsets_behind") mustEqual 10
        // simulate the database losing committed writes
        setOffset("offsets_behind", "topic-0", 80L)
        val e = conflict {
          writer.write(all(10), "topic-0", 111L)
          writer.flush()
        }
        e.typeName mustEqual "offsets_behind"
        e.source mustEqual "topic-0"
        e.offset mustEqual 111L
        e.expected must beSome(110L)
        e.actual must beSome(80L)
        e.getMessage must contain("lost writes")
        // none of the features in the flush are written, and the offsets are not changed
        offsets("offsets_behind") mustEqual Map("topic-0" -> 80L)
        ds.getPartitions("offsets_behind") must beEmpty
        // after a failure, the same writer can resume from the persisted offset, once it has re-read it
        // note: this is an i/o error, with the failed flush as the cause
        writer.write(all(10), "topic-0", 81L) must throwAn[java.io.IOException].like {
          case t => t.getCause mustEqual e
        }
        writer.getOffsets() mustEqual Map("topic-0" -> 80L)
        all.slice(10, 20).zipWithIndex.foreach { case (f, i) => writer.write(f, "topic-0", 81L + i) }
        writer.flush()
        offsets("offsets_behind") mustEqual Map("topic-0" -> 90L)
        drain("offsets_behind") mustEqual 10
        // the writer tracks the offsets again after it resumes
        setOffset("offsets_behind", "topic-0", 85L)
        val again = conflict {
          writer.write(all(20), "topic-0", 91L)
          writer.flush()
        }
        again.expected must beSome(90L)
        again.actual must beSome(85L)
      }
      offsets("offsets_behind") mustEqual Map("topic-0" -> 85L)
      ds.getPartitions("offsets_behind") must beEmpty
    }

    "fail a flush if the persisted offset has been removed" in {
      val sft = createType("offsets_missing")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_missing")) { writer =>
        writer.getOffsets() must beEmpty
        all.take(10).zipWithIndex.foreach { case (f, i) => writer.write(f, s"topic-${i % 2}", 101L + i) }
        writer.flush()
        offsets("offsets_missing") mustEqual Map("topic-0" -> 109L, "topic-1" -> 110L)
        drain("offsets_missing") mustEqual 10
        deleteOffset("offsets_missing", "topic-1")
        val e = conflict {
          writer.write(all(10), "topic-0", 110L) // this offset is ok
          writer.write(all(11), "topic-1", 111L)
          writer.flush()
        }
        e.source mustEqual "topic-1"
        e.offset mustEqual 111L
        e.expected must beSome(110L)
        e.actual must beNone
        e.getMessage must contain("lost writes")
        offsets("offsets_missing") mustEqual Map("topic-0" -> 109L)
        ds.getPartitions("offsets_missing") must beEmpty
        // after a failure, the same writer can resume from the persisted offsets
        writer.getOffsets() mustEqual Map("topic-0" -> 109L)
        writer.write(all(10), "topic-0", 110L)
        writer.write(all(11), "topic-1", 0L)
      }
      offsets("offsets_missing") mustEqual Map("topic-0" -> 110L, "topic-1" -> 0L)
      drain("offsets_missing") mustEqual 2
    }

    "fail a flush if the persisted offset has changed since a writer read it" in {
      val sft = createType("offsets_read")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_read")) { writer =>
        writer.getOffsets() must beEmpty
        all.take(10).zipWithIndex.foreach { case (f, i) => writer.write(f, "topic-0", 101L + i) }
      }
      offsets("offsets_read") mustEqual Map("topic-0" -> 110L)
      drain("offsets_read") mustEqual 10
      WithClose(ds.getWriter("offsets_read")) { writer =>
        writer.getOffsets() mustEqual Map("topic-0" -> 110L)
        // the offset is checked on the first flush, even though this writer hasn't written anything yet
        setOffset("offsets_read", "topic-0", 80L)
        val behind = conflict {
          writer.write(all(10), "topic-0", 111L)
          writer.flush()
        }
        behind.expected must beSome(110L)
        behind.actual must beSome(80L)
        behind.getMessage must contain("lost writes")

        writer.getOffsets() mustEqual Map("topic-0" -> 80L)
        setOffset("offsets_read", "topic-0", 120L)
        val ahead = conflict {
          writer.write(all(10), "topic-0", 81L)
          writer.flush()
        }
        ahead.expected must beSome(80L)
        ahead.actual must beSome(120L)
        ahead.getMessage must contain("another writer")

        // offsets that have already been written are still rejected
        writer.getOffsets() mustEqual Map("topic-0" -> 120L)
        val stale = conflict {
          writer.write(all(10), "topic-0", 120L)
          writer.flush()
        }
        stale.expected must beSome(120L)
        stale.actual must beSome(120L)
        stale.getMessage must contain("already persisted or read offset 120")
        stale.getMessage must not(contain("another writer"))
      }
      offsets("offsets_read") mustEqual Map("topic-0" -> 120L)
      ds.getPartitions("offsets_read") must beEmpty
    }

    "fail a flush if an offset has been persisted since a writer read that there wasn't one" in {
      val sft = createType("offsets_absent")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_absent")) { writer =>
        writer.getOffsets() must beEmpty
        WithClose(ds.getWriter("offsets_absent")) { other =>
          other.getOffsets() must beEmpty
          other.write(all.head, "topic-0", 50L)
        }
        offsets("offsets_absent") mustEqual Map("topic-0" -> 50L)
        drain("offsets_absent") mustEqual 1
        val e = conflict {
          writer.write(all(1), "topic-0", 51L)
          writer.flush()
        }
        e.expected must beNone
        e.actual must beSome(50L)
        e.getMessage must contain("another writer")
        offsets("offsets_absent") mustEqual Map("topic-0" -> 50L)
        ds.getPartitions("offsets_absent") must beEmpty

        // the first write for a source is tracked like any other
        writer.getOffsets() mustEqual Map("topic-0" -> 50L)
        writer.write(all(1), "topic-1", 50L)
        writer.flush()
        offsets("offsets_absent") mustEqual Map("topic-0" -> 50L, "topic-1" -> 50L)
        drain("offsets_absent") mustEqual 1
        deleteOffset("offsets_absent", "topic-1")
        val lost = conflict {
          writer.write(all(2), "topic-1", 51L)
          writer.flush()
        }
        lost.expected must beSome(50L)
        lost.actual must beNone
      }
      offsets("offsets_absent") mustEqual Map("topic-0" -> 50L)
      ds.getPartitions("offsets_absent") must beEmpty
    }

    "not read offsets while offsets are buffered" in {
      val sft = createType("offsets_buffered")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_buffered")) { writer =>
        // features without offsets don't prevent reading the offsets
        writer.write(all.head)
        writer.getOffsets() must beEmpty
        writer.write(all(1), "topic-0", 1L)
        writer.getOffsets() must throwAn[IllegalStateException]
        writer.flush()
        writer.getOffsets() mustEqual Map("topic-0" -> 1L)
      }
      drain("offsets_buffered") mustEqual 2
    }

    "fail a flush if another writer has written from the same source" in {
      val sft = createType("offsets_writers")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_writers")) { a =>
        WithClose(ds.getWriter("offsets_writers")) { b =>
          a.getOffsets() must beEmpty
          all.take(10).zipWithIndex.foreach { case (f, i) => a.write(f, "topic-0", 1L + i) }
          a.flush()
          b.getOffsets() mustEqual Map("topic-0" -> 10L)
          all.slice(10, 20).zipWithIndex.foreach { case (f, i) => b.write(f, "topic-0", 11L + i) }
          b.flush()
          offsets("offsets_writers") mustEqual Map("topic-0" -> 20L)
          drain("offsets_writers") mustEqual 20
          val e = conflict {
            all.slice(20, 30).zipWithIndex.foreach { case (f, i) => a.write(f, "topic-0", 21L + i) }
            a.flush()
          }
          e.offset mustEqual 21L
          e.expected must beSome(10L)
          e.actual must beSome(20L)
          e.getMessage must contain("another writer")
        }
      }
      offsets("offsets_writers") mustEqual Map("topic-0" -> 20L)
      ds.getPartitions("offsets_writers") must beEmpty
    }

    "surface offset conflicts from background flushes" in {
      val sft = createType("offsets_background")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_background")) { writer =>
        writer.getOffsets() must beEmpty
        writer.write(all.head, "topic-0", 1L)
        writer.flush()
        setOffset("offsets_background", "topic-0", 0L)
        // note: writes don't trigger a flush until the batch size is reached, so the conflict comes from the
        // periodic flush, and is thrown by a later write
        var offset = 1L
        def write(): Unit = {
          offset += 1
          writer.write(all(1), "topic-0", offset)
        }
        eventually(40, Duration(100, TimeUnit.MILLISECONDS))(write() must throwA[StagingWriter.OffsetConflictException])
      }
      offsets("offsets_background") mustEqual Map("topic-0" -> 0L)
      drain("offsets_background") mustEqual 1
    }

    "fail a flush with offsets if the schema has been removed" in {
      val sft = createType("offsets_removed")
      val all = features(sft, 0 until 30)
      WithClose(ds.getWriter("offsets_removed")) { writer =>
        writer.getOffsets() must beEmpty
        writer.write(all.head, "topic-0", 1L)
        writer.flush()
        ds.removeSchema("offsets_removed")
        val e = conflict {
          writer.write(all(1), "topic-0", 2L)
          writer.flush()
        }
        e.expected must beSome(1L)
        e.actual must beNone
        // the offsets can't be re-read, so that the source isn't re-read from the beginning
        writer.getOffsets() must throwAn[IllegalArgumentException]
        writer.write(all(1), "topic-0", 2L) must throwAn[java.io.IOException]
      }
      queryString("SELECT count(*) FROM geomesa_staging_offsets WHERE type_name = 'offsets_removed'") mustEqual "0"
    }

    "periodically flush buffered features" in {
      val sft = createType("flush")
      WithClose(ds.getWriter("flush")) { writer =>
        features(sft, 0 until 4).foreach(writer.write)
        // the default flush interval is 1 second
        eventually(40, Duration(100, TimeUnit.MILLISECONDS))(ds.getPartitions("flush") must haveLength(2))
      }
      ds.seal("flush", partition("flush", "2026-01-01")) must beSome
      read("flush", partition("flush", "2026-01-01")) must haveLength(2)
    }

    "remove schemas" in {
      val sft = createType("remove")
      write(sft, features(sft, 0 until 10))
      ds.seal("remove", partition("remove", "2026-01-01")) must beSome
      val tables = ds.getPartitions("remove").map(_.table)
      tables must haveLength(2)
      ds.removeSchema("remove")
      ds.getSchema("remove") must beNull
      ds.getTypeNames.toSeq must not(contain("remove"))
      foreach(tables)(t => queryString(s"SELECT to_regclass('$t')") must beNull)
      queryString("SELECT count(*) FROM geomesa_staging_tables WHERE type_name = 'remove'") mustEqual "0"
      // removing a schema that doesn't exist is a no-op
      ds.removeSchema("remove") must not(throwAn[Exception])
    }
  }
}
