/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.index.stats

import org.geotools.api.data.{Query, Transaction}
import org.geotools.api.feature.simple.SimpleFeatureType
import org.geotools.api.filter.Filter
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.junit.runner.RunWith
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.index.{InMemoryMetadata, TestGeoMesaDataStore}
import org.locationtech.geomesa.index.TestGeoMesaDataStore.TestStats
import org.locationtech.geomesa.index.stats.MetadataBackedStats.WritableStat
import org.locationtech.geomesa.index.stats.impl.SeqStat
import org.locationtech.geomesa.utils.collection.CloseableIterator
import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import java.util.concurrent.atomic.AtomicBoolean

@RunWith(classOf[JUnitRunner])
class MetadataBackedStatsTest extends Specification {

  val sft = SimpleFeatureTypes.createType("test", "trackId:String:index=true,dtg:Date,*geom:Point:srid=4326")

  "MetadataBackedStatsTest" should {
    "remove negative counts from merged stats" in {
      import org.locationtech.geomesa.index.stats.impl.{CountStat, Histogram, SeqStat, TopK, Z3Histogram}

      val stats = new ClampingStats(new TestGeoMesaDataStore(false))
      val features = Seq.tabulate(2) { i =>
        ScalaSimpleFeature.create(sft, s"$i", s"track-$i", s"2018-01-01T0$i:00:00.000Z", s"POINT (4$i 5$i)")
      }
      val f0 = features.head

      // deletes without matching inserts are tracked as negative counts
      val count = Stat(sft, Stat.Count()).asInstanceOf[CountStat]
      count.unobserve(f0)
      count.count mustEqual -1L
      stats.clamp(count).asInstanceOf[CountStat].count mustEqual 0L

      val topK = Stat(sft, Stat.TopK("trackId")).asInstanceOf[TopK[String]]
      features.foreach(topK.observe)
      topK.unobserve(f0)
      topK.unobserve(f0)
      topK.topK(10).toMap.get("track-0") must beSome(-1L)
      stats.clamp(topK).asInstanceOf[TopK[String]].topK(10).toMap mustEqual Map("track-1" -> 1L)

      val histogram =
        Stat(sft, Stat.Histogram[java.util.Date]("dtg", 10, f0.getAttribute("dtg").asInstanceOf[java.util.Date],
          features.last.getAttribute("dtg").asInstanceOf[java.util.Date])).asInstanceOf[Histogram[java.util.Date]]
      histogram.unobserve(f0)
      (0 until histogram.length).map(histogram.count).min mustEqual -1L
      val clampedHistogram = stats.clamp(histogram).asInstanceOf[Histogram[java.util.Date]]
      (0 until clampedHistogram.length).map(clampedHistogram.count).min mustEqual 0L

      val z3 = Stat(sft, Stat.Z3Histogram("geom", "dtg", sft.getZ3Interval, 100)).asInstanceOf[Z3Histogram]
      z3.observe(f0)
      z3.unobserve(f0)
      z3.unobserve(f0)
      def z3Counts(h: Z3Histogram): Seq[Long] = h.timeBins.flatMap(b => (0 until h.length).map(h.count(b, _)))
      z3Counts(z3).min mustEqual -1L
      z3Counts(stats.clamp(z3).asInstanceOf[Z3Histogram]).min mustEqual 0L

      // seq stats are clamped recursively
      val seq = new SeqStat(sft, Seq(Stat(sft, Stat.Count())))
      seq.stats.head.unobserve(f0)
      stats.clamp(seq).asInstanceOf[SeqStat].stats.head.asInstanceOf[CountStat].count mustEqual 0L
    }

    "work with initial values very close together" in {
      val pt0 = ScalaSimpleFeature.create(sft, "0", s"track-0", "2018-01-01T00:00:00.000Z", "POINT (-87.92926054 41.76166190973163)")
      val pt1 = ScalaSimpleFeature.create(sft, "1", s"track-1", "2018-01-01T01:00:00.000Z", "POINT (-87.92926053956762 41.76166191)")

      val ds = new TestGeoMesaDataStore(false)

      ds.createSchema(sft)
      Seq(pt0, pt1).foreach(_.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE))
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, pt0, pt1))

      ds.stats.writer.updater(sft) must not(throwAn[Exception])
    }

    "merge ingest updates through the write method by default" in {
      import scala.collection.JavaConverters._

      val writes = new java.util.concurrent.CopyOnWriteArrayList[WritableStat]()
      val ds = new TestGeoMesaDataStore(false) {
        override val stats: GeoMesaStats = new TestStats(this, new InMemoryMetadata[Stat]()) {
          override protected def write(typeName: String, stats: Seq[WritableStat]): Unit = {
            stats.foreach(writes.add)
            super.write(typeName, stats)
          }
        }
      }
      val features = Seq.tabulate(2) { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"track-$i", s"2018-01-0${i + 1}T00:00:00.000Z", s"POINT (4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      ds.createSchema(sft)
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, features: _*))
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, features.take(1): _*))
      ds.stats.getCount(ds.getSchema(sft.getTypeName)) must beSome(3L)
      writes.asScala must not(beEmpty)
      forall(writes.asScala)(_.merge must beTrue)
    }

    "keep frequencies by time period when renaming only the date attribute" in {
      val stored = new InMemoryMetadata[Stat]()
      val ds = new TestGeoMesaDataStore(false) {
        override val stats: GeoMesaStats = new TestStats(this, stored)
      }
      val features = Seq.tabulate(14) { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"track-${i % 2}", f"2018-01-${i + 1}%02dT00:00:00.000Z", s"POINT (4${i % 10} 5${i % 10})")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      ds.createSchema(sft)
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, features: _*))
      val schema = ds.getSchema(sft.getTypeName)
      def keys(): Seq[String] = stored.scan(sft.getTypeName, MetadataBackedStats.FrequencyKeyPrefix, cache = false).map(_._1)
      val frequencies = keys()
      frequencies.length must beGreaterThan(1)

      val update = SimpleFeatureTypes.createType(sft.getTypeName,
        "trackId:String:index=true,eventTime:Date,*geom:Point:srid=4326")
      update.getUserData.putAll(schema.getUserData)
      update.getUserData.put(SimpleFeatureTypes.Configs.DefaultDtgField, "eventTime")
      ds.updateSchema(sft.getTypeName, update)
      val renamed = ds.getSchema(sft.getTypeName)
      keys() must containTheSameElementsAs(frequencies)
      val filter = ECQL.toFilter("eventTime DURING 2018-01-01T00:00:00Z/2018-01-15T00:00:00Z")
      ds.stats.getFrequency[String](renamed, "trackId", 0, filter, exact = false).map(_.count("track-0")) must beSome(7L)
    }

    "store groups of stats separately when analyzing and renaming" in {
      import org.locationtech.geomesa.index.stats.impl.{CountStat, TopK}

      val stored = new InMemoryMetadata[Stat]()
      val ds = new TestGeoMesaDataStore(false) {
        override val stats: GeoMesaStats = new GroupedStats(this, stored)
      }
      val features = Seq.tabulate(3) { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"track-$i", s"2018-01-0${i + 1}T00:00:00.000Z", s"POINT (4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }
      def keys(): Seq[String] = stored.scan(sft.getTypeName, "", cache = false).map(_._1)
      def count(suffix: String): Option[Long] =
        stored.read(sft.getTypeName, MetadataBackedStats.CountKey + suffix, cache = false).collect { case s: CountStat => s.count }

      ds.createSchema(sft)
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, features: _*))
      val schema = ds.getSchema(sft.getTypeName)

      // the result combines the groups, which are stored separately
      val result = ds.stats.writer.analyze(schema)
      result.collect { case s: CountStat => s.count } mustEqual Seq(3L)
      result.collect { case s: TopK[_] if s.property == "trackId" => s.topK(10).map(_._1).toSet } mustEqual
          Seq(Set("track-0", "track-1", "track-2"))
      count("") must beSome(2L)
      count("#odd") must beSome(1L)

      // renaming keeps the groups
      val analyzed = keys()
      val update = SimpleFeatureTypes.createType(sft.getTypeName, "track:String:index=true,dtg:Date,*geom:Point:srid=4326")
      update.getUserData.putAll(schema.getUserData)
      ds.updateSchema(sft.getTypeName, update)
      keys() must containTheSameElementsAs(analyzed.map(_.replace("trackId", "track")))
      count("") must beSome(2L)
      count("#odd") must beSome(1L)

      // groups without any data are removed
      ds.getFeatureSource(sft.getTypeName).removeFeatures(ECQL.toFilter("IN('1')"))
      ds.stats.writer.analyze(ds.getSchema(sft.getTypeName)).collect { case s: CountStat => s.count } mustEqual Seq(2L)
      keys().filter(_.endsWith("#odd")) must beEmpty
      count("") must beSome(2L)
    }

    "not modify existing stats if analyze fails" in {
      val features = Seq.tabulate(3) { i =>
        val sf = ScalaSimpleFeature.create(sft, s"$i", s"track-$i", s"2018-01-0${i + 1}T00:00:00.000Z", s"POINT (4$i 5$i)")
        sf.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE)
        sf
      }

      val failing = new AtomicBoolean(false)
      val stored = new InMemoryMetadata[Stat]()
      val ds = new TestGeoMesaDataStore(false) {
        override val stats: GeoMesaStats = new FailingStats(this, stored, failing)
      }
      def keys(): Seq[String] = stored.scan(sft.getTypeName, "", cache = false).map(_._1)

      ds.createSchema(sft)
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, features: _*))
      // use the stored schema, which has the index configuration
      val schema = ds.getSchema(sft.getTypeName)

      ds.stats.writer.analyze(schema)
      ds.stats.getCount(schema) must beSome(3L)
      val analyzed = keys()
      analyzed must not(beEmpty)

      // a failed query must not be treated as 'no data', which would remove all the existing stats
      failing.set(true)
      ds.stats.writer.analyze(schema) must throwA[RuntimeException]
      ds.stats.getCount(schema) must beSome(3L)
      keys() must containTheSameElementsAs(analyzed)

      // once the query works again, analyzing an empty schema still clears the stats
      failing.set(false)
      features.foreach(f => ds.getFeatureSource(sft.getTypeName).removeFeatures(ECQL.toFilter(s"IN('${f.getID}')")))
      ds.stats.writer.analyze(schema)
      ds.stats.getCount(schema).getOrElse(0L) mustEqual 0L
      ds.stats.getMinMax[String](schema, "trackId") must beNone
      keys().size must beLessThan(analyzed.size)
    }
  }

  /**
   * Exposes the protected methods for testing
   */
  class ClampingStats(ds: TestGeoMesaDataStore) extends TestStats(ds, new InMemoryMetadata[Stat]()) {
    def clamp(stat: Stat): Stat = nonNegative(stat)
  }

  /**
   * Stats that store the features with odd ids in a separate group
   */
  class GroupedStats(ds: TestGeoMesaDataStore, metadata: InMemoryMetadata[Stat]) extends TestStats(ds, metadata) {
    override protected def calculate(sft: SimpleFeatureType, query: String): Map[String, SeqStat] = {
      val (odd, even) = CloseableIterator(ds.getFeatureReader(new Query(sft.getTypeName), Transaction.AUTO_COMMIT)).toList
          .partition(_.getID.toInt % 2 == 1)
      Map("" -> even, "#odd" -> odd).collect { case (suffix, features) if features.nonEmpty =>
        val stat = Stat(sft, query).asInstanceOf[SeqStat]
        features.foreach(stat.observe)
        suffix -> stat
      }
    }
    override protected def keySuffix(key: String): String = if (key.endsWith("#odd")) { "#odd" } else { "" }
  }

  /**
   * Stats that fail to query the data store when the flag is set
   */
  class FailingStats(ds: TestGeoMesaDataStore, metadata: InMemoryMetadata[Stat], failing: AtomicBoolean)
      extends TestStats(ds, metadata) {
    override protected def execute[T <: Stat](sft: SimpleFeatureType, filter: Filter, query: String, queryHints: Hints): T = {
      if (failing.get) { throw new RuntimeException("test failure") }
      super.execute(sft, filter, query, queryHints)
    }
  }
}
