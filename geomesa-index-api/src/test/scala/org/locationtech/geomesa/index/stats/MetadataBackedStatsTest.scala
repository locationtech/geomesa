/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.index.stats

import org.geotools.api.feature.simple.SimpleFeatureType
import org.geotools.api.filter.Filter
import org.geotools.data.collection.ListFeatureCollection
import org.geotools.filter.text.ecql.ECQL
import org.geotools.util.factory.Hints
import org.junit.runner.RunWith
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.index.{InMemoryMetadata, TestGeoMesaDataStore}
import org.locationtech.geomesa.index.TestGeoMesaDataStore.TestStats
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import java.util.concurrent.atomic.AtomicBoolean

@RunWith(classOf[JUnitRunner])
class MetadataBackedStatsTest extends Specification {

  val sft = SimpleFeatureTypes.createType("test", "trackId:String:index=true,dtg:Date,*geom:Point:srid=4326")

  "MetadataBackedStatsTest" should {
    "work with initial values very close together" in {
      val pt0 = ScalaSimpleFeature.create(sft, "0", s"track-0", "2018-01-01T00:00:00.000Z", "POINT (-87.92926054 41.76166190973163)")
      val pt1 = ScalaSimpleFeature.create(sft, "1", s"track-1", "2018-01-01T01:00:00.000Z", "POINT (-87.92926053956762 41.76166191)")

      val ds = new TestGeoMesaDataStore(false)

      ds.createSchema(sft)
      Seq(pt0, pt1).foreach(_.getUserData.put(Hints.USE_PROVIDED_FID, java.lang.Boolean.TRUE))
      ds.getFeatureSource(sft.getTypeName).addFeatures(new ListFeatureCollection(sft, pt0, pt1))

      ds.stats.writer.updater(sft) must not(throwAn[Exception])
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
