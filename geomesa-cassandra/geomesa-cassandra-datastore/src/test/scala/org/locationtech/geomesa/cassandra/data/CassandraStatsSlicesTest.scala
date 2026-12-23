/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.cql.Row
import org.geotools.api.feature.simple.SimpleFeature
import org.junit.runner.RunWith
import org.locationtech.geomesa.cassandra.data.CassandraIndexAdapter.ExpirationToFeatures
import org.locationtech.geomesa.cassandra.utils.CassandraBatchScan.TimedRow
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.Configs.FeatureExpiration
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.{Date, Locale}

@RunWith(classOf[JUnitRunner])
class CassandraStatsSlicesTest extends Specification {

  sequential // one of the tests changes the default locale

  private val now = 1798000000123L // 2026-12-23
  private val minute = 60000L
  private val day = 24 * 60 * minute
  private val year = 365 * day
  private val maxDate = Int.MaxValue.toLong

  private def slices(expiration: String): CassandraStatsSlices =
    CassandraStatsSlices(sft(expiration)).getOrElse(throw new RuntimeException("Expected slices"))

  private def sft(expiration: String) =
    SimpleFeatureTypes.createType("test", s"name:String,dtg:Date,*geom:Point:srid=4326;$FeatureExpiration='$expiration'")

  "CassandraStatsSlices" should {

    "only apply to schemas with feature expiration" in {
      CassandraStatsSlices(SimpleFeatureTypes.createType("test", "dtg:Date,*geom:Point:srid=4326")) must beNone
      CassandraStatsSlices(sft("30 days")) must beSome
      CassandraStatsSlices(sft("dtg(30 days)")) must beSome
    }

    "use slices that end after the features expire, by at most a slice" in {
      foreach(Seq("30 days", "dtg(30 days)")) { expiration =>
        foreach(Seq(1L, 999L, 1000L, minute, day - 1, day, 15 * day + 1, 30 * day - 1, 30 * day)) { remaining =>
          val expires = now + remaining
          val end = slices(expiration).slice(expires, now) * 1000
          end must beGreaterThanOrEqualTo(expires)
          end must beLessThan(expires + day + 1000)
        }
      }
    }

    "limit the number of slices" in {
      foreach(Seq(day, 7 * day, 30 * day, 365 * day)) { retention =>
        val s = slices(s"dtg(${retention / 1000} seconds)")
        // features that expire within the retention
        Iterator.range(0, 10000).map(i => s.slice(now + i * retention / 10000, now)).toSet.size must beLessThanOrEqualTo(31)
        // dates up to 100 years in the future, which are kept for up to 20 years
        val all = Iterator.range(0, 100000).map(i => s.slice(now + i * (100 * year / 100000), now)).toSet
        all.size must beLessThan(250)
        all.max * 1000 must beGreaterThanOrEqualTo(now + 20 * year)
      }
    }

    "use the same slices for features that are written over time" in {
      // two features that are written within the same slice
      val s = slices("30 days")
      val start = now / day * day
      s.slice(start + minute + 30 * day, start + minute) mustEqual s.slice(start + 23 * 60 * minute + 30 * day, start + 23 * 60 * minute)
      // all the features written in a month, i.e. the slices don't change length
      Iterator.range(0, 30 * 24).map(i => s.slice(now + i * 60 * minute + 30 * day, now + i * 60 * minute)).toSet.size must
          beLessThanOrEqualTo(31)
    }

    "not use slices shorter than the metadata cache expiry" in {
      val s = slices("1 hour")
      Iterator.range(0, 3600).map(i => s.slice(now + i * 1000L, now)).toSet.size must beLessThanOrEqualTo(7)
      foreach(0 until 60)(i => s.slice(now + i * minute, now) % 600 mustEqual 0L)
    }

    "not extend slices past the max expiration date" in {
      // 10 year retention, about 2 months before the max date is reached
      val s = slices("3650 days")
      val before = maxDate * 1000 - 3650 * day - 60 * day
      val expires = before + 3650 * day
      s.slice(expires, before) must beGreaterThanOrEqualTo(expires / 1000)
      s.slice(expires, before) must beLessThan(maxDate)
      // features past the max date are not affected
      s.slice(maxDate * 1000 + day, before + 61 * day) must beGreaterThan(maxDate)
    }

    "calculate slices from features" in {
      val attribute = slices("dtg(30 days)")
      def feature(date: Date) = ScalaSimpleFeature.create(sft("dtg(30 days)"), "0", "name0", date, "POINT(45 55)")
      attribute.slice(feature(new Date(now)), now) must beSome(attribute.slice(now + 30 * day, now))
      // features that have already expired, or that don't have a date, aren't written
      attribute.slice(feature(new Date(now - 30 * day)), now) must beNone
      attribute.slice(feature(null), now) must beNone

      val ingest = slices("30 days")
      ingest.slice(feature(null), now) must beSome(ingest.slice(now / 1000 * 1000 + 30 * day, now))
      val current = System.currentTimeMillis()
      ingest.slice(feature(null)).map(_ * 1000) must beSome(beBetween(current + 30 * day - 1000, current + 32 * day))
    }

    "use the same slice for features that are written and read" in {
      // features that expire at midnight, which is the end of a slice
      val midnight = (now / day + 10) * day
      val noon = midnight - day / 2

      // reads a feature with a time-to-live
      def read(expiration: String, date: Long, time: Long, ttl: Int): SimpleFeature = {
        val row = Proxy.newProxyInstance(classOf[Row].getClassLoader, Array(classOf[Row]), new InvocationHandler() {
          override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
            case "isNull" => java.lang.Boolean.FALSE
            case "getInt" => Int.box(ttl)
            case m => throw new UnsupportedOperationException(m)
          }
        }).asInstanceOf[Row]
        new ExpirationToFeatures(_ => ScalaSimpleFeature.create(sft(expiration), "0", "name0", new Date(date), "POINT(45 55)"))
            .apply(TimedRow(row, time))
      }

      // the time-to-live is in whole seconds, so the fraction of the current second doesn't matter
      foreach(Seq(0L, 1L, 250L, 999L)) { millis =>
        val feature = read("30 days", now, noon + millis, 43200)
        CassandraIndexAdapter.expires(feature) must beSome(midnight)
        slices("30 days").stored(feature, noon + millis) must beSome(midnight / 1000)
      }

      // for attribute-based expiration, the result doesn't depend on when the feature was written or read
      val attribute = slices("dtg(30 days)")
      foreach(Seq(-10, -1, 0, 1, 10)) { drift =>
        val feature = read("dtg(30 days)", midnight - 30 * day, noon, 43200 + drift)
        attribute.stored(feature, noon) must beSome(midnight / 1000)
        attribute.stored(feature, noon) mustEqual attribute.slice(feature, noon)
      }
      // but if the expiration was changed, the stored value is used
      val changed = read("dtg(30 days)", midnight - 20 * day, noon, 43200)
      attribute.slice(changed, noon) must beSome(midnight / 1000 + 10 * 86400)
      attribute.stored(changed, noon) must beSome(midnight / 1000)
      // features that never expire
      attribute.stored(ScalaSimpleFeature.create(sft("dtg(30 days)"), "0", "name0", new Date(now), "POINT(45 55)")) must beNone
    }

    "encode slices in stat keys" in {
      val end = now / 1000 + 86400
      val key = s"stats-count${CassandraStatsSlices.suffix(end)}"
      key mustEqual "stats-count:001798086400"
      CassandraStatsSlices.split(key) mustEqual (("stats-count", Some(end)))
      foreach(Seq("stats-count", "stats-freq-name-2505", "stats-bounds-a#b", "stats-bounds-a#001798086400")) { k =>
        CassandraStatsSlices.split(k) mustEqual ((k, None))
        CassandraStatsSlices.timeToLive(k, now) must beNone
      }

      // the time-to-live only depends on the key, so that it doesn't change when a row is written again
      CassandraStatsSlices.timeToLive(key, now) must beSome(86400)
      CassandraStatsSlices.timeToLive(key, now + 1000 * 1000) must beSome(85400)
      CassandraStatsSlices.timeToLive(key, now + 2 * day) must beSome(beLessThanOrEqualTo(0))
      CassandraStatsSlices.timeToLive(s"stats-count${CassandraStatsSlices.suffix((now + 30 * year) / 1000)}", now) must
          beSome(CassandraIndexAdapter.MaxTimeToLive)
    }

    "encode slices independently of the default locale" in {
      val end = now / 1000 + 86400
      val default = Locale.getDefault(Locale.Category.FORMAT)
      val key = try {
        Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ar-EG-u-nu-arab"))
        "%d".format(1) mustNotEqual "1" // verify that the locale uses other digits
        s"stats-count${CassandraStatsSlices.suffix(end)}"
      } finally {
        Locale.setDefault(Locale.Category.FORMAT, default)
      }
      key mustEqual "stats-count:001798086400"
      CassandraStatsSlices.split(key) mustEqual (("stats-count", Some(end)))
      CassandraStatsSlices.timeToLive(key, now) must beSome(86400)
      val (from, to) = CassandraStatsSlices.range("stats-count", now)
      (key >= from && key < to) must beTrue
    }

    "select the live slices of a stat" in {
      val (start, end) = CassandraStatsSlices.range("stats-freq-name", now)
      def selected(key: String): Boolean = key >= start && key < end
      selected(s"stats-freq-name${CassandraStatsSlices.suffix(now / 1000 + 1)}") must beTrue
      selected(s"stats-freq-name${CassandraStatsSlices.suffix(maxDate * 2)}") must beTrue
      // expired slices
      selected(s"stats-freq-name${CassandraStatsSlices.suffix(now / 1000 - 1)}") must beFalse
      // other stats, including the frequencies of the same attribute by time period
      foreach(Seq("stats-freq-name", "stats-freq-name-2505", "stats-freq-name2", "stats-freq-names", "stats-freq-name#1")) { k =>
        selected(k) must beFalse
        selected(k + CassandraStatsSlices.suffix(now / 1000 + 1)) mustEqual (k == "stats-freq-name")
      }
    }
  }
}
