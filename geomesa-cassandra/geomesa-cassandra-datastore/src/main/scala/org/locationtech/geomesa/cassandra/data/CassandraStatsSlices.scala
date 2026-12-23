/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.locationtech.geomesa.index.metadata.TableBasedMetadata
import org.locationtech.geomesa.utils.conf.FeatureExpiration
import org.locationtech.geomesa.utils.conf.FeatureExpiration.{FeatureTimeExpiration, IngestTimeExpiration}

import java.util.Locale
import scala.concurrent.duration.Duration

/**
 * Assigns features that expire to time slices, so that their stats can be stored in rows that expire along with them.
 *
 * Slices are based on the time that a feature expires, and are identified by their end, so a slice expires at or after
 * the features in it (apart from any rounding or clock differences). The slice of a feature may depend on the current
 * time, which only affects how precisely its stats expire: any slice that ends after the feature expires is valid, and
 * slices of different lengths can be combined. This also means that existing slices are still correct if the expiration
 * of the schema is changed, as existing features keep the time-to-live that they were written with.
 *
 * @param expiration feature expiration
 * @param retention time-to-live of the features
 * @param minLength minimum slice length, in seconds
 */
class CassandraStatsSlices private [data] (expiration: FeatureExpiration, retention: Duration, minLength: Long) {

  import CassandraStatsSlices._

  private val retentionSeconds = ceilDiv(retention.toMillis, 1000)

  // length of the slices for features that expire within the configured retention
  private val length = math.max(minLength, ceilDiv(retentionSeconds, SliceCount))

  /**
   * Gets the slice for a feature that is being written
   *
   * @param feature feature
   * @param now current time, in millis since the java epoch
   * @return end of the slice, in seconds since the java epoch, or None if the feature has already expired, in which
   *         case it isn't written
   */
  def slice(feature: SimpleFeature, now: Long = System.currentTimeMillis()): Option[Long] = {
    val expires = expiration match {
      // calculate this in whole seconds, the same as cassandra does for the default time-to-live of a table
      case _: IngestTimeExpiration => (now / 1000 + retentionSeconds) * 1000
      case e => e.expires(feature)
    }
    if (expires <= now) { None } else { Some(slice(expires, now)) }
  }

  /**
   * Gets the slice for a feature that was read from Cassandra, based on the time-to-live that is stored with it. The
   * feature must have been queried with the `IncludeExpiration` hint
   *
   * @param feature feature
   * @param now current time, in millis since the java epoch
   * @return end of the slice, in seconds since the java epoch, or None if the feature never expires
   */
  def stored(feature: SimpleFeature, now: Long = System.currentTimeMillis()): Option[Long] = {
    CassandraIndexAdapter.expires(feature).map { stored =>
      val expires = expiration match {
        // the stored value may be off by a few seconds, which matters if features expire right at the end of a slice,
        // e.g. for dates without a time. if it's close to the current expiration, then use the exact value instead
        case e: FeatureTimeExpiration =>
          val exact = e.expires(feature)
          if (math.abs(exact - stored) <= ClockMargin * 1000) { exact } else { stored }
        case _ => stored
      }
      slice(expires, now)
    }
  }

  /**
   * Gets the slice for an expiration time
   *
   * @param expires expiration time, in millis since the java epoch
   * @param now current time, in millis since the java epoch
   * @return end of the slice, in seconds since the java epoch
   */
  def slice(expires: Long, now: Long): Long = {
    // features are never kept longer than the max time-to-live
    val seconds = ceilDiv(math.min(expires, now + CassandraIndexAdapter.MaxTimeToLive * 1000L), 1000)
    val remaining = seconds - now / 1000
    // use longer slices for features that expire later than the configured retention, e.g. if the date attribute is in
    // the future, so that the number of slices is bounded. the extra slice allows for rounding
    var length = this.length
    while (remaining > length * (SliceCount + 1)) {
      length *= 2
    }
    val end = ceilDiv(seconds, length) * length
    // don't let a slice extend past the max expiration date if its features don't
    if (seconds <= MaxExpirationDate && end > MaxExpirationDate) { MaxExpirationDate } else { end }
  }
}

object CassandraStatsSlices {

  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  // number of slices to divide the retention into
  private val SliceCount = 30

  // margin for differences between the client and server clocks, in seconds
  private val ClockMargin = 60L

  // cassandra versions before 5.0 can't store expiration dates after 2038-01-19, see CASSANDRA-14227
  private val MaxExpirationDate = Int.MaxValue - ClockMargin

  // separates a stat key from the end of its slice. stat keys contain attribute names, so this has to be a character
  // that isn't allowed in them - see `SimpleFeatureSpecParser`
  private val Separator = ':'

  // zero-padded so that slices are sorted by time
  private val SliceKey = s"^(.*)$Separator([0-9]{12})$$".r

  /**
   * Gets the slices for a schema, if its features expire
   *
   * @param sft simple feature type
   * @return
   */
  def apply(sft: SimpleFeatureType): Option[CassandraStatsSlices] = {
    // stats are read through the metadata cache, so shorter slices wouldn't make them more precise
    val minLength = math.max(1L, ceilDiv(TableBasedMetadata.Expiry.toDuration.get.toMillis, 1000))
    sft.getFeatureExpiration.collect {
      case e: IngestTimeExpiration  => new CassandraStatsSlices(e, e.ttl, minLength)
      case e: FeatureTimeExpiration => new CassandraStatsSlices(e, e.ttl, minLength)
    }
  }

  /**
   * Gets the suffix for the stat keys in a slice
   *
   * @param slice end of the slice, in seconds since the java epoch
   * @return
   */
  def suffix(slice: Long): String =
    s"$Separator${"%012d".formatLocal(Locale.ROOT, slice)}" // note: the default locale may not use ascii digits

  /**
   * Splits a stat key into the key without a slice, and the slice
   *
   * @param key stat key
   * @return key without a slice, and the end of the slice in seconds since the java epoch, if the key has a slice
   */
  def split(key: String): (String, Option[Long]) = key match {
    case SliceKey(k, slice) => (k, Some(slice.toLong))
    case _ => (key, None)
  }

  /**
   * Gets the time-to-live for a row. It only depends on the key, so that a row always expires at the end of its slice
   * no matter how often it's written
   *
   * @param key stat key
   * @param now current time, in millis since the java epoch
   * @return time-to-live in seconds, which is not positive if the slice has already expired, or None if the key
   *         doesn't have a slice, i.e. never expires
   */
  def timeToLive(key: String, now: Long = System.currentTimeMillis()): Option[Int] =
    split(key)._2.map(end => math.min(ceilDiv(end * 1000 - now, 1000), CassandraIndexAdapter.MaxTimeToLive).toInt)

  /**
   * Gets the range of keys that covers the slices of a stat that haven't expired. The slices that have expired are
   * excluded so that they don't have to be read, as cassandra keeps them as tombstones for some time
   *
   * @param key stat key, without a slice
   * @param now current time, in millis since the java epoch
   * @return lower bound (inclusive), upper bound (exclusive)
   */
  def range(key: String, now: Long = System.currentTimeMillis()): (String, String) =
    (key + suffix(now / 1000), s"$key${(Separator + 1).toChar}")

  // note: only valid for positive divisors, and rounds towards positive infinity
  private def ceilDiv(value: Long, divisor: Long): Long = -Math.floorDiv(-value, divisor)
}
