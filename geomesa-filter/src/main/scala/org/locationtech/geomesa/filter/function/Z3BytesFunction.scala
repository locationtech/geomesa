/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.filter.function

import org.geotools.api.filter.expression.{Expression, Literal}
import org.geotools.filter.FunctionExpressionImpl
import org.geotools.filter.capability.FunctionNameImpl
import org.geotools.filter.capability.FunctionNameImpl.parameter
import org.locationtech.geomesa.curve.TimePeriod.TimePeriod
import org.locationtech.geomesa.curve.{BinnedTime, TimePeriod, XZ3SFC, Z3SFC}
import org.locationtech.jts.geom.Point

import java.util.Date

/**
 * Function to calculate a Z3 value, encoded as 10 bytes consisting of the time bin followed by the z-value within
 * that bin. The values sort lexicographically (as unsigned bytes) across time bins.
 *
 * The time period used for the bins can be specified as an optional third argument, one of 'day', 'week', 'month'
 * or 'year'. If not specified, the period is 'day'.
 */
class Z3BytesFunction extends FunctionExpressionImpl(Z3BytesFunction.FunctionName) {

  // note: the period is generally a literal (or omitted), in which case it's only evaluated once
  private lazy val binning = Z3BytesFunction.binning(getParameters)

  override def evaluate(o: AnyRef): AnyRef = {
    val geom = getExpression(0).evaluate(o, classOf[Point])
    if (geom == null || geom.isEmpty) {
      return null
    }
    val date = getExpression(1).evaluate(o, classOf[Date])
    if (date == null) {
      return null
    }
    binning(o).z3(geom, date)
  }
}

object Z3BytesFunction {

  val FunctionName =
    new FunctionNameImpl(
      "z3_bytes",
      classOf[Array[Byte]],
      parameter("geom", classOf[Point]),
      parameter("date", classOf[Date]),
      parameter("period", classOf[String], 0, 1))

  val DefaultPeriod: TimePeriod = TimePeriod.Day

  private val binnings: Map[TimePeriod, Binning] = TimePeriod.values.toSeq.map(p => p -> new Binning(p)).toMap

  /**
   * Gets the binning for a function, based on the optional time period argument
   *
   * @param parameters function parameters - the period is the third parameter, if present
   * @return function to get the binning to use for an input object
   */
  private[function] def binning(parameters: java.util.List[Expression]): AnyRef => Binning = {
    if (parameters.size() < 3) {
      val default = binnings(DefaultPeriod)
      _ => default
    } else {
      parameters.get(2) match {
        case literal: Literal =>
          val constant = binning(literal.evaluate(null, classOf[String]))
          _ => constant

        case expression =>
          o => binning(expression.evaluate(o, classOf[String]))
      }
    }
  }

  private def binning(period: String): Binning = {
    if (period == null) { binnings(DefaultPeriod) } else {
      val value = TimePeriod.values.find(_.toString.equalsIgnoreCase(period)).getOrElse {
        throw new IllegalArgumentException(
          s"Invalid time period '$period' - valid values are: ${TimePeriod.values.mkString(", ")}")
      }
      binnings(value)
    }
  }

  // big-endian, so that the unsigned bytes sort by bin and then by z-value
  private[function] def bytes(bin: Short, z: Long): Array[Byte] = {
    val bytes = Array.ofDim[Byte](10)
    bytes(0) = (bin >> 8).toByte
    bytes(1) = bin.toByte
    var i = 0
    while (i < 8) {
      bytes(i + 2) = (z >> (56 - 8 * i)).toByte
      i += 1
    }
    bytes
  }

  /**
   * Encodes values for a time period
   *
   * @param period time period
   */
  private[function] class Binning(period: TimePeriod) {

    private val toBinnedTime = BinnedTime.timeToBinnedTime(period)
    private val maxTime = BinnedTime.maxDate(period).toInstant.toEpochMilli - 1
    private val z3Sfc = Z3SFC(period)
    private lazy val xz3Sfc = XZ3SFC(12, period)

    def z3(point: Point, date: Date): Array[Byte] = {
      val time = toBinnedTime(clamp(date.getTime))
      bytes(time.bin, z3Sfc.index(point.getX, point.getY, time.offset, lenient = true))
    }

    def xz3(geom: org.locationtech.jts.geom.Geometry, date: Date): Array[Byte] = {
      val env = geom.getEnvelopeInternal
      if (env.isNull) { null } else {
        val time = toBinnedTime(clamp(date.getTime))
        val t = time.offset.toDouble
        bytes(time.bin, xz3Sfc.index(env.getMinX, env.getMinY, t, env.getMaxX, env.getMaxY, t, lenient = true))
      }
    }

    // dates outside the indexable range are clamped, so that we can still sort on them
    private def clamp(time: Long): Long = math.max(0L, math.min(time, maxTime))
  }
}
