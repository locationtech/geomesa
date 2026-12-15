/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.filter.function

import org.geotools.filter.FunctionExpressionImpl
import org.geotools.filter.capability.FunctionNameImpl
import org.geotools.filter.capability.FunctionNameImpl.parameter
import org.locationtech.jts.geom.Geometry

import java.util.Date

/**
 * Function to calculate an XZ3 value, encoded as 10 bytes consisting of the time bin followed by the xz-value
 * within that bin. The values sort lexicographically (as unsigned bytes) across time bins.
 *
 * The time period used for the bins can be specified as an optional third argument, one of 'day', 'week', 'month'
 * or 'year'. If not specified, the period is 'day'.
 */
class XZ3BytesFunction extends FunctionExpressionImpl(XZ3BytesFunction.FunctionName) {

  // note: the period is generally a literal (or omitted), in which case it's only evaluated once
  private lazy val binning = Z3BytesFunction.binning(getParameters)

  override def evaluate(o: AnyRef): AnyRef = {
    val geom = getExpression(0).evaluate(o, classOf[Geometry])
    if (geom == null) {
      return null
    }
    val date = getExpression(1).evaluate(o, classOf[Date])
    if (date == null) {
      return null
    }
    binning(o).xz3(geom, date)
  }
}

object XZ3BytesFunction {

  val FunctionName =
    new FunctionNameImpl(
      "xz3_bytes",
      classOf[Array[Byte]],
      parameter("geom", classOf[Geometry]),
      parameter("date", classOf[Date]),
      parameter("period", classOf[String], 0, 1))
}
