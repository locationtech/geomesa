/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.cassandra.data

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{BoundStatement, SimpleStatement, Statement}

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}

/**
 * Wraps a session so that tests can inspect, delay or fail statements before they are sent
 *
 * @param delegate session to wrap - it is not closed by this class
 */
class InterceptingSession(delegate: CqlSession) {

  @volatile
  private var interceptor: Statement[_] => Unit = InterceptingSession.NoOp

  val session: CqlSession =
    Proxy.newProxyInstance(classOf[CqlSession].getClassLoader, Array(classOf[CqlSession]), new Handler())
        .asInstanceOf[CqlSession]

  /**
   * Sets a function that is invoked with each statement before it is executed. The function may throw an exception
   * to fail the statement without sending it, or block to delay it
   *
   * @param f interceptor
   */
  def intercept(f: Statement[_] => Unit): Unit = interceptor = f

  /**
   * Removes any interceptor
   */
  def reset(): Unit = interceptor = InterceptingSession.NoOp

  private class Handler extends InvocationHandler {
    override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
      if ((method.getName == "execute" || method.getName == "executeAsync") && args != null && args.nonEmpty) {
        args.head match {
          case s: Statement[_] => interceptor(s)
          case _ => // no-op
        }
      }
      try {
        if (args == null) { method.invoke(delegate) } else { method.invoke(delegate, args: _*) }
      } catch {
        case e: InvocationTargetException => throw e.getCause
      }
    }
  }
}

object InterceptingSession {

  import scala.collection.JavaConverters._

  private val NoOp: Statement[_] => Unit = _ => ()

  /**
   * Gets the CQL of a statement
   *
   * @param statement statement
   * @return
   */
  def query(statement: Statement[_]): String = statement match {
    case s: SimpleStatement => s.getQuery
    case s: BoundStatement  => s.getPreparedStatement.getQuery
    case _ => ""
  }

  /**
   * Gets the positional values bound to a simple statement
   *
   * @param statement statement
   * @return
   */
  def values(statement: Statement[_]): Seq[AnyRef] = statement match {
    case s: SimpleStatement => s.getPositionalValues.asScala.toSeq
    case _ => Seq.empty
  }
}
