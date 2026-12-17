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
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CompletableFuture, CompletionStage, CountDownLatch, TimeUnit}

/**
 * Wraps a session so that tests can inspect, delay or fail statements before they are sent
 *
 * @param delegate session to wrap - it is not closed by this class
 */
class InterceptingSession(delegate: CqlSession) {

  @volatile
  private var interceptor: Statement[_] => Unit = InterceptingSession.NoOp

  @volatile
  private var delay: Statement[_] => Option[CountDownLatch] = InterceptingSession.NoDelay

  private val inFlight = new AtomicInteger(0)
  private val peak = new AtomicInteger(0)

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
   * Sets a function that can delay asynchronous statements: if it returns a latch, the statement is sent once the
   * latch is released, without blocking the caller
   *
   * @param f delay function
   */
  def delayAsync(f: Statement[_] => Option[CountDownLatch]): Unit = delay = f

  /**
   * Removes any interceptor or delay, and resets the peak number of asynchronous requests in flight
   */
  def reset(): Unit = {
    interceptor = InterceptingSession.NoOp
    delay = InterceptingSession.NoDelay
    peak.set(0)
  }

  /**
   * The peak number of asynchronous requests in flight since the last reset
   *
   * @return
   */
  def peakInFlight: Int = peak.get

  private class Handler extends InvocationHandler {
    override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
      if ((method.getName == "execute" || method.getName == "executeAsync") && args != null && args.nonEmpty) {
        args.head match {
          case s: Statement[_] => interceptor(s)
          case _ => // no-op
        }
      }
      if (method.getName == "executeAsync" && args != null && args.length == 1 && args.head.isInstanceOf[Statement[_]]) {
        val statement = args.head.asInstanceOf[Statement[_]]
        val current = inFlight.incrementAndGet()
        peak.accumulateAndGet(current, (a, b) => Math.max(a, b))
        val result = delay(statement) match {
          case None =>
            try { invoke(method, args).asInstanceOf[CompletionStage[AnyRef]] } catch {
              case e: Throwable => inFlight.decrementAndGet(); throw e
            }
          case Some(latch) =>
            val delayed = new CompletableFuture[AnyRef]()
            new Thread(() => {
              latch.await(60, TimeUnit.SECONDS)
              invoke(method, args).asInstanceOf[CompletionStage[AnyRef]].whenComplete { (r, e) =>
                if (e == null) { delayed.complete(r) } else { delayed.completeExceptionally(e) }
              }
            }).start()
            delayed
        }
        // return the dependent stage, so that the request is no longer counted once the caller sees it complete
        result.whenComplete((_, _) => inFlight.decrementAndGet())
      } else {
        invoke(method, args)
      }
    }

    private def invoke(method: Method, args: Array[AnyRef]): AnyRef = {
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

  private val NoDelay: Statement[_] => Option[CountDownLatch] = _ => None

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
