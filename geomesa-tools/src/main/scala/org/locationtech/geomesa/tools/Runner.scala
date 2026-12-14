/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.tools

import com.beust.jcommander.{JCommander, ParameterException}
import com.typesafe.scalalogging.LazyLogging
import org.locationtech.geomesa.tools.Command.CommandException
import org.locationtech.geomesa.tools.Runner.CommandResult
import org.locationtech.geomesa.tools.`export`.{ConvertCommand, GenerateAvroSchemaCommand}
import org.locationtech.geomesa.tools.help.{ClasspathCommand, HelpCommand, ScalaConsoleCommand}
import org.locationtech.geomesa.tools.status.{AutoCompleteCommand, ConfigureCommand, EnvironmentCommand, VersionCommand}
import org.locationtech.geomesa.tools.utils.GeoMesaIStringConverterFactory

import java.util.Locale
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

trait Runner extends LazyLogging {

  def name: String

  /**
   * A list of environment variables used to load the classpath, used for error messages after
   * ClassNotFoundExceptions
   *
   * @return
   */
  protected def classpathEnvironments: Seq[String] = Seq.empty

  /**
   * Main command line invocation
   *
   * @param args command line args
   */
  // noinspection ScalaUnusedSymbol
  def main(args: Array[String]): Unit = {
    val result = try { parseCommand(args).execute(); CommandResult(0) } catch {
      case e @ (_: ClassNotFoundException | _: NoClassDefFoundError) =>
        // log the underling exception to the log file, but don't show to the user
        val msg = s"Warning: Missing dependency for command execution: ${e.getMessage}"
        logger.error(msg, e)
        CommandResult(1, Seq(Left(msg)) ++ getEnvironmentErrors.map(Left.apply[String, Throwable]))
      case e: ParameterException =>
        logger.error("Error executing command:", e)
        CommandResult(1, failureMessages(e))
      case e: CommandException =>
        logger.error("Error executing command:", e)
        CommandResult(e.code, failureMessages(e))
      case NonFatal(e) =>
        logger.error("Error executing command:", e)
        CommandResult(1, Seq(Right(e)))
    }

    result.errors.foreach {
      case Left(msg) => Command.user.error(msg)
      case Right(e)  => Command.user.error(e.getMessage, e)
    }

    sys.exit(result.code)
  }

  private def failureMessages(e: Throwable, indent: String = "", prefix: String = ""): Seq[Left[String, Throwable]] = {
    val messages = ArrayBuffer.empty[Left[String, Throwable]]
    val message = if (indent == "") { e.getMessage } else { s"$indent$prefix${e.toString}" }
    messages += Left(message)
    if (e.getCause != null) {
      messages ++= failureMessages(e.getCause, indent + "  ", "Caused by: ")
    }
    e.getSuppressed.foreach { e =>
      messages ++= failureMessages(e, indent + "  ", "Suppressed: ")
    }
    messages.toSeq
  }

  def parseCommand(args: Array[String]): Command = {
    val jc =
      JCommander.newBuilder()
          .programName(name)
          .addConverterFactory(new GeoMesaIStringConverterFactory)
          .build()

    val commands = this.commands ++ Seq(new HelpCommand(this, jc), new AutoCompleteCommand(this, jc))
    commands.foreach { command =>
      jc.addCommand(command.name, command.params)
      command.subCommands.foreach(sub => jc.getCommands.get(command.name).addCommand(sub.name, sub.params))
    }

    def logAndThrowError(e: ParameterException): Unit = {
      Command.user.error(s"Error parsing arguments: ${e.getMessage}")
      Command.user.info(usage(jc, jc.getParsedCommand))
      throw e
    }

    try { jc.parse(args: _*) } catch {
      case e: ParameterException => logAndThrowError(e)
    }

    val parsed = commands.find(_.name == jc.getParsedCommand).getOrElse(new DefaultCommand(jc))
    resolveEnvironment(parsed)
    val command = if (parsed.subCommands.isEmpty) { parsed } else {
      lazy val available =
        s"Use '${parsed.name} <sub-command>', where sub-command is one of: " +
            parsed.subCommands.map(_.name).mkString(", ")
      val sub = Option(jc.getCommands.get(parsed.name).getParsedCommand).getOrElse {
        throw new ParameterException(s"No sub-command specified. $available")
      }
      parsed.subCommands.find(_.name == sub).getOrElse {
        throw new ParameterException(s"Sub-command '$sub' not found. $available")
      }
    }
    command.validate().foreach(logAndThrowError)
    command
  }

  def usage(jc: JCommander): String = {
    val out = new StringBuilder()
    out.append(s"Usage: $name [command] [command options]\n")
    val commands = jc.getCommands.asScala.keys.toSeq.sorted
    out.append("  Commands:\n")
    val maxLen = commands.map(_.length).max + 4
    commands.foreach { name =>
      val spaces = " " * (maxLen - name.length)
      out.append(s"    $name$spaces${jc.getUsageFormatter.getCommandDescription(name)}\n")
    }
    out.toString()
  }

  def usage(jc: JCommander, name: String): String = {
    Option(name).flatMap(n => Option(jc.getCommands.get(n))) match {
      case None => usage(jc)
      case Some(command) =>
        val out = new java.lang.StringBuilder()
        command.getUsageFormatter.usage(out)
        out.toString
    }
  }

  /**
   * Commands available to this runner. The default impl handles common commands
   * and placeholders for script functions
   *
   * @return
   */
  protected def commands: Seq[Command] = {
    Seq(
      new ConvertCommand,
      new ConfigureCommand,
      new ClasspathCommand,
      new EnvironmentCommand,
      new GenerateAvroSchemaCommand,
      new ScalaConsoleCommand,
      new VersionCommand
    )
  }

  protected def resolveEnvironment(command: Command): Unit = {}

  private def getEnvironmentErrors: Option[String] = {
    val env = classpathEnvironments
    if (env.forall(sys.env.contains)) { None } else {
      val envMsg = if (env.size == 1) { "is not set as an environment variable" } else { "are not set as environment variables" }
      val types = env.map(e => e.take(1) ++ e.drop(1).toLowerCase(Locale.US).replace("_home", "")).mkString(" and ")
      val msg =
        s"\nWarning: ${env.mkString(" and/or ")} $envMsg." +
            s"\nGeoMesa tools will not run without the appropriate $types JARs in the tools classpath." +
            s"\nPlease ensure that those JARs are present in the classpath by running '$name classpath'." +
            "\nTo take corrective action, copy the necessary JAR files in the GeoMesa tools lib directory " +
            "using the provided 'install-dependencies.sh' and 'install-*-support.sh' scripts."
      Some(msg)
    }
  }

  private class DefaultCommand(jc: JCommander) extends Command {
    override def execute(): Unit = Command.user.info(usage(jc))
    override val name: String = ""
    override val params: Any = null
  }
}

object Runner {

  /**
   * Result of executing a command
   *
   * @param code exit code
   * @param errors error messages or exceptions with full stack traces
   */
  case class CommandResult(code: Int, errors: Seq[Either[String, Throwable]] = Seq.empty)
}
