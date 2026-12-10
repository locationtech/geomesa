/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.geotools.tools.data

import com.typesafe.scalalogging.LazyLogging
import org.geotools.api.data._
import org.locationtech.geomesa.gt.partition.postgis.dialect.procedures.DropAgedOffPartitions
import org.locationtech.geomesa.gt.partition.postgis.dialect.{SqlVersioned, TypeInfo}
import org.locationtech.geomesa.gt.partition.postgis.{PartitionedPostgisDataStore, PartitionedPostgisDataStoreParams}
import org.locationtech.geomesa.tools.Command.CommandException
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.io.WithClose
import org.specs2.mutable.SpecificationWithJUnit
import org.specs2.specification.BeforeAfterAll
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.output.Slf4jLogConsumer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

class PostgisUpgradeSchemaCommandTest extends SpecificationWithJUnit with BeforeAfterAll with LazyLogging {

  import scala.collection.JavaConverters._

  val sft = SimpleFeatureTypes.createType("upgrade", "name:String,dtg:Date,*geom:Point:srid=4326")

  val schema = "public"

  lazy val dsParams = Map(
    "dbtype" -> PartitionedPostgisDataStoreParams.DbType.sample.toString,
    "host" -> host,
    "port" -> port,
    "database" -> "postgres",
    "user" -> "postgres",
    "passwd" -> "postgres",
  )

  var container: GenericContainer[_] = _

  lazy val host = Option(container).map(_.getHost).getOrElse("localhost")
  lazy val port = Option(container).map(_.getFirstMappedPort).getOrElse(5432).toString

  override def beforeAll(): Unit = {
    val image =
      DockerImageName.parse("ghcr.io/geomesa/postgis-cron")
          .withTag(sys.props.getOrElse("postgis.docker.tag", "15-3.4"))
    container = new GenericContainer(image)
    container.addEnv("POSTGRES_HOST_AUTH_METHOD", "trust")
    container.addExposedPort(5432)
    // the database is restarted after it's initialized, so the port being available doesn't mean that it's ready
    container.waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2))
    container.start()
    container.followOutput(new Slf4jLogConsumer(logger.underlying))
  }

  override def afterAll(): Unit = {
    if (container != null) {
      container.stop()
    }
  }

  "PostgisUpgradeSchemaCommand" should {
    "check and upgrade the version of a schema" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava)) { case ds: PartitionedPostgisDataStore =>
        ds must not(beNull)
        ds.createSchema(sft)
        try {
          val typeInfo = TypeInfo(this.schema, sft)
          val proc = DropAgedOffPartitions.name(typeInfo)
          val current = DropAgedOffPartitions.version
          def isCurrent: Boolean = ds.getFunctionVersions(sft.getTypeName).forall(_.isCurrent)
          def installed: Option[Int] = ds.getFunctionVersions(sft.getTypeName).find(_.name == proc.raw).flatMap(_.installed)
          isCurrent must beTrue
          installed must beSome(current)

          // the body of a procedure, to verify whether or not things were re-created
          def getProcedure: String = {
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              WithClose(cx.prepareStatement(s"SELECT prosrc FROM pg_proc WHERE proname = ${proc.asLiteral};")) { st =>
                WithClose(st.executeQuery()) { rs =>
                  rs.next() must beTrue
                  rs.getString(1)
                }
              }
            }
          }
          val procedure = getProcedure

          // re-create the procedure with a different body and version
          def setVersion(version: Int): Unit = {
            WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
              val replace =
                s"""CREATE OR REPLACE PROCEDURE ${proc.quoted}(cur_time timestamp without time zone) LANGUAGE plpgsql AS
                   |  $$BODY$$
                   |    ${SqlVersioned.comment(version)}
                   |    BEGIN
                   |      NULL;
                   |    END;
                   |  $$BODY$$;
                   |""".stripMargin
              WithClose(cx.prepareStatement(replace))(_.executeUpdate())
            }
            installed must beSome(version)
            isCurrent must beFalse
          }

          // make the schema look like it was created with an older version
          setVersion(0)
          val modified = getProcedure
          modified must not(beEqualTo(procedure))

          def command(check: Boolean): PostgisUpgradeSchemaCommand = {
            val command = new PostgisUpgradeSchemaCommand() {
              override lazy val connection: Map[String, String] = dsParams
            }
            command.params.featureName = sft.getTypeName
            command.params.check = check
            command
          }

          // checking the version doesn't change anything, and fails with a distinct exit code
          command(check = true).execute() must throwA[CommandException].like { case e: CommandException => e.code mustEqual 2 }
          installed must beSome(0)
          getProcedure mustEqual modified

          // run the upgrade
          command(check = false).execute()
          isCurrent must beTrue
          getProcedure mustEqual procedure

          // check and upgrade a schema that is already up-to-date
          command(check = true).execute()
          command(check = false).execute()
          isCurrent must beTrue
          getProcedure mustEqual procedure

          // a procedure that has been dropped is re-created
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            WithClose(cx.prepareStatement(s"DROP PROCEDURE ${proc.quoted};"))(_.executeUpdate())
          }
          ds.getFunctionVersions(sft.getTypeName).find(_.name == proc.raw).map(_.exists) must beSome(false)
          command(check = true).execute() must throwA[CommandException].like { case e: CommandException => e.code mustEqual 2 }
          command(check = false).execute()
          isCurrent must beTrue
          getProcedure mustEqual procedure

          // a schema that was upgraded by a newer version is not reverted, and doesn't have anything to upgrade
          setVersion(current + 1)
          val newer = getProcedure
          command(check = true).execute()
          command(check = false).execute()
          installed must beSome(current + 1)
          getProcedure mustEqual newer

          // a shared function that was upgraded by a newer version is not reverted by creating another schema
          // note: we have our own database, so this doesn't affect any other tests
          val shared = "truncate_to_partition"
          def sharedVersion: Option[Int] = ds.getFunctionVersions(sft.getTypeName).find(_.name == shared).flatMap(_.installed)
          val sharedCurrent = sharedVersion
          sharedCurrent must beSome
          WithClose(ds.getConnection(Transaction.AUTO_COMMIT)) { cx =>
            val definition = WithClose(cx.prepareStatement(s"SELECT pg_get_functiondef(oid) FROM pg_proc WHERE proname = '$shared';")) { st =>
              WithClose(st.executeQuery()) { rs =>
                rs.next() must beTrue
                rs.getString(1)
              }
            }
            val comment = SqlVersioned.comment(sharedCurrent.get)
            definition must contain(comment)
            WithClose(cx.createStatement())(_.execute(definition.replace(comment, SqlVersioned.comment(sharedCurrent.get + 1))))
          }
          sharedVersion must beSome(sharedCurrent.get + 1)
          val other = SimpleFeatureTypes.createType("upgrade-other", "name:String,dtg:Date,*geom:Point:srid=4326")
          ds.createSchema(other)
          try {
            sharedVersion must beSome(sharedCurrent.get + 1)
            ds.getFunctionVersions(other.getTypeName).filter(_.isNewer).map(_.name) mustEqual Seq(shared)
          } finally {
            ds.removeSchema(other.getTypeName)
          }
          command(check = false).execute()
          sharedVersion must beSome(sharedCurrent.get + 1)
        } finally {
          ds.removeSchema(sft.getTypeName)
        }
      }
    }
  }
}
