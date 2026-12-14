/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis

import com.typesafe.scalalogging.StrictLogging
import org.geotools.api.feature.`type`.{AttributeDescriptor, GeometryDescriptor}
import org.geotools.api.feature.simple.SimpleFeatureType
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeOptions
import org.locationtech.geomesa.utils.index.TemporalIndexCheck
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.jts.geom.Point

import java.io.Closeable
import java.sql.{Connection, PreparedStatement}
import java.util.regex.Pattern
import scala.util.Try
import scala.util.control.NonFatal

package object dialect {

  private val DoubleQuote = "\""
  private val NamePattern = Pattern.compile(DoubleQuote, Pattern.LITERAL)

  private val SingleQuote = "'"
  private val LiteralPattern = Pattern.compile(SingleQuote, Pattern.LITERAL)

  private[dialect] val WriteAheadTableSuffix            = SqlLiteral("_wa")
  private[dialect] val PartitionedWriteAheadTableSuffix = SqlLiteral("_wa_partition")
  private[dialect] val PartitionedTableSuffix           = SqlLiteral("_partition")
  private[dialect] val SpillTableSuffix                 = SqlLiteral("_spill")
  private[dialect] val AnalyzeTableSuffix               = SqlLiteral("_analyze_queue")
  private[dialect] val SortTableSuffix                  = SqlLiteral("_sort_queue")
  private[dialect] val WriteAheadMigrationsTableSuffix  = SqlLiteral("_wa_migrations")
  private[dialect] val WriteAheadRetirementsTableSuffix = SqlLiteral("_wa_retirements")
  private[dialect] val AgeOffQueueTableSuffix           = SqlLiteral("_age_off_queue")

  /**
   * Escape a sql identifier
   *
   * @param name name
   * @return
   */
  def escape(name: String): String = quoteAndReplace(name, NamePattern, DoubleQuote)

  /**
   * Escape a sql identifier, creating the identifier based on different parts, concatenated
   * together with `_`
   *
   * @param name0 first part
   * @param name1 second part
   * @param nameN additional parts
   * @return
   */
  def escape(name0: String, name1: String, nameN: String*): String =
    escape((Seq(name0, name1) ++ nameN).mkString("_"))

  /**
   * Quote a literal string
   *
   * @param string string literal
   * @return
   */
  def literal(string: String): String = quoteAndReplace(string, LiteralPattern, SingleQuote)

  /**
   * Quote a literal string, creating the string based on different parts, concatenated
   * together with `_`
   *
   * @param string0 first value
   * @param string1 seconds value
   * @param stringN additional values
   * @return
   */
  def literal(string0: String, string1: String, stringN: String*): String =
    literal((Seq(string0, string1) ++ stringN).mkString("_"))

  private def quoteAndReplace(string: String, pattern: Pattern, quote: String): String =
    s"$quote${pattern.matcher(string).replaceAll(quote + quote)}$quote"

  /**
   * Wrapper to facilitate jdbc calls.
   *
   * Note: does not do any validation, sql must be sanitized by the caller.
   *
   * @param cx connection
   * @param commit commit (or rollback) on close, if the connection is not in auto-commit mode - otherwise the
   *               caller is responsible for completing the transaction
   */
  class ExecutionContext(val cx: Connection, commit: Boolean = true) extends Closeable with StrictLogging {

    private var created: java.sql.Statement = _
    private var rollback = false

    // note: created on demand, as not all contexts end up using it
    private def statement: java.sql.Statement = {
      if (created == null) {
        created = cx.createStatement()
      }
      created
    }

    /**
     * Execute a sql command
     *
     * @param sql sql string
     */
    def execute(sql: String): Unit = {
      try {
        logger.debug(sql)
        statement.execute(sql)
      } catch {
        case NonFatal(e) => rollback = true; throw e
      }
    }

    /**
     * Execute a statement with variable binding
     *
     * @param sql sql string, with arguments denoted by '?'
     * @param args arguments to the update statement, must match the argument placeholders in the sql string
     */
    def execute(sql: String, args: Seq[Any]): Unit = execute(sql, args, _.execute())

    /**
     * Execute an update statement with variable binding
     *
     * @param sql sql string, with arguments denoted by '?'
     * @param args arguments to the update statement, must match the argument placeholders in the sql string
     */
    def executeUpdate(sql: String, args: Seq[Any]): Unit = execute(sql, args, _.executeUpdate())

    private def execute(sql: String, args: Seq[Any], op: PreparedStatement => Unit): Unit = {
      val ps: PreparedStatement = cx.prepareStatement(sql)
      try {
        var i = 1
        args.foreach { arg =>
          ps.setObject(i, arg)
          i += 1
        }
        logger.debug(s"$sql, ${args.mkString(", ")}")
        op(ps)
      } catch {
        case NonFatal(e) => rollback = true; throw e
      } finally {
        ps.close()
      }
    }

    override def close(): Unit = {
      if (commit && !cx.getAutoCommit) {
        if (rollback) {
          Try(cx.rollback())
        } else {
          cx.commit()
        }
      }
      if (created != null) {
        created.close()
      }
    }
  }

  /**
   * Checks if a table or view exists
   *
   * @param cx connection
   * @param table table
   * @return
   */
  private[dialect] def exists(cx: Connection, table: TableIdentifier): Boolean =
    queryBoolean(cx, s"SELECT to_regclass(${literal(table.qualified)}) IS NOT NULL;")

  /**
   * Checks if a view exists
   *
   * @param cx connection
   * @param view view
   * @return
   */
  private[dialect] def isView(cx: Connection, view: TableIdentifier): Boolean = {
    queryBoolean(cx,
      s"SELECT EXISTS (SELECT FROM pg_class WHERE oid = to_regclass(${literal(view.qualified)}) AND relkind = 'v');")
  }

  private def queryBoolean(cx: Connection, sql: String): Boolean = {
    WithClose(cx.createStatement()) { st =>
      WithClose(st.executeQuery(sql)) { rs =>
        rs.next() && rs.getBoolean(1)
      }
    }
  }

  /**
   * A sql predicate that selects the `NOT NULL` columns of a table from `pg_catalog.pg_attribute`
   *
   * @param regclass a sql expression that evaluates to the `regclass` of the table
   * @param excluding columns to exclude
   * @return
   */
  private[dialect] def notNullColumns(regclass: String, excluding: SqlIdentifier*): String = {
    val exclude = if (excluding.isEmpty) { "" } else { excluding.map(_.asLiteral).mkString(" AND attname NOT IN (", ", ", ")") }
    s"attrelid = $regclass AND attnum > 0 AND NOT attisdropped AND attnotnull$exclude"
  }

  /**
   * Gets a statement that deletes rows from a table, if the table exists
   *
   * @param table table
   * @param where where clause identifying the rows to delete
   * @return
   */
  private[dialect] def deleteIfExists(table: TableIdentifier, where: String): String =
    s"""DO $$$$
       |BEGIN
       |  IF to_regclass(${literal(table.qualified)}) IS NOT NULL THEN
       |    DELETE FROM ${table.qualified} WHERE $where;
       |  END IF;
       |END$$$$;""".stripMargin

  /**
   * All the info for a feature type used by the partitioning scheme
   *
   * @param schema database schema (e.g. "public")
   * @param typeName feature type name
   * @param tables table names
   * @param cols columns
   * @param partitions partition config
   * @param userData feature type user data
   * @param previous the previous generation of this feature type, if any, whose data is included in the main view
   */
  case class TypeInfo(
      schema: SchemaName,
      typeName: String,
      typeIdentifier: String,
      tables: Tables,
      cols: Columns,
      partitions: PartitionInfo,
      userData: Map[String, String] = Map.empty,
      previous: Option[TypeInfo] = None,
    ) {

    /**
     * A pl/pgsql expression that evaluates to the `ALTER TABLE` actions required to mark the columns of a new
     * partition as `NOT NULL`. Each action is prefixed with a comma, so that the result can be appended to another
     * action - if there aren't any columns to mark, the result is an empty string.
     *
     * Partitions are created through `CREATE TABLE AS`, which doesn't copy any constraints, but a partition can only
     * be attached if it has all the `NOT NULL` constraints of its parent. The columns are looked up from the parent
     * when the expression is evaluated, so that the partition always matches the table that it's being attached to.
     * The primary key columns are skipped, as they're marked when the primary key is added.
     *
     * @param parent a pl/pgsql expression that evaluates to the `regclass` of the table that the partition
     *               will be attached to
     */
    def setNotNull(parent: String): String =
      s"""COALESCE((
         |  SELECT string_agg(', ALTER COLUMN ' || quote_ident(attname) || ' SET NOT NULL', '' ORDER BY attnum)
         |    FROM pg_catalog.pg_attribute
         |    WHERE ${notNullColumns(parent, cols.fid, cols.dtg)}
         |), '')""".stripMargin
  }

  object TypeInfo {

    import scala.collection.JavaConverters._

    def apply(schema: String, sft: SimpleFeatureType): TypeInfo = {
      val userData = sft.getUserData.asScala.map { case (k, v) => String.valueOf(k) -> String.valueOf(v) }
      val identifier = userData.getOrElse(SftUserData.IdentAlias.key, sft.getTypeName)
      val partitions = PartitionInfo(sft)
      val tables = Tables(sft, schema, identifier)
      val columns = Columns(sft, tables, partitions)
      TypeInfo(SchemaName(schema), sft.getTypeName, identifier, tables, columns, partitions, userData.toMap)
    }
  }

  case class SchemaName(quoted: String, raw: String) extends SqlIdentifier

  object SchemaName {
    def apply(schema: String): SchemaName = SchemaName(escape(schema), schema)
  }

  /**
   * A user/role name
   *
   * @param quoted escaped name
   * @param raw name without escaping
   */
  case class RoleName(quoted: String, raw: String) extends SqlIdentifier

  object RoleName {
    def apply(name: String): RoleName = RoleName(escape(name), name)
  }

  /**
   * Tables used by the partitioning system
   *
   * @param view primary view of all partitions
   * @param writeAhead write ahead table
   * @param writeAheadPartitions recent partitions table
   * @param mainPartitions main partitions table
   * @param analyzeQueue analyze queue table
   * @param sortQueue sort queue table
   * @param writeAheadMigrations write ahead partitions that have been copied into main partitions
   * @param writeAheadRetirements numeric write-ahead tables whose rows have been copied
   * @param ageOffQueue expired main and spill partitions awaiting detachment and deletion
   */
  case class Tables(
      view: TableConfig,
      writeAhead: TableConfig,
      writeAheadPartitions: TableConfig,
      mainPartitions: TableConfig,
      spillPartitions: TableConfig,
      analyzeQueue: TableConfig,
      sortQueue: TableConfig,
      writeAheadMigrations: TableConfig,
      ageOffQueue: TableConfig,
      writeAheadRetirements: TableConfig)

  object Tables {
    def apply(sft: SimpleFeatureType, schema: String, typeIdentifier: String): Tables = {
      val logged = SftUserData.WalLogEnabled.get(sft)
      val view = TableConfig(schema, sft.getTypeName, None)
      val tablePrefix = TableConfig(schema, typeIdentifier, None).name.raw
      val writeAheadToastTupleTarget = SftUserData.WriteAheadToastTupleTarget.get(sft)
      require(writeAheadToastTupleTarget.forall(t => t >= 128 && t <= 8160),
        s"Write ahead toast tuple target must be between 128 and 8160: ${writeAheadToastTupleTarget.orNull}")
      // we disable autovacuum for write ahead tables, as they are transient and get dropped fairly quickly
      val writeAhead = TableConfig(schema, tablePrefix + WriteAheadTableSuffix.raw, SftUserData.WriteAheadTableSpace.get(sft), vacuum = false, logged, writeAheadToastTupleTarget)
      val writeAheadPartitions = TableConfig(schema, tablePrefix + PartitionedWriteAheadTableSuffix.raw, SftUserData.WriteAheadPartitionsTableSpace.get(sft), vacuum = false, logged, writeAheadToastTupleTarget)
      val toastTupleTarget = SftUserData.ToastTupleTarget.get(sft)
      require(toastTupleTarget.forall(t => t >= 128 && t <= 8160),
        s"Toast tuple target must be between 128 and 8160: ${toastTupleTarget.orNull}")
      val mainPartitions = TableConfig(schema, tablePrefix + PartitionedTableSuffix.raw, SftUserData.MainTableSpace.get(sft), logged = logged, toastTupleTarget = toastTupleTarget)
      val spillPartitions = TableConfig(schema, tablePrefix + SpillTableSuffix.raw, SftUserData.MainTableSpace.get(sft), logged = logged, toastTupleTarget = toastTupleTarget)
      val analyzeQueue = TableConfig(schema, tablePrefix + AnalyzeTableSuffix.raw, None, logged = logged)
      val sortQueue = TableConfig(schema, tablePrefix + SortTableSuffix.raw, None, logged = logged)
      val writeAheadMigrations = TableConfig(schema, tablePrefix + WriteAheadMigrationsTableSuffix.raw, None)
      val ageOffQueue = TableConfig(schema, tablePrefix + AgeOffQueueTableSuffix.raw, None)
      val writeAheadRetirements = TableConfig(schema, tablePrefix + WriteAheadRetirementsTableSuffix.raw, None)
      Tables(view, writeAhead, writeAheadPartitions, mainPartitions, spillPartitions, analyzeQueue, sortQueue,
        writeAheadMigrations, ageOffQueue, writeAheadRetirements)
    }
  }

  /**
   * Table configuration
   *
   * @param name table name
   * @param tablespace table space
   * @param storage storage opts (auto vacuum, toast tuple target)
   * @param logged logged or unlogged table
   */
  case class TableConfig(name: TableIdentifier, tablespace: Option[TableSpace], storage: Storage, logged: Boolean)

  object TableConfig {
    def apply(
        schema: String,
        name: String,
        tablespace: Option[String],
        vacuum: Boolean = true,
        logged: Boolean = true,
        toastTupleTarget: Option[Int] = None): TableConfig = {
      val ts = tablespace.collect { case t if t.nonEmpty => TableSpace(t) }
      TableConfig(TableIdentifier(schema, name), ts, Storage(vacuum, toastTupleTarget), logged)
    }
  }

  /**
   * Storage parameters for the tables that hold rows
   *
   * @param vacuum autovacuum enabled
   * @param toastTupleTarget stored row size above which values are moved out of line
   */
  case class Storage(vacuum: Boolean = true, toastTupleTarget: Option[Int] = None) {
    val opts: String = {
      val params = (if (vacuum) { Seq.empty } else { Seq("autovacuum_enabled = false") }) ++
          toastTupleTarget.map(t => s"toast_tuple_target = $t")
      if (params.isEmpty) { "" } else { params.mkString(" WITH (", ", ", ")") }
    }
  }

  /**
   * Tablespace
   *
   * @param quoted escaped name
   * @param raw raw name
   */
  case class TableSpace(quoted: String, raw: String) extends SqlIdentifier

  object TableSpace {
    def apply(tablespace: String): TableSpace = TableSpace(escape(tablespace), tablespace)
  }

  /**
   * Table name
   *
   * @param qualified fully qualified and escaped name
   * @param quoted escaped name without the schema
   * @param raw unqualified name without escaping
   */
  case class TableIdentifier(qualified: String, quoted: String, raw: String) extends QualifiedSqlIdentifier {
    def asRegclass: String = s"${literal(qualified)}::regclass"
  }

  object TableIdentifier {
    def apply(schema: String, raw: String): TableIdentifier =
      TableIdentifier(s"${escape(schema)}.${escape(raw)}", escape(raw), raw)
  }

  /**
   * A table name, but without any schema information
   *
   * @param quoted escaped name
   * @param raw name without escaping
   */
  case class TableName(quoted: String, raw: String) extends SqlIdentifier

  object TableName {
    def apply(name: String): TableName = TableName(escape(name), name)
  }

  /**
   * Columns names for the feature type
   *
   * @param fid fid column
   * @param dtg primary dtg column
   * @param geom primary geometry column, if the feature type has a geometry
   * @param vis hidden visibility column, if present
   * @param all all columns (including fid, dtg, geom, etc)
   * @param indices indices on columns
   */
  case class Columns(
      fid: ColumnName,
      dtg: ColumnName,
      geom: Option[ColumnName],
      vis: Option[ColumnName],
      all: Seq[ColumnName],
      indices: Seq[ColumnIndex],
    ) {

    /**
     * The sql expression that rows are sorted by when they are written to a partition. Rows are sorted by the
     * default geometry, so that the BRIN index on it is selective. A feature type without a geometry is sorted by
     * date instead.
     */
    val sort: String = geom.fold(dtg.quoted)(g => s"_st_sortablehash(${g.quoted})")

    /**
     * The sql expressions that identify a row when rows are being sorted, for use in a `DISTINCT ON` clause - the
     * sort expression (which has to come first, to match the `ORDER BY`), followed by the primary key. Without a
     * geometry the sort expression is the date, which is already part of the primary key, so it's only listed once.
     */
    val distinct: String = (Seq(sort, fid.quoted, dtg.quoted)).distinct.mkString(", ")

    /**
     * Returns the columns for a particular table
     *
     * @param table table id
     * @return
     */
    def filter(table: TableIdentifier): Columns = copy(indices = indices.filter(_.tables.forall(_.contains(table))))
  }

  object Columns {

    import org.locationtech.geomesa.utils.geotools.RichAttributeDescriptors.RichAttributeDescriptor
    import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

    import scala.collection.JavaConverters._

    /**
     * Checks if an attribute is flagged for indexing - accepts any index flags, so config can be consistent
     * across data stores
     *
     * @param d attribute descriptor
     * @return
     */
    def indexed(d: AttributeDescriptor): Boolean = {
      Option(d.getUserData.get(AttributeOptions.OptIndex)).map(String.valueOf).exists { i =>
        !i.isBlank && !"false".equalsIgnoreCase(i) && !"none".equalsIgnoreCase(i)
      }
    }

    def apply(original: SimpleFeatureType, tables: Tables, partitions: PartitionInfo): Columns = {
      val sft = SimpleFeatureTypes.copy(original)
      TemporalIndexCheck.validateDtgField(sft)
      val fid = ColumnName(SftUserData.FidColumn.get(sft))
      val dtg = sft.getDtgField.map(ColumnName.apply).getOrElse {
        throw new IllegalArgumentException("Must include a date-type attribute when using a partitioned store")
      }
      // note: a feature type loaded by the jdbc store always has the first geometry as its default geometry, so
      // for an existing type we use the default geometry that was recorded when it was created
      // note: a feature type doesn't have to have a geometry
      val geom = SftUserData.GeomField.get(sft).orElse(Option(sft.getGeomField)).map(ColumnName.apply)
      val geomBinding = geom.map { g =>
        sft.getDescriptor(g.raw) match {
          case d: GeometryDescriptor => d.getType.getBinding
          case _ => throw new IllegalArgumentException(s"Default geometry '${g.raw}' is not a geometry-type attribute")
        }
      }
      val vis = sft.getAttributeDescriptors.asScala.collectFirst {
        case d if d.getLocalName == PartitionedPostgisDialect.VisCol => ColumnName(d)
      }
      val all = sft.getAttributeDescriptors.asScala.map(ColumnName.apply)

      // TODO we could use covering indices, but BRIN indices don't support them
      //  val includes =
      //    Seq(dtg) ++ sft.getAttributeDescriptors.asScala.collect { case d if d.isIndexValue() => ColumnName(d) }
      //    .distinct

      val indices = sft.getAttributeDescriptors.asScala.flatMap { d =>
        if (d.getLocalName == dtg.raw) {
          // the geometry only when it's a point: an index row is limited to ~2.7kB, and a larger geometry would fail the insert
          val includes =
            geom.filter(_ => SftUserData.CoveringDtgIndex.get(sft) && geomBinding.exists(classOf[Point].isAssignableFrom))
                .fold("")(g => s"INCLUDE (${g.quoted})")
          // carry visibility as a trailing key so repeated (dtg, visibility) pairs can be deduplicated
          Seq(ColumnIndex(Seq(dtg) ++ vis, includes = includes))
        } else if (d.isInstanceOf[GeometryDescriptor]) {
          val col = Seq(ColumnName(d))
          val brinTables = Seq(tables.mainPartitions.name)
          val gistTables = Seq(tables.writeAhead, tables.writeAheadPartitions, tables.spillPartitions).map(_.name)
          val brin =
            ColumnIndex(col, using = "USING brin", storageOpts = s"WITH (pages_per_range = ${partitions.pagesPerRange})", tables = Some(brinTables))
          val gist = ColumnIndex(col, using = "USING gist", tables = Some(gistTables))
          Seq(gist, brin)
        } else if (indexed(d)) {
          if (d.isJson()) {
            Seq(ColumnIndex(Seq(ColumnName(d)), using = "USING gin", opclass = "jsonb_path_ops"))
          } else {
            Seq(ColumnIndex(Seq(ColumnName(d))))
          }
        } else {
          Seq.empty
        }
      }

      Columns(fid, dtg, geom, vis, all.toSeq, indices.toSeq)
    }
  }

  /**
   * Column name
   *
   * @param quoted escaped name
   * @param raw unescaped name
   */
  case class ColumnName(quoted: String, raw: String) extends SqlIdentifier

  object ColumnName {
    def apply(d: AttributeDescriptor): ColumnName = apply(d.getLocalName)
    def apply(raw: String): ColumnName = ColumnName(escape(raw), raw)
  }

  case class ColumnIndex(
    cols: Seq[ColumnName],
    using: String = "",
    includes: String = "",
    opclass: String = "",
    storageOpts: String = "",
    tables: Option[Seq[TableIdentifier]] = None,
  )

  /**
   * Partition config
   *
   * @param hoursPerPartition number of hours to keep in each partition, must be a divisor of 24
   * @param pagesPerRange number of pages to add to each range in the BRIN index
   * @param maxPartitions max number of partitions to keep
   * @param cronMinute minute of each 10 minute chunk that partition maintenance will run
   * @param sortWriteAhead sort rows as they're copied from a write ahead table into a write ahead partition
   * @param distinctOnMerge remove duplicate rows when write ahead partitions are merged into a new main partition
   */
  case class PartitionInfo(
      hoursPerPartition: Int,
      pagesPerRange: Int,
      maxPartitions: Option[Int],
      cronMinute: Option[Int],
      sortWriteAhead: Boolean = true,
      distinctOnMerge: Boolean = true
    )

  object PartitionInfo {
    def apply(sft: SimpleFeatureType): PartitionInfo = {
      val hours = SftUserData.IntervalHours.get(sft)
      require(hours > 0 && hours <= 24, s"Partition interval must be between 1 and 24 hours: $hours hours")
      require(24 % hours == 0, s"Partition interval must be a divisor of 24 hours: $hours hours")
      val cronMinute = SftUserData.CronMinute.get(sft)
      require(cronMinute.forall(m => m >= 0 && m < 9), s"Cron minute must be between 0 and 8: ${cronMinute.orNull}")
      val pagesPerRange = SftUserData.PagesPerRange.get(sft)
      require(pagesPerRange >= 0, s"Pages per range but be a positive number: $pagesPerRange")
      val maxPartitions = SftUserData.MaxPartitions.get(sft)
      PartitionInfo(hours, pagesPerRange, maxPartitions, cronMinute, SftUserData.WriteAheadSort.get(sft),
        SftUserData.MergeDistinct.get(sft))
    }
  }

  /**
   * Trigger name
   *
   * @param quoted escaped name
   * @param raw raw name
   */
  case class TriggerName(quoted: String, raw: String) extends SqlIdentifier

  object TriggerName {
    def apply(name: String): TriggerName = TriggerName(escape(name), name)
  }

  /**
   * Function name
   *
   * @param quoted escaped name
   * @param raw raw name
   */
  case class FunctionName(quoted: String, raw: String) extends SqlIdentifier

  object FunctionName {
    def apply(name: String): FunctionName = FunctionName(escape(name), name)
  }

  /**
   * Identifier for sql objects
   */
  trait SqlIdentifier {

    /**
     * Escaped and quoted name
     *
     * @return
     */
    def quoted: String

    /**
     * Raw, unqualified name, without escaping
     *
     * @return
     */
    def raw: String

    /**
     * Get as a quoted literal instead of an identifier
     *
     * @return
     */
    def asLiteral: String = literal(raw)
  }

  /**
   * Identifier for qualified sql objects (i.e. with schemas)
   */
  trait QualifiedSqlIdentifier extends SqlIdentifier {

    /**
     * Fully qualified and escaped name
     *
     * @return
     */
    def qualified: String
  }

  /**
   * A sql literal
   *
   * @param quoted escaped and quoted value
   * @param raw raw value
   */
  case class SqlLiteral(quoted: String, raw: String)

  object SqlLiteral {
    def apply(value: String): SqlLiteral = SqlLiteral(literal(value), value)
  }

  /**
   * Trait for modeling sql objects
   */
  trait Sql {

    /**
     * Execute sql defined by this class
     *
     * @param info type info
     */
    def create(info: TypeInfo)(implicit ex: ExecutionContext): Unit

    /**
     * Drop things created by this class
     *
     * @param info type info
     */
    def drop(info: TypeInfo)(implicit ex: ExecutionContext): Unit = dropSql(info).foreach(ex.execute)

    /**
     * The sql to drop things created by this class, without executing it. The statements don't depend on the state
     * of a connection, so they can be executed later (for example, as part of a procedure).
     *
     * @param info type info
     * @return
     */
    def dropSql(info: TypeInfo): Seq[String]
  }

  /**
   * Trait for modeling a list of sql statements
   */
  trait SqlStatements extends Sql {

    override def create(info: TypeInfo)(implicit ex: ExecutionContext): Unit =
      createStatements(info).foreach(ex.execute)

    override def dropSql(info: TypeInfo): Seq[String] = dropStatements(info)

    /**
     * The sql defined by this class, without executing it. The statements don't depend on the state of a
     * connection, so they can be executed later (for example, as part of a procedure).
     *
     * @param info type info
     * @return
     */
    def createSql(info: TypeInfo): Seq[String] = createStatements(info)

    /**
     * The sql defined by this class
     *
     * @param info type info
     * @return
     */
    protected def createStatements(info: TypeInfo): Seq[String]

    /**
     * The sql to drop things created by this class
     *
     * @param info type info
     * @return
     */
    protected def dropStatements(info: TypeInfo): Seq[String]
  }

  /**
   * A change to a versioned sql object
   *
   * @param version version that the change was made in
   * @param description description of the change
   */
  case class VersionChange(version: Int, description: String)

  /**
   * A function or procedure that is versioned. The version is stored in the database as a comment in the body of
   * the function, so that it's always replaced along with the code - this includes being replaced by versions
   * of GeoMesa that pre-date versioning, in which case the comment is removed.
   *
   * Implementations must include `versionComment` on its own line in the body of the function.
   *
   * A function is only created (or replaced) if the installed version is not newer than the current version, so
   * that an older version of GeoMesa doesn't revert a function that was installed by a newer one. Any statements
   * that aren't part of the function itself (triggers, cron schedules, etc) are always executed.
   */
  trait SqlVersioned extends SqlStatements {

    // note: the installed version is checked here, so that the check is made while holding any advisory locks
    // that synchronize creating the function - otherwise the function could be replaced after we check it
    override def create(info: TypeInfo)(implicit ex: ExecutionContext): Unit = {
      val function = name(info).raw
      val installed = SqlVersioned.installed(ex.cx, info.schema.raw, Seq(function)).get(function).flatten
      val statements = createStatements(info)
      if (installed.exists(_ > version)) {
        SqlVersioned.skipped(function, installed.get, version)
        // the statements that define the function are the ones that contain the version comment
        statements.filter(SqlVersioned.version(_).isEmpty).foreach(ex.execute)
      } else {
        statements.foreach(ex.execute)
      }
    }

    /**
     * The name of the function or procedure
     *
     * @param info type info
     * @return
     */
    def name(info: TypeInfo): FunctionName

    /**
     * Changelog for the function. The last entry defines the current version. By default, a function is at
     * its initial version.
     *
     * To bump the version, override this with `SqlVersioned.InitialVersion`, followed by an entry for each
     * subsequent version, with the next version number and a short description of what changed - the description
     * is shown to users when they check or upgrade a schema. The version should be bumped whenever the function
     * is changed in a way that an existing schema should pick up through an upgrade. Note that there's a unit
     * test (`PartitionedPostgisVersionTest`) that flags any changes to the generated sql.
     *
     * @return
     */
    def changelog: Seq[VersionChange] = SqlVersioned.InitialChangelog

    /**
     * The current version of the function
     *
     * @return
     */
    def version: Int = changelog.last.version

    /**
     * Whether the function is only created for some feature types - if so, it's only checked if it exists
     *
     * @return
     */
    def optional: Boolean = false

    /**
     * Gets the changes that would be applied by upgrading the function to the current version
     *
     * @param installed the version currently installed, if known
     * @return the changes since the installed version, or all changes if the installed version isn't known
     */
    def changes(installed: Option[Int]): Seq[VersionChange] =
      installed.fold(changelog)(v => changelog.filter(_.version > v))

    /**
     * A sql comment that identifies the version, to include in the body of the function
     *
     * @return
     */
    protected def versionComment: String = SqlVersioned.comment(version)
  }

  object SqlVersioned extends StrictLogging {

    /**
     * The first entry in the changelog for every function
     */
    val InitialVersion: VersionChange = VersionChange(1, "Initial version")

    private[dialect] val InitialChangelog: Seq[VersionChange] = Seq(InitialVersion)

    private val VersionPrefix = "-- geomesa-version: "
    private val VersionPattern = Pattern.compile(s"^\\s*${Pattern.quote(VersionPrefix)}(\\d+)\\s*$$", Pattern.MULTILINE)

    /**
     * Gets the sql comment used to identify the version of a function
     *
     * @param version version
     * @return
     */
    def comment(version: Int): String = s"$VersionPrefix$version"

    /**
     * Reads the version out of the source of a function
     *
     * @param source function source, as stored in `pg_proc.prosrc`
     * @return the version, if the function was created with one
     */
    def version(source: String): Option[Int] = {
      val matcher = VersionPattern.matcher(source)
      if (matcher.find()) { Try(matcher.group(1).toInt).toOption } else { None }
    }

    /**
     * Gets the versions of the functions and procedures that are installed in the database
     *
     * @param cx connection
     * @param schema database schema
     * @param names names of the functions to check
     * @return the installed version for each function that exists, keyed by function name - the version is None
     *         if the function was created without one
     */
    def installed(cx: Connection, schema: String, names: Seq[String]): Map[String, Option[Int]] = {
      // note: the version is a comment in the function source, so it's always in sync with the code that's installed
      val installed = scala.collection.mutable.Map.empty[String, Option[Int]]
      functionSources(cx, schema, names).foreach { case (name, source) =>
        val version = SqlVersioned.version(source)
        // note: we don't create overloaded functions, but if there are any then we use the oldest version
        val oldest = installed.get(name) match {
          case None => version
          case Some(v) => for { a <- v; b <- version } yield { math.min(a, b) }
        }
        installed.put(name, oldest)
      }
      installed.toMap
    }

    private[dialect] def skipped(function: String, installed: Int, version: Int): Unit = {
      logger.warn(
        s"Function '$function' was installed by a newer version of GeoMesa (version $installed, compared to " +
            s"version $version) - leaving it as it is")
    }
  }

  /**
   * The version for everything that is created for a feature type other than the functions and procedures
   * that are versioned individually (see `SqlVersioned`) - i.e. the tables, views, triggers and cron schedules.
   *
   * The version is stored in the user data table whenever a feature type is created or upgraded. Unlike with
   * functions, these things are always re-created by an upgrade, regardless of the version that is installed.
   */
  object SchemaObjects {

    /**
     * The name used to identify this version, when it's reported alongside the function versions
     */
    val Name = "tables, views, triggers and schedules"

    /**
     * Changelog for the schema objects. The last entry defines the current version.
     *
     * To bump the version, append an entry with the next version number and a short description of what changed.
     * The version should be bumped whenever the sql is changed in a way that an existing schema should pick up
     * through an upgrade. Note that there's a unit test (`PartitionedPostgisVersionTest`) that flags any changes
     * to the generated sql.
     */
    val changelog: Seq[VersionChange] = Seq(SqlVersioned.InitialVersion)

    /**
     * The current version
     *
     * @return
     */
    def version: Int = changelog.last.version

    /**
     * Gets the changes that would be applied by an upgrade
     *
     * @param installed the version currently installed, if known
     * @return the changes since the installed version, or all changes if the installed version isn't known
     */
    def changes(installed: Option[Int]): Seq[VersionChange] =
      installed.fold(changelog)(v => changelog.filter(_.version > v))
  }

  /**
   * Gets the source of functions and procedures that are installed in the database
   *
   * @param cx connection
   * @param schema database schema
   * @param names names of the functions to load
   * @return (function name, source) for each function that exists - note that an overloaded function will have
   *         more than one entry
   */
  def functionSources(cx: Connection, schema: String, names: Seq[String]): Seq[(String, String)] = {
    val sql =
      s"""SELECT p.proname, p.prosrc FROM pg_catalog.pg_proc p
         |  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         |  WHERE n.nspname = ? AND p.proname IN (${names.map(_ => "?").mkString(", ")});""".stripMargin
    WithClose(cx.prepareStatement(sql)) { st =>
      st.setString(1, schema)
      names.zipWithIndex.foreach { case (name, i) => st.setString(i + 2, name) }
      WithClose(st.executeQuery()) { rs =>
        val sources = Seq.newBuilder[(String, String)]
        while (rs.next()) {
          sources += rs.getString(1) -> Option(rs.getString(2)).getOrElse("")
        }
        sources.result()
      }
    }
  }

  /**
   * A procedure definition
   */
  trait SqlProcedure extends SqlVersioned {

    override protected def dropStatements(info: TypeInfo): Seq[String] =
      Seq(s"DROP PROCEDURE IF EXISTS ${info.schema.quoted}.${name(info).quoted};")
  }

  /**
   * A function definition
   */
  trait SqlFunction extends SqlVersioned {

    override protected def dropStatements(info: TypeInfo): Seq[String] =
      Seq(s"DROP FUNCTION IF EXISTS ${info.schema.quoted}.${name(info).quoted};")
  }

  /**
   * A table trigger with an associated function definition
   */
  trait SqlTriggerFunction extends SqlFunction {

    /**
     * Name of the trigger
     *
     * @param info type info
     * @return
     */
    def triggerName(info: TypeInfo): TriggerName = TriggerName(s"${name(info).raw}_trigger")

    /**
     * Table that the trigger is applied to
     *
     * @param info type info
     * @return
     */
    protected def table(info: TypeInfo): TableIdentifier

    /**
     * Triggered action (e.g. "INSTEAD OF INSERT", "BEFORE INSERT", "INSTEAD OF DELETE", etc)
     *
     * @return
     */
    protected def action: String

    override protected def createStatements(info: TypeInfo): Seq[String] = {
      // there is no "create or replace" for triggers so we have to wrap it in a check
      val tgName = triggerName(info)
      val tgTable = table(info)
      val create =
        s"""DO $$$$
           |BEGIN
           |  IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgname = ${tgName.asLiteral} AND tgrelid = ${tgTable.asRegclass}) THEN
           |    CREATE TRIGGER ${tgName.quoted}
           |      $action ON ${tgTable.qualified}
           |      FOR EACH ROW EXECUTE PROCEDURE ${info.schema.quoted}.${name(info).quoted}();
           |  END IF;
           |END$$$$;""".stripMargin
      Seq(create)
    }

    override protected def dropStatements(info: TypeInfo): Seq[String] =
      Seq(dropTrigger(info)) ++ super.dropStatements(info)

    private def dropTrigger(info: TypeInfo): String =
      s"DROP TRIGGER IF EXISTS ${triggerName(info).quoted} ON ${table(info).qualified};"
  }

  /**
   * A cron'd function or procedure
   */
  trait CronSchedule extends SqlStatements {

    /**
     * The name of the cron job in the cron.job tables
     *
     * @param info type info
     * @return
     */
    def jobName(info: TypeInfo): SqlLiteral

    /**
     * The cron schedule, e.g. "* * * * *"
     *
     * @param info type info
     * @return
     */
    protected def schedule(info: TypeInfo): SqlLiteral

    /**
     * The statement to execute for each cron run
     *
     * @param info type info
     * @return
     */
    protected def invocation(info: TypeInfo): SqlLiteral

    override protected def createStatements(info: TypeInfo): Seq[String] = {
      val jName = jobName(info).quoted
      val create =
        s"""DO $$$$
           |BEGIN
           |${unscheduleSql(jName)}
           |  PERFORM cron.schedule($jName, ${schedule(info).quoted}, ${invocation(info).quoted});
           |END$$$$;""".stripMargin
      Seq(create)
    }

    abstract override protected def dropStatements(info: TypeInfo): Seq[String] = {
      val jName = jobName(info).quoted
      val drop =
        s"""DO $$$$
           |BEGIN
           |${unscheduleSql(jName)}
           |END$$$$;""".stripMargin
      Seq(drop) ++ super.dropStatements(info)
    }

    protected def unscheduleSql(quotedName: String): String =
      s"""  IF EXISTS (SELECT FROM cron.job WHERE jobname = $quotedName) THEN
         |    PERFORM cron.unschedule($quotedName);
         |  END IF;""".stripMargin
  }

  /**
   * Uses a postgres advisory lock to synchronize create and drop statements
   */
  trait AdvisoryLockSql extends Sql with AdvisoryLock {

    abstract override def create(info: TypeInfo)(implicit ex: ExecutionContext): Unit =
      locked(super.create(info))

    abstract override def drop(info: TypeInfo)(implicit ex: ExecutionContext): Unit =
      locked(super.drop(info))
  }

  trait AdvisoryLock {

    /**
     * The lock id associated with this object
     *
     * @return
     */
    protected def lockId: Long

    // session-scoped locks
    private def sessionLock: String = s"SELECT pg_advisory_lock($lockId);"
    private def sessionUnlock: String = s"SELECT pg_advisory_unlock($lockId);"
    // transaction-scoped lock, automatically released when the enclosing transaction commits or rolls back
    private def xactLock: String = s"SELECT pg_advisory_xact_lock($lockId);"

    /**
     * Acquire the advisory lock and run the given operation, releasing the lock afterward.
     *
     * The catalog changes made by `op` are not committed until the enclosing command sequence finishes. When the
     * connection is in a transaction (auto-commit off), we use a transaction-scoped lock so that the lock is held
     * until commit/rollback - a session-scoped lock would be released as soon as `op` returns, allowing a concurrent
     * transaction to modify the same catalog tuples before this one commits, resulting in 'tuple concurrently
     * updated' errors. When auto-commit is on, each statement commits immediately so there is no open transaction to
     * scope the lock to, and we fall back to a session-scoped lock with an explicit unlock.
     */
    def locked(op: => Unit)(implicit ex: ExecutionContext): Unit = {
      if (ex.cx.getAutoCommit) {
        ex.execute(sessionLock)
        try { op } finally {
          ex.execute(sessionUnlock)
        }
      } else {
        ex.execute(xactLock)
        op
      }
    }
  }
}
