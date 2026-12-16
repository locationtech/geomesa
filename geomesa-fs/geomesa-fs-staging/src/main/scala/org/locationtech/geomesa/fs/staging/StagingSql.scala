/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.staging

import org.locationtech.geomesa.utils.io.WithClose

import java.sql.Connection
import javax.sql.DataSource
import scala.util.control.NonFatal

/**
 * Database objects used by the staging store. Everything is created in a single database schema, and
 * is shared by all the feature types in that schema.
 *
 * Locking is done with advisory locks, which are held in memory and don't write anything to disk:
 *
 *  - writers take a shared lock on each partition they write to, for the duration of their transaction
 *  - sealing a partition takes an exclusive lock, so it waits for any in-flight writes to complete, and any
 *    subsequent writes will go to a new table
 *  - writers also take a shared lock on the feature type, which is taken exclusively to remove the feature type
 *
 * @param schema database schema
 */
class StagingSql(val schema: String) {

  import StagingSql._

  private val s = quote(schema)

  private val lockId = s"$s.${quote(LockIdFunction)}"
  private val normalize = s"$s.${quote(PartitionFunction)}"
  private val versionFunction = s"$s.${quote(VersionFunction)}"

  val schemasTable: String = s"$s.${quote(SchemasTable)}"
  val tablesTable: String = s"$s.${quote(TablesTable)}"
  val offsetsTable: String = s"$s.${quote(OffsetsTable)}"

  /**
   * Gets the qualified, quoted name for a table
   *
   * @param name table name
   * @return
   */
  def qualified(name: String): String = s"$s.${quote(name)}"

  /**
   * Statements to create all the shared tables, views and functions. The statements are idempotent, but
   * should be executed while holding the `InfrastructureLock`, as concurrent `CREATE OR REPLACE` calls can fail.
   *
   * The statements should only be executed if the installed version (see `versionExists` and `version`) is
   * missing or older than `StagingSql.Version`, so that we don't replace anything that was installed by a newer
   * version of the code. The installed version is updated by the last statement.
   *
   * @return
   */
  def create: Seq[String] = Seq(
    s"""CREATE TABLE IF NOT EXISTS $schemasTable (
       |  type_name text PRIMARY KEY,
       |  spec text NOT NULL,
       |  sort_type text NOT NULL,
       |  logged boolean NOT NULL,
       |  compression text NOT NULL,
       |  tablespace text,
       |  created timestamp with time zone NOT NULL DEFAULT now(),
       |  storage text
       |);""".stripMargin,
    // the storage was added in version 2 - a null value is the original storage, 'external'.
    // adding a column takes an exclusive lock on the table, which has to wait for any transaction that has
    // read it (e.g. a write that created a table), and blocks everything else that reads it in the meantime.
    // so that we don't stall a database that is in use, we only add the column if it's missing, and we give up
    // waiting for the lock after a short time, which lets the other readers through before we try again
    s"""DO $$BODY$$
       |  DECLARE
       |    v_timeout text := current_setting('lock_timeout');
       |  BEGIN
       |    IF NOT EXISTS (
       |        SELECT FROM pg_attribute a
       |          WHERE a.attrelid = to_regclass(${literal(schemasTable)}) AND a.attname = 'storage'
       |            AND NOT a.attisdropped) THEN
       |      FOR i IN 1..$LockAttempts LOOP
       |        BEGIN
       |          -- note: this is reverted if the block fails
       |          PERFORM set_config('lock_timeout', '${LockTimeoutMillis}ms', true);
       |          ALTER TABLE $schemasTable ADD COLUMN storage text;
       |          EXIT;
       |        EXCEPTION WHEN lock_not_available THEN
       |          IF i = $LockAttempts THEN
       |            RAISE EXCEPTION 'Could not lock the staging schemas to upgrade them, as they are in use - try again later'
       |              USING ERRCODE = 'lock_not_available';
       |          END IF;
       |          PERFORM pg_sleep(${LockTimeoutMillis / 1000.0});
       |        END;
       |      END LOOP;
       |      PERFORM set_config('lock_timeout', v_timeout, true);
       |    END IF;
       |  END;
       |$$BODY$$;""".stripMargin,
    s"""CREATE TABLE IF NOT EXISTS $tablesTable (
       |  type_name text NOT NULL,
       |  partition text NOT NULL,
       |  generation bigint NOT NULL,
       |  table_name text NOT NULL,
       |  state text NOT NULL CHECK (state IN ('$Active', '$Sealed')),
       |  partition_start timestamp with time zone,
       |  partition_end timestamp with time zone,
       |  created timestamp with time zone NOT NULL DEFAULT now(),
       |  sealed timestamp with time zone,
       |  PRIMARY KEY (type_name, partition, generation)
       |);""".stripMargin,
    // tracks the last offset that has been written from each source (e.g. a kafka topic and partition)
    s"""CREATE TABLE IF NOT EXISTS $offsetsTable (
       |  type_name text NOT NULL,
       |  source text NOT NULL,
       |  source_offset bigint NOT NULL,
       |  updated timestamp with time zone NOT NULL DEFAULT now(),
       |  PRIMARY KEY (type_name, source)
       |);""".stripMargin,
    // ensures at most one active and one sealed table per partition
    s"""CREATE UNIQUE INDEX IF NOT EXISTS ${quote(TablesTable + "_state")}
       |  ON $tablesTable (type_name, partition, state);""".stripMargin,
    s"CREATE SEQUENCE IF NOT EXISTS $s.${quote(TableSequence)};",
    s"""CREATE OR REPLACE VIEW $s.${quote(PartitionsView)} AS
       |  SELECT t.type_name, t.partition, t.state, t.table_name, t.partition_start, t.partition_end,
       |      t.created, t.sealed,
       |      pg_total_relation_size(to_regclass(format('%I.%I', ${literal(schema)}, t.table_name))) AS size_bytes
       |    FROM $tablesTable t;""".stripMargin,
    // normalizes a json-encoded partition, so that partitions can be compared regardless of the order
    // of their elements or their formatting - the elements are sorted by the name of the partition scheme.
    // note: the "C" collation matches the ordering used for partition schemes in the jvm (for ascii names),
    // regardless of the database collation
    s"""CREATE OR REPLACE FUNCTION $normalize(p_partition text)
       |  RETURNS text LANGUAGE sql IMMUTABLE AS
       |  $$BODY$$
       |    SELECT coalesce(
       |        jsonb_agg(jsonb_build_object('name', e->>'name', 'value', e->>'value') ORDER BY (e->>'name') COLLATE "C", (e->>'value') COLLATE "C"),
       |        '[]'::jsonb
       |      )::text
       |      FROM jsonb_array_elements(p_partition::jsonb) e;
       |  $$BODY$$;""".stripMargin,
    // note: the partition must already be normalized
    s"""CREATE OR REPLACE FUNCTION $lockId(p_type text, p_partition text, p_seed bigint DEFAULT 0)
       |  RETURNS bigint LANGUAGE sql IMMUTABLE AS
       |  $$BODY$$
       |    SELECT hashtextextended(${literal(schema)} || chr(1) || p_type || chr(1) || coalesce(p_partition, ''), p_seed);
       |  $$BODY$$;""".stripMargin,
    s"""CREATE OR REPLACE FUNCTION $s.${quote(RejectFunction)}() RETURNS trigger LANGUAGE plpgsql AS
       |  $$BODY$$
       |    BEGIN
       |      RAISE EXCEPTION 'Table % has been sealed for export and can not be modified', TG_TABLE_NAME
       |        USING ERRCODE = 'object_not_in_prerequisite_state';
       |    END;
       |  $$BODY$$;""".stripMargin,
    // gets the active table for a partition, creating it if needed - this must be called in the same
    // transaction that writes to the table, as it holds locks that prevent the table from being sealed
    s"""CREATE OR REPLACE FUNCTION $s.${quote(TableFunction)}(
       |    p_type text,
       |    p_partition text,
       |    p_start timestamp with time zone,
       |    p_end timestamp with time zone)
       |  RETURNS text LANGUAGE plpgsql AS
       |  $$BODY$$
       |    DECLARE
       |      result text;
       |      v_sort_type text;
       |      v_logged boolean;
       |      v_compression text;
       |      v_tablespace text;
       |      v_storage text;
       |      v_partition text := $normalize(p_partition);
       |    BEGIN
       |      PERFORM pg_advisory_xact_lock_shared($lockId(p_type, NULL));
       |      PERFORM pg_advisory_xact_lock_shared($lockId(p_type, v_partition));
       |      SELECT t.table_name INTO result FROM $tablesTable t
       |        WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Active';
       |      IF result IS NULL THEN
       |        -- synchronize creating the table
       |        PERFORM pg_advisory_xact_lock($lockId(p_type, v_partition, 1));
       |        SELECT t.table_name INTO result FROM $tablesTable t
       |          WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Active';
       |        IF result IS NULL THEN
       |          SELECT s.sort_type, s.logged, s.compression, s.tablespace, s.storage
       |            INTO v_sort_type, v_logged, v_compression, v_tablespace, v_storage
       |            FROM $schemasTable s WHERE s.type_name = p_type;
       |          IF NOT FOUND THEN
       |            RAISE EXCEPTION 'Feature type % does not exist', p_type USING ERRCODE = 'undefined_object';
       |          END IF;
       |          result := left(regexp_replace(lower(p_type), '[^a-z0-9_]', '_', 'g'), 40)
       |            || '_s' || nextval(${literal(s"$s.${quote(TableSequence)}")});
       |          -- note: no indices or constraints, and no auto-vacuum, as the table is only written once, read
       |          -- once, and then dropped
       |          EXECUTE format(
       |            'CREATE %s TABLE %I.%I (fid text, sort %s, data bytea)'
       |              || ' WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)%s',
       |            CASE WHEN v_logged THEN '' ELSE 'UNLOGGED' END, ${literal(schema)}, result, v_sort_type,
       |            CASE WHEN v_tablespace IS NULL THEN '' ELSE format(' TABLESPACE %I', v_tablespace) END);
       |          IF v_storage = '$Inline' AND v_compression = 'none' THEN
       |            -- storage 'external' is never compressed, and a value is kept in the row until the row is
       |            -- larger than the tuple target. the largest target is a row that fills a page, which is the
       |            -- block size less the page header and line pointer
       |            EXECUTE format('ALTER TABLE %I.%I SET (toast_tuple_target = %s)', ${literal(schema)}, result,
       |              current_setting('block_size')::int - 32);
       |            EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN data SET STORAGE EXTERNAL', ${literal(schema)}, result);
       |          ELSIF v_storage = '$Inline' THEN
       |            -- storage 'main' keeps a value in the row until the row doesn't fit in a page, and compresses
       |            -- it once the row is larger than the tuple target - so we leave the default target (about 2kB)
       |            EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN data SET STORAGE MAIN, ALTER COLUMN data SET COMPRESSION %s', ${literal(schema)}, result, v_compression);
       |          ELSIF v_compression = 'none' THEN
       |            -- storage 'external' skips compression of large values
       |            EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN data SET STORAGE EXTERNAL', ${literal(schema)}, result);
       |          ELSE
       |            EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN data SET COMPRESSION %s', ${literal(schema)}, result, v_compression);
       |          END IF;
       |          INSERT INTO $tablesTable
       |              (type_name, partition, generation, table_name, state, partition_start, partition_end)
       |            VALUES (
       |              p_type,
       |              v_partition,
       |              (SELECT coalesce(max(t.generation), 0) + 1 FROM $tablesTable t
       |                 WHERE t.type_name = p_type AND t.partition = v_partition),
       |              result,
       |              '$Active',
       |              p_start,
       |              p_end);
       |        END IF;
       |      END IF;
       |      RETURN result;
       |    END;
       |  $$BODY$$;""".stripMargin,
    // seals the active table for a partition, so that it can be exported. waits for any in-flight writes
    // to complete. any subsequent writes will go to a new table. returns the name of the sealed table, or null
    // if there isn't anything to seal. if there is already a sealed table for the partition, returns that
    // table without sealing anything else - the sealed table must be dropped before sealing the partition again.
    // only one partition can be sealed per transaction, as the seal lock is held until the transaction completes,
    // and holding more than one can deadlock with writers (which lock all the partitions in a flush)
    s"""CREATE OR REPLACE FUNCTION $s.${quote(SealFunction)}(p_type text, p_partition text)
       |  RETURNS text LANGUAGE plpgsql AS
       |  $$BODY$$
       |    DECLARE
       |      result text;
       |      v_partition text := $normalize(p_partition);
       |      v_key text := ${literal(schema)} || chr(1) || p_type || chr(1) || v_partition;
       |      v_sealing text := nullif(current_setting('$SealSetting', true), '');
       |    BEGIN
       |      -- note: check this before taking the lock, so that we fail instead of blocking
       |      IF v_sealing IS NOT NULL AND v_sealing <> v_key THEN
       |        RAISE EXCEPTION 'Only one partition can be sealed per transaction'
       |          USING ERRCODE = 'object_not_in_prerequisite_state',
       |            HINT = 'Seal each partition in a separate statement, and commit before sealing another partition';
       |      END IF;
       |      -- transaction-local, so it's reset when the lock is released
       |      PERFORM set_config('$SealSetting', v_key, true);
       |      PERFORM pg_advisory_xact_lock($lockId(p_type, v_partition));
       |      SELECT t.table_name INTO result FROM $tablesTable t
       |        WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Sealed';
       |      IF result IS NULL THEN
       |        UPDATE $tablesTable t SET state = '$Sealed', sealed = now()
       |          WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Active'
       |          RETURNING t.table_name INTO result;
       |        IF result IS NOT NULL THEN
       |          -- writers that use the data store will never write to a sealed table, this guards against other writes
       |          EXECUTE format(
       |            'CREATE TRIGGER %I BEFORE INSERT OR UPDATE OR DELETE ON %I.%I'
       |              || ' FOR EACH STATEMENT EXECUTE FUNCTION %I.%I()',
       |            ${literal(SealedTrigger)}, ${literal(schema)}, result, ${literal(schema)}, ${literal(RejectFunction)});
       |        END IF;
       |      END IF;
       |      RETURN result;
       |    END;
       |  $$BODY$$;""".stripMargin,
    // drops the sealed table for a partition, after it has been exported. the name of the table that was
    // exported must be passed in, so that an exporter can never drop a table that it didn't export (for example,
    // if the partition has been exported, dropped and sealed again by another process in the meantime). returns
    // the name of the table that was dropped, or null if the table is not the sealed table for the partition
    s"""CREATE OR REPLACE FUNCTION $s.${quote(DropFunction)}(p_type text, p_partition text, p_table text)
       |  RETURNS text LANGUAGE plpgsql AS
       |  $$BODY$$
       |    DECLARE
       |      result text;
       |      v_partition text := $normalize(p_partition);
       |    BEGIN
       |      SELECT t.table_name INTO result FROM $tablesTable t
       |        WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Sealed'
       |          AND t.table_name = p_table
       |        FOR UPDATE;
       |      IF result IS NOT NULL THEN
       |        EXECUTE format('DROP TABLE IF EXISTS %I.%I', ${literal(schema)}, result);
       |        DELETE FROM $tablesTable t
       |          WHERE t.type_name = p_type AND t.partition = v_partition AND t.state = '$Sealed'
       |            AND t.table_name = p_table;
       |      END IF;
       |      RETURN result;
       |    END;
       |  $$BODY$$;""".stripMargin,
    // note: this must be the last statement, as it marks everything else as being installed
    s"""CREATE OR REPLACE FUNCTION $versionFunction() RETURNS integer LANGUAGE sql IMMUTABLE AS
       |  $$BODY$$ SELECT $Version; $$BODY$$;""".stripMargin
  )

  /**
   * Query to check if the version of the shared tables, views and functions has been recorded, returns a
   * single nullable value. Anything installed before versions were tracked will not have a version.
   */
  val versionExists: String = s"SELECT to_regprocedure(${literal(s"$versionFunction()")});"

  /**
   * Query to get the installed version of the shared tables, views and functions - only valid if `versionExists`
   * returns a non-null value
   */
  val version: String = s"SELECT $versionFunction();"

  /**
   * Query to check if the shared tables exist, returns a single nullable value
   */
  val exists: String = s"SELECT to_regclass(${literal(schemasTable)});"

  /**
   * Query to get the active tables for a set of partitions, creating them if needed. Parameters are the
   * feature type name, then arrays (as text) of the json-encoded partitions, partition start times and
   * partition end times. Returns the partition (as passed in) and table name
   */
  val tables: String =
    s"""SELECT p.k, $s.${quote(TableFunction)}(?, p.k, p.s::timestamp with time zone, p.e::timestamp with time zone)
       |  FROM unnest(?::text[], ?::text[], ?::text[]) AS p(k, s, e);""".stripMargin

  /**
   * Query to get the spec for a feature type, along with the sealed table for a partition. Parameters are the
   * json-encoded partition and the feature type name. Returns a row if the feature type exists, with the spec
   * and the table name, which will be null if the partition hasn't been sealed
   */
  val sealedTableAndSpec: String =
    s"""SELECT s.spec, t.table_name FROM $schemasTable s
       |  LEFT JOIN $tablesTable t
       |    ON t.type_name = s.type_name AND t.partition = $normalize(?) AND t.state = '$Sealed'
       |  WHERE s.type_name = ?;""".stripMargin

  /**
   * Statement to update the offset for a source, if the current offset is the expected one. Parameters are
   * the last offset being written, the feature type name, the source, and the expected offset. Does not update
   * anything if the current offset is missing or is not the expected one.
   */
  val updateOffsetExpected: String =
    s"""UPDATE $offsetsTable SET source_offset = ?, updated = now()
       |  WHERE type_name = ? AND source = ? AND source_offset = ?;""".stripMargin

  /**
   * Statement to insert the offset for a source, if there is no current offset. Parameters are the feature
   * type name, the source, and the last offset being written. Does not insert anything if there is already an
   * offset persisted.
   */
  val insertOffset: String =
    s"""INSERT INTO $offsetsTable (type_name, source, source_offset) VALUES (?, ?, ?)
       |  ON CONFLICT (type_name, source) DO NOTHING;""".stripMargin

  /**
   * Query to get the offset for a single source. Parameters are the feature type name and the source. Returns
   * the offset, if there is one
   */
  val offset: String = s"SELECT source_offset FROM $offsetsTable WHERE type_name = ? AND source = ?;"

  /**
   * Query to get the offsets for a feature type. The parameter is the feature type name. Returns the source
   * and the offset
   */
  val offsets: String = s"SELECT source, source_offset FROM $offsetsTable WHERE type_name = ?;"

  val seal: String = s"SELECT $s.${quote(SealFunction)}(?, ?);"

  val drop: String = s"SELECT $s.${quote(DropFunction)}(?, ?, ?);"

  /**
   * Query to check if tables can be created in a tablespace. The parameter is the name of the tablespace.
   * Returns a row if the tablespace exists, with a boolean indicating if the current user can create tables
   * in it. Note that 'pg_global' is reserved for the system catalogs, and that permissions aren't checked for
   * the default tablespace of the database
   */
  val tablespaceCheck: String =
    """SELECT t.spcname <> 'pg_global' AND (t.oid = d.dattablespace OR has_tablespace_privilege(t.oid, 'CREATE'))
      |  FROM pg_tablespace t, pg_database d
      |  WHERE t.spcname = ? AND d.datname = current_database();""".stripMargin

  /**
   * Query to get the spec for a feature type, and the storage used for its tables, which may be null. The
   * parameter is the feature type name.
   *
   * Note: the storage is read through the row, as the column doesn't exist in a database that hasn't been
   * upgraded to version 2 - in which case it is null
   */
  val spec: String = s"SELECT t.spec, to_jsonb(t)->>'storage' FROM $schemasTable t WHERE t.type_name = ?;"

  /**
   * Query to get the spec for a feature type, and the storage used for its tables, which may be null, locking
   * them against concurrent updates for the duration of the current transaction. The parameter is the feature
   * type name. Requires version 2 of the shared tables
   */
  val specForUpdate: String = s"SELECT spec, storage FROM $schemasTable WHERE type_name = ? FOR UPDATE;"

  /**
   * Statement to update a feature type. Parameters are the spec, the tablespace, the storage and the feature
   * type name
   */
  val updateSpec: String = s"UPDATE $schemasTable SET spec = ?, tablespace = ?, storage = ? WHERE type_name = ?;"

  /**
   * Statement to verify that a compression type is supported by the database, by creating a temporary table
   * that is dropped when the current transaction completes. Fails if the compression is not supported.
   *
   * @param compression compression type, must not be 'none'
   * @return
   */
  def checkCompression(compression: String): String =
    s"CREATE TEMP TABLE ${quote(CompressionCheckTable)} (data bytea COMPRESSION $compression) ON COMMIT DROP;"

  /**
   * Takes the exclusive lock on a feature type, for the duration of the current transaction
   */
  val lockType: String = s"SELECT pg_advisory_xact_lock($lockId(?, NULL));"

  /**
   * Takes the shared lock on a feature type, for the duration of the current transaction. This is the same
   * lock that is taken when looking up the tables for a write
   */
  val lockTypeShared: String = s"SELECT pg_advisory_xact_lock_shared($lockId(?, NULL));"
}

object StagingSql {

  val SchemasTable   = "geomesa_staging_schemas"
  val TablesTable    = "geomesa_staging_tables"
  val OffsetsTable   = "geomesa_staging_offsets"
  val TableSequence  = "geomesa_staging_seq"
  val PartitionsView = "geomesa_staging_partitions"
  val LockIdFunction = "geomesa_staging_lock_id"
  val PartitionFunction = "geomesa_staging_partition"
  val RejectFunction = "geomesa_staging_reject"
  val TableFunction  = "geomesa_staging_table"
  val SealFunction   = "geomesa_staging_seal"
  val DropFunction   = "geomesa_staging_drop"
  val SealedTrigger  = "geomesa_staging_sealed"
  val CompressionCheckTable = "geomesa_staging_compression_check"
  // transaction-local setting that tracks the partition being sealed
  val SealSetting    = "geomesa_staging.sealing"

  val VersionFunction = "geomesa_staging_version"

  // version of the shared tables, views and functions - this must be incremented whenever the statements
  // returned by `StagingSql.create` are changed, or the changes will not be applied to existing databases
  val Version = 2

  val Inline = "inline"

  // how long to wait for a lock that blocks other operations, and how many times to try, when upgrading
  val LockTimeoutMillis = 1000
  val LockAttempts = 30

  val Active = "active"
  val Sealed = "sealed"

  // sql state for a table that doesn't exist
  val UndefinedTable = "42P01"

  // lock used to synchronize creating the shared tables and functions
  val InfrastructureLock: Long = 7310593858020254002L

  /**
   * Runs a function in a transaction, which is committed if the function completes normally, and rolled back
   * if it throws an exception
   *
   * @param dataSource data source
   * @param fn function to run
   * @tparam T result type
   * @return
   */
  def transaction[T](dataSource: DataSource)(fn: Connection => T): T = {
    WithClose(dataSource.getConnection) { cx =>
      val autoCommit = cx.getAutoCommit
      cx.setAutoCommit(false)
      try {
        val result = fn(cx)
        cx.commit()
        result
      } catch {
        case NonFatal(e) =>
          try { cx.rollback() } catch { case NonFatal(suppressed) => e.addSuppressed(suppressed) }
          throw e
      } finally {
        cx.setAutoCommit(autoCommit)
      }
    }
  }

  /**
   * Quote an identifier
   *
   * @param name identifier
   * @return
   */
  private def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  /**
   * Quote a string literal
   *
   * @param value value
   * @return
   */
  private def literal(value: String): String = "'" + value.replace("'", "''") + "'"
}
