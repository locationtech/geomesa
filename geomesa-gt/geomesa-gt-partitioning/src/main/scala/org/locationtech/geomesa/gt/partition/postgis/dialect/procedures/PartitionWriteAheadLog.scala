/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.gt.partition.postgis.dialect
package procedures

import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect.SftUserData
import org.locationtech.geomesa.gt.partition.postgis.dialect.tables.SequenceTable

/**
 * Partitions the write ahead table into the recent and/or main partition tables
 */
object PartitionWriteAheadLog extends SqlProcedure {

  override def name(info: TypeInfo): FunctionName = FunctionName(s"${info.typeIdentifier}_partition_wa")

  override def changelog: Seq[VersionChange] = super.changelog ++ Seq(
    VersionChange(2, "Flag for creating write-ahead partitions without sorting")
  )

  override protected def createStatements(info: TypeInfo): Seq[String] = Seq(proc(info))

  private def proc(info: TypeInfo): String = {
    s"""CREATE OR REPLACE PROCEDURE ${info.schema.quoted}.${name(info).quoted}(cur_time timestamp without time zone) LANGUAGE plpgsql AS
       |  $$BODY$$
       |    $versionComment
       |    DECLARE
       |      seq_val smallint;
       |      write_partition text;                        -- current partition receiving writes
       |      min_dtg timestamp without time zone;         -- min date in our partitioned tables
       |      main_cutoff timestamp without time zone;     -- max age of the records for main tables
       |      write_ahead record;
       |      partition_size int;                          -- size of the partition, in hours
       |      partition_start timestamp without time zone; -- start bounds for the partition we're writing
       |      partition_end timestamp without time zone;   -- end bounds for the partition we're writing
       |      partition_name text;                         -- partition table name
       |      partition_parent text;                       -- partition parent table name
       |      partition_tablespace text;                   -- partition tablespace
       |      main_tablespace text;                        -- configured tablespace for main partitions
       |      wa_tablespace text;                          -- configured tablespace for write ahead partitions
       |      index_tablespace text;                       -- index tablespace
       |      table_wa_logging text;                       -- wa log options
       |      wa_sort_clause text;                         -- order the rows are copied into write ahead partitions
       |      sort_clause text;                            -- order the rows are copied in
       |      pexists boolean;                             -- table exists check
       |      unsorted_count bigint;
       |    BEGIN
       |      -- constants
       |      ${UserDataConfig.select(info,
                "partition_size" -> SftUserData.IntervalHours,
                "main_tablespace" -> SftUserData.MainTableSpace,
                "wa_tablespace" -> SftUserData.WriteAheadPartitionsTableSpace,
                "table_wa_logging" -> SftUserData.WalLogEnabled,
                "wa_sort_clause" -> SftUserData.WriteAheadSort)}
       |      partition_size := COALESCE(partition_size, ${SftUserData.IntervalHours.default});
       |      ${UserDataConfig.walLoggingClause("table_wa_logging")}
       |      ${UserDataConfig.flagClause("wa_sort_clause", SftUserData.WriteAheadSort, s" ORDER BY ${info.cols.sort}")}
       |      ${UserDataConfig.release}
       |
       |      main_cutoff := ${info.schema.quoted}.truncate_to_partition(cur_time, partition_size) - make_interval(hours => partition_size);
       |
       |      SELECT value from ${info.schema.quoted}.${SequenceTable.Name.quoted}
       |        WHERE type_name = ${literal(info.typeName)} INTO seq_val;
       |      write_partition := ${literal(info.tables.writeAhead.name.raw + "_")} || lpad(seq_val::text, 3, '0');
       |
       |      -- check for write ahead partitions and move the data into the time partitioned tables
       |      FOR write_ahead IN
       |        SELECT pg_class.relname AS name, pg_class.oid AS oid
       |          FROM pg_catalog.pg_inherits
       |          INNER JOIN pg_catalog.pg_class ON (pg_inherits.inhrelid = pg_class.oid)
       |          INNER JOIN pg_catalog.pg_namespace ON (pg_class.relnamespace = pg_namespace.oid)
       |          WHERE inhparent = ${info.tables.writeAhead.name.asRegclass}
       |          AND relname != write_partition
       |          AND NOT EXISTS (SELECT FROM ${info.tables.writeAheadRetirements.name.qualified} retired
       |            WHERE retired.partition_oid = pg_class.oid)
       |          ORDER BY name
       |      LOOP
       |
       |        RAISE INFO '% Checking write ahead table %', timeofday()::timestamp, write_ahead.name;
       |        -- lock parent tables up-front to avoid deadlocks when attaching children - this won't prevent reads or writes
       |        LOCK TABLE ONLY ${info.tables.writeAheadPartitions.name.qualified} IN SHARE UPDATE EXCLUSIVE MODE;
       |        LOCK TABLE ONLY ${info.tables.mainPartitions.name.qualified} IN SHARE UPDATE EXCLUSIVE MODE;
       |        LOCK TABLE ONLY ${info.tables.spillPartitions.name.qualified} IN SHARE UPDATE EXCLUSIVE MODE;
       |        -- Recheck after acquiring the parent locks: another migration may have retired this table.
       |        IF NOT EXISTS (SELECT FROM pg_class WHERE oid = write_ahead.oid)
       |          OR EXISTS (SELECT FROM ${info.tables.writeAheadRetirements.name.qualified} WHERE partition_oid = write_ahead.oid) THEN
       |          COMMIT;
       |          CONTINUE;
       |        END IF;
       |        -- get a lock on the table - this mode won't prevent reads but will prevent writes
       |        -- (there shouldn't be any writes though) and will synchronize this method
       |        EXECUTE 'LOCK TABLE ${info.schema.quoted}.' || quote_ident(write_ahead.name) ||
       |          ' IN SHARE ROW EXCLUSIVE MODE';
       |        -- Rotation may have reused a retired table since this loop enumerated the children.
       |        SELECT value FROM ${info.schema.quoted}.${SequenceTable.Name.quoted}
       |          WHERE type_name = ${literal(info.typeName)} INTO seq_val;
       |        IF write_ahead.name = ${literal(info.tables.writeAhead.name.raw + "_")} || lpad(seq_val::text, 3, '0') THEN
       |          COMMIT;
       |          CONTINUE;
       |        END IF;
       |        RAISE INFO '% Locked write ahead table % for migration', timeofday()::timestamp, write_ahead.name;
       |
       |        -- wait until the table doesn't contain any recent records
       |        EXECUTE 'SELECT EXISTS(SELECT 1 FROM ${info.schema.quoted}.' || quote_ident(write_ahead.name) ||
       |          ' WHERE ${info.cols.dtg.quoted} >= ' || quote_literal(${info.schema.quoted}.truncate_to_ten_minutes(cur_time)) || ')'
       |          INTO pexists;
       |
       |        IF pexists THEN
       |          -- should only happen if data is inserted with timestamps from the future
       |          RAISE NOTICE '% Skipping write ahead table % due to min date', timeofday()::timestamp, write_ahead.name;
       |        ELSE
       |          partition_end := '-infinity'::timestamp without time zone;
       |          LOOP
       |            -- find the range of dates in the write ahead partition
       |            EXECUTE 'SELECT min(${info.cols.dtg.quoted}) FROM ${info.schema.quoted}.' || quote_ident(write_ahead.name) ||
       |              ' WHERE ${info.cols.dtg.quoted} >= ' || quote_literal(partition_end) INTO min_dtg;
       |            EXIT WHEN min_dtg IS NULL;
       |
       |            -- calculate the partition bounds for the min date
       |            IF min_dtg < main_cutoff THEN
       |              partition_start := ${info.schema.quoted}.truncate_to_partition(min_dtg, partition_size);
       |              partition_end := partition_start + make_interval(hours => partition_size);
       |              partition_parent := ${info.tables.mainPartitions.name.asLiteral};
       |              partition_name := partition_parent || '_' || to_char(partition_start, 'YYYY_MM_DD_HH24');
       |              partition_tablespace := main_tablespace;
       |              -- main and spill partitions are always sorted, for the BRIN index
       |              sort_clause := ' ORDER BY ${info.cols.sort}';
       |              IF partition_tablespace IS NULL THEN
       |                index_tablespace := '';
       |                partition_tablespace := '${info.tables.mainPartitions.storage.opts}';
       |              ELSE
       |                index_tablespace := ' USING INDEX TABLESPACE '|| quote_ident(partition_tablespace);
       |                partition_tablespace := '${info.tables.mainPartitions.storage.opts} TABLESPACE ' ||
       |                  quote_ident(partition_tablespace);
       |              END IF;
       |
       |              -- check for existing partition and switch to spill table instead
       |              SELECT EXISTS(SELECT FROM pg_tables WHERE schemaname = ${info.schema.asLiteral} AND tablename = partition_name)
       |                INTO pexists;
       |              IF pexists THEN
       |                partition_parent := ${info.tables.spillPartitions.name.asLiteral};
       |                partition_name := partition_parent || '_' || to_char(partition_start, 'YYYY_MM_DD_HH24');
       |              END IF;
       |            ELSE
       |              partition_start := ${info.schema.quoted}.truncate_to_ten_minutes(min_dtg);
       |              partition_end := partition_start + INTERVAL '10 MINUTES';
       |              partition_parent := ${info.tables.writeAheadPartitions.name.asLiteral};
       |              partition_name := partition_parent || '_' || to_char(partition_start, 'YYYY_MM_DD_HH24_MI');
       |              partition_tablespace := wa_tablespace;
       |              -- write ahead partitions are sorted again when they're merged into a main partition
       |              sort_clause := wa_sort_clause;
       |              IF partition_tablespace IS NULL THEN
       |                index_tablespace := '';
       |                partition_tablespace := '${info.tables.writeAheadPartitions.storage.opts}';
       |              ELSE
       |                index_tablespace := ' USING INDEX TABLESPACE '|| quote_ident(partition_tablespace);
       |                partition_tablespace := '${info.tables.writeAheadPartitions.storage.opts} TABLESPACE ' ||
       |                  quote_ident(partition_tablespace);
       |              END IF;
       |            END IF;
       |
       |            RAISE INFO '% Writing to partition %', timeofday()::timestamp, partition_name;
       |
       |            SELECT EXISTS(SELECT FROM pg_tables WHERE schemaname = ${info.schema.asLiteral} AND tablename = partition_name)
       |              INTO pexists;
       |
       |            -- create the partition table if it doesn't exist
       |            -- note: normally the partition will not exist unless time-latent data was inserted
       |            -- we create it unattached so that it doesn't lock the _recent table on insert
       |            -- then we attach it after inserting the rows
       |            -- since this is all within a transaction it should all happen "at once"
       |            -- see https://www.postgresql.org/docs/13/ddl-partitioning.html#DDL-PARTITIONING-DECLARATIVE-MAINTENANCE
       |
       |            IF pexists THEN
       |              -- copy rows from write ahead table to partition table
       |              RAISE INFO '% Copying rows to partition %', timeofday()::timestamp, partition_name;
       |              EXECUTE 'INSERT INTO ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |                ' SELECT * FROM ' || quote_ident(write_ahead.name) ||
       |                '   WHERE ${info.cols.dtg.quoted} >= ' || quote_literal(partition_start) ||
       |                '     AND ${info.cols.dtg.quoted} < ' || quote_literal(partition_end) ||
       |                sort_clause ||
       |                '   ON CONFLICT DO NOTHING';
       |              GET DIAGNOSTICS unsorted_count := ROW_COUNT;
       |            ELSE
       |              RAISE INFO '% Creating partition with insert % (unattached)', timeofday()::timestamp, partition_name;
       |
       |              -- upper bounds are exclusive
       |              -- use "create table as" (vs create then insert) for performance benefits related to WAL skipping
       |              EXECUTE 'CREATE ' || table_wa_logging || 'TABLE ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |                partition_tablespace || ' AS SELECT * FROM ' || quote_ident(write_ahead.name) ||
       |                '   WHERE ${info.cols.dtg.quoted} >= ' || quote_literal(partition_start) ||
       |                '     AND ${info.cols.dtg.quoted} < ' || quote_literal(partition_end) ||
       |                sort_clause;
       |              GET DIAGNOSTICS unsorted_count := ROW_COUNT;
       |              EXECUTE 'ALTER TABLE ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |                ' ADD CONSTRAINT ' || quote_ident(partition_name || '_pkey') ||
       |                ' PRIMARY KEY (${info.cols.fid.quoted}, ${info.cols.dtg.quoted})' || index_tablespace ||
       |                -- mark any 'not null' columns, which is required in order to attach the partition to the parent
       |                ${info.setNotNull(s"format('%I.%I', ${info.schema.asLiteral}, partition_parent)::regclass")};
       |              -- creating a constraint allows it to be attached to the parent without any additional checks
       |              EXECUTE 'ALTER TABLE  ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |                ' ADD CONSTRAINT ' || quote_ident(partition_name || '_constraint') ||
       |                ' CHECK ( ${info.cols.dtg.quoted} >= ' || quote_literal(partition_start) ||
       |                ' AND ${info.cols.dtg.quoted} < ' || quote_literal(partition_end) || ' )';
       |            END IF;
       |            RAISE INFO '% Done writing % rows to partition %', timeofday()::timestamp, unsorted_count, partition_name;
       |
       |            IF partition_parent = ${info.tables.spillPartitions.name.asLiteral} THEN
       |              -- store record of unsorted row counts which could negatively impact BRIN index scans
       |              INSERT INTO ${info.tables.sortQueue.name.qualified}(partition_name, unsorted_count, enqueued)
       |                VALUES (partition_name, unsorted_count, now());
       |              RAISE NOTICE 'Inserting % rows into spill partition %, queries may be impacted',
       |                unsorted_count, partition_name;
       |            END IF;
       |
       |            -- attach the partition table to the parent
       |            IF NOT pexists THEN
       |              RAISE INFO '% Attaching partition % to parent', timeofday()::timestamp, partition_name;
       |              EXECUTE 'ALTER TABLE ${info.schema.quoted}.' || quote_ident(partition_parent) ||
       |                ' ATTACH PARTITION ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |                ' FOR VALUES FROM (' || quote_literal(partition_start) ||
       |                ') TO (' || quote_literal(partition_end) || ' );';
       |              -- once the table is attached we can drop the redundant constraint
       |              -- however, this requires ACCESS EXCLUSIVE - since constraints are only checked on inserts
       |              -- or updates, and partition tables are 'immutable' (only written to once), it shouldn't
       |              -- affect anything to leave it. note that for 'spill' tables, there may be some redundant checks
       |              -- EXECUTE 'ALTER TABLE ${info.schema.quoted}.' || quote_ident(partition_name) ||
       |              --  ' DROP CONSTRAINT ' || quote_ident(partition_name || '_constraint');
       |              RAISE NOTICE 'A partition has been created %', partition_name;
       |            END IF;
       |
       |            -- mark the partition to be analyzed in a separate thread
       |            INSERT INTO ${info.tables.analyzeQueue.name.qualified}(partition_name, enqueued)
       |              VALUES (partition_name, now());
       |          END LOOP;
       |
       |          -- Commit the copies and retirement marker together. Cleanup drops the originals,
       |          -- or rotation deletes them before reusing the table.
       |          INSERT INTO ${info.tables.writeAheadRetirements.name.qualified}(source_partition, partition_oid, enqueued)
       |            VALUES (${literal(info.schema.quoted + ".")} || quote_ident(write_ahead.name), write_ahead.oid, now());
       |
       |        END IF;
       |
       |        COMMIT; -- releases the lock
       |      END LOOP;
       |      CALL ${info.schema.quoted}.${CleanWriteAheadRetirements.name(info).quoted}();
       |    END;
       |  $$BODY$$;
       |""".stripMargin
  }
}
