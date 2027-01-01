.. _fsds_staging:

PostgreSQL Staging Store
========================

The staging store is a write-optimized data store that buffers features in PostgreSQL before they are exported
to the FileSystem data store. It is designed for workflows where streaming writers continually append data, and
scheduled jobs periodically export that data into Parquet files.

Features are partitioned using the same :ref:`partition schemes <fsds_partition_schemes>` as the FileSystem data
store, so that each partition in the staging store corresponds to exactly one partition in the FileSystem data store.
Each partition is stored in its own table, without any indices, and features are stored in a serialized format.
The data is only intended to be read once, when it is exported.

Lifecycle of a Partition
------------------------

1. The first write to a partition creates an **active** table for that partition.
2. To export a partition, the partition is **sealed**. Sealing waits for any writes that are in progress to
   complete, after which the sealed table will never change. Any subsequent writes to the partition will go to a
   new active table - writes are never blocked or rejected.
3. The sealed table is read, sorted, and written to the FileSystem data store.
4. The sealed table is **dropped**, which frees up the disk space.

A partition can have at most one sealed table at a time. Sealing a partition that is already sealed has no effect,
and returns the existing sealed table - this means that an export that fails part way through can be safely re-run.
Once the sealed table has been dropped, the partition can be sealed again in order to export any features that
have been written in the meantime.

.. warning::

  If an export fails after the data has been written to the FileSystem data store, but before the sealed
  table has been dropped, then re-running the export will write the data a second time. Exports should be
  idempotent, or should verify whether a table has already been exported before re-running. See
  :ref:`fsds_staging_duplicates` for details.

Installation
------------

The staging store is available in the ``geomesa-fs-staging`` module:

.. code-block:: xml

    <dependency>
      <groupId>org.locationtech.geomesa</groupId>
      <artifactId>geomesa-fs-staging_${scala.binary.version}</artifactId>
      <version>${geomesa.version}</version>
    </dependency>

The tables, view and functions used by the staging store are created in the configured database schema the first
time that ``createSchema`` is called, which requires permission to create objects in that schema. They are
versioned, and the installed version can be checked with ``SELECT geomesa_staging_version();``. Subsequent calls
to ``createSchema`` will only modify them in order to upgrade an older version, which must be done by the database
user that owns them.

Data Store Parameters
---------------------

The staging store is accessed through the standard GeoTools ``DataStoreFinder``, using the following parameters:

================================ ======== =================================================================================
Parameter                        Type     Description
================================ ======== =================================================================================
``dbtype *``                     String   Must be ``postgres-staging``
``host``                         String   Database host, default ``localhost``
``port``                         Integer  Database port, default ``5432``
``database *``                   String   Database name
``schema``                       String   Database schema, default ``public``. The schema must already exist
``user *``                       String   Database user
``passwd``                       String   Database password
``max connections``              Integer  Maximum number of open database connections, default ``10``
``staging.write.batch.size``     Integer  Number of features to buffer in a writer before they are flushed to the database,
                                          default ``10000``
``staging.write.flush.interval`` Duration Interval at which buffered features are flushed to the database, regardless of
                                          the batch size, default ``1 second``. Use ``Inf`` to disable
``staging.export.work.mem``      String   Value for the PostgreSQL ``work_mem`` setting used when sorting a partition for
                                          export, for example ``1GB``. By default, the database setting is used
================================ ======== =================================================================================

Parameters marked with ``*`` are required.

Schema Configuration
--------------------

Schemas are configured through user data in the ``SimpleFeatureType``, which must be set before calling
``createSchema``. Other than the tablespace and the storage, the configuration can not be changed once the schema
has been created - see :ref:`fsds_staging_update_schema`.

``geomesa.fs.scheme``
^^^^^^^^^^^^^^^^^^^^^

The partition schemes to use, comma-separated. This is the same key and syntax that is used by the FileSystem
data store - see :ref:`fsds_partition_schemes`. At least one date-based scheme is required. The attributes used
for partitioning must not be null.

.. code-block:: java

    sft.getUserData().put("geomesa.fs.scheme", "daily,z2:bits=4");

``geomesa.staging.sort``
^^^^^^^^^^^^^^^^^^^^^^^^

An ECQL expression that is used to sort the features in a partition when they are exported. The expression is
evaluated against each feature when it is written, and the result is stored alongside the feature. The expression
must evaluate to a string, number, date, or byte array.

By default, features are sorted by their Z3 value, i.e. ``z3_bytes(geom, dtg)``, or by their XZ3 value if the
default geometry is not a point, i.e. ``xz3_bytes(geom, dtg)``. If the feature type does not have a geometry, then
features are sorted by date. Use an empty string to disable sorting.

.. code-block:: java

    sft.getUserData().put("geomesa.staging.sort", "name");

``geomesa.staging.durability``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Controls the trade-off between write throughput and durability. See :ref:`fsds_staging_durability` for guidance
on choosing a value.

============= =========================================================================================================
Value         Description
============= =========================================================================================================
``sync``      Writes are flushed to disk before they return. Nothing is lost if the database crashes
``async``     The default. Writes may return before they are flushed to disk. If the database crashes, the most recent
              writes (generally less than a second) may be lost
``unlogged``  Tables are not written to the write-ahead log. If the database crashes, all data that has not been
              exported will be lost. Tables are not replicated to standby servers
============= =========================================================================================================

``geomesa.staging.compression``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Controls whether large features (generally those over 2kB) are compressed. Smaller features are never compressed.

========= ==========================================================================================================
Value     Description
========= ==========================================================================================================
``none``  The default. Features are not compressed, which is the fastest option but uses the most disk space
``lz4``   Features are compressed with LZ4. Requires PostgreSQL 14 or later, built with LZ4 support. If LZ4 is not
          available, creating the schema will fail
``pglz``  Features are compressed with the built-in PostgreSQL compression, which is slower than LZ4
========= ==========================================================================================================

``geomesa.staging.tablespace``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The tablespace used for the tables that hold the staged features. By default, tables are created in the default
tablespace of the database. Since staged features are written once, read once and then dropped, it may be
beneficial to keep them on a separate, fast disk.

The tablespace must already exist in the database, and the database user must have permission to create tables
in it.

.. code-block:: java

    sft.getUserData().put("geomesa.staging.tablespace", "fasttablespace");

The tablespace can be changed after the schema has been created, by calling ``updateSchema``. Use an empty string
to go back to the default tablespace. Changes are only applied to new tables - existing tables will stay in their
current tablespace until they are exported and dropped.

``geomesa.staging.storage``
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Where a staged feature is stored in its table. A feature is serialized into a single value, and by default
PostgreSQL moves a value larger than about 2kB out of the table's rows. The size that counts is the size of the
feature after it has been compressed, if ``geomesa.staging.compression`` is set.

============ =======================================================================================================
Value        Description
============ =======================================================================================================
``external`` The default. Features that are over about 2kB, after any compression, are stored out of line. Sorting
             a partition for export moves only the sort key of each of those features, so it needs little memory,
             but the sorted features are then fetched one at a time. A partition that does not fit in the
             database's memory is read with a random read per feature
``inline``   Features are kept in the table's rows where they fit, generally up to about 8kB after any
             compression, so a partition is read sequentially. Sorting moves whole features: set
             ``staging.export.work.mem`` high enough to hold a partition, or the sort will spill to disk. Features
             that do not fit in a row are stored out of line
============ =======================================================================================================

.. code-block:: java

    sft.getUserData().put("geomesa.staging.storage", "inline");

Use ``inline`` when the stored features are a few kB each and a partition is larger than the memory available to
the database. If features are compressed to less than about 2kB, they are already kept in the table's rows, and
``inline`` will not make a difference. The storage does not change whether features are compressed: in both
cases, features over about 2kB are compressed with the configured compression, if any.

.. note::

    The values describe where a feature is placed, and are not PostgreSQL column storage modes. In particular,
    ``external`` is not the same as ``STORAGE EXTERNAL``.

Like the tablespace, the storage can be changed after the schema has been created, by calling ``updateSchema``.
Changes are only applied to new tables. Calling ``createSchema`` for a schema that already exists does not change
its storage.

.. _fsds_staging_update_schema:

Updating Schemas
----------------

Schemas can be updated through the standard GeoTools ``updateSchema`` method. As features are serialized by
attribute position, updates are restricted to changes that are compatible with the features that have already been
staged:

* New attributes can be added to the end of the feature type. Features that were written before the update will
  be exported with null values for the new attributes.
* Attributes can be renamed, except for attributes that are used by a partition scheme. If a renamed attribute is
  used in the sort expression, the expression will be updated automatically.
* The tablespace and the storage can be changed, which will only affect new tables.

Removing attributes, re-ordering attributes, changing the type of an attribute, renaming the feature type, and
changing the partition schemes, sort, durability or compression are not supported. Any staging configuration that
is not set in the updated feature type will keep its existing value.

.. code-block:: java

    SimpleFeatureType existing = ds.getSchema("my-type");
    SimpleFeatureTypeBuilder builder = new SimpleFeatureTypeBuilder();
    builder.init(existing);
    builder.add("my-new-attribute", String.class);
    SimpleFeatureType update = builder.buildFeatureType();
    update.getUserData().putAll(existing.getUserData());
    ds.updateSchema("my-type", update);

Exports always use the latest schema. However, existing writers, and any other data store instances that have
already loaded the schema, will continue to write features using the old schema until they are re-created. Those
features will still be exported correctly, but will not have values for any new attributes. In order to start
writing new attributes, restart any clients after updating the schema.

.. note::

    The staging store only updates its own schema. The corresponding schema in the FileSystem data store must be
    updated separately, before exporting any features that use the updated schema.

Writing Features
----------------

Features are written through the standard GeoTools API, using ``getFeatureWriterAppend`` or
``SimpleFeatureStore.addFeatures``. Feature IDs are generated as random UUIDs, unless ``Hints.USE_PROVIDED_FID``
or ``Hints.PROVIDED_FID`` is set in the feature user data.

Features are buffered in memory, and written to the database when the writer is closed, when the number of
buffered features reaches the configured batch size, or when the configured flush interval has elapsed. Each
flush is a single database transaction. If a flush fails, the features in that flush are discarded and an
``IOException`` is thrown - since features are buffered, the exception may be thrown by a later call to
``write`` or ``close``. Writers that need to control when data is persisted can use ``StagingDataStore.getWriter``,
which returns a thread-safe writer with a ``flush`` method. That writer can also track the offsets of the
features it writes - see :ref:`fsds_staging_offsets`.

The staging store does not support queries, transactions, or updating or deleting features.

.. _fsds_staging_offsets:

Tracking Source Offsets
-----------------------

When features are read from an ordered source, such as a Kafka topic, the staging store can track the offsets
that have been written. The offsets are persisted in the same database transaction as the features, so the
persisted offset always matches the features that are in the database - even if the writer or the database fails.
This allows a writer to resume reading from its source without losing or duplicating any features.

To track offsets, use ``StagingDataStore.getWriter``, and pass the source and offset along with each feature. The
source can be any string that identifies an ordered stream, for example a Kafka topic and partition. The offsets
for a source must be written in increasing order.

Use ``StagingWriter.getOffsets`` to get the last offset that was persisted for each source, and resume
reading from the following offset. A source that does not have a persisted offset must be read from the
beginning. ``getOffsets`` must be called before the first feature with an offset is written, and again after any
failed flush that included offsets - until then, writing a feature with an offset will throw an ``IOException``.
It should also be called whenever the sources may have been written by another writer, for example when Kafka
partitions are assigned. Any features with offsets that are buffered must be flushed first, or ``getOffsets``
will throw an ``IllegalStateException``.

The writer remembers the offsets that it read, and its next flush will fail unless they are still the ones in the
database, so the offsets that are read are always the ones that the following writes are checked against.

The offsets that are tracked by the source itself, such as the committed offsets for a Kafka consumer group,
should not be used. For Kafka, do not commit offsets to the consumer group (disable ``enable.auto.commit``), and
set ``auto.offset.reset`` to ``earliest``, so that a source without a persisted offset is read from the beginning.

The offsets are stored in the ``geomesa_staging_offsets`` table, which can be queried directly in order to
monitor them.

.. code-block:: scala

    import org.locationtech.geomesa.fs.staging.StagingDataStore
    import org.locationtech.geomesa.fs.staging.StagingWriter.OffsetConflictException

    val store = DataStoreFinder.getDataStore(params).asInstanceOf[StagingDataStore]
    val writer = store.getWriter("my-type")

    def source(topic: String, partition: Int): String = s"$topic-$partition"

    // seek each assigned partition to the offset following the last one that was persisted, for example
    // in ConsumerRebalanceListener.onPartitionsAssigned
    def seek(): Unit = {
      // any buffered features must be flushed before the offsets can be read - if the flush fails, then
      // the features are discarded, and will be re-read from the persisted offsets
      try { writer.flush() } catch {
        case e: IOException => logger.warn("Error flushing features:", e)
      }
      val offsets = writer.getOffsets()
      consumer.assignment().forEach { tp =>
        offsets.get(source(tp.topic, tp.partition)) match {
          case Some(offset) => consumer.seek(tp, offset + 1)
          case None => consumer.seekToBeginning(Collections.singleton(tp))
        }
      }
    }

    seek()
    while (running) {
      try {
        consumer.poll(timeout).forEach { record =>
          writer.write(toFeature(record), source(record.topic, record.partition), record.offset)
        }
      } catch {
        case e: IOException =>
          // the features that were buffered have been discarded - start over from the persisted offsets
          seek()
      }
    }

If a flush fails for any reason, then none of the features or offsets in that flush are persisted. The source
should be re-read starting after the persisted offsets, as shown above.

A flush will fail with an ``OffsetConflictException`` if the offset that is persisted for one of its sources is
not the one that the writer last persisted or read. The possible causes, which are described in the exception
message, are:

* The offsets being written are not newer than the offset that the writer last persisted or read. This means
  that the source was not read starting after the offset returned by ``getOffsets``.
* The persisted offset is ahead of what the writer expected. This means that another writer has written
  features from the same source, which can happen with Kafka if a consumer keeps writing after its partitions
  have been assigned to another consumer. Failing the flush prevents those features from being duplicated. To
  avoid unnecessary conflicts, flush the writer when partitions are revoked.
* The persisted offset is behind what the writer expected, or is missing. This means that the database has lost
  writes that were committed, for example after a crash with ``async`` durability, a fail-over to a standby
  that was behind, or a restore from a backup. Failing the flush prevents the lost features from being skipped.

The recovery is the same in each case, and is the same as for any other failure: re-read the source starting
after the persisted offsets. The exception also has the offset that the writer expected and the offset that
was found.

Since writes are checked against the last offset that a writer persisted or read, only one writer at a time
can write features from a source, even if the writers do not write the same offsets.

.. note::

  Tracking offsets ensures that each feature is written to the staging store exactly once when using ``sync``
  or ``async`` durability. With ``unlogged`` durability, the features in the staging store are lost if the
  database crashes, but the persisted offsets are not, so those features will not be re-read.

Exporting Partitions
--------------------

Partitions are exported through methods on the ``StagingDataStore`` class:

.. code-block:: scala

    import org.geotools.api.data.DataStoreFinder
    import org.locationtech.geomesa.fs.staging.StagingDataStore
    import org.locationtech.geomesa.utils.io.WithClose

    val store = DataStoreFinder.getDataStore(params).asInstanceOf[StagingDataStore]

    // lists the tables for each partition, along with their state, time bounds and size on disk
    store.getPartitions("my-type").filter(p => !p.isSealed).foreach { p =>
      // waits for any in-progress writes to complete, and returns the name of the sealed table
      store.seal("my-type", p.partition).foreach { table =>
        // features are returned in sorted order
        WithClose(store.read("my-type", p.partition)) { features =>
          // write the features to the FileSystem data store (elided)
        }
        // drops the table that was exported
        if (!store.drop("my-type", p.partition, table)) {
          // the table was already dropped by another process, so this export is a duplicate (elided)
        }
      }
    }

Multiple partitions can be exported in parallel.

Since features are exported in sorted order, the sort expression can be declared when writing them to the FileSystem
data store, so that the exported files do not need to be sorted again when they are compacted. See
:ref:`fsds_sorting` for details.

.. _fsds_staging_duplicates:

Preventing Duplicate Exports
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A partition should only be exported by one process at a time. However, if an export fails or stalls and is
re-tried, then the same sealed table may end up being exported more than once. The staging store provides two
safeguards:

* A sealed table is never re-used, and its name is unique within the database schema. The name of the sealed
  table, as returned by ``seal``, can be used to identify an export.
* ``drop`` requires the name of the table that was exported, and only succeeds if that table is still the sealed
  table for the partition. An export can never drop a table that it did not read, and only one export will
  successfully drop a given table. If ``drop`` returns ``false``, then another process has already exported and
  dropped the table, and the files written by the current export should be removed.

When exporting to the FileSystem data store, the name of the sealed table can be used as an identifier when
registering the exported files, with ``FileSystemStorage.metadata.register(id, files)``. The identifier
should be prefixed so that it does not conflict with other table properties, and so that it is unique across
any other databases that are exported to the same table. The identifier is recorded atomically with the files,
and a given identifier can only be registered once, even by concurrent processes - a second registration fails
with a ``DuplicateRegistrationException``, without adding any files. An export would generally:

1. Seal the partition, to get the name of the sealed table.
2. Read the sealed table, write the data files, and register them using the identifier for the sealed table.
   If the registration fails with a ``DuplicateRegistrationException``, then the table has already been
   exported, so discard the files and continue on to the next step.
3. Drop the sealed table.
4. Once the table has been dropped, remove the identifier from the properties of the FileSystem data store
   table, so that they do not accumulate.

Note that the identifier must not be removed until the sealed table has been dropped, as otherwise a re-try
would be able to register the table again.

.. _fsds_staging_sql:

Managing Partitions with SQL
----------------------------

Partitions can be listed, sealed and dropped directly in the database, using the following SQL. Note that
reading the features in a partition must be done through the ``StagingDataStore``, as features are stored in a
serialized format.

Partitions are identified by a JSON string, in the same format that is used by the FileSystem data store. The
JSON is an array containing the name and value of each partition scheme, for example:

.. code-block:: json

    [{"name":"days:attribute=dtg","value":"2026-01-01"},{"name":"z2:attribute=geom:bits=4","value":"3"}]

The order of the elements in the array, and the formatting of the JSON, are not significant.

Listing Partitions
^^^^^^^^^^^^^^^^^^

The ``geomesa_staging_partitions`` view lists the table(s) for each partition:

.. code-block:: sql

    SELECT * FROM geomesa_staging_partitions WHERE type_name = 'my-type';

==================== ===================================================================================
Column               Description
==================== ===================================================================================
``type_name``        The name of the feature type
``partition``        The partition, as JSON
``state``            ``active`` for the table that is being written to, or ``sealed`` for a table that
                     is ready to be exported
``table_name``       The name of the table containing the features
``partition_start``  The start of the time period covered by the partition, inclusive
``partition_end``    The end of the time period covered by the partition, exclusive
``created``          The time that the table was created
``sealed``           The time that the table was sealed, if it has been sealed
``size_bytes``       The size of the table on disk
==================== ===================================================================================

Sealing a Partition
^^^^^^^^^^^^^^^^^^^

The ``geomesa_staging_seal`` function seals the active table for a partition. It takes the name of the feature
type and the partition, and returns the name of the sealed table, or ``NULL`` if the partition does not have
any data to export. The function will wait for any writes that are in progress to complete.

.. code-block:: sql

    SELECT geomesa_staging_seal('my-type', '[{"name":"days:attribute=dtg","value":"2026-01-01"}]');

.. warning::

  Only one partition can be sealed per transaction. Sealing a second partition in the same transaction, or
  sealing multiple partitions in a single statement (for example, by selecting from the
  ``geomesa_staging_partitions`` view), will fail with an error. To seal multiple partitions, seal each one in
  a separate statement, and commit after each one.

Dropping a Partition
^^^^^^^^^^^^^^^^^^^^

The ``geomesa_staging_drop`` function drops the sealed table for a partition, after it has been exported. It
takes the name of the feature type, the partition, and the name of the sealed table that was exported (as
returned by ``geomesa_staging_seal``). It returns the name of the table that was dropped, or ``NULL`` if that
table is not the sealed table for the partition - for example, if it has already been dropped. Tables that have
not been sealed are never dropped.

.. code-block:: sql

    SELECT geomesa_staging_drop('my-type', '[{"name":"days:attribute=dtg","value":"2026-01-01"}]', 'my_type_s42');

.. _fsds_staging_tuning:

Tuning for Throughput
---------------------

The staging store is built to maximize write throughput: features are bulk-loaded using the PostgreSQL binary
``COPY`` protocol, each flush is a single transaction, tables do not have indices, constraints or auto-vacuum, and
sealing a partition is coordinated with in-memory advisory locks instead of row locks. The following
recommendations cover the things that depend on the deployment.

.. _fsds_staging_durability:

Durability
^^^^^^^^^^

The durability setting generally has the largest impact on write throughput.

* Use ``async`` (the default) in most cases. This provides most of the benefit for small, frequent batches, and
  limits the data lost in a crash to the most recent writes. If offsets are being tracked (see
  :ref:`fsds_staging_offsets`), then nothing is lost, as the offsets for those writes are lost along with them,
  and a writer will fail its next flush if the offsets that it persisted are no longer in the database. The one
  exception is if the first write for a source is lost, and the writer is then restarted or re-reads its
  offsets with ``getOffsets``, as there is then nothing to indicate where the source had been read to. To
  handle this, always read a source that does not have a persisted offset from the beginning, and not from the
  offsets tracked by the source itself.
* Use ``unlogged`` only if the writers are able to detect that the database has crashed, and are able to replay
  their source from the last data that was exported. This skips the write-ahead log entirely, which makes writes
  faster, but after a database crash all the staging tables will be empty. The staging store does not track
  which data has been exported, and offset tracking does not account for the lost data.
* Use ``sync`` only if no data can be lost.

Unlogged tables are not replicated, so they will not be available on a standby server after a fail-over.

Partition Schemes
^^^^^^^^^^^^^^^^^

Each flush has a fixed cost for every partition that it writes to. A partition scheme that spreads a batch of
features across hundreds of partitions will turn one large bulk load into hundreds of small ones, which is much
slower. Additionally, each partition is a separate table, and PostgreSQL slows down as the number of tables grows
into the thousands.

* Choose partition schemes so that a single flush writes to a small number of partitions, and so that each
  partition holds roughly one output file's worth of data.
* Avoid high-precision spatial schemes, and attribute schemes on attributes with many distinct values.
* Keep the total number of tables in the low thousands. The number of tables is the number of partitions that are
  being written to, plus the number of sealed partitions that have not yet been dropped.
* If multiple writers are contending on a single partition, a hash scheme with a small number of buckets can be
  used to spread out the writes. This increases the number of partitions per flush, so only add one if contention
  has been measured.

Writers
^^^^^^^

* Larger batches are faster. Increase ``staging.write.batch.size`` and ``staging.write.flush.interval`` as far as
  latency and memory allow - buffered features are lost if the writer process fails.
* Use one long-lived writer per input stream, instead of creating a writer for each batch of features.
* Each flush uses one database connection, and each export uses one connection for its duration. Set
  ``max connections`` to at least the number of concurrent writers plus the number of concurrent exports.

Exports
^^^^^^^

* Features are sorted by the database when a partition is read. Set ``staging.export.work.mem`` to be larger than
  the largest partition, so that the sort happens in memory instead of spilling to disk. Each concurrent export
  can use this much memory, so the database server needs enough memory for the size of a partition multiplied by
  the number of concurrent exports.
* Limit the number of concurrent exports, so that they do not starve the writers of disk I/O.
* Seal partitions based on their size as well as on a schedule, so that a busy partition does not grow larger than
  can be sorted in memory. The ``size_bytes`` column in the ``geomesa_staging_partitions`` view can be used to
  find large partitions.
* Data that arrives late will create new, small tables for partitions that have already been exported. Schedule
  exports for older partitions as well as the current one, so that these tables do not accumulate.

Database Settings
^^^^^^^^^^^^^^^^^

* When using ``sync`` or ``async`` durability, increase ``max_wal_size`` and ``checkpoint_timeout`` so that
  sustained writes do not trigger continual checkpoints.
* Each flush takes several locks for every partition that it writes to. If a single flush can write to many
  partitions, increase ``max_locks_per_transaction``.
* Tables are continually created and dropped, which generates dead rows in the PostgreSQL system catalogs. Avoid
  long-running transactions in the same database, as they prevent these rows from being cleaned up.
* By default, large features are stored uncompressed, in order to avoid the cost of compressing them. Size the
  disk for the uncompressed data that will accumulate between exports, or set ``geomesa.staging.compression`` to
  ``lz4`` to trade some write throughput for disk space.
