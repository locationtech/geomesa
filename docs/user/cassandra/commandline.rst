.. _cassandra_tools:

Cassandra Command-Line Tools
============================

The GeoMesa Cassandra distribution includes a set of command-line tools for feature
management, ingest, export and debugging.

To install the tools, see :ref:`setting_up_cassandra_commandline`.

Once installed, the tools should be available through the command ``geomesa-cassandra``::

    $ geomesa-cassandra
    INFO  Usage: geomesa-cassandra [command] [command options]
      Commands:
        ...

All Cassandra commands are described in the common tools chapter :doc:`/user/cli/index`.

General Arguments
-----------------

Most commands require you to specify the connection to Cassandra. This generally includes a contact point,
local datacenter, key space, username and password. Specify the contact point and key space with ``--contact-point`` and
``--key-space`` (or ``-P`` and ``-k``), and the local datacenter of the contact point with ``--local-datacenter``
(e.g. ``datacenter1``, which is the default for a new Cassandra installation). Specify the username and password with ``--user`` and ``--password``
(or ``-u`` and ``-p``). In order to avoid plaintext passwords in the bash history
and process list, the password argument may be omitted, which will trigger a prompt for it later.

The consistency level used for reads can be set with ``--consistency`` (e.g. ``LOCAL_QUORUM``), which corresponds to the
data store parameter ``cassandra.query.consistency``. See :ref:`cassandra_parameters` for the accepted values.

.. _cassandra_stats:

Statistics
----------

The Cassandra data store caches statistics in a separate table, ``<catalog>_stats``. How the statistics are kept up to
date is configured per schema, through the user data key ``geomesa.cassandra.stats.update``:

* ``ingest`` (the default for new schemas): statistics are updated when features are written or deleted through
  GeoMesa, and the ``stats-analyze`` command, described below, re-calculates them from the data.
* ``analyze``: statistics are only calculated by ``stats-analyze``. They are a snapshot of the data at that time.

The setting can be changed with ``updateSchema``. For example:

.. code-block:: java

    SimpleFeatureType sft = SimpleFeatureTypes.copy(dataStore.getSchema("mySchema"));
    sft.getUserData().put("geomesa.cassandra.stats.update", "analyze");
    dataStore.updateSchema("mySchema", sft);

If the setting isn't included in a schema update, the existing value is kept. Values are case-insensitive.

Updates on ingest are only applied once a schema has complete statistics, which is recorded in a second table,
``<catalog>_stats_state``. New schemas start with complete (i.e. empty) statistics. Schemas created or analyzed with an
earlier version of GeoMesa, switched from ``analyze`` to ``ingest``, or with statistics newly enabled, have no cached
statistics, or are missing recent changes, until ``stats-analyze`` is run once with the ``ingest`` setting, after which
updates on ingest apply. An analysis of a schema with the ``analyze`` setting doesn't enable updates on ingest, even if
the setting is changed while the analysis is running.

A feature writer that is opened before the statistics are complete (e.g. an ingest that is already running) doesn't
track the features it writes or deletes. It checks the statistics again when it is flushed, and only counts the
changes after that. Changes in between are not reflected until the next ``stats-analyze``.

To change a schema, stop the feature writers (see :ref:`cli_update_schema`), update the schema, and re-open them.
Other long-running processes that write to the schema, such as GeoServer, should re-open their data store as well,
also after a schema is removed and created again with the same name: each data store instance caches the schema used
to read and write the statistics, and fails to update statistics of attributes that it doesn't know about. A writer
that was opened before a schema update stops updating the statistics, and logs a warning, if the update renamed the
schema or its attributes, switched it to ``analyze``, or disabled statistics. Updates that keep the existing
attributes, e.g. appending attributes or adding an index, don't affect open writers. Renaming a schema or its
attributes moves the statistics, which are still updated on ingest afterwards, unless the rename fails part way or the
new name already had statistics - in which case updates on ingest stop until ``stats-analyze`` is run. Statistics added
to existing attributes by a schema update (e.g. through a new attribute index, or ``keep-stats``) only include the
features written afterwards, until the next ``stats-analyze``. For exact values after a schema update, run
``stats-analyze`` while the schema isn't being written to.

If a schema has a feature expiration (see :ref:`cassandra_feature_expiry`), its statistics expire along with the
features, with both settings. The statistics are divided into time slices, based on when each feature expires, and each
slice is removed once all of the features in it have expired. A slice covers 1/30th of the configured time-to-live
(e.g. one day for ``30 days``), but at least 10 minutes, so statistics may still include features that expired up to
that long ago. Features that expire later than the configured time-to-live, i.e. if the expiration is based on an
attribute with a date in the future, use longer slices. As with any other change, it may take up to 10 minutes until a
data store that has already read a statistic returns the updated value. This can be changed through the system property
``geomesa.metadata.expiry``, which doesn't affect the length of the slices.

Statistics updated on ingest are approximate, as with the other data stores:

* Deleted features are removed from the count, top-k and histograms, but not from the frequencies (used to estimate
  the number of features matching an attribute value), and the bounds (min/max values) never shrink.
* Updating a feature, or writing a feature with an existing ID, counts it again.
* Features that are changed without going through GeoMesa are not reflected.
* After adding, changing or removing the feature expiration of a schema, existing statistics keep the expiration that
  they were stored with. For exact values, run ``stats-analyze`` after the change. If the expiration was removed, the
  analyzed statistics don't expire, although features that were written with a time-to-live still do.
* Updates are merged into the stored statistics by reading and re-writing them. Writes through one data store instance
  are serialized, but if several processes (e.g. GeoServer and the command-line tools) write to the same schema at the
  same time, an update may occasionally be lost. This is more likely if they are in different datacenters, as each of
  them only sees the updates of the other once they have been replicated.
* Running ``stats-analyze`` while features are being written may miss or double count the features written during
  the analysis. For exact values, run it while the schema isn't being written to.
* Cassandra may take some time to apply changes to all replicas. With the default consistency level (``LOCAL_ONE``),
  running ``stats-analyze`` right after writing or deleting features may miss new features or count deleted ones, and
  deleting the same features twice in quick succession may subtract them twice. To avoid this within a datacenter, use
  ``LOCAL_QUORUM`` for both reads and writes, through the default consistency level of the driver (see
  :doc:`/user/cassandra/configuration`). Across datacenters, wait until the changes have been replicated.
* Errors updating the statistics are logged, and don't fail the feature write. The update is not retried, and some
  of its values may already have been written. If the statistics table is lost, updates fail until ``stats-analyze``
  is run.
* If ``stats-analyze`` fails after it started writing the statistics, updates on ingest stop until it is run again
  successfully.
* Each flush or close of a feature writer reads the stored statistics and then writes them back, at ``LOCAL_QUORUM``,
  with up to 32 requests in flight. Writing features in many small transactions (e.g. single-feature WFS-T inserts)
  adds this overhead to each of them, and while an update waits for a slow replica, other updates of the same schema
  through the same data store instance wait as well. If features expire, the statistics of each time slice with
  changes are read and written, so ingesting features with a wide range of expiration dates adds more overhead. Use
  the ``analyze`` setting for schemas where this matters.

Re-run ``stats-analyze`` to replace the statistics with exact values, e.g. after large deletes or updates. Until a
schema has been analyzed or updated, no cached statistics are available for it.

Cached statistics are used, for example, for layer bounds and feature counts in GeoServer, and by the
``stats-bounds``, ``stats-count``, ``stats-histogram`` and ``stats-top-k`` commands, described in :ref:`cli_analytic`.
Those commands can also calculate the statistics by running a query against the data, using the ``--no-cache``
argument.

For ``stats-top-k``, ``-k`` sets the number of top values to show, so the key space must be specified with the long
form ``--key-space``.

``stats-analyze``
^^^^^^^^^^^^^^^^^

Calculates the statistics of a schema by reading all of its data, and stores them in the stats table, replacing any
previous values. Once a schema has been analyzed, its statistics are also updated on ingest, unless it is configured
with ``geomesa.cassandra.stats.update=analyze``. Statistics are not calculated for schemas that have statistics
disabled through ``geomesa.stats.enable``.

======================== =========================================================
Argument                 Description
======================== =========================================================
``-c, --catalog *``      The catalog table containing schema metadata
``-f, --feature-name *`` The name of the schema
======================== =========================================================
