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

The Cassandra data store caches statistics in a separate table, ``<catalog>_stats``. Currently, cached statistics are
only calculated by the ``stats-analyze`` command, described below, and they are not updated when features are written
or deleted. Until a schema has been analyzed, no cached statistics are available for it. Once analyzed, the statistics
are a snapshot of the data at that time, and they get out of date as the data changes, including when features
expire (see :ref:`cassandra_feature_expiry`). To keep them current, re-run ``stats-analyze`` after loading or
deleting data, or periodically, e.g. through ``cron``.

Cached statistics are used, for example, for layer bounds and feature counts in GeoServer, and by the
``stats-bounds``, ``stats-count``, ``stats-histogram`` and ``stats-top-k`` commands, described in :ref:`cli_analytic`.
Those commands can also calculate the statistics by running a query against the data, using the ``--no-cache``
argument.

For ``stats-top-k``, ``-k`` sets the number of top values to show, so the key space must be specified with the long
form ``--key-space``.

``stats-analyze``
^^^^^^^^^^^^^^^^^

Calculates the statistics of a schema by reading all of its data, and stores them in the stats table, replacing any
previous values. Statistics are not calculated for schemas that have statistics disabled through
``geomesa.stats.enable``.

======================== =========================================================
Argument                 Description
======================== =========================================================
``-c, --catalog *``      The catalog table containing schema metadata
``-f, --feature-name *`` The name of the schema
======================== =========================================================
