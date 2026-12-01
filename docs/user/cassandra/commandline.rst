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

Statistics
----------

The ``stats-bounds``, ``stats-count``, ``stats-histogram`` and ``stats-top-k`` commands are described in
:ref:`cli_analytic`. The Cassandra data store does not cache statistics yet, so these commands need the ``--no-cache``
argument, which calculates the statistics by running a query against the data. Without it, they report that no
statistics are available.

For ``stats-top-k``, ``-k`` sets the number of top values to show, so the key space must be specified with the long
form ``--key-space``.
