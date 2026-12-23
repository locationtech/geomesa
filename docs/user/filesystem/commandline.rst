.. _fsds_tools:

FileSystem Command-Line Tools
=============================

The GeoMesa FileSystem distribution includes a set of command-line tools for feature
management, ingest, export and debugging.

To install the tools, see :ref:`setting_up_fsds_commandline`.

Once installed, the tools should be available through the command ``geomesa-fs``::

    $ geomesa-fs
    INFO  Usage: geomesa-fs [command] [command options]
      Commands:
        ...

Commands that are common to multiple back ends are described in :doc:`/user/cli/index`. The commands
here are FileSystem-specific.

.. note::

    You may need to add additional dependencies to the GeoMesa classpath, depending on the Iceberg catalog implementation being
    used.

General Arguments
-----------------

Most commands require the ``--path`` argument, to specify the root storage path. Configuration properties can
be passed in using ``--config`` or ``--config-file``, which can be used to specify e.g. s3-related properties.

The ``--auths`` argument corresponds to the data store parameter ``geomesa.security.auths``. See
:ref:`data_security` for more information.

Commands
--------

.. _fsds_compact_command:

``compact``
^^^^^^^^^^^

Compact one or more filesystem partitions. This will merge multiple files into fewer, larger files, which may
provide better query performance. See :ref:`fsds_compactions` for details on the available options.

======================== ====================================================================================
Argument                 Description
======================== ====================================================================================
``-p, --path *``         The filesystem root path used to store data
``-f, --feature-name *`` The name of the schema
``--partitions``         Partitions to compact (omit to compact all partitions)
``-t, --threads``        Number of threads to use for compaction
``--sort-by``            ECQL expression used to sort the features in each file
``--max-files``          Max number of files to compact at once in each partition, by default ``100``
``--delete-threshold``   Always re-write files where the fraction of deleted features is greater than this
                         threshold, from ``0`` to ``1``, by default ``0.1``
``--idle-time``          Only merge small files of a similar size in partitions that have been added to more
                         recently than this, e.g. ``2 days``
======================== ====================================================================================

Each run does a limited amount of work in each partition. The command will indicate how many partitions had files
compacted, and it can be run again to continue, until it reports that nothing was compacted.

When using ``--sort-by``, the memory used for sorting is divided between the threads, see :ref:`fsds_sorting`.

``generate-partition-filters``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Calculate filters that exactly match partitions. This can be used to facilitate exports from another system
directly into the appropriate partition directory.

======================== =========================================================
Argument                 Description
======================== =========================================================
``-p, --path *``         The filesystem root path used to store data
``-f, --feature-name *`` The name of the schema
``--date``               A date literal used to determine the partitions to operate on
``--partitions``         Partitions to operate on
``--no-header``          Suppress the column headers in the output
======================== =========================================================

At least one of ``--date`` or ``--partitions`` must be specified, to select the partitions being operated on.

The results will be output in tab-delimited text, containing the partition name and the associated filter.

``get-files``
^^^^^^^^^^^^^

Displays the files for one or more filesystem partitions.

======================== =========================================================
Argument                 Description
======================== =========================================================
``-p, --path *``         The filesystem root path used to store data
``-f, --feature-name *`` The name of the schema
``--partition``          Partitions to list (omit to list all partitions)
``--partition-file``     A file containing partitions to list, one per line (omit to list all partitions)
``-q, --cql``            CQL predicate to determine the partitions to operate on
======================== =========================================================

``get-partitions``
^^^^^^^^^^^^^^^^^^

Displays the partitions for a given filesystem store.

======================== =============================================================
Argument                 Description
======================== =============================================================
``-p, --path *``         The filesystem root path used to store data
``-f, --feature-name *`` The name of the schema
``--no-header``          Do not output a header line with column names
======================== =============================================================

.. _fsds_ingest_command:

``ingest``
^^^^^^^^^^

For an overview of ingestion options, see :ref:`cli_ingest`.

This command ingests files into a GeoMesa FS Datastore. Note that a "datastore" is simply a path in the filesystem.
All data and metadata will be stored in the filesystem under the hierarchy of the root path.

======================== =============================================================
Argument                 Description
======================== =============================================================
``-p, --path *``         The filesystem root path used to store data
``--partition-scheme``   Partition schemes
``--num-reducers``       Number of reducers to use (required for distributed ingest)
``--temp-path``          Path to a temp directory used for working files
``--storage-opt``        Additional storage options to set as SimpleFeatureType user data, in the form ``key=value``
======================== =============================================================

If the schema does not already exist, then ``--partition-scheme`` is required, otherwise it may be omitted.

The ``--partition-scheme`` argument should be the well-known name of a provided partition scheme. See
:ref:`fsds_partition_schemes` for more information.

The ``--num-reducers`` should generally be set to half the number of partitions.

The ``--temp-path`` argument may be useful when working with ``s3`` data, as ``s3`` is slow to write to.

.. _fsds_manage_metadata_command:

``manage-metadata``
^^^^^^^^^^^^^^^^^^^

This command will compact, add and delete metadata entries in a file system storage instance. It has four
sub-commands:

* ``register`` - create a new metadata entry for an existing data file
* ``unregister`` - remove a metadata entry for an existing data file
* ``configure`` - set or unset metadata configuration values

To invoke the command, use the command name followed by the sub-command, then any arguments. For example::

    $ geomesa manage-metadata compact -p /tmp/geomesa ...

======================== =============================================================
Argument                 Description
======================== =============================================================
``-p, --path *``         The filesystem root path used to store data
``-f, --feature-name *`` The name of the schema
======================== =============================================================

``register``
~~~~~~~~~~~~

The ``register`` sub-command will add metadata associated with a particular file. When new data files are created through some
external bulk process, then they must be registered using this command before they are queryable. Note that generally
files must already be in the same filesystem in order to be registered.

======================== =====================================================================================================
Argument                 Description
======================== =====================================================================================================
``<file> *``             The path of the file(s) to register
``--delete``             Delete files after copying them into the storage root path
======================== =====================================================================================================

``unregister``
~~~~~~~~~~~~~~

The ``unregister`` sub-command will the delete metadata associated with a particular file.

======================== =====================================================================================================
Argument                 Description
======================== =====================================================================================================
``<file> *``             The path of the file to unregister, relative to the storage root path
======================== =====================================================================================================

``configure``
~~~~~~~~~~~~~

The ``configure`` sub-command lets you set storage-level configuration options.

======================== =====================================================================================================
Argument                 Description
======================== =====================================================================================================
``--set *``              The configuration to set, in the form ``key=value``. To remove a key, use an empty value
======================== =====================================================================================================
