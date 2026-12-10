Partitioned PostGIS Command-Line Tools
======================================

The partitioned PostGIS data store is bundled with the ``geomesa-gt`` command-line tools. See :ref:`gt_tools` for
additional details.

Commands
--------

.. _postgis_partition_upgrade:

``partition-upgrade``
^^^^^^^^^^^^^^^^^^^^^

Update an existing schema to the current GeoMesa version. This will re-write the procedures used to partition
data, and may provide improved functionality or performance. This operation cannot be reverted.

If attributes have been added to or removed from the schema, then only the current generation of the schema is
upgraded. Any previous generations will keep their existing procedures until they are dropped - see
:ref:`postgis_update_schema` for details.

Each function and procedure is versioned independently, and the installed version is stored in the database as
part of the function. The command will display the functions that would be changed by an upgrade, with their
installed and current versions, along with a description of the changes between them. Use ``--check`` to only
display the versions and changes, without upgrading anything, in order to see if an upgrade is required - with
``--check``, the command will exit with a status of ``0`` if the schema is up-to-date, ``2`` if an upgrade would
change anything, and ``1`` if there was an error. Functions that were
created before versions were tracked will show an unknown version, until they are upgraded, and functions that have
been dropped from the database will show as missing, until they are re-created by an upgrade.

If any of the installed versions are newer than the current version (i.e. the schema was created or upgraded by a
newer version of GeoMesa than the command-line tools), then those functions are left as they are - an upgrade will
never revert a function to an older version. The command will display any functions that are skipped.

Everything other than the functions (tables, views, triggers and cron schedules) is covered by a single version,
which is displayed along with the functions. These are always re-created by an upgrade.

======================== ===========================================================================
Argument                 Description
======================== ===========================================================================
``-f, --feature-name *`` The name of the schema
``--check``              Check if the schema is up-to-date, without making any changes - exits with
                         a status of ``2`` if it is not
======================== ===========================================================================

.. _postgis_cli_update_schema:

``update-schema``
^^^^^^^^^^^^^^^^^

Alter an existing ``SimpleFeatureType``. For PostGIS, this command can only be used to modify configuration
values. See :ref:`postgis_index_config` for available configuration values. Attributes can be added or removed, and
feature types can be renamed, through the GeoTools API - see :ref:`postgis_update_schema`.

This command will also re-write the partition procedures as necessary to apply the configuration changes.

======================== ==============================================================
Argument                 Description
======================== ==============================================================
``-f, --feature-name *`` The name of the schema to operate on
``--add-user-data``      Add or update an entry in the feature type user data
======================== ==============================================================

The ``--add-user-data`` parameter can be used to add or update any user data key. See :ref:`postgis_index_config` for
some examples of configurable values. Entries can be specified as ``<key>:<value>``.
