Installing Partitioned PostGIS
==============================

.. note::

    GeoMesa currently supports PostgreSQL {{postgres_supported_versions}}.

.. warning::

    When using PostgreSQL 17, PostGIS must be version 3.5.2 or later.

The partitioned PostGIS data store is bundled with the ``geomesa-gt`` command-line tools. See :ref:`gt_tools` for
installation instructions.

Installing pg_cron in Postgres
------------------------------

The partitioning module requires the ``pg_cron`` PostgreSQL extension to be installed on the database being
used. See `pg_cron <https://github.com/citusdata/pg_cron>`__ for details on installing the extension.

.. _install_pg_partition_geoserver:

Installing Partitioned PostGIS in GeoServer
-------------------------------------------

.. warning::

    See :ref:`geoserver_versions` to ensure that GeoServer is compatible with your GeoMesa version.

The partitioned PostGIS GeoServer plugin is bundled by default in a GeoMesa binary distribution. To install, extract
``$GEOMESA_GT_HOME/dist/gs-plugins/geomesa-gt-gs-plugin_{{scala_binary_version}}-{{release}}-install.tar.gz`` into GeoServer's
``WEB-INF/lib`` directory.

Restart GeoServer after the JARs are installed.

Note that the regular PostGIS data store can also be used instead, but some queries may be slower due to lack of
optimization.

Upgrading Existing Schemas
--------------------------

Any existing feature types will not automatically benefit from upgrading the GeoMesa version, as the functions
and procedures are stored in PostGIS itself.

Checking the Installed Version
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each function and procedure has its own version number, which is only incremented when that function changes.
The version is stored in the database as part of the function, as a comment in the function body. The installed
versions can be compared with the versions in the current GeoMesa release, to see if an upgrade would change anything:

* Using the command-line tools, by running :ref:`postgis_partition_upgrade` with the ``--check`` flag, which will
  also list the changes that an upgrade would apply
* Programmatically, with ``PartitionedPostgisDataStore.getFunctionVersions``

Functions that were created before versions were tracked, will not have a version until they are upgraded. Functions
are never replaced with an older version - if a function was installed by a newer version of GeoMesa, then it is left
as it is when a feature type is created, updated or upgraded by an older version. Everything other than the functions
(tables, views, triggers and cron schedules) is covered by a single version, which is stored with the feature type and
reported alongside the function versions - unlike the functions, these are always re-created by an upgrade. If attributes
have been added to or removed from a feature type, then the versions are for the current generation of the feature type -
see :ref:`postgis_update_schema` for details.

Upgrading with the Command-line Tools
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The GeoMesa command line tools come with a command to upgrade the schema. See :ref:`postgis_partition_upgrade` for
details.

Upgrading by Re-creating the Main View
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Alternatively, the main view for a feature type (which has the same name as the feature type) can be dropped
using ``psql`` or another tool::

    DROP VIEW my_feature_type;

Then the feature type can then be re-created using ``createSchema``. Existing data will be preserved in the
partitioned tables.
