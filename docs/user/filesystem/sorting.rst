.. _fsds_sorting:

Sorting Data Files
==================

Sorting the features in a data file by the attributes that are commonly queried produces tighter column statistics,
which lets readers skip more files, row groups and pages. Features can be sorted when written, and/or when a partition
is compacted.

Sorting is based on an ECQL expression, which must evaluate to a string, number, boolean, date, UUID or byte array,
and can only reference attributes that are in the schema.

Features are sorted in ascending order, with null values last. Strings are sorted by Unicode code point, which is the
same as sorting by their UTF-8 bytes, and byte arrays and UUIDs are sorted as unsigned bytes. Files that are written in sorted order
by another process must use the same order - for example, this corresponds to ``ORDER BY ... NULLS LAST`` in PostgreSQL,
using the ``"C"`` collation for text. This is the order used when exporting from the :ref:`fsds_staging`.

Sorted files contain the following keys in their Parquet file metadata:

========================= ===============================================================================================
Key                       Description
========================= ===============================================================================================
``geomesa.fs.sort``       The sort expression, as ECQL
``geomesa.fs.sort.type``  The type of the sort values, one of ``string``, ``int``, ``long``, ``float``, ``double``,
                          ``boolean``, ``date``, ``uuid`` or ``bytes``
``geomesa.fs.sort.min``   The minimum non-null sort value in the file. Dates are encoded as ISO-8601, and bytes as Base64
``geomesa.fs.sort.max``   The maximum non-null sort value in the file
``geomesa.fs.sort.nulls`` Set to ``true`` if any of the sort values in the file are null
========================= ===============================================================================================

Writing Sorted Files
^^^^^^^^^^^^^^^^^^^^

Files that are written in sorted order must declare their sort when creating a writer:

.. code-block:: scala

    import org.geotools.filter.text.ecql.ECQL
    import org.locationtech.geomesa.fs.storage.core.Partition
    import org.locationtech.geomesa.utils.io.WithClose

    val partition: Partition = ???
    val sort = ECQL.toExpression("z3_bytes(geom, dtg)")
    WithClose(storage.getWriter(partition, sortBy = Some(sort))) { writer =>
      // write the features in sorted order (elided)
    }

Each file that is written will then record the sort expression and the bounds of the features in the file, as above. Files
that are created by another process and added with ``FileSystemStorage.metadata.register`` can declare their sort by
including the same keys in their Parquet file metadata.

.. warning::

    Declaring a sort does not sort the features, and files are not validated to be sorted when they are written. If a
    file declares a sort but its features are in a different order, then this will be detected when the file is compacted
    with that sort, and the file will be sorted again, which is more expensive than if it had not declared a sort.
    Note that each file must be sorted, but the files in a partition may overlap each other.

Compacting Sorted Files
-----------------------

Features can also be sorted when a partition is compacted, by passing in a sort expression:

.. code-block:: scala

    import org.geotools.filter.text.ecql.ECQL
    import org.locationtech.geomesa.fs.data.FileSystemDataStore
    import org.locationtech.geomesa.fs.storage.core.CompactionOptions

    val ds: FileSystemDataStore = ???
    val storage = ds.storage("my-type")
    val sort = ECQL.toExpression("z3_bytes(geom, dtg)")
    storage.metadata.partitions().foreach { partition =>
      storage.metadata.compact(partition, CompactionOptions(sortBy = Some(sort)))
    }

Files that are not sorted yet are sorted in memory, spilling to temporary files on disk (in the JVM temporary directory)
once they exceed a memory threshold. The threshold is set with the ``sortMemory`` compaction option, which defaults to
the system property ``geomesa.sort.memory.threshold`` (see :ref:`runtime_configuration`), or else to an eighth of the
maximum heap size. Note that the threshold applies to each partition that is being compacted concurrently. The
:ref:`fsds_compact_command` command divides the default threshold between the threads that it is using.

The type and bounds are omitted if all of the sort values in the file are null. The sort expression must be able to be
represented as ECQL.

If a partition is compacted without a sort expression, then any existing sort is not considered. Files that are
re-written will no longer be marked as sorted, and will have to be sorted again if the partition is subsequently compacted
with a sort expression. To keep a partition sorted, always compact it with the same sort expression.

When files are compacted with a sort expression, the file metadata is used to avoid unnecessary work. Files that are already
sorted by the same expression are merged, instead of being fully sorted, and files that do not overlap any other files
are left as-is. See :ref:`fsds_compactions` for details on which files are compacted.

The declared sort in a file must match the expression that is passed to ``compact``, otherwise the files will be fully sorted.
