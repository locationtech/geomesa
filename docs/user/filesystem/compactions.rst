.. _fsds_compactions:

Compactions
===========

Compactions are run through ``FileSystemStorage.metadata.compact``, or with the :ref:`fsds_compact_command` command.
Each compaction does a limited amount of work, but repeated compactions will converge on a partition where the files are
the target size (see :ref:`fsds_file_size_config`) and, when sorting, where the files are sorted and do not overlap each
other, which gives the best query performance. A compaction is configured with the following options:

=================== =====================================================================================================
Option              Description
=================== =====================================================================================================
``sortBy``          Expression used to sort the features in each file, see :ref:`fsds_sorting`
``maxFiles``        The max number of files to compact in a partition at once, by default ``100``. Any remaining
                    files are left for subsequent compactions
``deleteThreshold`` Files are always re-written if the fraction of their features that have been deleted is greater
                    than this threshold, from ``0`` to ``1``, by default ``0.1``. Deleted features are also removed
                    whenever a file is compacted for another reason. Use ``0`` to re-write any file that has deletes
``sortMemory``      The max memory to use for sorting features, in bytes, before spilling to disk, see
                    :ref:`fsds_sorting`. Note that this applies to each compaction that is running concurrently
``idleTime``        If set, then a partition that has had data added to it more recently than this is considered to
                    still be being written to, which limits what is compacted, as described below
=================== =====================================================================================================

Compacting a partition returns the files that were replaced, the files that replaced them, and a ``pending`` flag which
indicates if there may be more files to compact. The flag is set whenever files were compacted, as each compaction is
limited in what it does - once a compaction finds that there is nothing left to do, the flag will not be set. A
partition can be compacted until nothing is pending:

.. code-block:: scala

    import org.locationtech.geomesa.fs.storage.core.CompactionOptions
    import scala.concurrent.duration._

    val options = CompactionOptions(sortBy = Some(sort), maxFiles = 20, idleTime = Some(2.days))
    while (storage.metadata.compact(partition, options).pending) {}

Each compaction will do the following, up to the max number of files:

1. Merge files that are smaller than 75% of the target file size, if that will result in fewer files. When sorting,
   small files are only merged with the files that are next to them in the sort order, so that merging them does not
   cause them to overlap any other files.
2. When sorting, sort any files that are not sorted yet, and merge any files that overlap each other. Files that are
   not sorted yet are sorted by themselves, and are then merged with any files that they overlap in a subsequent
   compaction. Overlapping files are merged starting from the low end of the sort order, so it may take several
   compactions before none of the files in a partition overlap. Files that do not overlap any other files are left as-is.
3. Split up files that are larger than 180% of the target file size.
4. Re-write files that are over the delete threshold.

Files that are between 75% and 180% of the target file size are considered to be close enough, and are not merged or
split. Re-writing files that are only a bit too small or too big has little benefit, and splitting a file that is only a
bit too big would create a small file that would then need to be merged again. These are the same thresholds that Apache
Iceberg uses by default when re-writing data files.

A file that has nothing to be merged with is only re-written if that would sort it, split it up, or remove deleted
features that are over the delete threshold. Once a partition has been fully compacted, further compactions will not do
anything until the partition changes.

Files that are written by a compaction record an identifier for the files that were written together, and the target file
size that was used, in their Parquet file metadata, under the keys ``geomesa.fs.compaction`` and
``geomesa.fs.compaction.target-size``. This is used to avoid repeatedly re-writing files that could not be merged or split
any further.

Compacting Partitions That Are Being Written To
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When a partition is being written to in small chunks, for example from a streaming ingest, then merging each new file
with all of the existing files would re-write the same features over and over. To avoid this, the ``idleTime`` option can
be used to limit what is compacted while a partition is still being written to. If data has been added to the partition
more recently than the idle time, then small files are only merged with other files of a similar size, once there are
several of them, and files that overlap each other are not merged. This limits the number of times that each feature is
re-written. Once the partition has been idle for long enough, it is compacted as normal.
