/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core

import com.google.gson.JsonParser
import org.apache.accumulo.access.Access
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.security.UserGroupInformation
import org.apache.iceberg._
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.exceptions.ValidationException
import org.apache.iceberg.hadoop.HadoopTables
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.parquet.Parquet
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.io.LocalInputFile
import org.geotools.api.data.Query
import org.geotools.filter.text.ecql.ECQL
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.storage.core.fs.LocalObjectStore
import org.locationtech.geomesa.fs.storage.core.iceberg.{IcebergCatalog, IcebergParquetScan, SimpleFeatureIcebergSchema}
import org.locationtech.geomesa.fs.storage.core.parquet.io.ParquetFileSystemWriter
import org.locationtech.geomesa.fs.storage.core.parquet.schema.{SortMetadata, VisibilityMetadata}
import org.locationtech.geomesa.fs.storage.core.schema.SimpleFeatureSchema
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionSchemeFactory
import org.locationtech.geomesa.fs.storage.core.utils.FileSize
import org.locationtech.geomesa.fs.storage.core.utils.FileSystemCompaction
import org.locationtech.geomesa.index.conf.QueryProperties
import org.locationtech.geomesa.security.{AuthsParam, SecurityUtils}
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.locationtech.geomesa.utils.io.WithClose
import org.mockito.{AdditionalAnswers, ArgumentMatchers, Mockito}
import org.specs2.mutable.SpecificationWithJUnit

import java.nio.file.{Files, Paths}
import scala.concurrent.duration._

class FileSystemCompactionTest extends SpecificationWithJUnit {

  import scala.collection.JavaConverters._

  sequential

  private val access = Access.builder().build()

  private def withStorage[T](
      test: FileSystemStorage => T,
      formatVersion: Int = 3,
      scheme: Boolean = true,
      partitions: Seq[String] = Seq.empty): T = {
    UserGroupInformation.setLoginUser(UserGroupInformation.createRemoteUser("geomesa-compaction-test"))
    val directory = Files.createTempDirectory("geomesa-compaction")
    val sft = SimpleFeatureTypes.createType("compact", "name:String,*geom:Point:srid=4326")
    val schema = SimpleFeatureIcebergSchema.create(sft)
    val properties = IcebergCatalog.sftTableProperties(sft) ++ Map(TableProperties.FORMAT_VERSION -> formatVersion.toString)
    val spec = partitions.map(PartitionSchemeFactory.load(sft, _)).foldLeft(PartitionSpec.builderFor(schema))((b, s) => s.spec(b)).build()
    val table = new HadoopTables(new Configuration()).create(schema, spec,
      properties.asJava, if (scheme) { directory.resolve("table").toUri.toString } else { directory.resolve("table").toString })
    val tableSchema = SimpleFeatureIcebergSchema(table)
    val schemes = PartitionSchemeFactory.load(tableSchema, table.spec())
    val storage = FileSystemStorage(table, schemes, tableSchema, Map(AuthsParam.key -> "A,B,C"))
    try { test(storage) } finally {
      storage.close()
      WithClose(Files.walk(directory))(_.iterator().asScala.toSeq.reverse.foreach(Files.deleteIfExists))
    }
  }

  private def append(storage: FileSystemStorage, rows: Seq[(String, String)]): Unit = {
    WithClose(storage.getWriter(Partition.None)) { writer =>
      rows.foreach { case (id, visibility) =>
        val feature = ScalaSimpleFeature.create(storage.sft, id, id, "POINT (1 1)")
        if (visibility != null) SecurityUtils.setFeatureVisibility(feature, visibility)
        writer.write(feature)
      }
    }
  }

  // runs compactions until there's nothing left to do
  private def compactAll(storage: FileSystemStorage, options: CompactionOptions, partition: Partition = Partition.None): Int = {
    var passes = 1
    while (storage.metadata.compact(partition, options).pending) {
      passes += 1
      if (passes > 50) {
        throw new IllegalStateException("Compaction did not complete")
      }
    }
    passes
  }

  private def visible(storage: FileSystemStorage, auths: String): Set[String] = {
    val view = storage.copy(conf = Map(AuthsParam.key -> auths))
    WithClose(view.getReader(new Query(storage.sft.getTypeName), 1))(_.map(_.getID).toSet)
  }

  // Inspect manifests directly: scan tasks do not reliably reveal dangling delete entries.
  private def liveDeletes(storage: FileSystemStorage, snapshot: Snapshot): Seq[DeleteFile] = {
    snapshot.deleteManifests(storage.table.io()).asScala.toSeq.flatMap { manifest =>
      WithClose(ManifestFiles.readDeleteManifest(manifest, storage.table.io(), storage.table.specs())) { reader =>
        WithClose(reader.iterator())(_.asScala.map(_.copy()).toList)
      }
    }
  }

  private def snapshotRows(storage: FileSystemStorage, snapshot: Snapshot): Set[String] = {
    WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
      org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1, snapshotId = Some(snapshot.snapshotId()))) { reader =>
      reader.map(_.getID).toSet
    }
  }

  private def snapshotOrder(storage: FileSystemStorage): Seq[String] = {
    WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
      org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1)) { reader =>
      reader.map(_.getID).toList
    }
  }

  // writes a file that declares it's sorted by name
  private def appendSorted(storage: FileSystemStorage, ids: Seq[String]): String = {
    val existing = storage.metadata.files().scan().map(_.file().location()).toSet
    WithClose(storage.getWriter(Partition.None, sortBy = Some(ECQL.toExpression("name")))) { writer =>
      ids.foreach { id =>
        val feature = ScalaSimpleFeature.create(storage.sft, id, id, "POINT (1 1)")
        SecurityUtils.setFeatureVisibility(feature, "A")
        writer.write(feature)
      }
    }
    val added = storage.metadata.files().scan().map(_.file().location()).filterNot(existing.contains)
    added must haveLength(1)
    added.head
  }

  private def sortMetadata(storage: FileSystemStorage, file: String): Map[String, String] = {
    WithClose(ParquetFileReader.open(new LocalInputFile(Paths.get(java.net.URI.create(file))))) { reader =>
      reader.getFooter.getFileMetaData.getKeyValueMetaData.asScala.filter(_._1.startsWith("geomesa.fs.sort")).toMap
    }
  }

  // the files that were written together by a compaction, and the target size
  private def compactionMetadata(storage: FileSystemStorage, file: String): Map[String, String] = {
    WithClose(ParquetFileReader.open(new LocalInputFile(Paths.get(java.net.URI.create(file))))) { reader =>
      reader.getFooter.getFileMetaData.getKeyValueMetaData.asScala.filter(_._1.startsWith("geomesa.fs.compaction")).toMap
    }
  }

  private def addPositionDeletes(storage: FileSystemStorage, paths: Seq[String]): String = {
    val path = storage.newFilePath()
    val writer = Parquet.writeDeletes(storage.table.io().newOutputFile(path))
      .withSpec(storage.table.spec()).buildPositionWriter[Void]()
    WithClose(writer) { out =>
      paths.sorted.foreach(file => out.write(PositionDelete.create[Void]().set(file, 0L)))
    }
    storage.table.newRowDelta().addDeletes(writer.toDeleteFile).commit()
    writer.toDeleteFile.location()
  }

  private def assertSummaries(storage: FileSystemStorage): Unit = {
    storage.metadata.files().scan().foreach { task =>
      val path = Paths.get(java.net.URI.create(task.file().location()))
      WithClose(ParquetFileReader.open(new LocalInputFile(path))) { reader =>
        val footer = reader.getFooter.getFileMetaData
        val json = JsonParser.parseString(footer.getKeyValueMetaData.get(VisibilityMetadata.MetadataKey)).getAsJsonObject
        json.get("rowCount").getAsLong mustEqual task.file().recordCount()
        json.get("fieldId").getAsInt mustEqual storage.schema.schema.findField("__vis__").fieldId()
        footer.getKeyValueMetaData.containsKey("geo") must beTrue
        val values = WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
          org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1, Some(_ == task.file().location()))) { scan =>
          scan.map(f => Option(SecurityUtils.getVisibility(f)).getOrElse("")).toList
        }
        foreach(Seq("", "A", "A,B", "C", "A,B,C")) { auths =>
          val set = new java.util.HashSet(java.util.Arrays.asList(auths.split(",").filter(_.nonEmpty): _*))
          val evaluator = access.newEvaluator(set)
          evaluator.canAccess(json.get("allOf").getAsString) mustEqual values.forall(evaluator.canAccess)
          evaluator.canAccess(json.get("anyOf").getAsString) mustEqual values.exists(evaluator.canAccess)
        }
      }
    }
  }

  "Compaction" should {
    "replace mixed files atomically and preserve authorization decisions and snapshots" in withStorage { storage =>
      append(storage, Seq("a" -> "A", "b" -> "A&B"))
      append(storage, Seq("c" -> "C", "public" -> "", "null" -> null))
      val oldSnapshot = storage.table.currentSnapshot().snapshotId()
      val oldFiles = storage.metadata.files().scan().map(_.file().location())
      val auths = Seq("", "A", "A,B", "C", "A,B,C")
      val before = auths.map(a => a -> visible(storage, a)).toMap
      storage.copy(conf = Map(AuthsParam.key -> "")).metadata.compact(Partition.None)
      storage.metadata.files().scan() must haveLength(1)
      storage.table.currentSnapshot().parentId().longValue() mustEqual oldSnapshot
      foreach(auths)(a => visible(storage, a) mustEqual before(a))
      foreach(oldFiles)(path => storage.table.io().newInputFile(path).exists() must beTrue)
      WithClose(storage.table.newScan().useSnapshot(oldSnapshot).planFiles())(_.asScala.map(_.file().recordCount()).sum) mustEqual 5L
      assertSummaries(storage)
      success
    }

    "recompute metadata for a legacy input without a visibility summary" in withStorage { storage =>
      val path = storage.newFilePath()
      val local = Paths.get(java.net.URI.create(path))
      Files.createDirectories(local.getParent)
      WithClose(ParquetFileSystemWriter(storage.sft, Map.empty, LocalObjectStore, path)) { writer =>
        val feature = ScalaSimpleFeature.create(storage.sft, "legacy", "legacy", "POINT (1 1)")
        SecurityUtils.setFeatureVisibility(feature, "A")
        writer.write(feature)
      }
      WithClose(ParquetFileReader.open(new LocalInputFile(local))) { reader =>
        reader.getFooter.getFileMetaData.getKeyValueMetaData.containsKey(VisibilityMetadata.MetadataKey) must beFalse
      }
      storage.table.newAppend().appendFile(storage.toDataFile(path, Partition.None)).commit()
      // note: a single file wouldn't be compacted
      append(storage, Seq("other" -> "A"))
      storage.metadata.compact(Partition.None)
      storage.metadata.files().scan() must haveLength(1)
      visible(storage, "A") mustEqual Set("legacy", "other")
      assertSummaries(storage)
      success
    }

    "preserve data when the replacement summary exceeds its distinct-value limit" in withStorage { storage =>
      val rows = (0 to VisibilityMetadata.MaxExpressions).map(i => s"row-$i" -> s"A$i")
      append(storage, rows)
      storage.metadata.compact(Partition.None)
      val task = storage.metadata.files().scan().head
      task.file().recordCount() mustEqual rows.size.toLong
      WithClose(ParquetFileReader.open(new LocalInputFile(Paths.get(java.net.URI.create(task.file().location()))))) { reader =>
        reader.getFooter.getFileMetaData.getKeyValueMetaData.containsKey(VisibilityMetadata.MetadataKey) must beFalse
      }
    }

    "apply deletion vectors and omit deleted visibility values from the new summaries" in withStorage { storage =>
      append(storage, Seq("a" -> "A", "deleted" -> "B"))
      append(storage, Seq("c" -> "C"))
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name = 'deleted'"), 1)) { writer =>
        writer.hasNext must beTrue
        writer.next()
        writer.remove()
      }
      val snapshot = storage.table.currentSnapshot()
      val deletes = liveDeletes(storage, snapshot)
      deletes must haveLength(1)
      storage.metadata.compact(Partition.None)
      liveDeletes(storage, storage.table.currentSnapshot()) must beEmpty
      foreach(deletes)(d => storage.table.io().newInputFile(d.location()).exists() must beTrue)
      snapshotRows(storage, snapshot) mustEqual Set("a", "c")
      visible(storage, "A,B,C") mustEqual Set("a", "c")
      storage.metadata.files().scan().map(_.file().recordCount()).sum mustEqual 2L
      assertSummaries(storage)
      success
    }

    "retain a shared Puffin file and the deletion vector for an untouched data file" in withStorage { storage =>
      append(storage, Seq("a" -> "A", "delete-a" -> "B"))
      val first = storage.metadata.files().scan().head.file().location()
      append(storage, Seq("b" -> "A", "delete-b" -> "B"))
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name LIKE 'delete-%'"), 1)) { writer =>
        while (writer.hasNext) { writer.next(); writer.remove() }
      }
      val snapshot = storage.table.currentSnapshot()
      val deletes = liveDeletes(storage, snapshot)
      deletes must haveLength(2)
      deletes.map(_.location()).distinct must haveLength(1)
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plan = compaction.plan().head
      val selected = plan.copy(files = plan.files.filter(_.location() == first))
      selected.files must haveLength(1)
      compaction.commit(Seq(selected), Seq(compaction.prepare(selected)))
      val remaining = liveDeletes(storage, storage.table.currentSnapshot())
      remaining.map(_.referencedDataFile()) mustEqual
          deletes.filterNot(_.referencedDataFile() == first).map(_.referencedDataFile())
      storage.table.io().newInputFile(deletes.head.location()).exists() must beTrue
      visible(storage, "A,B") mustEqual Set("a", "b")
      snapshotRows(storage, snapshot) mustEqual Set("a", "b")
    }

    "retain a shared legacy position-delete file while an untouched input still needs it" in withStorage({ storage =>
      append(storage, Seq("delete-a" -> "B", "a" -> "A"))
      val first = storage.metadata.files().scan().head.file().location()
      append(storage, Seq("delete-b" -> "B", "b" -> "A"))
      val inputs = storage.metadata.files().scan().map(_.file().location())
      val path = addPositionDeletes(storage, inputs)
      storage.table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit()
      val snapshot = storage.table.currentSnapshot()
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plan = compaction.plan().head
      val selected = plan.copy(files = plan.files.filter(_.location() == first))
      compaction.commit(Seq(selected), Seq(compaction.prepare(selected)))
      liveDeletes(storage, storage.table.currentSnapshot()).map(_.location()) mustEqual Seq(path)
      visible(storage, "A,B") mustEqual Set("a", "b")
      snapshotRows(storage, snapshot) mustEqual Set("a", "b")
    }, formatVersion = 2)

    "retain dangling legacy position-delete metadata when an older unrelated input remains" in withStorage({ storage =>
      append(storage, Seq("older" -> "A"))
      val older = storage.metadata.files().scan().head.file().location()
      append(storage, Seq("delete-a" -> "B", "a" -> "A"))
      val first = storage.metadata.files().scan().map(_.file().location()).find(_ != older).get
      val path = addPositionDeletes(storage, Seq(first))
      storage.table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit()
      val snapshot = storage.table.currentSnapshot()
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plan = compaction.plan().head
      val selected = plan.copy(files = plan.files.filter(_.location() == first))
      compaction.commit(Seq(selected), Seq(compaction.prepare(selected)))
      // Iceberg's sequence-number cleanup cannot drop this delete while older data remains.
      // Its positions only reference the removed data file, but its manifest entry is still live.
      liveDeletes(storage, storage.table.currentSnapshot()).map(_.location()) mustEqual Seq(path)
      visible(storage, "A,B") mustEqual Set("a", "older")
      snapshotRows(storage, snapshot) mustEqual Set("a", "older")
    }, formatVersion = 2)

    "remove legacy position-delete metadata once the sequence-number cutoff advances" in withStorage({ storage =>
      append(storage, Seq("delete-a" -> "B", "a" -> "A"))
      val path = addPositionDeletes(storage, storage.metadata.files().scan().map(_.file().location()))
      storage.table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit()
      val snapshot = storage.table.currentSnapshot()
      storage.metadata.compact(Partition.None)
      // The first rewrite's cutoff is the delete's sequence number; cleanup uses a strict less-than check.
      liveDeletes(storage, storage.table.currentSnapshot()).map(_.location()) mustEqual Seq(path)
      visible(storage, "A,B") mustEqual Set("a")
      // note: a single file without deletes wouldn't be compacted again
      append(storage, Seq("b" -> "A"))
      storage.metadata.compact(Partition.None)
      liveDeletes(storage, storage.table.currentSnapshot()) must beEmpty
      storage.table.io().newInputFile(path).exists() must beTrue
      snapshotRows(storage, snapshot) mustEqual Set("a")
    }, formatVersion = 2)

    "skip files already within the target size margin" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      val original = storage.metadata.files().scan().head.file()
      Metadata.set(storage.table, Metadata.TargetFileSize, original.fileSizeInBytes().toString)
      val snapshot = storage.table.currentSnapshot().snapshotId()
      storage.metadata.compact(Partition.None)
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
      storage.metadata.files().scan().head.file().location() mustEqual original.location()
    }

    "sort features by an expression" in withStorage { storage =>
      append(storage, Seq("d" -> "A", "b" -> "B"))
      append(storage, Seq("c" -> "", "a" -> null, "e" -> "C"))
      // one compaction to sort the files, then one that finds that there is nothing left to do
      compactAll(storage, CompactionOptions(Some(ECQL.toExpression("name")))) mustEqual 2
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d", "e")
      visible(storage, "A") mustEqual Set("a", "c", "d")
      assertSummaries(storage)
      // a file that is sorted by something else is sorted again
      val file = storage.metadata.files().scan().head.file()
      storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("strSubstring(name, 0, 0)"))))
      storage.metadata.files().scan().map(_.file().location()) must not(contain(file.location()))
      snapshotOrder(storage) must containTheSameElementsAs(Seq("a", "b", "c", "d", "e"))
    }

    "sort features with spill to disk" in withStorage { storage =>
      val ids = Seq.tabulate(100)(i => f"$i%03d")
      scala.util.Random.shuffle(ids).grouped(25).foreach(group => append(storage, group.map(_ -> "A")))
      QueryProperties.SortMemoryThreshold.threadLocalValue.set("1kb")
      try {
        storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("name"))))
      } finally {
        QueryProperties.SortMemoryThreshold.threadLocalValue.remove()
      }
      snapshotOrder(storage) mustEqual ids
      visible(storage, "A") mustEqual ids.toSet
      visible(storage, "B") must beEmpty
    }

    "record the sort and its bounds in the file metadata" in withStorage { storage =>
      append(storage, Seq("d" -> "A", "b" -> "B"))
      storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("name"))))
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()) mustEqual
          Map("geomesa.fs.sort" -> "name", "geomesa.fs.sort.type" -> "string", "geomesa.fs.sort.min" -> "b", "geomesa.fs.sort.max" -> "d")
      // null values are sorted last, and tracked separately from the bounds
      WithClose(storage.getWriter(Partition.None))(_.write(ScalaSimpleFeature.create(storage.sft, "a", null, "POINT (1 1)")))
      // the new file is sorted, then merged with the existing file, then there is nothing left to do
      compactAll(storage, CompactionOptions(Some(ECQL.toExpression("name")))) mustEqual 3
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("b", "d", "a")
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()) mustEqual
          Map("geomesa.fs.sort" -> "name", "geomesa.fs.sort.type" -> "string", "geomesa.fs.sort.min" -> "b",
            "geomesa.fs.sort.max" -> "d", "geomesa.fs.sort.nulls" -> "true")
    }

    "sort features by a byte array expression" in withStorage { storage =>
      WithClose(storage.getWriter(Partition.None)) { writer =>
        Seq("b" -> "POINT (40 40)", "a" -> "POINT (-40 -40)", "c" -> "POINT (41 41)").foreach { case (id, pt) =>
          writer.write(ScalaSimpleFeature.create(storage.sft, id, id, pt))
        }
      }
      storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("z3_bytes(geom, '2026-01-01T00:00:00Z')"))))
      snapshotOrder(storage) mustEqual Seq("a", "b", "c")
      val metadata = sortMetadata(storage, storage.metadata.files().scan().head.file().location())
      metadata.get("geomesa.fs.sort") must beSome(contain("z3_bytes"))
      metadata.get("geomesa.fs.sort.type") must beSome("bytes")
      metadata.keySet must contain("geomesa.fs.sort.min", "geomesa.fs.sort.max")
    }

    "sort by expressions that are created programmatically" in withStorage { storage =>
      val ff = org.locationtech.geomesa.filter.FilterHelper.ff
      val date = java.util.Date.from(java.time.Instant.parse("2026-01-01T00:00:00Z"))
      val sort = Some(ff.function("z3_bytes", ff.property("geom"), ff.literal(date)))
      def write(points: (String, String)*): Unit = {
        WithClose(storage.getWriter(Partition.None, sortBy = sort)) { writer =>
          points.foreach { case (id, pt) => writer.write(ScalaSimpleFeature.create(storage.sft, id, id, pt)) }
        }
      }
      write("a" -> "POINT (-40 -40)", "c" -> "POINT (41 41)")
      write("b" -> "POINT (40 40)", "d" -> "POINT (42 42)")
      val plans = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort)).plan()
      plans.map(_.sorted) mustEqual Seq(true)
      plans.map(_.files.length) mustEqual Seq(2)
      storage.metadata.compact(Partition.None, CompactionOptions(sort)).added must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d")
    }

    "validate the sort expression" in withStorage { storage =>
      append(storage, Seq("b" -> "A", "a" -> "A"))
      val snapshot = storage.table.currentSnapshot().snapshotId()
      def staged(): Set[String] = {
        val root = Paths.get(java.net.URI.create(storage.table.location()))
        WithClose(Files.walk(root))(_.iterator().asScala.map(_.toString).filter(_.endsWith(".parquet")).toSet)
      }
      val files = staged()
      // attributes that don't exist
      val typo = Some(ECQL.toExpression("nam"))
      storage.metadata.compact(Partition.None, CompactionOptions(typo)) must throwAn[IllegalArgumentException]
      storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("strConcat(nam, 'a')")))) must
          throwAn[IllegalArgumentException]
      storage.getWriter(Partition.None, sortBy = typo) must throwAn[IllegalArgumentException]
      // types that we can't track bounds for
      val geom = Some(ECQL.toExpression("geom"))
      storage.metadata.compact(Partition.None, CompactionOptions(geom)) must throwAn[IllegalArgumentException]
      storage.getWriter(Partition.None, sortBy = geom) must throwAn[IllegalArgumentException]
      // the type of a function is checked once it's evaluated
      storage.metadata.compact(Partition.None, CompactionOptions(Some(ECQL.toExpression("buffer(geom, 1)")))) must
          throwAn[IllegalArgumentException]
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
      staged() mustEqual files
      CompactionOptions(maxFiles = 1) must throwAn[IllegalArgumentException]
      CompactionOptions(deleteThreshold = 1.1) must throwAn[IllegalArgumentException]
    }

    "sort files in a table without a scheme in its location" in withStorage({ storage =>
      val sort = Some(ECQL.toExpression("name"))
      WithClose(storage.getWriter(Partition.None, sortBy = sort)) { writer =>
        Seq("a", "c").foreach(id => writer.write(ScalaSimpleFeature.create(storage.sft, id, id, "POINT (1 1)")))
      }
      append(storage, Seq("d" -> "A", "b" -> "A"))
      storage.metadata.files().scan().map(_.file().location()) must contain(not(contain(":"))).forall
      compactAll(storage, CompactionOptions(sort))
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d")
    }, scheme = false)

    "merge files that are already sorted" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      appendSorted(storage, Seq("a", "c", "e"))
      appendSorted(storage, Seq("b", "d", "f"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort))
      val plans = compaction.plan()
      plans must haveLength(1)
      plans.head.sorted must beTrue
      plans.head.files must haveLength(2)
      compaction.commit(plans, plans.map(compaction.prepare))
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d", "e", "f")
      // a sort can't be configured for the storage as a whole, only per-writer or per-compaction
      val configured = storage.copy(conf = storage.conf + (SimpleFeatureSchema.SortKey -> "name"))
      append(configured, Seq("g" -> "A"))
      storage.metadata.files().scan().map(_.file().location()).flatMap(sortMetadata(storage, _).get("geomesa.fs.sort")) mustEqual Seq("name")
      configured.metadata.compact(Partition.None)
      storage.metadata.files().scan() must haveLength(1)
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()) must beEmpty
      // files that aren't sorted are sorted together
      append(storage, Seq("0" -> "A"))
      val unsorted = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort)).plan()
      unsorted must haveLength(1)
      unsorted.head.sorted must beFalse
      unsorted.head.unsorted must haveSize(2)
      storage.metadata.compact(Partition.None, CompactionOptions(sort))
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("0", "a", "b", "c", "d", "e", "f", "g")
      // an unsorted file is sorted by itself, then it's merged with the files that it overlaps
      val sorted = storage.metadata.files().scan().head.file().location()
      append(storage, Seq("h" -> "A", "1" -> "A"))
      val mixed = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort)).plan()
      mixed.map(_.files.length) mustEqual Seq(1)
      mixed.map(_.unsorted.size) mustEqual Seq(1)
      val result = storage.metadata.compact(Partition.None, CompactionOptions(sort))
      result.removed.map(_.location()) must not(contain(sorted))
      result.pending must beTrue
      val merge = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort)).plan()
      merge.map(_.files.length) mustEqual Seq(2)
      merge.map(_.sorted) mustEqual Seq(true)
      storage.metadata.compact(Partition.None, CompactionOptions(sort)).removed must haveLength(2)
      storage.metadata.compact(Partition.None, CompactionOptions(sort)) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      snapshotOrder(storage) mustEqual Seq("0", "1", "a", "b", "c", "d", "e", "f", "g", "h")
    }

    "skip sorted files that are sized and don't overlap" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val first = appendSorted(storage, Seq("a", "b"))
      val second = appendSorted(storage, Seq("c", "d"))
      val target = Some(storage.table.io().newInputFile(first).getLength)
      def plan(sort: Option[org.geotools.api.filter.expression.Expression]): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, target, CompactionOptions(sort)).plan().map(_.files.map(_.location()))

      plan(sort) must beEmpty
      // files that only touch are not considered overlapping
      val third = appendSorted(storage, Seq("d", "e"))
      plan(sort) must beEmpty
      // overlapping files are compacted together, separately from the files on either side of a skipped file
      val overlapping = appendSorted(storage, Seq("f", "h"))
      val contained = appendSorted(storage, Seq("g", "g"))
      val before = Seq(appendSorted(storage, Seq("0", "2")), appendSorted(storage, Seq("1", "3")))
      plan(sort) must containTheSameElementsAs(Seq(before, Seq(overlapping, contained)))
      // files with deletes are re-written by themselves
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name = 'c'"), 1)) { writer =>
        writer.hasNext must beTrue
        writer.next()
        writer.remove()
      }
      plan(sort) must containTheSameElementsAs(Seq(before, Seq(overlapping, contained), Seq(second)))
      plan(None) mustEqual Seq(Seq(second))

      val result = new FileSystemCompaction(storage, Partition.None, target, CompactionOptions(sort)).compact()
      val files = storage.metadata.files().scan().map(_.file().location())
      files must contain(first, third)
      // each group of files is tracked separately, so that we don't treat files from different groups as already merged
      result.added.flatMap(f => compactionMetadata(storage, f.location()).get("geomesa.fs.compaction")).distinct must haveLength(3)
      compactionMetadata(storage, first) must beEmpty
      foreach(before ++ Seq(second, overlapping, contained))(file => files must not(contain(file)))
      visible(storage, "A") mustEqual Set("0", "1", "2", "3", "a", "b", "d", "e", "f", "g", "h")
      foreach(files) { file =>
        val ids = WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
          org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1, Some(_ == file)))(_.map(_.getID).toList)
        ids mustEqual ids.sorted
      }
    }

    "skip sorted files that contain nulls" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      def write(features: (String, String)*): Unit = {
        WithClose(storage.getWriter(Partition.None, sortBy = sort)) { writer =>
          features.foreach { case (id, name) => writer.write(ScalaSimpleFeature.create(storage.sft, id, name, "POINT (1 1)")) }
        }
      }
      appendSorted(storage, Seq("a", "b", "c"))
      // note: nulls are sorted last
      write("d" -> "d", "e" -> "e", "0" -> null)
      val nulls = storage.metadata.files().scan().map(_.file()).find(f => sortMetadata(storage, f.location()).contains("geomesa.fs.sort.nulls")).get
      sortMetadata(storage, nulls.location()) mustEqual
          Map("geomesa.fs.sort" -> "name", "geomesa.fs.sort.type" -> "string", "geomesa.fs.sort.min" -> "d",
            "geomesa.fs.sort.max" -> "e", "geomesa.fs.sort.nulls" -> "true")
      def plan(): Seq[Seq[String]] = {
        val options = CompactionOptions(sort)
        new FileSystemCompaction(storage, Partition.None, Some(nulls.fileSizeInBytes()), options).plan().map(_.files.map(_.location()))
      }
      plan() must beEmpty
      // files that both contain nulls overlap
      write("f" -> "f", "g" -> "g", "1" -> null)
      plan().map(_.length) mustEqual Seq(2)
      plan().head must contain(nulls.location())
    }

    "sort strings by code point" in withStorage { storage =>
      // note: a char from U+E000 to U+FFFF sorts after a surrogate pair, but its code point sorts before it
      val names = Seq("a", "a\uE000", "a\uD83D\uDE00", "b")
      names.sorted must not(beEqualTo(names))
      // uuids are also sorted by their bytes, instead of as signed numbers
      val uuids = Seq("7fffffff-ffff-ffff-ffff-ffffffffffff", "80000000-0000-0000-0000-000000000000").map(java.util.UUID.fromString)
      uuids.head.compareTo(uuids.last) must beGreaterThan(0)
      SortMetadata.SortValueOrdering.compare(uuids.head, uuids.last) must beLessThan(0)
      WithClose(storage.getWriter(Partition.None)) { writer =>
        names.reverse.zipWithIndex.foreach { case (name, i) => writer.write(ScalaSimpleFeature.create(storage.sft, s"$i", name, "POINT (1 1)")) }
      }
      val sort = Some(ECQL.toExpression("name"))
      storage.metadata.compact(Partition.None, CompactionOptions(sort))
      snapshotOrder(storage) mustEqual Seq("3", "2", "1", "0")
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()) mustEqual
          Map("geomesa.fs.sort" -> "name", "geomesa.fs.sort.type" -> "string", "geomesa.fs.sort.min" -> "a", "geomesa.fs.sort.max" -> "b")
      // a file that's sorted by code point is accepted as being sorted
      WithClose(storage.getWriter(Partition.None, sortBy = sort)) { writer =>
        names.zipWithIndex.foreach { case (name, i) => writer.write(ScalaSimpleFeature.create(storage.sft, s"1$i", name, "POINT (1 1)")) }
      }
      val result = storage.metadata.compact(Partition.None, CompactionOptions(sort))
      result.removed must haveLength(2)
      snapshotOrder(storage) must haveLength(8)
      // note: there aren't any left-over files from having to re-sort a file
      val root = Paths.get(java.net.URI.create(storage.table.location()))
      WithClose(Files.walk(root))(_.iterator().asScala.map(_.toString).count(_.endsWith(".parquet"))) mustEqual 4
    }

    "keep files sorted when compacting without a sort" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      appendSorted(storage, Seq.tabulate(10)(i => s"a$i"))
      appendSorted(storage, Seq.tabulate(10)(i => s"a${i}b"))
      // the files are merged based on their existing sort
      val plans = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions()).plan()
      plans.map(_.sort) mustEqual Seq(Some("name"))
      plans.map(_.sorted) mustEqual Seq(true)
      storage.metadata.compact(Partition.None).removed must haveLength(2)
      val merged = storage.metadata.files().scan().map(_.file())
      merged must haveLength(1)
      sortMetadata(storage, merged.head.location()).get("geomesa.fs.sort") must beSome("name")
      snapshotOrder(storage) mustEqual snapshotOrder(storage).sorted
      // a file that is re-written by itself stays sorted
      Metadata.set(storage.table, Metadata.TargetFileSize, merged.head.fileSizeInBytes().toString)
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name LIKE 'a1%' OR name LIKE 'a2%'"), 1)) { writer =>
        while (writer.hasNext) {
          writer.next()
          writer.remove()
        }
      }
      storage.metadata.compact(Partition.None).removed.map(_.location()) mustEqual Seq(merged.head.location())
      val rewritten = storage.metadata.files().scan().map(_.file())
      rewritten must haveLength(1)
      sortMetadata(storage, rewritten.head.location()).get("geomesa.fs.sort") must beSome("name")
      snapshotOrder(storage) must haveLength(16)
      snapshotOrder(storage) mustEqual snapshotOrder(storage).sorted
      // files that aren't all sorted the same way aren't sorted when they're merged
      Metadata.set(storage.table, Metadata.TargetFileSize, (merged.head.fileSizeInBytes() * 10).toString)
      append(storage, Seq("0" -> "A"))
      new FileSystemCompaction(storage, Partition.None, storage.sizer.targetSize, CompactionOptions()).plan().map(_.sort) mustEqual Seq(None)
      storage.metadata.compact(Partition.None).removed must haveLength(2)
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()) must beEmpty
    }

    "not keep merging small files that were already merged with the same target size" in withStorage { created =>
      val ids = Seq.tabulate(12)(i => "%02d".format(i))
      ids.foreach(id => append(created, Seq(id -> "A")))
      val size = created.metadata.files().scan().head.file().fileSizeInBytes()
      // note: the size estimate is set so that we end up with multiple small files
      Metadata.set(created.table, Metadata.TargetFileSize, (size * 2).toString)
      Metadata.set(created.table, FileSize.BytesPerFeature, size.toString)
      // re-load the storage in order to pick up the size estimate
      val storage = created.copy()
      def plan(): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, storage.sizer.targetSize, CompactionOptions()).plan().map(_.files.map(_.location()))

      plan().map(_.length) mustEqual Seq(12)
      storage.metadata.compact(Partition.None).removed must haveLength(12)
      val files = storage.metadata.files().scan().map(_.file())
      // the merged files are still small enough that merging them again should result in fewer files
      files.length must beGreaterThan(1)
      foreach(files)(_.fileSizeInBytes() must beLessThan((size * 2 * 0.75).toLong))
      math.ceil(files.map(_.fileSizeInBytes()).sum.toDouble / (size * 2)) must beLessThan(files.length.toDouble)
      // but we already tried that, so they're left alone
      val snapshot = storage.table.currentSnapshot().snapshotId()
      plan() must beEmpty
      storage.metadata.compact(Partition.None) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
      // a new file can be merged with them
      append(storage, Seq("g" -> "A"))
      plan().map(_.length) mustEqual Seq(files.length + 1)
      visible(storage, "A") mustEqual ids.toSet + "g"
    }

    "not re-write a single file that can't be improved" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val file = appendSorted(storage, Seq("a", "b"))
      val size = storage.table.io().newInputFile(file).getLength
      def plan(sort: Option[org.geotools.api.filter.expression.Expression], target: Option[Long]): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, target, CompactionOptions(sort)).plan().map(_.files.map(_.location()))
      foreach(Seq(sort, None)) { sort =>
        // the file is smaller than the target size, but there's nothing to merge it with
        plan(sort, Some(size * 10)) must beEmpty
        plan(sort, None) must beEmpty
        // it still gets split up if it's too big
        plan(sort, Some(size / 10)) mustEqual Seq(Seq(file))
      }
      // small files that are next to each other are merged
      Seq(Seq("c", "d"), Seq("e", "f")).foreach(appendSorted(storage, _))
      Metadata.set(storage.table, Metadata.TargetFileSize, (size * 10).toString)
      val result = storage.metadata.compact(Partition.None, CompactionOptions(sort))
      result.removed must haveLength(3)
      result.added must haveLength(1)
      result.pending must beTrue
      // the result is a small file, but it's left alone, instead of being re-written every time
      val snapshot = storage.table.currentSnapshot().snapshotId()
      foreach(Seq(sort, None)) { sort =>
        storage.metadata.compact(Partition.None, CompactionOptions(sort)) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      }
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d", "e", "f")
    }

    "only re-write files with deletes once they pass the delete threshold" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val file = appendSorted(storage, Seq.tabulate(10)(i => s"a$i"))
      Metadata.set(storage.table, Metadata.TargetFileSize, storage.table.io().newInputFile(file).getLength.toString)
      def plan(options: CompactionOptions): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, storage.sizer.targetSize, options).plan().map(_.files.map(_.location()))
      def delete(id: String): Unit = {
        WithClose(storage.getUpdateWriter(ECQL.toFilter(s"name = '$id'"), 1)) { writer =>
          writer.hasNext must beTrue
          writer.next()
          writer.remove()
        }
      }

      delete("a0")
      foreach(Seq(sort, None)) { sort =>
        plan(CompactionOptions(sort, deleteThreshold = 0d)) mustEqual Seq(Seq(file))
        // the default threshold is 10%
        plan(CompactionOptions(sort)) must beEmpty
      }
      delete("a1")
      foreach(Seq(sort, None)) { sort =>
        plan(CompactionOptions(sort)) mustEqual Seq(Seq(file))
        plan(CompactionOptions(sort, deleteThreshold = 0.2)) must beEmpty
      }
      val result = storage.metadata.compact(Partition.None, CompactionOptions(sort))
      result.removed.map(_.location()) mustEqual Seq(file)
      result.added must haveLength(1)
      // note: the flag indicates that files were compacted, the next compaction won't find anything to do
      result.pending must beTrue
      storage.metadata.compact(Partition.None, CompactionOptions(sort)) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      liveDeletes(storage, storage.table.currentSnapshot()) must beEmpty
      visible(storage, "A") mustEqual Seq.tabulate(8)(i => s"a${i + 2}").toSet
    }

    "limit the number of files that are compacted at once" in withStorage { storage =>
      def plan(options: CompactionOptions): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, None, options).plan().map(_.files.map(_.location()))

      val large = appendSorted(storage, Seq.tabulate(1000)(i => "%04d".format(i)))
      val small = Seq(appendSorted(storage, Seq("a", "c")), appendSorted(storage, Seq("b", "d")))
      // the smallest files are merged first
      plan(CompactionOptions(maxFiles = 2)).map(_.toSet) mustEqual Seq(small.toSet)
      plan(CompactionOptions(maxFiles = 3)).map(_.toSet) mustEqual Seq((small :+ large).toSet)
      // files with deletes take priority
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name = '0000'"), 1)) { writer =>
        writer.hasNext must beTrue
        writer.next()
        writer.remove()
      }
      plan(CompactionOptions(maxFiles = 2, deleteThreshold = 0d)).map(_.toSet) must haveLength(1)
      plan(CompactionOptions(maxFiles = 2, deleteThreshold = 0d)).head must contain(large)
      // each compaction is limited, but repeated compactions will merge everything
      var result = storage.metadata.compact(Partition.None, CompactionOptions(maxFiles = 2))
      result.removed.map(_.location()).toSet mustEqual small.toSet
      result.pending must beTrue
      result = storage.metadata.compact(Partition.None, CompactionOptions(maxFiles = 2))
      result.removed must haveLength(2)
      result.pending must beTrue
      storage.metadata.compact(Partition.None, CompactionOptions(maxFiles = 2)) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      storage.metadata.files().scan() must haveLength(1)
      visible(storage, "A") must haveSize(1003)
    }

    "merge overlapping files a few at a time" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val ids = Seq.tabulate(6000)(i => "%04d".format(i))
      // each file covers the whole range of ids, so every file overlaps every other file
      val files = ids.grouped(6).toList.transpose.map(appendSorted(storage, _))
      Metadata.set(storage.table, Metadata.TargetFileSize, storage.table.io().newInputFile(files.head).getLength.toString)
      val options = CompactionOptions(sort, maxFiles = 3)
      new FileSystemCompaction(storage, Partition.None, storage.sizer.targetSize, options).plan().map(_.files.length) mustEqual Seq(3)
      var passes = 0
      var rewritten = 0
      var pending = true
      while (pending) {
        val result = storage.metadata.compact(Partition.None, options)
        result.removed.length must beLessThanOrEqualTo(3)
        rewritten += result.removed.length
        pending = result.pending
        passes += 1
        passes must beLessThan(50)
      }
      // none of the files overlap each other
      val bounds = storage.metadata.files().scan().map(_.file().location()).map { file =>
        val metadata = sortMetadata(storage, file)
        metadata("geomesa.fs.sort.min") -> metadata("geomesa.fs.sort.max")
      }.sorted
      bounds.length must beGreaterThan(1)
      foreach(bounds.sliding(2).toSeq) { case Seq((_, max), (min, _)) => max must beLessThanOrEqualTo(min) }
      visible(storage, "A") mustEqual ids.toSet
      foreach(storage.metadata.files().scan().map(_.file().location())) { file =>
        val read = WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
          org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1, Some(_ == file)))(_.map(_.getID).toList)
        read mustEqual read.sorted
      }
      // once it's done, there's nothing more to do
      val snapshot = storage.table.currentSnapshot().snapshotId()
      storage.metadata.compact(Partition.None, options) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
    }

    "sort files that are marked as sorted but are out of order" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val sorted = appendSorted(storage, Seq("a", "c", "e"))
      // note: the writer doesn't validate that the features are sorted
      val unsorted = appendSorted(storage, Seq("d", "b", "f"))
      val plans = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions(sort)).plan()
      plans.map(_.sorted) mustEqual Seq(true)
      plans.map(_.files.length) mustEqual Seq(2)
      // the merge fails, so the file that is out of order is sorted, and the merge is tried again
      val result = storage.metadata.compact(Partition.None, CompactionOptions(sort))
      result.removed.map(_.location()) must containTheSameElementsAs(Seq(sorted, unsorted))
      result.added must haveLength(1)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d", "e", "f")
      // only the files that are committed are left
      val root = Paths.get(java.net.URI.create(storage.table.location()))
      val files = WithClose(Files.walk(root))(_.iterator().asScala.map(_.toString).filter(_.endsWith(".parquet")).toList)
      files must haveLength(3)
      storage.metadata.compact(Partition.None, CompactionOptions(sort)) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      // the same applies when keeping the existing sort
      Seq(Seq("h", "g"), Seq("i", "j")).foreach(appendSorted(storage, _))
      storage.metadata.compact(Partition.None).removed must haveLength(3)
      snapshotOrder(storage) mustEqual Seq("a", "b", "c", "d", "e", "f", "g", "h", "i", "j")
      sortMetadata(storage, storage.metadata.files().scan().head.file().location()).get("geomesa.fs.sort") must beSome("name")
    }

    "sort features that have null sort values" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      Seq(Seq("a" -> "a", "0" -> null, "c" -> "c"), Seq("1" -> null, "b" -> "b", "2" -> null)).foreach { features =>
        WithClose(storage.getWriter(Partition.None)) { writer =>
          features.foreach { case (id, name) => writer.write(ScalaSimpleFeature.create(storage.sft, id, name, "POINT (1 1)")) }
        }
      }
      QueryProperties.SortMemoryThreshold.threadLocalValue.set("1kb")
      try {
        compactAll(storage, CompactionOptions(sort))
      } finally {
        QueryProperties.SortMemoryThreshold.threadLocalValue.remove()
      }
      // nulls are sorted last
      snapshotOrder(storage).take(3) mustEqual Seq("a", "b", "c")
      snapshotOrder(storage).drop(3) must containTheSameElementsAs(Seq("0", "1", "2"))
      // the memory used for sorting can also be set directly
      CompactionOptions(sortMemory = 0) must throwAn[IllegalArgumentException]
      CompactionOptions(sortMemory = 1024).sortMemory mustEqual 1024L
    }

    "only merge or split files that are well outside of the target size" in withStorage { storage =>
      val files = Seq(Seq("a", "b"), Seq("c", "d")).map(appendSorted(storage, _))
      val size = storage.table.io().newInputFile(files.head).getLength
      def plan(target: Long): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, Some(target), CompactionOptions()).plan().map(_.files.map(_.location()))
      // files are left alone if they're between 75% and 180% of the target size
      plan(size) must beEmpty
      plan((size / 0.8).toLong) must beEmpty
      plan((size / 1.7).toLong) must beEmpty
      // smaller files are merged, as long as that results in fewer files
      plan((size / 0.7).toLong) must beEmpty
      plan((size / 0.4).toLong).map(_.toSet) mustEqual Seq(files.toSet)
      // larger files are split, by themselves
      plan((size / 1.9).toLong) must containTheSameElementsAs(files.map(Seq(_)))
    }

    "not keep trying to split a file that was already compacted with the same target size" in withStorage { storage =>
      // note: with small files, the size estimate isn't accurate enough to split up the file
      append(storage, Seq.tabulate(20)(i => s"a$i" -> "A"))
      val file = storage.metadata.files().scan().head.file()
      def plan(): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, storage.sizer.targetSize, CompactionOptions()).plan().map(_.files.map(_.location()))

      Metadata.set(storage.table, Metadata.TargetFileSize, (file.fileSizeInBytes() / 2).toString)
      plan() mustEqual Seq(Seq(file.location()))
      val result = storage.metadata.compact(Partition.None)
      result.removed must haveLength(1)
      result.pending must beFalse
      // the target size is tracked in the files that were written
      foreach(result.added) { added =>
        compactionMetadata(storage, added.location()).get("geomesa.fs.compaction.target-size") must beSome((file.fileSizeInBytes() / 2).toString)
      }
      result.added.flatMap(f => compactionMetadata(storage, f.location()).get("geomesa.fs.compaction")).distinct must haveLength(1)
      // the files are still too big, as they're mostly overhead, but we already tried to split them
      val snapshot = storage.table.currentSnapshot().snapshotId()
      foreach(storage.metadata.files().scan())(_.file().fileSizeInBytes() must beGreaterThan((file.fileSizeInBytes() * 0.9).toLong))
      plan() must beEmpty
      storage.metadata.compact(Partition.None) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
      // if the target size changes, then we try again
      Metadata.set(storage.table, Metadata.TargetFileSize, (file.fileSizeInBytes() / 3).toString)
      plan() must not(beEmpty)
      visible(storage, "A") must haveSize(20)
    }

    "clean up staged files if a later group fails" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val first = appendSorted(storage, Seq("a", "b"))
      val target = Some(storage.table.io().newInputFile(first).getLength)
      Seq(Seq("0", "2"), Seq("1", "3"), Seq("f", "h")).foreach(appendSorted(storage, _))
      val missing = appendSorted(storage, Seq("g", "g"))
      val compaction = new FileSystemCompaction(storage, Partition.None, target, CompactionOptions(sort))
      // two groups, on either side of the first file - note that planning caches the file metadata
      compaction.plan().map(_.files.length) mustEqual Seq(2, 2)
      def staged(): Set[String] = {
        val root = Paths.get(java.net.URI.create(storage.table.location()))
        WithClose(Files.walk(root))(_.iterator().asScala.map(_.toString).filter(_.endsWith(".parquet")).toSet)
      }
      Files.delete(Paths.get(java.net.URI.create(missing)))
      val before = staged()
      val snapshot = storage.table.currentSnapshot().snapshotId()
      compaction.compact() must throwA[RuntimeException]
      staged() mustEqual before
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
    }

    "only merge small files of a similar size while a partition is being written to" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val active = CompactionOptions(sort, idleTime = Some(1.hour))
      def plan(options: CompactionOptions): Seq[Seq[String]] =
        new FileSystemCompaction(storage, Partition.None, None, options).plan().map(_.files.map(_.location()))

      // every file overlaps, but there aren't enough of them to merge yet
      val files = Seq.tabulate(3)(i => appendSorted(storage, Seq(s"a$i", s"z$i")))
      plan(active) must beEmpty
      storage.metadata.compact(Partition.None, active) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      // without the idle time, they would be merged
      plan(CompactionOptions(sort)).map(_.toSet) mustEqual Seq(files.toSet)
      val fourth = appendSorted(storage, Seq("a3", "z3"))
      val added = storage.table.currentSnapshot().timestampMillis()
      plan(active).map(_.toSet) mustEqual Seq((files :+ fourth).toSet)
      val result = storage.metadata.compact(Partition.None, active)
      result.removed must haveLength(4)
      result.added must haveLength(1)
      result.pending must beTrue
      storage.metadata.compact(Partition.None, active) mustEqual CompactionResult(Seq.empty, Seq.empty, pending = false)
      // the compaction tracks when the data was added
      storage.table.currentSnapshot().summary().get("geomesa.compaction.data-time").toLong must beLessThanOrEqualTo(added)
      // files of different sizes aren't merged, even though they overlap
      appendSorted(storage, Seq.tabulate(1000)(i => "b%04d".format(i)))
      plan(active) must beEmpty
      // once the partition is idle, the overlapping files are merged
      Thread.sleep(100)
      plan(CompactionOptions(sort, idleTime = Some(20.millis))).map(_.length) mustEqual Seq(2)
      storage.metadata.compact(Partition.None, CompactionOptions(sort, idleTime = Some(20.millis))).removed must haveLength(2)
      storage.metadata.files().scan() must haveLength(1)
      // the idle time is based on when the data was added, not when it was compacted
      plan(CompactionOptions(sort, idleTime = Some(20.millis))) must beEmpty
      appendSorted(storage, Seq("c0"))
      plan(active) must beEmpty
    }

    "incrementally compact a stream of small files" in withStorage { storage =>
      val sort = Some(ECQL.toExpression("name"))
      val options = CompactionOptions(sort, maxFiles = 8, idleTime = Some(1.hour))
      val random = new scala.util.Random(-1)
      val ids = random.shuffle(Seq.tabulate(4000)(i => "%04d".format(i)))
      var merged = 0L
      var full = 0L
      var passes = 0
      // each chunk covers the whole range of ids, so every chunk overlaps every other file
      ids.grouped(50).foreach { chunk =>
        appendSorted(storage, chunk.sorted)
        // track how much we'd have to re-write if we merged all the overlapping files after every chunk
        full += storage.metadata.files().scan().map(_.file().recordCount()).sum
        var pending = true
        while (pending) {
          val result = storage.metadata.compact(Partition.None, options)
          merged += result.removed.map(_.recordCount()).sum
          pending = result.pending
          passes += 1
          passes must beLessThan(1000)
        }
      }
      // each feature is only re-written a few times
      merged must beLessThan(4000L * 6)
      merged must beLessThan(full / 5)
      val remaining = storage.metadata.files().scan().map(_.file())
      remaining.length must beLessThan(20)
      remaining.map(_.recordCount()).sum mustEqual 4000L
      foreach(remaining) { file =>
        sortMetadata(storage, file.location()).get("geomesa.fs.sort") must beSome("name")
        val read = WithClose(new IcebergParquetScan(storage.table, storage.schema.read(None, None, Set.empty).schema,
          org.apache.iceberg.expressions.Expressions.alwaysTrue(), 1, Some(_ == file.location())))(_.map(_.getID).toList)
        read mustEqual read.sorted
      }
      // once the partition is idle, everything is merged
      passes = 0
      while (storage.metadata.compact(Partition.None, CompactionOptions(sort)).pending) {
        passes += 1
        passes must beLessThan(10)
      }
      storage.metadata.files().scan() must haveLength(1)
      snapshotOrder(storage) mustEqual ids.sorted
    }

    "compact partitions that hold null values" in {
      foreach(Seq("attribute:attribute=name", "attribute:attribute=name:width=2", "hash:attribute=name:buckets=4")) { scheme =>
        withStorage({ storage =>
          // note: null values go into a default partition
          Seq("a", "b").foreach { id =>
            WithClose(storage.getMultiPartitionWriter())(_.write(ScalaSimpleFeature.create(storage.sft, id, null, "POINT (1 1)")))
          }
          WithClose(storage.getMultiPartitionWriter())(_.write(ScalaSimpleFeature.create(storage.sft, "c", "zz", "POINT (1 1)")))
          // note: for the hash scheme, the non-null value may end up in the same partition
          val (partition, files) = storage.metadata.files().scan().groupBy(t => storage.metadata.partition(t.file())).maxBy(_._2.length)
          files.length must beGreaterThanOrEqualTo(2)
          storage.metadata.files().forPartition(partition).scan().count(t => storage.metadata.partition(t.file()) == partition) mustEqual files.length
          new FileSystemCompaction(storage, partition, None, CompactionOptions()).plan().map(_.files.length) mustEqual Seq(files.length)
          val result = storage.metadata.compact(partition)
          result.removed must haveLength(files.length)
          result.added must haveLength(1)
          visible(storage, "") mustEqual Set("a", "b", "c")
        }, partitions = Seq(scheme))
      }
    }

    "create a separate complete summary for every split output file" in withStorage { storage =>
      append(storage, Seq("a" -> "A", "b" -> "B", "public" -> "", "null" -> null))
      Metadata.set(storage.table, Metadata.TargetFileSize, "1")
      storage.metadata.compact(Partition.None)
      storage.metadata.files().scan() must haveLength(4)
      visible(storage, "A,B,C") mustEqual Set("a", "b", "public", "null")
      assertSummaries(storage)
      success
    }

    "keep concurrent appends while replacing only the pinned inputs" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plans = compaction.plan()
      append(storage, Seq("new" -> "C"))
      val outputs = plans.map(compaction.prepare)
      compaction.commit(plans, outputs)
      visible(storage, "A,B,C") mustEqual Set("a", "new")
    }

    "reject concurrent deletes without publishing staged rows" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      append(storage, Seq("b" -> "B"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plans = compaction.plan()
      val outputs = plans.map(compaction.prepare)
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name = 'b'"), 1)) { writer => writer.next(); writer.remove() }
      compaction.commit(plans, outputs) must throwA[ValidationException]
      visible(storage, "A,B,C") mustEqual Set("a")
    }

    "reject incompatible partition evolution without replacing files" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      val snapshot = storage.table.currentSnapshot().snapshotId()
      storage.table.updateSpec().addField("name").commit()
      new FileSystemCompaction(storage, Partition.None, None, CompactionOptions()).plan() must throwAn[IllegalArgumentException]
      val reloaded = storage.copy(schemes = org.locationtech.geomesa.fs.storage.core.schemes.PartitionSchemeFactory
        .load(storage.schema, storage.table.spec()))
      new FileSystemCompaction(reloaded, Partition.None, None, CompactionOptions()).plan() must throwAn[IllegalArgumentException]
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
    }

    "reject a schema change after planning" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      append(storage, Seq("b" -> "A"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plan = compaction.plan().head
      storage.table.updateSchema().addColumn("new", org.apache.iceberg.types.Types.StringType.get()).commit()
      compaction.prepare(plan) must throwAn[IllegalArgumentException]
      storage.metadata.files().scan().map(_.file().location()).toSet mustEqual plan.files.map(_.location()).toSet
    }

    "reject incomplete or inconsistent staged outputs before committing" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      append(storage, Seq("b" -> "A"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plans = compaction.plan()
      val output = compaction.prepare(plans.head)
      val snapshot = storage.table.currentSnapshot().snapshotId()
      compaction.commit(plans, Seq.empty) must throwAn[IllegalArgumentException]
      compaction.commit(plans, Seq(output.copy(rows = 99L))) must throwAn[IllegalArgumentException]
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
    }

    "leave the snapshot untouched if an input cannot be read" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      append(storage, Seq("b" -> "A"))
      val compaction = new FileSystemCompaction(storage, Partition.None, None, CompactionOptions())
      val plans = compaction.plan()
      val snapshot = storage.table.currentSnapshot().snapshotId()
      storage.table.io().deleteFile(plans.head.files.head.location())
      compaction.prepare(plans.head) must throwA[RuntimeException]
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot
    }

    "abort compaction and preserve inputs when a scan worker encounters a linkage error" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      append(storage, Seq("b" -> "A"))
      val snapshot = storage.table.currentSnapshot()
      val inputs = storage.metadata.files().scan().map(_.file().location())
      val error = new NoClassDefFoundError("missing delete-loader dependency")
      val io = Mockito.mock(classOf[FileIO], AdditionalAnswers.delegatesTo(storage.table.io()))
      Mockito.doThrow(error).when(io).newInputFile(ArgumentMatchers.any(classOf[DataFile]))
      val table = Mockito.mock(classOf[Table], AdditionalAnswers.delegatesTo(storage.table))
      Mockito.doReturn(io, Array.empty[AnyRef]: _*).when(table).io()

      new FileSystemCompaction(storage.copy(table = table), Partition.None, None, CompactionOptions()).compact() must
        throwA[RuntimeException].like { case e => e.getCause must beTheSameAs(error) }

      storage.table.refresh()
      storage.table.currentSnapshot().snapshotId() mustEqual snapshot.snapshotId()
      storage.metadata.files().scan().map(_.file().location()).toSet mustEqual inputs.toSet
      foreach(inputs)(path => storage.table.io().newInputFile(path).exists() must beTrue)
      visible(storage, "A") mustEqual Set("a", "b")
    }

    "remove completely deleted inputs without creating an empty output" in withStorage { storage =>
      append(storage, Seq("a" -> "A"))
      WithClose(storage.getUpdateWriter(ECQL.toFilter("name = 'a'"), 1)) { writer => writer.next(); writer.remove() }
      val snapshot = storage.table.currentSnapshot()
      val deletes = liveDeletes(storage, snapshot)
      deletes must haveLength(1)
      storage.metadata.compact(Partition.None)
      storage.metadata.files().scan() must beEmpty
      liveDeletes(storage, storage.table.currentSnapshot()) must beEmpty
      foreach(deletes)(d => storage.table.io().newInputFile(d.location()).exists() must beTrue)
      snapshotRows(storage, snapshot) must beEmpty
    }
  }
}
