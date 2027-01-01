/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.tools.ingest

import org.geotools.api.data.{DataStoreFinder, Query, Transaction}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.fs.data.FileSystemDataStore
import org.locationtech.geomesa.fs.storage.core.Metadata
import org.locationtech.geomesa.fs.tools.compact.FsCompactCommand
import org.locationtech.geomesa.fs.tools.ingest.container.FsContainerTest
import org.locationtech.geomesa.utils.geotools.{FeatureUtils, SimpleFeatureTypes}
import org.locationtech.geomesa.utils.io.WithClose
import org.locationtech.geomesa.utils.text.WKTUtils
import org.locationtech.jts.geom._
import org.specs2.matcher.MatchResult
import org.specs2.mutable.SpecificationWithJUnit

class CompactCommandTest extends SpecificationWithJUnit with FsContainerTest {

  import org.locationtech.geomesa.fs.storage.core.RichSimpleFeatureType

  import scala.collection.JavaConverters._

  sequential

  val pt       = WKTUtils.read("POINT(0 0)")
  val line     = WKTUtils.read("LINESTRING(0 0, 1 1, 4 4)")
  val polygon  = WKTUtils.read("POLYGON((10 10, 10 20, 20 20, 20 10, 10 10), (11 11, 19 11, 19 19, 11 19, 11 11))")
  val mpt      = WKTUtils.read("MULTIPOINT((0 0), (1 1))")
  val mline    = WKTUtils.read("MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))")
  val mpolygon = WKTUtils.read("MULTIPOLYGON(((0 0, 1 0, 1 1, 0 0)), ((10 10, 10 20, 20 20, 20 10, 10 10), (11 11, 19 11, 19 19, 11 19, 11 11)))")

  val sft = SimpleFeatureTypes.createType("parquet",
    "name:String,age:Int,dtg:Date," +
      "*geom:MultiLineString:srid=4326,pt:Point,line:LineString," +
        "poly:Polygon,mpt:MultiPoint,mline:MultiLineString,mpoly:MultiPolygon")
  sft.setScheme("daily")

  val numFeatures = 10000
  val targetFileSize = 18000L // close to the size of a full partition, which is mostly the geometry footer overhead
  val smallTargetFileSize = 9000L // less than half the size of a full partition

  val bucket = "geomesa"

  val path = s"s3://$bucket/${getClass.getSimpleName}/"

  def features(sft: SimpleFeatureType): Seq[ScalaSimpleFeature] = {
    Seq.tabulate(numFeatures) { i =>
      ScalaSimpleFeature.create(sft,
        s"$i", s"test$i", 100 + i, s"2017-06-0${5 + (i % 3)}T04:03:02.0001Z", s"MULTILINESTRING((0 0, 10 10.${i % 10}))",
        pt, line, polygon, mpt, mline, mpolygon)
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    WithClose(DataStoreFinder.getDataStore(dsParams.asJava)) { ds =>
      ds.createSchema(sft)
      // create 2 files per partition
      features(sft).grouped(numFeatures / 2).foreach { feats =>
        WithClose(ds.getFeatureWriterAppend(sft.getTypeName, Transaction.AUTO_COMMIT)) { writer =>
          feats.foreach(FeatureUtils.write(writer, _, useProvidedFid = true))
        }
      }
    }
  }

  "Compaction command" should {
    "be multiple files per partition before compacting" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        var count = 0
        val fs = ds.getFeatureSource(sft.getTypeName)
        WithClose(fs.getFeatures.features) { iter =>
          while (iter.hasNext) {
            val feat = iter.next
            feat.getDefaultGeometry.asInstanceOf[MultiLineString].isEmpty mustEqual false
            featureMustHaveProperGeometries(feat)
            count += 1
          }
        }
        count mustEqual numFeatures
        fs.getCount(Query.ALL) mustEqual numFeatures
        ds.storage(sft.getTypeName).metadata.files().scan() must haveLength(6)
      }
    }

    "run successfully" in {
      val command = new FsCompactCommand()
      command.params.featureName = sft.getTypeName
      // Container endpoints change between test executions while the S3 bucket name stays the same.
      command.params.configuration = (configs + ("fs.s3a.impl.disable.cache" -> "true")).toList.asJava
      command.execute() must not(throwAn[Exception])
    }

    "be one file per partition after compacting" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.storage(sft.getTypeName).metadata.files().scan() must haveLength(3)

        var count = 0
        val fs = ds.getFeatureSource(sft.getTypeName)
        WithClose(fs.getFeatures.features) { iter =>
          while (iter.hasNext) {
            val feat = iter.next
            feat.getDefaultGeometry.asInstanceOf[MultiLineString].isEmpty mustEqual false
            featureMustHaveProperGeometries(feat)
            count += 1
          }
        }
        count mustEqual numFeatures
        fs.getCount(Query.ALL) mustEqual numFeatures
      }
    }

    "run successfully with target file size" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        Metadata.set(ds.storage(sft.getTypeName).table, Metadata.TargetFileSize, targetFileSize.toString)
      }
      val command = new FsCompactCommand()
      command.params.featureName = sft.getTypeName
      // Container endpoints change between test executions while the S3 bucket name stays the same.
      command.params.configuration = (configs + ("fs.s3a.impl.disable.cache" -> "true")).toList.asJava
      command.execute() must not(throwAn[Exception])
    }

    "not split files that are close to the target file size" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        val storage = ds.storage(sft.getTypeName)
        // the files are a bit bigger than the target size, but not enough to be worth splitting
        foreach(storage.metadata.files().scan().groupBy(_.partition).values) { partition =>
          partition must haveLength(1)
          partition.head.file().fileSizeInBytes() must beBetween(targetFileSize, (targetFileSize * 1.8).toLong)
        }
        ds.getFeatureSource(sft.getTypeName).getCount(Query.ALL) mustEqual numFeatures
      }
    }

    "run successfully with a smaller target file size" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        Metadata.set(ds.storage(sft.getTypeName).table, Metadata.TargetFileSize, smallTargetFileSize.toString)
      }
      val command = new FsCompactCommand()
      command.params.featureName = sft.getTypeName
      // Container endpoints change between test executions while the S3 bucket name stays the same.
      command.params.configuration = (configs + ("fs.s3a.impl.disable.cache" -> "true")).toList.asJava
      command.execute() must not(throwAn[Exception])
    }

    "be multiple files per partition after compacting with a smaller target file size" in {
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        val storage = ds.storage(sft.getTypeName)
        foreach(storage.metadata.files().scan().groupBy(_.partition).values) { partition =>
          // note: the files are mostly overhead, so we can't check the sizes, but the features are split up between them
          partition.size must beGreaterThan(1)
          foreach(partition)(_.file().recordCount() must beLessThan(numFeatures / 3L))
        }

        var count = 0
        val fs = ds.getFeatureSource(sft.getTypeName)
        WithClose(fs.getFeatures.features) { iter =>
          while (iter.hasNext) {
            val feat = iter.next
            feat.getDefaultGeometry.asInstanceOf[MultiLineString].isEmpty mustEqual false
            featureMustHaveProperGeometries(feat)
            count += 1
          }
        }
        count mustEqual numFeatures
        fs.getCount(Query.ALL) mustEqual numFeatures
      }
    }

    "not keep splitting files with the same target file size" in {
      val files = WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.storage(sft.getTypeName).metadata.files().scan().map(_.file().location()).toSet
      }
      val command = new FsCompactCommand()
      command.params.featureName = sft.getTypeName
      // Container endpoints change between test executions while the S3 bucket name stays the same.
      command.params.configuration = (configs + ("fs.s3a.impl.disable.cache" -> "true")).toList.asJava
      command.execute() must not(throwAn[Exception])
      WithClose(DataStoreFinder.getDataStore(dsParams.asJava).asInstanceOf[FileSystemDataStore]) { ds =>
        ds.storage(sft.getTypeName).metadata.files().scan().map(_.file().location()).toSet mustEqual files
      }
    }
  }

  def featureMustHaveProperGeometries(sf: SimpleFeature): MatchResult[Any] = {
    sf.getAttribute("pt") mustEqual pt
    sf.getAttribute("line") mustEqual line
    sf.getAttribute("poly") mustEqual polygon
    sf.getAttribute("mpt") mustEqual mpt
    sf.getAttribute("mline") mustEqual mline
    sf.getAttribute("mpoly") mustEqual mpolygon
  }
}
