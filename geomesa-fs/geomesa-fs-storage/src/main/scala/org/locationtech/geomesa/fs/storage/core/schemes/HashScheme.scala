/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core
package schemes

import org.apache.iceberg.expressions.{Expression, Expressions}
import org.apache.iceberg.transforms.PartitionSpecVisitor
import org.apache.iceberg.{PartitionField, PartitionSpec, Schema, StructLike}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.locationtech.geomesa.filter.FilterHelper
import org.locationtech.geomesa.filter.function.{BucketHashFunction, MurmurHashFunction}
import org.locationtech.geomesa.fs.storage.core.iceberg.SimpleFeatureIcebergSchema
import org.locationtech.geomesa.fs.storage.core.schema.ColumnName
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionScheme.EnumeratedScheme
import org.locationtech.geomesa.fs.storage.core.schemes.PartitionSchemeFactory.BaseSpecVisitor

/**
 * Hash (bucket) scheme
 *
 * @param attribute attribute name
 * @param index index of the attribute in the feature type
 * @param buckets number of buckets values are hashed into
 * @param hasher type-specific hasher
 */
case class HashScheme[T](attribute: String, index: Int, buckets: Int, hasher: MurmurHashFunction.Hashing[T])
    extends PartitionScheme with EnumeratedScheme {

  import FilterHelper.ff

  override val name: String = s"${HashScheme.Name}:attribute=$attribute:buckets=$buckets"

  override val column: String = ColumnName.encode(attribute)

  private val format = s"%0${(buckets - 1).toString.length}d"
  private val default = PartitionKey(name, format.format(0))

  override def getPartition(feature: SimpleFeature): PartitionKey = {
    val value = feature.getAttribute(index)
    if (value == null) {
      default
    } else {
      PartitionKey(name, format.format((hasher(value.asInstanceOf[T]) & Int.MaxValue) % buckets))
    }
  }

  override def getCoveringFilter(partition: PartitionKey): Filter = {
    val fn = BucketHashFunction.Name.getFunctionName
    val filter = ff.equals(ff.function(fn, ff.property(attribute), ff.literal(buckets)), ff.literal(partition.value.toInt))
    // note: null values are written to the default partition
    if (partition == default) { ff.or(ff.isNull(ff.property(attribute)), filter) } else { filter }
  }

  override def getCoveringExpression(partition: PartitionKey): Expression = {
    val expression = Expressions.equal(Expressions.bucket[Integer](column, buckets), Integer.valueOf(partition.value))
    // note: null values are written to the default partition, but the values in the data file are still null,
    // so we have to match on nulls to prevent the data file from being excluded based on its column stats
    if (partition == default) { Expressions.or(Expressions.isNull(column), expression) } else { expression }
  }

  override def spec(b: PartitionSpec.Builder): PartitionSpec.Builder = b.bucket(column, buckets)

  override def getPartition(partition: StructLike, i: Int): PartitionKey =
    PartitionKey(name, format.format(partition.get(i, classOf[Integer])))

  override def partitions: Seq[PartitionKey] = Seq.tabulate(buckets)(i => PartitionKey(name, format.format(i)))
}

object HashScheme extends PartitionSchemeFactory {

  import scala.collection.JavaConverters._

  val Name = "hash"

  override def load(sft: SimpleFeatureType, scheme: String): Option[PartitionScheme] = {
    val opts = SchemeOpts(scheme)
    if (opts.name != Name) { None } else {
      val attribute = opts.getSingle("attribute").orNull
      require(attribute != null, s"Hash scheme requires an attribute to be specified with 'attribute=<attribute>'")
      val index = attributeIndex(sft, attribute)
      val binding = sft.getDescriptor(index).getType.getBinding
      val hasher = MurmurHashFunction.Hashers.find(_.binding.isAssignableFrom(binding)).orNull
      require(hasher != null, s"Invalid type binding '${binding.getName}' of attribute '$attribute'")
      val buckets = opts.getSingle("buckets").orNull
      require(buckets != null, s"Hash scheme requires a number of buckets to be specified with 'buckets=<n>'")
      Some(new HashScheme(attribute, index, buckets.toInt, hasher))
    }
  }

  override def load(schema: SimpleFeatureIcebergSchema, spec: Schema, field: PartitionField): Option[PartitionScheme] = {
    PartitionSpecVisitor.visit(spec, field, new BaseSpecVisitor() {
      override def bucket(sourceName: String, sourceId: Int, numBuckets: Int): Option[PartitionScheme] = {
        schema.sft.getAttributeDescriptors.asScala.find(d => sourceName == ColumnName.encode(d.getLocalName)).flatMap { d =>
          val binding = d.getType.getBinding
          MurmurHashFunction.Hashers.find(_.binding.isAssignableFrom(binding)).map { hasher =>
            val attribute = d.getLocalName
            new HashScheme(attribute, schema.sft.indexOf(attribute), numBuckets, hasher)
          }
        }
      }
    })
  }
}
