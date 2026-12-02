/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.parquet.schema

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg.mapping.NameMappingParser
import org.apache.iceberg.parquet.{ParquetSchemaUtil, TypeToMessageType}
import org.apache.iceberg.types.Types.NestedField
import org.apache.parquet.conf.{ParquetConfiguration, PlainParquetConfiguration}
import org.apache.parquet.hadoop.api.InitContext
import org.apache.parquet.hadoop.metadata.FileMetaData
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.apache.parquet.schema._
import org.geotools.api.feature.simple.SimpleFeatureType
import org.locationtech.geomesa.fs.storage.core.iceberg.SimpleFeatureIcebergSchema
import org.locationtech.geomesa.fs.storage.core.parquet.schema.GeometrySchema.GeometryEncoding
import org.locationtech.geomesa.fs.storage.core.parquet.schema.SimpleFeatureParquetSchema.ParquetFields
import org.locationtech.geomesa.fs.storage.core.schema.{BoundingBoxField, ColumnName, SimpleFeatureSchema, ZValueField}
import org.locationtech.geomesa.utils.geotools.ObjectType.ObjectType
import org.locationtech.geomesa.utils.geotools.{ObjectType, SimpleFeatureTypes}

/**
 * A paired simple feature type and parquet schema
 *
 * @param sft simple feature type
 * @param metadata file metadata
 * @param messageType parquet schema
 * @param fields parquet message schema
 */
class SimpleFeatureParquetSchema private (
    val sft: SimpleFeatureType,
    val metadata: java.util.Map[String, String],
    val messageType: MessageType,
    fields: ParquetFields) {

  /**
   * Gets the schema used for reading (excludes some columns only used for partitioning)
   *
   * @return
   */
  def read(): SimpleFeatureParquetSchema = {
    val fieldFilter =
      fields.fields.map(_.getName)
        .filterNot(n => n.endsWith(ZValueField.Z2ValueFieldSuffix) || n.endsWith(ZValueField.XZ2ValueFieldSuffix))
    new SimpleFeatureParquetSchema(sft, metadata, fields.toMessageType(sft.getTypeName, fieldFilter.toSet), fields)
  }
}

object SimpleFeatureParquetSchema extends LazyLogging {

  import SimpleFeatureSchema._
  import org.locationtech.geomesa.utils.geotools.RichAttributeDescriptors.RichAttributeDescriptor

  import scala.collection.JavaConverters._

  /**
   * Encodes the feature type in the conf
   *
   * @param conf conf
   * @param sft feature type
   */
  def setSft(conf: ParquetConfiguration, sft: SimpleFeatureType): Unit =
    sftConf(sft).foreach { case (k, v) => conf.set(k, v) }

  /**
   * Simple feature type configuration
   *
   * @param sft simple feature type
   * @return
   */
  def sftConf(sft: SimpleFeatureType): Map[String, String] = {
    Map(
      SftNameKey -> Option(sft.getName.getNamespaceURI).map(ns => s"$ns:${sft.getTypeName}").getOrElse(sft.getTypeName),
      SftSpecKey -> SimpleFeatureTypes.encodeType(sft, includeUserData = true)
    )
  }

  /**
    * Extract the simple feature type from a parquet read context. The read context
    * contains both file metadata and the provided read conf
    *
    * @param context parquet read context
    * @return
    */
  def read(context: InitContext): Option[SimpleFeatureParquetSchema] = {
    // copy in the file level metadata
    val kvMeta = context.getKeyValueMetadata.asScala.collect { case (k, v) if !v.isEmpty => k -> v.iterator.next }
    // noinspection ScalaDeprecation
    val gmMeta = Seq(SftNameKey, SftSpecKey).flatMap { key =>
      val value =
        try { context.getParquetConfiguration.get(key) } catch {
          // noinspection ScalaDeprecation - use the older method for spark compatibility
          case _: NoSuchMethodError => context.getConfiguration.get(key)
        }
      Option(value).map(key -> _)
    }
    // note: context meta goes second so that transforms override the file-level keys
    apply(new PlainParquetConfiguration((kvMeta.toMap ++ gmMeta.toMap).asJava)).map(_.read())
  }

  /**
    * Extract the simple feature type from an existing parquet file, without any known read context
    *
    * @param footer parquet file footer
    * @return
    */
  def read(footer: FileMetaData): Option[SimpleFeatureParquetSchema] =
    apply(new PlainParquetConfiguration(footer.getKeyValueMetaData)).map(_.read())

  /**
   * Get a schema for writing. Encoding can be configured through attribute `encoding` user data.
   *
   * @param conf write configuration, including the sft spec
   * @return
   */
  def apply(conf: ParquetConfiguration): Option[SimpleFeatureParquetSchema] = {
    for {
      name <- Option(conf.get(SftNameKey))
      spec <- Option(conf.get(SftSpecKey))
    } yield {
      val sft = SimpleFeatureTypes.createImmutableType(name, spec)
      val metadata = Map(
        SftNameKey -> name,
        SftSpecKey -> spec,
      ) ++ Option(conf.get(PartitionKey)).map(PartitionKey -> _)
      val parquet = schema(sft, Option(conf.get(RequiredGeometryKey)).toSeq.flatMap(_.split(",")).toSet)
      val messageType = {
        val base = parquet.toMessageType(sft.getTypeName)
        // if an iceberg name mapping is provided, stamp the table's field ids onto the schema by name,
        // so that written files are read back by field id rather than falling back to name-based mapping
        Option(conf.get(IcebergNameMappingKey)) match {
          case None => base
          case Some(json) => ParquetSchemaUtil.applyNameMapping(base, NameMappingParser.fromJson(json))
        }
      }
      new SimpleFeatureParquetSchema(sft, metadata.asJava, messageType, parquet)
    }
  }

  /**
   * Gets the parquet schema for a feature type
   *
   * @param sft simple feature type
   * @param conf storage configuration
   * @return
   */
  def apply(sft: SimpleFeatureType, conf: Map[String, String]): SimpleFeatureParquetSchema = {
    val config = new PlainParquetConfiguration(conf.asJava)
    setSft(config, sft)
    apply(config).get
  }

  /**
   * Get the message type for a simple feature type. We need the full sft in order to ensure field ids are
   * consistent, but the schema may be reduced (e.g. on read) based on the filter sft
   *
   * @param sft simple feature type
   * @param requiredGeometries column names of any geometries that are required - a geometry and the fields
   *                           derived from it are always populated together, so they are required together
   * @return
   */
  private def schema(sft: SimpleFeatureType, requiredGeometries: Set[String]): ParquetFields = {
    val builder = Seq.newBuilder[Type]
    builder +=
      Types.required(PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named(FeatureIdField)
    builder +=
      Types.optional(PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named(VisibilitiesField)

    sft.getAttributeDescriptors.asScala.foreach { d =>
      val name = ColumnName(d.getLocalName)
      val objectType = ObjectType.selectType(d)
      if (objectType.head == ObjectType.GEOMETRY) {
        val encoding = d.getEncoding.fold[GeometryEncoding](GeometryEncoding.GeoParquetWkb)(GeometryEncoding.apply)
        val required = requiredGeometries.contains(name.column)
        val repetition = if (required) { Repetition.REQUIRED } else { Repetition.OPTIONAL }
        builder += encoding.schema(objectType(1), repetition).named(name.column)
        builder += BoundingBoxField.parquetSchema(name.column, required)
        builder += ZValueField.parquetSchema(name.column, objectType(1), required)
      } else if (objectType.last == ObjectType.JSON) {
        builder += d.getJsonSchema().fold(buildVariantType(name.column))(buildStructuralType(name.column, _))
      } else {
        builder += buildType(name.column, objectType)
      }
    }
    ParquetFields(builder.result())
  }

  /**
   * Builds the schema type for an attribute
   *
   * @param name field name
   * @param bindings object type
   * @param repetition repetition
   * @return
   */
  private def buildType(
      name: String,
      bindings: Seq[ObjectType],
      repetition: Repetition = Repetition.OPTIONAL): Type = {
    val builder = bindings.head match {
      case ObjectType.INT     => Types.primitive(PrimitiveTypeName.INT32, repetition)
      case ObjectType.DOUBLE  => Types.primitive(PrimitiveTypeName.DOUBLE, repetition)
      case ObjectType.LONG    => Types.primitive(PrimitiveTypeName.INT64, repetition)
      case ObjectType.FLOAT   => Types.primitive(PrimitiveTypeName.FLOAT, repetition)
      case ObjectType.BOOLEAN => Types.primitive(PrimitiveTypeName.BOOLEAN, repetition)
      case ObjectType.BYTES   => Types.primitive(PrimitiveTypeName.BINARY, repetition)

      case ObjectType.STRING =>
        Types.primitive(PrimitiveTypeName.BINARY, repetition)
          .as(LogicalTypeAnnotation.stringType())

      case ObjectType.DATE =>
        Types.primitive(PrimitiveTypeName.INT64, repetition)
          .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))

      case ObjectType.UUID =>
        Types.primitive(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, repetition)
          .length(16)
          .as(LogicalTypeAnnotation.uuidType())

      case ObjectType.LIST =>
        Types.optionalList()
          .element(buildType("element", bindings.drop(1), Repetition.REQUIRED))

      case ObjectType.MAP =>
        Types.optionalMap()
          .key(buildType("key", bindings.slice(1, 2), Repetition.REQUIRED))
          .value(buildType("value", bindings.slice(2, 3)))

      case binding =>
        throw new UnsupportedOperationException(s"No mapping defined for type: $binding")
    }
    builder.named(name)
  }

  private def buildVariantType(name: String): Type = {
    Types.buildGroup(Repetition.OPTIONAL).as(LogicalTypeAnnotation.variantType(1))
      .required(PrimitiveTypeName.BINARY).named("metadata")
      .required(PrimitiveTypeName.BINARY).named("value")
      .named(name)
  }

  // TODO instead of structural types, could use a variant with shredding, but trino doesn't support reading shredded variants yet
  // val partiallyShredded: GroupType =
  //   Types.buildGroup(Repetition.REQUIRED).as(LogicalTypeAnnotation.variantType(1.toByte))
  //   .required(PrimitiveTypeName.BINARY).named("metadata")
  //   .optional(PrimitiveTypeName.BINARY).named("value") // stores {custom_field_xyz: 123}
  //   .optionalGroup
  //     .optionalGroup
  //       .optional(PrimitiveTypeName.BINARY).as(stringType).named("typed_value") // stores person.name field
  //     .named("name")
  //     .optionalGroup
  //       .optional(PrimitiveTypeName.INT32).named("typed_value").named("age") // stores person.age field
  //     .named("typed_value")
  //   .named("person")

  private def buildStructuralType(name: String, schemaDef: String): Type = {
    // re-use the iceberg method so that the fields align
    val icebergType = SimpleFeatureIcebergSchema.buildStructuralType(schemaDef, () => -1)
    // top-level field is optional so that null json values are allowed
    val field = NestedField.optional(name).withId(-1).ofType(icebergType).build()
    new TypeToMessageType().field(field)
  }

  private case class ParquetFields(fields: Seq[Type]) {
    def toMessageType(typeName: String): MessageType = new MessageType(ColumnName.encode(typeName), fields.asJava)
    def toMessageType(typeName: String, fieldFilter: Set[String]): MessageType =
      new MessageType(ColumnName.encode(typeName), fields.filter(f => fieldFilter.contains(f.getName)).asJava)
  }
}
