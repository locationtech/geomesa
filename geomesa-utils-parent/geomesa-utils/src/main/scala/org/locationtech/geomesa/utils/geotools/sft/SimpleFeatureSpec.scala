/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.utils.geotools.sft

import org.apache.commons.text.StringEscapeUtils
import org.geotools.api.feature.`type`.AttributeDescriptor
import org.geotools.api.feature.simple.SimpleFeatureType
import org.geotools.feature.AttributeTypeBuilder
import org.locationtech.geomesa.utils.geotools.sft.SimpleFeatureSpec.AttributeSpec
import org.locationtech.jts.geom._

import java.util.regex.Pattern
import java.util.{Collections, Date, UUID}
import scala.util.control.NonFatal

/**
  * Intermediate format for simple feature types. Used for converting between string specs,
  * typesafe config specs and `SimpleFeatureType`s
  *
  * @param attributes attributes
  * @param options simple feature level optinos
  */
case class SimpleFeatureSpec(attributes: Seq[AttributeSpec], options: Map[String, AnyRef])

object SimpleFeatureSpec {

  import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeOptions.{OptDefault, OptNillable, OptSrid}

  /**
    * Intermediate format for attribute descriptors
    */
  sealed trait AttributeSpec {

    /**
      * Attribute name
      *
      * @return name
      */
    def name: String

    /**
      * Type binding
      *
      * @return class binding
      */
    def clazz: Class[_]

    /**
      * Attribute level options - all options are stored as strings for simplicity. Does not include
      * the `nillable` option, which is tracked separately.
      *
      * @see `RichAttributeDescriptors` for conversions.
      *
      * @return attribute level options
      */
    def options: Map[String, String]

    /**
      * Whether the attribute is nillable. Configured through the `nillable` option, but unlike other options
      * it's tracked as a property of the attribute descriptor instead of in the descriptor user data.
      *
      * @return true if the attribute is nillable (the default), otherwise false
      */
    def nillable: Boolean

    /**
      * Creates a copy of this attribute with a different nillable flag
      *
      * @param nillable whether the attribute is nillable
      * @return
      */
    def withNillable(nillable: Boolean): AttributeSpec

    // note: name and options are constructor parameters in all our implementations, so they're initialized by this point
    require(!options.contains(OptNillable),
      s"Invalid options for attribute '$name': '$OptNillable' must be specified through the nillable field")

    /**
      * Convert to a spec string
      *
      * @return a partial spec string
      */
    def toSpec: String = {
      val opts = (nillableOption ++ specOptions).map { case (k, v) => encodeAttributeOption(k, v) }
      s"$name:$getClassSpec${opts.mkString}"
    }

    /**
      * Convert to a typesafe config map
      *
      * @return a spec map
      */
    def toConfigMap: Map[String, String] = Map("name" -> name, "type" -> getClassSpec) ++ nillableOption ++ configOptions

    /**
      * Convert to an attribute descriptor
      *
      * @return a descriptor
      */
    def toDescriptor: AttributeDescriptor = {
      val builder = new AttributeTypeBuilder().binding(clazz)
      descriptorOptions.foreach { case (k, v) => builder.userData(k, v) }
      // nillable is a property of the descriptor, so we don't store it in the user data
      // note: geotools will set minOccurs based on nillable (0 if nillable, otherwise 1), and maxOccurs to 1
      builder.nillable(nillable)
      if (!nillable) {
        // geotools requires a default value for non-nillable attributes, but can't create one for all our types
        nonNillableDefault(clazz).foreach(builder.defaultValue)
      }
      builderHook(builder)
      builder.buildDescriptor(name)
    }

    /**
      * Gets class binding as a spec string
      *
      * @return class part of spec string
      */
    protected def getClassSpec: String = typeEncode(clazz)

    /**
      * Options encoded in the spec string
      *
      * @return options to include in the spec string conversion
      */
    protected def specOptions: Map[String, String] = options

    /**
      * Options encoded in the config map
      *
      * @return options to include in the config map conversion
      */
    protected def configOptions: Map[String, String] = options

    /**
      * Options set in the attribute descriptor
      *
      * @return options to include in the descriptor conversion
      */
    protected def descriptorOptions: Map[String, String] = options

    /**
      * Hook for modifying attribute descriptor
      *
      * @param builder attribute desctiptor builder
      */
    protected def builderHook(builder: AttributeTypeBuilder): Unit = {}

    // nillable is true by default, so we only need to encode it if it's false
    private def nillableOption: Seq[(String, String)] = if (nillable) { Seq.empty } else { Seq(OptNillable -> "false") }
  }

  /**
   * Extracts and validates the `nillable` flag from a set of raw attribute options
   *
   * @param name attribute name
   * @param options raw attribute options, which may include `nillable`
   * @return (options without `nillable`, nillable flag)
   */
  private def extractNillable(name: String, options: Map[String, String]): (Map[String, String], Boolean) = {
    options.get(OptNillable) match {
      case None => (options, true)
      case Some(v) =>
        val nillable = try { v.toBoolean } catch {
          case NonFatal(e) =>
            throw new IllegalArgumentException(s"Invalid option for attribute '$name': $OptNillable=$v", e)
        }
        (options - OptNillable, nillable)
    }
  }

  private val simpleOptionPattern = Pattern.compile("[a-zA-Z0-9_]+")

  private val geometryFactory = new GeometryFactory()

  /**
   * Gets a default value for a non-nillable attribute, for bindings that aren't handled by geotools.
   *
   * The default value is held by the attribute descriptor, and may be shared by any features created
   * for that descriptor. Lists and maps are immutable, so that they can't be modified through one of those features.
   * Geometries are mutable, so we create a new instance per descriptor, which is consistent with the default
   * geometries that geotools creates.
   *
   * @param binding attribute type binding
   * @return
   */
  private def nonNillableDefault(binding: Class[_]): Option[AnyRef] = {
    if (binding == classOf[java.util.List[_]]) {
      Some(Collections.emptyList())
    } else if (binding == classOf[java.util.Map[_, _]]) {
      Some(Collections.emptyMap())
    } else if (binding == classOf[GeometryCollection]) {
      Some(geometryFactory.createGeometryCollection())
    } else {
      None
    }
  }

  def attribute(sft: SimpleFeatureType, descriptor: AttributeDescriptor): AttributeSpec = {
    import org.locationtech.geomesa.utils.geotools.RichAttributeDescriptors.RichAttributeDescriptor

    import scala.collection.JavaConverters._

    val name = descriptor.getLocalName
    val binding = descriptor.getType.getBinding
    // nillable comes from the descriptor itself, and overrides anything in the user data
    val nillable = descriptor.isNillable
    val options = descriptor.getUserData.asScala.map { case (k, v) => k.toString -> v.toString }.toMap - OptNillable

    if (simpleTypeMap.contains(binding.getSimpleName)) {
      SimpleAttributeSpec(name, binding, options, nillable)
    } else if (geometryTypeMap.contains(binding.getSimpleName)) {
      val opts = if (sft != null && sft.getGeometryDescriptor == descriptor) { options + (OptDefault -> "true") } else { options }
      GeomAttributeSpec(name, binding.asInstanceOf[Class[_ <: Geometry]], opts, nillable)
    } else if (classOf[java.util.List[_]].isAssignableFrom(binding) || binding.isArray) {
      val itemClass = Option(descriptor.getListType()).getOrElse(classOf[String])
      ListAttributeSpec(name, itemClass, options, nillable)
    } else if (classOf[java.util.Map[_, _]].isAssignableFrom(binding)) {
      val (keyBinding, valueBinding) = descriptor.getMapTypes()
      val keyClass = Option(keyBinding).getOrElse(classOf[String])
      val valueClass = Option(valueBinding).getOrElse(classOf[String])
      MapAttributeSpec(name, keyClass, valueClass, options, nillable)
    } else if (binding == classOf[Object]) {
      // treat it as a string
      SimpleAttributeSpec(name, classOf[String], options, nillable)
    } else {
      throw new IllegalArgumentException(s"Unknown type binding $binding")
    }
  }

  /**
   * Encode an attribute option for a spec string
   *
   * @param key key for the option
   * @param value value for the option
   * @return
   */
  def encodeAttributeOption(key: String, value: String): String = {
    if (simpleOptionPattern.matcher(value).matches()) {
      s":$key=$value"
    } else {
      s""":$key="${StringEscapeUtils.escapeJava(value)}""""
    }
  }

  /**
    * Simple attribute
    */
  case class SimpleAttributeSpec(name: String, clazz: Class[_], options: Map[String, String], nillable: Boolean)
      extends AttributeSpec {
    override def withNillable(nillable: Boolean): SimpleAttributeSpec = copy(nillable = nillable)
  }

  object SimpleAttributeSpec {
    /**
     * Create a spec from raw options, which may include the `nillable` flag
     */
    def apply(name: String, clazz: Class[_], options: Map[String, String]): SimpleAttributeSpec = {
      val (opts, nillable) = extractNillable(name, options)
      SimpleAttributeSpec(name, clazz, opts, nillable)
    }
  }

  /**
    * Geometry attribute
    */
  case class GeomAttributeSpec(
      name: String,
      clazz: Class[_ <: Geometry],
      options: Map[String, String],
      nillable: Boolean
    ) extends AttributeSpec {

    val default: Boolean = options.get(OptDefault).exists(_.toBoolean)

    override def withNillable(nillable: Boolean): GeomAttributeSpec = copy(nillable = nillable)

    override def toSpec: String = if (default) { s"*${super.toSpec}" } else { super.toSpec }

    override def builderHook(builder: AttributeTypeBuilder): Unit = {
      require(!options.get(OptSrid).exists(_.toInt != 4326),
        s"Invalid SRID '${options(OptSrid)}'. Only 4326 is supported.")
      builder.crs(org.locationtech.geomesa.utils.geotools.CRS_EPSG_4326)
    }

    // default geoms are indicated by the *
    override protected def specOptions: Map[String, String] = options - OptDefault
    override protected def configOptions: Map[String, String] = options
    override protected def descriptorOptions: Map[String, String] = options
  }

  object GeomAttributeSpec {
    /**
     * Create a spec from raw options, which may include the `nillable` flag
     */
    def apply(name: String, clazz: Class[_ <: Geometry], options: Map[String, String]): GeomAttributeSpec = {
      val (opts, nillable) = extractNillable(name, options)
      GeomAttributeSpec(name, clazz, opts, nillable)
    }
  }

  /**
    * List attribute
    */
  case class ListAttributeSpec(name: String, subClass: Class[_], options: Map[String, String], nillable: Boolean)
      extends AttributeSpec {
    import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeConfigs.UserDataListType

    override val clazz: Class[java.util.List[_]] = classOf[java.util.List[_]]

    override def withNillable(nillable: Boolean): ListAttributeSpec = copy(nillable = nillable)
    override val getClassSpec = s"List[${typeEncode(subClass)}]"

    override protected def specOptions: Map[String, String] = options - UserDataListType
    override protected def descriptorOptions: Map[String, String] = options + (UserDataListType -> subClass.getName)
  }

  object ListAttributeSpec {
    /**
     * Create a spec from raw options, which may include the `nillable` flag
     */
    def apply(name: String, subClass: Class[_], options: Map[String, String]): ListAttributeSpec = {
      val (opts, nillable) = extractNillable(name, options)
      ListAttributeSpec(name, subClass, opts, nillable)
    }
  }

  /**
    * Map attribute
    */
  case class MapAttributeSpec(
      name: String,
      keyClass: Class[_],
      valueClass: Class[_],
      options: Map[String, String],
      nillable: Boolean
    ) extends AttributeSpec {
    import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes.AttributeConfigs._

    override val clazz: Class[java.util.Map[_, _]] = classOf[java.util.Map[_, _]]

    override def withNillable(nillable: Boolean): MapAttributeSpec = copy(nillable = nillable)
    override val getClassSpec = s"Map[${typeEncode(keyClass)},${typeEncode(valueClass)}]"

    override protected def specOptions: Map[String, String] =
      options - UserDataMapValueType - UserDataMapKeyType
    override protected def descriptorOptions: Map[String, String] =
      options + (UserDataMapKeyType -> keyClass.getName) + (UserDataMapValueType -> valueClass.getName)
  }

  object MapAttributeSpec {
    /**
     * Create a spec from raw options, which may include the `nillable` flag
     */
    def apply(name: String, keyClass: Class[_], valueClass: Class[_], options: Map[String, String]): MapAttributeSpec = {
      val (opts, nillable) = extractNillable(name, options)
      MapAttributeSpec(name, keyClass, valueClass, opts, nillable)
    }
  }

  private val typeEncode: Map[Class[_], String] = Map(
    classOf[java.lang.String]    -> "String",
    classOf[java.lang.Integer]   -> "Integer",
    classOf[java.lang.Double]    -> "Double",
    classOf[java.lang.Long]      -> "Long",
    classOf[java.lang.Float]     -> "Float",
    classOf[java.lang.Boolean]   -> "Boolean",
    classOf[UUID]                -> "UUID",
    classOf[Geometry]            -> "Geometry",
    classOf[Point]               -> "Point",
    classOf[LineString]          -> "LineString",
    classOf[Polygon]             -> "Polygon",
    classOf[MultiPoint]          -> "MultiPoint",
    classOf[MultiLineString]     -> "MultiLineString",
    classOf[MultiPolygon]        -> "MultiPolygon",
    classOf[GeometryCollection]  -> "GeometryCollection",
    classOf[Date]                -> "Date",
    classOf[java.sql.Date]       -> "Date",
    classOf[java.sql.Timestamp]  -> "Timestamp",
    classOf[java.util.List[_]]   -> "List",
    classOf[java.util.Map[_, _]] -> "Map",
    classOf[Array[Byte]]         -> "Bytes"
  )

  private [sft] val simpleTypeMap = Map(
    "String"            -> classOf[java.lang.String],
    "java.lang.String"  -> classOf[java.lang.String],
    "string"            -> classOf[java.lang.String],
    "Integer"           -> classOf[java.lang.Integer],
    "java.lang.Integer" -> classOf[java.lang.Integer],
    "int"               -> classOf[java.lang.Integer],
    "Int"               -> classOf[java.lang.Integer],
    "0"                 -> classOf[java.lang.Integer],
    "Long"              -> classOf[java.lang.Long],
    "java.lang.Long"    -> classOf[java.lang.Long],
    "long"              -> classOf[java.lang.Long],
    "Double"            -> classOf[java.lang.Double],
    "java.lang.Double"  -> classOf[java.lang.Double],
    "double"            -> classOf[java.lang.Double],
    "0.0"               -> classOf[java.lang.Double],
    "Float"             -> classOf[java.lang.Float],
    "java.lang.Float"   -> classOf[java.lang.Float],
    "float"             -> classOf[java.lang.Float],
    "0.0f"              -> classOf[java.lang.Float],
    "Boolean"           -> classOf[java.lang.Boolean],
    "boolean"           -> classOf[java.lang.Boolean],
    "bool"              -> classOf[java.lang.Boolean],
    "java.lang.Boolean" -> classOf[java.lang.Boolean],
    "true"              -> classOf[java.lang.Boolean],
    "false"             -> classOf[java.lang.Boolean],
    "UUID"              -> classOf[UUID],
    "Date"              -> classOf[Date],
    "Timestamp"         -> classOf[java.sql.Timestamp],
    "byte[]"            -> classOf[Array[Byte]],
    "Bytes"             -> classOf[Array[Byte]]
  )

  private [sft] val geometryTypeMap = Map(
    "Geometry"           -> classOf[Geometry],
    "Point"              -> classOf[Point],
    "LineString"         -> classOf[LineString],
    "Polygon"            -> classOf[Polygon],
    "MultiPoint"         -> classOf[MultiPoint],
    "MultiLineString"    -> classOf[MultiLineString],
    "MultiPolygon"       -> classOf[MultiPolygon],
    "GeometryCollection" -> classOf[GeometryCollection]
  )

  private [sft] val listTypeMap = Map(
    "list"           -> classOf[java.util.List[_]],
    "List"           -> classOf[java.util.List[_]],
    "java.util.List" -> classOf[java.util.List[_]])

  private [sft] val mapTypeMap  = Map(
    "map"           -> classOf[java.util.Map[_, _]],
    "Map"           -> classOf[java.util.Map[_, _]],
    "java.util.Map" -> classOf[java.util.Map[_, _]])
}
