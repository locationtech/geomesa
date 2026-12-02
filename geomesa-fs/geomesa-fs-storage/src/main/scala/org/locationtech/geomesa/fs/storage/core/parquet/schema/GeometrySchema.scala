/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.fs.storage.core.parquet.schema

import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.apache.parquet.schema.{Type, Types}
import org.locationtech.geomesa.utils.geotools.ObjectType
import org.locationtech.geomesa.utils.geotools.ObjectType.ObjectType

object GeometrySchema {

  val GeometryColumnX = "x"
  val GeometryColumnY = "y"

  /**
   * Enumeration of supported geometry encodings
   */
  sealed trait GeometryEncoding {

    /**
     * Create a builder for a parquet geometry field
     *
     * @param binding geometry type
     * @param repetition whether the geometry is optional or required
     * @return
     */
    def schema(binding: ObjectType, repetition: Repetition = Repetition.OPTIONAL): Types.Builder[_, _ <: Type]
  }

  object GeometryEncoding {

    def apply(name: String): GeometryEncoding = {
      if (Seq("wkb", GeoParquetWkb.toString).exists(_.equalsIgnoreCase(name))) {
        GeoParquetWkb
      } else if (Seq("native", GeoParquetNative.toString).exists(_.equalsIgnoreCase(name))) {
        GeoParquetNative
      } else if (name.equalsIgnoreCase("GeoMesaV0") || name.equalsIgnoreCase("GeoMesaV1")) {
        throw new UnsupportedOperationException(s"Geometry encoding '$name' is not longer supported")
      } else {
        throw new IllegalArgumentException(s"No geometry encoding defined for '$name'")
      }
    }

    case object GeoParquetNative extends GeometryEncoding {
      override def schema(binding: ObjectType, repetition: Repetition): Types.Builder[_, _ <: Type] = {
        binding match {
          case ObjectType.POINT =>
            Types.buildGroup(repetition)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.LINESTRING =>
            // TODO do we need multiple levels of nesting field ids???
            Types.list(repetition)
              .requiredGroupElement() // the coordinate
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.MULTIPOINT =>
            Types.list(repetition)
              .requiredGroupElement() // the coordinate
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.POLYGON =>
            Types.list(repetition)
              .requiredListElement() // the coordinates of one ring
              .requiredGroupElement() // the coordinate
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.MULTILINESTRING =>
            Types.list(repetition)
              .requiredListElement() // the coordinates of one line string
              .requiredGroupElement() // the coordinate
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.MULTIPOLYGON =>
            Types.list(repetition)
              .requiredListElement() // the rings of the MultiPolygon
              .requiredListElement() // the coordinates of one ring
              .requiredGroupElement() // the coordinate
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnX)
              .required(PrimitiveTypeName.DOUBLE).named(GeometryColumnY)

          case ObjectType.GEOMETRY_COLLECTION =>
            Types.primitive(PrimitiveTypeName.BINARY, repetition)

          case ObjectType.GEOMETRY =>
            Types.primitive(PrimitiveTypeName.BINARY, repetition)
        }
      }
    }

    case object GeoParquetWkb extends GeometryEncoding {
      override def schema(binding: ObjectType, repetition: Repetition): Types.Builder[_, _ <: Type] =
        Types.primitive(PrimitiveTypeName.BINARY, repetition)
    }
  }
}
