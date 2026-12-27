/*
 * (c) Copyright 2026 Multiversio LLC. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.tileverse.parquetry.geotools.data;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;

import io.tileverse.parquetry.schema.geo.geoparquet.GeometryTypeName;

/**
 * The binding of a geometry attribute and its coordinate dimension, read from the GeoParquet {@code geometry_types} of
 * the column.
 *
 * <p>One declared type binds its class, ignoring the dimension suffix. One family declared in both forms, such as
 * {@code ["Polygon", "MultiPolygon"]}, binds the multi class: the reader promotes the single geometries. An empty list
 * means unknown in GeoParquet and binds {@link Geometry}, as do several families, {@code GeometryCollection} and
 * unrecognized names.
 *
 * <p>The coordinate dimension is 3 when all declared types end in {@code Z}, and 4 when all end in {@code ZM}. GeoTools
 * has no value for XYM coordinates, and a mixed or unknown dimension leaves it empty.
 *
 * @param binding the class of the geometry attribute
 * @param coordinateDimension the coordinate dimension for {@code Hints.COORDINATE_DIMENSION}, empty when unknown
 */
record DeclaredGeometryTypes(Class<? extends Geometry> binding, OptionalInt coordinateDimension) {

    private static final DeclaredGeometryTypes UNKNOWN = new DeclaredGeometryTypes(Geometry.class, OptionalInt.empty());

    private static final Map<String, Class<? extends Geometry>> CLASSES = Map.of(
            "Point", Point.class,
            "LineString", LineString.class,
            "Polygon", Polygon.class,
            "MultiPoint", MultiPoint.class,
            "MultiLineString", MultiLineString.class,
            "MultiPolygon", MultiPolygon.class,
            "GeometryCollection", Geometry.class);

    private static final Map<String, Integer> DIMENSIONS = Map.of("Z", 3, "ZM", 4);

    /** The binding and the coordinate dimension of a column declaring {@code declared} as its geometry types. */
    static DeclaredGeometryTypes of(List<String> declared) {
        Optional<List<GeometryTypeName>> parsed = parseAll(declared);
        if (parsed.isEmpty() || parsed.orElseThrow().isEmpty()) {
            return UNKNOWN;
        }
        List<GeometryTypeName> names = parsed.orElseThrow();
        return new DeclaredGeometryTypes(bindingOf(names), dimensionOf(names));
    }

    /** The parsed names, or empty when one of them is not a GeoParquet geometry type. */
    private static Optional<List<GeometryTypeName>> parseAll(List<String> declared) {
        List<GeometryTypeName> names = new ArrayList<>(declared.size());
        for (String type : declared) {
            Optional<GeometryTypeName> name = GeometryTypeName.parse(type);
            if (name.isEmpty()) {
                return Optional.empty();
            }
            names.add(name.orElseThrow());
        }
        return Optional.of(names);
    }

    private static Class<? extends Geometry> bindingOf(List<GeometryTypeName> names) {
        Set<String> bases = new LinkedHashSet<>();
        for (GeometryTypeName name : names) {
            bases.add(name.base());
        }
        if (bases.size() == 1) {
            return CLASSES.get(bases.iterator().next());
        }
        if (bases.size() == 2 && isOneFamily(names.get(0), bases)) {
            return multiClassOf(names);
        }
        return Geometry.class;
    }

    /** Whether two bases are the two forms of the family of {@code first}, such as {@code Polygon} and its multi. */
    private static boolean isOneFamily(GeometryTypeName first, Set<String> bases) {
        Optional<GeometryTypeName> otherForm = first.otherForm();
        return otherForm.isPresent() && bases.contains(otherForm.orElseThrow().base());
    }

    private static Class<? extends Geometry> multiClassOf(List<GeometryTypeName> names) {
        for (GeometryTypeName name : names) {
            if (name.isMulti()) {
                return CLASSES.get(name.base());
            }
        }
        throw new IllegalStateException("no multi form in " + names);
    }

    private static OptionalInt dimensionOf(List<GeometryTypeName> names) {
        String dimension = names.get(0).dimension();
        for (GeometryTypeName name : names) {
            if (!name.dimension().equals(dimension)) {
                return OptionalInt.empty();
            }
        }
        Integer value = DIMENSIONS.get(dimension);
        if (value == null) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(value);
    }
}
