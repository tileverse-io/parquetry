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

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;

/**
 * Fits decoded geometries to the binding of their attribute. The binding comes from the geometry types declared by the
 * files ({@link DeclaredGeometryTypes}), and a layer declaring one family in both forms binds the multi class: a single
 * geometry of that family becomes a multi geometry with one member.
 *
 * <p>A geometry that does not fit the binding is returned unchanged, and the mismatch is logged once per instance. The
 * declaration of the file is wrong in that case, and dropping or reshaping the row would lose data. GeoTools may still
 * convert such a geometry to the binding when it wraps the reader of the store, and the message warns about it. A plain
 * {@link Geometry} binding fits all geometries: nothing converts them, and nothing is logged. The store shares one
 * instance between the feature sources of a type.
 */
final class GeometryConformance {

    private static final Logger LOGGER = System.getLogger(GeometryConformance.class.getName());

    private final String typeName;

    private final AtomicBoolean mismatchLogged = new AtomicBoolean();

    /** @param typeName the feature type name, used in the mismatch message */
    GeometryConformance(String typeName) {
        this.typeName = typeName;
    }

    /**
     * The geometry fitted to {@code binding}: a one-member multi geometry for a single geometry of a multi binding, and
     * the same instance otherwise. {@code null} stays {@code null}.
     */
    Geometry conform(Geometry decoded, Class<?> binding) {
        if (decoded == null || binding.isInstance(decoded)) {
            return decoded;
        }
        Optional<Geometry> promoted = promote(decoded, binding);
        if (promoted.isEmpty()) {
            logMismatchOnce(decoded, binding);
            return decoded;
        }
        Geometry multi = promoted.orElseThrow();
        // JTS gives a new geometry the SRID of its factory, and the WKB reader sets the SRID on the geometry alone.
        multi.setSRID(decoded.getSRID());
        return multi;
    }

    /**
     * The multi geometry holding {@code decoded}, or empty when {@code binding} is not the multi form of its family.
     */
    private static Optional<Geometry> promote(Geometry decoded, Class<?> binding) {
        GeometryFactory factory = decoded.getFactory();
        if (binding == MultiPolygon.class && decoded instanceof Polygon polygon) {
            return Optional.of(factory.createMultiPolygon(members(polygon, new Polygon[] {polygon})));
        }
        if (binding == MultiLineString.class && decoded instanceof LineString line) {
            return Optional.of(factory.createMultiLineString(members(line, new LineString[] {line})));
        }
        if (binding == MultiPoint.class && decoded instanceof Point point) {
            return Optional.of(factory.createMultiPoint(members(point, new Point[] {point})));
        }
        return Optional.empty();
    }

    /** The members of the promoted geometry: none for an empty geometry, which becomes an empty multi geometry. */
    private static <G extends Geometry> G[] members(G single, G[] one) {
        if (single.isEmpty()) {
            return Arrays.copyOf(one, 0);
        }
        return one;
    }

    private void logMismatchOnce(Geometry decoded, Class<?> binding) {
        if (mismatchLogged.compareAndSet(false, true)) {
            LOGGER.log(
                    Level.WARNING,
                    "Feature type {0} is bound to {1} by the geometry_types declared in its files, and a row holds a"
                            + " {2}. The store returns the {2}, but GeoTools and GeoServer may convert it to {1}, for"
                            + " example when they reproject or rename the layer. Correct the geometry_types of the"
                            + " files to avoid it. Further mismatches are not logged.",
                    typeName,
                    binding.getSimpleName(),
                    decoded.getGeometryType());
        }
    }
}
