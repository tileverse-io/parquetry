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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;

class GeometryConformanceTest {

    private static final GeometryFactory FACTORY = new GeometryFactory();

    private final GeometryConformance conformance = new GeometryConformance("layer");

    @Test
    void promotesPolygon() {
        Polygon polygon = square();

        Geometry promoted = conformance.conform(polygon, MultiPolygon.class);

        assertThat(promoted).isInstanceOf(MultiPolygon.class);
        assertThat(promoted.getNumGeometries()).isEqualTo(1);
        assertThat(promoted.getGeometryN(0)).isEqualTo(polygon);
    }

    @Test
    void promotesPointAndLine() {
        Point point = FACTORY.createPoint(new Coordinate(1, 2));
        LineString line = FACTORY.createLineString(new Coordinate[] {new Coordinate(0, 0), new Coordinate(1, 1)});

        Geometry points = conformance.conform(point, MultiPoint.class);
        Geometry lines = conformance.conform(line, MultiLineString.class);

        assertThat(points).isInstanceOf(MultiPoint.class);
        assertThat(points.getGeometryN(0)).isEqualTo(point);
        assertThat(lines).isInstanceOf(MultiLineString.class);
        assertThat(lines.getGeometryN(0)).isEqualTo(line);
    }

    // The WKB of a row may have its own SRID, unknown to the factory of the geometry.
    @Test
    void promotionKeepsSrid() {
        Point point = FACTORY.createPoint(new Coordinate(1, 2));
        LineString line = FACTORY.createLineString(new Coordinate[] {new Coordinate(0, 0), new Coordinate(1, 1)});
        Polygon polygon = square();
        point.setSRID(4326);
        line.setSRID(4326);
        polygon.setSRID(4326);

        assertThat(conformance.conform(point, MultiPoint.class).getSRID()).isEqualTo(4326);
        assertThat(conformance.conform(line, MultiLineString.class).getSRID()).isEqualTo(4326);
        assertThat(conformance.conform(polygon, MultiPolygon.class).getSRID()).isEqualTo(4326);
    }

    @Test
    void keepsMatchingInstance() {
        Polygon polygon = square();
        MultiPolygon multi = FACTORY.createMultiPolygon(new Polygon[] {polygon});

        assertThat(conformance.conform(polygon, Polygon.class)).isSameAs(polygon);
        assertThat(conformance.conform(multi, MultiPolygon.class)).isSameAs(multi);
        assertThat(conformance.conform(multi, Geometry.class)).isSameAs(multi);
    }

    // The file declared the wrong type: the row keeps its geometry.
    @Test
    void passesMismatchThrough() {
        Point point = FACTORY.createPoint(new Coordinate(1, 2));
        Polygon polygon = square();

        assertThat(conformance.conform(point, Polygon.class)).isSameAs(point);
        assertThat(conformance.conform(polygon, MultiPoint.class)).isSameAs(polygon);
    }

    @Test
    void emptyPromotesToEmpty() {
        Polygon empty = FACTORY.createPolygon();

        Geometry promoted = conformance.conform(empty, MultiPolygon.class);

        assertThat(promoted).isInstanceOf(MultiPolygon.class);
        assertThat(promoted.getNumGeometries()).isZero();
    }

    @Test
    void nullStaysNull() {
        assertThat(conformance.conform(null, MultiPolygon.class)).isNull();
    }

    // A screenmap substitute takes the single form of a family declared in both forms.
    @Test
    void substitutePolygonIsPromoted() {
        Class<? extends Geometry> family = SubstituteShapes.familyOf(List.of("Polygon", "MultiPolygon"));
        Geometry substitute = FACTORY.toGeometry(new Envelope(0, 1, 0, 1));

        Geometry conformed = conformance.conform(substitute, MultiPolygon.class);

        assertThat(family).isEqualTo(Polygon.class);
        assertThat(conformed).isInstanceOf(MultiPolygon.class);
    }

    private static Polygon square() {
        return (Polygon) FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    }
}
