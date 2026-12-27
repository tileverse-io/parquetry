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
import java.util.OptionalInt;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;

class DeclaredGeometryTypesTest {

    @ParameterizedTest
    @MethodSource("declarations")
    void bindsDeclaredTypes(List<String> declared, Class<?> binding, OptionalInt dimension) {
        DeclaredGeometryTypes types = DeclaredGeometryTypes.of(declared);
        assertThat(types.binding()).isEqualTo(binding);
        assertThat(types.coordinateDimension()).isEqualTo(dimension);
    }

    static Stream<Arguments> declarations() {
        OptionalInt none = OptionalInt.empty();
        return Stream.of(
                Arguments.of(List.of("Point"), Point.class, none),
                Arguments.of(List.of("Point Z"), Point.class, OptionalInt.of(3)),
                Arguments.of(List.of("Point ZM"), Point.class, OptionalInt.of(4)),
                Arguments.of(List.of("Point M"), Point.class, none),
                Arguments.of(List.of("MultiPolygon"), MultiPolygon.class, none),
                Arguments.of(List.of(), Geometry.class, none),
                Arguments.of(List.of("Point", "Polygon"), Geometry.class, none),
                Arguments.of(List.of("Polygon", "MultiPolygon"), MultiPolygon.class, none),
                Arguments.of(List.of("MultiPolygon Z", "Polygon Z"), MultiPolygon.class, OptionalInt.of(3)),
                Arguments.of(List.of("Point Z", "Point"), Point.class, none),
                Arguments.of(List.of("GeometryCollection"), Geometry.class, none),
                Arguments.of(List.of("GeometryCollection", "Point"), Geometry.class, none),
                Arguments.of(List.of("Curve"), Geometry.class, none),
                Arguments.of(List.of("polygon"), Geometry.class, none),
                Arguments.of(List.of("Point", "Curve"), Geometry.class, none),
                Arguments.of(List.of("Point", "MultiPoint", "Polygon", "MultiPolygon"), Geometry.class, none));
    }
}
