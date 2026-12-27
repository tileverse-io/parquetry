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
package io.tileverse.parquetry.schema.geo.geoparquet;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class GeometryTypeNameTest {

    @ParameterizedTest
    @MethodSource("parsedNames")
    void parsesName(String declared, String base, String dimension) {
        assertThat(GeometryTypeName.parse(declared)).contains(new GeometryTypeName(base, dimension));
    }

    static Stream<Arguments> parsedNames() {
        return Stream.of(
                Arguments.of("Point", "Point", ""),
                Arguments.of("Polygon Z", "Polygon", "Z"),
                Arguments.of("MultiLineString ZM", "MultiLineString", "ZM"),
                Arguments.of("Point M", "Point", "M"),
                Arguments.of("GeometryCollection", "GeometryCollection", ""));
    }

    @ParameterizedTest
    @ValueSource(strings = {"Curve", "polygon", "Point  Z", "Point XYZ", "Point z", ""})
    void rejectsUnknownName(String declared) {
        assertThat(GeometryTypeName.parse(declared)).isEmpty();
    }

    @Test
    void printsDeclaredName() {
        assertThat(GeometryTypeName.parse("MultiPoint ZM").orElseThrow()).hasToString("MultiPoint ZM");
        assertThat(GeometryTypeName.parse("Point").orElseThrow()).hasToString("Point");
    }

    @Test
    void tellsMultiForm() {
        assertThat(GeometryTypeName.parse("MultiPolygon").orElseThrow().isMulti())
                .isTrue();
        assertThat(GeometryTypeName.parse("Polygon Z").orElseThrow().isMulti()).isFalse();
        assertThat(GeometryTypeName.parse("GeometryCollection").orElseThrow().isMulti())
                .isFalse();
    }

    @Test
    void otherFormKeepsDimension() {
        GeometryTypeName polygonZ = GeometryTypeName.parse("Polygon Z").orElseThrow();
        GeometryTypeName multiPoint = GeometryTypeName.parse("MultiPoint").orElseThrow();
        GeometryTypeName collection =
                GeometryTypeName.parse("GeometryCollection").orElseThrow();
        assertThat(polygonZ.otherForm()).map(Object::toString).contains("MultiPolygon Z");
        assertThat(multiPoint.otherForm()).map(Object::toString).contains("Point");
        assertThat(collection.otherForm()).isEmpty();
    }
}
