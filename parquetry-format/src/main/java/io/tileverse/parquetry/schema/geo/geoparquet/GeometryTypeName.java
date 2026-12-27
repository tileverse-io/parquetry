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

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A geometry type name of the GeoParquet {@code geometry_types} list, such as {@code "Polygon"} or {@code "MultiPoint
 * Z"}: a base type and an optional coordinate dimension suffix ({@code Z}, {@code M} or {@code ZM}), separated by one
 * space. Names are case-sensitive.
 *
 * @param base the base type, such as {@code Point} or {@code MultiPolygon}
 * @param dimension the dimension suffix: {@code ""}, {@code "Z"}, {@code "M"} or {@code "ZM"}
 * @see <a href="https://geoparquet.org/releases/v1.1.0/#geometry_types">GeoParquet geometry_types</a>
 */
public record GeometryTypeName(String base, String dimension) {

    private static final String MULTI = "Multi";

    private static final String GEOMETRY_COLLECTION = "GeometryCollection";

    /** The families with a single and a multi form; the multi form is named {@code Multi} and the single name. */
    private static final List<String> SINGLE_FORMS = List.of("Point", "LineString", "Polygon");

    /** Each form of a family mapped to the other form, such as {@code Polygon} to {@code MultiPolygon}. */
    private static final Map<String, String> OTHER_FORMS = otherForms();

    private static final Set<String> BASES = bases();

    private static final Set<String> DIMENSIONS = Set.of("", "Z", "M", "ZM");

    public GeometryTypeName {
        Objects.requireNonNull(base, "base");
        Objects.requireNonNull(dimension, "dimension");
        if (!BASES.contains(base)) {
            throw new IllegalArgumentException("Unknown geometry type: " + base);
        }
        if (!DIMENSIONS.contains(dimension)) {
            throw new IllegalArgumentException("Unknown coordinate dimension: " + dimension);
        }
    }

    private static Map<String, String> otherForms() {
        Map<String, String> otherForms = new HashMap<>();
        for (String single : SINGLE_FORMS) {
            String multi = MULTI + single;
            otherForms.put(single, multi);
            otherForms.put(multi, single);
        }
        return Map.copyOf(otherForms);
    }

    private static Set<String> bases() {
        Set<String> bases = new HashSet<>(OTHER_FORMS.keySet());
        bases.add(GEOMETRY_COLLECTION);
        return Set.copyOf(bases);
    }

    /**
     * Parses a declared geometry type name.
     *
     * @return the parsed name, or empty when the base type or the suffix is not one defined by GeoParquet
     */
    public static Optional<GeometryTypeName> parse(String declared) {
        int space = declared.indexOf(' ');
        String base = space < 0 ? declared : declared.substring(0, space);
        String dimension = space < 0 ? "" : declared.substring(space + 1);
        boolean known = BASES.contains(base) && DIMENSIONS.contains(dimension);
        boolean suffixWithoutSpace = space >= 0 && dimension.isEmpty();
        if (!known || suffixWithoutSpace) {
            return Optional.empty();
        }
        return Optional.of(new GeometryTypeName(base, dimension));
    }

    /** Whether this is the multi form of a family, such as {@code MultiPolygon}. */
    public boolean isMulti() {
        return base.startsWith(MULTI);
    }

    /**
     * The other form of the same family with the same dimension: {@code Polygon Z} for {@code MultiPolygon Z} and the
     * reverse. Empty for {@code GeometryCollection}, which has no single form.
     */
    public Optional<GeometryTypeName> otherForm() {
        return Optional.ofNullable(OTHER_FORMS.get(base)).map(other -> new GeometryTypeName(other, dimension));
    }

    /** The name as GeoParquet spells it, such as {@code "MultiPoint Z"}. */
    @Override
    public String toString() {
        if (dimension.isEmpty()) {
            return base;
        }
        return base + " " + dimension;
    }
}
