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

import org.geotools.api.filter.Id;
import org.geotools.api.filter.PropertyIsBetween;
import org.geotools.api.filter.PropertyIsNull;
import org.geotools.api.filter.expression.Function;
import org.geotools.api.filter.spatial.BBOX;
import org.geotools.api.filter.spatial.Contains;
import org.geotools.api.filter.spatial.Crosses;
import org.geotools.api.filter.spatial.DWithin;
import org.geotools.api.filter.spatial.Disjoint;
import org.geotools.api.filter.spatial.Equals;
import org.geotools.api.filter.spatial.Intersects;
import org.geotools.api.filter.spatial.Overlaps;
import org.geotools.api.filter.spatial.Touches;
import org.geotools.api.filter.spatial.Within;
import org.geotools.api.filter.temporal.After;
import org.geotools.api.filter.temporal.AnyInteracts;
import org.geotools.api.filter.temporal.Before;
import org.geotools.api.filter.temporal.Begins;
import org.geotools.api.filter.temporal.BegunBy;
import org.geotools.api.filter.temporal.During;
import org.geotools.api.filter.temporal.EndedBy;
import org.geotools.api.filter.temporal.Ends;
import org.geotools.api.filter.temporal.Meets;
import org.geotools.api.filter.temporal.MetBy;
import org.geotools.api.filter.temporal.OverlappedBy;
import org.geotools.api.filter.temporal.TContains;
import org.geotools.api.filter.temporal.TEquals;
import org.geotools.api.filter.temporal.TOverlaps;
import org.geotools.filter.Capabilities;

/**
 * Declares the GeoTools filter constructs that {@link QueryTranslator} attempts to push down to parquetry.
 *
 * <p>This is the COARSE pre/post split fed to {@link org.geotools.filter.visitor.CapabilitiesFilterSplitter}: a filter
 * leaf is a pre-filter candidate when its operator appears here. The split is intentionally conservative. Advertising
 * an operator does not promise an exact translation; {@link FilterToPredicate} runs afterward and pushes back to the
 * residual anything it cannot express (an unbound property, a non-literal operand, a mismatched binding). Operators
 * that parquetry never pushes - {@code PropertyIsLike} and {@code In} - are deliberately omitted here. Functions are
 * admitted to let supported {@code mapGet(map, literal-key)} comparisons reach the translator; every unsupported
 * function remains residual.
 *
 * <p>{@code Id} is advertised so {@link FilterToPredicate} can lower it to an {@code IN} on the feature id column; it
 * still rides the residual for exact membership.
 */
final class PushdownFilterCapabilities {

    private PushdownFilterCapabilities() {}

    static Capabilities create() {
        Capabilities capabilities = new Capabilities();
        capabilities.addAll(Capabilities.LOGICAL_OPENGIS);
        capabilities.addAll(Capabilities.SIMPLE_COMPARISONS_OPENGIS);
        capabilities.addType(PropertyIsBetween.class);
        capabilities.addType(PropertyIsNull.class);
        capabilities.addType(Id.class);
        // FilterToPredicate accepts only the narrowly supported functions; every other function remains residual.
        capabilities.addType(Function.class);
        addSpatialOperators(capabilities);
        addTemporalOperators(capabilities);
        return capabilities;
    }

    private static void addSpatialOperators(Capabilities capabilities) {
        capabilities.addType(BBOX.class);
        capabilities.addType(Intersects.class);
        capabilities.addType(Contains.class);
        capabilities.addType(Within.class);
        capabilities.addType(Crosses.class);
        capabilities.addType(Overlaps.class);
        capabilities.addType(Touches.class);
        capabilities.addType(Disjoint.class);
        capabilities.addType(Equals.class);
        capabilities.addType(DWithin.class);
    }

    /**
     * Declares every temporal operator, including the ones never satisfied by an instant attribute:
     * {@link FilterToPredicate} lowers those to a predicate matching no row, which prunes the read rather than leaving
     * GeoTools to evaluate the operator over every feature.
     */
    private static void addTemporalOperators(Capabilities capabilities) {
        capabilities.addType(After.class);
        capabilities.addType(AnyInteracts.class);
        capabilities.addType(Before.class);
        capabilities.addType(Begins.class);
        capabilities.addType(BegunBy.class);
        capabilities.addType(During.class);
        capabilities.addType(EndedBy.class);
        capabilities.addType(Ends.class);
        capabilities.addType(Meets.class);
        capabilities.addType(MetBy.class);
        capabilities.addType(OverlappedBy.class);
        capabilities.addType(TContains.class);
        capabilities.addType(TEquals.class);
        capabilities.addType(TOverlaps.class);
    }
}
