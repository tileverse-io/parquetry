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
package io.tileverse.parquetry.internal.filter.spatial;

import java.util.List;
import java.util.Optional;

import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.GeometryFilter;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.geo.geoparquet.BboxCovering;
import io.tileverse.parquetry.schema.geo.geoparquet.BboxCoverings;
import io.tileverse.parquetry.schema.geo.geoparquet.GeoParquetMetadata;
import io.tileverse.parquetry.schema.geo.geoparquet.SpatialCoveringOverrides;

/**
 * Adds numeric comparisons on the bbox covering of a geometry column ({@link BboxCoverings}) to a spatial predicate,
 * alongside the relation used to derive them.
 *
 * <p>A covering's four leaves ({@code xmin}, {@code xmax}, {@code ymin}, {@code ymax}) hold a box that encloses each
 * row's geometry. GeoParquet allows that box to be wider than the geometry's own bounding box, and parquetry's own
 * FLOAT covering is wider by design: it rounds every bound outward. The lowered comparisons are therefore a necessary
 * condition of the relation rather than an equivalent of it, and only the relations that stay true when the box grows
 * keep their own shape:
 *
 * <ul>
 *   <li>intersects, coveredBy: the covering overlaps the query box, {@code xmin <= q.maxX AND xmax >= q.minX AND ymin
 *       <= q.maxY AND ymax >= q.minY}
 *   <li>contains, equals: the covering encloses the query box, {@code xmin <= q.minX AND xmax >= q.maxX AND ymin <=
 *       q.minY AND ymax >= q.maxY}
 * </ul>
 *
 * <p>Because the covering leaves are regular numeric columns, those comparisons let the STATS (row-group) and
 * COLUMN_INDEX (page) tiers prune before any geometry WKB is decoded. The relation itself stays in the predicate and
 * decides each surviving row from its geometry, which is what keeps the answer exact. A geometry column with no
 * resolvable covering keeps its spatial leaf alone: record-level WKB evaluation still returns correct results, and
 * native row-group geospatial statistics prune the files that provide them.
 *
 * <p>This rewrite trusts the covering values exactly as the rest of the reader trusts any column's min/max statistics:
 * as bounds on what the row holds.
 */
public final class SpatialCoveringRewrite {

    private SpatialCoveringRewrite() {}

    /**
     * Returns {@code predicate} with every {@link Predicate.Spatial} leaf whose geometry column has a resolvable
     * covering conjoined with the numeric comparisons that leaf implies on the covering columns; all other nodes are
     * preserved. When {@code geo} is empty the predicate is returned unchanged.
     */
    public static Predicate expand(Predicate predicate, ParquetSchema schema, Optional<GeoParquetMetadata> geo) {
        return expand(predicate, schema, geo, SpatialCoveringOverrides.NONE);
    }

    public static Predicate expand(
            Predicate predicate,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        if (geo.isEmpty() && overrides.byGeometry().isEmpty()) {
            return predicate;
        }
        return rewrite(predicate, schema, geo, overrides);
    }

    private static Predicate rewrite(
            Predicate predicate,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        return switch (predicate) {
            case Predicate.And(List<Predicate> children) ->
                new Predicate.And(rewriteAll(children, schema, geo, overrides));
            case Predicate.Or(List<Predicate> children) ->
                new Predicate.Or(rewriteAll(children, schema, geo, overrides));
            case Predicate.Not(Predicate child) -> new Predicate.Not(rewrite(child, schema, geo, overrides));
            case Predicate.Spatial spatial -> rewriteSpatial(spatial, schema, geo, overrides);
            case Predicate.GeometryFilterPredicate gfp -> rewriteGeometryFilter(gfp, schema, geo, overrides);
            default -> predicate;
        };
    }

    private static List<Predicate> rewriteAll(
            List<Predicate> children,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        return children.stream()
                .map(child -> rewrite(child, schema, geo, overrides))
                .toList();
    }

    /**
     * Rewrites a {@link Predicate.Spatial} leaf when its geometry column has a resolvable covering. The covering
     * comparisons come first as a coarse pre-filter and the relation follows to decide each surviving row from its
     * geometry: the result is {@code And(coveringComparisons, spatial)}. With no resolvable covering the leaf is
     * returned unchanged.
     */
    private static Predicate rewriteSpatial(
            Predicate.Spatial spatial,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        Optional<ResolvedCovering> covering = resolve(spatial.col(), schema, geo, overrides);
        if (covering.isEmpty()) {
            return spatial;
        }
        ResolvedCovering resolved = covering.orElseThrow();
        Predicate loweredCovering = lower(spatial, resolved.covering(), resolved.external());
        return new Predicate.And(List.of(loweredCovering, spatial));
    }

    /**
     * Rewrites a {@link Predicate.GeometryFilterPredicate} when its {@link GeometryFilter#pruningPredicate()} provides
     * a bbox lowering and the geometry column has a resolvable covering. Because the lowering is only a necessary
     * condition of the exact gate (not equivalent to it), the gate leaf is preserved and the covering comparison is
     * added as a coarse pre-filter: the result is {@code And(coveringComparisons, gfp)}. When the lowering is absent or
     * no covering is resolvable, the predicate is returned unchanged.
     */
    private static Predicate rewriteGeometryFilter(
            Predicate.GeometryFilterPredicate gfp,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        Optional<Predicate.Spatial> lowering = gfp.filter().pruningPredicate();
        if (lowering.isEmpty()) {
            return gfp;
        }
        Predicate.Spatial spatial = lowering.orElseThrow();
        Optional<ResolvedCovering> covering = resolve(spatial.col(), schema, geo, overrides);
        if (covering.isEmpty()) {
            return gfp;
        }
        ResolvedCovering resolved = covering.orElseThrow();
        Predicate loweredCovering = lower(spatial, resolved.covering(), resolved.external());
        return new Predicate.And(List.of(loweredCovering, gfp));
    }

    private static Optional<ResolvedCovering> resolve(
            io.tileverse.parquetry.schema.ColumnPath geometry,
            ParquetSchema schema,
            Optional<GeoParquetMetadata> geo,
            SpatialCoveringOverrides overrides) {
        Optional<BboxCovering> explicit = overrides.coveringOf(geometry);
        if (explicit.isPresent()) {
            return explicit.map(covering -> new ResolvedCovering(covering, true));
        }
        return geo.flatMap(metadata -> BboxCoverings.coveringOf(geometry, schema, metadata))
                .map(covering -> new ResolvedCovering(covering, false));
    }

    private record ResolvedCovering(BboxCovering covering, boolean external) {}

    /**
     * The strongest comparison on the covering columns that every row satisfying {@code spatial} also satisfies. A row
     * whose geometry is enclosed by the query box, or whose bounding box equals it, may still have a covering that
     * reaches outside; those two relations lower to the weaker one they imply, which the wider box cannot falsify.
     */
    private static Predicate lower(Predicate.Spatial spatial, BboxCovering c, boolean external) {
        Bbox q = spatial.bbox();
        Predicate necessary =
                switch (spatial) {
                    case Predicate.Spatial.BboxIntersects _ -> coveringOverlaps(c, q);
                    case Predicate.Spatial.BboxCoveredBy _ -> coveringOverlaps(c, q);
                    case Predicate.Spatial.BboxContains _ -> coveringEncloses(c, q);
                    case Predicate.Spatial.BboxEquals _ -> coveringEncloses(c, q);
                };
        if (!external) {
            return necessary;
        }
        // An explicitly configured covering is an opt-in assertion about a dataset outside native GeoParquet
        // metadata. Keep rows with unusable configured ordinates as candidates for the authoritative WKB predicate.
        return new Predicate.Or(List.of(necessary, unusableEnvelope(c)));
    }

    private static Predicate unusableEnvelope(BboxCovering c) {
        return new Predicate.Or(List.of(
                unusableOrdinate(c.xmin()),
                unusableOrdinate(c.xmax()),
                unusableOrdinate(c.ymin()),
                unusableOrdinate(c.ymax())));
    }

    private static Predicate unusableOrdinate(io.tileverse.parquetry.schema.ColumnPath path) {
        double max = Double.MAX_VALUE;
        return new Predicate.Or(List.of(
                new Predicate.IsNull(path),
                Pred.col(path).eq(Double.NaN),
                Pred.col(path).lt(-max),
                Pred.col(path).gt(max)));
    }

    /** The covering box shares at least one point with the query box, edges inclusive. */
    private static Predicate coveringOverlaps(BboxCovering c, Bbox q) {
        return new Predicate.And(List.of(
                Pred.col(c.xmin()).ltEq(q.maxX()),
                Pred.col(c.xmax()).gtEq(q.minX()),
                Pred.col(c.ymin()).ltEq(q.maxY()),
                Pred.col(c.ymax()).gtEq(q.minY())));
    }

    /** The covering box holds every point of the query box, edges inclusive. */
    private static Predicate coveringEncloses(BboxCovering c, Bbox q) {
        return new Predicate.And(List.of(
                Pred.col(c.xmin()).ltEq(q.minX()),
                Pred.col(c.xmax()).gtEq(q.maxX()),
                Pred.col(c.ymin()).ltEq(q.minY()),
                Pred.col(c.ymax()).gtEq(q.maxY())));
    }
}
