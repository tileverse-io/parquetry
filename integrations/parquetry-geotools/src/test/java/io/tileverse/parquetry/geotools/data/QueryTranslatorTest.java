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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.geotools.api.data.Query;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.filter.Filter;
import org.geotools.api.filter.FilterFactory;
import org.geotools.factory.CommonFactoryFinder;
import org.geotools.feature.simple.SimpleFeatureTypeBuilder;
import org.geotools.filter.text.ecql.ECQL;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.geom.Point;

import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.dataset.GeoParquetDataset;
import io.tileverse.parquetry.filter.Bbox;
import io.tileverse.parquetry.filter.Pred;
import io.tileverse.parquetry.filter.Predicate;
import io.tileverse.parquetry.filter.Projection;
import io.tileverse.parquetry.filter.Value;
import io.tileverse.parquetry.format.LogicalType;
import io.tileverse.parquetry.format.LogicalType.TimeUnit;
import io.tileverse.parquetry.geotools.data.FeatureTypeMapper.AttributeMapping;
import io.tileverse.parquetry.geotools.data.FeatureTypeMapper.Mapping;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.PrimitiveKind;

class QueryTranslatorTest {

    private static final FilterFactory FF = CommonFactoryFinder.getFilterFactory();

    private static Mapping mapping() {
        SimpleFeatureTypeBuilder b = new SimpleFeatureTypeBuilder();
        b.setName("t");
        b.add("geom", Point.class);
        b.add("name", String.class);
        b.add("pop", Long.class);
        SimpleFeatureType ft = b.buildFeatureType();
        List<AttributeMapping> attrs = List.of(
                new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class),
                new AttributeMapping("name", ColumnPath.of("name"), false, String.class),
                new AttributeMapping("pop", ColumnPath.of("pop"), false, Long.class));
        return new Mapping(ft, attrs);
    }

    /** The base mapping plus a UTC timestamp attribute stored as microseconds since the epoch. */
    private static Mapping mappingWithTimestamp() {
        SimpleFeatureTypeBuilder b = new SimpleFeatureTypeBuilder();
        b.setName("t");
        b.add("geom", Point.class);
        b.add("stamp", Instant.class);
        SimpleFeatureType ft = b.buildFeatureType();
        List<AttributeMapping> attrs = List.of(
                new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class),
                new AttributeMapping(
                        "stamp",
                        ColumnPath.of("stamp"),
                        false,
                        Instant.class,
                        null,
                        Optional.of(new LogicalType.Timestamp(true, TimeUnit.MICROS)),
                        PrimitiveKind.INT64));
        return new Mapping(ft, attrs);
    }

    private static Mapping mappingWithFid() {
        return mappingWithFid("name");
    }

    private static Mapping mappingWithFid(String column) {
        Mapping base = mapping();
        AttributeMapping fid = base.attributes().stream()
                .filter(a -> a.name().equals(column))
                .findFirst()
                .orElseThrow();
        return new Mapping(base.featureType(), base.attributes(), Optional.of(fid));
    }

    private static Mapping mappingWithUuidFid() {
        SimpleFeatureTypeBuilder b = new SimpleFeatureTypeBuilder();
        b.setName("t");
        b.add("geom", Point.class);
        b.add("guid", UUID.class);
        SimpleFeatureType ft = b.buildFeatureType();
        AttributeMapping fid = new AttributeMapping("guid", ColumnPath.of("guid"), false, UUID.class);
        List<AttributeMapping> attrs =
                List.of(new AttributeMapping("geom", ColumnPath.of("geometry"), true, Point.class), fid);
        return new Mapping(ft, attrs, Optional.of(fid));
    }

    @Test
    void idFilterWithoutFeatureIdColumnIsRejected() {
        QueryTranslator translator = new QueryTranslator(mapping());
        Query q = new Query("t", FF.id(Set.of(FF.featureId("x"))));
        assertThatThrownBy(() -> translator.translate(q)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void idFilterPushesInPredicateOnTheFeatureIdColumnAndKeepsResidual() {
        Filter idFilter = FF.id(Set.of(FF.featureId("x")));
        Query q = new Query("t", idFilter);
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mappingWithFid()).translate(q);
        assertThat(t.predicate()).isEqualTo(new Predicate.In(ColumnPath.of("name"), List.of(new Value.StringVal("x"))));
        assertThat(t.postFilter()).isEqualTo(idFilter);
    }

    @Test
    void idFilterWithNumericFeatureIdColumnPushesLongValues() {
        Filter idFilter = FF.id(Set.of(FF.featureId("10"), FF.featureId("20")));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithFid("pop")).translate(new Query("t", idFilter));
        assertThat(t.predicate()).isInstanceOf(Predicate.In.class);
        Predicate.In in = (Predicate.In) t.predicate();
        assertThat(in.col()).isEqualTo(ColumnPath.of("pop"));
        assertThat(in.values()).containsExactlyInAnyOrder(new Value.LongVal(10), new Value.LongVal(20));
    }

    // An Id filter pushes a predicate and keeps a residual. A disjunction with an Id filter does the same.
    @Test
    void orKeepsPredicateOfResidualChild() {
        Filter idFilter = FF.id(Set.of(FF.featureId("10")));
        Filter named = FF.equals(FF.property("name"), FF.literal("AR"));
        Filter either = FF.or(idFilter, named);
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithFid("pop")).translate(new Query("t", either));
        assertThat(t.predicate())
                .isEqualTo(Pred.or(
                        new Predicate.In(ColumnPath.of("pop"), List.of(new Value.LongVal(10L))),
                        Pred.col(ColumnPath.of("name")).eq("AR")));
        assertThat(t.postFilter()).isEqualTo(either);
    }

    // The splitter must let the function through, or the translator never sees it.
    @Test
    void mapGetReachesThePredicate(@TempDir Path dir) throws Exception {
        QueryTranslator translator = new QueryTranslator(nestedMapping(dir));
        Filter tagged = ECQL.toFilter("mapGet(tags, 'highway') = 'motorway'");
        Filter filter = FF.and(FF.bbox("geometry", 0, 0, 10, 10, null), tagged);

        QueryTranslator.TranslatedQuery t = translator.translate(new Query("nested", filter, new String[] {"id"}));

        Set<ColumnPath> filterColumns = Set.of(
                ColumnPath.of("geometry"),
                ColumnPath.of("tags", "key_value", "key"),
                ColumnPath.of("tags", "key_value", "value"));
        assertThat(Predicate.columns(t.predicate())).isEqualTo(filterColumns);
        assertThat(t.postFilter()).isEqualTo(tagged);
    }

    private static Mapping nestedMapping(Path dir) throws Exception {
        Path file = dir.resolve("nested.parquet");
        NestedFixtures.writeSample(file);
        try (FilesetCatalog catalog = NestedFixtures.openCatalog(file)) {
            GeoParquetDataset dataset = (GeoParquetDataset) catalog.dataset("nested");
            return FeatureTypeMapper.map("nested", null, dataset.schema(), dataset.geoMetadata(), null, Map.of());
        }
    }

    @Test
    void idFilterTreatsTheFeatureIdAsAPureValue() {
        // The store deals in bare ids; a dotted id is a literal value, not a typeName-prefixed one to unwind.
        Filter idFilter = FF.id(Set.of(FF.featureId("a.b")));
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mappingWithFid()).translate(new Query("t", idFilter));
        assertThat(t.predicate())
                .isEqualTo(new Predicate.In(ColumnPath.of("name"), List.of(new Value.StringVal("a.b"))));
    }

    @Test
    void idFilterWithNoFeatureIdMatchingTheColumnTypeIsAlwaysFalse() {
        Filter idFilter = FF.id(Set.of(FF.featureId("not-a-number")));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithFid("pop")).translate(new Query("t", idFilter));
        assertThat(t.predicate()).isEqualTo((Predicate) Predicate.ALWAYS_FALSE);
    }

    @Test
    void idFilterWithUuidFeatureIdColumnPushesUuidValues() {
        UUID u1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
        UUID u2 = UUID.fromString("00000000-0000-0000-0000-000000000002");
        Filter idFilter = FF.id(Set.of(FF.featureId(u1.toString()), FF.featureId(u2.toString())));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithUuidFid()).translate(new Query("t", idFilter));
        assertThat(t.predicate()).isInstanceOf(Predicate.In.class);
        Predicate.In in = (Predicate.In) t.predicate();
        assertThat(in.col()).isEqualTo(ColumnPath.of("guid"));
        assertThat(in.values()).containsExactlyInAnyOrder(new Value.UuidVal(u1), new Value.UuidVal(u2));
        assertThat(t.postFilter()).isEqualTo(idFilter);
    }

    @Test
    void idFilterWithUuidColumnDropsUnparseableIds() {
        UUID valid = UUID.fromString("00000000-0000-0000-0000-000000000001");
        Filter idFilter = FF.id(Set.of(FF.featureId(valid.toString()), FF.featureId("not-a-uuid")));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithUuidFid()).translate(new Query("t", idFilter));
        assertThat(t.predicate()).isInstanceOf(Predicate.In.class);
        Predicate.In in = (Predicate.In) t.predicate();
        assertThat(in.values()).containsExactly(new Value.UuidVal(valid));
    }

    @Test
    void idFilterWithAllUnparseableUuidIdsIsAlwaysFalse() {
        Filter idFilter = FF.id(Set.of(FF.featureId("not-a-uuid")));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithUuidFid()).translate(new Query("t", idFilter));
        assertThat(t.predicate()).isEqualTo((Predicate) Predicate.ALWAYS_FALSE);
    }

    @Test
    void projectionIncludesFeatureIdColumn() {
        Query q = new Query("t", Filter.INCLUDE, new String[] {"geom"});
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mappingWithFid()).translate(q);
        assertThat(t.readProjection())
                .isEqualTo(Projection.ofPhysical(Set.of(ColumnPath.of("geometry"), ColumnPath.of("name"))));
    }

    @Test
    void fullyPushableFilterHasNoResidual() {
        Query q = new Query("t", FF.greater(FF.property("pop"), FF.literal(10)));
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);
        assertThat(t.predicate()).isEqualTo(Pred.col(ColumnPath.of("pop")).gt(10L));
        assertThat(t.postFilter()).isEqualTo(Filter.INCLUDE);
    }

    @Test
    void temporalFilterOnATimestampAttributeHasNoResidual() {
        LocalDateTime noon = LocalDateTime.of(2024, 6, 15, 12, 30, 45);
        Filter after = FF.after(FF.property("stamp"), FF.literal(noon.toInstant(ZoneOffset.UTC)));
        QueryTranslator.TranslatedQuery t =
                new QueryTranslator(mappingWithTimestamp()).translate(new Query("t", after));
        assertThat(t.predicate())
                .isEqualTo(new Predicate.Gt(ColumnPath.of("stamp"), new Value.TimestampVal(noon, true)));
        assertThat(t.postFilter()).isEqualTo(Filter.INCLUDE);
    }

    @Test
    void mixedFilterSplitsPreAndPost() {
        Filter mixed = FF.and(FF.greater(FF.property("pop"), FF.literal(10)), FF.like(FF.property("name"), "A%"));
        Query q = new Query("t", mixed);
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);
        assertThat(t.predicate()).isEqualTo(Pred.col(ColumnPath.of("pop")).gt(10L));
        assertThat(t.postFilter()).isEqualTo(FF.like(FF.property("name"), "A%"));
    }

    @Test
    void projectionIncludesPostFilterColumnsButNotPrePredicateColumns() {
        Filter mixed = FF.and(FF.greater(FF.property("pop"), FF.literal(10)), FF.like(FF.property("name"), "A%"));
        Query q = new Query("t", mixed, new String[] {"geom"});
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);
        // geometry (output) + name (post filter); NOT pop (pushed predicate -> parquetry decodes it itself)
        assertThat(t.readProjection())
                .isEqualTo(Projection.ofPhysical(Set.of(ColumnPath.of("geometry"), ColumnPath.of("name"))));
    }

    @Test
    void allPropertiesGivesProjectionAll() {
        Query q = new Query("t", Filter.INCLUDE);
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);
        assertThat(t.readProjection()).isEqualTo(Projection.ALL);
        assertThat(t.predicate()).isEqualTo((Predicate) Predicate.ALWAYS_TRUE);
    }

    // GeoTools filters refer to the default geometry by the empty property name.
    @Test
    void emptyNameIsDefaultGeometry() {
        Query q = new Query("t", FF.bbox("", 0, 0, 10, 10, null));
        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);
        assertThat(t.predicate())
                .isEqualTo(new Predicate.Spatial.BboxIntersects(ColumnPath.of("geometry"), Bbox.of2d(0, 0, 10, 10)));
        assertThat(t.postFilter()).isEqualTo(Filter.INCLUDE);
    }

    // The default geometry is the declared one, not the first geometry attribute.
    @Test
    void emptyNamePicksDeclaredDefault() {
        SimpleFeatureTypeBuilder b = new SimpleFeatureTypeBuilder();
        b.setName("t");
        b.add("secondary", Point.class);
        b.add("primary", Point.class);
        b.setDefaultGeometry("primary");
        List<AttributeMapping> attrs = List.of(
                new AttributeMapping("secondary", ColumnPath.of("secondary_geometry"), true, Point.class),
                new AttributeMapping("primary", ColumnPath.of("primary_geometry"), true, Point.class));
        Mapping multiGeometry = new Mapping(b.buildFeatureType(), attrs);
        Query q = new Query("t", FF.bbox("", 0, 0, 10, 10, null));

        QueryTranslator.TranslatedQuery t = new QueryTranslator(multiGeometry).translate(q);

        assertThat(t.predicate())
                .isEqualTo(new Predicate.Spatial.BboxIntersects(
                        ColumnPath.of("primary_geometry"), Bbox.of2d(0, 0, 10, 10)));
    }

    // A residual filter is evaluated by GeoTools on the features read: the geometry must be read for it.
    @Test
    void residualNamesDefaultGeometry() {
        Filter unpushable = FF.like(FF.property("name"), "A%");
        Filter filter = FF.or(FF.bbox("", 0, 0, 10, 10, null), unpushable);
        Query q = new Query("t", filter, new String[] {"name"});

        QueryTranslator.TranslatedQuery t = new QueryTranslator(mapping()).translate(q);

        assertThat(QueryTranslator.attributeNames(t.postFilter())).containsExactlyInAnyOrder("geom", "name");
        assertThat(t.readProjection())
                .isEqualTo(Projection.ofPhysical(Set.of(ColumnPath.of("name"), ColumnPath.of("geometry"))));
    }

    // Without a default geometry the empty name refers to no attribute, and GeoTools evaluates the filter.
    @Test
    void emptyNameWithoutGeometry() {
        SimpleFeatureTypeBuilder b = new SimpleFeatureTypeBuilder();
        b.setName("t");
        b.add("name", String.class);
        List<AttributeMapping> attrs =
                List.of(new AttributeMapping("name", ColumnPath.of("name"), false, String.class));
        Mapping noGeometry = new Mapping(b.buildFeatureType(), attrs);
        Filter bbox = FF.bbox("", 0, 0, 10, 10, null);

        QueryTranslator.TranslatedQuery t = new QueryTranslator(noGeometry).translate(new Query("t", bbox));

        assertThat(t.predicate()).isEqualTo((Predicate) Predicate.ALWAYS_TRUE);
        assertThat(t.postFilter()).isEqualTo(bbox);
    }
}
