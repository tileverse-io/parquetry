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
package io.tileverse.parquetry.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.tileverse.parquetry.catalog.PartitionGrouping.Group;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.io.FileEntry;

class PartitionGroupingTest {

    private static final URI OVERTURE = URI.create("s3://bucket/release/2025-03-19.0/");

    private static final String A = "theme=buildings/type=building/a.parquet";
    private static final String B = "theme=buildings/type=building/b.parquet";
    private static final String C = "theme=buildings/type=building_part/a.parquet";
    private static final String D = "theme=places/type=place/a.parquet";

    private static final OptionalInt ALL_LEVELS = OptionalInt.empty();

    @ParameterizedTest
    @MethodSource("ncNames")
    void ncNames(String raw, String expected) {
        assertThat(PartitionGrouping.toNCName(raw)).isEqualTo(expected);
    }

    // the vectors of the community store's HivePartitionResolverTest
    static Stream<Arguments> ncNames() {
        return Stream.of(
                arguments("theme=lines/type=line", "theme_lines_type_line"),
                arguments("lines", "lines"),
                arguments("my layer", "my_layer"),
                arguments("1layer", "_1layer"),
                arguments("-layer", "_layer"),
                arguments(".layer", "_.layer"),
                arguments("layer:name", "layer_name"),
                arguments("weird//path=]=value", "weird_path_value"),
                arguments("name_with-hyphen.ok", "name_with_hyphen.ok"),
                arguments("  leading and trailing spaces  ", "leading_and_trailing_spaces"),
                arguments("key=", "key"),
                arguments("=value", "_value"),
                arguments("key=value/", "key_value"),
                arguments("/key=value", "_key_value"),
                arguments("a=b=c/d=e", "a_b_c_d_e"),
                arguments(null, "_"),
                arguments("", "_"),
                arguments("   ", "_"),
                arguments("_=", "_"),
                arguments(":", "_"),
                arguments("2025-03-19.0", "_2025_03_19.0"),
                arguments("region=us-west-2", "region_us_west_2"));
    }

    @Test
    void groupsByAllLevels() {
        List<Group> groups = PartitionGrouping.group(OVERTURE, entries(A, B, C, D), ALL_LEVELS);

        assertThat(groups)
                .extracting(Group::name)
                .containsExactly(
                        "theme_buildings_type_building",
                        "theme_buildings_type_building_part",
                        "theme_places_type_place");
        assertThat(groups.getFirst().files())
                .extracting(FileEntry::relativePath)
                .containsExactly(A, B);
    }

    @Test
    void depthMergesLevels() {
        List<Group> groups = PartitionGrouping.group(OVERTURE, entries(A, B, C, D), OptionalInt.of(1));

        assertThat(groups).extracting(Group::name).containsExactly("theme_buildings", "theme_places");
        assertThat(groups.getFirst().files()).hasSize(3);
    }

    @Test
    void depthZeroNamesByFolder() {
        List<Group> groups = PartitionGrouping.group(OVERTURE, entries(A, B, C, D), OptionalInt.of(0));

        assertThat(groups).extracting(Group::name).containsExactly("_2025_03_19.0");
        assertThat(groups.getFirst().files()).hasSize(4);
    }

    @Test
    void depthBeyondLevels() {
        assertThat(names(OVERTURE, OptionalInt.of(5), A, B, C, D))
                .containsExactly(
                        "theme_buildings_type_building",
                        "theme_buildings_type_building_part",
                        "theme_places_type_place");
    }

    @Test
    void plainFilesAreOwnGroups() {
        URI root = URI.create("file:///data/ne/");

        assertThat(names(root, ALL_LEVELS, "ne_110m-admin_0.parquet", "roads/part-0.parquet"))
                .containsExactly("ne_110m_admin_0", "part_0");
    }

    @Test
    void plainFileNextToPartitions() {
        assertThat(names(OVERTURE, OptionalInt.of(0), "collections.parquet", A))
                .containsExactly("collections", "_2025_03_19.0");
    }

    @Test
    void onlyParquetSuffixIsDropped() {
        assertThat(names(OVERTURE, ALL_LEVELS, "download.sh")).containsExactly("download.sh");
    }

    @Test
    void keysAboveRootCount() {
        URI root = URI.create("s3://bucket/release/theme=buildings/");
        String path = "type=building/a.parquet";

        assertThat(names(root, ALL_LEVELS, path)).containsExactly("theme_buildings_type_building");
        assertThat(names(root, OptionalInt.of(1), path)).containsExactly("theme_buildings");
        assertThat(names(root, OptionalInt.of(0), path)).containsExactly("release");
    }

    @Test
    void depthZeroAtBucketRoot() {
        URI root = URI.create("s3://bucket/");

        assertThat(names(root, OptionalInt.of(0), "theme=a/x.parquet")).containsExactly("bucket");
    }

    @Test
    void depthZeroDecodesRoot() {
        URI root = URI.create("file:///d/my%20data/");

        assertThat(names(root, OptionalInt.of(0), "theme=a/x.parquet")).containsExactly("my_data");
    }

    @Test
    void depthZeroSplitsByBase() {
        URI root = URI.create("s3://b/data/");

        assertThat(names(root, OptionalInt.of(0), "v1/year=2023/x.parquet", "v2/year=2023/y.parquet"))
                .containsExactly("v1", "v2");
    }

    @Test
    void equalNamesFail() {
        URI root = URI.create("s3://b/data/");
        List<FileEntry> files = entries("v1/year=2023/x.parquet", "v2/year=2023/y.parquet");

        assertThatThrownBy(() -> PartitionGrouping.group(root, files, ALL_LEVELS))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("v1/year=2023/x.parquet", "v2/year=2023/y.parquet", "year_2023");
    }

    @Test
    void equalPlainNamesFail() {
        URI root = URI.create("file:///d/");
        List<FileEntry> files = entries("a/data.parquet", "b/data.parquet");

        assertThatThrownBy(() -> PartitionGrouping.group(root, files, ALL_LEVELS))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContainingAll("a/data.parquet", "b/data.parquet");
    }

    @Test
    void unevenDepthAtDepthOne() {
        URI root = URI.create("file:///d/");
        List<Group> groups =
                PartitionGrouping.group(root, entries("a=1/b=2/y.parquet", "a=1/x.parquet"), OptionalInt.of(1));

        assertThat(groups).extracting(Group::name).containsExactly("a_1");
        assertThat(groups.getFirst().files()).hasSize(2);
    }

    @Test
    void unevenDepthAtAllLevels() {
        URI root = URI.create("file:///d/");

        assertThat(names(root, ALL_LEVELS, "a=1/b=2/y.parquet", "a=1/x.parquet"))
                .containsExactly("a_1_b_2", "a_1");
    }

    @Test
    void timeSeriesLevels() {
        URI root = URI.create("file:///d/");
        String path = "year=2023/month=01/day=05/a.parquet";

        assertThat(names(root, ALL_LEVELS, path)).containsExactly("year_2023_month_01_day_05");
        assertThat(names(root, OptionalInt.of(2), path)).containsExactly("year_2023_month_01");
    }

    @Test
    void fileNameIsNotAPartition() {
        URI root = URI.create("file:///d/");

        assertThat(names(root, ALL_LEVELS, "y=1/a=5.parquet")).containsExactly("y_1");
        assertThat(names(root, ALL_LEVELS, "a=1.parquet")).containsExactly("a_1");
    }

    @Test
    void plainFolderBetweenLevels() {
        URI root = URI.create("file:///d/");
        String path = "a=1/sub/b=2/x.parquet";

        assertThat(names(root, ALL_LEVELS, path)).containsExactly("a_1_b_2");
        assertThat(names(root, OptionalInt.of(1), path)).containsExactly("a_1");
    }

    @Test
    void namesUseRawPath() {
        URI root = URI.create("file:///d/");

        assertThat(names(root, ALL_LEVELS, "name=a%20b/x.parquet")).containsExactly("name_a_20b");
    }

    @Test
    void negativeDepthRejected() {
        List<FileEntry> files = entries(A);
        OptionalInt negative = OptionalInt.of(-1);

        assertThatThrownBy(() -> PartitionGrouping.group(OVERTURE, files, negative))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("-1");
    }

    private static List<String> names(URI root, OptionalInt depth, String... paths) {
        List<Group> groups = PartitionGrouping.group(root, entries(paths), depth);
        return groups.stream().map(Group::name).toList();
    }

    private static List<FileEntry> entries(String... paths) {
        return Arrays.stream(paths).map(PartitionGroupingTest::entry).toList();
    }

    private static FileEntry entry(String relativePath) {
        return new FileEntry() {
            @Override
            public String relativePath() {
                return relativePath;
            }

            @Override
            public long sizeBytes() {
                return -1;
            }

            @Override
            public ByteRangeSource open() {
                throw new UnsupportedOperationException("grouping reads no file bytes");
            }
        };
    }
}
