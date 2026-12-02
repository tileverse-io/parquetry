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
package io.tileverse.parquetry.dataset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import java.net.URI;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class HivePartitionResolverTest {

    @Test
    void parsesKeyValueSegments() {
        Map<String, String> values =
                HivePartitionResolver.partitionValues("theme=buildings/type=building/part-0.parquet");
        assertThat(values).containsExactly(entry("theme", "buildings"), entry("type", "building"));
    }

    @Test
    void flatPathHasNoPartitions() {
        assertThat(HivePartitionResolver.partitionValues("part-00001.parquet")).isEmpty();
    }

    @Test
    void urlDecodesValues() {
        assertThat(HivePartitionResolver.partitionValues("name=a%20b/x.parquet"))
                .containsEntry("name", "a b");
    }

    // A folder name writes a plus sign as "+" or as "%2B": neither stands for a space.
    @Test
    void plusSignStaysLiteral() {
        assertThat(HivePartitionResolver.partitionValues("tz=UTC+2/x.parquet")).containsEntry("tz", "UTC+2");
        assertThat(HivePartitionResolver.partitionValues("tz=UTC%2B2/x.parquet"))
                .containsEntry("tz", "UTC+2");
    }

    // A percent sign outside an escape is a literal: the folder "discount=50%" has the value "50%".
    @Test
    void loosePercentStaysLiteral() {
        URI root = URI.create("file:///d/discount=50%25/");

        assertThat(HivePartitionResolver.partitionValues(root, "x.parquet")).containsExactly(entry("discount", "50%"));
        assertThat(HivePartitionResolver.partitionValues("v=5%zz/x.parquet")).containsEntry("v", "5%zz");
        assertThat(HivePartitionResolver.partitionValues("dt=10%3A00/x.parquet"))
                .containsEntry("dt", "10:00");
        assertThat(HivePartitionResolver.partitionValues("city=S%C3%A3o/x.parquet"))
                .containsEntry("city", "S\u00e3o");
    }

    @Test
    void fileNameIsNotAPartition() {
        assertThat(HivePartitionResolver.partitionValues("year=2023/a=5.parquet"))
                .containsExactly(entry("year", "2023"));
        assertThat(HivePartitionResolver.partitionValues("a=5.parquet")).isEmpty();
    }

    @Test
    void rootKeysComeFirst() {
        URI root = URI.create("s3://b/release/theme=buildings/");
        Map<String, String> values = HivePartitionResolver.partitionValues(root, "type=building/a.parquet");
        assertThat(values).containsExactly(entry("theme", "buildings"), entry("type", "building"));
    }

    @Test
    void rootKeysAreDecoded() {
        URI root = URI.create("file:///d/name=a%20b/");
        assertThat(HivePartitionResolver.partitionValues(root, "x.parquet")).containsExactly(entry("name", "a b"));
    }

    // The URI escapes the "%" of the folder name "dt=10%3A00": the value is decoded once from the folder name.
    @Test
    void rootEscapedOnce() {
        URI root = URI.create("file:///d/dt=10%253A00/");
        assertThat(HivePartitionResolver.partitionValues(root, "x.parquet")).containsExactly(entry("dt", "10:00"));
    }

    @Test
    void directoriesStartAtTheRoot() {
        URI root = URI.create("s3://b/release/");
        assertThat(HivePartitionResolver.directorySegments(root, "theme=a/x.parquet"))
                .containsExactly("release", "theme=a");
    }

    @ParameterizedTest
    @CsvSource({"year=2023,true", "a=b=c,true", "plain,false", "=value,false", "key=,false", "=,false"})
    void partitionSegments(String segment, boolean expected) {
        assertThat(HivePartitionResolver.isPartitionSegment(segment)).isEqualTo(expected);
    }
}
