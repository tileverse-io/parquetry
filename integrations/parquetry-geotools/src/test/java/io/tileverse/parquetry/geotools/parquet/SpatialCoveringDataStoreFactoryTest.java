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
package io.tileverse.parquetry.geotools.parquet;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;

import org.geotools.api.data.DataStore;
import org.geotools.api.data.Query;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.tileverse.parquetry.geotools.data.NestedFixtures;

class SpatialCoveringDataStoreFactoryTest {

    @Test
    void datastoreConfigurationReachesPhysicalSchemaValidation(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("nested.parquet");
        NestedFixtures.writeSample(file);
        String coverings = """
                {"geometry":{"xmin":["id"],"ymin":["brand","name"],
                "xmax":["tags","key_value","key"],"ymax":["tags","key_value","value"]}}
                """;
        DataStore store = new GeoParquetDataStoreFactory()
                .createDataStore(Map.of("geoparquet", file.toUri().toString(), "spatial-coverings", coverings));
        try {
            assertThatThrownBy(() -> store.getFeatureSource("nested").getCount(Query.ALL))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("spatial-coverings leaf 'id' must be a FLOAT or DOUBLE scalar column");
        } finally {
            store.dispose();
        }
    }
}
