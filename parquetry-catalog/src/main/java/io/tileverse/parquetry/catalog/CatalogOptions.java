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

import java.util.Objects;
import java.util.Optional;

import io.tileverse.parquetry.schema.geo.geoparquet.SpatialCoveringOverrides;

/** Catalog construction options: an optional dataset-name override and trusted external spatial coverings. */
public record CatalogOptions(Optional<String> datasetName, SpatialCoveringOverrides spatialCoverings) {

    /** Source-compatible constructor for callers compiled against the original dataset-name-only options. */
    public CatalogOptions(Optional<String> datasetName) {
        this(datasetName, SpatialCoveringOverrides.NONE);
    }

    public CatalogOptions {
        Objects.requireNonNull(datasetName, "datasetName");
        Objects.requireNonNull(spatialCoverings, "spatialCoverings");
    }

    public static CatalogOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private Optional<String> datasetName = Optional.empty();
        private SpatialCoveringOverrides spatialCoverings = SpatialCoveringOverrides.NONE;

        public Builder datasetName(String name) {
            this.datasetName = Optional.ofNullable(name);
            return this;
        }

        public Builder spatialCoverings(SpatialCoveringOverrides value) {
            this.spatialCoverings = Objects.requireNonNull(value, "spatialCoverings");
            return this;
        }

        public CatalogOptions build() {
            return new CatalogOptions(datasetName, spatialCoverings);
        }
    }
}
