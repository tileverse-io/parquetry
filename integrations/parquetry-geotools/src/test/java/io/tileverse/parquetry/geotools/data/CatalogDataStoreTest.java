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

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import org.geotools.api.data.FeatureReader;
import org.geotools.api.data.Query;
import org.geotools.api.data.Transaction;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.Name;
import org.geotools.api.filter.Filter;
import org.geotools.api.filter.FilterFactory;
import org.geotools.factory.CommonFactoryFinder;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.tileverse.parquetry.catalog.CatalogOptions;
import io.tileverse.parquetry.catalog.DatasetCatalog;
import io.tileverse.parquetry.catalog.FilesetCatalog;
import io.tileverse.parquetry.io.FileSource;
import io.tileverse.parquetry.testkit.TestCorpus;

/**
 * Exercises the abstract {@link CatalogDataStore} directly through an anonymous subclass that adds no dataset
 * validation, proving the base store publishes any catalog dataset - geo or attribute-only - as a feature type.
 */
class CatalogDataStoreTest {

    private static final FilterFactory FF = CommonFactoryFinder.getFilterFactory();

    @Test
    void exposesTypeNameSchemaCountAndBounds(@TempDir Path dir) throws Exception {
        try (CatalogDataStore store = openBaseStore(geoCatalog(dir))) {
            assertThat(store.getTypeNames()).containsExactly("example");

            SimpleFeatureType ft = store.getSchema("example");
            assertThat(ft.getGeometryDescriptor()).isNotNull();

            CatalogFeatureSource fs = (CatalogFeatureSource) store.getFeatureSource("example");
            int count = fs.getCount(Query.ALL);
            assertThat(count).isGreaterThan(0);

            ReferencedEnvelope bounds = fs.getBounds();
            assertThat(bounds).isNotNull();
            assertThat(bounds.getCoordinateReferenceSystem()).isNotNull();
        }
    }

    @Test
    void acceptsNonGeoCatalogAndPublishesAttributeOnlyType(@TempDir Path dir) throws Exception {
        try (CatalogDataStore store = openBaseStore(nonGeoCatalog(dir))) {
            List<Name> names = store.getNames();
            assertThat(names).hasSize(1);
            assertThat(store.getSchema(names.get(0)).getGeometryDescriptor())
                    .as("non-geo dataset maps to an attribute-only feature type")
                    .isNull();
        }
    }

    /** A bare subclass with no dataset validation, standing in for the abstract base store. */
    // GeoTools filters refer to the default geometry by the empty property name, and this type has no geometry.
    @Test
    void emptyNameOnAttributeOnlyType(@TempDir Path dir) throws Exception {
        try (CatalogDataStore store = openBaseStore(nonGeoCatalog(dir))) {
            Filter isNull = FF.isNull(FF.property(""));
            Filter equalsZero = FF.equals(FF.property(""), FF.literal(0));

            int all = readCount(store, Filter.INCLUDE);

            assertThat(all).isPositive();
            assertThat(readCount(store, isNull)).isEqualTo(all);
            assertThat(readCount(store, equalsZero)).isZero();
        }
    }

    private static int readCount(CatalogDataStore store, Filter filter) throws IOException {
        Query query = new Query("plain", filter, new String[] {"id"});
        int count = 0;
        try (FeatureReader<SimpleFeatureType, SimpleFeature> reader =
                store.getFeatureReader(query, Transaction.AUTO_COMMIT)) {
            while (reader.hasNext()) {
                reader.next();
                count++;
            }
        }
        return count;
    }

    private static CatalogDataStore openBaseStore(DatasetCatalog catalog) {
        return new CatalogDataStore(catalog) {};
    }

    private static FilesetCatalog geoCatalog(Path dir) {
        Path file = TestCorpus.extractFile("geoparquet/examples/example.parquet", dir);
        return FilesetCatalog.open(
                FileSource.file(file),
                CatalogOptions.builder().datasetName("example").build());
    }

    private static FilesetCatalog nonGeoCatalog(Path dir) {
        Path file = TestCorpus.extractFile("parquet-testing/data/alltypes_plain.parquet", dir);
        return FilesetCatalog.open(
                FileSource.file(file),
                CatalogOptions.builder().datasetName("plain").build());
    }
}
