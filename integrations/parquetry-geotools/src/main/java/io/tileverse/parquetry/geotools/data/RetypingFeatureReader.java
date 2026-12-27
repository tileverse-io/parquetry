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

import java.io.IOException;
import java.util.List;

import org.geotools.api.data.FeatureReader;
import org.geotools.api.feature.FeatureFactory;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.feature.simple.SimpleFeatureType;
import org.geotools.api.feature.type.AttributeDescriptor;
import org.geotools.factory.CommonFactoryFinder;

/**
 * Narrows the features of a reader to a subset of their attributes, keeping their values and their feature ids.
 *
 * <p>The values are copied as read, without conversion to the target bindings. The target type is a subset of the read
 * type with the same bindings, and a geometry kept outside its binding by {@link DatasetFeatureReader} stays as
 * decoded. The GeoTools {@code ReTypeFeatureReader} rebuilds features through a feature builder, which reshapes such a
 * geometry to the binding.
 */
final class RetypingFeatureReader implements FeatureReader<SimpleFeatureType, SimpleFeature> {

    private final FeatureReader<SimpleFeatureType, SimpleFeature> delegate;
    private final SimpleFeatureType targetType;
    private final List<AttributeDescriptor> targetAttributes;
    private final FeatureFactory featureFactory = CommonFactoryFinder.getFeatureFactory(null);

    RetypingFeatureReader(FeatureReader<SimpleFeatureType, SimpleFeature> delegate, SimpleFeatureType targetType) {
        this.delegate = delegate;
        this.targetType = targetType;
        this.targetAttributes = targetType.getAttributeDescriptors();
    }

    @Override
    public SimpleFeatureType getFeatureType() {
        return targetType;
    }

    @Override
    public SimpleFeature next() throws IOException {
        SimpleFeature source = delegate.next();
        Object[] values = new Object[targetAttributes.size()];
        for (int index = 0; index < values.length; index++) {
            values[index] = source.getAttribute(targetAttributes.get(index).getLocalName());
        }
        return featureFactory.createSimpleFeature(values, targetType, source.getID());
    }

    @Override
    public boolean hasNext() throws IOException {
        return delegate.hasNext();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
