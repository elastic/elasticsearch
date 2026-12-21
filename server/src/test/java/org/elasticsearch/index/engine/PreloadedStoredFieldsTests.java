/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class PreloadedStoredFieldsTests extends ESTestCase {

    public void testStringsAreCountedByHeapSizeNotByLength() {
        // a string with a character outside Latin-1 uses two bytes for every character
        String wide = "\u20ac".repeat(10_000);
        var preloaded = PreloadedStoredFields.copyOf(new FixedStoredFields(Map.of("field", List.of(wide))));
        assertThat(preloaded.estimatedBytes(), greaterThanOrEqualTo(2L * wide.length()));
    }

    /** A loader with fixed values, as the real loaders need a Lucene segment to read from. */
    private record FixedStoredFields(Map<String, List<Object>> storedFields) implements LeafStoredFieldLoader {
        @Override
        public void advanceTo(int doc) {}

        @Override
        public BytesReference source() {
            return null;
        }

        @Override
        public String id() {
            return null;
        }

        @Override
        public String routing() {
            return null;
        }
    }
}
