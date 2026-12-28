/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

public class SecondarySortShapesTests extends ESTestCase {

    public void testTheShapesAreNeverInOrderWhateverTheDocumentCount() {
        final StringData[] shapes = {
            StringData.SECONDARY_SORT_SMALL_GROUPS,
            StringData.SECONDARY_SORT_CHUNK_GROUPS,
            StringData.SECONDARY_SORT_LARGE_GROUPS };
        for (StringData shape : shapes) {
            assertFalse(shape.name(), shape.ordered());
            for (int count : new int[] { 1_000, 100_000, 400_000 }) {
                final BytesRef[] values = shape.generate(count, random());
                assertEquals(count, values.length);
                assertTrue(shape + " with " + count + " documents has a value below the one before it", hasDescent(values));
            }
        }
    }

    private static boolean hasDescent(BytesRef[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i].compareTo(values[i - 1]) < 0) {
                return true;
            }
        }
        return false;
    }
}
