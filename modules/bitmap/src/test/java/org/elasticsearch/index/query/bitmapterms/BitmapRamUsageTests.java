/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.Accountable;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.RoaringBitmap;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The size a decoded bitmap reports is what the request circuit breaker is charged for each {@code bitmap_terms} clause, so it
 * must be close to the heap the bitmap really takes, whatever its shape. A sparse bitmap, with about one container per value, is
 * where an estimate based on the serialized size falls short several times over.
 */
public class BitmapRamUsageTests extends ESTestCase {

    public void testIntBitmap() throws IOException {
        RoaringBitmap bitmap = new RoaringBitmap();
        if (randomBoolean()) {
            // sparse: about one array container per value
            for (int i = 0; i < 10_000; i++) {
                bitmap.add(randomIntBetween(0, Integer.MAX_VALUE));
            }
        } else {
            // dense: bitmap containers
            for (int i = 0; i < 1_000_000; i += randomIntBetween(1, 3)) {
                bitmap.add(i);
            }
        }
        assertEstimateClose(IntBitmap.deserialize(serialize(bitmap)));
    }

    private static void assertEstimateClose(Accountable bitmap) {
        long actual = RamUsageTester.ramUsed(bitmap);
        long estimate = bitmap.ramBytesUsed();
        assertThat(
            "estimate [" + estimate + "] vs actual [" + actual + "]",
            (double) estimate / actual,
            allOf(greaterThanOrEqualTo(0.8), lessThanOrEqualTo(1.25))
        );
    }

    private static byte[] serialize(RoaringBitmap bitmap) {
        ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
        bitmap.serialize(buffer);
        return buffer.array();
    }
}
