/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.fielddata;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.test.ESTestCase;

public class SortingArrayOrderBinaryDocValuesTests extends ESTestCase {

    public void testForwardsTheDecodeEstimateOfTheUnderlyingReader() {
        long estimate = randomLongBetween(0, 1L << 20);
        var values = new SortingArrayOrderBinaryDocValues(new EstimatingBinaryDocValues(estimate), null);

        assertEquals(estimate, values.maxDecodeBytes());
    }

    public void testHasNoEstimateWhenTheUnderlyingReaderHasNone() {
        var values = new SortingArrayOrderBinaryDocValues(new EstimatingBinaryDocValues(-1L), null);
        assertEquals(-1L, values.maxDecodeBytes());

        var plain = new SortingArrayOrderBinaryDocValues(new PlainBinaryDocValues(), null);
        assertEquals(-1L, plain.maxDecodeBytes());
    }

    private static class PlainBinaryDocValues extends BinaryDocValues {
        @Override
        public BytesRef binaryValue() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean advanceExact(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int docID() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int nextDoc() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            throw new UnsupportedOperationException();
        }
    }

    /** A reader that reports how much its decoder can allocate, as the TSDB binary doc values readers do. */
    private static final class EstimatingBinaryDocValues extends PlainBinaryDocValues
        implements
            BlockLoader.OptionalDecodeMemoryUsageEstimator {
        private final long maxDecodeBytes;

        EstimatingBinaryDocValues(long maxDecodeBytes) {
            this.maxDecodeBytes = maxDecodeBytes;
        }

        @Override
        public long maxDecodeBytes() {
            return maxDecodeBytes;
        }
    }
}
