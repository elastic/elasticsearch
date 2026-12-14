/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.cluster;

import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IORunnable;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValuesTests.expectedPolls;
import static org.hamcrest.Matchers.equalTo;

/**
 * Byte twin of {@link KMeansFloatVectorValuesTests} for the abort check polled by the off-heap
 * {@link KMeansByteVectorValues}.
 */
public class KMeansByteVectorValuesTests extends ESTestCase {

    public void testOffHeapPollsEveryInterval() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        AtomicInteger polls = new AtomicInteger();
        try (IndexInput in = randomVectorsInput(numVectors, dims)) {
            KMeansByteVectorValues values = KMeansByteVectorValues.build(in, null, numVectors, dims, polls::incrementAndGet);
            // looping through vectors to trigger abort polling
            for (int ord = 0; ord < numVectors; ord++) {
                values.vectorValue(ord);
            }
            assertThat(polls.get(), equalTo(expectedPolls(numVectors)));

            ClusteringByteVectorValues copy = values.copy();
            for (int ord = 0; ord < numVectors; ord++) {
                copy.vectorValue(ord);
            }
            assertThat("a copy polls on its own reads", polls.get(), equalTo(2 * expectedPolls(numVectors)));
        }
    }

    public void testAbortPropagatesFromVectorValue() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        int abortAt = randomIntBetween(1, expectedPolls(numVectors));
        AtomicInteger polls = new AtomicInteger();
        IORunnable abortCheck = () -> {
            if (polls.incrementAndGet() == abortAt) {
                throw new MergePolicy.MergeAbortedException("test abort at poll " + abortAt);
            }
        };
        try (IndexInput in = randomVectorsInput(numVectors, dims)) {
            KMeansByteVectorValues values = KMeansByteVectorValues.build(in, null, numVectors, dims, abortCheck);
            MergePolicy.MergeAbortedException e = expectThrows(MergePolicy.MergeAbortedException.class, () -> {
                for (int ord = 0; ord < numVectors; ord++) {
                    values.vectorValue(ord);
                }
            });
            assertThat(e.getMessage(), equalTo("test abort at poll " + abortAt));
            assertThat(polls.get(), equalTo(abortAt));
        }
    }

    /** An in-memory input holding {@code numVectors} random vectors as bytes, the off-heap layout. */
    private static IndexInput randomVectorsInput(int numVectors, int dims) {
        ByteBuffersDataOutput out = new ByteBuffersDataOutput();
        for (int i = 0; i < numVectors; i++) {
            out.writeBytes(VectorTestUtils.randomByteVector(dims), 0, dims);
        }
        return new ByteBuffersIndexInput(out.toDataInput(), "vectors");
    }
}
