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
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.index.codec.vectors.cluster.ClusteringVectorValues.ABORT_CHECK_INTERVAL;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Covers the abort check polled by {@link KMeansFloatVectorValues}: every merge-time clustering and quantization loop
 * reads its vectors through it, off heap for the raw vectors and centroids and on heap for byte centroids widened to
 * floats, so the poll cadence and propagation here are what let a merge react to an abort.
 */
public class KMeansFloatVectorValuesTests extends ESTestCase {

    public void testOffHeapPollsEveryInterval() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        AtomicInteger polls = new AtomicInteger();
        try (IndexInput in = randomVectorsInput(numVectors, dims)) {
            KMeansFloatVectorValues values = KMeansFloatVectorValues.build(in, null, numVectors, dims, polls::incrementAndGet);
            // looping through vectors to trigger abort polling
            for (int ord = 0; ord < numVectors; ord++) {
                values.vectorValue(ord);
            }
            assertThat(polls.get(), equalTo(expectedPolls(numVectors)));

            // every read counts, also reads of the same ordinal
            int before = polls.get();
            for (int i = 0; i < ABORT_CHECK_INTERVAL; i++) {
                values.vectorValue(0);
            }
            assertThat(polls.get(), greaterThan(before));
        }
    }

    public void testCopyPollsOnItsOwnReads() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        AtomicInteger polls = new AtomicInteger();
        try (IndexInput in = randomVectorsInput(numVectors, dims)) {
            KMeansFloatVectorValues values = KMeansFloatVectorValues.build(in, null, numVectors, dims, polls::incrementAndGet);
            ClusteringFloatVectorValues copy = values.copy();
            for (int ord = 0; ord < numVectors; ord++) {
                copy.vectorValue(ord);
            }
            assertThat(polls.get(), equalTo(expectedPolls(numVectors)));
            // the copy has its own counter, so the original starts polling from its first read again
            values.vectorValue(0);
            assertThat(polls.get(), equalTo(expectedPolls(numVectors) + 1));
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
            KMeansFloatVectorValues values = KMeansFloatVectorValues.build(in, null, numVectors, dims, abortCheck);
            MergePolicy.MergeAbortedException e = expectThrows(MergePolicy.MergeAbortedException.class, () -> {
                for (int ord = 0; ord < numVectors; ord++) {
                    values.vectorValue(ord);
                }
            });
            assertThat(e.getMessage(), equalTo("test abort at poll " + abortAt));
            assertThat(polls.get(), equalTo(abortAt));
        }
    }

    public void testOnHeapPollsEveryInterval() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(ABORT_CHECK_INTERVAL + 1, 3 * ABORT_CHECK_INTERVAL);
        List<float[]> vectors = new ArrayList<>(numVectors);
        for (int i = 0; i < numVectors; i++) {
            vectors.add(randomFloatVector(dims));
        }
        AtomicInteger polls = new AtomicInteger();
        KMeansFloatVectorValues values = KMeansFloatVectorValues.build(vectors, null, dims, polls::incrementAndGet);
        for (int ord = 0; ord < vectors.size(); ord++) {
            assertSame(vectors.get(ord), values.vectorValue(ord));
        }
        assertThat(polls.get(), equalTo(expectedPolls(vectors.size())));

        ClusteringFloatVectorValues copy = values.copy();
        for (int ord = 0; ord < vectors.size(); ord++) {
            copy.vectorValue(ord);
        }
        assertThat("a copy polls on its own reads", polls.get(), equalTo(2 * expectedPolls(vectors.size())));
    }

    /** The first read polls, then every {@link ClusteringVectorValues#ABORT_CHECK_INTERVAL} reads after it. */
    static int expectedPolls(int reads) {
        return (reads - 1) / ABORT_CHECK_INTERVAL + 1;
    }

    /** An in-memory input holding {@code numVectors} random vectors as little-endian floats, the off-heap layout. */
    private static IndexInput randomVectorsInput(int numVectors, int dims) {
        ByteBuffersDataOutput out = new ByteBuffersDataOutput();
        for (int i = 0; i < numVectors; i++) {
            for (float value : randomFloatVector(dims)) {
                out.writeInt(Float.floatToIntBits(value));
            }
        }
        return new ByteBuffersIndexInput(out.toDataInput(), "vectors");
    }

    /** A vector of {@code dims} random floats in {@code [-1, 1)}. */
    static float[] randomFloatVector(int dims) {
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat() * 2f - 1f;
        }
        return vector;
    }
}
