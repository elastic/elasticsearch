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
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.IORunnable;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValues.ABORT_CHECK_INTERVAL;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Covers the abort check polled by the off-heap {@link KMeansFloatVectorValues}: every merge-time clustering and
 * quantization loop reads its vectors through it, so the poll cadence and propagation here are what let a merge
 * react to an abort.
 */
public class KMeansFloatVectorValuesTests extends ESTestCase {

    private static final String FILE = "vectors";

    public void testOffHeapPollsEveryInterval() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        try (Directory dir = newDirectory()) {
            writeRandomVectors(dir, numVectors, dims);
            AtomicInteger polls = new AtomicInteger();
            try (IndexInput in = dir.openInput(FILE, IOContext.DEFAULT)) {
                KMeansFloatVectorValues values = KMeansFloatVectorValues.build(in, null, numVectors, dims, polls::incrementAndGet);
                for (int ord = 0; ord < numVectors; ord++) {
                    assertEquals(dims, values.vectorValue(ord).length);
                }
                assertThat(polls.get(), equalTo(expectedPolls(numVectors)));

                // every read counts, also reads of the same ordinal
                int before = polls.get();
                for (int i = 0; i < ABORT_CHECK_INTERVAL; i++) {
                    values.vectorValue(0);
                }
                assertThat(polls.get(), greaterThan(before));
            }
            dir.deleteFile(FILE);
        }
    }

    public void testCopyPollsOnItsOwnReads() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        try (Directory dir = newDirectory()) {
            writeRandomVectors(dir, numVectors, dims);
            AtomicInteger polls = new AtomicInteger();
            try (IndexInput in = dir.openInput(FILE, IOContext.DEFAULT)) {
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
            dir.deleteFile(FILE);
        }
    }

    public void testAbortPropagatesFromVectorValue() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        int abortAt = randomIntBetween(1, expectedPolls(numVectors));
        try (Directory dir = newDirectory()) {
            writeRandomVectors(dir, numVectors, dims);
            AtomicInteger polls = new AtomicInteger();
            IORunnable abortCheck = () -> {
                if (polls.incrementAndGet() == abortAt) {
                    throw new MergePolicy.MergeAbortedException("test abort at poll " + abortAt);
                }
            };
            try (IndexInput in = dir.openInput(FILE, IOContext.DEFAULT)) {
                KMeansFloatVectorValues values = KMeansFloatVectorValues.build(in, null, numVectors, dims, abortCheck);
                MergePolicy.MergeAbortedException e = expectThrows(MergePolicy.MergeAbortedException.class, () -> {
                    for (int ord = 0; ord < numVectors; ord++) {
                        values.vectorValue(ord);
                    }
                });
                assertThat(e.getMessage(), equalTo("test abort at poll " + abortAt));
                assertThat(polls.get(), equalTo(abortAt));
            }
            dir.deleteFile(FILE);
        }
    }

    public void testWithoutAbortCheckNothingIsPolled() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 2_000);
        try (Directory dir = newDirectory()) {
            writeRandomVectors(dir, numVectors, dims);
            try (IndexInput in = dir.openInput(FILE, IOContext.DEFAULT)) {
                KMeansFloatVectorValues values = randomBoolean()
                    ? KMeansFloatVectorValues.build(in, null, numVectors, dims)
                    : KMeansFloatVectorValues.build(in, null, numVectors, dims, IOContext.DEFAULT, null);
                for (int ord = 0; ord < numVectors; ord++) {
                    assertEquals(dims, values.vectorValue(ord).length);
                }
            }
            dir.deleteFile(FILE);
        }
    }

    public void testOnHeapNeverPolls() throws IOException {
        int dims = randomIntBetween(1, 32);
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 3_000); i++) {
            vectors.add(randomVector(dims));
        }
        // on-heap values never read a file, so there is nothing to abort; the build overloads take no check
        KMeansFloatVectorValues values = KMeansFloatVectorValues.build(vectors, null, dims);
        for (int ord = 0; ord < vectors.size(); ord++) {
            assertSame(vectors.get(ord), values.vectorValue(ord));
        }
    }

    /** The first read polls, then every {@link KMeansFloatVectorValues#ABORT_CHECK_INTERVAL} reads after it. */
    static int expectedPolls(int reads) {
        return (reads - 1) / ABORT_CHECK_INTERVAL + 1;
    }

    private static void writeRandomVectors(Directory dir, int numVectors, int dims) throws IOException {
        try (IndexOutput out = dir.createOutput(FILE, IOContext.DEFAULT)) {
            ByteBuffer buffer = ByteBuffer.allocate(dims * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < numVectors; i++) {
                buffer.asFloatBuffer().put(randomVector(dims));
                out.writeBytes(buffer.array(), buffer.array().length);
            }
        }
    }

    private static float[] randomVector(int dims) {
        float[] vector = new float[dims];
        for (int d = 0; d < dims; d++) {
            vector[d] = randomFloat();
        }
        return vector;
    }
}
