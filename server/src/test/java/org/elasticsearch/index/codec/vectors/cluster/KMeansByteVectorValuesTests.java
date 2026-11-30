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
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValuesTests.expectedPolls;
import static org.hamcrest.Matchers.equalTo;

/**
 * Byte twin of {@link KMeansFloatVectorValuesTests} for the abort check polled by the off-heap
 * {@link KMeansByteVectorValues}.
 */
public class KMeansByteVectorValuesTests extends ESTestCase {

    private static final String FILE = "vectors";

    public void testOffHeapPollsEveryInterval() throws IOException {
        int dims = randomIntBetween(1, 32);
        int numVectors = randomIntBetween(1, 5_000);
        try (Directory dir = newDirectory()) {
            writeRandomVectors(dir, numVectors, dims);
            AtomicInteger polls = new AtomicInteger();
            try (IndexInput in = dir.openInput(FILE, IOContext.DEFAULT)) {
                KMeansByteVectorValues values = KMeansByteVectorValues.build(in, null, numVectors, dims, polls::incrementAndGet);
                for (int ord = 0; ord < numVectors; ord++) {
                    assertEquals(dims, values.vectorValue(ord).length);
                }
                assertThat(polls.get(), equalTo(expectedPolls(numVectors)));

                ClusteringByteVectorValues copy = values.copy();
                for (int ord = 0; ord < numVectors; ord++) {
                    copy.vectorValue(ord);
                }
                assertThat("a copy polls on its own reads", polls.get(), equalTo(2 * expectedPolls(numVectors)));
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
                KMeansByteVectorValues values = KMeansByteVectorValues.build(in, null, numVectors, dims, abortCheck);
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
                KMeansByteVectorValues values = randomBoolean()
                    ? KMeansByteVectorValues.build(in, null, numVectors, dims)
                    : KMeansByteVectorValues.build(in, null, numVectors, dims, null);
                for (int ord = 0; ord < numVectors; ord++) {
                    assertEquals(dims, values.vectorValue(ord).length);
                }
            }
            dir.deleteFile(FILE);
        }
    }

    private static void writeRandomVectors(Directory dir, int numVectors, int dims) throws IOException {
        try (IndexOutput out = dir.createOutput(FILE, IOContext.DEFAULT)) {
            for (int i = 0; i < numVectors; i++) {
                out.writeBytes(randomByteArrayOfLength(dims), dims);
            }
        }
    }
}
