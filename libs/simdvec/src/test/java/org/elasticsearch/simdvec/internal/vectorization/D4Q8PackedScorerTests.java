/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.AshTestUtils;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.VectorScorerFactory;

import java.io.IOException;
import java.util.Arrays;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;

/**
 * Tests that the scalar and native {@link D4Q8PackedScorer}s score rows packed by {@link AshD4Q8} exactly as a scalar
 * reference does, in bulk and masked.
 */
public class D4Q8PackedScorerTests extends AshBlockScorerTestCase {

    public D4Q8PackedScorerTests(DirectoryType directoryType) {
        super(directoryType, D4Q8PackedScorer.class, NativeD4Q8PackedScorer.class);
    }

    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        return () -> Arrays.stream(DirectoryType.values()).map(d -> new Object[] { d }).iterator();
    }

    /**
     * Writes vectors with any number of dimensions (so odd ones, padded to an even number, and the kernels' tails are
     * covered) and checks the scalar and native scorers against the reference, and that each consumes exactly the bytes
     * of the vectors.
     */
    public void testScoresMatchReference() throws IOException {
        int nDims = randomIntBetween(1, 1100);
        int numVectors = randomIntBetween(1, 100);
        byte[] levels = AshTestUtils.randomLevels(random(), numVectors * nDims, AshD4Q8.BITS_PER_DIM);
        assertScorersMatchReference(nDims, AshD4Q8.buildQuery(randomFloatVector(nDims), nDims).query(), levels);
    }

    /**
     * The AVX2 kernels add products in 16-bit lanes and widen them every 8 steps of 32 bytes ({@code I16_STEPS_Q8} in
     * {@code vec_i4_1.cpp}): rows longer than that, with every level and query value at its largest magnitude, give the
     * largest sums the lanes ever hold.
     */
    public void testLargestSumsAcrossKernelWidening() throws IOException {
        int nDims = randomIntBetween(576, 2048);
        int numVectors = randomIntBetween(1, 40);
        byte[] levels = new byte[numVectors * nDims];
        Arrays.fill(levels, (byte) ((1 << AshD4Q8.BITS_PER_DIM) - 1));
        byte[] q8 = new byte[AshD4Q8.paddedDims(nDims)];
        Arrays.fill(q8, 0, nDims, (byte) (randomBoolean() ? AshD4Q8.MAX_QUERY_VALUE : -AshD4Q8.MAX_QUERY_VALUE));
        assertScorersMatchReference(nDims, new ScoringQuery(q8), levels);
    }

    @Override
    protected void writeVectors(IndexOutput out, byte[] levels, int nDims) throws IOException {
        byte[] row = new byte[AshD4Q8.rowBytes(nDims)];
        for (int offset = 0; offset < levels.length; offset += nDims) {
            AshD4Q8.packRow(levels, offset, nDims, row, 0);
            out.writeBytes(row, 0, row.length);
        }
    }

    @Override
    protected AshBlockScorer newScorer(VectorScorerFactory factory, IndexInput input, int nDims) throws IOException {
        return factory.newAshD4Q8Scorer(input, nDims);
    }

    @Override
    protected int blockSize(int remaining) {
        return Math.min(randomIntBetween(1, Integer.SIZE), remaining);
    }

    @Override
    protected long referenceScore(byte[] levels, int offset, int nDims, byte[] query) {
        return AshTestUtils.d4q8Dot(levels, offset, nDims, query);
    }
}
