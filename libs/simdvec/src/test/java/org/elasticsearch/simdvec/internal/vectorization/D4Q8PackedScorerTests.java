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

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.AshTestUtils;
import org.elasticsearch.simdvec.BaseVectorizationTests;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.SimdVecLibrary;

import java.io.IOException;
import java.util.Arrays;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Tests that the scalar and native {@link D4Q8PackedScorer}s score rows packed by {@link AshD4Q8} exactly as a scalar
 * reference does, in bulk and masked.
 */
public class D4Q8PackedScorerTests extends BaseVectorizationTests {

    private final DirectoryType directoryType;

    public D4Q8PackedScorerTests(DirectoryType directoryType) {
        this.directoryType = directoryType;
    }

    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        return () -> Arrays.stream(DirectoryType.values()).map(d -> new Object[] { d }).iterator();
    }

    /**
     * Writes vectors whose dimensions are not always a multiple of {@link AshD4Q8#PAD_DIMS} (so padding is covered) and checks
     * the scalar and native scorers against the reference, and that each consumes exactly the bytes of the vectors.
     */
    public void testScoresMatchReference() throws IOException {
        int nDims = randomIntBetween(1, 1100);
        int numVectors = randomIntBetween(1, 100);
        byte[] levels = AshTestUtils.randomLevels(random(), numVectors * nDims, AshD4Q8.BITS_PER_DIM);
        assertScorersMatchReference(nDims, numVectors, levels, AshD4Q8.buildQuery(randomFloatVector(nDims), nDims).query());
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
        assertScorersMatchReference(nDims, numVectors, levels, new ScoringQuery(q8));
    }

    private void assertScorersMatchReference(int nDims, int numVectors, byte[] levels, ScoringQuery q8) throws IOException {
        int rowBytes = AshD4Q8.rowBytes(nDims);
        try (Directory dir = newParametrizedDirectory(directoryType)) {
            try (IndexOutput out = dir.createOutput("rows.bin", IOContext.DEFAULT)) {
                byte[] row = new byte[rowBytes];
                for (int i = 0; i < numVectors; i++) {
                    AshD4Q8.packRow(levels, i * nDims, nDims, row, 0);
                    out.writeBytes(row, 0, rowBytes);
                }
                CodecUtil.writeFooter(out);
            }
            try (IndexInput in = dir.openInput("rows.bin", IOContext.DEFAULT)) {
                IndexInput nativeInput = in.clone();
                AshBlockScorer nativeScorer = nativeProvider().getVectorScorerFactory().newAshD4Q8Scorer(nativeInput, nDims);
                if (directoryType == DirectoryType.MMAP && SimdVecLibrary.instance().isPresent()) {
                    assertThat(nativeScorer, instanceOf(NativeD4Q8PackedScorer.class));
                }
                assertScoresMatchReference(nativeScorer, nativeInput, q8, levels, nDims, numVectors);
                IndexInput scalarInput = in.clone();
                AshBlockScorer scalarScorer = defaultProvider().getVectorScorerFactory().newAshD4Q8Scorer(scalarInput, nDims);
                assertThat(scalarScorer, instanceOf(D4Q8PackedScorer.class));
                assertScoresMatchReference(scalarScorer, scalarInput, q8, levels, nDims, numVectors);
            }
        }
    }

    /** The Panama provider has no D4Q8 kernel of its own, so it gives the scalar scorer. */
    public void testPanamaProviderGivesScalarScorer() throws IOException {
        try (Directory dir = newParametrizedDirectory(directoryType)) {
            try (IndexOutput out = dir.createOutput("rows.bin", IOContext.DEFAULT)) {
                CodecUtil.writeFooter(out);
            }
            try (IndexInput in = dir.openInput("rows.bin", IOContext.DEFAULT)) {
                AshBlockScorer scorer = panamaProvider().getVectorScorerFactory().newAshD4Q8Scorer(in, AshD4Q8.PAD_DIMS);
                assertThat(scorer, instanceOf(D4Q8PackedScorer.class));
            }
        }
    }

    private static void assertScoresMatchReference(
        AshBlockScorer scorer,
        IndexInput input,
        ScoringQuery q8,
        byte[] levels,
        int nDims,
        int numVectors
    ) throws IOException {
        String name = scorer.getClass().getSimpleName();
        float[] scores = new float[Integer.SIZE];
        for (int start = 0; start < numVectors;) {
            int count = Math.min(randomIntBetween(1, Integer.SIZE), numVectors - start);
            int mask = BulkMask.all(count);
            if (randomBoolean()) {
                scorer.scoreBulk(q8, count, scores);
            } else {
                mask = VectorScorerTestUtils.generateFilteredMask(random(), count, randomIntBetween(0, count));
                scorer.scoreBulkMasked(q8, mask, scores, count);
            }
            for (int i = 0; i < count; i++) {
                if (BulkMask.isSelected(mask, i)) {
                    long expected = AshTestUtils.d4q8Dot(levels, (start + i) * nDims, nDims, q8.bytes());
                    assertThat(name + " vector " + (start + i), (long) scores[i], equalTo(expected));
                }
            }
            start += count;
        }
        assertThat(name, input.getFilePointer(), equalTo((long) numVectors * AshD4Q8.rowBytes(nDims)));
    }
}
