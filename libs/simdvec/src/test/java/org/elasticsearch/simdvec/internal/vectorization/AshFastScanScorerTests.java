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
import org.elasticsearch.simdvec.AshFastScan;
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
 * Tests that the scalar and native {@link AshFastScanScorer}s give, for blocks packed by {@link AshFastScan}, full and tail
 * ones, exactly the raw scores a scalar reference computes from the levels.
 */
public class AshFastScanScorerTests extends BaseVectorizationTests {

    /** How many pairs the native kernels add up in 16-bit lanes before widening the sums: their {@code flush_pairs}. */
    private static final int KERNEL_FLUSH_PAIRS = 256;

    private final DirectoryType directoryType;

    public AshFastScanScorerTests(DirectoryType directoryType) {
        this.directoryType = directoryType;
    }

    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        return () -> Arrays.stream(DirectoryType.values()).map(d -> new Object[] { d }).iterator();
    }

    /**
     * Writes posting lists of full blocks and a tail block, with random dimensions that often leave the last group or pair
     * partly padded, and checks the scalar and native scorers against the reference, in bulk and masked, and that each
     * consumes exactly the bytes of the blocks.
     */
    public void testScoresMatchReference() throws IOException {
        int bitsPerDim = randomFrom(1, 2);
        int nDims = randomIntBetween(1, 600);
        assertScorersMatchReference(nDims, bitsPerDim, AshFastScan.buildQuery(randomFloatVector(nDims), nDims, bitsPerDim).query());
    }

    /**
     * The native kernels add table entries in 16-bit lanes and widen the sums every {@link #KERNEL_FLUSH_PAIRS} pairs:
     * vectors spanning more than one flush, with every table entry at its maximum, give the largest sums the lanes ever hold.
     */
    public void testLargestSumsAcrossKernelFlushes() throws IOException {
        int bitsPerDim = randomFrom(1, 2);
        int nDims = randomIntBetween((KERNEL_FLUSH_PAIRS + 1) * 8 / bitsPerDim, (2 * KERNEL_FLUSH_PAIRS + 20) * 8 / bitsPerDim);
        byte[] tables = new byte[AshFastScan.pairs(nDims, bitsPerDim) * AshFastScan.TABLE_BYTES_PER_PAIR];
        Arrays.fill(tables, (byte) AshFastScan.MAX_ENTRY);
        assertScorersMatchReference(nDims, bitsPerDim, new ScoringQuery(tables));
    }

    /** The Panama provider has no FastScan kernel of its own, so it gives the scalar scorer. */
    public void testPanamaProviderGivesScalarScorer() throws IOException {
        try (Directory dir = newParametrizedDirectory(directoryType)) {
            try (IndexOutput out = dir.createOutput("fastscan.bin", IOContext.DEFAULT)) {
                CodecUtil.writeFooter(out);
            }
            try (IndexInput in = dir.openInput("fastscan.bin", IOContext.DEFAULT)) {
                AshBlockScorer scorer = panamaProvider().getVectorScorerFactory().newAshFastScanScorer(in, 8, randomFrom(1, 2));
                assertThat(scorer, instanceOf(AshFastScanScorer.class));
            }
        }
    }

    /**
     * Scores two posting lists with the same scorers. The second has the shorter tail block, so the native scorer pads it
     * with the stale bytes of the first one's.
     */
    private void assertScorersMatchReference(int nDims, int bitsPerDim, ScoringQuery tables) throws IOException {
        int firstTail = randomIntBetween(2, AshFastScan.BLOCK_SIZE - 1);
        int[] numVectors = {
            AshFastScan.BLOCK_SIZE * randomIntBetween(0, 3) + firstTail,
            AshFastScan.BLOCK_SIZE * randomIntBetween(0, 3) + randomIntBetween(1, firstTail - 1) };
        int pairs = AshFastScan.pairs(nDims, bitsPerDim);
        byte[][] levels = new byte[numVectors.length][];
        try (Directory dir = newParametrizedDirectory(directoryType)) {
            try (IndexOutput out = dir.createOutput("fastscan.bin", IOContext.DEFAULT)) {
                byte[] block = new byte[AshFastScan.BLOCK_SIZE * pairs];
                for (int list = 0; list < numVectors.length; list++) {
                    levels[list] = AshTestUtils.randomLevels(random(), numVectors[list] * nDims, bitsPerDim);
                    for (int start = 0; start < numVectors[list]; start += AshFastScan.BLOCK_SIZE) {
                        int count = Math.min(AshFastScan.BLOCK_SIZE, numVectors[list] - start);
                        byte[] blockLevels = Arrays.copyOfRange(levels[list], start * nDims, (start + count) * nDims);
                        AshFastScan.packBlock(blockLevels, count, nDims, bitsPerDim, block);
                        out.writeBytes(block, 0, count * pairs);
                    }
                }
                CodecUtil.writeFooter(out);
            }
            try (IndexInput in = dir.openInput("fastscan.bin", IOContext.DEFAULT)) {
                IndexInput nativeInput = in.clone();
                AshBlockScorer nativeScorer = nativeProvider().getVectorScorerFactory()
                    .newAshFastScanScorer(nativeInput, nDims, bitsPerDim);
                if (directoryType == DirectoryType.MMAP && SimdVecLibrary.instance().isPresent()) {
                    assertThat(nativeScorer, instanceOf(NativeAshFastScanScorer.class));
                }
                for (int list = 0; list < numVectors.length; list++) {
                    assertScoresMatchReference(nativeScorer, nativeInput, tables, levels[list], nDims, bitsPerDim, numVectors[list]);
                }
                IndexInput scalarInput = in.clone();
                AshBlockScorer scalarScorer = defaultProvider().getVectorScorerFactory()
                    .newAshFastScanScorer(scalarInput, nDims, bitsPerDim);
                assertThat(scalarScorer, instanceOf(AshFastScanScorer.class));
                for (int list = 0; list < numVectors.length; list++) {
                    assertScoresMatchReference(scalarScorer, scalarInput, tables, levels[list], nDims, bitsPerDim, numVectors[list]);
                }
            }
        }
    }

    private static void assertScoresMatchReference(
        AshBlockScorer scorer,
        IndexInput input,
        ScoringQuery tables,
        byte[] levels,
        int nDims,
        int bitsPerDim,
        int numVectors
    ) throws IOException {
        String name = scorer.getClass().getSimpleName();
        long startPointer = input.getFilePointer();
        float[] scores = new float[AshFastScan.BLOCK_SIZE];
        for (int start = 0; start < numVectors; start += AshFastScan.BLOCK_SIZE) {
            int count = Math.min(AshFastScan.BLOCK_SIZE, numVectors - start);
            int mask = BulkMask.all(count);
            if (randomBoolean()) {
                scorer.scoreBulk(tables, count, scores);
            } else {
                mask = VectorScorerTestUtils.generateFilteredMask(random(), count, randomIntBetween(0, count));
                scorer.scoreBulkMasked(tables, mask, scores, count);
            }
            for (int i = 0; i < count; i++) {
                if (BulkMask.isSelected(mask, i)) {
                    long expected = AshTestUtils.fastScanSum(levels, (start + i) * nDims, nDims, bitsPerDim, tables.bytes());
                    assertThat(name + " vector " + (start + i), (long) scores[i], equalTo(expected));
                }
            }
        }
        assertThat(name, input.getFilePointer() - startPointer, equalTo((long) numVectors * AshFastScan.pairs(nDims, bitsPerDim)));
    }
}
