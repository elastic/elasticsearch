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
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.AshTestUtils;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.VectorScorerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.stream.Stream;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;

/**
 * Tests that the scalar and native {@link AshFastScanScorer}s give, for blocks packed by {@link AshFastScan}, full and tail
 * ones, exactly the raw scores a scalar reference computes from the levels.
 */
public class AshFastScanScorerTests extends AshBlockScorerTestCase {

    /** How many pairs the native kernels add up in 16-bit lanes before widening the sums: their {@code flush_pairs}. */
    private static final int KERNEL_FLUSH_PAIRS = 256;

    private final int bitsPerDim;

    public AshFastScanScorerTests(DirectoryType directoryType, int bitsPerDim) {
        super(directoryType, AshFastScanScorer.class, NativeAshFastScanScorer.class);
        this.bitsPerDim = bitsPerDim;
    }

    /** Exercise both interleaved layouts with each kind of input on every run. */
    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        return () -> Arrays.stream(DirectoryType.values()).flatMap(d -> Stream.of(new Object[] { d, 1 }, new Object[] { d, 2 })).iterator();
    }

    /**
     * Writes posting lists of full blocks and a tail block, with random dimensions that often leave the last group or pair
     * partly padded, and checks the scalar and native scorers against the reference, in bulk and masked, and that each
     * consumes exactly the bytes of the blocks.
     */
    public void testScoresMatchReference() throws IOException {
        int nDims = randomIntBetween(1, 600);
        assertPostingLists(nDims, AshFastScan.buildQuery(randomFloatVector(nDims), nDims, bitsPerDim).query());
    }

    /**
     * The native kernels add table entries in 16-bit lanes and widen the sums every {@link #KERNEL_FLUSH_PAIRS} pairs:
     * vectors spanning more than one flush, with every table entry at its maximum, give the largest sums the lanes ever hold.
     */
    public void testLargestSumsAcrossKernelFlushes() throws IOException {
        int nDims = randomIntBetween((KERNEL_FLUSH_PAIRS + 1) * 8 / bitsPerDim, (2 * KERNEL_FLUSH_PAIRS + 20) * 8 / bitsPerDim);
        byte[] tables = new byte[AshFastScan.pairs(nDims, bitsPerDim) * AshFastScan.TABLE_BYTES_PER_PAIR];
        Arrays.fill(tables, (byte) AshFastScan.MAX_ENTRY);
        assertPostingLists(nDims, new ScoringQuery(tables));
    }

    /**
     * Scores two posting lists with the same scorers. The second has the shorter tail block, so the native scorer pads it
     * with the stale bytes of the first one's.
     */
    private void assertPostingLists(int nDims, ScoringQuery tables) throws IOException {
        int firstTail = randomIntBetween(2, AshFastScan.BLOCK_SIZE - 1);
        int first = AshFastScan.BLOCK_SIZE * randomIntBetween(0, 3) + firstTail;
        int second = AshFastScan.BLOCK_SIZE * randomIntBetween(0, 3) + randomIntBetween(1, firstTail - 1);
        assertScorersMatchReference(
            nDims,
            tables,
            AshTestUtils.randomLevels(random(), first * nDims, bitsPerDim),
            AshTestUtils.randomLevels(random(), second * nDims, bitsPerDim)
        );
    }

    @Override
    protected void writeVectors(IndexOutput out, byte[] levels, int nDims) throws IOException {
        int pairs = AshFastScan.pairs(nDims, bitsPerDim);
        byte[] block = new byte[AshFastScan.BLOCK_SIZE * pairs];
        int numVectors = levels.length / nDims;
        for (int start = 0; start < numVectors; start += AshFastScan.BLOCK_SIZE) {
            int count = blockSize(numVectors - start);
            byte[] blockLevels = Arrays.copyOfRange(levels, start * nDims, (start + count) * nDims);
            AshFastScan.packBlock(blockLevels, count, nDims, bitsPerDim, block);
            out.writeBytes(block, 0, count * pairs);
        }
    }

    @Override
    protected AshBlockScorer newScorer(VectorScorerFactory factory, IndexInput input, int nDims) throws IOException {
        return factory.newAshFastScanScorer(input, nDims, bitsPerDim);
    }

    @Override
    protected int blockSize(int remaining) {
        return Math.min(AshFastScan.BLOCK_SIZE, remaining);
    }

    @Override
    protected long referenceScore(byte[] levels, int offset, int nDims, byte[] query) {
        return AshTestUtils.fastScanSum(levels, offset, nDims, bitsPerDim, query);
    }
}
