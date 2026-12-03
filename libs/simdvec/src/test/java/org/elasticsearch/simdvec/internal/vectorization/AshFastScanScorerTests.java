/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.AshPreparedQuery;
import org.elasticsearch.simdvec.AshTestUtils;
import org.elasticsearch.simdvec.BaseVectorizationTests;
import org.elasticsearch.simdvec.BulkMask;

import java.io.IOException;
import java.util.Arrays;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that {@link AshFastScanScorer} gives, for blocks packed by {@link AshFastScan}, full and tail ones, exactly the sum
 * of table entries a scalar reference computes from the unpacked levels.
 */
public class AshFastScanScorerTests extends BaseVectorizationTests {

    /**
     * Writes a posting list of full blocks and a tail block, with random dimensions that often leave the last group or pair
     * partly padded, and checks the scores against the reference, in bulk and masked, and that the scorer consumes exactly the
     * bytes of the blocks.
     */
    public void testScoresMatchReference() throws IOException {
        int bitsPerDim = randomFrom(1, 2);
        int nDims = randomIntBetween(1, 600);
        int numVectors = AshFastScan.BLOCK_SIZE * randomIntBetween(0, 3) + randomIntBetween(1, AshFastScan.BLOCK_SIZE);
        int pairs = AshFastScan.pairs(nDims, bitsPerDim);
        byte[] levels = AshTestUtils.randomLevels(random(), numVectors * nDims, bitsPerDim);
        AshPreparedQuery prepared = AshFastScan.buildQuery(randomFloatVector(nDims), nDims, bitsPerDim);

        try (Directory dir = newDirectory()) {
            try (IndexOutput out = dir.createOutput("fastscan.bin", IOContext.DEFAULT)) {
                byte[] block = new byte[AshFastScan.BLOCK_SIZE * pairs];
                for (int start = 0; start < numVectors; start += AshFastScan.BLOCK_SIZE) {
                    int count = Math.min(AshFastScan.BLOCK_SIZE, numVectors - start);
                    byte[] blockLevels = Arrays.copyOfRange(levels, start * nDims, (start + count) * nDims);
                    AshFastScan.packBlock(blockLevels, count, nDims, bitsPerDim, block);
                    out.writeBytes(block, 0, count * pairs);
                }
            }
            try (IndexInput in = dir.openInput("fastscan.bin", IOContext.DEFAULT)) {
                AshBlockScorer scorer = randomFrom(defaultProvider(), panamaProvider(), nativeProvider()).getVectorScorerFactory()
                    .newAshFastScanScorer(in, nDims, bitsPerDim);
                float[] scores = new float[AshFastScan.BLOCK_SIZE];
                for (int start = 0; start < numVectors; start += AshFastScan.BLOCK_SIZE) {
                    int count = Math.min(AshFastScan.BLOCK_SIZE, numVectors - start);
                    int mask = BulkMask.all(count);
                    if (randomBoolean()) {
                        scorer.scoreBulk(prepared.query(), count, scores);
                    } else {
                        mask = VectorScorerTestUtils.generateFilteredMask(random(), count, randomIntBetween(0, count));
                        scorer.scoreBulkMasked(prepared.query(), mask, scores, count);
                    }
                    for (int i = 0; i < count; i++) {
                        if (BulkMask.isSelected(mask, i)) {
                            long expected = AshTestUtils.fastScanSum(
                                levels,
                                (start + i) * nDims,
                                nDims,
                                bitsPerDim,
                                prepared.query().bytes()
                            );
                            assertThat("vector " + (start + i), (long) scores[i], equalTo(expected));
                        }
                    }
                }
                assertThat(in.getFilePointer(), equalTo((long) numVectors * pairs));
            }
        }
    }
}
