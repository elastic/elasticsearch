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
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.AshPreparedQuery;
import org.elasticsearch.simdvec.AshTestUtils;
import org.elasticsearch.simdvec.BaseVectorizationTests;
import org.elasticsearch.simdvec.BulkMask;

import java.io.IOException;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that {@link D4Q8PackedScorer} gives, for rows packed by {@link AshD4Q8}, in bulk and masked, exactly the raw
 * scores a scalar reference computes from the levels.
 */
public class D4Q8PackedScorerTests extends BaseVectorizationTests {

    /** The most vectors a {@link BulkMask} can select from, so the largest bulk scored at once. */
    private static final int MAX_BULK_SIZE = Integer.SIZE;

    /**
     * Writes vectors whose dimensions are not always a multiple of {@link AshD4Q8#PAD_DIMS} (so padding is covered) and checks
     * the scores against the reference, and that the scorer consumes exactly the bytes of the vectors.
     */
    public void testScoresMatchReference() throws IOException {
        int nDims = randomIntBetween(1, 1100);
        int numVectors = randomIntBetween(1, 100);
        int rowBytes = AshD4Q8.rowBytes(nDims);
        byte[] levels = AshTestUtils.randomLevels(random(), numVectors * nDims, AshD4Q8.BITS_PER_DIM);
        AshPreparedQuery prepared = AshD4Q8.buildQuery(randomFloatVector(nDims), nDims);

        try (Directory dir = newDirectory()) {
            try (IndexOutput out = dir.createOutput("rows.bin", IOContext.DEFAULT)) {
                byte[] row = new byte[rowBytes];
                for (int i = 0; i < numVectors; i++) {
                    AshD4Q8.packRow(levels, i * nDims, nDims, row, 0);
                    out.writeBytes(row, 0, rowBytes);
                }
            }
            try (IndexInput in = dir.openInput("rows.bin", IOContext.DEFAULT)) {
                AshBlockScorer scorer = randomFrom(defaultProvider(), panamaProvider(), nativeProvider()).getVectorScorerFactory()
                    .newAshD4Q8Scorer(in, nDims);
                float[] scores = new float[MAX_BULK_SIZE];
                for (int start = 0; start < numVectors;) {
                    int count = Math.min(randomIntBetween(1, MAX_BULK_SIZE), numVectors - start);
                    int mask = BulkMask.all(count);
                    if (randomBoolean()) {
                        scorer.scoreBulk(prepared.query(), count, scores);
                    } else {
                        mask = VectorScorerTestUtils.generateFilteredMask(random(), count, randomIntBetween(0, count));
                        scorer.scoreBulkMasked(prepared.query(), mask, scores, count);
                    }
                    for (int i = 0; i < count; i++) {
                        if (BulkMask.isSelected(mask, i)) {
                            long expected = AshTestUtils.d4q8Dot(levels, (start + i) * nDims, nDims, prepared.query().bytes());
                            assertThat("vector " + (start + i), (long) scores[i], equalTo(expected));
                        }
                    }
                    start += count;
                }
                assertThat(in.getFilePointer(), equalTo((long) numVectors * rowBytes));
            }
        }
    }
}
