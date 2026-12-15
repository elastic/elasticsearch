/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.AshPreparedQuery;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.elasticsearch.simdvec.ES940OSQVectorsScorer.BULK_SIZE;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

public class AshCodeLayoutTests extends ESTestCase {

    /**
     * Packs a block of codes, scores it as {@link AshPostingsVisitor} does and checks the dot products it reconstructs against
     * the float codes, within the error of the layout's query quantization.
     */
    public void testReconstructedDotProductMatchesFloatCodes() throws IOException {
        AshCodeLayout layout = randomFrom(AshCodeLayout.values());
        int bitsPerDim = switch (layout) {
            case FASTSCAN_1_BIT -> 1;
            case FASTSCAN_2_BIT -> 2;
            case D4Q8 -> 4;
        };
        int maxLevel = (1 << bitsPerDim) - 1;
        float center = maxLevel / 2f;
        int nDims = randomIntBetween(1, 1100);
        int count = randomIntBetween(1, BULK_SIZE);
        byte[] levels = new byte[count * nDims];
        for (int i = 0; i < levels.length; i++) {
            levels[i] = (byte) randomIntBetween(0, maxLevel);
        }
        float[] q = VectorTestUtils.randomFloatVector(nDims);
        AshPreparedQuery prepared = layout.prepareQuery(q, nDims);

        int codeBytes = layout.codeBytes(nDims);
        byte[] packed = new byte[count * codeBytes];
        layout.packBlock(levels, count, nDims, packed);
        float[] scores = new float[BULK_SIZE];
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexOutput out = dir.createOutput("codes", IOContext.DEFAULT)) {
                out.writeBytes(packed, packed.length);
            }
            try (IndexInput in = dir.openInput("codes", IOContext.DEFAULT)) {
                AshBlockScorer scorer = layout.scorer(in, nDims);
                scorer.scoreBulk(prepared.query(), count, scores);
                assertThat(in.getFilePointer(), equalTo((long) packed.length));
            }
        }

        float queryDotCentroid = randomFloat();
        float[] codes = new float[nDims];
        for (int i = 0; i < count; i++) {
            for (int d = 0; d < nDims; d++) {
                codes[d] = levels[i * nDims + d] - center;
            }
            float scale = randomFloatBetween(0.01f, 1f, true);
            float offset = randomFloat();
            float expected = Math.fma(ESVectorUtil.dotProduct(q, codes, nDims), scale, queryDotCentroid + offset);
            float actual = Math.fma(prepared.dotProduct(scores[i]), scale, queryDotCentroid + offset);
            float dotError = switch (layout) {
                // at most half a quantization step of each group's table entry
                case FASTSCAN_1_BIT, FASTSCAN_2_BIT -> AshFastScan.pairs(nDims, bitsPerDim) * prepared.scale();
                // exactly the rounding of the int8 query, since the bias holds the exact sum of the query
                case D4Q8 -> {
                    double error = 0;
                    for (int d = 0; d < nDims; d++) {
                        error += (prepared.query().bytes()[d] * prepared.scale() - q[d]) * levels[i * nDims + d];
                    }
                    yield (float) Math.abs(error);
                }
            };
            float tolerance = dotError * scale + 1e-4f * (1 + Math.abs(expected));
            assertThat("vector " + i, (double) actual, closeTo(expected, tolerance));
        }
    }
}
