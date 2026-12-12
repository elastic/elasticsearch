/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.lucene.store.IndexInputUtils;
import org.elasticsearch.lucene.store.SegmentBufferScratch;

import java.io.IOException;
import java.lang.foreign.MemorySegment;

/**
 * Converts a block of raw ASH scores into similarities. The query parameters are fixed, but the centroid
 * belongs to the current posting list and the column stride depends on the size of the current block.
 */
public abstract sealed class AshScoreCorrections {

    /** Five big-endian columns hold scales, offsets, integer document sums, centroid dots and squared distances. */
    public static final int BYTES_PER_VECTOR = 4 * Float.BYTES + Integer.BYTES;

    /**
     * Uses the same unwrapped input as the code scorer. A float query already scores centered levels,
     * so its raw scores use the identity transform (inverse scale 1, offset and constant 0).
     */
    public static AshScoreCorrections create(
        IndexInput input,
        VectorSimilarityFunction similarity,
        float invQScale,
        float qOffset,
        float constantCorrection
    ) {
        if (ESVectorizationProvider.getInstance().getVectorScorerFactory().usesNative() && IndexInputUtils.canUseSegmentSlices(input)) {
            return new Native(input, similarity, invQScale, qOffset, constantCorrection);
        }
        return new Scalar(input, similarity, invQScale, qOffset, constantCorrection);
    }

    final IndexInput input;
    final VectorSimilarityFunction similarity;
    final float invQScale;
    final float qOffset;
    final float constantCorrection;

    private AshScoreCorrections(
        IndexInput input,
        VectorSimilarityFunction similarity,
        float invQScale,
        float qOffset,
        float constantCorrection
    ) {
        this.input = input;
        this.similarity = similarity;
        this.invQScale = invQScale;
        this.qOffset = qOffset;
        this.constantCorrection = constantCorrection;
    }

    /**
     * Consumes a block of up to 32 documents, updates only the selected scores in place and returns their maximum,
     * or negative infinity when the mask is empty. The input must be positioned just past the codes.
     */
    public abstract float apply(
        float[] scores,
        int count,
        int mask,
        float queryDotCentroid,
        float queryCentroidSqDist,
        float centroidNormSq
    ) throws IOException;

    static final class Scalar extends AshScoreCorrections {
        private final byte[] buffer = new byte[Integer.SIZE * BYTES_PER_VECTOR];

        Scalar(IndexInput input, VectorSimilarityFunction similarity, float invQScale, float qOffset, float constantCorrection) {
            super(input, similarity, invQScale, qOffset, constantCorrection);
        }

        @Override
        public float apply(float[] scores, int count, int mask, float queryDotCentroid, float queryCentroidSqDist, float centroidNormSq)
            throws IOException {
            assert BulkMask.validate(mask, count);
            input.readBytes(buffer, 0, count * BYTES_PER_VECTOR);
            int stride = count * Float.BYTES;
            float maxScore = Float.NEGATIVE_INFINITY;
            for (int m = mask; m != 0; m = BulkMask.deselectFirst(m)) {
                int i = BulkMask.first(m);
                int pos = i * Float.BYTES;
                float scale = readFloat(pos);
                float offset = readFloat(stride + pos);
                int docSum = (int) BitUtil.VH_BE_INT.get(buffer, 2 * stride + pos);
                float centered = Math.fma(invQScale, scores[i], Math.fma(qOffset, docSum, -constantCorrection));
                float dot = Math.fma(centered, scale, queryDotCentroid + offset);
                scores[i] = switch (similarity) {
                    case COSINE, DOT_PRODUCT -> VectorUtil.normalizeToUnitInterval(dot);
                    case MAXIMUM_INNER_PRODUCT -> VectorUtil.scaleMaxInnerProductScore(dot);
                    case EUCLIDEAN -> {
                        float vecCentroidDot = readFloat(3 * stride + pos);
                        float vecCentroidSqDist = readFloat(4 * stride + pos);
                        float sqDist = queryCentroidSqDist + vecCentroidSqDist - 2 * (dot - vecCentroidDot - queryDotCentroid
                            + centroidNormSq);
                        yield 1 / (1 + Math.max(0, sqDist));
                    }
                };
                if (scores[i] > maxScore) {
                    maxScore = scores[i];
                }
            }
            return maxScore;
        }

        private float readFloat(int offset) {
            return Float.intBitsToFloat((int) BitUtil.VH_BE_INT.get(buffer, offset));
        }
    }

    static final class Native extends AshScoreCorrections {
        private static final SimdVecLibrary LIBRARY = SimdVecLibrary.instance().orElseThrow();
        private final SegmentBufferScratch scratch = new SegmentBufferScratch();
        private final int mode;
        private float[] cachedScores;
        private MemorySegment scoresSegment;

        Native(IndexInput input, VectorSimilarityFunction similarity, float invQScale, float qOffset, float constantCorrection) {
            super(input, similarity, invQScale, qOffset, constantCorrection);
            mode = mode(similarity);
        }

        // Matches ash_corrections.h, independent of Lucene's enum order.
        static int mode(VectorSimilarityFunction similarity) {
            return switch (similarity) {
                case COSINE, DOT_PRODUCT -> 0;
                case MAXIMUM_INNER_PRODUCT -> 1;
                case EUCLIDEAN -> 2;
            };
        }

        @Override
        public float apply(float[] scores, int count, int mask, float queryDotCentroid, float queryCentroidSqDist, float centroidNormSq)
            throws IOException {
            assert BulkMask.validate(mask, count);
            if (cachedScores != scores) {
                cachedScores = scores;
                scoresSegment = MemorySegment.ofArray(scores);
            }
            return IndexInputUtils.withFloatSlice(
                input,
                (long) count * BYTES_PER_VECTOR,
                scratch,
                corrections -> LIBRARY.ashApplyCorrectionsBulk(
                    corrections,
                    count,
                    mask,
                    mode,
                    invQScale,
                    qOffset,
                    constantCorrection,
                    queryDotCentroid,
                    queryCentroidSqDist,
                    centroidNormSq,
                    scoresSegment
                )
            );
        }
    }
}
