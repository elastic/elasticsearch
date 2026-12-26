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

    /** The writer stores scale and offset for every similarity, with two extra centroid columns for Euclidean distance. */
    public static int bytesPerVector(VectorSimilarityFunction similarity) {
        return similarity == VectorSimilarityFunction.EUCLIDEAN ? 4 * Float.BYTES : 2 * Float.BYTES;
    }

    /** Uses the same unwrapped input as the code scorer, which leaves it positioned at the correction columns. */
    public static AshScoreCorrections create(IndexInput input, VectorSimilarityFunction similarity, AshPreparedQuery query) {
        if (ESVectorizationProvider.getInstance().getVectorScorerFactory().usesNative() && IndexInputUtils.canUseSegmentSlices(input)) {
            return new Native(input, similarity, query);
        }
        return new Scalar(input, similarity, query);
    }

    final IndexInput input;
    final VectorSimilarityFunction similarity;
    final AshPreparedQuery query;

    private AshScoreCorrections(IndexInput input, VectorSimilarityFunction similarity, AshPreparedQuery query) {
        this.input = input;
        this.similarity = similarity;
        this.query = query;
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
        private final float[] scales = new float[Integer.SIZE];
        private final float[] offsets = new float[Integer.SIZE];
        private final float[] vecCentroidDots = new float[Integer.SIZE];
        private final float[] vecCentroidSqDists = new float[Integer.SIZE];

        Scalar(IndexInput input, VectorSimilarityFunction similarity, AshPreparedQuery query) {
            super(input, similarity, query);
        }

        @Override
        public float apply(float[] scores, int count, int mask, float queryDotCentroid, float queryCentroidSqDist, float centroidNormSq)
            throws IOException {
            assert BulkMask.validate(mask, count);
            input.readFloats(scales, 0, count);
            input.readFloats(offsets, 0, count);
            if (similarity == VectorSimilarityFunction.EUCLIDEAN) {
                input.readFloats(vecCentroidDots, 0, count);
                input.readFloats(vecCentroidSqDists, 0, count);
            }
            float maxScore = Float.NEGATIVE_INFINITY;
            for (int m = mask; m != 0; m = BulkMask.deselectFirst(m)) {
                int i = BulkMask.first(m);
                float dot = Math.fma(query.dotProduct(scores[i]), scales[i], queryDotCentroid + offsets[i]);
                scores[i] = switch (similarity) {
                    case COSINE, DOT_PRODUCT -> VectorUtil.normalizeToUnitInterval(dot);
                    case MAXIMUM_INNER_PRODUCT -> VectorUtil.scaleMaxInnerProductScore(dot);
                    case EUCLIDEAN -> {
                        float sqDist = Math.fma(
                            -2,
                            dot - vecCentroidDots[i] - queryDotCentroid + centroidNormSq,
                            queryCentroidSqDist + vecCentroidSqDists[i]
                        );
                        yield 1 / (1 + Math.max(0, sqDist));
                    }
                };
                if (scores[i] > maxScore) {
                    maxScore = scores[i];
                }
            }
            return maxScore;
        }
    }

    static final class Native extends AshScoreCorrections {
        private static final SimdVecLibrary LIBRARY = SimdVecLibrary.instance().orElseThrow();
        private final SegmentBufferScratch scratch = new SegmentBufferScratch();
        private final int mode;
        private float[] cachedScores;
        private MemorySegment scoresSegment;

        Native(IndexInput input, VectorSimilarityFunction similarity, AshPreparedQuery query) {
            super(input, similarity, query);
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
                (long) count * bytesPerVector(similarity),
                scratch,
                corrections -> LIBRARY.ashApplyCorrectionsBulk(
                    corrections,
                    count,
                    mask,
                    mode,
                    query.scale(),
                    query.bias(),
                    queryDotCentroid,
                    queryCentroidSqDist,
                    centroidNormSq,
                    scoresSegment
                )
            );
        }
    }
}
