/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import java.io.IOException;

/**
 * Scores blocks of ASH document codes, read from an {@link org.apache.lucene.store.IndexInput}, against the query of an
 * {@link AshPreparedQuery}. Scores are the raw integers its {@link AshPreparedQuery#dotProduct} maps to approximate dot
 * products; the caller applies the per-vector corrections. Codes are only scored a block at a time, as the vectors of a
 * block can be interleaved.
 */
public interface AshBlockScorer {

    /**
     * Scores the next {@code blockSize} vectors into {@code scores[0..blockSize)}, advancing the input past their codes.
     */
    void scoreBulk(ScoringQuery query, int blockSize, float[] scores) throws IOException;

    /**
     * Scores the next {@code blockSize} vectors whose bit is set in {@code mask} (see {@link BulkMask}) into the corresponding
     * entries of {@code scores[0..blockSize)}, advancing the input past all of them so a block can be consumed whole even
     * when most of it is filtered out. The entries of the vectors that are not selected are unspecified: a layout that
     * interleaves the vectors of a block may score them too. By default the whole block is scored.
     */
    default void scoreBulkMasked(ScoringQuery query, int mask, float[] scores, int blockSize) throws IOException {
        assert BulkMask.validate(mask, blockSize);
        scoreBulk(query, blockSize, scores);
    }
}
