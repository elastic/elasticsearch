/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import org.apache.lucene.store.IndexInput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.internal.HeapBufferScratch;

import java.io.IOException;

/**
 * Scores the rows of the {@link AshD4Q8} layout against an int8 query, returning the raw score
 * {@code sum_j q8[j] * level[j]} of each row. Lucene's {@code VectorUtil.int4DotProductSinglePacked} takes a 4-bit query
 * over whole arrays; this scorer takes an int8 query and scores rows of a bulk. This is the scalar implementation;
 * {@link NativeD4Q8PackedScorer} scores rows with native kernels.
 */
public final class D4Q8PackedScorer implements AshBlockScorer {

    private final IndexInput in;
    private final int paddedDims;
    private final int rowBytes;
    private final HeapBufferScratch heapScratch = new HeapBufferScratch();

    public D4Q8PackedScorer(IndexInput in, int nDims) {
        this.in = in;
        this.paddedDims = AshD4Q8.paddedDims(nDims);
        this.rowBytes = AshD4Q8.rowBytes(nDims);
    }

    private int dot(byte[] q, byte[] rows, int offset) {
        assert q.length == paddedDims : "query of " + q.length + " bytes for " + paddedDims + " dims";
        int sum = 0;
        // the high nibble of byte i is dimension i, the low nibble rowBytes + i
        for (int i = 0; i < rowBytes; i++) {
            int b = rows[offset + i] & 0xFF;
            sum += q[i] * (b >>> 4) + q[rowBytes + i] * (b & 0x0F);
        }
        return sum;
    }

    @Override
    public void scoreBulk(ScoringQuery query, int blockSize, float[] scores) throws IOException {
        scoreBulkMasked(query, BulkMask.all(blockSize), scores, blockSize);
    }

    @Override
    public void scoreBulkMasked(ScoringQuery query, int mask, float[] scores, int blockSize) throws IOException {
        assert BulkMask.validate(mask, blockSize);
        // reads the whole bulk: the input has to move past every row, and one read is cheaper than seeking around
        // unselected ones
        byte[] rows = heapScratch.apply(blockSize * rowBytes);
        in.readBytes(rows, 0, blockSize * rowBytes);
        for (int i = 0; i < blockSize; i++) {
            if (BulkMask.isSelected(mask, i)) {
                scores[i] = dot(query.bytes(), rows, i * rowBytes);
            }
        }
    }
}
