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
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.internal.HeapBufferScratch;

import java.io.IOException;

/**
 * Scores blocks of ASH document codes in the {@link AshFastScan} layout against a query's lookup tables, returning the raw
 * integer sum of the looked-up entries per document. This is the scalar implementation; {@link NativeAshFastScanScorer}
 * scores blocks with native kernels.
 * <p>
 * The layout interleaves the vectors of a block, so masked scoring scores the whole block. A block is stored with a stride
 * of its own size, so {@code blockSize} must be the count the block was packed with.
 */
public final class AshFastScanScorer implements AshBlockScorer {

    private final IndexInput in;
    private final int pairs;
    private final HeapBufferScratch heapScratch = new HeapBufferScratch();

    public AshFastScanScorer(IndexInput in, int nDims, int bitsPerDim) {
        this.in = in;
        this.pairs = AshFastScan.pairs(nDims, bitsPerDim);
    }

    @Override
    public void scoreBulk(ScoringQuery query, int blockSize, float[] scores) throws IOException {
        assert blockSize >= 1 && blockSize <= AshFastScan.BLOCK_SIZE : "block of " + blockSize + " vectors";
        byte[] tables = query.bytes();
        assert tables.length == pairs * AshFastScan.TABLE_BYTES_PER_PAIR : "tables " + tables.length + " for " + pairs + " pairs";
        byte[] codes = heapScratch.apply(blockSize * pairs);
        in.readBytes(codes, 0, blockSize * pairs);
        for (int i = 0; i < blockSize; i++) {
            int sum = 0;
            // vector i's byte of pair p is at p * blockSize + i; each of its nibbles looks up its group's table
            for (int p = 0; p < pairs; p++) {
                int b = codes[p * blockSize + i] & 0xFF;
                int lo = b & (AshFastScan.TABLE_ENTRIES - 1);
                int hi = b >>> AshFastScan.GROUP_BITS;
                int t = p * AshFastScan.TABLE_BYTES_PER_PAIR;
                sum += tables[t + lo] + tables[t + AshFastScan.TABLE_ENTRIES + hi];
            }
            scores[i] = sum;
        }
    }

    @Override
    public void scoreBulkMasked(ScoringQuery query, int mask, float[] scores, int blockSize) throws IOException {
        assert BulkMask.validate(mask, blockSize);
        scoreBulk(query, blockSize, scores);
    }
}
