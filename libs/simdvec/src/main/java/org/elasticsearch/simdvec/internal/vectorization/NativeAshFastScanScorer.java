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
import org.elasticsearch.lucene.store.IndexInputUtils;
import org.elasticsearch.lucene.store.SegmentBufferScratch;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.SimdVecLibrary;
import org.elasticsearch.simdvec.internal.HeapBufferScratch;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Scores blocks of codes in the {@link AshFastScan} layout with the native {@code vec_ash_fastscan_bulk} kernel, which gives
 * the same sums as {@link AshFastScanScorer}. The kernel always reads {@link AshFastScan#BLOCK_SIZE} bytes per pair of groups,
 * so a full block is scored in place, and the tail block of a posting list, which is stored with a pair stride of its own
 * size, is first spread to the full stride in a zeroed scratch segment.
 */
public final class NativeAshFastScanScorer implements AshBlockScorer {

    private static final SimdVecLibrary DISTANCE_FUNCS = SimdVecLibrary.instance().orElse(null);

    /** The score array is wrapped as a heap segment, which native calls only accept from JDK 22 onwards. */
    public static boolean supports(IndexInput in) {
        return DISTANCE_FUNCS != null && JdkFeatures.SUPPORTS_HEAP_SEGMENTS && IndexInputUtils.canUseSegmentSlices(in);
    }

    /** Returns a native scorer where possible, otherwise the scalar one. */
    public static AshBlockScorer create(IndexInput in, int nDims, int bitsPerDim) {
        return supports(in) ? new NativeAshFastScanScorer(in, nDims, bitsPerDim) : new AshFastScanScorer(in, nDims, bitsPerDim);
    }

    private final IndexInput in;
    private final int pairs;
    private final ScoringQuery.OffHeapCopy tablesCopy = new ScoringQuery.OffHeapCopy();
    private final SegmentBufferScratch scratch = new SegmentBufferScratch();
    private final SegmentBufferScratch tailScratch = new SegmentBufferScratch();
    private final HeapBufferScratch tailBytes = new HeapBufferScratch();
    private float[] cachedScoresArray;
    private MemorySegment cachedScoresSegment;

    private NativeAshFastScanScorer(IndexInput in, int nDims, int bitsPerDim) {
        this.in = in;
        this.pairs = AshFastScan.pairs(nDims, bitsPerDim);
    }

    private MemorySegment scoresSegment(float[] scores) {
        if (scores != cachedScoresArray) {
            cachedScoresArray = scores;
            cachedScoresSegment = MemorySegment.ofArray(scores);
        }
        return cachedScoresSegment;
    }

    @Override
    public void scoreBulk(ScoringQuery query, int blockSize, float[] scores) throws IOException {
        assert blockSize >= 1 && blockSize <= AshFastScan.BLOCK_SIZE : "block of " + blockSize + " vectors";
        assert query.bytes().length == pairs * AshFastScan.TABLE_BYTES_PER_PAIR;
        MemorySegment tables = tablesCopy.segmentFor(query);
        MemorySegment scoresSegment = scoresSegment(scores);
        if (blockSize == AshFastScan.BLOCK_SIZE) {
            IndexInputUtils.withVoidSlice(
                in,
                (long) blockSize * pairs,
                scratch,
                codes -> DISTANCE_FUNCS.ashFastScanBulk(codes, tables, pairs, blockSize, scoresSegment)
            );
            return;
        }
        byte[] packed = tailBytes.apply(blockSize * pairs);
        in.readBytes(packed, 0, blockSize * pairs);
        MemorySegment spread = tailScratch.apply(AshFastScan.BLOCK_SIZE * pairs);
        spread.fill((byte) 0);
        for (int p = 0; p < pairs; p++) {
            MemorySegment.copy(packed, p * blockSize, spread, ValueLayout.JAVA_BYTE, (long) p * AshFastScan.BLOCK_SIZE, blockSize);
        }
        DISTANCE_FUNCS.ashFastScanBulk(spread, tables, pairs, blockSize, scoresSegment);
    }

    @Override
    public void scoreBulkMasked(ScoringQuery query, int mask, float[] scores, int blockSize) throws IOException {
        assert BulkMask.validate(mask, blockSize);
        // the vectors of a block are interleaved, so the kernel scores the whole block
        scoreBulk(query, blockSize, scores);
    }
}
