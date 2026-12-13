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
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.SimdVecLibrary;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Scores rows in the {@link AshD4Q8} layout with the native {@code vec_dotd4q8_packed} kernels, which give the same raw
 * scores as {@link D4Q8PackedScorer}. It is not a {@link NativeMemorySegmentScorer}: that sealed hierarchy carries OSQ's
 * bit scales and corrections, while ASH scorers are {@link AshBlockScorer}s.
 */
public final class NativeD4Q8PackedScorer implements AshBlockScorer {

    private static final SimdVecLibrary DISTANCE_FUNCS = SimdVecLibrary.instance().orElse(null);

    /** Whether the native library is available and the rows can be read from {@code in} as memory segments. */
    public static boolean supports(IndexInput in) {
        return DISTANCE_FUNCS != null && IndexInputUtils.canUseSegmentSlices(in);
    }

    /** Returns a native scorer where possible, otherwise the scalar one. */
    public static AshBlockScorer create(IndexInput in, int nDims) {
        return supports(in) ? new NativeD4Q8PackedScorer(in, nDims) : new D4Q8PackedScorer(in, nDims);
    }

    private final IndexInput in;
    private final int rowBytes;
    private final ScoringQuery.OffHeapCopy queryCopy = new ScoringQuery.OffHeapCopy();
    private final SegmentBufferScratch scratch = new SegmentBufferScratch();
    private final SegmentBufferScratch scoresScratch = new SegmentBufferScratch();

    private NativeD4Q8PackedScorer(IndexInput in, int nDims) {
        this.in = in;
        this.rowBytes = AshD4Q8.rowBytes(nDims);
    }

    @Override
    public void scoreBulk(ScoringQuery query, int blockSize, float[] scores) throws IOException {
        score(query, blockSize, scores, (rows, q, out) -> DISTANCE_FUNCS.dotProductD4Q8PackedBulk(rows, q, rowBytes, blockSize, out));
    }

    @Override
    public void scoreBulkMasked(ScoringQuery query, int mask, float[] scores, int blockSize) throws IOException {
        score(
            query,
            blockSize,
            scores,
            (rows, q, out) -> DISTANCE_FUNCS.dotProductD4Q8PackedBulkMasked(rows, q, rowBytes, rowBytes, mask, blockSize, out)
        );
    }

    /** A native kernel call, scoring the bulk's {@code rows} against {@code query} into {@code scores}. */
    private interface Kernel {
        void score(MemorySegment rows, MemorySegment query, MemorySegment scores);
    }

    private void score(ScoringQuery query, int blockSize, float[] scores, Kernel kernel) throws IOException {
        assert blockSize >= 1 && blockSize <= Integer.SIZE : "bulk of " + blockSize + " vectors";
        assert query.bytes().length == 2 * rowBytes : "query of " + query.bytes().length + " bytes for rows of " + rowBytes;
        MemorySegment q = queryCopy.segmentFor(query);
        MemorySegment out = scoresScratch.apply(blockSize * Float.BYTES);
        IndexInputUtils.withVoidSlice(in, (long) blockSize * rowBytes, scratch, rows -> kernel.score(rows, q, out));
        MemorySegment.copy(out, ValueLayout.JAVA_FLOAT, 0L, scores, 0, blockSize);
    }
}
