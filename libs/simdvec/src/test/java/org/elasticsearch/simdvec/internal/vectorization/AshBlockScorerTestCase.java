/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.BaseVectorizationTests;
import org.elasticsearch.simdvec.BulkMask;
import org.elasticsearch.simdvec.ScoringQuery;
import org.elasticsearch.simdvec.SimdVecLibrary;
import org.elasticsearch.simdvec.VectorScorerFactory;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Checks that ASH block scorers match a scalar reference computed from the unpacked levels and consume exactly
 * one posting list at a time, even when a mask excludes some of the vectors.
 */
public abstract class AshBlockScorerTestCase extends BaseVectorizationTests {

    private final DirectoryType directoryType;
    private final Class<? extends AshBlockScorer> scalarClass;
    private final Class<? extends AshBlockScorer> nativeClass;

    protected AshBlockScorerTestCase(
        DirectoryType directoryType,
        Class<? extends AshBlockScorer> scalarClass,
        Class<? extends AshBlockScorer> nativeClass
    ) {
        this.directoryType = directoryType;
        this.scalarClass = scalarClass;
        this.nativeClass = nativeClass;
    }

    /** Packs one posting list in the layout the scorer expects. */
    protected abstract void writeVectors(IndexOutput out, byte[] levels, int nDims) throws IOException;

    /** Creates a scorer for the layout written by {@link #writeVectors}. */
    protected abstract AshBlockScorer newScorer(VectorScorerFactory factory, IndexInput input, int nDims) throws IOException;

    /** Interleaved codes must be read in the same blocks in which they were written. */
    protected abstract int blockSize(int remaining);

    /** Computes the raw score independently of the packing and scoring implementations. */
    protected abstract long referenceScore(byte[] levels, int offset, int nDims, byte[] query);

    /** Reuse each scorer across lists so that a shorter tail can expose stale data in a scratch buffer. */
    protected final void assertScorersMatchReference(int nDims, ScoringQuery query, byte[]... lists) throws IOException {
        try (Directory dir = newParametrizedDirectory(directoryType)) {
            long[] ends = new long[lists.length];
            try (IndexOutput out = dir.createOutput("codes.bin", IOContext.DEFAULT)) {
                for (int i = 0; i < lists.length; i++) {
                    writeVectors(out, lists[i], nDims);
                    ends[i] = out.getFilePointer();
                }
                CodecUtil.writeFooter(out);
            }
            try (IndexInput in = dir.openInput("codes.bin", IOContext.DEFAULT)) {
                for (boolean masked : new boolean[] { false, true }) {
                    IndexInput nativeInput = in.clone();
                    AshBlockScorer nativeScorer = newScorer(nativeProvider().getVectorScorerFactory(), nativeInput, nDims);
                    if (directoryType == DirectoryType.MMAP && SimdVecLibrary.instance().isPresent()) {
                        assertThat(nativeScorer, instanceOf(nativeClass));
                    }
                    IndexInput scalarInput = in.clone();
                    AshBlockScorer scalarScorer = newScorer(defaultProvider().getVectorScorerFactory(), scalarInput, nDims);
                    assertThat(scalarScorer, instanceOf(scalarClass));
                    for (int i = 0; i < lists.length; i++) {
                        assertScoresMatchReference(scalarScorer, query, lists[i], nDims, masked);
                        assertThat(scalarInput.getFilePointer(), equalTo(ends[i]));
                        assertScoresMatchReference(nativeScorer, query, lists[i], nDims, masked);
                        assertThat(nativeInput.getFilePointer(), equalTo(ends[i]));
                    }
                }
            }
        }
    }

    private void assertScoresMatchReference(AshBlockScorer scorer, ScoringQuery query, byte[] levels, int nDims, boolean masked)
        throws IOException {
        String name = scorer.getClass().getSimpleName();
        float[] scores = new float[Integer.SIZE];
        int numVectors = levels.length / nDims;
        for (int start = 0; start < numVectors;) {
            int count = blockSize(numVectors - start);
            int mask = BulkMask.all(count);
            if (masked == false) {
                scorer.scoreBulk(query, count, scores);
            } else {
                mask = VectorScorerTestUtils.generateFilteredMask(random(), count, randomIntBetween(0, count));
                scorer.scoreBulkMasked(query, mask, scores, count);
            }
            for (int i = 0; i < count; i++) {
                if (BulkMask.isSelected(mask, i)) {
                    long expected = referenceScore(levels, (start + i) * nDims, nDims, query.bytes());
                    assertEquals(name + " vector " + (start + i), expected, scores[i], 0.0d);
                }
            }
            start += count;
        }
    }
}
