/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.foreign.testing.GuardPageAllocator;
import org.elasticsearch.lucene.store.IndexInputUtils;

import java.io.IOException;
import java.nio.ByteBuffer;

public class AshScoreCorrectionsTests extends BaseVectorizationTests {

    private record Document(float scale, float offset, int sum, float centroidDot, float distance) {
        void write(ByteBuffer buffer, int i, int count) {
            buffer.putFloat(i * Float.BYTES, scale);
            buffer.putFloat((count + i) * Float.BYTES, offset);
            buffer.putInt((2 * count + i) * Integer.BYTES, sum);
            buffer.putFloat((3 * count + i) * Float.BYTES, centroidDot);
            buffer.putFloat((4 * count + i) * Float.BYTES, distance);
        }

        float score(VectorSimilarityFunction similarity, float centered, float queryDot, float queryDist, float norm) {
            float dot = Math.fma(centered, scale, queryDot + offset);
            return switch (similarity) {
                case COSINE, DOT_PRODUCT -> VectorUtil.normalizeToUnitInterval(dot);
                case MAXIMUM_INNER_PRODUCT -> VectorUtil.scaleMaxInnerProductScore(dot);
                case EUCLIDEAN -> {
                    float dist = queryDist + distance - 2 * (dot - centroidDot - queryDot + norm);
                    yield 1 / (1 + Math.max(0, dist));
                }
            };
        }
    }

    public void testCorrections() throws IOException {
        for (DirectoryType type : DirectoryType.values()) {
            try (Directory directory = newParametrizedDirectory(type)) {
                checkCorrections(directory);
            }
        }
    }

    public void testCorrectionsAcrossChunks() throws IOException {
        try (Directory directory = new MMapDirectory(createTempDir(), 128)) {
            checkCorrections(directory);
        }
    }

    private void checkCorrections(Directory directory) throws IOException {
        Document[] docs = new Document[32];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = new Document(randomFloat(), randomFloat() - 0.5f, randomIntBetween(0, 8192), randomFloat() - 0.5f, randomFloat());
        }
        try (IndexOutput out = directory.createOutput("blocks", IOContext.DEFAULT)) {
            out.writeByte((byte) 0); // The packed codes need not end on a float boundary.
            for (int count = 1; count <= docs.length; count++) {
                ByteBuffer buffer = ByteBuffer.allocate(count * AshScoreCorrections.BYTES_PER_VECTOR);
                for (int i = 0; i < count; i++) {
                    docs[i].write(buffer, i, count);
                }
                out.writeBytes(buffer.array(), buffer.capacity());
            }
            CodecUtil.writeFooter(out);
        }
        try (IndexInput in = directory.openInput("blocks", IOContext.DEFAULT)) {
            for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values()) {
                checkBlocks(in, docs, similarity, true);
                checkBlocks(in, docs, similarity, false);
            }
        }
    }

    private void checkBlocks(IndexInput in, Document[] docs, VectorSimilarityFunction similarity, boolean quantized) throws IOException {
        float invScale = quantized ? 0.03125f : 1;
        float offset = quantized ? 0.0013f : 0;
        float constant = quantized ? 5.2f : 0;
        var corrections = AshScoreCorrections.create(in, similarity, invScale, offset, constant);
        boolean useNative = ESVectorizationProvider.getInstance().getVectorScorerFactory().usesNative();
        assertEquals(useNative && IndexInputUtils.canUseSegmentSlices(in), corrections instanceof AshScoreCorrections.Native);
        in.seek(1);
        float[] raw = new float[docs.length];
        float[] scores = new float[docs.length];
        for (int count = 1; count <= docs.length; count++) {
            long start = in.getFilePointer();
            float queryDot = randomFloat() - 0.5f;
            float queryDist = randomFloat();
            float norm = randomFloat();
            for (int i = 0; i < count; i++) {
                raw[i] = quantized ? randomIntBetween(0, 4096) : randomFloat() * 16 - 8;
            }
            int all = BulkMask.all(count);
            for (int mask : new int[] { all, 0, 1 << (count - 1), randomInt() & all }) {
                float[] expected = raw.clone();
                float max = Float.NEGATIVE_INFINITY;
                for (int i = 0; i < count; i++) {
                    if (BulkMask.isSelected(mask, i)) {
                        float value = quantized ? Math.fma(invScale, raw[i], Math.fma(offset, docs[i].sum, -constant)) : raw[i];
                        expected[i] = docs[i].score(similarity, value, queryDot, queryDist, norm);
                        max = Math.max(max, expected[i]);
                    }
                }
                in.seek(start);
                System.arraycopy(raw, 0, scores, 0, raw.length);
                assertEquals(max, corrections.apply(scores, count, mask, queryDot, queryDist, norm), 0f);
                assertArrayEquals(expected, scores, 0f);
                assertEquals(start + count * AshScoreCorrections.BYTES_PER_VECTOR, in.getFilePointer());
            }
        }
    }

    /** A mask with bits beyond the tail must never cause native reads or writes beyond either segment. */
    public void testNativeBlockBounds() {
        assumeTrue("requires native scoring", ESVectorizationProvider.getInstance().getVectorScorerFactory().usesNative());
        assumeTrue("requires guard pages", GuardPageAllocator.isSupported());
        var library = SimdVecLibrary.instance().orElseThrow();
        try (var arena = GuardPageAllocator.ofConfined()) {
            for (int count = 1; count <= 32; count++) {
                var columns = arena.allocateAtPageEnd((long) count * AshScoreCorrections.BYTES_PER_VECTOR).fill((byte) 0);
                var scores = arena.allocateAtPageEnd((long) count * Float.BYTES).fill((byte) 0);
                // Euclidean scoring reads through the last column. Zero squared distance gives a score of one.
                int mode = AshScoreCorrections.Native.mode(VectorSimilarityFunction.EUCLIDEAN);
                assertEquals(1f, library.ashApplyCorrectionsBulk(columns, count, -1, mode, 1, 0, 0, 0, 0, 0, scores), 0f);
            }
        }
    }
}
