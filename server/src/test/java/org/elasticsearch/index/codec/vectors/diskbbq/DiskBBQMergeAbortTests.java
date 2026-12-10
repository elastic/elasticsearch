/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.hamcrest.Matchers.instanceOf;

/**
 * Verifies that a DiskBBQ merge checks for an abort while it works, the way an IndexWriter close or a stateless
 * primary relocation needs it to. The merge is reported as aborted once it has written a quarter of the raw vector
 * bytes to the directory. Lucene's own checks all run before that point, so only a check made by the writer can see
 * the abort: a writer that never checks completes the merge and the expected exception never comes. Where the abort
 * lands and what the writer cleans up are not asserted.
 */
public class DiskBBQMergeAbortTests extends ESTestCase {

    private static final String VECTOR_FIELD = "vector";
    private static final int NUM_DOCS = 3_000;
    private static final int NUM_SEGMENTS = 4;
    private static final int DIMS = 64;

    public void testMergeIsAbortedWhileRunning() throws IOException {
        try (MockDirectoryWrapper dir = newMockDirectory(); IndexWriter writer = newIndexWriter(dir)) {
            long abortAtSize = dir.sizeInBytes() + (long) NUM_DOCS * DIMS * Float.BYTES / 8;
            writer.getConfig()
                .setMergePolicy(new OneMergeWrappingMergePolicy(new TieredMergePolicy(), toWrap -> new MergePolicy.OneMerge(toWrap) {
                    @Override
                    public boolean isAborted() {
                        try {
                            if (dir.sizeInBytes() >= abortAtSize) {
                                setAborted();
                            }
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                        return super.isAborted();
                    }
                }));

            IOException e = expectThrows(IOException.class, "the merge never checked for an abort", () -> writer.forceMerge(1));
            assertThat("exception was not an aborted merge", e.getCause(), instanceOf(MergePolicy.MergeAbortedException.class));
        }
    }

    /**
     * Indexes {@link #NUM_DOCS} random vectors with ESNext DiskBBQ, cutting a segment every {@code NUM_DOCS / NUM_SEGMENTS}
     * documents, and commits.
     */
    private static IndexWriter newIndexWriter(Directory dir) throws IOException {
        IndexWriterConfig config = newIndexWriterConfig();
        config.setCodec(TestUtil.alwaysKnnVectorsFormat(new ESNextDiskBBQVectorsFormat(64, 4, null)));
        config.setMergeScheduler(new SerialMergeScheduler());
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        config.setMaxBufferedDocs(NUM_DOCS / NUM_SEGMENTS);
        config.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        IndexWriter writer = new IndexWriter(dir, config);
        for (int i = 0; i < NUM_DOCS; i++) {
            Document document = new Document();
            float[] vector = randomFloatVector(DIMS);
            document.add(new KnnFloatVectorField(VECTOR_FIELD, vector, VectorSimilarityFunction.EUCLIDEAN));
            writer.addDocument(document);
        }
        writer.commit();
        return writer;
    }

    /** A vector of {@code dims} random floats in {@code [-1, 1)}. */
    private static float[] randomFloatVector(int dims) {
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat() * 2f - 1f;
        }
        return vector;
    }
}
