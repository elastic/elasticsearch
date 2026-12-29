/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopKnnCollector;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.PostingMetadata;
import org.elasticsearch.test.ESTestCase;

import java.util.Collections;

import static org.elasticsearch.simdvec.ES940OSQVectorsScorer.BULK_SIZE;

/** Checks that scalar and bulk collectors get the same document-score pairs across a slice boundary. */
public class IVFPostingCollectorTests extends ESTestCase {

    private static final int SIZE = BULK_SIZE + 3;

    public void testSlicedBlockAndTail() {
        checkCollectors(0, SIZE, null);
        checkCollectors(2, SIZE - 1, null);
        FixedBitSet accepted = new FixedBitSet(SIZE);
        checkCollectors(2, SIZE - 1, accepted);
        accepted.set(0); // Before the slice.
        accepted.set(3);
        accepted.set(BULK_SIZE - 1); // The sign bit of a full mask.
        accepted.set(BULK_SIZE);
        accepted.set(SIZE - 1); // At the exclusive end of the slice.
        checkCollectors(2, SIZE - 1, accepted);
        checkCollectors(BULK_SIZE, SIZE, accepted);
    }

    private static void checkCollectors(int start, int end, Bits accepted) {
        // A flushed slice has no doc IDs on disk. Use the ordinal as the score to detect any misaligned compaction.
        var visitor = new IVFVectorsReader.BulkPostingVisitor(null, accepted, BULK_SIZE) {
            @Override
            public int resetPostingsScorer(PostingMetadata metadata) {
                docBase = 0;
                return SIZE;
            }

            @Override
            public int visit(KnnCollector target) {
                var values = FloatVectorValues.fromFloats(Collections.nCopies(SIZE, new float[1]), 1);
                int visited = 0;
                for (int base = 0; base < SIZE; base += BULK_SIZE) {
                    int count = Math.min(BULK_SIZE, SIZE - base);
                    int mask = readSlicedDocsToScore(count, values, start, end);
                    if (mask != 0) {
                        int selected = Integer.bitCount(mask);
                        float max = Float.NEGATIVE_INFINITY;
                        for (int i = 0; i < count; i++) {
                            scores[i] = base + i;
                            if (docIdsScratch[i] != -1) {
                                max = Math.max(max, scores[i]);
                            }
                        }
                        collectBulk(target, count, mask, selected, max);
                        visited += selected;
                    }
                }
                return visited;
            }
        };
        KnnCollector bulk = new MaxScoreTopKnnCollector(SIZE, Integer.MAX_VALUE, null);
        for (KnnCollector collector : new KnnCollector[] { new TopKnnCollector(SIZE, Integer.MAX_VALUE), bulk }) {
            visitor.resetPostingsScorer(new PostingMetadata(0, 0, 0, 0));
            int count = visitor.visit(collector);
            ScoreDoc[] results = collector.topDocs().scoreDocs;
            assertEquals(count, results.length);
            int i = 0;
            for (int doc = end - 1; doc >= start; doc--) {
                if (accepted == null || accepted.get(doc)) {
                    assertEquals(doc, results[i].doc);
                    assertEquals(doc, results[i].score, 0f);
                    i++;
                }
            }
            assertEquals(i, count);
        }
    }
}
