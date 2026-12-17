/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.IntroSorter;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;

/**
 * Collects every document that matches a narrow {@code _seq_no} window into primitive arrays,
 * instead of keeping a top-N priority queue. Matching doc ids are pulled from the query in bulk
 * and their sequence numbers are read with
 * {@link NumericDocValues#longValues(int, int[], long[], long)}.
 * Sorting by sequence number happens once, when a batch is complete.
 */
final class SeqNoBatchCollector implements Collector {

    private static final int CHUNK_SIZE = 512;
    private static final int[] NO_DOCS = new int[0];
    private static final long[] NO_SEQ_NOS = new long[0];

    private int[] docs = NO_DOCS;
    private long[] seqNos = NO_SEQ_NOS;
    private int size;

    /**
     * A {@link CollectorManager} that returns the matches as one {@link SeqNoBatch}, sorted by
     * sequence number and then by doc id.
     */
    static CollectorManager<SeqNoBatchCollector, SeqNoBatch> manager() {
        return new CollectorManager<>() {
            @Override
            public SeqNoBatchCollector newCollector() {
                return new SeqNoBatchCollector();
            }

            @Override
            public SeqNoBatch reduce(Collection<SeqNoBatchCollector> collectors) {
                int total = 0;
                for (SeqNoBatchCollector collector : collectors) {
                    total += collector.size;
                }
                int[] mergedDocs = new int[total];
                long[] mergedSeqNos = new long[total];
                int offset = 0;
                for (SeqNoBatchCollector collector : collectors) {
                    System.arraycopy(collector.docs, 0, mergedDocs, offset, collector.size);
                    System.arraycopy(collector.seqNos, 0, mergedSeqNos, offset, collector.size);
                    offset += collector.size;
                }
                SeqNoBatch batch = new SeqNoBatch(mergedDocs, mergedSeqNos, total);
                batch.sortBySeqNo();
                return batch;
            }
        };
    }

    @Override
    public ScoreMode scoreMode() {
        return ScoreMode.COMPLETE_NO_SCORES;
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
        NumericDocValues seqNoValues = context.reader().getNumericDocValues(SeqNoFieldMapper.NAME);
        if (seqNoValues == null) {
            return new LeafCollector() {
                @Override
                public void setScorer(Scorable scorer) {}

                @Override
                public void collect(int doc) {
                    throw new IllegalStateException("document [" + doc + "] matched but has no [" + SeqNoFieldMapper.NAME + "] values");
                }
            };
        }
        return new LeafCollector() {
            private final int[] chunk = new int[CHUNK_SIZE];

            @Override
            public void setScorer(Scorable scorer) {}

            @Override
            public void collect(int doc) throws IOException {
                chunk[0] = doc;
                append(context.docBase, seqNoValues, chunk, 1);
            }

            @Override
            public void collect(DocIdStream stream) throws IOException {
                int count;
                while ((count = stream.intoArray(chunk)) > 0) {
                    append(context.docBase, seqNoValues, chunk, count);
                }
            }
        };
    }

    private void append(int docBase, NumericDocValues seqNoValues, int[] segmentDocs, int count) throws IOException {
        ensureCapacity(count);
        seqNoValues.longValues(count, segmentDocs, 0, seqNos, size, -1L);
        for (int i = 0; i < count; i++) {
            docs[size + i] = docBase + segmentDocs[i];
        }
        size += count;
    }

    private void ensureCapacity(int extra) {
        int required = size + extra;
        // grow oversizes by element width, so the two arrays can end up with different lengths
        docs = ArrayUtil.grow(docs, required);
        seqNos = ArrayUtil.grow(seqNos, required);
    }

    /**
     * The documents matched by one window, held in parallel primitive arrays.
     * Documents are ordered by sequence number and then by doc id, which keeps the first copy of a
     * duplicated sequence number first.
     */
    static final class SeqNoBatch {
        static final SeqNoBatch EMPTY = new SeqNoBatch(NO_DOCS, NO_SEQ_NOS, 0);

        private final int[] docs;
        private final long[] seqNos;
        private final int offset;
        private final int size;

        SeqNoBatch(int[] docs, long[] seqNos, int size) {
            this(docs, seqNos, 0, size);
        }

        private SeqNoBatch(int[] docs, long[] seqNos, int offset, int size) {
            this.docs = docs;
            this.seqNos = seqNos;
            this.offset = offset;
            this.size = size;
        }

        /**
         * @return a view of {@code length} entries starting at {@code from}, sharing the arrays of
         *         this batch
         */
        SeqNoBatch slice(int from, int length) {
            assert from >= 0 && length >= 0 && from + length <= size;
            return new SeqNoBatch(docs, seqNos, offset + from, length);
        }

        int size() {
            return size;
        }

        int doc(int index) {
            return docs[offset + index];
        }

        long seqNo(int index) {
            return seqNos[offset + index];
        }

        /**
         * @return the positions {@code 0..size} ordered by doc id, so that readers can visit each
         *         segment once and in order
         */
        int[] positionsInDocOrder() {
            long[] keys = new long[size];
            for (int i = 0; i < size; i++) {
                keys[i] = ((long) docs[offset + i] << 32) | i;
            }
            Arrays.sort(keys);
            int[] positions = new int[size];
            for (int i = 0; i < size; i++) {
                positions[i] = (int) keys[i];
            }
            return positions;
        }

        boolean hasConsecutiveDocs() {
            for (int i = 0; i < size - 1; i++) {
                if (docs[offset + i] + 1 != docs[offset + i + 1]) {
                    return false;
                }
            }
            return true;
        }

        void sortBySeqNo() {
            new IntroSorter() {
                private long pivotSeqNo;
                private int pivotDoc;

                @Override
                protected void swap(int i, int j) {
                    int tmpDoc = docs[i];
                    docs[i] = docs[j];
                    docs[j] = tmpDoc;
                    long tmpSeqNo = seqNos[i];
                    seqNos[i] = seqNos[j];
                    seqNos[j] = tmpSeqNo;
                }

                @Override
                protected void setPivot(int i) {
                    pivotSeqNo = seqNos[i];
                    pivotDoc = docs[i];
                }

                @Override
                protected int comparePivot(int j) {
                    int cmp = Long.compare(pivotSeqNo, seqNos[j]);
                    return cmp != 0 ? cmp : Integer.compare(pivotDoc, docs[j]);
                }
            }.sort(0, size);
        }
    }
}
