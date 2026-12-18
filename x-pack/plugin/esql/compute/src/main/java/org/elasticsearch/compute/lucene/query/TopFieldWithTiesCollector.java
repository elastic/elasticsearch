/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafMetaData;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FieldValueHitQueue.Entry;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.LeafFieldComparator;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.PriorityQueue;
import org.elasticsearch.common.lucene.Lucene;

import java.io.IOException;
import java.util.Arrays;

/**
 * A top N collector, like Lucene's {@code TopFieldCollector}, that also keeps the documents that tie with the
 * N<sup>th</sup> one instead of an arbitrary subset of them.
 * <p>
 *     Lucene breaks ties between documents that compare equal on every sort key by doc id, so a plain top N cuts a group of
 *     tied documents at the limit. That is wrong when the caller goes on to order the collected documents by more sort keys,
 *     ones that Lucene can't evaluate: a document that the complete ordering ranks among the top N can be cut here and is
 *     lost for good. This collector returns a superset of the top N instead: the N best documents plus every document that
 *     is equal to the N<sup>th</sup> one on all the sort keys. Documents strictly better than the N<sup>th</sup> are never
 *     dropped. The caller is expected to run its own top N, on all its sort keys, over what it gets from here.
 * </p>
 * <p>
 *     The algorithm is the one of {@code TopFieldCollector} plus a buffer of the documents that tie with the bottom of the
 *     queue. Once the queue is full, a document is
 * </p>
 * <ul>
 *     <li>skipped if it is worse than the bottom,</li>
 *     <li>appended to the buffer if it is equal to the bottom, and</li>
 *     <li>swapped with the bottom if it is better. The evicted entry joins the buffer when it is still equal to the new
 *     bottom. Otherwise the buffer holds documents that are now strictly worse than the bottom, and it is cleared.</li>
 * </ul>
 * <p>
 *     <strong>Memory.</strong> A sort key with few distinct values can tie most of the index, so the buffer isn't meant to
 *     hold every tie until the end. The caller drains it with {@link #drainTies} whenever {@link #tieCount} gets large and
 *     sends those documents on. A drained document that a later, better, bottom would have cleared is only an extra row for
 *     the caller's top N to drop, so draining never changes the result. In the worst case every matching document is
 *     drained, which costs what running the whole top N outside of Lucene costs.
 * </p>
 * <p>
 *     <strong>Skipping.</strong> Only the first sort key lets its comparator skip documents, with
 *     {@link Pruning#GREATER_THAN}: it skips the documents strictly worse than the bottom and keeps the ones equal to it.
 *     Lucene uses the same mode for the first key of a sort on many keys, for the same reason, while
 *     {@link Pruning#GREATER_THAN_OR_EQUAL_TO}, which it uses for a sort on a single key, would drop the ties. When the sort
 *     is a prefix of the index sort of a segment, the segment is abandoned at the first document that is strictly worse
 *     than the bottom. That isn't done for segments with document blocks, where only the blocks are in sort order.
 * </p>
 * <p>
 *     <strong>What equal means.</strong> Two documents tie when the comparators of the sort find them equal on every key.
 *     The caller's top N is only exact if it never ties two documents that the comparators rank apart.
 * </p>
 * <p>
 *     The sort can't use the score or the doc id, which makes every document unique. Like Lucene's collectors this one is
 *     used by a single thread at a time.
 * </p>
 */
final class TopFieldWithTiesCollector extends TopDocsCollector<Entry> {
    private static final int[] NO_TIES = new int[0];

    private final Sort sort;
    private final TieQueue queue;
    private final FieldComparator<?>[] comparators;
    private final int[] reverseMul;
    private final int numHits;

    /**
     * The global doc ids of the documents that are equal to the bottom of the queue and aren't in it.
     */
    private int[] ties = NO_TIES;
    private int tieCount;

    private boolean queueFull;
    private boolean hitsThresholdReached;
    /**
     * The comparator slot that no entry of the queue uses. A better document is copied into it, and the slot of the entry
     * it replaces becomes the spare one.
     */
    private int spareSlot;
    private boolean topDocsReturned;

    /**
     * @param sort    the sort to collect by. Documents that are equal on all of its keys tie.
     * @param numHits the number of documents to collect, before the ones that tie with the last one
     */
    TopFieldWithTiesCollector(Sort sort, int numHits) {
        this(sort, new TieQueue(validate(sort, numHits).getSort(), numHits), numHits);
    }

    private TopFieldWithTiesCollector(Sort sort, TieQueue queue, int numHits) {
        super(queue);
        this.sort = sort;
        this.queue = queue;
        this.comparators = queue.comparators;
        this.reverseMul = queue.reverseMul;
        this.numHits = numHits;
        this.spareSlot = numHits;
    }

    private static Sort validate(Sort sort, int numHits) {
        if (numHits < 1 || numHits >= ArrayUtil.MAX_ARRAY_LENGTH) {
            throw new IllegalArgumentException("numHits must be between 1 and " + ArrayUtil.MAX_ARRAY_LENGTH + " but was " + numHits);
        }
        SortField[] fields = sort.getSort();
        if (fields.length == 0) {
            throw new IllegalArgumentException("sort must contain at least one field");
        }
        for (SortField field : fields) {
            if (field.getType() == SortField.Type.SCORE || field.getType() == SortField.Type.DOC) {
                throw new IllegalArgumentException("sorting by " + field.getType() + " is not supported");
            }
        }
        if (sort.needsScores()) {
            throw new IllegalArgumentException("sorts that need scores are not supported");
        }
        return sort;
    }

    @Override
    public ScoreMode scoreMode() {
        // The one of TopFieldCollector when the total hits aren't counted and the sort doesn't need scores
        return ScoreMode.TOP_DOCS;
    }

    /**
     * The number of buffered documents that tie with the bottom of the queue. It is {@code 0} until the queue is full.
     */
    int tieCount() {
        return tieCount;
    }

    /**
     * Removes up to {@code max} of the buffered ties and returns their global doc ids, in no particular order.
     */
    int[] drainTies(int max) {
        return drainTies(max, 0, Integer.MAX_VALUE);
    }

    /**
     * The global doc id of the tie that {@link #drainTies} removes first. Only valid when {@link #tieCount} isn't {@code 0}.
     */
    int lastTie() {
        return ties[tieCount - 1];
    }

    /**
     * Removes the most recently buffered ties, stopping after {@code max} of them or at the first whose global doc id is
     * outside of {@code [minDoc, maxDoc)}. Asking for the doc ids of one segment gives the caller documents that it can
     * load the fields of as cheaply as the ones a scan of that segment produces: ties are buffered in the order they are
     * collected, which is the order of their doc ids inside of a segment.
     */
    int[] drainTies(int max, int minDoc, int maxDoc) {
        int lowest = Math.max(0, tieCount - max);
        int from = tieCount;
        while (from > lowest && ties[from - 1] >= minDoc && ties[from - 1] < maxDoc) {
            from--;
        }
        int[] drained = Arrays.copyOfRange(ties, from, tieCount);
        tieCount = from;
        return drained;
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
        LeafMetaData metaData = context.reader().getMetaData();
        Sort indexSort = metaData.sort();
        // With document blocks only the blocks are sorted, by the value of their parent, so a document that comes after
        // one that is worse than the bottom can still be better
        boolean terminateEarly = indexSort != null && metaData.hasBlocks() == false && Lucene.canEarlyTerminate(sort, indexSort);
        if (terminateEarly) {
            // Ending the segment early does what the competitive iterator would do. The comparator is shared by the
            // segments and can't skip again, which only costs the later segments that can't end early their iterator.
            comparators[0].disableSkipping();
        }
        return new TiesLeafCollector(context, terminateEarly);
    }

    private final class TiesLeafCollector implements LeafCollector {
        private final int docBase;
        private final LeafFieldComparator[] leafComparators;
        private final boolean terminateEarly;
        /**
         * The queue was full when the segment started, so its comparators still need the bottom. They get it once they
         * have the scorer, which the comparators of Elasticsearch use to decide how to skip, or before the first document
         * is compared if there is no scorer.
         */
        private boolean bottomPending;

        TiesLeafCollector(LeafReaderContext context, boolean terminateEarly) throws IOException {
            this.docBase = context.docBase;
            this.leafComparators = new LeafFieldComparator[comparators.length];
            for (int i = 0; i < leafComparators.length; i++) {
                leafComparators[i] = comparators[i].getLeafComparator(context);
            }
            this.terminateEarly = terminateEarly;
            this.bottomPending = queueFull;
        }

        @Override
        public void setScorer(Scorable scorer) throws IOException {
            for (LeafFieldComparator comparator : leafComparators) {
                comparator.setScorer(scorer);
            }
            if (bottomPending) {
                initBottom();
            }
        }

        private void initBottom() throws IOException {
            bottomPending = false;
            setBottom(queue.top().slot);
        }

        @Override
        public DocIdSetIterator competitiveIterator() throws IOException {
            return leafComparators[0].competitiveIterator();
        }

        @Override
        public void collect(int doc) throws IOException {
            countHit();
            if (queueFull == false) {
                addToQueue(doc);
                return;
            }
            if (bottomPending) {
                initBottom();
            }
            int cmp = compareBottom(doc);
            if (cmp > 0) {
                replaceBottom(doc);
            } else if (cmp == 0) {
                addTie(docBase + doc);
            } else if (terminateEarly) {
                // The documents come in sort order, so the next ones are strictly worse than the bottom too
                totalHitsRelation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
                throw new CollectionTerminatedException();
            }
        }

        private void countHit() throws IOException {
            totalHits++;
            if (hitsThresholdReached == false && totalHits > numHits) {
                // Lets the comparators start skipping documents, like TopFieldCollector does
                hitsThresholdReached = true;
                totalHitsRelation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
                for (LeafFieldComparator comparator : leafComparators) {
                    comparator.setHitsThresholdReached();
                }
            }
        }

        /**
         * @return a positive number if the document is better than the bottom of the queue, zero if it is equal to it on
         *         all the sort keys, and a negative number if it is worse
         */
        private int compareBottom(int doc) throws IOException {
            for (int i = 0; i < leafComparators.length; i++) {
                int cmp = reverseMul[i] * leafComparators[i].compareBottom(doc);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        }

        private void setBottom(int slot) throws IOException {
            for (LeafFieldComparator comparator : leafComparators) {
                comparator.setBottom(slot);
            }
        }

        private void copy(int slot, int doc) throws IOException {
            for (LeafFieldComparator comparator : leafComparators) {
                comparator.copy(slot, doc);
            }
        }

        private void addToQueue(int doc) throws IOException {
            int slot = queue.size();
            copy(slot, doc);
            Entry bottom = queue.add(new Entry(slot, docBase + doc));
            if (slot == numHits - 1) {
                queueFull = true;
                setBottom(bottom.slot);
            }
        }

        /**
         * Swaps a document that is better than the bottom with the bottom, and keeps the buffer of ties in line with the
         * new bottom.
         */
        private void replaceBottom(int doc) throws IOException {
            Entry bottom = queue.top();
            int evictedSlot = bottom.slot;
            int evictedDoc = bottom.doc;
            // The values of the evicted entry stay in its slot, so they can still be compared with the new bottom
            copy(spareSlot, doc);
            bottom.slot = spareSlot;
            bottom.doc = docBase + doc;
            int newBottomSlot = queue.updateTop().slot;
            setBottom(newBottomSlot);
            if (queue.compareSlots(evictedSlot, newBottomSlot) == 0) {
                // The evicted entry is still equal to the bottom: the group of ties goes on, with it
                addTie(evictedDoc);
            } else {
                // The buffered ties are strictly worse than the new bottom
                tieCount = 0;
            }
            spareSlot = evictedSlot;
        }
    }

    private void addTie(int globalDoc) {
        if (tieCount == ties.length) {
            ties = ArrayUtil.grow(ties, tieCount + 1);
        }
        ties[tieCount++] = globalDoc;
    }

    /**
     * Returns the top documents, in order, followed by the buffered documents that tie with the last of them, in no
     * particular order. Like Lucene's collectors it empties the queue, so it can be called once.
     */
    @Override
    public TopFieldDocs topDocs() {
        if (topDocsReturned) {
            throw new IllegalStateException("topDocs() can be called once, it empties the queue");
        }
        topDocsReturned = true;
        int queueSize = queue.size();
        ScoreDoc[] results = new ScoreDoc[queueSize + tieCount];
        for (int i = queueSize - 1; i >= 0; i--) {
            Entry entry = queue.pop();
            Object[] fields = new Object[comparators.length];
            for (int f = 0; f < fields.length; f++) {
                fields[f] = comparators[f].value(entry.slot);
            }
            results[i] = new FieldDoc(entry.doc, Float.NaN, fields);
        }
        if (tieCount > 0) {
            // Every tie is equal to the bottom of the queue, the last of the top documents
            Object[] bottomFields = ((FieldDoc) results[queueSize - 1]).fields;
            for (int i = 0; i < tieCount; i++) {
                results[queueSize + i] = new FieldDoc(ties[i], Float.NaN, bottomFields);
            }
        }
        tieCount = 0;
        ties = NO_TIES;
        return new TopFieldDocs(new TotalHits(totalHits, totalHitsRelation), results, sort.getSort());
    }

    @Override
    public TopDocs topDocs(int start, int howMany) {
        throw new UnsupportedOperationException("use topDocs(), the ties can't be paged");
    }

    @Override
    public TopDocs topDocs(int howMany) {
        throw new UnsupportedOperationException("use topDocs(), the ties can't be paged");
    }

    /**
     * Like Lucene's {@code FieldValueHitQueue}, whose comparators can't be configured: the first one may skip the
     * documents that are strictly worse than the bottom and the others never skip.
     */
    private static final class TieQueue extends PriorityQueue<Entry> {
        private final FieldComparator<?>[] comparators;
        private final int[] reverseMul;

        TieQueue(SortField[] fields, int size) {
            super(size);
            comparators = new FieldComparator<?>[fields.length];
            reverseMul = new int[fields.length];
            for (int i = 0; i < fields.length; i++) {
                reverseMul[i] = fields[i].getReverse() ? -1 : 1;
                // One more slot than the entries of the queue, for the spare one
                comparators[i] = fields[i].getComparator(size + 1, i == 0 ? Pruning.GREATER_THAN : Pruning.NONE);
            }
        }

        /**
         * @return {@code 0} if the values that the two slots hold are equal on all the sort keys
         */
        int compareSlots(int slotA, int slotB) {
            for (FieldComparator<?> comparator : comparators) {
                int cmp = comparator.compare(slotA, slotB);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        }

        @Override
        protected boolean lessThan(Entry hitA, Entry hitB) {
            assert hitA != hitB;
            assert hitA.slot != hitB.slot;
            for (int i = 0; i < comparators.length; i++) {
                int cmp = reverseMul[i] * comparators[i].compare(hitA.slot, hitB.slot);
                if (cmp != 0) {
                    return cmp > 0;
                }
            }
            // Same order as Lucene: of two equal entries the one with the larger doc id is the first to leave
            return hitA.doc > hitB.doc;
        }
    }
}
