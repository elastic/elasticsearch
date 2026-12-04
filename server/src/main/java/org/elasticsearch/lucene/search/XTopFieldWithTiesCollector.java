/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search;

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
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.Releasable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * A top-N collector, like Lucene's {@code TopFieldCollector}, that keeps <em>all</em> the documents that tie with the
 * N<sup>th</sup> document instead of an arbitrary subset of them.
 *
 * <p>Lucene breaks ties between documents that compare equal on every sort key by doc id, so a plain top-N cuts a group of
 * tied documents at the limit and which members survive is arbitrary. That is fine when the sort is the complete ordering
 * the caller wants, but it is wrong when the caller applies further sort keys, that Lucene cannot evaluate, to the
 * collected documents: a document that the complete ordering would rank among the top N can be cut here and is lost for
 * good. With this collector the result is a superset of the true top N: the N best documents plus every other document
 * that is equal to the N<sup>th</sup> one on all the sort keys. Documents strictly better than the N<sup>th</sup> are
 * never dropped and documents strictly worse than it are never returned.
 *
 * <p>The algorithm is the one of {@code TopFieldCollector} plus a list of the documents that tie with the current bottom
 * of the queue. The invariant is that every document in the tie list has the same sort values as the bottom of the queue.
 * Once the queue is full, a document is
 * <ul>
 *     <li>skipped if it is worse than the bottom,</li>
 *     <li>appended to the tie list if it is equal to the bottom, and</li>
 *     <li>swapped with the bottom if it is better. The evicted entry joins the tie list when it is still equal to the new
 *     bottom, otherwise the tie list holds values that are now strictly worse than the bottom and is cleared.</li>
 * </ul>
 * A spare comparator slot is rotated so that the values of the evicted entry are still available to compare with the new
 * bottom, whatever segment the evicted document came from.
 *
 * <p>Only the first sort key may let the comparators skip documents, with {@link Pruning#GREATER_THAN}: it skips documents
 * strictly worse than the bottom and keeps the ones that are equal to it, which is what ties need. Lucene's own queue uses
 * the same mode for the first key of a multi-key sort, for the same reason. {@link Pruning#GREATER_THAN_OR_EQUAL_TO}, that
 * Lucene uses for a sort with a single key, would drop ties.
 *
 * <p>When the sort is a prefix of the index sort of a segment, the documents of the segment arrive in sort order and the
 * collection of the segment is terminated at the first document that is strictly worse than the bottom, with a
 * {@link CollectionTerminatedException} as {@code TopFieldCollector} does. Documents that tie are still collected. It is
 * decided for each segment, and it is not done for the segments that have document blocks: only the blocks are sorted
 * there, by the value of their parent, so a child, that has no value or an unrelated one, can come before a better
 * document (<a href="https://github.com/apache/lucene/issues/16887">apache/lucene#16887</a>). The first segment that is
 * terminated early also turns off the skipping of the first comparator for the rest of the collection, as a comparator
 * can't turn it on again, so a later segment that is not terminated early (it has document blocks, or another index sort)
 * is collected without competitive iterators. This costs speed only, never results.
 *
 * <p>The sort must not rely on the scores and must not contain {@link SortField#FIELD_DOC}, that makes every document
 * unique, and paging with {@code searchAfter} is not supported.
 *
 * <p>The tie list can grow up to the number of matching documents, for instance when the sort key has very few distinct
 * values. It is accounted on the {@link CircuitBreaker} passed to the constructor, which is what bounds it. The caller
 * must {@link #close()} the collector to release what was accounted.
 *
 * <p>The collector is not thread-safe. Like Lucene's collectors it can be used by a single thread at a time, and
 * {@link #getLeafCollector} can be called again for a segment that is already being collected, for instance when the
 * thread that collects it changes.
 *
 * <p>{@link #topDocs()} returns the entries of the queue, that are sorted, followed by the documents that tie with the last
 * of them, in no particular order. It can be called once, and throws an {@link IllegalStateException} the second time.
 *
 * <p><b>What equal means.</b> Two documents tie when the comparators of the sort consider them equal on all the keys. A
 * caller that applies further sort keys to the result is only correct if the comparators don't rank apart documents that
 * the caller considers equal on these keys: such a document that the comparators rank after the N<sup>th</sup> one is cut
 * here, though the caller would tie it with the N<sup>th</sup> one and could rank it among the top N with its other keys.
 * It matters for values that a comparator tells apart and the caller doesn't, for instance {@code -0.0} and {@code 0.0},
 * or the sort key of a distance sort, that is monotonic in the distance in meters but can map two different keys to the
 * same distance once rounded.
 *
 * <p><b>Memory.</b> What is accounted on the breaker is the memory that the ties need on top of the {@code numHits}
 * entries of the queue, that the caller reserves like Lucene's collectors need it: the ids of the tied documents, and the
 * documents and array slots that {@link #topDocs()} creates for them. The ids are released once {@link #topDocs()} has
 * created these documents, and the rest on {@link #close()}. The documents that {@link #topDocs()} returns are part of it,
 * so the caller should close the collector only once it is done with them, or the memory they take would not be accounted
 * any more. Once the collector is closed, growing the tie list throws an {@link IllegalStateException}, as nothing would
 * release the memory it accounts.
 *
 * <p>Fork rationale: {@code TopFieldCollector} cannot be extended or configured to keep ties. The class is registered in
 * {@code ServerLuceneForkTests}.
 */
public final class XTopFieldWithTiesCollector extends TopDocsCollector<Entry> implements Releasable {

    private static final String BREAKER_LABEL = "top_field_with_ties";
    private static final int[] NO_TIES = new int[0];
    private static final long FIELD_DOC_SIZE = RamUsageEstimator.shallowSizeOfInstance(FieldDoc.class);

    private final Sort sort;
    private final TieQueue queue;
    private final FieldComparator<?>[] comparators;
    private final int[] reverseMul;
    private final int numHits;
    private final CircuitBreaker breaker;

    /**
     * The global doc ids of the documents that are equal to the bottom of the queue and didn't make it in.
     */
    private int[] ties = NO_TIES;
    private int tieCount;
    private long accountedBytes;

    private boolean queueFull;
    private boolean hitsThresholdReached;
    /**
     * The comparator slot that is not used by an entry of the queue. A better document is copied into it, and the slot
     * of the entry it replaces becomes the spare one.
     */
    private int spareSlot;
    private boolean topDocsReturned;
    private boolean closed;

    /**
     * @param sort    the sort to collect by. It must not use the score, {@link SortField#FIELD_DOC} or custom comparators
     *                that need scores. Documents that are equal on all its keys are the ones that tie.
     * @param numHits the number of documents to collect, before the ones that tie with the last one. At least one.
     * @param breaker the breaker that the memory used by tied documents is accounted on
     */
    public XTopFieldWithTiesCollector(Sort sort, int numHits, CircuitBreaker breaker) {
        this(validate(sort, numHits), new TieQueue(sort.getSort(), numHits), numHits, breaker);
    }

    private XTopFieldWithTiesCollector(Sort sort, TieQueue queue, int numHits, CircuitBreaker breaker) {
        super(queue);
        this.sort = sort;
        this.queue = queue;
        this.comparators = queue.comparators;
        this.reverseMul = queue.reverseMul;
        this.numHits = numHits;
        this.breaker = Objects.requireNonNull(breaker, "breaker");
        this.spareSlot = numHits;
    }

    private static Sort validate(Sort sort, int numHits) {
        Objects.requireNonNull(sort, "sort");
        if (numHits < 1 || numHits >= ArrayUtil.MAX_ARRAY_LENGTH) {
            throw new IllegalArgumentException("numHits must be between 1 and " + ArrayUtil.MAX_ARRAY_LENGTH + " but was " + numHits);
        }
        SortField[] fields = sort.getSort();
        if (fields.length == 0) {
            throw new IllegalArgumentException("sort must contain at least one field");
        }
        for (SortField field : fields) {
            // SCORE and DOC have no meaningful ties: scores are not collected and the doc id is unique per document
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
        // The one of TopFieldCollector when the total hits are not counted exhaustively and the sort doesn't need scores
        return ScoreMode.TOP_DOCS;
    }

    /**
     * The number of documents that tie with the last entry of the queue and are not part of it. It is
     * {@code 0} until the queue is full, and again after {@link #topDocs()}, that moves them to its result.
     */
    public int tieCount() {
        return tieCount;
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
        LeafMetaData metaData = context.reader().getMetaData();
        Sort indexSort = metaData.sort();
        // With document blocks only the blocks are sorted, by the value of their parent, so the children are not in the
        // order of the sort and a document after one that is worse than the bottom can still be better (apache/lucene#16887)
        boolean terminateEarly = indexSort != null && metaData.hasBlocks() == false && Lucene.canEarlyTerminate(sort, indexSort);
        if (terminateEarly) {
            // The early termination does what the competitive iterators would do. The comparator is shared by all the segments
            // and can't enable skipping again, so the segments that come after this one don't skip either, even if they can't
            // terminate early (they have document blocks, or a different index sort). It only costs them the iterator, they
            // are collected completely as the other ones, and it is rare: the index sort of an index doesn't change, only the
            // blocks differ between its segments.
            comparators[0].disableSkipping();
        }
        return new TiesLeafCollector(context, terminateEarly);
    }

    private final class TiesLeafCollector implements LeafCollector {
        private final int docBase;
        private final LeafFieldComparator[] leafComparators;
        private final LeafFieldComparator firstComparator;
        private final boolean terminateEarly;
        /**
         * The queue was full when the segment started, so its comparators still need the bottom. It is given to them once
         * they have the scorer, see {@link #setScorer}, or before the first document is compared if there is none.
         */
        private boolean bottomPending;

        TiesLeafCollector(LeafReaderContext context, boolean terminateEarly) throws IOException {
            this.docBase = context.docBase;
            this.leafComparators = new LeafFieldComparator[comparators.length];
            for (int i = 0; i < leafComparators.length; i++) {
                leafComparators[i] = comparators[i].getLeafComparator(context);
            }
            this.firstComparator = leafComparators[0];
            this.terminateEarly = terminateEarly;
            // The contract of LeafFieldComparator is that compareBottom is only called after setBottom. The comparators of
            // Lucene keep the bottom in the comparator that all the segments share, or get it themselves when they are
            // created, but one that keeps it per segment would be compared against nothing in a new segment otherwise.
            this.bottomPending = queueFull;
        }

        @Override
        public void setScorer(Scorable scorer) throws IOException {
            for (LeafFieldComparator comparator : leafComparators) {
                comparator.setScorer(scorer);
            }
            // Not before: the comparators of Elasticsearch build their competitive iterator when they get the bottom, and use
            // the cost of the scorer to decide if it is worth it. Without the scorer they enumerate all the points that are
            // competitive, however many documents the query matches.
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
            return firstComparator.competitiveIterator();
        }

        @Override
        public void collect(int doc) throws IOException {
            countHit();
            if (queueFull == false) {
                addToQueue(doc);
                return;
            }
            if (bottomPending) {
                // Documents are collected without a scorer, which only happens outside of a search
                initBottom();
            }
            int cmp = compareBottom(doc);
            if (cmp > 0) {
                replaceBottom(doc);
            } else if (cmp == 0) {
                addTie(docBase + doc);
            } else if (terminateEarly) {
                // The documents come in sort order, so all the next ones are strictly worse than the bottom too
                totalHitsRelation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
                throw new CollectionTerminatedException();
            }
        }

        private void countHit() throws IOException {
            totalHits++;
            if (hitsThresholdReached == false && totalHits > numHits) {
                // Tell the comparators that they can start skipping documents, like TopFieldCollector does
                hitsThresholdReached = true;
                totalHitsRelation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
                for (LeafFieldComparator comparator : leafComparators) {
                    comparator.setHitsThresholdReached();
                }
            }
        }

        /**
         * Compares the document to the bottom of the queue, over all the sort keys in order.
         *
         * @return a positive number if the document is better than the bottom, zero if it is equal to it on all the sort
         *         keys, and a negative number if it is worse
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

        /**
         * Startup transient: the queue hasn't gathered the first {@code numHits} documents yet.
         */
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
         * Swaps a document that is better than the bottom with the bottom, and keeps the tie list consistent.
         */
        private void replaceBottom(int doc) throws IOException {
            Entry bottom = queue.top();
            int evictedSlot = bottom.slot;
            int evictedDoc = bottom.doc;
            // The values of the evicted entry stay in its slot, so that they can still be compared with the new bottom
            copy(spareSlot, doc);
            bottom.slot = spareSlot;
            bottom.doc = docBase + doc;
            int newBottomSlot = queue.updateTop().slot;
            setBottom(newBottomSlot);
            if (queue.compareSlots(evictedSlot, newBottomSlot) == 0) {
                // The evicted entry is still equal to the bottom, so the tie group goes on, and it is part of it
                addTie(evictedDoc);
            } else {
                // The values of the tie list are strictly worse than the new bottom
                clearTies();
            }
            spareSlot = evictedSlot;
        }
    }

    private void addTie(int globalDoc) {
        if (tieCount == ties.length) {
            int newLength = ArrayUtil.oversize(tieCount + 1, Integer.BYTES);
            account((long) (newLength - ties.length) * Integer.BYTES);
            ties = Arrays.copyOf(ties, newLength);
        }
        ties[tieCount++] = globalDoc;
    }

    private void clearTies() {
        tieCount = 0;
        // Don't keep a big array for what is probably a small group now that the previous one is gone
        if (ties.length > 1024) {
            releaseTies();
        }
    }

    private void releaseTies() {
        tieCount = 0;
        if (ties.length > 0) {
            account(-(long) ties.length * Integer.BYTES);
            ties = NO_TIES;
        }
    }

    private void account(long bytes) {
        if (bytes > 0) {
            if (closed) {
                // Nothing would release what is accounted from now on
                throw new IllegalStateException("the collector is closed");
            }
            breaker.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
        } else {
            breaker.addWithoutBreaking(bytes);
        }
        accountedBytes += bytes;
    }

    /**
     * Returns the top documents followed by the ones that tie with the last of them. The collector's queue is emptied, like
     * Lucene's collectors do, so it can be called once.
     *
     * <p>All the tied documents share the same {@link FieldDoc#fields} array, with the sort values of the last top document.
     * It must not be modified.
     *
     * @throws IllegalStateException if it was called before
     */
    @Override
    public TopFieldDocs topDocs() {
        if (topDocsReturned) {
            throw new IllegalStateException("topDocs() can be called once, it empties the queue");
        }
        int queueSize = queue.size();
        if ((long) queueSize + tieCount > ArrayUtil.MAX_ARRAY_LENGTH) {
            throw new IllegalStateException("too many documents to return [" + ((long) queueSize + tieCount) + "]");
        }
        // The documents of the tie list become FieldDocs here, which takes much more memory than the ids do. Nothing is
        // taken from the collector before this succeeds, so that the call can be repeated if the breaker breaks here.
        account(tieCount * (FIELD_DOC_SIZE + RamUsageEstimator.NUM_BYTES_OBJECT_REF));
        ScoreDoc[] results = new ScoreDoc[queueSize + tieCount];
        for (int i = queueSize - 1; i >= 0; i--) {
            results[i] = fillFields(queue.pop());
        }
        if (tieCount > 0) {
            // The last top document is the bottom of the queue, which every tied document is equal to
            Object[] bottomFields = ((FieldDoc) results[queueSize - 1]).fields;
            for (int i = 0; i < tieCount; i++) {
                results[queueSize + i] = new FieldDoc(ties[i], Float.NaN, bottomFields);
            }
        }
        topDocsReturned = true;
        // The ids are in the documents now
        releaseTies();
        return new TopFieldDocs(new TotalHits(totalHits, totalHitsRelation), results, sort.getSort());
    }

    private FieldDoc fillFields(Entry entry) {
        Object[] fields = new Object[comparators.length];
        for (int i = 0; i < fields.length; i++) {
            fields[i] = comparators[i].value(entry.slot);
        }
        return new FieldDoc(entry.doc, Float.NaN, fields);
    }

    @Override
    public TopDocs topDocs(int start, int howMany) {
        throw new UnsupportedOperationException("use topDocs(), the ties can't be paged");
    }

    @Override
    public TopDocs topDocs(int howMany) {
        throw new UnsupportedOperationException("use topDocs(), the ties can't be paged");
    }

    @Override
    public void close() {
        closed = true;
        breaker.addWithoutBreaking(-accountedBytes);
        accountedBytes = 0;
        ties = NO_TIES;
        tieCount = 0;
    }

    /**
     * Like Lucene's {@code FieldValueHitQueue}, whose comparators can't be configured. The first comparator may skip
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
         * Compares the sort values that two slots hold.
         *
         * @return {@code 0} if they are equal on all the sort keys
         */
        int compareSlots(int slotA, int slotB) {
            for (int i = 0; i < comparators.length; i++) {
                int cmp = comparators[i].compare(slotA, slotB);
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
            // Same order as Lucene, which avoids random sort orders that lead to duplicates
            return hitA.doc > hitB.doc;
        }
    }
}
