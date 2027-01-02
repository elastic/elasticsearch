/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.internal.hppc.IntHashSet;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.codec.vectors.OptimizedScalarQuantizer.QuantizationResult;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingVisitor;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.QueryQuantizerResult;
import org.elasticsearch.simdvec.ScoringQuery;

import java.io.IOException;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The posting lists one segment's IVF search visits: best centroid first until its budget of entries is used, then on until
 * enough was found ({@link #visitPostingLists}). Several threads ("parts"), each with its own visitor and collector, can share
 * the search: each takes the next posting list of an order planned before they start, while a search on its own would go on.
 * The last part to finish gathers every part's hits and goes on alone if the search needs more. The parts visit the lists a
 * search on its own would, and at most a few more. No part waits for another.
 */
public final class IVFSegmentScan {

    /**
     * What any search of a segment needs before it visits a posting list. The budget is in posting list entries.
     * @param centroidOrder the segment's posting lists, best centroid first
     */
    record SegmentSearchPlan(CentroidIterator centroidOrder, long budget, int numVectors, float percentFiltered, Bits acceptBits) {}

    private static final PostingMetadata[] NO_LISTS = new PostingMetadata[0];

    // heap of a shared quantized query besides its packed bytes: the result records, the scoring query, the key and the map entry
    private static final long SHARED_QUERY_OVERHEAD_BYTES = RamUsageEstimator.shallowSizeOfInstance(QueryQuantizerResult.class)
        + RamUsageEstimator.shallowSizeOfInstance(QuantizationResult.class) + RamUsageEstimator.shallowSizeOfInstance(ScoringQuery.class)
        + RamUsageEstimator.shallowSizeOfInstance(Integer.class) + RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY;

    private final int parts; // as many posting lists are prefetched ahead, one for each part to take next
    // set once, before the parts start
    private volatile SegmentSearchPlan plan; // null if the segment has nothing to search
    private volatile PostingMetadata[] order; // the posting lists the parts take, best first; null until planned
    private ConcurrentMap<Integer, QueryQuantizerResult> sharedQuantizedQueries; // null unless the parts share quantized queries
    private int sharedQueryCount;
    private long ramBytesUsed;

    private final AtomicInteger nextList = new AtomicInteger(); // the place in the order of the next list to take
    private final AtomicLong budgetUsed = new AtomicLong(); // entries of the lists taken within the budget
    private final AtomicLong docsScored = new AtomicLong(); // in the visited lists
    private final AtomicBoolean anyPartFull = new AtomicBoolean(); // some part's collector holds k hits, so the gathered ones do
    private final AtomicInteger partsRunning; // the part that brings it to 0 finishes the search
    private final Queue<KnnCollector> collectors = new ConcurrentLinkedQueue<>(); // of the parts
    private volatile KnnCollector finalCollector; // holds every part's hits; set by the part that finishes

    /** A scan for that many parts. Each must search: the last one to finish gathers their hits. */
    public IVFSegmentScan(int parts) {
        this.parts = parts;
        this.partsRunning = new AtomicInteger(parts);
    }

    /**
     * Plans the scan, once, before the parts start ({@code IVFVectorsReader#planSegmentScan}): they take posting lists from
     * {@code order}, then the rest of the plan's centroid order. The first list each part takes is prefetched here.
     * @param quantizedQueryBytes the size of the query quantized against one centroid if the parts share quantized queries, or 0
     */
    void setPlan(SegmentSearchPlan plan, PostingMetadata[] order, int quantizedQueryBytes, IndexInput postingLists) throws IOException {
        assert this.order == null : "a scan is planned once";
        long bytes = RamUsageEstimator.shallowSizeOf(order) + order.length * RamUsageEstimator.shallowSizeOfInstance(PostingMetadata.class);
        if (quantizedQueryBytes > 0) {
            sharedQueryCount = countQueryCentroids(order);
            sharedQuantizedQueries = new ConcurrentHashMap<>(sharedQueryCount);
            long queryBytes = RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + quantizedQueryBytes);
            bytes += sharedQueryCount * (queryBytes + SHARED_QUERY_OVERHEAD_BYTES);
        }
        ramBytesUsed = bytes;
        for (int list = 0; list < Math.min(parts, order.length); list++) {
            postingLists.prefetch(order[list].offset(), order[list].length());
        }
        this.plan = plan;
        this.order = order; // last: a part that reads it sees the plan
    }

    /**
     * Returns the estimated heap the plan holds while the parts run: the order of posting lists and, if the parts share them, the
     * quantized queries.
     */
    public long ramBytesUsed() {
        return ramBytesUsed;
    }

    /**
     * Returns how many centroids the query is quantized against to score these lists: their parents, or the segment's centroid for
     * lists without one.
     */
    static int countQueryCentroids(PostingMetadata[] lists) {
        IntHashSet ordinals = new IntHashSet();
        for (PostingMetadata list : lists) {
            ordinals.add(list.queryCentroidOrdinal());
        }
        return ordinals.size();
    }

    /** Returns the quantized queries the parts share, or null if each part quantizes the query on its own. */
    @Nullable
    Map<Integer, QueryQuantizerResult> sharedQuantizedQueries() {
        return sharedQuantizedQueries;
    }

    /** Plans the scan of a segment with nothing to search: its parts return at once. */
    void nothingToSearch() {
        assert this.order == null : "a scan is planned once";
        this.order = NO_LISTS;
    }

    /** The plan the parts search by, or null if the segment has nothing to search. */
    SegmentSearchPlan plan() {
        if (order == null) {
            throw new IllegalStateException("a part of a scan started before the scan was planned");
        }
        return plan;
    }

    /** After the search: the collector holding the segment's hits, or null if no part visited anything. */
    public KnnCollector finalCollector() {
        return finalCollector;
    }

    /** After the search: how many vectors the parts visited in total. */
    public long visitedCount() {
        long total = 0;
        for (KnnCollector collector : collectors) {
            total += collector.visitedCount();
        }
        return total;
    }

    /**
     * Searches the planned segment as one part, with the two loops of {@link #visitPostingLists}: within the budget, then past it
     * while a filtered search on its own would go on. The last part to finish goes on alone.
     * @param postingLists the part's own view of the posting lists, to prefetch through: not the one its visitor reads
     */
    void search(PostingVisitor visitor, IndexInput postingLists, KnnCollector collector) throws IOException {
        collectors.add(collector);
        int list;
        while (budgetUsed.get() < plan.budget() && (list = takeNextList()) >= 0) {
            // counted before the list is scored, so that the other parts stop as soon as the budget is used
            budgetUsed.addAndGet(startList(list, visitor, postingLists));
            scoreList(visitor, collector);
        }
        if (plan.acceptBits() != null) {
            while (partsGoOnPastTheBudget(collector) && (list = takeNextList()) >= 0) {
                startList(list, visitor, postingLists);
                scoreList(visitor, collector);
            }
        }
        if (partsRunning.decrementAndGet() == 0) {
            finish(visitor, postingLists, collector);
        }
    }

    /**
     * The place in the order of the next posting list, or -1 if none is left. A taken list is always visited, so the parts visit
     * the first lists of the order, with no gap.
     */
    private int takeNextList() {
        int list = nextList.getAndIncrement();
        return list < order.length ? list : -1;
    }

    /**
     * Whether a filtered search's parts go on past the budget, as a search on its own would. Only once some part holds k hits:
     * until its collector is full, a search on its own still counts the lists it visits towards the budget.
     */
    private boolean partsGoOnPastTheBudget(KnnCollector collector) {
        return anyPartFull.get() && filteredSearchGoesOn(plan, budgetUsed.get(), docsScored.get(), collector.k());
    }

    /**
     * Puts the visitor on the posting list, having asked for the one a part ahead, which is taken about when this one is scored.
     * Returns the list's entries.
     */
    private long startList(int list, PostingVisitor visitor, IndexInput postingLists) throws IOException {
        if (list + parts < order.length) {
            postingLists.prefetch(order[list + parts].offset(), order[list + parts].length());
        }
        return visitor.resetPostingsScorer(order[list]);
    }

    private void scoreList(PostingVisitor visitor, KnnCollector collector) throws IOException {
        docsScored.addAndGet(visit(visitor, collector));
        if (anyPartFull.get() == false && collector.minCompetitiveSimilarity() != Float.NEGATIVE_INFINITY) {
            anyPartFull.set(true);
        }
    }

    /**
     * Run by the last part to finish, once every taken list was visited: gathers every part's hits into this part's collector,
     * then goes on alone from the first list not taken, while a search on its own would.
     */
    private void finish(PostingVisitor visitor, IndexInput postingLists, KnnCollector collector) throws IOException {
        gatherHitsInto(collector);
        // the shared cache is only accounted for the planned lists, so continue with the visitor's own
        visitor.setQuantizedQueryCache(null);
        int firstNotTaken = Math.min(nextList.get(), order.length);
        // alone from here, so one posting list ahead is prefetched, as in a search on its own
        CentroidIterator postings = new PrefetchingCentroidIterator(postingsFrom(firstNotTaken), postingLists);
        visitPostingLists(postings, plan, visitor, collector, budgetUsed.get(), docsScored.get());
        assert sharedQuantizedQueries == null || sharedQuantizedQueries.size() <= sharedQueryCount
            : "shared " + sharedQuantizedQueries.size() + " quantized queries, accounted for " + sharedQueryCount;
    }

    /** The posting lists from the {@code from}-th of the order on: the rest of the order, then the rest of the centroid order. */
    private CentroidIterator postingsFrom(int from) {
        CentroidIterator rest = plan.centroidOrder();
        return new CentroidIterator() {
            private int next = from;

            @Override
            public boolean hasNext() {
                return next < order.length || rest.hasNext();
            }

            @Override
            public PostingMetadata nextPosting() throws IOException {
                return next < order.length ? order[next++] : rest.nextPosting();
            }
        };
    }

    /**
     * Searches a segment as one thread does: on along {@code postings}, having used {@code budgetUsed} entries and scored
     * {@code scored} docs.
     */
    static void visitPostingLists(
        CentroidIterator postings,
        SegmentSearchPlan plan,
        PostingVisitor visitor,
        KnnCollector collector,
        long budgetUsed,
        long scored
    ) throws IOException {
        // TODO do we need to handle nested doc counts similarly to how we handle
        // filtering? E.g. keep exploring until we hit an expected number of parent documents vs. child vectors?
        while (postings.hasNext() && (budgetUsed < plan.budget() || collector.minCompetitiveSimilarity() == Float.NEGATIVE_INFINITY)) {
            budgetUsed += visitor.resetPostingsScorer(postings.nextPosting());
            scored += visit(visitor, collector);
        }
        if (plan.acceptBits() == null) {
            return;
        }
        // TODO Adjust the value here when using centroid filtering
        while (postings.hasNext() && filteredSearchGoesOn(plan, budgetUsed, scored, collector.k())) {
            visitor.resetPostingsScorer(postings.nextPosting());
            scored += visit(visitor, collector);
        }
    }

    /**
     * Whether a filtered search goes on past its budget, having scored {@code scored} docs. Filters and deletes skip docs, so it
     * goes on until it scored twice the filter's share of the {@code budgetUsed} entries it used before, at most half of them,
     * and at least k.
     */
    private static boolean filteredSearchGoesOn(SegmentSearchPlan plan, long budgetUsed, long scored, int k) {
        float unfilteredRatioVisited = (float) budgetUsed / plan.numVectors();
        int filteredVectors = (int) Math.ceil(plan.numVectors() * plan.percentFiltered());
        float expectedScored = Math.min(2 * filteredVectors * unfilteredRatioVisited, budgetUsed / 2f);
        return scored < expectedScored || scored < k;
    }

    /** Visits the posting list the visitor is on. Returns how many docs it scored. */
    private static int visit(PostingVisitor visitor, KnnCollector collector) throws IOException {
        int scoredDocs = visitor.visit(collector);
        if (collector.getSearchStrategy() != null) {
            collector.getSearchStrategy().nextVectorsBlock();
        }
        return scoredDocs;
    }

    /** Moves every other part's hits into {@code collector}, which can then tell whether the search found enough. */
    private void gatherHitsInto(KnnCollector collector) {
        for (KnnCollector other : collectors) {
            if (other != collector) {
                for (ScoreDoc hit : other.topDocs().scoreDocs) {
                    collector.collect(hit.doc, hit.score);
                }
            }
        }
        finalCollector = collector;
    }
}
