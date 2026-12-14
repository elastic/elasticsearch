/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.TopKnnCollector;
import org.apache.lucene.store.ByteBuffersDataInput;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.ByteBuffersIndexInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Bits;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFSegmentScan.SegmentSearchPlan;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingListBounds;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingVisitor;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The parts of a scan, with visitors standing in for a format's: the scan only asks a visitor for a list's size and to visit
 * the list, and these lists hold 10 entries each. A real visitor needs a written segment, and could not be held up mid-read.
 */
public class IVFSegmentScanTests extends ESTestCase {

    private static final int ENTRIES_PER_LIST = 10;
    private static final int LIST_BYTES = 100;
    private static final PostingListBounds BOUNDS = new PostingListBounds(LIST_BYTES / ENTRIES_PER_LIST, 0); // as the lists are

    /**
     * Parts run one after another visit the posting lists a search on its own does. Planning asks for the first list of each part.
     * Taking a list, a part asks for the one as many parts ahead, if the order has it, before it reads the list's size; the last
     * part, going on alone, asks for one ahead.
     */
    public void testPartsPrefetchAListEachAheadWithinTheOrder() throws Exception {
        int parts = randomIntBetween(2, 6);
        int taken = randomIntBetween(3, 10); // the lists the budget reaches
        int listed = randomIntBetween(taken, taken + 2 * parts);
        long budget = (long) taken * ENTRIES_PER_LIST - 5;
        IVFSegmentScan scan = new IVFSegmentScan(parts);
        List<String> events = new ArrayList<>();
        plan(scan, new SegmentSearchPlan(iteratorOf(), budget, listed * ENTRIES_PER_LIST, 1f, null, -1), lists(listed), events);
        runInTurn(scan, () -> new ListsOfTenEntries(events), events, 1);

        assertEquals(firstLists(Math.min(parts, listed)), listsIn(events, "first prefetch"));
        assertEquals(firstLists(taken), listsIn(events, "visit"));
        Set<Long> expectedPrefetched = new HashSet<>();
        for (long list = parts; list < Math.min(taken + parts, listed); list++) {
            expectedPrefetched.add(list);
        }
        if (taken < listed) {
            expectedPrefetched.add((long) taken); // by the last part, going on alone
        }
        assertEquals(parts + " parts, " + taken + " lists taken of " + listed, expectedPrefetched, listsIn(events, "prefetch"));
        for (int list = 0; list + parts < listed && list < taken; list++) {
            int prefetched = events.indexOf("prefetch " + (list + parts));
            assertTrue(
                "list [" + (list + parts) + "] is asked for before list [" + list + "] is read",
                prefetched < events.indexOf("read " + list)
            );
        }
    }

    /**
     * Parts run one after another visit the posting lists a filtered search on its own does, past its budget too: on together
     * if a collector is full there, or else the last part alone, and past the planned order if needed.
     */
    public void testFilteredPartsVisitTheListsOfASearchOnItsOwn() throws Exception {
        PostingMetadata[] all = lists(60);
        // full at the budget of 10 lists, which hold 20 docs that pass the filter, or not
        for (int k : new int[] { 5, 25 }) {
            Set<Long> alone = aloneVisits(all, k);
            // on until 50 docs are scored; or on until full after 13 lists, then until 65 docs are scored
            assertEquals(k == 5 ? 25 : 33, alone.size());

            int listed = randomIntBetween(10, 40);
            IVFSegmentScan scan = new IVFSegmentScan(randomIntBetween(2, 4));
            plan(scan, filteredPlan(Arrays.copyOfRange(all, listed, all.length)), Arrays.copyOf(all, listed), new ArrayList<>());
            Set<Long> inParts = new HashSet<>();
            runInTurn(scan, () -> new FilteredListsOfTwoHits(inParts, null), new ArrayList<>(), k);
            assertEquals("k " + k + ", " + listed + " lists planned", alone, inParts);
        }
    }

    /**
     * Past the budget, a filtered search's parts go on together, not one after another. They visit the first lists of the order,
     * and at least those a search on its own does.
     */
    public void testFilteredPartsGoOnPastTheBudgetTogether() throws Exception {
        PostingMetadata[] all = lists(60);
        Set<Long> alone = aloneVisits(all, 1); // one hit: a part that visited a list is full
        int parts = 3;
        IVFSegmentScan scan = new IVFSegmentScan(parts);
        plan(scan, filteredPlan(Arrays.copyOfRange(all, 35, all.length)), Arrays.copyOf(all, 35), new ArrayList<>());
        Set<Long> inParts = ConcurrentHashMap.newKeySet();
        CountDownLatch twoPastTheBudget = new CountDownLatch(2);
        ExecutorService threads = Executors.newFixedThreadPool(parts);
        try (Directory dir = new ByteBuffersDirectory(); IndexInput postingLists = postingLists(dir)) {
            List<Future<?>> searches = new ArrayList<>();
            for (int part = 0; part < parts; part++) {
                searches.add(threads.submit(() -> {
                    scan.search(new FilteredListsOfTwoHits(inParts, twoPastTheBudget), postingLists.clone(), collector(1));
                    return null;
                }));
            }
            for (Future<?> search : searches) {
                search.get(30, TimeUnit.SECONDS);
            }
        } finally {
            terminate(threads);
        }
        assertTrue(inParts.containsAll(alone));
        assertEquals(firstLists(inParts.size()), inParts);
    }

    /** No part waits for another: one that stalls reading a list's size, and then fails, holds up none of the others. */
    public void testAStalledPartHoldsUpNoOther() throws Exception {
        IVFSegmentScan scan = new IVFSegmentScan(2);
        PostingMetadata[] order = lists(40); // the budget is 10 lists, and past it a search on its own visits 25
        plan(scan, filteredPlan(new PostingMetadata[0]), order, new ArrayList<>());
        IOException failure = new IOException("simulated I/O failure");
        StallingVisitor stalling = new StallingVisitor(failure);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try (Directory dir = new ByteBuffersDirectory(); IndexInput postingLists = postingLists(dir)) {
            Future<?> stalled = threads.submit(() -> {
                scan.search(stalling, postingLists.clone(), collector(5));
                return null;
            });
            assertTrue(stalling.reading.await(30, TimeUnit.SECONDS));
            Set<Long> visited = ConcurrentHashMap.newKeySet();
            threads.submit(() -> {
                scan.search(new FilteredListsOfTwoHits(visited, null), postingLists.clone(), collector(5));
                return null;
            }).get(30, TimeUnit.SECONDS);
            Set<Long> expected = firstLists(aloneVisits(order, 5).size() + 1);
            expected.remove(0L);
            assertEquals("the other part visited as many lists as a search on its own, after the stalled one", expected, visited);
            stalling.release.countDown();
            ExecutionException thrown = expectThrows(ExecutionException.class, () -> stalled.get(30, TimeUnit.SECONDS));
            assertSame(failure, thrown.getCause());
        } finally {
            stalling.release.countDown();
            terminate(threads);
        }
    }

    /** The lists a filtered search visits on its own, with a collector of k hits. */
    private static Set<Long> aloneVisits(PostingMetadata[] all, int k) throws IOException {
        Set<Long> visited = new HashSet<>();
        SegmentSearchPlan plan = filteredPlan(all);
        IVFSegmentScan.visitPostingLists(plan.centroidOrder(), plan, new FilteredListsOfTwoHits(visited, null), collector(k), 0, 0);
        return visited;
    }

    /**
     * A budget of 10 lists, and a filter that passes a quarter of 600 vectors: past the budget, a search goes on until it scored
     * half the entries it used.
     */
    private static SegmentSearchPlan filteredPlan(PostingMetadata[] centroidOrder) {
        return new SegmentSearchPlan(iteratorOf(centroidOrder), 100, 600, 0.25f, new Bits.MatchAllBits(600), -1);
    }

    /** Plans the scan with that order. It asks for the first list of each part through a view that logs "first prefetch". */
    private static void plan(IVFSegmentScan scan, SegmentSearchPlan plan, PostingMetadata[] order, List<String> events) throws IOException {
        IndexInput postingLists = new ByteBuffersIndexInput(new ByteBuffersDataInput(List.of(ByteBuffer.allocate(1))), "lists");
        scan.setPlan(plan, order, BOUNDS, new FilterIndexInput("logging", postingLists) {
            @Override
            public void prefetch(long offset, long length) {
                events.add("first prefetch " + offset / LIST_BYTES);
            }
        });
    }

    /** Runs the scan's parts one after another, each prefetching through a view of the posting lists that logs it. */
    private static void runInTurn(IVFSegmentScan scan, Supplier<PostingVisitor> visitors, List<String> events, int k) throws IOException {
        try (Directory dir = new ByteBuffersDirectory(); IndexInput postingLists = postingLists(dir)) {
            for (int part = 0; part < scan.parts(); part++) {
                IndexInput logging = new FilterIndexInput("logging", postingLists.clone()) {
                    @Override
                    public void prefetch(long offset, long length) {
                        events.add("prefetch " + offset / LIST_BYTES);
                    }
                };
                scan.search(visitors.get(), logging, collector(k));
            }
        }
    }

    /** A file to prefetch from: the visitors here read nothing. */
    private static IndexInput postingLists(Directory dir) throws IOException {
        try (IndexOutput out = dir.createOutput("lists", IOContext.DEFAULT)) {
            out.writeByte((byte) 0);
        }
        return dir.openInput("lists", IOContext.DEFAULT);
    }

    private static PostingMetadata[] lists(int count) {
        PostingMetadata[] lists = new PostingMetadata[count];
        for (int i = 0; i < count; i++) {
            lists[i] = new PostingMetadata((long) i * LIST_BYTES, LIST_BYTES, PostingMetadata.NO_ORDINAL, 0f);
        }
        return lists;
    }

    private static Set<Long> firstLists(int count) {
        Set<Long> lists = new HashSet<>();
        for (long list = 0; list < count; list++) {
            lists.add(list);
        }
        return lists;
    }

    private static Set<Long> listsIn(List<String> events, String event) {
        Set<Long> lists = new HashSet<>();
        for (String logged : events) {
            if (logged.startsWith(event + " ")) {
                lists.add(Long.parseLong(logged.substring(event.length() + 1)));
            }
        }
        return lists;
    }

    private static CentroidIterator iteratorOf(PostingMetadata... postings) {
        return new CentroidIterator() {
            private int next;

            @Override
            public boolean hasNext() {
                return next < postings.length;
            }

            @Override
            public PostingMetadata nextPosting() {
                return postings[next++];
            }
        };
    }

    private static KnnCollector collector(int k) {
        return new TopKnnCollector(k, Integer.MAX_VALUE);
    }

    /** Logs the lists whose sizes it reads and the lists it visits; all of a list's entries pass. */
    private static class ListsOfTenEntries implements PostingVisitor {
        private final List<String> events;
        private long list;

        ListsOfTenEntries(List<String> events) {
            this.events = events;
        }

        @Override
        public int resetPostingsScorer(PostingMetadata metadata) {
            list = metadata.offset() / LIST_BYTES;
            events.add("read " + list);
            return ENTRIES_PER_LIST;
        }

        @Override
        public int visit(KnnCollector collector) {
            assertFalse("list [" + list + "] visited twice", events.contains("visit " + list));
            events.add("visit " + list);
            for (int i = 0; i < ENTRIES_PER_LIST; i++) {
                collector.collect((int) list * ENTRIES_PER_LIST + i, 1f / (list * ENTRIES_PER_LIST + i + 1));
            }
            return ENTRIES_PER_LIST;
        }
    }

    /** 2 of a list's 10 entries pass the filter. With a latch, a visit past the budget waits for another one past it. */
    private static class FilteredListsOfTwoHits implements PostingVisitor {
        private final Set<Long> visited;
        private final CountDownLatch pastTheBudget;
        private long list;

        FilteredListsOfTwoHits(Set<Long> visited, CountDownLatch pastTheBudget) {
            this.visited = visited;
            this.pastTheBudget = pastTheBudget;
        }

        @Override
        public int resetPostingsScorer(PostingMetadata metadata) throws IOException {
            list = metadata.offset() / LIST_BYTES;
            return ENTRIES_PER_LIST;
        }

        @Override
        public int visit(KnnCollector collector) {
            assertTrue("list [" + list + "] visited twice", visited.add(list));
            if (pastTheBudget != null && list >= 10) {
                pastTheBudget.countDown();
                await(pastTheBudget);
            }
            collector.collect((int) list * 2, 1f / (list * 2 + 1));
            collector.collect((int) list * 2 + 1, 1f / (list * 2 + 2));
            return 2;
        }
    }

    /** Stalls reading the size of the first list it takes, until released, then fails. */
    private static class StallingVisitor extends FilteredListsOfTwoHits {
        private final IOException failure;
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        StallingVisitor(IOException failure) {
            super(ConcurrentHashMap.newKeySet(), null);
            this.failure = failure;
        }

        @Override
        public int resetPostingsScorer(PostingMetadata metadata) throws IOException {
            reading.countDown();
            await(release);
            throw failure;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }
}
