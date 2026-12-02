/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.internal;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.search.DummyTotalHitCountCollector;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.search.internal.BreakerWeightTestUtils.TrackingCircuitBreaker;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.elasticsearch.search.internal.BreakerWeightTestUtils.chargeAgainst;
import static org.elasticsearch.search.internal.BreakerWeightTestUtils.conjunction;
import static org.elasticsearch.search.internal.BreakerWeightTestUtils.newContextIndexSearcher;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

public class PointRangeBreakerWeightTests extends ESTestCase {

    private static final String FIELD = "f";
    private static final String VECTOR_FIELD = "v";
    private static final int VECTOR_DIMS = 3;
    private static final String KEYWORD_FIELD = "k";
    private static final String RARE_TERM = "rare";
    private static final int RARE_DOCS = 5;
    private static final int NUM_DOCS = 2000;
    /** Upper bound of the dense range, which matches the documents with values 0 to three quarters of {@link #NUM_DOCS}. */
    private static final int DENSE_UPPER = NUM_DOCS * 3 / 4;

    private Directory directory;
    private DirectoryReader reader;
    private TrackingCircuitBreaker breaker;

    @Before
    public void initDirectoryAndReader() throws Exception {
        breaker = new TrackingCircuitBreaker(-1L);
        directory = newDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(null))) {
            for (int docId = 0; docId < NUM_DOCS; docId++) {
                Document doc = new Document();
                doc.add(new LongPoint(FIELD, docId));
                doc.add(new SortedNumericDocValuesField(FIELD, docId));
                // A rare indexed term on the lowest doc ids gives a cheap, low-cost lead clause for the
                // conjunction tests that drive IndexOrDocValuesQuery onto its doc-values branch.
                if (docId < RARE_DOCS) {
                    doc.add(new StringField(KEYWORD_FIELD, RARE_TERM, Field.Store.NO));
                }
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
        }
        reader = DirectoryReader.open(directory);
    }

    @After
    public void closeDirectoryAndReader() throws Exception {
        IOUtils.close(reader, directory);
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testDenseRangeChargesAndReleasesAcrossSearch() throws IOException {
        assertChargesThenReleases(denseRangeQuery());
    }

    public void testIndexOrDocValuesRangeChargesAndReleasesAcrossSearch() throws IOException {
        Query dvQuery = SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER);
        assertChargesThenReleases(new IndexOrDocValuesQuery(denseRangeQuery(), dvQuery));
    }

    public void testBoostedRangeChargesAndReleasesAcrossSearch() throws IOException {
        assertChargesThenReleases(new BoostQuery(denseRangeQuery(), 2f));
    }

    public void testBoostedIndexOrDocValuesRangeChargesAndReleasesAcrossSearch() throws IOException {
        assertChargesThenReleases(new BoostQuery(denseIndexOrDocValuesRangeQuery(), 2f));
    }

    /** On an index not sorted on the field, the index-sort range runs its fallback, which builds the points result set. */
    public void testIndexSortRangeChargesWhenFallbackRuns() throws IOException {
        assertChargesThenReleases(indexSortRangeQuery(denseIndexOrDocValuesRangeQuery()));
        assertChargesThenReleases(new BoostQuery(indexSortRangeQuery(denseIndexOrDocValuesRangeQuery()), 2f));
    }

    /** The constant score query hands its boosted child back to the searcher, which charges it there and only there. */
    public void testConstantScoreOverBoostedRangeIsChargedOnce() throws IOException {
        try (ContextIndexSearcher searcher = newContextIndexSearcher(reader)) {
            searcher.setCircuitBreaker(breaker);
            Query query = new ConstantScoreQuery(new BoostQuery(denseRangeQuery(), 2f));
            // Not rewritten: the rewrite would drop the boost under the constant score query.
            Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE_NO_SCORES, 1.0f);
            assertThat(reader.leaves(), hasSize(1));
            chargeAgainst(weight, reader.leaves().get(0));
            assertThat(breaker.charges(), hasSize(1));
        }
    }

    /** Single-valued doc values on the primary sort field are answered from the index sort, which allocates nothing. */
    public void testIndexSortRangeAnsweredFromSortChargesNothing() throws Exception {
        withIndexSortedReader(false, sortedReader -> {
            int hits = BreakerWeightTestUtils.runSearch(sortedReader, indexSortRangeQuery(denseIndexOrDocValuesRangeQuery()), breaker);
            assertThat(hits, equalTo(DENSE_UPPER + 1));
            assertThat("a range answered from the index sort builds no result set", breaker.peak(), equalTo(0L));
        });
    }

    /** Multivalued doc values cannot be answered from the index sort, so the fallback builds the points result set. */
    public void testMultiValuedIndexSortRangeChargesFallback() throws Exception {
        withIndexSortedReader(true, sortedReader -> {
            int hits = BreakerWeightTestUtils.runSearch(sortedReader, indexSortRangeQuery(denseIndexOrDocValuesRangeQuery()), breaker);
            assertThat(hits, greaterThan(0));
            assertThat("the fallback must charge execution RAM while it runs", breaker.peak(), greaterThan(0L));
        });
    }

    /**
     * Lucene answers from the index sort only on an {@code INT} or {@code LONG} sort, so on a {@code DOUBLE} sort the fallback
     * builds the points result set. The points are two-dimensional, which keeps Lucene from answering through them instead.
     */
    public void testIndexSortRangeOnOtherSortTypeChargesFallback() throws Exception {
        try (Directory sortedDirectory = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig(null).setIndexSort(
                new Sort(new SortedNumericSortField(FIELD, SortField.Type.DOUBLE))
            );
            try (IndexWriter writer = new IndexWriter(sortedDirectory, config)) {
                for (int docId = 0; docId < NUM_DOCS; docId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint(FIELD, docId, docId));
                    doc.add(new SortedNumericDocValuesField(FIELD, NumericUtils.doubleToSortableLong(docId)));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader sortedReader = DirectoryReader.open(sortedDirectory)) {
                Query fallback = LongPoint.newRangeQuery(FIELD, new long[] { 0L, 0L }, new long[] { DENSE_UPPER, DENSE_UPPER });
                int hits = BreakerWeightTestUtils.runSearch(sortedReader, indexSortRangeQuery(fallback), breaker);
                assertThat("the fallback must answer the range", hits, equalTo(DENSE_UPPER + 1));
                assertThat("the fallback must charge execution RAM while it runs", breaker.peak(), greaterThan(0L));
            }
        }
    }

    public void testMatchAllRangeChargesNothing() throws IOException {
        runSearch(LongPoint.newRangeQuery(FIELD, Long.MIN_VALUE, Long.MAX_VALUE), breaker);
        assertThat("a match-all range allocates no result bitset", breaker.peak(), equalTo(0L));
    }

    public void testExpensiveRangeTripsBreakerWithoutLeaking() throws IOException {
        TrackingCircuitBreaker tinyBreaker = new TrackingCircuitBreaker(100L);
        expectThrows(CircuitBreakingException.class, () -> runSearch(denseRangeQuery(), tinyBreaker));
        assertThat("a tripped reservation must not leak onto the breaker", tinyBreaker.getUsed(), equalTo(0L));
    }

    public void testPointRangeAccountingNotAllocatedWithoutPointRangeQuery() throws IOException {
        ContextIndexSearcher searcher = newContextIndexSearcher(reader);
        searcher.setCircuitBreaker(breaker);
        int hits = searcher.search(new TermQuery(new Term(KEYWORD_FIELD, RARE_TERM)), DummyTotalHitCountCollector.createManager());
        assertThat("the term query must match documents so the search actually runs", hits, greaterThan(0));
        assertFalse(
            "a search whose query tree contains no PointRangeQuery must not allocate accounting",
            searcher.hasLeafExecutionAccounting()
        );
    }

    public void testPointRangeAccountingAllocatedLazilyForPointRangeQuery() throws IOException {
        ContextIndexSearcher searcher = newContextIndexSearcher(reader);
        searcher.setCircuitBreaker(breaker);
        assertFalse("accounting must not be allocated before any query has run", searcher.hasLeafExecutionAccounting());
        searcher.search(denseRangeQuery(), DummyTotalHitCountCollector.createManager());
        assertTrue("wrapping a PointRangeQuery must lazily allocate accounting", searcher.hasLeafExecutionAccounting());
    }

    public void testPlainRangeInConjunctionChargesViaScorerGetPath() throws IOException {
        Query dv = SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER);
        assertChargesThenReleases(conjunction(denseRangeQuery(), dv));
    }

    public void testIndexOrDocValuesInConjunctionChargesWhenPointsBranchSelected() throws IOException {
        Query indexOrDocValues = new IndexOrDocValuesQuery(
            denseRangeQuery(),
            SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER)
        );
        Query lead = SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER);
        assertChargesThenReleases(conjunction(indexOrDocValues, lead));
    }

    public void testIndexOrDocValuesInConjunctionSkipsChargeWhenDocValuesBranchSelected() throws IOException {
        Query indexOrDocValues = new IndexOrDocValuesQuery(
            denseRangeQuery(),
            SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER)
        );
        Query rareLead = new TermQuery(new Term(KEYWORD_FIELD, RARE_TERM));
        int hits = runSearch(conjunction(rareLead, indexOrDocValues), breaker);
        assertThat("the selective lead clause must still match documents so the scorer runs", hits, greaterThan(0));
        assertThat("the doc-values branch allocates no result bitset, so nothing is charged", breaker.peak(), equalTo(0L));
    }

    public void testOutOfBandChargeReleasedOnClose() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        for (LeafReaderContext leaf : reader.leaves()) {
            chargeAgainst(denseSearch.weight(), leaf);
        }
        assertThat("the out-of-band scorer must charge execution RAM", breaker.getUsed(), greaterThan(0L));
        denseSearch.searcher().close();
        assertThat("closing the searcher must release the residual out-of-band charge", breaker.getUsed(), equalTo(0L));
    }

    public void testOutOfBandChargeOnAnotherThreadReleasedOnClose() throws Exception {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);

        try (ExecutorService worker = Executors.newSingleThreadExecutor()) {
            worker.submit(() -> {
                for (LeafReaderContext leaf : reader.leaves()) {
                    // Force the points branch the way KNN materialises the filter bitset, outside any searchLeaf scope.
                    chargeAgainst(denseSearch.weight(), leaf);
                }
                return null;
            }).get();
        }

        assertThat("the worker thread's out-of-band scorer must charge execution RAM", breaker.getUsed(), greaterThan(0L));
        // close() runs on the test thread; the release must come from the shared per-leaf array, not from
        // any per-thread state.
        denseSearch.searcher().close();
        assertThat("closing on a different thread must still release the worker thread's charge", breaker.getUsed(), equalTo(0L));
    }

    public void testCloseDuringOpenScopeDoesNotDoubleRelease() throws Exception {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        ContextIndexSearcher searcher = denseSearch.searcher();
        Weight weight = denseSearch.weight();
        LeafReaderContext leaf = reader.leaves().get(0);

        CountDownLatch chargedAndCollecting = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        Collector blockingOnFirstDoc = blockOnFirstDoc(chargedAndCollecting, releaseWorker);

        try (ExecutorService worker = Executors.newSingleThreadExecutor()) {
            Future<?> scoring = worker.submit(() -> {
                searcher.searchLeaf(leaf, 0, leaf.reader().maxDoc(), weight, blockingOnFirstDoc);
                return null;
            });
            safeAwait(chargedAndCollecting);
            assertThat("the worker must have charged before we close", breaker.getUsed(), greaterThan(0L));

            searcher.close();
            assertThat(
                "close() draining the still-open leaf's charge is the documented out-of-band release",
                breaker.getUsed(),
                equalTo(0L)
            );

            releaseWorker.countDown();
            scoring.get();
        }
        assertThat("the worker's own release must not double-release what close() already drained", breaker.getUsed(), equalTo(0L));
    }

    public void testNestedSearchLeafOnDifferentLeavesReleaseIndependently() throws Exception {
        withMultiSegmentReader(multiSegmentReader -> {
            DenseSearch denseSearch = newDenseSearch(multiSegmentReader, breaker);
            ContextIndexSearcher searcher = denseSearch.searcher();
            Weight weight = denseSearch.weight();

            LeafReaderContext outerLeaf = multiSegmentReader.leaves().get(0);
            LeafReaderContext innerLeaf = multiSegmentReader.leaves().get(1);
            DummyTotalHitCountCollector innerCollector = new DummyTotalHitCountCollector();

            Collector outerCollector = new Collector() {
                @Override
                public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
                    searcher.searchLeaf(innerLeaf, 0, innerLeaf.reader().maxDoc(), weight, innerCollector);
                    assertThat(
                        "the nested leaf's charge must be fully released before the outer leaf charges anything",
                        breaker.getUsed(),
                        equalTo(0L)
                    );
                    return new DummyTotalHitCountCollector().getLeafCollector(context);
                }

                @Override
                public ScoreMode scoreMode() {
                    return ScoreMode.COMPLETE_NO_SCORES;
                }
            };

            searcher.searchLeaf(outerLeaf, 0, outerLeaf.reader().maxDoc(), weight, outerCollector);

            assertThat(
                "the inner leaf must have matched documents for the accounting to be exercised",
                innerCollector.getTotalHits(),
                greaterThan(0)
            );
            assertThat("both leaves must have charged execution RAM at some point", breaker.peak(), greaterThan(0L));
            assertThat("the outer leaf's own charge must be released once it is done", breaker.getUsed(), equalTo(0L));
        });
    }

    public void testConcurrentSlicesChargeAndReleaseIndependently() throws Exception {
        withMultiSegmentReader(multiSegmentReader -> {
            int leafCount = multiSegmentReader.leaves().size();
            try (ExecutorService executor = Executors.newFixedThreadPool(leafCount)) {
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    multiSegmentReader,
                    IndexSearcher.getDefaultSimilarity(),
                    null,
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    false,
                    executor,
                    20,
                    1
                );
                searcher.setCircuitBreaker(breaker);
                assertThat(
                    "the slicing parameters must actually put each leaf in its own slice, or this test "
                        + "isn't exercising concurrency across leaves",
                    searcher.getSlices().length,
                    equalTo(leafCount)
                );
                int hits = searcher.search(denseRangeQuery(), DummyTotalHitCountCollector.createManager());
                assertThat("the range must match documents across multiple concurrently searched leaves", hits, greaterThan(0));
                assertThat("each leaf's scorer must charge execution RAM", breaker.peak(), greaterThan(0L));
                assertThat("all per-leaf charges must be released once the concurrent search completes", breaker.getUsed(), equalTo(0L));
            }
        });
    }

    public void testConcurrentPartitionsOfSameLeafDoNotDoubleRelease() throws Exception {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        ContextIndexSearcher searcher = denseSearch.searcher();
        Weight weight = denseSearch.weight();
        LeafReaderContext leaf = reader.leaves().get(0);
        int mid = leaf.reader().maxDoc() / 2;

        CountDownLatch firstPartitionEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstPartition = new CountDownLatch(1);
        Collector blockingCollector = blockOnFirstDoc(firstPartitionEntered, releaseFirstPartition);

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<?> firstPartition = executor.submit(() -> {
                searcher.searchLeaf(leaf, 0, mid, weight, blockingCollector);
                return null;
            });
            safeAwait(firstPartitionEntered);
            assertThat("the first partition must have charged before it blocks in collection", breaker.getUsed(), greaterThan(0L));

            Future<?> secondPartition = executor.submit(() -> {
                searcher.searchLeaf(leaf, mid, leaf.reader().maxDoc(), weight, new DummyTotalHitCountCollector());
                return null;
            });
            secondPartition.get();
            // Charges are per leaf, not per partition, so releasing partition 2 drains partition 1's charge
            // too. Only benign while computeSlices emits one whole-segment partition per leaf.
            assertThat("the second partition's release drains the first partition's still-live charge", breaker.getUsed(), equalTo(0L));

            releaseFirstPartition.countDown();
            firstPartition.get();
        }
        assertThat(
            "two partitions of the same leaf scored concurrently must each release only what they charged",
            breaker.getUsed(),
            equalTo(0L)
        );
    }

    public void testSetCircuitBreakerReleasesPreviousOutstandingCharge() throws Exception {
        TrackingCircuitBreaker firstBreaker = new TrackingCircuitBreaker(-1L);
        DenseSearch denseSearch = newDenseSearch(reader, firstBreaker);
        chargeAgainst(denseSearch.weight(), reader.leaves().get(0));
        assertThat("the out-of-band scorer must charge execution RAM", firstBreaker.getUsed(), greaterThan(0L));

        ContextIndexSearcher searcher = denseSearch.searcher();
        searcher.setCircuitBreaker(null);
        assertThat("swapping breakers must release what the old one was still holding", firstBreaker.getUsed(), equalTo(0L));

        searcher.close();
        assertThat("closing after the swap must not touch the old breaker again", firstBreaker.getUsed(), equalTo(0L));
    }

    public void testStaleWeightChargesCurrentBreakerAfterSwap() throws Exception {
        TrackingCircuitBreaker firstBreaker = new TrackingCircuitBreaker(-1L);
        DenseSearch denseSearch = newDenseSearch(reader, firstBreaker);

        TrackingCircuitBreaker secondBreaker = new TrackingCircuitBreaker(-1L);
        ContextIndexSearcher searcher = denseSearch.searcher();
        searcher.setCircuitBreaker(secondBreaker);

        chargeAgainst(denseSearch.weight(), reader.leaves().get(0));
        assertThat("a stale weight must not charge the breaker it was originally built against", firstBreaker.getUsed(), equalTo(0L));
        assertThat(
            "a stale weight must charge whichever breaker is current when it actually runs",
            secondBreaker.getUsed(),
            greaterThan(0L)
        );

        searcher.close();
        assertThat("closing must release the charge from the currently tracked breaker", secondBreaker.getUsed(), equalTo(0L));
    }

    public void testStaleWeightChargingAfterBreakerClearedDoesNotThrow() throws Exception {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);

        ContextIndexSearcher searcher = denseSearch.searcher();
        searcher.setCircuitBreaker(null);

        chargeAgainst(denseSearch.weight(), reader.leaves().get(0));
        assertThat("a stale weight scored with no breaker installed must not charge anything", breaker.getUsed(), equalTo(0L));
    }

    public void testKnnWithPointRangeFilterChargesOutOfBandThenReleasesToBaseline() throws Exception {
        try (Directory vectorDirectory = newDirectory()) {
            writeMultiSegmentIndex(vectorDirectory, true);
            try (DirectoryReader vectorReader = DirectoryReader.open(vectorDirectory)) {
                assertThat(
                    "the KNN fixture must produce more than one segment so the point-range filter runs on several leaves",
                    vectorReader.leaves().size(),
                    greaterThan(1)
                );

                ContextIndexSearcher searcher = newContextIndexSearcher(vectorReader);
                searcher.setCircuitBreaker(breaker);

                Query filter = denseRangeQuery();
                KnnFloatVectorQuery knn = new KnnFloatVectorQuery(VECTOR_FIELD, new float[] { 0f, 0f, 0f }, 10, filter);

                int hits = searcher.search(knn, DummyTotalHitCountCollector.createManager());
                assertThat("the filtered KNN search must return matches so the accounting is actually exercised", hits, greaterThan(0));
                assertThat(
                    "the point-range filter bitset materialised out-of-band by KNN must charge execution RAM at some point",
                    breaker.peak(),
                    greaterThan(0L)
                );
                assertThat(
                    "the out-of-band KNN filter charge must return to baseline once the search completes",
                    breaker.getUsed(),
                    equalTo(0L)
                );

                searcher.close();
                assertThat("closing after a completed KNN search must leave nothing reserved", breaker.getUsed(), equalTo(0L));
            }
        }
    }

    private static float[] vectorForDoc(int docId) {
        float[] vector = new float[VECTOR_DIMS];
        for (int dim = 0; dim < VECTOR_DIMS; dim++) {
            vector[dim] = docId + dim;
        }
        return vector;
    }

    /**
     * Two callers scoring the same leaf each own what they were charged: one releasing must not release the other's.
     */
    public void testScopesOnTheSameLeafReleaseIndependently() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        LeafReaderContext leaf = reader.leaves().get(0);
        LeafExecutionScope first = new LeafExecutionScope();
        LeafExecutionScope second = new LeafExecutionScope();

        captureCharge(first, denseSearch.weight(), leaf);
        long singleCharge = breaker.getUsed();
        assertThat("building a scorer inside a scope must charge execution RAM", singleCharge, greaterThan(0L));
        captureCharge(second, denseSearch.weight(), leaf);
        assertThat(breaker.getUsed(), equalTo(2 * singleCharge));

        first.release();
        assertThat("releasing one scope must leave the other scope's charge", breaker.getUsed(), equalTo(singleCharge));
        first.release();
        assertThat("a repeated release must not release twice", breaker.getUsed(), equalTo(singleCharge));
        second.release();
        assertThat(breaker.getUsed(), equalTo(0L));
        denseSearch.searcher().close();
    }

    /** A caller that rebuilds its scorer releases first, so it holds one charge however often it rebuilds. */
    public void testScopeIsReusableAfterRelease() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        LeafReaderContext leaf = reader.leaves().get(0);
        LeafExecutionScope scope = new LeafExecutionScope();

        captureCharge(scope, denseSearch.weight(), leaf);
        long singleCharge = breaker.getUsed();
        assertThat(singleCharge, greaterThan(0L));
        for (int rebuild = 0; rebuild < 3; rebuild++) {
            scope.release();
            captureCharge(scope, denseSearch.weight(), leaf);
            assertThat(breaker.getUsed(), equalTo(singleCharge));
        }
        scope.release();
    }

    public void testSearcherCloseReleasesScopedChargeOnce() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        LeafExecutionScope scope = new LeafExecutionScope();
        captureCharge(scope, denseSearch.weight(), reader.leaves().get(0));
        assertThat(breaker.getUsed(), greaterThan(0L));

        denseSearch.searcher().close();
        assertThat("closing the searcher must release what scopes still hold", breaker.getUsed(), equalTo(0L));
        scope.release();
        assertThat("a scope released after the searcher closed must release nothing", breaker.getUsed(), equalTo(0L));
    }

    /** The scope only owns what is charged while {@code capture} runs, including when the build fails. */
    public void testChargeOutsideCaptureBelongsToTheLeaf() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        LeafReaderContext leaf = reader.leaves().get(0);
        LeafExecutionScope scope = new LeafExecutionScope();

        expectThrows(IllegalStateException.class, () -> scope.capture(() -> { throw new IllegalStateException("build failed"); }));
        chargeAgainst(denseSearch.weight(), leaf);
        long leafCharge = breaker.getUsed();
        assertThat(leafCharge, greaterThan(0L));
        scope.release();
        assertThat("the scope must not own a charge made after capture returned", breaker.getUsed(), equalTo(leafCharge));

        denseSearch.searcher().close();
    }

    /** A scope owns charges of a single searcher; a charge from another searcher belongs to that searcher's leaf. */
    public void testScopeOwnsChargesOfOneSearcher() throws IOException {
        TrackingCircuitBreaker firstBreaker = new TrackingCircuitBreaker(-1L);
        TrackingCircuitBreaker secondBreaker = new TrackingCircuitBreaker(-1L);
        DenseSearch first = newDenseSearch(reader, firstBreaker);
        DenseSearch second = newDenseSearch(reader, secondBreaker);
        LeafReaderContext leaf = reader.leaves().get(0);
        LeafExecutionScope scope = new LeafExecutionScope();

        scope.capture(() -> {
            chargeAgainst(first.weight(), leaf);
            chargeAgainst(second.weight(), leaf);
            return null;
        });
        assertThat(firstBreaker.getUsed(), greaterThan(0L));
        assertThat(secondBreaker.getUsed(), greaterThan(0L));

        scope.release();
        assertThat(firstBreaker.getUsed(), equalTo(0L));
        assertThat("the scope must not own the second searcher's charge", secondBreaker.getUsed(), greaterThan(0L));
        second.searcher().close();
        assertThat(secondBreaker.getUsed(), equalTo(0L));
        first.searcher().close();
    }

    public void testNestedCaptureRestoresTheOuterScope() throws IOException {
        DenseSearch denseSearch = newDenseSearch(reader, breaker);
        LeafReaderContext leaf = reader.leaves().get(0);
        LeafExecutionScope outer = new LeafExecutionScope();
        LeafExecutionScope inner = new LeafExecutionScope();

        outer.capture(() -> {
            captureCharge(inner, denseSearch.weight(), leaf);
            chargeAgainst(denseSearch.weight(), leaf);
            return null;
        });
        long bothCharges = breaker.getUsed();
        inner.release();
        assertThat("each scope must own exactly one of the two charges", breaker.getUsed(), equalTo(bothCharges / 2));
        outer.release();
    }

    public void testTrippedChargeIsNotOwnedByTheScope() throws IOException {
        TrackingCircuitBreaker tinyBreaker = new TrackingCircuitBreaker(100L);
        DenseSearch denseSearch = newDenseSearch(reader, tinyBreaker);
        LeafExecutionScope scope = new LeafExecutionScope();
        expectThrows(CircuitBreakingException.class, () -> captureCharge(scope, denseSearch.weight(), reader.leaves().get(0)));
        assertThat(tinyBreaker.getUsed(), equalTo(0L));
        scope.release();
        assertThat(tinyBreaker.getUsed(), equalTo(0L));
    }

    /**
     * A searcher derived with {@link ContextIndexSearcher#withQueryCache} charges the searcher it was derived from, which is the
     * one that releases the charge.
     */
    public void testDerivedSearcherSharesBreakerAndAccounting() throws IOException {
        ContextIndexSearcher searcher = newContextIndexSearcher(reader);
        searcher.setCircuitBreaker(breaker);
        ContextIndexSearcher derived = searcher.withQueryCache(null);
        assertSame(breaker, ContextIndexSearcher.circuitBreakerOrNull(derived));
        expectThrows(IllegalStateException.class, () -> derived.setCircuitBreaker(new TrackingCircuitBreaker(-1L)));
        assertSame(breaker, ContextIndexSearcher.circuitBreakerOrNull(derived));

        Weight weight = derived.createWeight(derived.rewrite(denseRangeQuery()), ScoreMode.COMPLETE_NO_SCORES, 1.0f);
        LeafReaderContext leaf = reader.leaves().get(0);

        LeafExecutionScope scope = new LeafExecutionScope();
        captureCharge(scope, weight, leaf);
        assertThat("a weight of the derived searcher must charge execution RAM", breaker.getUsed(), greaterThan(0L));
        scope.release();
        assertThat(breaker.getUsed(), equalTo(0L));

        chargeAgainst(weight, leaf);
        assertThat(breaker.getUsed(), greaterThan(0L));
        derived.close();
        assertThat("the derived searcher does not hold the charge", breaker.getUsed(), greaterThan(0L));
        searcher.close();
        assertThat("closing the original searcher must release what the derived one charged", breaker.getUsed(), equalTo(0L));
    }

    /** Swapping the breaker of the original searcher swaps it for the searchers derived from it. */
    public void testDerivedSearcherFollowsBreakerSwap() throws IOException {
        TrackingCircuitBreaker first = new TrackingCircuitBreaker(-1L);
        TrackingCircuitBreaker second = new TrackingCircuitBreaker(-1L);
        ContextIndexSearcher searcher = newContextIndexSearcher(reader);
        searcher.setCircuitBreaker(first);
        ContextIndexSearcher derived = searcher.withQueryCache(null);
        Weight weight = derived.createWeight(derived.rewrite(denseRangeQuery()), ScoreMode.COMPLETE_NO_SCORES, 1.0f);
        LeafReaderContext leaf = reader.leaves().get(0);

        chargeAgainst(weight, leaf);
        assertThat(first.getUsed(), greaterThan(0L));
        searcher.setCircuitBreaker(second);
        assertThat("swapping the breaker must release what the previous one holds", first.getUsed(), equalTo(0L));
        assertSame(second, ContextIndexSearcher.circuitBreakerOrNull(derived));

        chargeAgainst(weight, leaf);
        assertThat(first.getUsed(), equalTo(0L));
        assertThat(second.getUsed(), greaterThan(0L));
        searcher.close();
        assertThat(second.getUsed(), equalTo(0L));
    }

    /** A clause served from the query cache builds nothing, so only the search that fills the cache is charged. */
    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163523):
    // getHitCount stays 0 after a fill (per-(segment, query) keys).
    public void testClauseServedFromQueryCacheIsNotCharged() throws IOException {
        LRUQueryCache queryCache = newQueryCache();
        Query query = conjunction(denseRangeQuery(), new TermQuery(new Term(KEYWORD_FIELD, RARE_TERM)));
        try (ContextIndexSearcher searcher = newCachingSearcher(queryCache, true)) {
            searcher.setCircuitBreaker(breaker);
            assertThat(searcher.search(query, DummyTotalHitCountCollector.createManager()), equalTo(RARE_DOCS));
            assertThat("filling the cache builds the result set", breaker.charges(), hasSize(1));
            assertThat(queryCache.getCacheCount(), equalTo(1L));

            assertThat(searcher.search(query, DummyTotalHitCountCollector.createManager()), equalTo(RARE_DOCS));
            assertThat(queryCache.getHitCount(), equalTo(1L));
            assertThat("a cached clause must not be charged", breaker.charges(), hasSize(1));
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /** Scorers built for a leaf that is already cached, as concurrent readers of one segment do, are not charged. */
    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163523): see testClauseServedFromQueryCacheIsNotCharged.
    public void testScorersOfACachedLeafAreNotCharged() throws IOException {
        LRUQueryCache queryCache = newQueryCache();
        try (ContextIndexSearcher searcher = newCachingSearcher(queryCache, true)) {
            searcher.setCircuitBreaker(breaker);
            Weight weight = searcher.createWeight(searcher.rewrite(denseRangeQuery()), ScoreMode.COMPLETE_NO_SCORES, 1.0f);
            LeafReaderContext leaf = reader.leaves().get(0);

            LeafExecutionScope first = new LeafExecutionScope();
            captureCharge(first, weight, leaf);
            assertThat("filling the cache builds the result set", breaker.getUsed(), greaterThan(0L));
            assertThat(queryCache.getCacheCount(), equalTo(1L));
            first.release();

            LeafExecutionScope second = new LeafExecutionScope();
            LeafExecutionScope third = new LeafExecutionScope();
            captureCharge(second, weight, leaf);
            captureCharge(third, weight, leaf);
            assertThat(queryCache.getHitCount(), equalTo(2L));
            assertThat("a cached leaf must not be charged", breaker.getUsed(), equalTo(0L));
            assertThat(breaker.charges(), hasSize(1));
            second.release();
            third.release();
        }
    }

    /** A clause that the cache does not keep is built by every search, so every search is charged. */
    public void testClauseTheCacheDoesNotKeepIsChargedEveryTime() throws IOException {
        LRUQueryCache queryCache = newQueryCache();
        Query query = conjunction(denseRangeQuery(), new TermQuery(new Term(KEYWORD_FIELD, RARE_TERM)));
        try (ContextIndexSearcher searcher = newCachingSearcher(queryCache, false)) {
            searcher.setCircuitBreaker(breaker);
            assertThat(searcher.search(query, DummyTotalHitCountCollector.createManager()), equalTo(RARE_DOCS));
            assertThat(searcher.search(query, DummyTotalHitCountCollector.createManager()), equalTo(RARE_DOCS));
            assertThat(queryCache.getCacheCount(), equalTo(0L));
            assertThat(breaker.charges(), hasSize(2));
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /** A cache that accepts every leaf and never skips caching for being too costly. */
    private static LRUQueryCache newQueryCache() {
        return new LRUQueryCache(10, Long.MAX_VALUE, leaf -> true, Float.POSITIVE_INFINITY);
    }

    /** A searcher that caches point range queries only when {@code cacheRanges} is set, and no other query. */
    private ContextIndexSearcher newCachingSearcher(LRUQueryCache queryCache, boolean cacheRanges) throws IOException {
        QueryCachingPolicy policy = new QueryCachingPolicy() {
            @Override
            public void onUse(Query query) {}

            @Override
            public boolean shouldCache(Query query) {
                return cacheRanges && query instanceof PointRangeQuery;
            }
        };
        return new ContextIndexSearcher(reader, IndexSearcher.getDefaultSimilarity(), queryCache, policy, false);
    }

    /** Builds a scorer for {@code ctx} inside {@code scope}, the way a caller that drives its own scorers does. */
    private static void captureCharge(LeafExecutionScope scope, Weight weight, LeafReaderContext ctx) throws IOException {
        scope.capture(() -> {
            chargeAgainst(weight, ctx);
            return null;
        });
    }

    private static Collector blockOnFirstDoc(CountDownLatch entered, CountDownLatch release) {
        return new Collector() {
            @Override
            public LeafCollector getLeafCollector(LeafReaderContext context) {
                return new LeafCollector() {
                    private boolean signalled = false;

                    @Override
                    public void setScorer(Scorable scorer) {}

                    @Override
                    public void collect(int doc) {
                        if (signalled == false) {
                            signalled = true;
                            entered.countDown();
                            safeAwait(release);
                        }
                    }
                };
            }

            @Override
            public ScoreMode scoreMode() {
                return ScoreMode.COMPLETE_NO_SCORES;
            }
        };
    }

    private static void withMultiSegmentReader(CheckedConsumer<DirectoryReader, Exception> body) throws Exception {
        try (Directory directory = newDirectory()) {
            writeMultiSegmentIndex(directory, false);
            try (DirectoryReader multiSegmentReader = DirectoryReader.open(directory)) {
                assertThat(
                    "the multi-segment fixture must produce more than one leaf to exercise cross-leaf behaviour",
                    multiSegmentReader.leaves().size(),
                    greaterThan(1)
                );
                body.accept(multiSegmentReader);
            }
        }
    }

    private static void writeMultiSegmentIndex(Directory directory, boolean withVectors) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig(null).setMergePolicy(NoMergePolicy.INSTANCE);
        int segments = 4;
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int segment = 0; segment < segments; segment++) {
                for (int docId = segment; docId < NUM_DOCS; docId += segments) {
                    Document doc = new Document();
                    doc.add(new LongPoint(FIELD, docId));
                    if (withVectors) {
                        doc.add(new KnnFloatVectorField(VECTOR_FIELD, vectorForDoc(docId), VectorSimilarityFunction.EUCLIDEAN));
                    }
                    writer.addDocument(doc);
                }
                writer.commit();
            }
        }
    }

    private static Query denseRangeQuery() {
        return LongPoint.newRangeQuery(FIELD, 0L, DENSE_UPPER);
    }

    private static Query denseIndexOrDocValuesRangeQuery() {
        return new IndexOrDocValuesQuery(denseRangeQuery(), SortedNumericDocValuesField.newSlowRangeQuery(FIELD, 0L, DENSE_UPPER));
    }

    /** Wraps {@code fallback} the way the number and date mappers do when the index is sorted on the field. */
    private static Query indexSortRangeQuery(Query fallback) {
        return new IndexSortSortedNumericDocValuesRangeQuery(FIELD, 0L, DENSE_UPPER, fallback);
    }

    /** A single-segment index sorted on {@link #FIELD}, with one value per document or, if {@code multiValued}, two. */
    private static void withIndexSortedReader(boolean multiValued, CheckedConsumer<DirectoryReader, Exception> body) throws Exception {
        try (Directory sortedDirectory = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig(null).setIndexSort(
                new Sort(new SortedNumericSortField(FIELD, SortField.Type.LONG))
            );
            try (IndexWriter writer = new IndexWriter(sortedDirectory, config)) {
                for (int docId = 0; docId < NUM_DOCS; docId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint(FIELD, docId));
                    doc.add(new SortedNumericDocValuesField(FIELD, docId));
                    if (multiValued) {
                        doc.add(new LongPoint(FIELD, docId + NUM_DOCS));
                        doc.add(new SortedNumericDocValuesField(FIELD, docId + NUM_DOCS));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader sortedReader = DirectoryReader.open(sortedDirectory)) {
                body.accept(sortedReader);
            }
        }
    }

    /** Uses a breaker of its own: some tests call it more than once, and the peak must reflect only this search. */
    private void assertChargesThenReleases(Query query) throws IOException {
        TrackingCircuitBreaker freshBreaker = new TrackingCircuitBreaker(-1L);
        int hits = runSearch(query, freshBreaker);
        assertThat("the range must match documents so its scorer actually runs", hits, greaterThan(0));
        assertThat("the point-range scorer must charge execution RAM while it runs", freshBreaker.peak(), greaterThan(0L));
        assertThat("the per-leaf execution charge must be released once the leaf is scored", freshBreaker.getUsed(), equalTo(0L));
    }

    private int runSearch(Query query, CircuitBreaker breaker) throws IOException {
        return BreakerWeightTestUtils.runSearch(reader, query, breaker);
    }

    /** A searcher with a breaker installed and a {@link #denseRangeQuery} weight already built, ready to score. */
    private record DenseSearch(ContextIndexSearcher searcher, Weight weight) {}

    private static DenseSearch newDenseSearch(IndexReader reader, CircuitBreaker breaker) throws IOException {
        ContextIndexSearcher searcher = newContextIndexSearcher(reader);
        searcher.setCircuitBreaker(breaker);
        Weight weight = searcher.createWeight(searcher.rewrite(denseRangeQuery()), ScoreMode.COMPLETE_NO_SCORES, 1.0f);
        return new DenseSearch(searcher, weight);
    }
}
