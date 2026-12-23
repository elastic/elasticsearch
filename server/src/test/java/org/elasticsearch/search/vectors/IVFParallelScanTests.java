/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidIndexFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.QuantEncoding;
import org.elasticsearch.index.codec.vectors.diskbbq.TestIvfQueryConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.ContextIndexSearcher.LeafCharger;
import org.elasticsearch.search.vectors.AbstractIVFKnnVectorQuery.IVFCollectorManager;
import org.elasticsearch.search.vectors.AbstractIVFKnnVectorQuery.LeafInput;
import org.elasticsearch.test.ESTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.apache.lucene.index.VectorSimilarityFunction.DOT_PRODUCT;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;

public class IVFParallelScanTests extends ESTestCase {

    private static final String SLICE = "_slice";
    private static final int SKIPPER_INTERVAL = 4096; // docs per interval of Lucene's doc values skipper
    private static final BitSetProducer PARENTS = new QueryBitSetProducer(new TermQuery(new Term("docType", "_parent")));

    // lower than in production (search.vectors.ivf.parallel_scan.min_vectors_to_score_per_part), so that the leaves here can split
    private static final int MIN_VECTORS_TO_SCORE_PER_PART = 1_000;

    private static ExecutorService executor;

    @BeforeClass
    public static void startThreads() {
        executor = Executors.newFixedThreadPool(4);
    }

    @AfterClass
    public static void stopThreads() {
        terminate(executor);
        executor = null;
    }

    /** Cases are (vectors to score per leaf, tasks) -> parts per leaf. The vectors are in multiples of the fewest a part may score. */
    public void testPartsPerLeaf() {
        assertParts(new long[] { 72 }, 8, 8); // a part per task
        assertParts(new long[] { 72 }, 16, 10); // no part under 10% of the shard's scoring
        assertParts(new long[] { 72 }, 1, 1);
        assertParts(new long[] { 71, 1 }, 8, 8, 1); // 7.9 tasks' worth is rounded up
        assertParts(new long[] { 25, 25, 25, 5 }, 8, 3, 3, 2, 1); // 2.5 tasks' worth each: never more parts than tasks
        assertParts(new long[] { 15, 85 }, 16, 1, 8); // 8.5 tasks' worth: nine parts would each hold under 10%
        assertParts(new long[] { 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10 }, 8, ones(12)); // under a task's worth: whole
        assertParts(new long[] { 40, 20, 10, 5, 2, 1 }, 4, 2, 1, 1, 1, 1, 1);
        assertParts(new long[] { 1 }, 8, 1); // no part under the fewest vectors a part may score
        assertParts(new long[] { 5 }, 8, 5);
        assertParts(new long[] { 5, 1 }, 8, 5, 1);
        long min = MIN_VECTORS_TO_SCORE_PER_PART;
        boolean[] splittable = { true };
        assertThat(IVFParallelScan.partsPerLeaf(new long[] { 2 * min - 1 }, splittable, 8, min), equalTo(new int[] { 1 }));
        assertThat(IVFParallelScan.partsPerLeaf(new long[] { 2 * min }, splittable, 8, min), equalTo(new int[] { 2 }));
        assertThat(IVFParallelScan.partsPerLeaf(new long[] { 3 * min - 1 }, splittable, 8, min), equalTo(new int[] { 2 }));
        // a leaf on its own holds all of the shard's scoring: ten parts of 10% each, whatever the number of vectors
        assertThat(IVFParallelScan.partsPerLeaf(new long[] { 138_579 }, splittable, 16, min), equalTo(new int[] { 10 }));
        // a leaf that cannot be split is searched whole, and leaves the others their share
        assertThat(
            IVFParallelScan.partsPerLeaf(new long[] { 4 * min, 4 * min }, new boolean[] { false, true }, 8, min),
            equalTo(new int[] { 1, 4 })
        );
    }

    public void testParallelScanAtLeastMatchesPerLeafSearch() throws IOException {
        int dims = randomIntBetween(8, 32);
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, randomConfig())) {
            for (int leaf = 0, leaves = randomIntBetween(1, 6); leaf < leaves; leaf++) {
                // the first leaf is big enough to be split, at a visit ratio of 0.3 or more
                int docs = leaf == 0 ? vectorsToSplit(0.3f) + randomInt(5_000) : randomIntBetween(10, 1_500);
                for (int i = 0; i < docs; i++) {
                    Document doc = new Document();
                    doc.add(floatField(dims));
                    doc.add(new StringField("tag", randomFrom("a", "b", "c"), Field.Store.NO));
                    if (randomInt(99) == 0) {
                        doc.add(new StringField("rare", "yes", Field.Store.NO));
                    }
                    writer.addDocument(doc);
                }
                writer.flush();
            }
            if (randomBoolean()) {
                writer.deleteDocuments(new Term("tag", "c")); // without merges, the leaves keep them as deleted docs
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (int q = 0; q < 30; q++) { // see assertParallelScanAtLeastMatchesPerLeaf
                    searchWith(reader, randomBoolean(), query(randomVector(dims), 10, null, randomFrom(0f, 0.05f, 0.5f)));
                }
                assertThat(splitsALeaf(reader, query(randomVector(dims), 10, null, 0.3f)), is(true));
                for (int q = 0; q < 10; q++) {
                    int k = randomIntBetween(1, 50);
                    float visitRatio = randomFrom(0f, 0.05f, 0.3f, 0.5f);
                    assertParallelScanAtLeastMatchesPerLeaf(reader, query(randomVector(dims), k, randomFilter(), visitRatio));
                }
            }
        }
    }

    /**
     * The plan of a split leaf is charged to the request circuit breaker and released once the leaf is collected, whether its parts
     * share quantized queries (ES970, ESNext) or not (ES950). If the breaker refuses, the leaf is searched whole and the hits are
     * as good.
     */
    public void testPlansAreChargedToTheRequestBreaker() throws IOException {
        int centroidsPerParent = randomIntBetween(2, 8);
        for (KnnVectorsFormat format : List.of(
            new ES950DiskBBQVectorsFormat(64, centroidsPerParent),
            new ES970DiskBBQVectorsFormat(64, centroidsPerParent, null),
            new ESNextDiskBBQVectorsFormat(64, centroidsPerParent, null)
        )) {
            int dims = randomIntBetween(8, 32);
            try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config(format))) {
                for (int i = 0, docs = vectorsToSplit(0.3f) + randomInt(5_000); i < docs; i++) {
                    Document doc = new Document();
                    doc.add(floatField(dims));
                    doc.add(new StringField("tag", randomFrom("a", "b", "c"), Field.Store.NO));
                    if (randomInt(99) == 0) {
                        doc.add(new StringField("rare", "yes", Field.Store.NO));
                    }
                    writer.addDocument(doc);
                }
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    for (int q = 0; q < 10; q++) {
                        float visitRatio = randomFrom(0.3f, 0.5f);
                        AbstractIVFKnnVectorQuery query = query(randomVector(dims), randomIntBetween(1, 50), randomFilter(), visitRatio);
                        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
                        searchWith(reader, true, query, breaker);
                        assertThat(format.getName() + " charged while searching", breaker.peak(), greaterThan(0L));
                        assertThat(format.getName() + " released after searching", breaker.getUsed(), equalTo(0L));
                        assertParallelScanAtLeastMatchesPerLeaf(reader, query, new TrackingCircuitBreaker(0));
                    }
                }
            }
        }
    }

    /**
     * A leaf whose plan the breaker refuses is searched whole with the docs the plan accepted: a filter charged to the breaker,
     * such as a point range, is charged as often as without the parallel scan, not once more for the whole search.
     */
    public void testARefusedLeafChargesItsFilterOnce() throws IOException {
        int dims = randomIntBetween(8, 32);
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, randomConfig())) {
            for (int i = 0, docs = vectorsToSplit(0.3f) + randomInt(5_000); i < docs; i++) {
                Document doc = new Document();
                doc.add(floatField(dims));
                doc.add(new IntPoint("n", randomInt(99)));
                writer.addDocument(doc);
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (int q = 0; q < 10; q++) {
                    Query filter = IntPoint.newRangeQuery("n", 0, randomIntBetween(10, 60));
                    AbstractIVFKnnVectorQuery query = query(randomVector(dims), randomIntBetween(1, 50), filter, randomFrom(0.3f, 0.5f));
                    // no query cache: a cached filter is not charged again
                    PlanRefusingBreaker alone = new PlanRefusingBreaker();
                    searchWith(reader, false, query, alone, null);
                    PlanRefusingBreaker refusing = new PlanRefusingBreaker();
                    searchWith(reader, true, query, refusing, null);
                    assertThat("a plan was refused", refusing.plansRefused.get(), greaterThan(0));
                    assertThat("the filter is charged", alone.otherCharges.get(), greaterThan(0));
                    assertThat("the filter is charged as often", refusing.otherCharges.get(), equalTo(alone.otherCharges.get()));
                    assertThat("released after searching", refusing.getUsed(), equalTo(0L));
                }
            }
        }
    }

    /**
     * A query for one slice splits a leaf by the slice's share of it, and searches only the slice. Float or byte vectors, nested
     * or not: each run picks one.
     */
    public void testAQueryForOneSliceAtLeastMatchesPerLeafSearch() throws IOException {
        int dims = randomIntBetween(8, 32);
        boolean bytes = randomBoolean();
        boolean nested = randomBoolean();
        Supplier<Field> vectorField = bytes ? () -> byteField(dims) : () -> floatField(dims);
        try (Directory dir = newDirectory()) {
            // slice 0 is most of the first leaf, and is split even if read a skipper interval short; the last leaf has none of it
            int[][] vectorsPerSlice = { { vectorsToSplit(0.5f) + SKIPPER_INTERVAL, 600, 400 }, { 300, 500 }, { 0, 200, 300 } };
            indexSlicedLeaves(dir, vectorField, nested, randomBoolean(), vectorsPerSlice);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                BytesRef slice0 = new BytesRef("slice0");
                // posting lists are per slice: a small search of slice 0 visits few of its vectors
                AbstractIVFKnnVectorQuery smallSearch = oneSliceQuery(bytes, nested, dims, 10, null, 0.05f, slice0);
                searchWith(reader, false, smallSearch);
                assertThat("vectors visited", smallSearch.totalVectorOps(), lessThan((long) vectorsPerSlice[0][0] / 2));
                // and a big one splits the first leaf
                assertThat(splitsALeaf(reader, oneSliceQuery(bytes, nested, dims, 10, null, 0.5f, slice0)), is(true));

                for (int q = 0; q < 50; q++) {
                    BytesRef slice = new BytesRef("slice" + (randomBoolean() ? 0 : randomIntBetween(1, 2)));
                    float visitRatio = randomFrom(0f, 0.05f, 0.5f, 0.5f);
                    int k = randomIntBetween(1, 50);
                    AbstractIVFKnnVectorQuery query = oneSliceQuery(bytes, nested, dims, k, randomFilter(), visitRatio, slice);
                    if (q < 30) {
                        searchWith(reader, randomBoolean(), query); // see assertParallelScanAtLeastMatchesPerLeaf
                    } else {
                        assertParallelScanAtLeastMatchesPerLeaf(reader, query);
                    }
                }
            }
        }
    }

    /** A query for one slice, on a new random vector. */
    private static AbstractIVFKnnVectorQuery oneSliceQuery(
        boolean bytes,
        boolean nested,
        int dims,
        int k,
        Query filter,
        float visitRatio,
        BytesRef slice
    ) {
        if (bytes) {
            byte[] vector = randomBytes(dims);
            return nested
                ? new DiversifyingChildrenIVFKnnByteSlicedVectorQuery(
                    "v",
                    vector,
                    k,
                    k,
                    filter,
                    PARENTS,
                    visitRatio,
                    resolver(),
                    SLICE,
                    slice
                )
                : new IVFKnnByteSlicedVectorQuery("v", vector, k, k, filter, visitRatio, resolver(), SLICE, slice);
        }
        float[] vector = randomVector(dims);
        return nested
            ? new DiversifyingChildrenIVFKnnFloatSlicedVectorQuery("v", vector, k, k, filter, PARENTS, visitRatio, resolver(), SLICE, slice)
            : new IVFKnnFloatSlicedVectorQuery("v", vector, k, k, filter, visitRatio, resolver(), SLICE, slice);
    }

    /** One leaf per entry, with that many vectors per slice. Only the first, a merged one, keeps posting lists per slice. */
    private static void indexSlicedLeaves(
        Directory dir,
        Supplier<Field> vectorField,
        boolean nested,
        boolean deletes,
        int[]... vectorsPerSlice
    ) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig().setCodec(
            TestUtil.alwaysKnnVectorsFormat(new ESNextDiskBBQVectorsFormat(64, 4, SLICE))
        ).setIndexSort(new Sort(new SortField(SLICE, SortField.Type.STRING, false, SortField.STRING_LAST))).setRAMBufferSizeMB(256);
        if (nested) {
            config.setParentField(Engine.ROOT_DOC_FIELD_NAME);
        }
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int leaf = 0; leaf < vectorsPerSlice.length; leaf++) {
                int flushes = leaf == 0 ? 2 : 1;
                for (int flush = 0; flush < flushes; flush++) {
                    for (int slice = 0; slice < vectorsPerSlice[leaf].length; slice++) {
                        int vectors = vectorsPerSlice[leaf][slice];
                        int inThisFlush = flush == 0 ? vectors / flushes : vectors - vectors / flushes;
                        addSliceDocs(writer, vectorField, nested, deletes, slice, inThisFlush);
                    }
                    writer.flush();
                }
                if (leaf == 0) {
                    writer.forceMerge(1);
                    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE); // every later flush stays a leaf
                }
            }
            writer.deleteDocuments(new Term("gone", "yes")); // without merges, the leaves keep them as deleted docs
        }
    }

    /** With {@code nested}, up to three vectors share a parent. With {@code deletes}, about one doc in twenty is deleted. */
    private static void addSliceDocs(
        IndexWriter writer,
        Supplier<Field> vectorField,
        boolean nested,
        boolean deletes,
        int slice,
        int vectors
    ) throws IOException {
        BytesRef sliceKey = SliceIndexing.encodeSliceKey("slice" + slice);
        List<Document> block = new ArrayList<>();
        for (int i = 0; i < vectors; i++) {
            Document doc = new Document();
            doc.add(SortedDocValuesField.indexedField(SLICE, sliceKey));
            doc.add(vectorField.get());
            doc.add(new StringField("tag", randomFrom("a", "b", "c"), Field.Store.NO));
            if (randomInt(49) == 0) {
                doc.add(new StringField("rare", "yes", Field.Store.NO));
            }
            if (deletes && randomInt(19) == 0) {
                doc.add(new StringField("gone", "yes", Field.Store.NO));
            }
            if (nested == false) {
                writer.addDocument(doc);
                continue;
            }
            block.add(doc);
            if (block.size() == 3 || i == vectors - 1) {
                Document parent = new Document();
                parent.add(SortedDocValuesField.indexedField(SLICE, sliceKey));
                parent.add(new StringField("docType", "_parent", Field.Store.NO));
                block.add(parent);
                writer.addDocuments(block);
                block.clear();
            }
        }
    }

    /** The fewest vectors with which a leaf is split in two at this visit ratio: ten parts' worth, and two parts' to score. */
    private static int vectorsToSplit(float visitRatio) {
        return (int) Math.max(10L * MIN_VECTORS_TO_SCORE_PER_PART, Math.ceil(MIN_VECTORS_TO_SCORE_PER_PART / visitRatio));
    }

    private static IndexWriterConfig randomConfig() {
        return config(new ES950DiskBBQVectorsFormat(64, randomIntBetween(2, 8)));
    }

    private static IndexWriterConfig config(KnnVectorsFormat format) {
        return newIndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format))
            .setMergePolicy(NoMergePolicy.INSTANCE)
            .setRAMBufferSizeMB(256)
            .setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);
    }

    private static Field floatField(int dims) {
        return new KnnFloatVectorField("v", randomVector(dims), DOT_PRODUCT);
    }

    private static Field byteField(int dims) {
        return new KnnByteVectorField("v", randomBytes(dims), DOT_PRODUCT);
    }

    private static float[] randomVector(int dims) {
        return VectorTestUtils.randomNormalizedFloatVector(dims);
    }

    private static byte[] randomBytes(int dims) {
        return VectorTestUtils.randomByteVector(dims);
    }

    /** No filter, one that keeps a third of the docs, or one that keeps few. */
    private static Query randomFilter() {
        return randomFrom(Arrays.asList(null, new TermQuery(new Term("tag", "a")), new TermQuery(new Term("rare", "yes"))));
    }

    private static IVFKnnFloatVectorQuery query(float[] vector, int k, Query filter, float visitRatio) {
        return new IVFKnnFloatVectorQuery("v", vector, k, k, filter, visitRatio, resolver());
    }

    private static TestIvfQueryConfigResolver resolver() {
        return new TestIvfQueryConfigResolver(CentroidIndexFormat.FLAT, QuantEncoding.ONE_BIT_4BIT_QUERY, false, 1.0f);
    }

    /** Searches with the ContextIndexSearcher Elasticsearch uses. */
    private static TopDocs searchWith(DirectoryReader reader, boolean parallelScan, AbstractIVFKnnVectorQuery query) throws IOException {
        return searchWith(reader, parallelScan, query, null);
    }

    /** Searches with the ContextIndexSearcher Elasticsearch uses, with the given request circuit breaker. */
    private static TopDocs searchWith(
        DirectoryReader reader,
        boolean parallelScan,
        AbstractIVFKnnVectorQuery query,
        @Nullable CircuitBreaker breaker
    ) throws IOException {
        return searchWith(reader, parallelScan, query, breaker, IndexSearcher.getDefaultQueryCache());
    }

    /** Same as {@link #searchWith(DirectoryReader, boolean, AbstractIVFKnnVectorQuery, CircuitBreaker)}, with the given query cache. */
    private static TopDocs searchWith(
        DirectoryReader reader,
        boolean parallelScan,
        AbstractIVFKnnVectorQuery query,
        @Nullable CircuitBreaker breaker,
        @Nullable QueryCache queryCache
    ) throws IOException {
        ContextIndexSearcher searcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            queryCache,
            IndexSearcher.getDefaultQueryCachingPolicy(),
            randomBoolean(),
            executor,
            4,
            1
        );
        searcher.setIvfParallelScan(parallelScan, MIN_VECTORS_TO_SCORE_PER_PART);
        searcher.setCircuitBreaker(breaker);
        return searcher.search(query, query.k);
    }

    private static boolean splitsALeaf(DirectoryReader reader, AbstractIVFKnnVectorQuery query) throws IOException {
        IVFCollectorManager manager = new IVFCollectorManager(10, null, QueryTransformCache.NONE);
        List<LeafInput> inputs = new ArrayList<>();
        for (LeafReaderContext leaf : reader.leaves()) {
            inputs.add(new LeafInput(leaf, manager, false));
        }
        return new IVFParallelScan(query, null, query.providedVisitRatio, inputs, 4, MIN_VECTORS_TO_SCORE_PER_PART, LeafCharger.NONE)
            .splitsALeaf();
    }

    /**
     * The parts of a split leaf may visit a few more posting lists than a search on its own, never fewer: the hits are at least as
     * good. Compiled and interpreted code can round a float sum differently, so the tests search a while before comparing, and a
     * worse result only counts if the search without the parallel scan, run again, agrees with itself.
     */
    private static void assertParallelScanAtLeastMatchesPerLeaf(DirectoryReader reader, AbstractIVFKnnVectorQuery query)
        throws IOException {
        assertParallelScanAtLeastMatchesPerLeaf(reader, query, null);
    }

    /** Same as {@link #assertParallelScanAtLeastMatchesPerLeaf(DirectoryReader, AbstractIVFKnnVectorQuery)}, with the given breaker. */
    private static void assertParallelScanAtLeastMatchesPerLeaf(
        DirectoryReader reader,
        AbstractIVFKnnVectorQuery query,
        @Nullable CircuitBreaker breaker
    ) throws IOException {
        for (int attempt = 0; attempt < 5; attempt++) {
            Hits perLeaf = hits(reader, false, query, null);
            Hits parallel = hits(reader, true, query, breaker);
            if (parallel.atLeastAsGoodAs(perLeaf) || perLeaf.equals(hits(reader, false, query, null))) {
                assertThat(parallel + " is worse than " + perLeaf, parallel.atLeastAsGoodAs(perLeaf), is(true));
                return;
            }
        }
        fail("the search without a parallel scan never returned the same hits twice in a row");
    }

    /** Refuses the plans of split leaves and counts the other charges, which are the filter's. */
    private static final class PlanRefusingBreaker extends TrackingCircuitBreaker {
        private final AtomicInteger plansRefused = new AtomicInteger();
        private final AtomicInteger otherCharges = new AtomicInteger();

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (label.equals(IVFParallelScan.BREAKER_LABEL)) {
                plansRefused.incrementAndGet();
                circuitBreak(label, bytes);
            }
            otherCharges.incrementAndGet();
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    private record Hits(long vectorOps, List<Integer> docs, List<Float> scores) {
        /** Having scored at least as many vectors, as many hits or more, each scoring at least as well as the other's at its rank. */
        boolean atLeastAsGoodAs(Hits other) {
            if (vectorOps < other.vectorOps || scores.size() < other.scores.size()) {
                return false;
            }
            for (int rank = 0; rank < other.scores.size(); rank++) {
                if (scores.get(rank) < other.scores.get(rank)) {
                    return false;
                }
            }
            return true;
        }
    }

    private static Hits hits(
        DirectoryReader reader,
        boolean parallelScan,
        AbstractIVFKnnVectorQuery query,
        @Nullable CircuitBreaker breaker
    ) throws IOException {
        List<Integer> docs = new ArrayList<>();
        List<Float> scores = new ArrayList<>();
        for (ScoreDoc hit : searchWith(reader, parallelScan, query, breaker).scoreDocs) {
            docs.add(hit.doc);
            scores.add(hit.score);
        }
        // a doc's SOAR copies are in two posting lists, which the parts of a leaf may both visit
        assertThat("a doc is a hit once, parallel scan " + parallelScan + ": " + docs, Set.copyOf(docs), hasSize(docs.size()));
        return new Hits(query.totalVectorOps(), docs, scores);
    }

    /** Every leaf can be split. The vectors to score are given in multiples of the fewest a part may score. */
    private static void assertParts(long[] vectorsToScoreInParts, int maxParallelTasks, int... expected) {
        long[] estimatedVectorsToScore = Arrays.stream(vectorsToScoreInParts).map(parts -> parts * MIN_VECTORS_TO_SCORE_PER_PART).toArray();
        boolean[] splittable = new boolean[estimatedVectorsToScore.length];
        Arrays.fill(splittable, true);
        assertThat(
            IVFParallelScan.partsPerLeaf(estimatedVectorsToScore, splittable, maxParallelTasks, MIN_VECTORS_TO_SCORE_PER_PART),
            equalTo(expected)
        );
    }

    private static int[] ones(int n) {
        int[] ones = new int[n];
        Arrays.fill(ones, 1);
        return ones;
    }
}
