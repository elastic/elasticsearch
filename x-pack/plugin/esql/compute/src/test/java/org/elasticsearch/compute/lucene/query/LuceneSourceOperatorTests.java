/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CheckedIntConsumer;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.Bits;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.UnfinishedSlices;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorTests;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.operator.SinkOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitiveTests;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.SourceOperatorTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.cache.query.TrivialQueryCachingPolicy;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.hamcrest.Matcher;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class LuceneSourceOperatorTests extends SourceOperatorTestCase {
    private static final MappedFieldType S_FIELD = new NumberFieldMapper.NumberFieldType("s", NumberFieldMapper.NumberType.LONG);

    @ParametersFactory(argumentFormatting = "%s %s")
    public static Iterable<Object[]> parameters() {
        List<Object[]> parameters = new ArrayList<>();
        for (TestCase c : TestCase.values()) {
            for (boolean scoring : new boolean[] { false, true }) {
                parameters.add(new Object[] { c, scoring });
            }
        }
        return parameters;
    }

    public enum TestCase {
        MATCH_ALL {
            @Override
            List<LuceneSliceQueue.QueryAndTags> queryAndExtra() {
                return List.of(new LuceneSliceQueue.QueryAndTags(Queries.ALL_DOCS_INSTANCE, List.of()));
            }

            @Override
            void checkPages(int numDocs, int limit, int maxPageSize, List<Page> results) {
                int maxPages = Math.min(numDocs, limit);
                int minPages = (int) Math.ceil((double) maxPages / maxPageSize);
                assertThat(results, hasSize(both(greaterThanOrEqualTo(minPages)).and(lessThanOrEqualTo(maxPages))));
            }

            @Override
            int numResults(int numDocs) {
                return numDocs;
            }
        },
        MATCH_0 {
            @Override
            List<LuceneSliceQueue.QueryAndTags> queryAndExtra() {
                return List.of(new LuceneSliceQueue.QueryAndTags(SortedNumericDocValuesField.newSlowExactQuery("s", 0), List.of()));
            }

            @Override
            void checkPages(int numDocs, int limit, int maxPageSize, List<Page> results) {
                assertThat(results, hasSize(both(greaterThanOrEqualTo(0)).and(lessThanOrEqualTo(1))));
            }

            @Override
            int numResults(int numDocs) {
                return Math.min(numDocs, 1);
            }
        },
        MATCH_0_AND_1 {
            @Override
            List<LuceneSliceQueue.QueryAndTags> queryAndExtra() {
                return List.of(
                    new LuceneSliceQueue.QueryAndTags(SortedNumericDocValuesField.newSlowExactQuery("s", 0), List.of(123)),
                    new LuceneSliceQueue.QueryAndTags(SortedNumericDocValuesField.newSlowExactQuery("s", 1), List.of(456))
                );
            }

            @Override
            void checkPages(int numDocs, int limit, int maxPageSize, List<Page> results) {
                assertThat(results, hasSize(Math.min(numDocs, 2)));
                if (results.isEmpty() == false) {
                    Page page = results.get(0);
                    IntBlock extra = page.getBlock(page.getBlockCount() - 2);
                    assertThat(extra.asVector().isConstant(), equalTo(true));
                    assertThat(extra.getInt(0), equalTo(123));
                    if (results.size() > 1) {
                        page = results.get(1);
                        extra = page.getBlock(page.getBlockCount() - 2);
                        assertThat(extra.asVector().isConstant(), equalTo(true));
                        assertThat(extra.getInt(0), equalTo(456));
                    }
                }
            }

            @Override
            int numResults(int numDocs) {
                return Math.min(numDocs, 2);
            }
        },
        LTE_100_GT_100 {
            @Override
            List<LuceneSliceQueue.QueryAndTags> queryAndExtra() {
                return List.of(
                    new LuceneSliceQueue.QueryAndTags(SortedNumericDocValuesField.newSlowRangeQuery("s", 0, 100), List.of(123)),
                    new LuceneSliceQueue.QueryAndTags(SortedNumericDocValuesField.newSlowRangeQuery("s", 101, Long.MAX_VALUE), List.of(456))
                );
            }

            @Override
            void checkPages(int numDocs, int limit, int maxPageSize, List<Page> results) {
                MATCH_ALL.checkPages(numDocs, limit, maxPageSize, results);
                for (Page page : results) {
                    IntBlock extra = page.getBlock(page.getBlockCount() - 2);
                    LongBlock data = page.getBlock(page.getBlockCount() - 1);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        assertThat(extra.getInt(p), equalTo(data.getLong(p) <= 100 ? 123 : 456));
                    }
                }
            }

            @Override
            int numResults(int numDocs) {
                return numDocs;
            }
        };

        abstract List<LuceneSliceQueue.QueryAndTags> queryAndExtra();

        abstract void checkPages(int numDocs, int limit, int maxPageSize, List<Page> results);

        abstract int numResults(int numDocs);

        void assertSourceOperator(LuceneSourceOperator sourceOperator) {
            for (int shard = 0; shard < sourceOperator.refCounteds.size(); shard++) {
                var shardContext = sourceOperator.getSliceQueue().shardContext(shard);
                if (shardContext.searcher().getIndexReader().maxDoc() > 0) {
                    assertThat(shardContext.stats().stats().getTotal().getSearchLoadRate(), greaterThan(0d));
                } else {
                    assertThat(shardContext.stats().stats().getTotal().getSearchLoadRate(), equalTo(0d));
                }
            }
        }
    }

    private final TestCase testCase;
    /**
     * Do we enable scoring? We don't check the score in this test, but
     * it's nice to make sure everything else works with scoring enabled.
     */
    private final boolean scoring;

    private Directory directory = newDirectory();
    private IndexReader reader;

    /** The shard context of the last factory {@link #simple} built. */
    private MockShardContext shardContext;

    public LuceneSourceOperatorTests(TestCase testCase, boolean scoring) {
        this.testCase = testCase;
        this.scoring = scoring;
    }

    @After
    public void closeIndex() throws IOException {
        IOUtils.close(reader, directory);
    }

    @Override
    protected LuceneSourceOperator.Factory simple(SimpleOptions options) {
        return simple(randomFrom(DataPartitioning.values()), between(1, 10_000), 100, scoring);
    }

    private LuceneSourceOperator.Factory simple(DataPartitioning dataPartitioning, int numDocs, int limit, boolean scoring) {
        try {
            reader = simpleReader(directory, numDocs, Math.max(1, numDocs / 10));
            IndexSearcher searcher = new IndexSearcher(reader);
            int count = 0;
            for (LuceneSliceQueue.QueryAndTags q : testCase.queryAndExtra()) {
                count += searcher.count(q.query());
            }
            assertThat(count, equalTo(testCase.numResults(numDocs)));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        MockShardContext ctx = new MockShardContext(reader, 0);
        shardContext = ctx;
        Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction = c -> testCase.queryAndExtra();
        int maxPageSize = between(10, Math.max(10, numDocs));
        int taskConcurrency = randomIntBetween(1, 4);
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(ctx),
            queryFunction,
            dataPartitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            taskConcurrency,
            maxPageSize,
            limit,
            scoring,
            () -> 0L,
            LuceneSliceQueue.MIN_DOCS_PER_SLICE,
            QueryWarnings.EMIT
        );
    }

    static IndexReader simpleReader(Directory directory, int numDocs, int commitEvery) throws IOException {
        try (
            RandomIndexWriter writer = new RandomIndexWriter(
                random(),
                directory,
                newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE)
            )
        ) {
            for (int d = 0; d < numDocs; d++) {
                List<IndexableField> doc = new ArrayList<>();
                doc.add(new SortedNumericDocValuesField("s", d));
                writer.addDocument(doc);
                if (d % commitEvery == 0) {
                    writer.commit();
                }
            }
            return writer.getReader();
        }
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return matchesRegex("LuceneSourceOperator\\[shards = \\[test], maxPageSize = \\d+, remainingDocs = \\d+]");
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return matchesRegex(
            "LuceneSourceOperator\\["
                + "dataPartitioning = (AUTO|DOC|SHARD|SEGMENT), "
                + "maxPageSize = \\d+, "
                + "limit = 100, "
                + "needsScore = (true|false)]"
        );
    }

    public void testAutoPartitioning() {
        testSimple(DataPartitioning.AUTO);
    }

    public void testShardPartitioning() {
        testSimple(DataPartitioning.SHARD);
    }

    public void testSegmentPartitioning() {
        testSimple(DataPartitioning.SEGMENT);
    }

    public void testDocPartitioning() {
        testSimple(DataPartitioning.DOC);
    }

    private void testSimple(DataPartitioning partitioning) {
        int size = between(1_000, 20_000);
        int limit = between(10, size);
        testSimple(driverContext(), partitioning, size, limit);
    }

    public void testEarlyTermination() {
        int numDocs = between(1_000, 20_000);
        int limit = between(0, numDocs * 2);
        LuceneSourceOperator.Factory factory = simple(randomFrom(DataPartitioning.values()), numDocs, limit, scoring);
        int taskConcurrency = factory.taskConcurrency();
        final AtomicInteger receivedRows = new AtomicInteger();
        List<SourceOperator> sources = new ArrayList<>();
        List<Driver> drivers = new ArrayList<>();
        for (int i = 0; i < taskConcurrency; i++) {
            DriverContext driverContext = driverContext();
            SourceOperator sourceOperator = factory.get(driverContext);
            sources.add(sourceOperator);
            SinkOperator sinkOperator = new PageConsumerOperator(p -> {
                receivedRows.addAndGet(p.getPositionCount());
                p.releaseBlocks();
            });
            Driver driver = new Driver(
                "driver" + i,
                "test",
                "cluster",
                "node",
                0,
                0,
                driverContext,
                () -> "test",
                sourceOperator,
                List.of(),
                sinkOperator,
                TimeValue.timeValueNanos(1),
                () -> {}
            );
            drivers.add(driver);
        }
        new TestDriverRunner().testDriverStatuses(randomBoolean()).run(drivers);
        for (SourceOperator source : sources) {
            logger.info("source status {}", source.status());
        }
        logger.info(
            "{} received={} limit={} numResults={}",
            factory.dataPartitioning,
            receivedRows.get(),
            limit,
            testCase.numResults(numDocs)
        );
        assertThat(receivedRows.get(), equalTo(Math.min(limit, testCase.numResults(numDocs))));
        // stopping at the limit leaves slices nobody read, and they count as read once the drivers are done
        assertThat(shardContext.unfinishedSlices(), equalTo(0));
    }

    public void testEmpty() {
        testSimple(driverContext(), randomFrom(DataPartitioning.values()), 0, between(10, 10_000));
    }

    public void testEmptyWithCranky() {
        try {
            testSimple(crankyDriverContext(), randomFrom(DataPartitioning.values()), 0, between(10, 10_000));
            logger.info("cranky didn't break");
        } catch (CircuitBreakingException e) {
            logger.info("broken", e);
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
    }

    public void testAutoPartitioningWithCranky() {
        testWithCranky(DataPartitioning.AUTO);
    }

    public void testShardPartitioningWithCranky() {
        testWithCranky(DataPartitioning.SHARD);
    }

    public void testSegmentPartitioningWithCranky() {
        testWithCranky(DataPartitioning.SEGMENT);
    }

    public void testDocPartitioningWithCranky() {
        testWithCranky(DataPartitioning.DOC);
    }

    private void testWithCranky(DataPartitioning partitioning) {
        int size = between(1_000, 20_000);
        int limit = between(10, size);
        try {
            testSimple(crankyDriverContext(), partitioning, size, limit);
            logger.info("cranky didn't break");
        } catch (CircuitBreakingException e) {
            logger.info("broken", e);
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
    }

    private void testSimple(DriverContext ctx, DataPartitioning partitioning, int numDocs, int limit) {
        LuceneSourceOperator.Factory factory = simple(partitioning, numDocs, limit, scoring);
        Operator.OperatorFactory readS = ValuesSourceReaderOperatorTests.factory(reader, S_FIELD, ElementType.LONG);

        List<Page> results = new ArrayList<>();

        LuceneSourceOperator sourceOperator = (LuceneSourceOperator) factory.get(ctx);
        new TestDriverRunner().run(
            TestDriverFactory.create(ctx, sourceOperator, List.of(readS.get(ctx)), new TestResultPageSinkOperator(results::add))
        );
        OperatorTestCase.assertDriverContext(ctx);

        for (Page page : results) {
            assertThat(page.getPositionCount(), lessThanOrEqualTo(factory.maxPageSize()));
        }
        assertAllRefCountedSameInstance(results);

        for (Page page : results) {
            LongBlock sBlock = page.getBlock(initialBlockIndex(page));
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertThat(sBlock.getLong(sBlock.getFirstValueIndex(p)), both(greaterThanOrEqualTo(0L)).and(lessThan((long) numDocs)));
            }
        }

        testCase.checkPages(numDocs, limit, factory.maxPageSize(), results);
        int count = results.stream().mapToInt(Page::getPositionCount).sum();
        logger.info("{} received={} limit={} numResults={}", factory.dataPartitioning, count, limit, testCase.numResults(numDocs));
        assertThat(count, equalTo(Math.min(limit, testCase.numResults(numDocs))));
        testCase.assertSourceOperator(sourceOperator);
    }

    /**
     * Simulates the production {@code TopNOperator → SharedMinCompetitive → LuceneSourceOperator}
     * side channel by publishing a competitive bound directly, then verifies that
     * {@link MinCompetitiveQuery} narrows Lucene collection via {@code competitiveIterator}.
     */
    public void testMinCompetitiveSkipsDocumentsWithDirectBound() throws IOException {
        int numDocs = 1_000;
        int limit = 100;
        int maxPageSize = 50;
        // Top-10 DESC over s = 0..999 would publish 990 as the worst kept value; docs with s >= 990
        // are the only ones still competitive.
        long minCompetitiveBound = numDocs - 10;

        reader = simpleReader(directory, numDocs, /* commitEvery */ 50);
        ShardContext ctx = new MockShardContext(reader, 0);

        SharedMinCompetitive.Supplier minCompetitiveSupplier = timestampDescMinCompetitiveSupplier(driverContext().blockFactory());
        SharedMinCompetitiveTests.offerLongDesc(driverContext().blockFactory(), minCompetitiveSupplier, minCompetitiveBound);

        MinCompetitiveQuery.Factory minCompetitiveFactory = new MinCompetitiveQuery.Factory(minCompetitiveSupplier, (ignored, page) -> {
            LongBlock block = page.getBlock(0);
            long bound = block.getLong(0);
            return SortedNumericDocValuesField.newSlowRangeQuery("s", bound, Long.MAX_VALUE);
        });

        LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(ctx),
            ignored -> TestCase.MATCH_ALL.queryAndExtra(),
            DataPartitioning.SHARD,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            maxPageSize,
            limit,
            false,
            () -> 0L,
            LuceneSliceQueue.MIN_DOCS_PER_SLICE,
            QueryWarnings.EMIT,
            minCompetitiveFactory
        );

        DriverContext driverContext = driverContext();
        List<Page> results = new ArrayList<>();
        LuceneSourceOperator sourceOperator = (LuceneSourceOperator) factory.get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, sourceOperator, List.of(), new TestResultPageSinkOperator(results::add))
        );
        OperatorTestCase.assertDriverContext(driverContext);

        int collectedRows = results.stream().mapToInt(Page::getPositionCount).sum();
        assertThat(collectedRows, equalTo(10));
        assertThat(collectedRows, lessThan(limit));

        LuceneSourceOperator.Status status = (LuceneSourceOperator.Status) sourceOperator.status();
        MinCompetitiveQuery.Status minCompetitive = status.minCompetitive();
        assertThat(minCompetitive, notNullValue());
        assertThat(minCompetitive.greaterThanMinCompetitive(), greaterThan(0));
        assertThat(minCompetitive.updateInvocations(), greaterThan(0));

        for (Page page : results) {
            page.releaseBlocks();
        }
        SharedMinCompetitive channel = minCompetitiveSupplier.get();
        channel.close();
        channel.close();
    }

    /**
     * Two operators share one {@link org.elasticsearch.compute.operator.Limiter}. Operator A buffers fewer than {@code minPageSize}
     * docs from the sparse {@code [0,100]} slice (already charged to the limiter) while operator B drains the rest of the limit;
     * A must still emit its buffered docs instead of reporting itself finished, otherwise the query returns fewer rows than LIMIT.
     */
    public void testBufferedDocsEmittedWhenSiblingDrainsLimiter() throws IOException {
        int maxPageSize = 400;
        int limit = 1103;
        // segments: {0}, {1..2000}, {2001..3999} - segment 1 is wider than maxPageSize so the 100 matches of [0,100] stay buffered
        reader = readerWithCommitsAfter(directory, 4000, 0, 2000);
        ShardContext ctx = new MockShardContext(reader, 0);
        LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(ctx),
            ignored -> TestCase.LTE_100_GT_100.queryAndExtra(),
            DataPartitioning.SHARD,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            2,
            maxPageSize,
            limit,
            scoring,
            () -> 0L,
            LuceneSliceQueue.MIN_DOCS_PER_SLICE,
            QueryWarnings.EMIT
        );
        assertThat(factory.taskConcurrency(), equalTo(2));

        List<Page> pagesA = new ArrayList<>();
        List<Page> pagesB = new ArrayList<>();
        try (SourceOperator a = factory.get(driverContext()); SourceOperator b = factory.get(driverContext())) {
            Page fromSegment0 = a.getOutput();
            pagesA.add(fromSegment0);
            assertThat(fromSegment0.getPositionCount(), equalTo(1));
            Page buffered = a.getOutput();
            if (buffered != null) {
                pagesA.add(buffered);
            }
            assertThat(buffered, nullValue());
            assertThat(a.isFinished(), equalTo(false));

            int fromB = drainLikeDriver(b, pagesB);
            assertThat(fromB, equalTo(limit - 1 - 100));

            int fromA = fromSegment0.getPositionCount() + drainLikeDriver(a, pagesA);
            assertThat(fromA + fromB, equalTo(limit));
            assertThat(fromA, equalTo(101));
            assertThat(a.isFinished(), equalTo(true));

            assertAllTagged(pagesA, 123);
            assertAllTagged(pagesB, 456);
            Page flushed = pagesA.get(pagesA.size() - 1);
            assertThat(flushed.getPositionCount(), equalTo(100));
            DocVector docs = ((DocBlock) flushed.getBlock(0)).asVector();
            assertThat(docs.segments().getInt(0), equalTo(1));
            for (int p = 0; p < flushed.getPositionCount(); p++) {
                assertThat(docs.docs().getInt(p), equalTo(p));
            }
            if (scoring) {
                DoubleBlock scores = flushed.getBlock(1);
                assertThat(scores.getPositionCount(), equalTo(100));
                for (int p = 0; p < scores.getPositionCount(); p++) {
                    assertThat(scores.getDouble(p), equalTo(1.0));
                }
            }
        } finally {
            for (Page page : pagesA) {
                page.releaseBlocks();
            }
            for (Page page : pagesB) {
                page.releaseBlocks();
            }
        }
    }

    private static void assertAllTagged(List<Page> pages, int tag) {
        for (Page page : pages) {
            IntBlock tags = page.getBlock(page.getBlockCount() - 1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertThat(tags.getInt(p), equalTo(tag));
            }
        }
    }

    private static int drainLikeDriver(SourceOperator op, List<Page> into) {
        int rows = 0;
        while (op.isFinished() == false) {
            Page page = op.getOutput();
            if (page != null) {
                into.add(page);
                rows += page.getPositionCount();
            }
        }
        return rows;
    }

    private static IndexReader readerWithCommitsAfter(Directory directory, int numDocs, int... commitAfter) throws IOException {
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            for (int d = 0; d < numDocs; d++) {
                Document doc = new Document();
                doc.add(new SortedNumericDocValuesField("s", d));
                writer.addDocument(doc);
                for (int c : commitAfter) {
                    if (c == d) {
                        writer.commit();
                    }
                }
            }
            writer.commit();
        }
        return DirectoryReader.open(directory);
    }

    /**
     * One weight serves every leaf of a shard, so the operator renders its query for the status once, however many leaves it reads.
     */
    public void testRendersTheQueryOnce() throws IOException {
        int numDocs = 1_000;
        reader = simpleReader(directory, numDocs, /* commitEvery */ 50);
        assertThat(reader.leaves().size(), greaterThan(1));
        ShardContext ctx = new MockShardContext(reader, 0);
        RenderCountingQuery query = new RenderCountingQuery();
        LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(ctx),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            DataPartitioning.SEGMENT,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            between(10, 100),
            LuceneOperator.NO_LIMIT,
            scoring,
            () -> 0L,
            LuceneSliceQueue.MIN_DOCS_PER_SLICE,
            QueryWarnings.EMIT
        );
        DriverContext driverContext = driverContext();
        LuceneSourceOperator sourceOperator = (LuceneSourceOperator) factory.get(driverContext);
        List<Page> results = new ArrayList<>();
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, sourceOperator, List.of(), new TestResultPageSinkOperator(results::add))
        );
        OperatorTestCase.assertDriverContext(driverContext);

        int rows = 0;
        for (Page page : results) {
            rows += page.getPositionCount();
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(numDocs));
        LuceneSourceOperator.Status status = (LuceneSourceOperator.Status) sourceOperator.status();
        assertThat(status.processedQueries(), equalTo(List.of("RenderCountingQuery")));
        assertThat(query.renders.get(), equalTo(1));
    }

    /**
     * Runs the operator against a query whose {@link BulkScorer} delivers every scored window through
     * {@link LeafCollector#collectRange}, the way Lucene's {@code DenseConjunctionBulkScorer} does for dense doc-id runs.
     * Covers the counted-loop override in {@code LimitingCollector} and the per-document one in {@code ScoringCollector}
     * (via the {@code scoring} parameter), including the limit cutting a range short.
     */
    public void testCollectRange() throws IOException {
        testBulkCollection(false);
    }

    /** Same as {@link #testCollectRange} but delivering hits through {@link LeafCollector#collect(DocIdStream)}. */
    public void testCollectDocIdStream() throws IOException {
        testBulkCollection(true);
    }

    private void testBulkCollection(boolean useDocIdStream) throws IOException {
        int numDocs = 1_000;
        // Two segments (400 + 600 docs) so bulk ranges restart at doc 0 on the second leaf.
        reader = readerWithCommitsAfter(directory, numDocs, 399);
        ShardContext ctx = new MockShardContext(reader, 0);
        int maxPageSize = 256;
        // A limit below numDocs cuts a bulk range short mid-window, a limit above never does.
        for (int limit : new int[] { 700, numDocs * 2 }) {
            LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
                new IndexedByShardIdFromSingleton<>(ctx),
                ignored -> List.of(new LuceneSliceQueue.QueryAndTags(new BulkCollectingQuery(useDocIdStream), List.of())),
                DataPartitioning.SHARD,
                DataPartitioning.AutoStrategy.DEFAULT,
                LuceneOperator.SMALL_INDEX_BOUNDARY,
                1,
                maxPageSize,
                limit,
                scoring,
                () -> 0L,
                LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                QueryWarnings.EMIT
            );
            DriverContext driverContext = driverContext();
            List<Page> results = new ArrayList<>();
            new TestDriverRunner().run(
                TestDriverFactory.create(driverContext, factory.get(driverContext), List.of(), new TestResultPageSinkOperator(results::add))
            );
            OperatorTestCase.assertDriverContext(driverContext);

            int rows = 0;
            int lastSegment = -1;
            int lastDoc = -1;
            for (Page page : results) {
                DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
                for (int p = 0; p < page.getPositionCount(); p++) {
                    int segment = docs.segments().getInt(p);
                    if (segment != lastSegment) {
                        assertThat(segment, greaterThan(lastSegment));
                        lastSegment = segment;
                        lastDoc = -1;
                    }
                    assertThat(docs.docs().getInt(p), equalTo(lastDoc + 1));
                    lastDoc++;
                }
                if (scoring) {
                    DoubleBlock scores = page.getBlock(1);
                    assertThat(scores.getPositionCount(), equalTo(page.getPositionCount()));
                    for (int p = 0; p < scores.getPositionCount(); p++) {
                        assertThat(scores.getDouble(p), equalTo(1.0));
                    }
                }
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertThat(rows, equalTo(Math.min(limit, numDocs)));
        }
    }

    /**
     * Match-all query whose {@link BulkScorer} delivers each scored window through a bulk collection entry point —
     * {@link LeafCollector#collectRange} or {@link LeafCollector#collect(DocIdStream)} — instead of per-document
     * {@link LeafCollector#collect(int)} calls, emulating {@code DenseConjunctionBulkScorer}'s dense-run shortcut.
     * {@code Weight#bulkScorer} is final, so the hook is {@link ScorerSupplier#bulkScorer}.
     */
    private static class BulkCollectingQuery extends Query {
        private final boolean useDocIdStream;

        BulkCollectingQuery(boolean useDocIdStream) {
            this.useDocIdStream = useDocIdStream;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
            return new ConstantScoreWeight(this, boost) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                    int maxDoc = context.reader().maxDoc();
                    return new ScorerSupplier() {
                        @Override
                        public Scorer get(long leadCost) {
                            return new ConstantScoreScorer(score(), scoreMode, DocIdSetIterator.all(maxDoc));
                        }

                        @Override
                        public BulkScorer bulkScorer() {
                            return new BulkScorer() {
                                @Override
                                public int score(LeafCollector collector, Bits acceptDocs, int min, int max) throws IOException {
                                    collector.setScorer(new Scorable() {
                                        @Override
                                        public float score() {
                                            return 1f;
                                        }
                                    });
                                    int end = Math.min(max, maxDoc);
                                    if (min < end) {
                                        if (useDocIdStream) {
                                            collector.collect(new RangeStream(min, end));
                                        } else {
                                            collector.collectRange(min, end);
                                        }
                                    }
                                    return end >= maxDoc ? DocIdSetIterator.NO_MORE_DOCS : end;
                                }

                                @Override
                                public long cost() {
                                    return maxDoc;
                                }
                            };
                        }

                        @Override
                        public long cost() {
                            return maxDoc;
                        }
                    };
                }

                @Override
                public boolean isCacheable(LeafReaderContext leafReaderContext) {
                    return false;
                }
            };
        }

        @Override
        public String toString(String field) {
            return "BulkCollectingQuery";
        }

        @Override
        public void visit(QueryVisitor visitor) {
            visitor.visitLeaf(this);
        }

        @Override
        public boolean equals(Object obj) {
            return sameClassAs(obj) && ((BulkCollectingQuery) obj).useDocIdStream == useDocIdStream;
        }

        @Override
        public int hashCode() {
            return 31 * classHash() + Boolean.hashCode(useDocIdStream);
        }
    }

    /**
     * Match-all query that counts how often it is rendered. Its weight reports this query, so the operator renders this one.
     */
    private static class RenderCountingQuery extends Query {
        private final AtomicInteger renders = new AtomicInteger();

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
            return new FilterWeight(this, Queries.ALL_DOCS_INSTANCE.createWeight(searcher, scoreMode, boost)) {};
        }

        @Override
        public String toString(String field) {
            renders.incrementAndGet();
            return "RenderCountingQuery";
        }

        @Override
        public void visit(QueryVisitor visitor) {
            visitor.visitLeaf(this);
        }

        @Override
        public boolean equals(Object obj) {
            return sameClassAs(obj);
        }

        @Override
        public int hashCode() {
            return classHash();
        }
    }

    /** A {@link DocIdStream} over a contiguous doc-id range. Lucene's own range stream is package-private. */
    private static class RangeStream extends DocIdStream {
        /**
         * {@link #intoArray} deliberately copies at most this many doc ids per call — a partial batch is legal ("copy
         * some matching doc IDs") — so the collector's {@code forEach} tail after {@code intoArray} is exercised too.
         */
        private static final int INTO_ARRAY_CHUNK = 100;

        private int next;
        private final int end; // exclusive

        RangeStream(int min, int end) {
            this.next = min;
            this.end = end;
        }

        @Override
        public void forEach(int upTo, CheckedIntConsumer<IOException> consumer) throws IOException {
            int bound = Math.min(upTo, end);
            while (next < bound) {
                consumer.accept(next++);
            }
        }

        @Override
        public int count(int upTo) {
            int bound = Math.min(upTo, end);
            int count = Math.max(0, bound - next);
            next += count;
            return count;
        }

        @Override
        public int intoArray(int upTo, int[] array) {
            int bound = Math.min(upTo, end);
            int count = Math.min(Math.min(array.length, INTO_ARRAY_CHUNK), Math.max(0, bound - next));
            for (int i = 0; i < count; i++) {
                array[i] = next++;
            }
            return count;
        }

        @Override
        public boolean mayHaveRemaining() {
            return next < end;
        }
    }

    private static SharedMinCompetitive.Supplier timestampDescMinCompetitiveSupplier(BlockFactory blockFactory) {
        SharedMinCompetitive.KeyConfig keyConfig = new SharedMinCompetitive.KeyConfig(
            ElementType.LONG,
            TopNEncoder.DEFAULT_SORTABLE,
            false,
            false
        );
        return new SharedMinCompetitive.Supplier(blockFactory.breaker(), List.of(keyConfig));
    }

    public void testAccumulateSearchLoad() throws IOException {
        Directory dir0 = newDirectory();
        Directory dirLarge = newDirectory();
        IndexReader r0 = null;
        IndexReader rLarge = null;
        try {
            r0 = simpleReader(dir0, 0, 1);
            rLarge = simpleReader(dirLarge, 2000, 100);

            List<ShardContext> shardContexts = List.of(new MockShardContext(r0, 0), new MockShardContext(rLarge, 1));

            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction = c -> TestCase.MATCH_ALL.queryAndExtra();
            int maxPageSize = 1;
            int taskConcurrency = randomIntBetween(1, 4);

            LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
                new IndexedByShardIdFromList<>(shardContexts),
                queryFunction,
                DataPartitioning.SEGMENT,
                DataPartitioning.AutoStrategy.DEFAULT,
                LuceneOperator.SMALL_INDEX_BOUNDARY,
                taskConcurrency,
                maxPageSize,
                LuceneOperator.NO_LIMIT,
                scoring,
                () -> 0L,
                LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                QueryWarnings.EMIT
            );
            DriverContext ctx = driverContext();
            LuceneSourceOperator sourceOperator = (LuceneSourceOperator) factory.get(ctx);
            List<Page> results = new ArrayList<>();
            new TestDriverRunner().run(
                TestDriverFactory.create(ctx, sourceOperator, List.of(), new TestResultPageSinkOperator(results::add))
            );

            var res = sourceOperator.shardLoadDelta(System.nanoTime());
            assertThat(res.size(), equalTo(0));

            long totalPositions = results.stream().mapToInt(Page::getPositionCount).sum();
            assertThat(totalPositions, greaterThan(0L));
            OperatorTestCase.assertDriverContext(ctx);

            double load0 = shardContexts.get(0).stats().stats().getTotal().getSearchLoadRate();
            double loadLarge = shardContexts.get(1).stats().stats().getTotal().getSearchLoadRate();

            // Shard with no docs may still see minimal load from query rewrite, but should be <= others
            assertThat(loadLarge, greaterThan(0d));
            assertThat(loadLarge, greaterThanOrEqualTo(load0));

            // each shard counts the rows its source emitted
            assertThat(((MockShardContext) shardContexts.get(0)).rowsEmitted(), equalTo(0L));
            assertThat(((MockShardContext) shardContexts.get(1)).rowsEmitted(), equalTo(totalPositions));
        } finally {
            IOUtils.close(r0, rLarge, dir0, dirLarge);
        }
    }

    // Returns the initial block index, ignoring the score block if scoring is enabled
    private int initialBlockIndex(Page page) {
        assert page.getBlock(0) instanceof DocBlock : "expected doc block at index 0";
        int offset = 1;
        if (scoring) {
            assert page.getBlock(1) instanceof DoubleBlock : "expected double block at index 1";
            offset++;
        }
        offset += testCase.queryAndExtra().get(0).tags().size();
        return offset;
    }

    /**
     * Creates a mock search context with the given index reader.
     * The returned mock search context can be used to test with {@link LuceneOperator}.
     */
    public static class MockShardContext implements ShardContext {
        private final int index;
        private final ContextIndexSearcher searcher;
        private final ShardSearchStats shardSearchStats;
        private final UnfinishedSlices unfinishedSlices = new UnfinishedSlices();
        private final AtomicLong rowsEmitted = new AtomicLong();

        private static final int MIN_DOCS_PER_SLICE = 50_000;
        private static final int MAX_SLICES_NUMBER = 10;

        // TODO Reuse this overload in the places that pass 0.
        public MockShardContext(IndexReader reader) {
            this(reader, 0);
        }

        public MockShardContext(IndexReader reader, int index) {
            this.index = index;
            this.shardSearchStats = new ShardSearchStats(
                new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
            );
            try {
                if (reader != null) {
                    this.searcher = new ContextIndexSearcher(
                        reader,
                        IndexSearcher.getDefaultSimilarity(),
                        IndexSearcher.getDefaultQueryCache(),
                        TrivialQueryCachingPolicy.NEVER,
                        true,
                        Runnable::run,
                        MAX_SLICES_NUMBER,
                        MIN_DOCS_PER_SLICE
                    );
                } else {
                    this.searcher = null;
                }
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        public MockShardContext(ContextIndexSearcher searcher, int index) {
            this.index = index;
            this.shardSearchStats = new ShardSearchStats(
                new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
            );
            this.searcher = searcher;
        }

        @Override
        public void addUnfinishedSlices(int delta) {
            unfinishedSlices.add(delta, 0);
        }

        @Override
        public void addUnfinishedSlices(int delta, long windows) {
            unfinishedSlices.add(delta, windows);
        }

        /**
         * The slices of this shard still to read or being read.
         */
        public int unfinishedSlices() {
            return unfinishedSlices.count();
        }

        /**
         * The windows of this shard with a slice still to read or being read.
         */
        public long windowsWithUnfinishedSlices() {
            return unfinishedSlices.windows().getAsLong();
        }

        @Override
        public int index() {
            return index;
        }

        @Override
        public IndexSearcher searcher() {
            return searcher;
        }

        @Override
        public SourceLoader newSourceLoader(Set<String> sourcePaths) {
            return SourceLoader.FROM_STORED_SOURCE;
        }

        @Override
        public BlockLoader blockLoader(
            String name,
            boolean asUnsupportedSource,
            MappedFieldType.FieldExtractPreference fieldExtractPreference,
            BlockLoaderFunctionConfig blockLoaderFunctionConfig,
            org.elasticsearch.index.mapper.blockloader.Warnings warnings,
            ByteSizeValue blockLoaderSizeOrdinals,
            ByteSizeValue blockLoaderSizeScript
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) {
            return Optional.empty();
        }

        @Override
        public String shardIdentifier() {
            return "test";
        }

        @Override
        public MappedFieldType fieldType(String name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ShardSearchStats stats() {
            return shardSearchStats;
        }

        @Override
        public void addRowsEmitted(long rows) {
            rowsEmitted.addAndGet(rows);
        }

        public long rowsEmitted() {
            return rowsEmitted.get();
        }

        public void incRef() {}

        @Override
        public boolean tryIncRef() {
            return true;
        }

        @Override
        public boolean decRef() {
            return false;
        }

        @Override
        public boolean hasReferences() {
            return true;
        }
    }

    static void assertAllRefCountedSameInstance(List<Page> results) {
        RefCounted firstRefCounted = null;
        for (Page page : results) {
            DocBlock docs = page.getBlock(0);
            var refCounted = docs.asVector().shardRefCounted(docs.asVector().shards().getInt(0));
            if (firstRefCounted == null) {
                firstRefCounted = refCounted;
            } else {
                assertThat(refCounted, sameInstance(firstRefCounted));
            }
        }
    }
}
