/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * A pass that computes columns evaluates each expression once, on the docs that passed, over the columns it already loaded, and
 * hands the result to the page the source emits after the carried columns. Each row must hold the value computed from its own doc,
 * whatever the partitioning, page size, limit or deleted docs.
 */
public class ComputedColumnsTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;
    private Weight categoryA;
    private final List<SourcePassFixture.Columns> recordings = new ArrayList<>();
    private final Evaluations evaluations = new Evaluations();

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
        categoryA = NativeStage.weight(shard.searcher(), new TermQuery(new Term("category", "a")));
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    private boolean passes(int doc) {
        return index.category[doc].equals("a") && index.expensive(doc);
    }

    private Long product(int doc) {
        return index.price[doc] == null ? null : index.price[doc] * index.quantity[doc];
    }

    public void testEveryRowHoldsTheValueComputedFromItsOwnDoc() throws IOException {
        List<Row> rows = run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024), false);

        assertThat(rows.stream().map(Row::doc).collect(Collectors.toCollection(TreeSet::new)), equalTo(index.expected(this::passes)));
        assertThat(rows, hasSize(index.expected(this::passes).size()));
        for (Row row : rows) {
            assertThat(row.computed, equalTo(product(row.doc)));
        }
    }

    public void testComputedColumnsComeAfterTheCarriedColumns() throws IOException {
        List<Row> rows = run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256), true);

        assertThat(rows.size(), greaterThan(0));
        for (Row row : rows) {
            assertThat(row.carried, equalTo(index.quantity[row.doc]));
            assertThat(row.computed, equalTo(product(row.doc)));
        }
    }

    public void testNoValueIsComputedForADocThatDoesNotPass() throws IOException {
        List<Row> rows = run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256), false);

        assertThat(evaluations.positions.get(), equalTo(rows.size()));
    }

    public void testALimitCutsTheComputedColumnsWithTheDocs() throws IOException {
        int limit = between(1, index.expected(this::passes).size() - 1);
        List<Row> rows = run(blockFactory(), DataPartitioning.SHARD, limit, between(16, 128), true);

        assertThat(rows, hasSize(limit));
        for (Row row : rows) {
            assertThat(row.carried, equalTo(index.quantity[row.doc]));
            assertThat(row.computed, equalTo(product(row.doc)));
        }
    }

    public void testEveryPageHasTheComputedBlockEvenWhenNoDocPasses() throws IOException {
        List<Page> pages = new ArrayList<>();
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 64, () -> {
            try {
                Weight none = NativeStage.weight(shard.searcher(), new TermQuery(new Term("category", "none")));
                return new SourcePass(
                    NativeStage.of(none),
                    new SourcePassFixture.Columns(factory),
                    List.of("quantity"),
                    List.of(ElementType.LONG),
                    List.of(computed(factory))
                );
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        for (Page page : pages) {
            assertThat(page.getBlockCount(), equalTo(3));
            assertThat(page.getPositionCount(), equalTo(0));
            page.releaseBlocks();
        }
        assertThat(evaluations.positions.get(), equalTo(0));
    }

    public void testAFieldTheFilterReadAndAComputedColumnReadsIsLoadedOnce() throws IOException {
        List<Row> rows = run(blockFactory(), DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 256, false);

        long inPlayAtTheFirstNode = 0;
        for (int doc = 0; doc < index.category.length; doc++) {
            if (index.deleted[doc] == false && index.category[doc].equals("a")) {
                inPlayAtTheFirstNode++;
            }
        }
        assertThat(rows.size(), greaterThan(0));
        assertThat((long) recordings.stream().mapToInt(columns -> columns.loaded.size()).sum(), equalTo(inPlayAtTheFirstNode));
    }

    public void testClosingThePassClosesTheEvaluators() throws IOException {
        run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256), true);

        assertThat(evaluations.created.get(), greaterThan(0));
        assertThat(evaluations.closed.get(), equalTo(evaluations.created.get()));
    }

    public void testAnUnfinishedScorerReleasesTheComputedColumns() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 16, () -> pass(factory, true)).get(
            driverContext
        );
        try {
            Page page = operator.getOutput();
            while (page == null) {
                page = operator.getOutput();
            }
            assertThat(page.getBlockCount(), equalTo(3));
            page.releaseBlocks();
        } finally {
            operator.close();
        }
        assertThat(evaluations.closed.get(), equalTo(evaluations.created.get()));
    }

    public void testAnEvaluatorThatFailsReleasesWhatWasLoadedAndTheEvaluators() {
        evaluations.failAfter = between(0, 1);
        BlockFactory factory = blockFactory();
        RuntimeException failure = expectThrows(
            RuntimeException.class,
            () -> run(factory, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256), true)
        );
        assertThat(ExceptionsHelper.unwrap(failure, IllegalStateException.class), notNullValue());
        assertThat(evaluations.closed.get(), equalTo(evaluations.created.get()));
    }

    public void testACrankyBreakerReleasesEverything() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    run(cranky, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256), randomBoolean());
                } catch (IOException e) {
                    throw new AssertionError(e);
                } catch (RuntimeException e) {
                    CircuitBreakingException breaker = (CircuitBreakingException) ExceptionsHelper.unwrap(
                        e,
                        CircuitBreakingException.class
                    );
                    if (breaker == null) {
                        throw e;
                    }
                    throw breaker;
                }
            });
        }
    }

    public void testComputedColumnsSurviveTheDriverMovingBetweenThreads() throws Exception {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 64, () -> pass(factory, false)).get(
            driverContext
        );
        List<Page> pages = new ArrayList<>();
        try {
            while (operator.isFinished() == false) {
                Page[] page = new Page[1];
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread thread = new Thread(() -> {
                    try {
                        page[0] = operator.getOutput();
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                thread.start();
                thread.join();
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                if (page[0] != null) {
                    pages.add(page[0]);
                }
            }
        } finally {
            operator.close();
        }
        List<LeafReaderContext> leaves = index.reader.leaves();
        int rows = 0;
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            LongBlock computed = page.getBlock(1);
            assertThat(computed.getPositionCount(), equalTo(page.getPositionCount()));
            for (int position = 0; position < page.getPositionCount(); position++) {
                int doc = leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position);
                Long expected = product(doc);
                assertThat(computed.isNull(position) ? null : computed.getLong(computed.getFirstValueIndex(position)), equalTo(expected));
                rows++;
            }
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(index.expected(this::passes).size()));
    }

    private SourcePass pass(BlockFactory factory, boolean carryQuantity) {
        SourcePassFixture.Columns recording = new SourcePassFixture.Columns(factory);
        recordings.add(recording);
        PassStage root = new AndStage(NativeStage.of(categoryA), index.expensive(factory));
        return new SourcePass(
            root,
            recording,
            carryQuantity ? List.of("quantity") : List.of(),
            carryQuantity ? List.of(ElementType.LONG) : List.of(),
            List.of(computed(factory))
        );
    }

    private SourcePass.ComputedColumn computed(BlockFactory factory) {
        return new SourcePass.ComputedColumn(evaluations.product(factory), List.of("price", "quantity"), ElementType.LONG);
    }

    private LuceneSourceOperator.Factory operator(DataPartitioning partitioning, int limit, int maxPageSize, Supplier<SourcePass> pass) {
        SourcePassQuery query = new SourcePassQuery(driver -> pass.get(), randomFrom(37, 64, 128, 4096), "computed");
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            maxPageSize,
            limit,
            false,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        );
    }

    private record Row(int doc, Long carried, Long computed) {}

    private List<Row> run(BlockFactory factory, DataPartitioning partitioning, int limit, int maxPageSize, boolean carryQuantity)
        throws IOException {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator operator = operator(partitioning, limit, maxPageSize, () -> pass(factory, carryQuantity)).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        List<LeafReaderContext> leaves = index.reader.leaves();
        List<Row> rows = new ArrayList<>();
        for (Page page : pages) {
            assertThat(page.getBlockCount(), is(carryQuantity ? 3 : 2));
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            Block carried = carryQuantity ? page.getBlock(1) : null;
            LongBlock computed = page.getBlock(carryQuantity ? 2 : 1);
            assertThat(computed.getPositionCount(), equalTo(page.getPositionCount()));
            for (int position = 0; position < page.getPositionCount(); position++) {
                int doc = leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position);
                rows.add(new Row(doc, value((LongBlock) carried, position), value(computed, position)));
            }
            page.releaseBlocks();
        }
        return rows;
    }

    private static Long value(LongBlock block, int position) {
        if (block == null || block.isNull(position)) {
            return null;
        }
        return block.getLong(block.getFirstValueIndex(position));
    }

    /** Counts what the evaluators of the pass were asked, across every driver that built one. */
    private static final class Evaluations {
        final AtomicInteger created = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final AtomicInteger positions = new AtomicInteger();
        final AtomicInteger calls = new AtomicInteger();
        volatile int failAfter = -1;

        ExpressionEvaluator product(BlockFactory factory) {
            created.incrementAndGet();
            return new ExpressionEvaluator() {
                @Override
                public Block eval(Page page) {
                    if (failAfter >= 0 && calls.getAndIncrement() >= failAfter) {
                        throw new IllegalStateException("simulated failure");
                    }
                    positions.addAndGet(page.getPositionCount());
                    LongBlock price = page.getBlock(0);
                    LongBlock quantity = page.getBlock(1);
                    try (LongBlock.Builder builder = factory.newLongBlockBuilder(page.getPositionCount())) {
                        for (int position = 0; position < page.getPositionCount(); position++) {
                            Long left = value(price, position);
                            Long right = value(quantity, position);
                            if (left == null || right == null) {
                                builder.appendNull();
                            } else {
                                builder.appendLong(left * right);
                            }
                        }
                        return builder.build();
                    }
                }

                @Override
                public long baseRamBytesUsed() {
                    return 0;
                }

                @Override
                public void close() {
                    closed.incrementAndGet();
                }
            };
        }
    }
}
