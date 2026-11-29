/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneAggregatingOperator;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.AggregationOperator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * A source that aggregates feeds the columns its pass loaded and computed for each batch of passing docs straight into an
 * aggregation, and emits only the aggregation's result. It must give the result the same chain of a source and an
 * {@link AggregationOperator} gives, whatever the partitioning, windows and drivers, and it must release everything it holds.
 */
public class LuceneAggregatingOperatorTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;
    private Weight categoryA;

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

    public void testTheAggregatesMatchTheChainOfASourceAndAnAggregation() throws IOException {
        DataPartitioning partitioning = randomFrom(DataPartitioning.values());
        BlockFactory factory = blockFactory();
        List<Object> fused = values(runFused(factory, partitioning, 1, AggregatorMode.SINGLE, () -> pass(factory)));
        List<Object> chain = values(runChain(factory, partitioning, AggregatorMode.SINGLE, () -> pass(factory)));

        assertThat(fused, equalTo(chain));
    }

    public void testTheAggregatesAreTheBruteForceAnswer() throws IOException {
        BlockFactory factory = blockFactory();
        List<Object> fused = values(
            runFused(factory, randomFrom(DataPartitioning.values()), 1, AggregatorMode.SINGLE, () -> pass(factory))
        );

        long sum = 0;
        Long max = null;
        long count = 0;
        for (int doc : index.expected(doc -> index.category[doc].equals("a") && index.expensive(doc))) {
            sum += index.quantity[doc];
            Long product = index.price[doc] == null ? null : index.price[doc] * index.quantity[doc];
            if (product != null) {
                max = max == null ? product : Math.max(max, product);
                count++;
            }
        }
        assertThat(fused, equalTo(Arrays.asList(sum, max, count)));
    }

    public void testNoDocPassesGivesWhatTheChainGivesForNoInput() throws IOException {
        BlockFactory factory = blockFactory();
        Supplier<SourcePass> none = () -> pass(factory, "none");
        List<Object> fused = values(runFused(factory, DataPartitioning.SEGMENT, 1, AggregatorMode.SINGLE, none));
        List<Object> chain = values(runChain(factory, DataPartitioning.SEGMENT, AggregatorMode.SINGLE, none));

        assertThat(fused, equalTo(chain));
        assertThat(fused.get(2), equalTo(0L));
    }

    public void testSeveralDriversEmitPartialsThatCombineToTheChainsAggregate() throws IOException {
        BlockFactory factory = blockFactory();
        int drivers = between(2, 4);
        List<Page> partials = runFusedDrivers(factory, randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT), drivers);
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> combined = new TestDriverRunner().builder(driverContext)
            .input(partials.iterator())
            .run(
                new AggregationOperator.AggregationOperatorFactory(
                    List.of(
                        new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).aggregatorFactory(
                            AggregatorMode.FINAL,
                            List.of(0, 1, 2)
                        ),
                        new MaxLongAggregatorFunctionSupplier().aggregatorFactory(AggregatorMode.FINAL, List.of(3, 4)),
                        CountAggregatorFunction.supplier().aggregatorFactory(AggregatorMode.FINAL, List.of(5, 6))
                    ),
                    AggregatorMode.FINAL
                )
            );
        List<Object> chain = values(runChain(factory, DataPartitioning.SEGMENT, AggregatorMode.SINGLE, () -> pass(factory)));

        assertThat(values(combined), equalTo(chain));
    }

    public void testTheOperatorEmitsOnePageAndThenIsFinished() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(DataPartitioning.SEGMENT, 1, AggregatorMode.SINGLE, () -> pass(factory)).get(driverContext);
        try {
            List<Page> pages = new ArrayList<>();
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page != null) {
                    pages.add(page);
                }
            }
            assertThat(pages, hasSize(1));
            assertThat(pages.get(0).getPositionCount(), equalTo(1));
            pages.get(0).releaseBlocks();
        } finally {
            operator.close();
        }
    }

    public void testFinishingEarlyStillEmitsWhatWasAggregated() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(DataPartitioning.SEGMENT, 1, AggregatorMode.SINGLE, () -> pass(factory)).get(driverContext);
        try {
            operator.finish();
            Page page = operator.getOutput();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertThat(operator.isFinished(), is(true));
        } finally {
            operator.close();
        }
    }

    public void testClosingTheOperatorClosesTheAggregation() {
        BlockFactory factory = blockFactory();
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        Operator.OperatorFactory counting = new Operator.OperatorFactory() {
            @Override
            public Operator get(DriverContext driverContext) {
                created.incrementAndGet();
                AggregationOperator.AggregationOperatorFactory real = (AggregationOperator.AggregationOperatorFactory) aggregation(
                    AggregatorMode.SINGLE,
                    0
                );
                return new AggregationOperator(real.aggregators().stream().map(a -> a.apply(driverContext)).toList(), driverContext) {
                    @Override
                    public void close() {
                        closed.incrementAndGet();
                        super.close();
                    }
                };
            }

            @Override
            public String describe() {
                return "counting";
            }
        };
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(DataPartitioning.SEGMENT, 1, counting, () -> pass(factory)).get(driverContext);
        operator.close();

        assertThat(created.get(), equalTo(1));
        assertThat(closed.get(), equalTo(1));
    }

    public void testAnUnfinishedOperatorReleasesWhatItHolds() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(DataPartitioning.SEGMENT, 1, AggregatorMode.SINGLE, () -> pass(factory)).get(driverContext);
        try {
            operator.getOutput();
        } finally {
            operator.close();
        }
    }

    public void testAnEvaluatorThatFailsReleasesWhatWasLoadedAndAggregated() {
        BlockFactory factory = blockFactory();
        Supplier<SourcePass> failing = () -> new SourcePass(
            new AndStage(NativeStage.of(categoryA), index.expensive(factory)),
            new SourcePassFixture.Columns(factory),
            List.of("quantity"),
            List.of(ElementType.LONG),
            List.of(new SourcePass.ComputedColumn(new FailingEvaluator(), List.of("price", "quantity"), ElementType.LONG))
        );
        RuntimeException failure = expectThrows(
            RuntimeException.class,
            () -> runFused(factory, randomFrom(DataPartitioning.values()), 1, AggregatorMode.SINGLE, failing)
        );
        assertThat(ExceptionsHelper.unwrap(failure, IllegalStateException.class) != null, is(true));
    }

    public void testACrankyBreakerReleasesEverything() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    runFused(cranky, randomFrom(DataPartitioning.values()), 1, AggregatorMode.SINGLE, () -> pass(cranky));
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

    public void testATrippedBreakerReleasesEverything() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(1));
        expectThrows(CircuitBreakingException.class, () -> runTripping(factory, aggregation(AggregatorMode.SINGLE, 0)));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testATrippedBreakerReleasesGroupedAggregation() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(1));
        expectThrows(CircuitBreakingException.class, () -> runTripping(factory, groupedAggregation(AggregatorMode.INITIAL, 0, 1)));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testTheDriverMovingBetweenThreadsKeepsTheAggregate() throws Exception {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(DataPartitioning.SEGMENT, 1, AggregatorMode.SINGLE, () -> pass(factory)).get(driverContext);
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
        List<Object> chain = values(runChain(factory, DataPartitioning.SEGMENT, AggregatorMode.SINGLE, () -> pass(factory)));

        assertThat(pages, hasSize(1));
        assertThat(values(pages), equalTo(chain));
    }

    public void testGroupedAggregatesMatchTheChainOfASourceAndAHashAggregation() throws IOException {
        BlockFactory factory = blockFactory();
        DataPartitioning partitioning = randomFrom(DataPartitioning.values());
        Map<Object, List<Object>> fused = combinedGroups(
            factory,
            runFused(factory, partitioning, 1, groupedAggregation(AggregatorMode.INITIAL, 0, 1), () -> pass(factory))
        );
        Map<Object, List<Object>> chain = combinedGroups(
            factory,
            runChain(factory, partitioning, groupedAggregation(AggregatorMode.INITIAL, 1, 2), () -> pass(factory))
        );

        assertThat(fused.size(), greaterThan(1));
        assertThat(fused, equalTo(chain));
    }

    public void testAGroupingThatEmitsWhileItReadsGivesTheSameGroupsAsTheChain() throws IOException {
        BlockFactory factory = blockFactory();
        DataPartitioning partitioning = randomFrom(DataPartitioning.values());
        List<Page> emitted = runFused(
            factory,
            partitioning,
            1,
            groupedAggregation(AggregatorMode.INITIAL, 0, 1, true),
            () -> pass(factory)
        );
        int pages = emitted.size();
        Map<Object, List<Object>> fused = combinedGroups(factory, emitted);
        Map<Object, List<Object>> chain = combinedGroups(
            factory,
            runChain(factory, partitioning, groupedAggregation(AggregatorMode.INITIAL, 1, 2, true), () -> pass(factory))
        );

        assertThat(pages, greaterThan(1));
        assertThat(fused, equalTo(chain));
    }

    public void testGroupedAggregatesAreTheBruteForceAnswer() throws IOException {
        BlockFactory factory = blockFactory();
        Map<Object, List<Object>> fused = combinedGroups(
            factory,
            runFused(
                factory,
                randomFrom(DataPartitioning.values()),
                1,
                groupedAggregation(AggregatorMode.INITIAL, 0, 1),
                () -> pass(factory)
            )
        );

        Map<Object, List<Object>> expected = new TreeMap<>();
        for (int doc : index.expected(doc -> index.category[doc].equals("a") && index.expensive(doc))) {
            Long product = index.price[doc] == null ? null : index.price[doc] * index.quantity[doc];
            List<Object> row = expected.computeIfAbsent(index.quantity[doc], k -> Arrays.asList(null, null, 0L));
            if (product != null) {
                row.set(0, row.get(0) == null ? product : (Long) row.get(0) + product);
                row.set(1, row.get(1) == null ? product : Math.max((Long) row.get(1), product));
                row.set(2, (Long) row.get(2) + 1);
            }
        }
        assertThat(fused, equalTo(expected));
    }

    public void testSeveralDriversGroupedPartialsCombineToTheChainsAggregate() throws IOException {
        BlockFactory factory = blockFactory();
        int drivers = between(2, 4);
        Map<Object, List<Object>> fused = combinedGroups(
            factory,
            runFusedDrivers(
                factory,
                randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT),
                drivers,
                groupedAggregation(AggregatorMode.INITIAL, 0, 1)
            )
        );
        Map<Object, List<Object>> chain = combinedGroups(
            factory,
            runChain(factory, DataPartitioning.SEGMENT, groupedAggregation(AggregatorMode.INITIAL, 1, 2), () -> pass(factory))
        );

        assertThat(fused, equalTo(chain));
    }

    public void testGroupedAggregatesOfNoDocsAreEmpty() throws IOException {
        BlockFactory factory = blockFactory();
        Map<Object, List<Object>> fused = combinedGroups(
            factory,
            runFused(factory, DataPartitioning.SEGMENT, 1, groupedAggregation(AggregatorMode.INITIAL, 0, 1), () -> pass(factory, "none"))
        );

        assertThat(fused.isEmpty(), is(true));
    }

    public void testAnUnfinishedGroupedOperatorReleasesItsHashState() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(
            DataPartitioning.SEGMENT,
            1,
            groupedAggregation(AggregatorMode.INITIAL, 0, 1),
            () -> pass(factory)
        ).get(driverContext);
        try {
            for (int i = 0; i < 3; i++) {
                Page page = operator.getOutput();
                if (page != null) {
                    page.releaseBlocks();
                }
            }
        } finally {
            operator.close();
        }
    }

    public void testFinishingAGroupedOperatorEarlyStillEmitsItsGroups() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = fusedFactory(
            DataPartitioning.SEGMENT,
            1,
            groupedAggregation(AggregatorMode.INITIAL, 0, 1),
            () -> pass(factory)
        ).get(driverContext);
        try {
            Page first = operator.getOutput();
            if (first != null) {
                first.releaseBlocks();
            }
            operator.finish();
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page != null) {
                    page.releaseBlocks();
                }
            }
        } finally {
            operator.close();
        }
    }

    public void testACrankyBreakerReleasesGroupedAggregation() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    List<Page> pages = runFused(
                        cranky,
                        randomFrom(DataPartitioning.values()),
                        1,
                        groupedAggregation(AggregatorMode.INITIAL, 0, 1),
                        () -> pass(cranky)
                    );
                    pages.forEach(Page::releaseBlocks);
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

    private void runTripping(BlockFactory factory, Operator.OperatorFactory aggregation) {
        try {
            List<Page> pages = runFused(factory, randomFrom(DataPartitioning.values()), 1, aggregation, () -> pass(factory));
            pages.forEach(Page::releaseBlocks);
        } catch (IOException e) {
            throw new AssertionError(e);
        } catch (RuntimeException e) {
            CircuitBreakingException breaker = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
            if (breaker == null) {
                throw e;
            }
            throw breaker;
        }
    }

    private SourcePass pass(BlockFactory factory) {
        return pass(factory, "a");
    }

    private SourcePass pass(BlockFactory factory, String category) {
        try {
            Weight weight = category.equals("a")
                ? categoryA
                : NativeStage.weight(shard.searcher(), new TermQuery(new Term("category", category)));
            PassStage root = new AndStage(NativeStage.of(weight), index.expensive(factory));
            return new SourcePass(
                root,
                new SourcePassFixture.Columns(factory),
                List.of("quantity"),
                List.of(ElementType.LONG),
                List.of(index.product(factory))
            );
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Operator.OperatorFactory aggregation(AggregatorMode mode, int firstChannel) {
        return new AggregationOperator.AggregationOperatorFactory(
            List.of(
                new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).aggregatorFactory(mode, List.of(firstChannel)),
                new MaxLongAggregatorFunctionSupplier().aggregatorFactory(mode, List.of(firstChannel + 1)),
                CountAggregatorFunction.supplier().aggregatorFactory(mode, List.of(firstChannel + 1))
            ),
            mode
        );
    }

    private LuceneAggregatingOperator.Factory fusedFactory(
        DataPartitioning partitioning,
        int taskConcurrency,
        AggregatorMode mode,
        Supplier<SourcePass> pass
    ) {
        return fusedFactory(partitioning, taskConcurrency, aggregation(mode, 0), pass);
    }

    private LuceneAggregatingOperator.Factory fusedFactory(
        DataPartitioning partitioning,
        int taskConcurrency,
        Operator.OperatorFactory aggregation,
        Supplier<SourcePass> pass
    ) {
        SourcePassQuery query = new SourcePassQuery(driver -> pass.get(), randomFrom(37, 64, 128, 4096), "aggregating");
        return new LuceneAggregatingOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            taskConcurrency,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT,
            aggregation
        );
    }

    private LuceneSourceOperator.Factory chainSource(DataPartitioning partitioning, Supplier<SourcePass> pass) {
        SourcePassQuery query = new SourcePassQuery(driver -> pass.get(), randomFrom(37, 64, 128, 4096), "chain");
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            between(16, 256),
            LuceneOperator.NO_LIMIT,
            false,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        );
    }

    private List<Page> runFused(
        BlockFactory factory,
        DataPartitioning partitioning,
        int taskConcurrency,
        AggregatorMode mode,
        Supplier<SourcePass> pass
    ) throws IOException {
        return runFused(factory, partitioning, taskConcurrency, aggregation(mode, 0), pass);
    }

    private List<Page> runFused(
        BlockFactory factory,
        DataPartitioning partitioning,
        int taskConcurrency,
        Operator.OperatorFactory aggregation,
        Supplier<SourcePass> pass
    ) throws IOException {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator operator = fusedFactory(partitioning, taskConcurrency, aggregation, pass).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        return pages;
    }

    private List<Page> runFusedDrivers(BlockFactory factory, DataPartitioning partitioning, int drivers) {
        return runFusedDrivers(factory, partitioning, drivers, aggregation(AggregatorMode.INITIAL, 0));
    }

    private List<Page> runFusedDrivers(
        BlockFactory factory,
        DataPartitioning partitioning,
        int drivers,
        Operator.OperatorFactory aggregation
    ) {
        LuceneAggregatingOperator.Factory operatorFactory = fusedFactory(partitioning, drivers, aggregation, () -> pass(factory));
        List<Page> pages = Collections.synchronizedList(new ArrayList<>());
        List<Driver> toRun = new ArrayList<>();
        for (int i = 0; i < drivers; i++) {
            DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
            toRun.add(
                TestDriverFactory.create(
                    driverContext,
                    operatorFactory.get(driverContext),
                    List.of(),
                    new TestResultPageSinkOperator(pages::add)
                )
            );
        }
        new TestDriverRunner().run(toRun);
        return pages;
    }

    private List<Page> runChain(BlockFactory factory, DataPartitioning partitioning, AggregatorMode mode, Supplier<SourcePass> pass)
        throws IOException {
        return runChain(factory, partitioning, aggregation(mode, 1), pass);
    }

    private List<Page> runChain(
        BlockFactory factory,
        DataPartitioning partitioning,
        Operator.OperatorFactory aggregation,
        Supplier<SourcePass> pass
    ) throws IOException {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator source = chainSource(partitioning, pass).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(
                driverContext,
                source,
                List.of(aggregation.get(driverContext)),
                new TestResultPageSinkOperator(pages::add)
            )
        );
        return pages;
    }

    /** Groups by the long column at {@code groupChannel} and aggregates the long column at {@code valueChannel}. */
    private static Operator.OperatorFactory groupedAggregation(AggregatorMode mode, int groupChannel, int valueChannel) {
        return groupedAggregation(mode, groupChannel, valueChannel, false);
    }

    /**
     * {@code emitEveryBatch} makes a partial aggregation emit what it has after every batch it reads, which a grouping does on its own
     * only when its keys are mostly unique.
     */
    private static Operator.OperatorFactory groupedAggregation(
        AggregatorMode mode,
        int groupChannel,
        int valueChannel,
        boolean emitEveryBatch
    ) {
        List<Integer> sum;
        List<Integer> max;
        List<Integer> count;
        if (mode.isInputPartial()) {
            sum = List.of(groupChannel + 1, groupChannel + 2, groupChannel + 3);
            max = List.of(groupChannel + 4, groupChannel + 5);
            count = List.of(groupChannel + 6, groupChannel + 7);
        } else {
            sum = max = count = List.of(valueChannel);
        }
        return new HashAggregationOperator.Builder().mode(mode)
            .groups(List.of(new BlockHash.GroupSpec(groupChannel, ElementType.LONG)))
            .aggregators(
                List.of(
                    new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(mode, sum),
                    new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(mode, max),
                    CountAggregatorFunction.supplier().groupingAggregatorFactory(mode, count)
                )
            )
            .partialEmit(emitEveryBatch ? 1 : between(1, 100), emitEveryBatch ? 0.0 : randomDoubleBetween(0.1, 10.0, true))
            .maxPageSize(between(1, 64))
            .build();
    }

    /** The final aggregates of partial pages, by group. */
    private Map<Object, List<Object>> combinedGroups(BlockFactory factory, List<Page> partials) {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> combined = new TestDriverRunner().builder(driverContext)
            .input(partials.iterator())
            .run(groupedAggregation(AggregatorMode.FINAL, 0, 0));
        return groups(combined);
    }

    private static Map<Object, List<Object>> groups(List<Page> pages) {
        Map<Object, List<Object>> groups = new TreeMap<>();
        for (Page page : pages) {
            try {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    List<Object> values = new ArrayList<>();
                    for (int b = 1; b < page.getBlockCount(); b++) {
                        values.add(BlockUtils.toJavaObject(page.getBlock(b), position));
                    }
                    assertThat(groups.put(BlockUtils.toJavaObject(page.getBlock(0), position), values), nullValue());
                }
            } finally {
                page.releaseBlocks();
            }
        }
        return groups;
    }

    private static List<Object> values(List<Page> pages) {
        assertThat(pages, hasSize(1));
        Page page = pages.get(0);
        try {
            assertThat(page.getPositionCount(), equalTo(1));
            List<Object> values = new ArrayList<>();
            for (int b = 0; b < page.getBlockCount(); b++) {
                values.add(BlockUtils.toJavaObject(page.getBlock(b), 0));
            }
            return values;
        } finally {
            page.releaseBlocks();
        }
    }

    private static final class FailingEvaluator implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            throw new IllegalStateException("simulated failure");
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }
}
