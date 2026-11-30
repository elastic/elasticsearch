/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.compute.pass.SourcePass;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.tasks.TaskCancelledException;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.compute.lucene.pass.PassOperators.category;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * A pass a {@link LuceneSourceOperator} builds from a function of {@link DriverContext}: every pass must be built for the driver
 * that runs the operator, and every pass must be closed once the operator is, whether or not its segment was read to the end.
 */
public class SourcePassDriverTests extends ComputeTestCase {
    private BlockFactory factory;
    private SourcePassFixture index;
    private MockShardContext shard;
    private List<DriverContext> builtFor;
    private List<Tracked> passes;
    private Failure failure = Failure.NONE;

    @Before
    public void buildIndex() throws IOException {
        factory = blockFactory();
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
        builtFor = Collections.synchronizedList(new ArrayList<>());
        passes = Collections.synchronizedList(new ArrayList<>());
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryPassIsBuiltForTheDriverThatRunsTheOperator() throws IOException {
        DriverContext driverContext = driverContext();

        int emitted = run(driverContext, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT);

        assertThat(emitted, greaterThan(0));
        assertThat(passes, not(empty()));
        assertThat(builtFor, everyItem(sameInstance(driverContext)));
    }

    public void testEveryPassIsClosedOnceWhenTheOperatorReadsToTheEnd() throws IOException {
        run(driverContext(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT);

        assertThat(passes, not(empty()));
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
    }

    public void testALimitClosesEveryPass() throws IOException {
        int emitted = run(driverContext(), DataPartitioning.SHARD, 1);

        assertThat(emitted, is(1));
        assertThat(passes, not(empty()));
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
    }

    public void testThePassOfAnUnfinishedSegmentIsClosedWithTheOperator() throws IOException {
        DriverContext driverContext = driverContext();
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext);

        Page page = operator.getOutput();
        while (page == null) {
            page = operator.getOutput();
        }
        assertThat(page.getPositionCount(), greaterThan(0));
        page.releaseBlocks();

        assertThat(passes, hasSize(1));
        assertThat(passes.get(0).closes.get(), is(0));
        operator.close();
        assertThat(passes.get(0).closes.get(), is(1));
    }

    public void testACancelledDriverClosesEveryPass() throws IOException {
        DriverContext driverContext = driverContext();
        LuceneSourceOperator.Factory operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT);
        AtomicReference<Driver> driver = new AtomicReference<>();
        driver.set(TestDriverFactory.create(driverContext, operator.get(driverContext), List.of(), new PageConsumerOperator(page -> {
            page.releaseBlocks();
            driver.get().cancel("cancelled by the test");
        })));

        Exception failure = expectThrows(Exception.class, () -> new TestDriverRunner().run(driver.get()));

        assertThat(ExceptionsHelper.unwrap(failure, TaskCancelledException.class), notNullValue());
        assertThat(passes, not(empty()));
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
    }

    public void testThePassIsClosedWhenTheDriverMovesToAnotherThread() throws Exception {
        DriverContext driverContext = driverContext();
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext);
        try {
            nextPage(operator).releaseBlocks();
            assertThat(passes, hasSize(1));
            assertThat(passes.get(0).closes.get(), is(0));

            AtomicReference<Page> page = new AtomicReference<>();
            Thread other = new Thread(() -> page.set(nextPage(operator)));
            other.start();
            other.join();
            page.get().releaseBlocks();

            assertThat(passes, hasSize(2));
            assertThat(passes.get(0).closes.get(), is(1));
            assertThat(passes.get(1).closes.get(), is(0));
        } finally {
            operator.close();
        }
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
    }

    public void testAFailingStageLeavesThePassToBeClosedExactlyOnceByTheOperator() {
        failure = Failure.RUN;
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext());
        try {
            expectThrows(IllegalStateException.class, () -> nextPage(operator));
            assertThat(passes, hasSize(1));
            assertThat(passes.get(0).closes.get(), is(0));
        } finally {
            operator.close();
        }
        assertThat(passes.get(0).closes.get(), is(1));
    }

    public void testAFailingPrepareClosesThePassBeforeTheFailureEscapes() {
        failure = Failure.PREPARE;
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext());
        try {
            expectThrows(RuntimeException.class, () -> nextPage(operator));
            assertThat(passes, not(empty()));
            for (Tracked pass : passes) {
                assertThat(pass.closes.get(), is(1));
            }
        } finally {
            operator.close();
        }
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
    }

    public void testASourceThatNeedsScoresCannotRunAPass() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new LuceneSourceOperator.Factory(
                new IndexedByShardIdFromSingleton<>(shard),
                ignored -> List.of(new LuceneSliceQueue.QueryAndTags(category("a"), List.of())),
                DataPartitioning.SEGMENT,
                DataPartitioning.AutoStrategy.DEFAULT,
                LuceneOperator.SMALL_INDEX_BOUNDARY,
                1,
                16,
                LuceneOperator.NO_LIMIT,
                true,
                () -> 0L,
                1,
                QueryWarnings.EMIT
            ).runPass(new PassSource((driver, shardIndex) -> SourcePass.of(new AndStage()), 64))
        );
        assertThat(e.getMessage(), containsString("cannot produce scores"));
    }

    private static Page nextPage(Operator operator) {
        Page page = operator.getOutput();
        while (page == null) {
            page = operator.getOutput();
        }
        return page;
    }

    public void testDriversSharingAFactoryNeverBuildAPassForAnotherDriver() throws IOException {
        DriverContext first = driverContext();
        DriverContext second = driverContext();
        LuceneSourceOperator.Factory operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT);

        List<Page> pages = new ArrayList<>();
        new TestDriverRunner().run(
            List.of(
                TestDriverFactory.create(first, operator.get(first), List.of(), new TestResultPageSinkOperator(pages::add)),
                TestDriverFactory.create(second, operator.get(second), List.of(), new TestResultPageSinkOperator(pages::add))
            )
        );
        pages.forEach(Page::releaseBlocks);

        assertThat(builtFor, not(empty()));
        assertTrue(builtFor.stream().allMatch(context -> context == first || context == second));
        for (Tracked pass : passes) {
            assertThat(pass.closes.get(), is(1));
        }
        OperatorTestCase.assertDriverContext(first);
        OperatorTestCase.assertDriverContext(second);
    }

    private DriverContext driverContext() {
        return new DriverContext(nonBreakingBigArrays(), factory, null);
    }

    private LuceneSourceOperator.Factory operatorFactory(DataPartitioning partitioning, int limit) {
        return PassOperators.factory(shard, category("a"), new PassSource((driver, shardIndex) -> {
            builtFor.add(driver);
            Tracked pass = new Tracked(new AndStage(), failure);
            passes.add(pass);
            return SourcePass.of(pass);
        }, randomFrom(37, 64, 128)), partitioning, 16, limit, randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE));
    }

    private int run(DriverContext driverContext, DataPartitioning partitioning, int limit) throws IOException {
        LuceneSourceOperator.Factory operator = operatorFactory(partitioning, limit);
        List<Page> pages = new ArrayList<>();
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator.get(driverContext), List.of(), new TestResultPageSinkOperator(pages::add))
        );
        OperatorTestCase.assertDriverContext(driverContext);
        int emitted = 0;
        for (Page page : pages) {
            emitted += page.getPositionCount();
            page.releaseBlocks();
        }
        return emitted;
    }

    private enum Failure {
        NONE,
        PREPARE,
        RUN
    }

    private static final class Tracked implements SegmentStage {
        private final PassStage delegate;
        private final Failure failure;
        final AtomicInteger closes = new AtomicInteger();

        private Tracked(PassStage delegate, Failure failure) {
            this.delegate = delegate;
            this.failure = failure;
        }

        @Override
        public void prepare(LeafReaderContext leaf) {
            if (failure == Failure.PREPARE) {
                throw new IllegalStateException("prepare failed");
            }
        }

        @Override
        public void run(Batch batch) throws IOException {
            if (failure == Failure.RUN) {
                throw new IllegalStateException("run failed");
            }
            delegate.run(batch);
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            delegate.close();
        }
    }
}
