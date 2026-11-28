/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.FixedBitSet;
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

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * A {@link DocFilterQuery} built from a function of {@link DriverContext}, run by a {@link LuceneSourceOperator}: every tree
 * must be built for the driver that runs the operator, and every tree must be closed once the operator is, whether or not
 * its segment was read to the end.
 */
public class DocFilterQueryDriverTests extends ComputeTestCase {
    private BlockFactory factory;
    private DocFilterFixture index;
    private MockShardContext shard;
    private List<DriverContext> builtFor;
    private List<Tracked> trees;

    @Before
    public void buildIndex() throws IOException {
        factory = blockFactory();
        index = new DocFilterFixture();
        shard = new MockShardContext(index.reader, 0);
        builtFor = Collections.synchronizedList(new ArrayList<>());
        trees = Collections.synchronizedList(new ArrayList<>());
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryTreeIsBuiltForTheDriverThatRunsTheOperator() throws IOException {
        DriverContext driverContext = driverContext();

        int emitted = run(driverContext, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT);

        assertThat(emitted, greaterThan(0));
        assertThat(trees, not(empty()));
        assertThat(builtFor, everyItem(sameInstance(driverContext)));
    }

    public void testEveryTreeIsClosedOnceWhenTheOperatorReadsToTheEnd() throws IOException {
        run(driverContext(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT);

        assertThat(trees, not(empty()));
        for (Tracked tree : trees) {
            assertThat(tree.closes.get(), is(1));
        }
    }

    public void testALimitClosesEveryTree() throws IOException {
        int emitted = run(driverContext(), DataPartitioning.SHARD, 1);

        assertThat(emitted, is(1));
        assertThat(trees, not(empty()));
        for (Tracked tree : trees) {
            assertThat(tree.closes.get(), is(1));
        }
    }

    public void testATreeOfAnUnfinishedSegmentIsClosedWithTheOperator() throws IOException {
        DriverContext driverContext = driverContext();
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext);

        Page page = operator.getOutput();
        while (page == null) {
            page = operator.getOutput();
        }
        assertThat(page.getPositionCount(), greaterThan(0));
        page.releaseBlocks();

        assertThat(trees, hasSize(1));
        assertThat(trees.get(0).closes.get(), is(0));
        operator.close();
        assertThat(trees.get(0).closes.get(), is(1));
    }

    public void testACancelledDriverClosesEveryTree() throws IOException {
        DriverContext driverContext = driverContext();
        LuceneSourceOperator.Factory operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT);
        AtomicReference<Driver> driver = new AtomicReference<>();
        driver.set(TestDriverFactory.create(driverContext, operator.get(driverContext), List.of(), new PageConsumerOperator(page -> {
            page.releaseBlocks();
            driver.get().cancel("cancelled by the test");
        })));

        Exception failure = expectThrows(Exception.class, () -> new TestDriverRunner().run(driver.get()));

        assertThat(ExceptionsHelper.unwrap(failure, TaskCancelledException.class), notNullValue());
        assertThat(trees, not(empty()));
        for (Tracked tree : trees) {
            assertThat(tree.closes.get(), is(1));
        }
    }

    public void testATreeIsClosedWhenTheDriverMovesToAnotherThread() throws Exception {
        DriverContext driverContext = driverContext();
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT).get(driverContext);
        try {
            nextPage(operator).releaseBlocks();
            assertThat(trees, hasSize(1));
            assertThat(trees.get(0).closes.get(), is(0));

            AtomicReference<Page> page = new AtomicReference<>();
            Thread other = new Thread(() -> page.set(nextPage(operator)));
            other.start();
            other.join();
            page.get().releaseBlocks();

            assertThat(trees, hasSize(2));
            assertThat(trees.get(0).closes.get(), is(1));
            assertThat(trees.get(1).closes.get(), is(0));
        } finally {
            operator.close();
        }
        for (Tracked tree : trees) {
            assertThat(tree.closes.get(), is(1));
        }
    }

    private static Page nextPage(Operator operator) {
        Page page = operator.getOutput();
        while (page == null) {
            page = operator.getOutput();
        }
        return page;
    }

    public void testDriversSharingAFactoryNeverBuildATreeForAnotherDriver() throws IOException {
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
        for (Tracked tree : trees) {
            assertThat(tree.closes.get(), is(1));
        }
        OperatorTestCase.assertDriverContext(first);
        OperatorTestCase.assertDriverContext(second);
    }

    private DriverContext driverContext() {
        return new DriverContext(nonBreakingBigArrays(), factory, null);
    }

    private LuceneSourceOperator.Factory operatorFactory(DataPartitioning partitioning, int limit) {
        DocFilterQuery query = new DocFilterQuery(driver -> {
            builtFor.add(driver);
            try {
                Tracked tree = new Tracked(
                    NativeDocFilter.of(NativeDocFilter.weight(shard.searcher(), new TermQuery(new Term("category", "a"))))
                );
                trees.add(tree);
                return tree;
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }, randomFrom(37, 64, 128), "driver");
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            16,
            limit,
            false,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        );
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

    private static final class Tracked implements DocFilter {
        private final DocFilter delegate;
        final AtomicInteger closes = new AtomicInteger();

        private Tracked(DocFilter delegate) {
            this.delegate = delegate;
        }

        @Override
        public void filter(DocWindow window, FixedBitSet inPlay) throws IOException {
            delegate.filter(window, inPlay);
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            delegate.close();
        }
    }
}
