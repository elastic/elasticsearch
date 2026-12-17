/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.logging.log4j.Level;
import org.apache.lucene.index.IndexReader;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkOperator;
import org.elasticsearch.compute.operator.exchange.ExchangeSource;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceOperator;
import org.elasticsearch.compute.operator.exchange.LocalExchange;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.FakeCpuClock;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DriverTests extends ESTestCase {
    /**
     * Runs a driver to completion in a single call and asserts that the
     * status and profile returned makes sense.
     */
    public void testProfileAndStatusFinishInOneRound() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(1, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startEpoch = randomNonNegativeLong();
        long startNanos = randomLong();
        long waitTime = randomLongBetween(1000, 100000);
        long tickTime = randomLongBetween(1, 10000);

        Driver driver = createDriver(
            startEpoch,
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueDays(10)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);

        logger.info("status {}", driver.status());
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.QUEUED));
        assertThat(driver.status().threadName(), equalTo(""));
        assertThat(driver.status().started(), equalTo(startEpoch));
        assertThat(driver.status().cpuNanos(), equalTo(0L));
        assertThat(driver.status().driverNanos(), equalTo(0L));
        assertThat(driver.status().iterations(), equalTo(0L));
        driver.run(TimeValue.timeValueSeconds(Long.MAX_VALUE), Integer.MAX_VALUE, nowSupplier);
        logger.info("status {}", driver.status());
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().threadName(), equalTo(Thread.currentThread().getName()));
        assertThat(driver.status().started(), equalTo(startEpoch));
        long sumRunningTime = tickTime * (nowSupplier.callCount - 1);
        assertThat(driver.status().driverNanos(), equalTo(sumRunningTime));
        assertThat(driver.status().iterations(), equalTo((long) inPages.size()));

        logger.info("profile {}", driver.profile());
        assertThat(driver.profile().tookNanos(), equalTo(waitTime + sumRunningTime));
        assertThat(driver.profile().driverNanos(), equalTo(sumRunningTime));
        assertThat(driver.profile().iterations(), equalTo((long) inPages.size()));
    }

    /**
     * The running time of a driver whose source reads no shard is charged to its load target, once, however often its status
     * is updated.
     */
    public void testChargesItsRunningTimeToItsLoadTarget() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(1, 100, DriverTests::randomPage);
        long startNanos = randomLong();
        long tickTime = randomLongBetween(1, 10000);
        Driver driver = createDriver(
            randomNonNegativeLong(),
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            new ArrayList<>(),
            TimeValue.timeValueNanos(randomLongBetween(1, tickTime * 10))
        );
        AtomicLong charged = new AtomicLong();
        driver.loadTarget((nanos, cpuNanos, finishNanos) -> charged.addAndGet(nanos));

        driver.run(TimeValue.timeValueSeconds(Long.MAX_VALUE), Integer.MAX_VALUE, new NowSupplier(startNanos, 0, tickTime));

        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().driverNanos(), greaterThan(0L));
        assertThat(charged.get(), equalTo(driver.status().driverNanos()));
        assertThat(driver.searchLoad().snapshot().loadNanos(), equalTo(charged.get()));
    }

    /**
     * An operator that removes an async action on the thread running the driver loop doesn't charge the loop's time, which the
     * driver charges itself, so the pool task running the driver is charged no more than the time it ran.
     */
    public void testRemovingAnAsyncActionInTheLoopChargesItsTimeOnce() throws Exception {
        EsThreadPoolExecutor pool = EsExecutors.newFixed(
            "test",
            1,
            -1,
            EsExecutors.daemonThreadFactory("test", "load"),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.builder().trackExecutionTime(0.3).attributeTaskLoad().build()
        );
        try {
            DriverContext driverContext = driverContext();
            Driver driver = new Driver(
                "unset",
                "test",
                "test",
                "test",
                randomNonNegativeLong(),
                System.nanoTime(),
                driverContext,
                () -> "unset",
                new CannedSourceOperator(randomList(1, 5, DriverTests::randomPage).iterator()),
                List.of(new AbstractPageMappingOperator() {
                    @Override
                    protected Page process(Page page) {
                        spin(TimeUnit.MILLISECONDS.toNanos(5));
                        driverContext.addAsyncAction();
                        driverContext.removeAsyncAction();
                        return page;
                    }

                    @Override
                    public String toString() {
                        return "async_action_operator";
                    }
                }),
                new TestResultPageSinkOperator(Page::releaseBlocks),
                TimeValue.timeValueHours(1),
                () -> {}
            );
            driver.loadTarget((nanos, cpuNanos, finishNanos) -> {});
            long startNanos = System.nanoTime();
            PlainActionFuture<Long> elapsed = new PlainActionFuture<>();
            pool.execute(ActionRunnable.supply(elapsed, () -> {
                driver.run(TimeValue.timeValueHours(1), Integer.MAX_VALUE, System::nanoTime);
                return System.nanoTime() - startNanos;
            }));
            long elapsedNanos = elapsed.get(10, TimeUnit.SECONDS);
            assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
            assertThat(driver.searchLoad().snapshot().loadNanos(), greaterThan(0L));
            assertThat(driver.searchLoad().snapshot().loadNanos(), lessThanOrEqualTo(elapsedNanos));
        } finally {
            ThreadPool.terminate(pool, 10, TimeUnit.SECONDS);
        }
    }

    /**
     * A source that reads several shards counts the rows it emitted from each, and shares the time between them by those rows.
     */
    public void testSourceCountsTheRowsOfEachShard() {
        var first = new LuceneSourceOperatorTests.MockShardContext((IndexReader) null, 0);
        var second = new LuceneSourceOperatorTests.MockShardContext((IndexReader) null, 1);
        var empty = new LuceneSourceOperatorTests.MockShardContext((IndexReader) null, 2);
        SourceOperator source = new CannedSourceOperator(List.<Page>of().iterator()) {
            @Override
            protected List<ShardLoad> shardLoadDelta(long now) {
                return List.of(new ShardLoad(first, 0, 3), new ShardLoad(second, 0, 1), new ShardLoad(empty, 0, 0));
            }
        };
        QueryLoad driverLoad = new QueryLoad();
        assertTrue(source.reportSearchLoad(400, System.nanoTime(), driverLoad));
        assertThat(driverLoad.snapshot().loadNanos(), equalTo(400L));
        assertThat(first.rowsEmitted(), equalTo(3L));
        assertThat(second.rowsEmitted(), equalTo(1L));
        assertThat(empty.rowsEmitted(), equalTo(0L));
        assertThat(first.stats().totalSearchLoadNanos(), equalTo(300L));
        assertThat(second.stats().totalSearchLoadNanos(), equalTo(100L));
    }

    /**
     * The time of a driver is charged once: to the shard its source reads until the source closes, then to its load target.
     */
    public void testChargesItsTimeOnceWhenItsSourceClosesFirst() {
        var shard = new LuceneSourceOperatorTests.MockShardContext((IndexReader) null, 0);
        SourceOperator source = new CannedSourceOperator(randomList(1, 100, DriverTests::randomPage).iterator()) {
            @Override
            protected List<ShardLoad> shardLoadDelta(long now) {
                return List.of(new ShardLoad(shard, 0, 1));
            }
        };
        long startNanos = randomLong();
        long tickTime = randomLongBetween(1, 10000);
        Driver driver = new Driver(
            "unset",
            "test",
            "test",
            "test",
            randomNonNegativeLong(),
            startNanos,
            driverContext(),
            () -> "unset",
            source,
            // keeps the pages until the source finished, so the driver runs on after the source closed
            List.of(new HoldUntilFinishedOperator()),
            new TestResultPageSinkOperator(page -> {}),
            TimeValue.timeValueNanos(randomLongBetween(1, tickTime * 10)),
            () -> {}
        );
        AtomicLong charged = new AtomicLong();
        driver.loadTarget((nanos, cpuNanos, finishNanos) -> charged.addAndGet(nanos));

        driver.run(TimeValue.timeValueSeconds(Long.MAX_VALUE), Integer.MAX_VALUE, new NowSupplier(startNanos, 0, tickTime));

        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        long shardNanos = shard.stats().totalSearchLoadNanos();
        assertThat(shardNanos, greaterThan(0L));
        assertThat(charged.get(), greaterThan(0L));
        assertThat(shardNanos + charged.get(), equalTo(driver.status().driverNanos()));
        assertThat(driver.searchLoad().snapshot().loadNanos(), equalTo(driver.status().driverNanos()));
    }

    /**
     * A finished driver must not keep its operators reachable. An operator gives its memory back to the breaker when it
     * closes, and the runner holds every driver of a request until the last one is done, so whatever a finished driver
     * still refers to is memory that nothing accounts for.
     */
    public void testFinishedDriverDoesNotHoldItsOperators() throws Exception {
        List<WeakReference<Operator>> operators = new ArrayList<>();
        Driver driver = labelledDriver(operators, false);
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertLabelled(driver.status().completedOperators());
        assertUnreachable(operators);
        Reference.reachabilityFence(driver);
    }

    /**
     * Like {@link #testFinishedDriverDoesNotHoldItsOperators}, for a driver that is aborted while its operators are active.
     */
    public void testAbortedDriverDoesNotHoldItsOperators() throws Exception {
        List<WeakReference<Operator>> operators = new ArrayList<>();
        Driver driver = labelledDriver(operators, true);
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertLabelled(driver.status().completedOperators());
        assertUnreachable(operators);
        Reference.reachabilityFence(driver);
    }

    /** The operators of {@link #labelledDriver} report their labels however the driver closed them. */
    private static void assertLabelled(List<OperatorStatus> completed) {
        assertThat(completed.stream().map(OperatorStatus::planNodeId).toList(), equalTo(List.of("source", "intermediate", "sink")));
        assertThat(
            completed.stream().map(OperatorStatus::exchangeId).toList(),
            equalTo(Arrays.asList("source exchange", null, "sink exchange"))
        );
    }

    private static void assertUnreachable(List<WeakReference<Operator>> operators) throws Exception {
        assertBusy(() -> {
            System.gc();
            for (WeakReference<Operator> operator : operators) {
                assertNull("the driver still holds an operator", operator.get());
            }
        }, 10, TimeUnit.SECONDS);
    }

    /**
     * A driver whose operators have plan node and exchange ids, either run to completion or aborted before it runs.
     * It is built here so that no local variable of the test keeps the operators alive.
     */
    private Driver labelledDriver(List<WeakReference<Operator>> operators, boolean abort) {
        SourceOperator source = new CannedSourceOperator(randomList(1, 10, DriverTests::randomPage).iterator());
        Operator intermediate = new HoldUntilFinishedOperator();
        SinkOperator sink = new TestResultPageSinkOperator(page -> {});
        Driver driver = TestDriverFactory.create(driverContext(), source, List.of(intermediate), sink);
        Map<Operator, String> planNodeIds = new IdentityHashMap<>();
        planNodeIds.put(source, "source");
        planNodeIds.put(intermediate, "intermediate");
        planNodeIds.put(sink, "sink");
        Map<Operator, String> exchangeIds = new IdentityHashMap<>();
        exchangeIds.put(source, "source exchange");
        exchangeIds.put(sink, "sink exchange");
        // the driver must cope with maps it can't change
        driver.setPlanNodeIds(randomBoolean() ? planNodeIds : Collections.unmodifiableMap(planNodeIds));
        driver.setExchangeIds(randomBoolean() ? exchangeIds : Collections.unmodifiableMap(exchangeIds));
        for (Operator operator : List.of(source, intermediate, sink)) {
            operators.add(new WeakReference<>(operator));
        }
        if (abort) {
            driver.abort(new RuntimeException("test"), ActionListener.noop());
        } else {
            driver.run(TimeValue.timeValueSeconds(Long.MAX_VALUE), Integer.MAX_VALUE, System::nanoTime);
        }
        return driver;
    }

    /**
     * Returns the pages it receives only once its input finished.
     */
    private static class HoldUntilFinishedOperator implements Operator {
        private final Deque<Page> pages = new ArrayDeque<>();
        private boolean inputFinished;

        @Override
        public boolean needsInput() {
            return inputFinished == false;
        }

        @Override
        public void addInput(Page page) {
            pages.add(page);
        }

        @Override
        public void finish() {
            inputFinished = true;
        }

        @Override
        public boolean isFinished() {
            return inputFinished && pages.isEmpty();
        }

        @Override
        public boolean canProduceMoreDataWithoutExtraInput() {
            return inputFinished && pages.isEmpty() == false;
        }

        @Override
        public Page getOutput() {
            return inputFinished ? pages.poll() : null;
        }

        @Override
        public void close() {
            Releasables.close(pages.stream().map(page -> (Releasable) page::releaseBlocks).toList());
        }
    }

    /**
     * Runs the driver processing a single page at a time and asserting that
     * the status reported between each call is sane. And that the profile
     * returned after completion is sane.
     */
    public void testProfileAndStatusOneIterationAtATime() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startEpoch = randomNonNegativeLong();
        long startNanos = randomLong();
        long waitTime = randomLongBetween(1000, 100000);
        long tickTime = randomLongBetween(1, 10000);

        Driver driver = createDriver(
            startEpoch,
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueDays(10)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);
        for (int i = 0; i < inPages.size(); i++) {
            logger.info("status {} {}", i, driver.status());
            assertThat(driver.status().status(), equalTo(i == 0 ? DriverStatus.Status.QUEUED : DriverStatus.Status.WAITING));
            assertThat(driver.status().started(), equalTo(startEpoch));
            assertThat(driver.status().iterations(), equalTo((long) i));
            assertThat(driver.status().driverNanos(), equalTo(tickTime * i));
            driver.run(TimeValue.timeValueSeconds(Long.MAX_VALUE), 1, nowSupplier);
        }

        logger.info("status {}", driver.status());
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().started(), equalTo(startEpoch));
        assertThat(driver.status().iterations(), equalTo((long) inPages.size()));
        assertThat(driver.status().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));

        logger.info("profile {}", driver.profile());
        assertThat(driver.profile().tookNanos(), equalTo(waitTime + tickTime * (nowSupplier.callCount - 1)));
        assertThat(driver.profile().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));
        assertThat(driver.profile().iterations(), equalTo((long) inPages.size()));
    }

    /**
     * Runs the driver processing a single page at a time via a synthetic timeout
     * and asserting that the status reported between each call is sane. And that
     * the profile returned after completion is sane.
     */
    public void testProfileAndStatusTimeout() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startEpoch = randomNonNegativeLong();
        long startNanos = randomLong();
        long waitTime = randomLongBetween(1000, 100000);
        long tickTime = randomLongBetween(1, 10000);

        Driver driver = createDriver(
            startEpoch,
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueNanos(tickTime)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);
        for (int i = 0; i < inPages.size(); i++) {
            logger.info("status {} {}", i, driver.status());
            assertThat(driver.status().status(), equalTo(i == 0 ? DriverStatus.Status.QUEUED : DriverStatus.Status.WAITING));
            assertThat(driver.status().started(), equalTo(startEpoch));
            assertThat(driver.status().iterations(), equalTo((long) i));
            assertThat(driver.status().driverNanos(), equalTo(tickTime * i));
            driver.run(TimeValue.timeValueNanos(tickTime), Integer.MAX_VALUE, nowSupplier);
        }

        logger.info("status {}", driver.status());
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().started(), equalTo(startEpoch));
        assertThat(driver.status().iterations(), equalTo((long) inPages.size()));
        assertThat(driver.status().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));

        logger.info("profile {}", driver.profile());
        assertThat(driver.profile().tookNanos(), equalTo(waitTime + tickTime * (nowSupplier.callCount - 1)));
        assertThat(driver.profile().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));
        assertThat(driver.profile().iterations(), equalTo((long) inPages.size()));
    }

    public void testProfileAndStatusInterval() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startEpoch = randomNonNegativeLong();
        long startNanos = randomLong();
        long waitTime = randomLongBetween(10000, 100000);
        long tickTime = randomLongBetween(10000, 100000);
        long statusInterval = randomLongBetween(1, 10);

        Driver driver = createDriver(
            startEpoch,
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueNanos(statusInterval)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);

        int iterationsPerTick = randomIntBetween(1, 10);

        for (int i = 0; i < inPages.size(); i += iterationsPerTick) {
            logger.info("status {} {}", i, driver.status());
            assertThat(driver.status().status(), equalTo(i == 0 ? DriverStatus.Status.QUEUED : DriverStatus.Status.WAITING));
            assertThat(driver.status().started(), equalTo(startEpoch));
            assertThat(driver.status().iterations(), equalTo((long) i));
            assertThat(driver.status().driverNanos(), equalTo(tickTime * i));
            driver.run(TimeValue.timeValueDays(10), iterationsPerTick, nowSupplier);
        }

        logger.info("status {}", driver.status());
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().started(), equalTo(startEpoch));
        assertThat(driver.status().iterations(), equalTo((long) inPages.size()));
        assertThat(driver.status().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));

        logger.info("profile {}", driver.profile());
        assertThat(driver.profile().tookNanos(), equalTo(waitTime + tickTime * (nowSupplier.callCount - 1)));
        assertThat(driver.profile().driverNanos(), equalTo(tickTime * (inPages.size() + 1)));
        assertThat(driver.profile().iterations(), equalTo((long) inPages.size()));
    }

    /**
     * Runs the driver with separate fake wall and thread CPU clocks, across slices that end on the iteration limit, on
     * periodic status updates and on completion. {@code cpuNanos} must be the sum of the thread CPU clock deltas inside
     * each slice, independent of the wall clock that drives {@code driverNanos}.
     */
    public void testCpuNanosUsesThreadCpuClock() {
        long cpuTickTime = randomLongBetween(1, 10000);
        // Thread CPU time starts at an arbitrary value, like the real per-thread counter.
        NowSupplier cpuSupplier = new NowSupplier(randomLongBetween(0, 1_000_000), 0, cpuTickTime);
        DriverContext driverContext = driverContext(new CpuTracker(cpuSupplier));
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startNanos = randomLong();
        long waitTime = randomLongBetween(1000, 100000);
        long tickTime = randomLongBetween(1, 10000);
        TimeValue statusInterval = randomBoolean() ? TimeValue.timeValueDays(10) : TimeValue.timeValueNanos(randomLongBetween(1, 10));

        Driver driver = createDriver(
            randomNonNegativeLong(),
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            statusInterval
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);
        int iterationsPerRun = randomIntBetween(1, 10);
        int runs = 0;
        while (driver.status().status() != DriverStatus.Status.DONE) {
            driver.run(TimeValue.timeValueDays(10), iterationsPerRun, nowSupplier);
            runs++;
        }

        // Each slice reads the CPU clock when it starts, at each status update and when it ends, and the deltas telescope.
        long expectedCpuNanos = cpuTickTime * (cpuSupplier.callCount - runs);
        assertThat(driverContext.cpuNanos(), equalTo(expectedCpuNanos));
        // The last slice ends after it publishes DONE. Driver#start publishes DONE again with that tick; run alone does not.
        assertThat(driver.status().cpuNanos(), equalTo(expectedCpuNanos - cpuTickTime));
        assertThat(driver.profile().cpuNanos(), equalTo(expectedCpuNanos - cpuTickTime));
        long expectedDriverNanos = tickTime * (nowSupplier.callCount - runs);
        assertThat(driver.status().driverNanos(), equalTo(expectedDriverNanos));
        assertThat(driver.profile().driverNanos(), equalTo(expectedDriverNanos));
        assertThat(driver.profile().iterations(), equalTo((long) inPages.size()));
    }

    /**
     * When the JVM can't measure thread CPU time the clock returns {@code -1}. {@code cpuNanos} stays 0 and
     * {@code driverNanos} still accumulates.
     */
    public void testCpuNanosZeroWhenThreadCpuUnsupported() {
        DriverContext driverContext = driverContext(new CpuTracker(() -> -1L));
        List<Page> inPages = randomList(1, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startNanos = randomLong();
        long tickTime = randomLongBetween(1, 10000);
        Driver driver = createDriver(
            randomNonNegativeLong(),
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueDays(10)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, randomLongBetween(1000, 100000), tickTime);
        driver.run(TimeValue.timeValueDays(10), Integer.MAX_VALUE, nowSupplier);

        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.profile().cpuNanos(), equalTo(0L));
        assertThat(driver.profile().driverNanos(), equalTo(tickTime * (nowSupplier.callCount - 1)));
    }

    /**
     * Like {@link #testCpuNanosUsesThreadCpuClock} but every slice except the last ends because the source blocks,
     * so the CPU and driver time of each slice must be published by the {@code ASYNC} status update. The status
     * interval is long so blocked slices have no periodic update and their deltas are fixed. An expectation derived
     * from how often the clocks were read would still match if the {@code ASYNC} update skipped the CPU clock.
     */
    public void testCpuNanosWhenSourceBlocks() {
        assertCpuNanosWhenSourceBlocks(randomLong());
    }

    /**
     * {@link #testCpuNanosWhenSourceBlocks} with a start time so close to {@link Long#MAX_VALUE} that the time of the
     * next periodic status update wraps around. The driver must not take the wrapped time as already passed and publish
     * an extra status update.
     */
    public void testCpuNanosWhenSourceBlocksAndNextStatusWraps() {
        assertCpuNanosWhenSourceBlocks(Long.MAX_VALUE - randomLongBetween(0, TimeValue.timeValueDays(10).nanos()));
    }

    private void assertCpuNanosWhenSourceBlocks(long startNanos) {
        long cpuTickTime = randomLongBetween(1, 10000);
        NowSupplier cpuSupplier = new NowSupplier(randomLongBetween(0, 1_000_000), 0, cpuTickTime);
        DriverContext driverContext = driverContext(new CpuTracker(cpuSupplier));
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long tickTime = randomLongBetween(1, 10000);

        BlockAfterEachPageSourceOperator source = new BlockAfterEachPageSourceOperator(inPages.iterator());
        Driver driver = createDriver(randomNonNegativeLong(), startNanos, driverContext, source, outPages, TimeValue.timeValueDays(10));

        NowSupplier nowSupplier = new NowSupplier(startNanos, randomLongBetween(1000, 100000), tickTime);
        int runs = 0;
        int blockedRuns = 0;
        while (driver.status().status() != DriverStatus.Status.DONE) {
            long cpuBefore = driverContext.cpuNanos();
            long driverBefore = driver.status().driverNanos();
            SubscribableListener<Void> blocked = driver.run(TimeValue.timeValueDays(10), Integer.MAX_VALUE, nowSupplier);
            runs++;
            if (blocked.isDone() == false) {
                blockedRuns++;
                assertThat(driver.status().status(), equalTo(DriverStatus.Status.ASYNC));
                // One iteration moves the page and the next sees the source blocked: the CPU clock is read when the slice
                // starts, at the RUNNING and ASYNC updates and when the slice ends, the wall clock at the start and after
                // each iteration. The tick that ends the slice is in the total but not in the published status.
                assertThat(driver.status().cpuNanos() - cpuBefore, equalTo(2 * cpuTickTime));
                assertThat(driverContext.cpuNanos() - driver.status().cpuNanos(), equalTo(cpuTickTime));
                assertThat(driver.status().driverNanos() - driverBefore, equalTo(2 * tickTime));
                source.unblock();
            }
        }

        assertThat(blockedRuns, equalTo(inPages.size() - 1));
        assertThat(outPages.size(), equalTo(inPages.size()));
        long expectedCpuNanos = cpuTickTime * (cpuSupplier.callCount - runs);
        assertThat(driverContext.cpuNanos(), equalTo(expectedCpuNanos));
        // The last slice ends after it publishes DONE. Driver#start publishes DONE again with that tick; run alone does not.
        assertThat(driver.profile().cpuNanos(), equalTo(expectedCpuNanos - cpuTickTime));
        assertThat(driver.profile().driverNanos(), equalTo(tickTime * (nowSupplier.callCount - runs)));
    }

    public void testUnchangedStatus() {
        DriverContext driverContext = driverContext();
        List<Page> inPages = randomList(2, 100, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();

        long startEpoch = randomNonNegativeLong();
        long startNanos = randomLong();
        long waitTime = randomLongBetween(10000, 100000);
        long tickTime = randomLongBetween(10000, 100000);
        long statusInterval = randomLongBetween(1, 10);

        Driver driver = createDriver(
            startEpoch,
            startNanos,
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            outPages,
            TimeValue.timeValueNanos(statusInterval)
        );

        NowSupplier nowSupplier = new NowSupplier(startNanos, waitTime, tickTime);

        int iterationsPerTick = randomIntBetween(1, 10);

        for (int i = 0; i < inPages.size(); i += iterationsPerTick) {
            DriverStatus initialStatus = driver.status();
            long completedOperatorsHash = initialStatus.completedOperators().hashCode();
            long activeOperatorsHash = initialStatus.activeOperators().hashCode();
            long sleepsHash = initialStatus.sleeps().hashCode();

            driver.run(TimeValue.timeValueDays(10), iterationsPerTick, nowSupplier);

            DriverStatus newStatus = driver.status();
            assertThat(newStatus, not(sameInstance(initialStatus)));
            assertThat(
                newStatus.completedOperators() != initialStatus.completedOperators()
                    || newStatus.completedOperators().hashCode() == completedOperatorsHash,
                equalTo(true)
            );
            assertThat(
                newStatus.activeOperators() != initialStatus.activeOperators()
                    || newStatus.activeOperators().hashCode() == activeOperatorsHash,
                equalTo(true)
            );
            assertThat(newStatus.sleeps() != initialStatus.sleeps() || newStatus.sleeps().hashCode() == sleepsHash, equalTo(true));
        }
    }

    public void testServerErrorsAreLoggedAsError() {
        for (RuntimeException failure : List.of(
            new IllegalStateException("simulated compute bug"),
            new ArrayIndexOutOfBoundsException("simulated broken invariant"),
            new RuntimeException(new IOException("io failure"))
        )) {
            assertFailureLogged(failure, failure.getClass(), Level.ERROR, "*Error running driver [test-task]*");
        }
    }

    @TestLogging(reason = "assert DEBUG user-error logging in Driver", value = "org.elasticsearch.compute.operator.Driver:DEBUG")
    public void testClientErrorsAreLoggedAsDebug() {
        for (RuntimeException failure : List.of(
            new ElasticsearchStatusException("bad request", RestStatus.BAD_REQUEST),
            new IllegalArgumentException("bad argument"),
            new CircuitBreakingException("too many bytes", CircuitBreaker.Durability.PERMANENT)
        )) {
            assertFailureLogged(failure, failure.getClass(), Level.DEBUG, "*User error running driver [test-task]*");
        }
    }

    @TestLogging(reason = "assert DEBUG cancellation logging in Driver", value = "org.elasticsearch.compute.operator.Driver:DEBUG")
    public void testTaskCancellationIsLoggedAsDebug() {
        assertFailureLogged(
            new TaskCancelledException("cancelled"),
            TaskCancelledException.class,
            Level.DEBUG,
            "*Cancelling running driver [test-task]*"
        );
    }

    private static Driver createDriver(
        long startEpoch,
        long startNanos,
        DriverContext driverContext,
        SourceOperator source,
        List<Page> outPages,
        TimeValue statusInterval
    ) {
        return new Driver(
            "unset",
            "test",
            "test",
            "test",
            startEpoch,
            startNanos,
            driverContext,
            () -> "unset",
            source,
            List.of(),
            new TestResultPageSinkOperator(outPages::add),
            statusInterval,
            () -> {}
        );
    }

    private static Driver createFailingDriver(DriverContext driverContext, RuntimeException failure) {
        return TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(List.of(new Page(driverContext.blockFactory().newConstantIntBlockWith(1, 1))).iterator()),
            List.of(new AbstractPageMappingOperator() {
                @Override
                protected Page process(Page page) {
                    throw failure;
                }

                @Override
                public String toString() {
                    return "failing_operator";
                }
            }),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
    }

    private void assertFailureLogged(
        RuntimeException failure,
        Class<? extends RuntimeException> expectedExceptionClass,
        Level expectedLogLevel,
        String expectedMessagePattern
    ) {
        Driver driver = createFailingDriver(driverContext(), failure);
        try {
            MockLog.assertThatLogger(
                () -> expectThrows(
                    expectedExceptionClass,
                    () -> driver.run(TimeValue.timeValueDays(1), Integer.MAX_VALUE, System::nanoTime)
                ),
                Driver.class,
                new MockLog.SeenEventExpectation(
                    "expected log event for " + failure.getClass().getSimpleName(),
                    Driver.class.getCanonicalName(),
                    expectedLogLevel,
                    expectedMessagePattern
                )
            );
        } finally {
            driver.close();
        }
    }

    /**
     * Blocks after each page until {@link #unblock} is called, so the driver ends the slice with a blocked listener.
     */
    private static class BlockAfterEachPageSourceOperator extends CannedSourceOperator {
        private SubscribableListener<Void> blocked;

        BlockAfterEachPageSourceOperator(Iterator<Page> pages) {
            super(pages);
        }

        @Override
        public Page getOutput() {
            blocked = new SubscribableListener<>();
            return super.getOutput();
        }

        @Override
        public IsBlockedResult isBlocked() {
            return blocked == null ? NOT_BLOCKED : new IsBlockedResult(blocked, "test blocked");
        }

        void unblock() {
            blocked.onResponse(null);
            blocked = null;
        }
    }

    static class NowSupplier implements LongSupplier {
        private final long startNanos;
        private final long waitTime;
        private final long tickTime;

        private int callCount;

        NowSupplier(long startNanos, long waitTime, long tickTime) {
            this.startNanos = startNanos;
            this.waitTime = waitTime;
            this.tickTime = tickTime;
        }

        @Override
        public long getAsLong() {
            return startNanos + waitTime + tickTime * callCount++;
        }
    }

    public void testThreadContext() throws Exception {
        DriverContext driverContext = driverContext();
        int asyncActions = randomIntBetween(0, 5);
        for (int i = 0; i < asyncActions; i++) {
            driverContext.addAsyncAction();
        }
        ThreadPool threadPool = threadPool();
        try {
            List<Page> inPages = randomList(1, 100, DriverTests::randomPage);
            List<Page> outPages = new ArrayList<>();
            WarningsOperator warning1 = new WarningsOperator(threadPool);
            WarningsOperator warning2 = new WarningsOperator(threadPool);
            CyclicBarrier allPagesProcessed = new CyclicBarrier(2);
            Driver driver = TestDriverFactory.create(driverContext, new CannedSourceOperator(inPages.iterator()) {
                @Override
                public Page getOutput() {
                    assertRunningWithRegularUser(threadPool);
                    return super.getOutput();
                }
            }, List.of(warning1, new SwitchContextOperator(driverContext, threadPool), warning2), new PageConsumerOperator(page -> {
                assertRunningWithRegularUser(threadPool);
                outPages.add(page);
                if (outPages.size() == inPages.size()) {
                    try {
                        allPagesProcessed.await(30, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
            }));
            ThreadContext threadContext = threadPool.getThreadContext();
            CountDownLatch driverCompleted = new CountDownLatch(1);
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("user", "user1");
                Driver.start(threadContext, threadPool.executor("esql"), driver, between(1, 1000), ActionListener.running(() -> {
                    try {
                        assertRunningWithRegularUser(threadPool);
                        assertThat(outPages, equalTo(inPages));
                        Map<String, Set<String>> actualResponseHeaders = new HashMap<>();
                        for (Map.Entry<String, List<String>> e : threadPool.getThreadContext().getResponseHeaders().entrySet()) {
                            actualResponseHeaders.put(e.getKey(), Sets.newHashSet(e.getValue()));
                        }
                        Map<String, Set<String>> expectedResponseHeaders = new HashMap<>(warning1.warnings);
                        for (Map.Entry<String, Set<String>> e : warning2.warnings.entrySet()) {
                            expectedResponseHeaders.merge(e.getKey(), e.getValue(), Sets::union);
                        }
                        assertThat(actualResponseHeaders, equalTo(expectedResponseHeaders));
                    } finally {
                        driverCompleted.countDown();
                    }
                }));
            }
            allPagesProcessed.await(30, TimeUnit.SECONDS);
            // race with the Driver to notify the listener
            for (int i = 0; i < asyncActions; i++) {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader("user", "system");
                    driverContext.removeAsyncAction();
                }
            }
            assertTrue(driverCompleted.await(30, TimeUnit.SECONDS));
        } finally {
            terminate(threadPool);
        }
    }

    public void testEarlyTermination() {
        DriverContext driverContext = driverContext();
        ThreadPool threadPool = threadPool();
        try {
            int positions = between(1000, 5000);
            List<Page> inPages = randomList(1, 100, () -> {
                var block = driverContext.blockFactory().newConstantIntBlockWith(randomInt(), positions);
                return new Page(block);
            });
            final var sourceOperator = new CannedSourceOperator(inPages.iterator());
            final int maxAllowedRows = between(1, 100);
            final AtomicInteger processedRows = new AtomicInteger(0);
            var sinkHandler = new ExchangeSinkHandler(positions, System::currentTimeMillis);
            var sinkOperator = new ExchangeSinkOperator(sinkHandler.createExchangeSink(() -> {}));
            final var delayOperator = new EvalOperator(driverContext, new ExpressionEvaluator() {
                @Override
                public Block eval(Page page) {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        driverContext.checkForEarlyTermination();
                        if (processedRows.incrementAndGet() >= maxAllowedRows) {
                            sinkHandler.fetchPageAsync(true, ActionListener.noop());
                        }
                    }
                    return driverContext.blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
                }

                @Override
                public long baseRamBytesUsed() {
                    return 0;
                }

                @Override
                public void close() {

                }
            });
            Driver driver = TestDriverFactory.create(driverContext, sourceOperator, List.of(delayOperator), sinkOperator);
            ThreadContext threadContext = threadPool.getThreadContext();
            PlainActionFuture<Void> future = new PlainActionFuture<>();

            Driver.start(threadContext, threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(processedRows.get(), equalTo(maxAllowedRows));
        } finally {
            terminate(threadPool);
        }
    }

    public void testRunsThroughComputeExecutor() {
        ThreadPool threadPool = threadPool();
        try {
            ComputeExecutor executor = new ComputeExecutor(threadPool.executor("esql"), threadPool.getThreadContext());
            int pairs = between(1, 20);
            List<List<Page>> inPages = new ArrayList<>();
            List<List<Page>> outPages = new ArrayList<>();
            List<PlainActionFuture<Void>> futures = new ArrayList<>();
            List<Driver> drivers = new ArrayList<>();
            for (int p = 0; p < pairs; p++) {
                List<Page> in = randomList(1, 50, DriverTests::randomPage);
                List<Page> out = new ArrayList<>();
                inPages.add(in);
                outPages.add(out);
                LocalExchange exchange = new LocalExchange(between(1, 3));
                Driver producer = TestDriverFactory.create(
                    driverContext(),
                    new CannedSourceOperator(in.iterator()),
                    List.of(),
                    new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
                );
                Driver consumer = TestDriverFactory.create(
                    driverContext(),
                    new ExchangeSourceOperator(exchange.exchangeSource()),
                    List.of(),
                    new PageConsumerOperator(out::add)
                );
                drivers.add(producer);
                drivers.add(consumer);
            }
            Collections.shuffle(drivers, random());
            for (Driver driver : drivers) {
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                futures.add(future);
                Driver.start(threadPool.getThreadContext(), executor, driver, between(1, 20), future);
            }
            for (PlainActionFuture<Void> future : futures) {
                future.actionGet(30, TimeUnit.SECONDS);
            }
            for (int p = 0; p < pairs; p++) {
                assertThat(outPages.get(p), equalTo(inPages.get(p)));
            }
            for (Driver driver : drivers) {
                assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
            }

        } finally {
            terminate(threadPool);
        }
    }

    /**
     * With a single worker thread, a woken consumer runs before the next pair is admitted, so pairs complete one at a time.
     * On the plain pool every producer starts and fills its buffer before any consumer gets a turn.
     */
    public void testResumedDriversBeforeNewDrivers() throws Exception {
        ThreadPool threadPool = new TestThreadPool(
            getTestClass().getSimpleName(),
            new FixedExecutorBuilder(Settings.EMPTY, "esql", 1, 1024, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            boolean ordered = randomBoolean();
            AtomicInteger turns = new AtomicInteger();
            ComputeExecutor executor = new ComputeExecutor(task -> {
                turns.incrementAndGet();
                threadPool.executor("esql").execute(task);
            }, threadPool.getThreadContext());
            int pairs = between(2, 20);
            AtomicInteger inFlight = new AtomicInteger();
            AtomicInteger maxInFlight = new AtomicInteger();
            List<PlainActionFuture<Void>> futures = new ArrayList<>();
            // hold the only thread until every driver is queued
            CountDownLatch gate = new CountDownLatch(1);
            threadPool.executor("esql").execute(() -> safeAwait(gate));
            for (int p = 0; p < pairs; p++) {
                // more pages than the buffer holds so every producer blocks at least once
                List<Page> in = randomList(4, 20, DriverTests::randomPage);
                LocalExchange exchange = new LocalExchange(between(1, 3));
                Driver producer = TestDriverFactory.create(driverContext(), new CannedSourceOperator(in.iterator()) {
                    boolean started;

                    @Override
                    public Page getOutput() {
                        if (started == false) {
                            started = true;
                            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                        }
                        return super.getOutput();
                    }
                }, List.of(), new ExchangeSinkOperator(exchange.exchangeSink(() -> {})));
                Driver consumer = TestDriverFactory.create(
                    driverContext(),
                    new ExchangeSourceOperator(exchange.exchangeSource()),
                    List.of(),
                    new PageConsumerOperator(Page::releaseBlocks)
                );
                PlainActionFuture<Void> producerDone = new PlainActionFuture<>();
                PlainActionFuture<Void> consumerDone = new PlainActionFuture<>();
                futures.add(producerDone);
                futures.add(consumerDone);
                if (ordered) {
                    Driver.start(threadPool.getThreadContext(), executor, producer, 10_000, producerDone);
                    Driver.start(
                        threadPool.getThreadContext(),
                        executor,
                        consumer,
                        10_000,
                        ActionListener.runBefore(consumerDone, inFlight::decrementAndGet)
                    );
                } else {
                    Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), producer, 10_000, producerDone);
                    Driver.start(
                        threadPool.getThreadContext(),
                        threadPool.executor("esql"),
                        consumer,
                        10_000,
                        ActionListener.runBefore(consumerDone, inFlight::decrementAndGet)
                    );
                }
            }
            gate.countDown();
            for (PlainActionFuture<Void> future : futures) {
                future.actionGet(30, TimeUnit.SECONDS);
            }
            if (ordered) {
                // a new producer only gets in on the turns the executor hands to normal work
                assertThat(maxInFlight.get(), lessThanOrEqualTo(1 + turns.get() / ComputeExecutor.NORMAL_EVERY));
            } else {
                assertThat(maxInFlight.get(), equalTo(pairs));
            }
        } finally {
            terminate(threadPool);
        }
    }

    public void testResumeOnEarlyFinish() throws Exception {
        DriverContext driverContext = driverContext();
        ThreadPool threadPool = threadPool();
        try {
            var sourceHandler = new ExchangeSourceHandler(between(1, 5), threadPool.executor("esql"));
            var sinkHandler = new ExchangeSinkHandler(between(1, 5), System::currentTimeMillis);
            var sourceOperator = new ExchangeSourceOperator(sourceHandler.createExchangeSource());
            var sinkOperator = new ExchangeSinkOperator(sinkHandler.createExchangeSink(() -> {}));
            Driver driver = TestDriverFactory.create(driverContext, sourceOperator, List.of(), sinkOperator);
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            assertBusy(
                () -> assertThat(
                    driver.status().status(),
                    either(equalTo(DriverStatus.Status.ASYNC)).or(equalTo(DriverStatus.Status.STARTING))
                )
            );
            sinkHandler.fetchPageAsync(true, ActionListener.noop());
            future.actionGet(5, TimeUnit.SECONDS);
            assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        } finally {
            terminate(threadPool);
        }
    }

    public void testSourceIsToldOfAPageDroppedBeforeTheNextOperatorTakesIt() {
        DriverContext driverContext = driverContext();
        Block block = driverContext.blockFactory().newConstantIntBlockWith(1, 1);
        Page page = new Page(block);
        LocalExchange exchange = new LocalExchange(10);
        ExchangeSource exchangeSource = exchange.exchangeSource();
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(page), () -> exchange.finish(false));
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(source.discarded, contains(sameInstance(page)));
            assertTrue(block.isReleased());
            assertNull(exchangeSource.pollPage());
        } finally {
            terminate(threadPool);
        }
    }

    public void testPageDroppedBeforeTheNextOperatorIsReleasedWhenTheSourceHookThrows() {
        DriverContext driverContext = driverContext();
        Block block = driverContext.blockFactory().newConstantIntBlockWith(1, 1);
        Page page = new Page(block);
        LocalExchange exchange = new LocalExchange(10);
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(page), () -> exchange.finish(false)) {
            @Override
            public void outputDiscarded(Page dropped) {
                super.outputDiscarded(dropped);
                throw new IllegalStateException("hook failed");
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(source.discarded, contains(sameInstance(page)));
            assertTrue(block.isReleased());
        } finally {
            terminate(threadPool);
        }
    }

    public void testSourceIsToldOfAPageDerivedFromItsOutputDroppedBeforeTheSinkTakesIt() {
        DriverContext driverContext = driverContext();
        Block block = driverContext.blockFactory().newConstantIntBlockWith(1, 1);
        LocalExchange exchange = new LocalExchange(10);
        ExchangeSource exchangeSource = exchange.exchangeSource();
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(new Page(block)), () -> {});
        EvalOperator eval = new EvalOperator(driverContext, new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                exchange.finish(false);
                return driverContext.blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        });
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(eval),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(source.discarded, hasSize(1));
            assertThat(source.discarded.getFirst().getBlockCount(), equalTo(2));
            assertTrue(block.isReleased());
            assertNull(exchangeSource.pollPage());
        } finally {
            terminate(threadPool);
        }
    }

    public void testSourceIsToldOfAPageItsExchangeDropsAfterTheSinkTakesIt() throws Exception {
        DriverContext driverContext = driverContext();
        Page first = new Page(driverContext.blockFactory().newConstantIntBlockWith(1, 1));
        Block secondBlock = driverContext.blockFactory().newConstantIntBlockWith(2, 1);
        Page second = new Page(secondBlock);
        LocalExchange exchange = new LocalExchange(10);
        ExchangeSource exchangeSource = exchange.exchangeSource();
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(first, second), () -> exchange.finish(false));
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            assertBusy(() -> assertThat(List.copyOf(source.discarded), contains(sameInstance(second))));
            Page polled = exchangeSource.pollPage();
            assertThat(polled, sameInstance(first));
            polled.releaseBlocks();
            assertNull(exchangeSource.pollPage());
            future.actionGet(30, TimeUnit.SECONDS);
            assertTrue(secondBlock.isReleased());
            assertThat(source.discarded, contains(sameInstance(second)));
        } finally {
            terminate(threadPool);
        }
    }

    public void testSourceIsToldOfThePagesItsExchangeDrops() {
        DriverContext driverContext = driverContext();
        Block firstBlock = driverContext.blockFactory().newConstantIntBlockWith(1, 1);
        Block secondBlock = driverContext.blockFactory().newConstantIntBlockWith(2, 1);
        Page first = new Page(firstBlock);
        Page second = new Page(secondBlock);
        LocalExchange exchange = new LocalExchange(10);
        ExchangeSource exchangeSource = exchange.exchangeSource();
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(first, second), () -> exchange.finish(true));
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(source.discarded, contains(sameInstance(first), sameInstance(second)));
            assertTrue(firstBlock.isReleased());
            assertTrue(secondBlock.isReleased());
            assertNull(exchangeSource.pollPage());
        } finally {
            terminate(threadPool);
        }
    }

    public void testExchangeReleasesEveryDroppedPageWhenTheSourceHookThrows() {
        DriverContext driverContext = driverContext();
        Block firstBlock = driverContext.blockFactory().newConstantIntBlockWith(1, 1);
        Block secondBlock = driverContext.blockFactory().newConstantIntBlockWith(2, 1);
        Block thirdBlock = driverContext.blockFactory().newConstantIntBlockWith(3, 1);
        Page first = new Page(firstBlock);
        Page second = new Page(secondBlock);
        Page third = new Page(thirdBlock);
        LocalExchange exchange = new LocalExchange(10);
        ExchangeSource exchangeSource = exchange.exchangeSource();
        DiscardTrackingSource source = new DiscardTrackingSource(List.of(first, second, third), () -> exchange.finish(true)) {
            @Override
            public void outputDiscarded(Page dropped) {
                super.outputDiscarded(dropped);
                throw new IllegalStateException("hook failed");
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new ExchangeSinkOperator(exchange.exchangeSink(() -> {}))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(source.discarded, contains(sameInstance(first), sameInstance(second), sameInstance(third)));
            assertTrue(firstBlock.isReleased());
            assertTrue(secondBlock.isReleased());
            assertTrue(thirdBlock.isReleased());
            assertNull(exchangeSource.pollPage());
        } finally {
            terminate(threadPool);
        }
    }

    private static class DiscardTrackingSource extends SourceOperator {
        private final List<Page> pages;
        private final Runnable beforeLastPage;
        final List<Page> discarded = Collections.synchronizedList(new ArrayList<>());
        private int emitted;

        DiscardTrackingSource(List<Page> pages, Runnable beforeLastPage) {
            this.pages = pages;
            this.beforeLastPage = beforeLastPage;
        }

        @Override
        public void finish() {
            emitted = pages.size();
        }

        @Override
        public boolean isFinished() {
            return emitted >= pages.size();
        }

        @Override
        public Page getOutput() {
            if (emitted == pages.size() - 1) {
                beforeLastPage.run();
            }
            return pages.get(emitted++);
        }

        @Override
        public boolean tracksDiscardedOutput() {
            return true;
        }

        @Override
        public void outputDiscarded(Page page) {
            assertFalse(page.getBlock(0).isReleased());
            discarded.add(page);
        }

        @Override
        public void close() {
            for (int p = emitted; p < pages.size(); p++) {
                pages.get(p).releaseBlocks();
            }
        }
    }

    /**
     * Operators that opt into {@link Operator#finalStatusAfterAsyncActions()} must appear in
     * the driver profile with the post-close {@code toString()}, taken after
     * {@code waitForAsyncActions}, not the pre-close snapshot.
     */
    public void testFinalStatusReplacedAfterAsyncClose() {
        DriverContext driverContext = driverContext();
        AtomicBoolean closed = new AtomicBoolean();
        SourceOperator source = new SourceOperator() {
            private boolean finished;
            private Page page = new Page(driverContext.blockFactory().newConstantIntBlockWith(1, 1));

            @Override
            public void finish() {
                finished = true;
            }

            @Override
            public boolean isFinished() {
                return finished;
            }

            @Override
            public Page getOutput() {
                Page out = page;
                page = null;
                finished = true;
                return out;
            }

            @Override
            public boolean finalStatusAfterAsyncActions() {
                return true;
            }

            @Override
            public void close() {
                closed.set(true);
            }

            @Override
            public String toString() {
                return closed.get() ? "after-close" : "before-close";
            }
        };
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(driverContext, source, List.of(), new TestResultPageSinkOperator(outPages::add));
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            future.actionGet(30, TimeUnit.SECONDS);
            assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
            assertTrue(closed.get());
            assertThat(driver.profile().operators().get(0).operator(), equalTo("after-close"));
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * An operator's off-driver work can still be running when the driver loop publishes {@code DONE}. Its CPU time
     * must reach the final status and profile, which the driver publishes again once the async actions finish.
     */
    public void testOffDriverCpuAfterLoopFinishedIsInProfile() throws Exception {
        assumeTrue("needs thread CPU time", ThreadCpuTimer.currentNanos() >= 0);
        DriverContext driverContext = driverContext();
        driverContext.addAsyncAction();
        List<Page> inPages = randomList(1, 10, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            List.of(),
            new TestResultPageSinkOperator(outPages::add)
        );
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(between(1, 5));
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            assertBusy(() -> assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE)));
            long loopCpuNanos = driver.status().cpuNanos();
            assertFalse(future.isDone());

            driverContext.meteredCpu(() -> DriverContextTests.burnCpu(burnNanos));
            driverContext.removeAsyncAction();
            future.actionGet(30, TimeUnit.SECONDS);

            assertThat(driver.profile().cpuNanos(), greaterThanOrEqualTo(loopCpuNanos + burnNanos));
            assertThat(driver.profile().cpuNanos(), equalTo(driverContext.cpuNanos()));
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * Work that removes the driver's last async action while its measurement is still open, such as a worker that
     * closes itself, lets the driver publish its final status from inside that measurement. The CPU time measured up to
     * the removal must be in the profile.
     */
    public void testMeteredCpuBeforeRemovingLastAsyncActionIsInProfile() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(new CpuTracker(clock));
        driverContext.addAsyncAction();
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(randomList(1, 10, DriverTests::randomPage).iterator()),
            List.of(),
            new TestResultPageSinkOperator(outPages::add)
        );
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        Driver.start(new ThreadContext(Settings.EMPTY), EsExecutors.DIRECT_EXECUTOR_SERVICE, driver, between(1, 1000), future);
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertFalse(future.isDone());

        driverContext.meteredCpu(() -> {
            clock.burn(50);
            driverContext.removeAsyncAction();
            assertTrue(future.isDone());
            clock.burn(5);
        });
        assertThat(driver.profile().cpuNanos(), equalTo(50L));
        assertThat(driverContext.cpuNanos(), equalTo(55L));
    }

    public void testMeteredCpuOnDriverThreadIsNotCountedTwice() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(new CpuTracker(clock));
        long burnNanos = randomLongBetween(1, 1000);
        Operator meteringOperator = new AbstractPageMappingOperator() {
            @Override
            protected Page process(Page page) {
                driverContext.meteredCpu(() -> clock.burn(burnNanos));
                return page;
            }

            @Override
            public String toString() {
                return "metering";
            }
        };
        List<Page> inPages = randomList(1, 10, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            List.of(meteringOperator),
            new TestResultPageSinkOperator(outPages::add)
        );
        driver.run(TimeValue.timeValueDays(1), Integer.MAX_VALUE, System::nanoTime);

        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.profile().cpuNanos(), equalTo(burnNanos * inPages.size()));
    }

    /**
     * {@link Driver#run} can run inside an open measurement of its own driver, such as on a worker thread that completes
     * the listener the driver is blocked on after the driver finished early. The CPU time is counted once, and the
     * status published inside the run includes what the measurement used before it.
     */
    public void testRunInsideMeteredCpuOfSameDriverCountsOnce() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(new CpuTracker(clock));
        long burnPerPage = randomLongBetween(1, 1000);
        Operator burningOperator = new AbstractPageMappingOperator() {
            @Override
            protected Page process(Page page) {
                clock.burn(burnPerPage);
                return page;
            }

            @Override
            public String toString() {
                return "burning";
            }
        };
        List<Page> inPages = randomList(1, 10, DriverTests::randomPage);
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(inPages.iterator()),
            List.of(burningOperator),
            new TestResultPageSinkOperator(outPages::add)
        );
        long beforeRun = randomLongBetween(1, 1000);
        long afterRun = randomLongBetween(1, 1000);
        driverContext.meteredCpu(() -> {
            clock.burn(beforeRun);
            driver.run(TimeValue.timeValueDays(1), Integer.MAX_VALUE, System::nanoTime);
            clock.burn(afterRun);
        });

        long inRun = burnPerPage * inPages.size();
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        assertThat(driver.status().cpuNanos(), equalTo(beforeRun + inRun));
        assertThat(driverContext.cpuNanos(), equalTo(beforeRun + inRun + afterRun));
    }

    private static void assertRunningWithRegularUser(ThreadPool threadPool) {
        String user = threadPool.getThreadContext().getHeader("user");
        assertThat(user, equalTo("user1"));
    }

    private static Page randomPage() {
        RandomBlock block = RandomBlock.randomBlock(
            randomFrom(ElementType.BOOLEAN, ElementType.INT, ElementType.BYTES_REF),
            between(1, 10),
            randomBoolean(),
            1,
            between(1, 2),
            0,
            2
        );
        return new Page(block.block());
    }

    static class SwitchContextOperator extends AsyncOperator<Page> {
        private final ThreadPool threadPool;

        SwitchContextOperator(DriverContext driverContext, ThreadPool threadPool) {
            super(driverContext, threadPool.getThreadContext(), between(1, 3));
            this.threadPool = threadPool;
        }

        @Override
        protected void performAsync(Page page, ActionListener<Page> listener) {
            assertRunningWithRegularUser(threadPool);
            if (randomBoolean()) {
                listener.onResponse(page);
                return;
            }
            threadPool.schedule(ActionRunnable.wrap(listener, innerListener -> {
                try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
                    threadPool.getThreadContext().putHeader("user", "system");
                    innerListener.onResponse(page);
                }
            }), TimeValue.timeValueNanos(between(1, 1_000_000)), threadPool.executor("esql"));
        }

        @Override
        public Page getOutput() {
            return fetchFromBuffer();
        }

        @Override
        protected void releaseFetchedOnAnyThread(Page page) {
            releasePageOnAnyThread(page);
        }

        @Override
        protected void doClose() {

        }
    }

    static class WarningsOperator extends AbstractPageMappingOperator {
        private final ThreadPool threadPool;
        private final Map<String, Set<String>> warnings = new HashMap<>();

        WarningsOperator(ThreadPool threadPool) {
            this.threadPool = threadPool;
        }

        @Override
        protected Page process(Page page) {
            assertRunningWithRegularUser(threadPool);
            if (randomInt(100) < 10) {
                String k = "header-" + between(1, 10);
                Set<String> vs = Sets.newHashSet(randomList(1, 2, () -> "value-" + between(1, 20)));
                warnings.merge(k, vs, Sets::union);
                for (String v : vs) {
                    threadPool.getThreadContext().addResponseHeader(k, v);
                }
            }
            return page;
        }

        @Override
        public String toString() {
            return "WarningsOperator";
        }

        @Override
        public void close() {

        }
    }

    /**
     * A driver that fails publishes what its operators did, so the caller can account for the work of a query that failed.
     * The failed driver is finished: its profile has a valid duration.
     */
    public void testFailedDriverPublishesOperatorUsage() {
        DriverContext driverContext = driverContext();
        long bytesRead = randomLongBetween(1, 1_000_000);
        Driver driver = TestDriverFactory.create(
            driverContext,
            new UsageSourceOperator(driverContext, new UsageStatus(bytesRead, 11, 7), false),
            List.of(failingOperator(new IllegalStateException("boom"))),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            IllegalStateException failure = expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertThat(failure.getMessage(), equalTo("boom"));
            assertFinishedWithUsage(driver, bytesRead, 11, 7);
            assertThat(driver.profile().tookNanos(), both(greaterThanOrEqualTo(0L)).and(lessThan(TimeUnit.MINUTES.toNanos(1))));
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    /**
     * A source whose final status is only known once its asynchronous actions are done, like an external source whose producer
     * threads are still running when the driver fails: the driver waits for them and reads its status again after them.
     */
    public void testFailedDriverWaitsForAsyncActionsAndRereadsStatus() {
        DriverContext driverContext = driverContext();
        driverContext.addAsyncAction();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(1, 1, 1), true);
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(failingOperator(new IllegalStateException("boom"))),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            assertBusy(() -> assertTrue(source.closed));
            // The producer is still running: the failure is not reported and the driver is not finished.
            assertFalse(future.isDone());
            assertThat(driver.status().status(), not(equalTo(DriverStatus.Status.DONE)));

            source.producerDone = true;
            driverContext.removeAsyncAction();
            expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            // Only the read after the asynchronous actions sees the work the producer did in the meantime.
            assertFinishedWithUsage(driver, 1_000, 1, 1);
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    /** An operator whose close() fails must not be counted twice: the failing driver closes it again and records it then. */
    public void testOperatorFailingToCloseIsCountedOnce() {
        DriverContext driverContext = driverContext();
        AtomicInteger closeCalls = new AtomicInteger();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(40, 4, 2), false) {
            @Override
            public void close() {
                super.close();
                if (closeCalls.getAndIncrement() == 0) {
                    throw new IllegalStateException("close failed");
                }
            }
        };
        List<Page> outPages = new ArrayList<>();
        Driver driver = TestDriverFactory.create(driverContext, source, List.of(), new TestResultPageSinkOperator(outPages::add));
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            IllegalStateException failure = expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertThat(failure.getMessage(), equalTo("close failed"));
            assertThat(closeCalls.get(), equalTo(2));
            // The source and the sink, once each.
            assertThat(driver.status().completedOperators().size(), equalTo(2));
            assertFinishedWithUsage(driver, 40, 4, 2);
        } finally {
            outPages.forEach(Page::releaseBlocks);
            driver.close();
            terminate(threadPool);
        }
    }

    /** A driver that fails while asleep must close its sleep, not report it as still going. */
    public void testDriverFailingWhileBlockedClosesItsSleep() {
        DriverContext driverContext = driverContext();
        SubscribableListener<Void> blocked = new SubscribableListener<>();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(3, 0, 0), false) {
            @Override
            public Page getOutput() {
                return null;
            }

            @Override
            public boolean isFinished() {
                return false;
            }

            @Override
            public IsBlockedResult isBlocked() {
                return new IsBlockedResult(blocked, "test blocked");
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        ThreadPool threadPool = threadPool();
        CountDownLatch firstRunReturned = new CountDownLatch(1);
        DriverExecutor rejectingWakeups = new DriverExecutor() {
            @Override
            public void execute(Runnable task) {
                threadPool.executor("esql").execute(() -> {
                    try {
                        task.run();
                    } finally {
                        firstRunReturned.countDown();
                    }
                });
            }

            @Override
            public void executeResumed(AbstractRunnable task) {
                task.onRejection(new EsRejectedExecutionException("wakeup rejected"));
            }
        };
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), rejectingWakeups, driver, between(1, 1000), future);
            safeAwait(firstRunReturned);
            assertThat(driver.status().status(), equalTo(DriverStatus.Status.ASYNC));
            blocked.onResponse(null);
            EsRejectedExecutionException failure = expectThrows(
                EsRejectedExecutionException.class,
                () -> future.actionGet(30, TimeUnit.SECONDS)
            );
            assertThat(failure.getMessage(), equalTo("wakeup rejected"));
            assertFinishedWithUsage(driver, 3, 0, 0);
            DriverSleeps.Sleep sleep = driver.status().sleeps().last().get(0);
            assertThat(sleep.reason(), equalTo("test blocked"));
            assertFalse(sleep.isStillSleeping());
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    /**
     * When a blocked future completes before the previous run returns, its stale delayed wakeup must not overwrite
     * the next run's delayed wakeup.
     */
    public void testCancelWakesLatestBlockedFutureAfterImmediateUnblock() throws Exception {
        ThreadPool threadPool = new TestThreadPool(
            getClass().getName(),
            new FixedExecutorBuilder(Settings.EMPTY, "esql", 3, 1000, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        try {
            Executor esql = threadPool.executor("esql");
            for (int iter = 0; iter < 500; iter++) {
                DriverContext driverContext = driverContext();
                SubscribableListener<Void> fut1 = new SubscribableListener<>();
                SubscribableListener<Void> fut2 = new SubscribableListener<>();
                AtomicBoolean blockedOnFut1 = new AtomicBoolean();
                UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(0, 0, 0), false) {
                    @Override
                    public Page getOutput() {
                        return null;
                    }

                    @Override
                    public boolean isFinished() {
                        return false;
                    }

                    @Override
                    public IsBlockedResult isBlocked() {
                        if (fut1.isDone() == false) {
                            blockedOnFut1.set(true);
                            return new IsBlockedResult(fut1, "blocked-1");
                        }
                        return new IsBlockedResult(fut2, "blocked-2");
                    }
                };
                Driver driver = TestDriverFactory.create(
                    driverContext,
                    source,
                    List.of(),
                    new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
                );
                CountDownLatch t1Done = new CountDownLatch(1);
                CountDownLatch t2Done = new CountDownLatch(1);
                AtomicInteger runs = new AtomicInteger();
                DriverExecutor executor = new DriverExecutor() {
                    @Override
                    public void execute(Runnable task) {
                        int runNum = runs.incrementAndGet();
                        esql.execute(() -> {
                            try {
                                task.run();
                            } finally {
                                (runNum == 1 ? t1Done : t2Done).countDown();
                            }
                        });
                    }

                    @Override
                    public void executeResumed(AbstractRunnable task) {
                        esql.execute(() -> {
                            try {
                                task.run();
                            } finally {
                                t2Done.countDown();
                            }
                        });
                        // Ensure T2 finishes registering fut2's delayed task before returning to T1.
                        safeAwait(t2Done);
                    }
                };
                CountDownLatch completerDone = new CountDownLatch(1);
                // Vary how long after run 1 blocks fut1 completes, to sweep the race window.
                int spin = (iter % 50) * 20;
                esql.execute(() -> {
                    try {
                        // Bounded so a broken run cannot leave this thread spinning past the test.
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        while (blockedOnFut1.get() == false || driver.status().status() != DriverStatus.Status.ASYNC) {
                            if (System.nanoTime() > deadline) {
                                return;
                            }
                            Thread.onSpinWait();
                        }
                        for (int s = 0; s < spin; s++) {
                            Thread.onSpinWait();
                        }
                        fut1.onResponse(null);
                    } finally {
                        completerDone.countDown();
                    }
                });
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                try {
                    try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
                        for (int h = 0; h < 32; h++) {
                            threadPool.getThreadContext().putTransient("k" + h, h);
                        }
                        Driver.start(threadPool.getThreadContext(), executor, driver, between(1, 1000), future);
                    }
                    safeAwait(t1Done);
                    safeAwait(t2Done);
                    safeAwait(completerDone);
                    driver.cancel("cancelled");
                    assertTrue("cancel must wake the latest blocked future", fut2.isDone());
                    expectThrows(TaskCancelledException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
                } finally {
                    fut1.onResponse(null);
                    fut2.onResponse(null);
                    driver.close();
                }
            }
        } finally {
            terminate(threadPool);
        }
    }

    /** Closing a driver that never ran only releases its operators: it does not read their status, as a failing driver does. */
    public void testClosingDriverThatNeverRanDoesNotReadOperatorStatus() {
        DriverContext driverContext = driverContext();
        AtomicInteger statusReads = new AtomicInteger();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(7, 1, 1), false) {
            @Override
            public Status status() {
                statusReads.incrementAndGet();
                return super.status();
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        int readsBeforeClose = statusReads.get();
        driver.close();
        assertTrue(source.closed);
        assertThat(statusReads.get(), equalTo(readsBeforeClose));
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.QUEUED));
    }

    /** A driver aborted before it ever ran is finished too, with the status of the operators it closed. */
    public void testAbortedDriverPublishesFinalStatus() {
        DriverContext driverContext = driverContext();
        Driver driver = TestDriverFactory.create(
            driverContext,
            new UsageSourceOperator(driverContext, new UsageStatus(0, 0, 0), false),
            List.of(),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        driver.abort(new IllegalStateException("aborted"), future);
        expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
        assertFinishedWithUsage(driver, 0, 0, 0);
    }

    /**
     * Once a driver has failed its operators can be in a state where they cannot report a status. Reading it while draining must
     * not hide the failure nor leave the operator open.
     */
    public void testFailedDriverToleratesOperatorWithBrokenStatus() {
        DriverContext driverContext = driverContext();
        AtomicBoolean failed = new AtomicBoolean();
        UsageSourceOperator brokenStatus = new UsageSourceOperator(driverContext, new UsageStatus(5, 0, 0), false) {
            @Override
            public Status status() {
                if (failed.get()) {
                    throw new IllegalArgumentException("no status for you");
                }
                return super.status();
            }
        };
        Operator failing = new AbstractPageMappingOperator() {
            @Override
            protected Page process(Page page) {
                failed.set(true);
                throw new IllegalStateException("boom");
            }

            @Override
            public String toString() {
                return "failing_operator";
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            brokenStatus,
            List.of(failing),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        Map<Operator, String> labels = new IdentityHashMap<>();
        labels.put(brokenStatus, "broken");
        driver.setPlanNodeIds(labels);
        driver.setExchangeIds(labels);
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            IllegalStateException failure = expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertThat(failure.getMessage(), equalTo("boom"));
            assertTrue(brokenStatus.closed);
            // The source, the failing operator and the sink are all recorded, the first one without a status.
            assertFinishedWithUsage(driver, 0, 0, 0);
            assertThat(driver.status().completedOperators().size(), equalTo(3));
            assertNull(driver.status().completedOperators().get(0).status());
            assertThat(driver.status().completedOperators().get(0).planNodeId(), equalTo("broken"));
            assertThat(driver.status().completedOperators().get(0).exchangeId(), equalTo("broken"));
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    /** Refreshing the status of a closed operator after the failure must not leave the driver unfinished. */
    public void testFailedDriverKeepsStatusWhenRereadFails() {
        DriverContext driverContext = driverContext();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(9, 2, 3), true) {
            @Override
            public Status status() {
                if (closed) {
                    throw new IllegalArgumentException("no status after close");
                }
                return super.status();
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(failingOperator(new IllegalStateException("boom"))),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            assertFinishedWithUsage(driver, 9, 2, 3);
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    /** The usage of a failed driver adds up with the one of a driver that succeeded, as it does for the drivers of one query. */
    public void testFailedAndSuccessfulDriversAddUp() {
        DriverContext failingContext = driverContext();
        DriverContext healthyContext = driverContext();
        Driver failing = TestDriverFactory.create(
            failingContext,
            new UsageSourceOperator(failingContext, new UsageStatus(100, 10, 5), false),
            List.of(failingOperator(new IllegalStateException("boom"))),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        List<Page> healthyOutput = new ArrayList<>();
        Driver healthy = TestDriverFactory.create(
            healthyContext,
            new UsageSourceOperator(healthyContext, new UsageStatus(1_000, 20, 7), false),
            List.of(),
            new TestResultPageSinkOperator(healthyOutput::add)
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> failingFuture = new PlainActionFuture<>();
            PlainActionFuture<Void> healthyFuture = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), failing, between(1, 1000), failingFuture);
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), healthy, between(1, 1000), healthyFuture);
            expectThrows(IllegalStateException.class, () -> failingFuture.actionGet(30, TimeUnit.SECONDS));
            healthyFuture.actionGet(30, TimeUnit.SECONDS);
            DriverCompletionInfo info = DriverCompletionInfo.excludingProfiles(List.of(failing, healthy), 0, new QueryLoad(), 0L, false);
            assertThat(info.bytesRead(), equalTo(1_100L));
            assertThat(info.readNanos(), equalTo(30L));
            assertThat(info.readCpuNanos(), equalTo(12L));
        } finally {
            healthyOutput.forEach(Page::releaseBlocks);
            failing.close();
            healthy.close();
            terminate(threadPool);
        }
    }

    /** What an operator that is not an external source read is part of the bytes read, but not of the external ones. */
    public void testExternalBytesReadLeavesOutOtherOperators() {
        DriverContext driverContext = driverContext();
        UsageSourceOperator source = new UsageSourceOperator(driverContext, new UsageStatus(0, 0, 0), false) {
            @Override
            public Status status() {
                return new IndexUsageStatus(40);
            }
        };
        Driver driver = TestDriverFactory.create(
            driverContext,
            source,
            List.of(failingOperator(new IllegalStateException("boom"))),
            new TestResultPageSinkOperator(page -> fail("sink should not receive output"))
        );
        ThreadPool threadPool = threadPool();
        try {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), threadPool.executor("esql"), driver, between(1, 1000), future);
            expectThrows(IllegalStateException.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            QueryLoad load = new QueryLoad();
            for (DriverCompletionInfo info : List.of(
                DriverCompletionInfo.excludingProfiles(List.of(driver), 0, load, 0L, false),
                DriverCompletionInfo.includingProfiles(
                    List.of(driver),
                    "",
                    "",
                    "",
                    "",
                    "",
                    new PlanTimeProfile(),
                    0,
                    load,
                    0L,
                    false,
                    null,
                    null
                )
            )) {
                assertThat(info.bytesRead(), equalTo(40L));
                assertThat(info.externalBytesRead(), equalTo(0L));
            }
        } finally {
            driver.close();
            terminate(threadPool);
        }
    }

    private static void assertFinishedWithUsage(Driver driver, long bytesRead, long readNanos, long readCpuNanos) {
        assertThat(driver.status().status(), equalTo(DriverStatus.Status.DONE));
        long planningBytesRead = between(0, 100);
        DriverCompletionInfo info = DriverCompletionInfo.excludingProfiles(List.of(driver), planningBytesRead, new QueryLoad(), 0L, false);
        assertThat(info.bytesRead(), equalTo(bytesRead + planningBytesRead));
        // Only what the external source read: the planner's reads are not part of it.
        assertThat(info.externalBytesRead(), equalTo(bytesRead));
        assertThat(info.readNanos(), equalTo(readNanos));
        assertThat(info.readCpuNanos(), equalTo(readCpuNanos));
    }

    private static Operator failingOperator(RuntimeException failure) {
        return new AbstractPageMappingOperator() {
            @Override
            protected Page process(Page page) {
                throw failure;
            }

            @Override
            public String toString() {
                return "failing_operator";
            }
        };
    }

    /** What an external source operator reports: bytes read and the time spent reading. */
    private record UsageStatus(long bytesRead, long readNanos, long readCpuNanos)
        implements
            Operator.Status,
            CapturingExternalSourceStatus {
        @Override
        public Map<String, List<Map<String, Object>>> capturedSourceMetadata() {
            return Map.of();
        }

        @Override
        public String getWriteableName() {
            return "usage_status";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.current();
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not serialized in this test");
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("bytes_read", bytesRead).endObject();
        }
    }

    /** What an operator that reads an index reports: bytes read, from a status that is not an external source's. */
    private record IndexUsageStatus(long bytesRead) implements Operator.Status {
        @Override
        public String getWriteableName() {
            return "index_usage_status";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.current();
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not serialized in this test");
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("bytes_read", bytesRead).endObject();
        }
    }

    /**
     * A source that emits two pages and reports a {@link UsageStatus}. With {@code producerFinishesAfterClose} it models an operator
     * with off-driver producer threads: it reports the given status until the test sets {@link #producerDone}, and 1000 bytes
     * afterwards, and it asks the driver to read its status again after the asynchronous actions.
     */
    private static class UsageSourceOperator extends CannedSourceOperator {
        private final UsageStatus status;
        private final boolean producerFinishesAfterClose;
        volatile boolean closed;
        volatile boolean producerDone;

        UsageSourceOperator(DriverContext driverContext, UsageStatus status, boolean producerFinishesAfterClose) {
            // Two pages, so the source is still active, not finished and closed early, when a later operator fails.
            super(
                List.of(
                    new Page(driverContext.blockFactory().newConstantIntBlockWith(1, 1)),
                    new Page(driverContext.blockFactory().newConstantIntBlockWith(2, 1))
                ).iterator()
            );
            this.status = status;
            this.producerFinishesAfterClose = producerFinishesAfterClose;
        }

        @Override
        public Status status() {
            return producerFinishesAfterClose && producerDone ? new UsageStatus(1_000, status.readNanos(), status.readCpuNanos()) : status;
        }

        @Override
        public boolean finalStatusAfterAsyncActions() {
            return producerFinishesAfterClose;
        }

        @Override
        public void close() {
            closed = true;
            super.close();
        }

        @Override
        public String toString() {
            return "usage_source";
        }
    }

    private ThreadPool threadPool() {
        int numThreads = randomIntBetween(1, 10);
        return new TestThreadPool(
            getTestClass().getSimpleName(),
            new FixedExecutorBuilder(Settings.EMPTY, "esql", numThreads, 1024, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
    }

    private DriverContext driverContext() {
        return driverContext(new CpuTracker());
    }

    private DriverContext driverContext(CpuTracker cpuTracker) {
        MockBigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1));
        return new DriverContext(
            bigArrays,
            BlockFactory.builder(bigArrays).build(),
            null,
            null,
            DriverContext.WarningsMode.COLLECT,
            cpuTracker
        );
    }

}
