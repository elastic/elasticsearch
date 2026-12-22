/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.test.FakeCpuClock;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;

public class DriverContextTests extends ESTestCase {

    private static final String ESQL_TEST_EXECUTOR = "esql_test_executor";

    public void testEmptyFinished() {
        DriverContext driverContext = new AssertingDriverContext();
        driverContext.finish();
        assertTrue(driverContext.isFinished());
        var snapshot = driverContext.getSnapshot();
        assertThat(snapshot.releasables(), empty());
    }

    public void testAddByIdentity() {
        DriverContext driverContext = new AssertingDriverContext();
        ReleasablePoint point1 = new ReleasablePoint(1, 2);
        ReleasablePoint point2 = new ReleasablePoint(1, 2);
        assertThat(point1, equalTo(point2));
        driverContext.addReleasable(point1);
        driverContext.addReleasable(point2);
        driverContext.finish();
        assertTrue(driverContext.isFinished());
        var snapshot = driverContext.getSnapshot();
        assertThat(snapshot.releasables(), hasSize(2));
        assertThat(snapshot.releasables(), contains(point1, point2));
    }

    public void testAddFinish() {
        DriverContext driverContext = new AssertingDriverContext();
        int count = randomInt(128);
        Set<Releasable> releasables = IntStream.range(0, count)
            .mapToObj(i -> randomReleasable(driverContext.bigArrays()))
            .collect(toIdentitySet());
        assertThat(releasables, hasSize(count));

        releasables.forEach(driverContext::addReleasable);
        driverContext.finish();
        var snapshot = driverContext.getSnapshot();
        assertThat(snapshot.releasables(), hasSize(count));
        assertThat(snapshot.releasables(), containsInAnyOrder(releasables.toArray()));
        assertTrue(driverContext.isFinished());
        releasables.forEach(Releasable::close);
        releasables.stream().filter(o -> CheckableReleasable.class.isAssignableFrom(o.getClass())).forEach(Releasable::close);
    }

    public void testRemoveAbsent() {
        DriverContext driverContext = new AssertingDriverContext();
        boolean removed = driverContext.removeReleasable(new NoOpReleasable());
        assertThat(removed, equalTo(false));
        driverContext.finish();
        assertTrue(driverContext.isFinished());
        var snapshot = driverContext.getSnapshot();
        assertThat(snapshot.releasables(), empty());
    }

    public void testAddRemoveFinish() {
        DriverContext driverContext = new AssertingDriverContext();
        int count = randomInt(128);
        Set<Releasable> releasables = IntStream.range(0, count)
            .mapToObj(i -> randomReleasable(driverContext.bigArrays()))
            .collect(toIdentitySet());
        assertThat(releasables, hasSize(count));

        releasables.forEach(driverContext::addReleasable);
        releasables.forEach(driverContext::removeReleasable);
        driverContext.finish();
        var snapshot = driverContext.getSnapshot();
        assertThat(snapshot.releasables(), empty());
        assertTrue(driverContext.isFinished());
        releasables.forEach(Releasable::close);
    }

    public void testMultiThreaded() throws Exception {
        ExecutorService executor = threadPool.executor(ESQL_TEST_EXECUTOR);

        int tasks = randomIntBetween(4, 32);
        List<TestDriver> testDrivers = IntStream.range(0, tasks).mapToObj(DriverContextTests::newTestDriver).toList();
        List<Future<Void>> futures = executor.invokeAll(testDrivers, 1, TimeUnit.MINUTES);
        assertThat(futures, hasSize(tasks));
        for (var fut : futures) {
            fut.get(); // ensures that all completed without an error
        }

        int expectedTotal = testDrivers.stream().mapToInt(TestDriver::numReleasables).sum();
        List<Set<Releasable>> finishedReleasables = testDrivers.stream()
            .map(TestDriver::driverContext)
            .map(DriverContext::getSnapshot)
            .map(DriverContext.Snapshot::releasables)
            .toList();
        assertThat(finishedReleasables.stream().mapToInt(Set::size).sum(), equalTo(expectedTotal));
        assertThat(
            testDrivers.stream().map(TestDriver::driverContext).map(DriverContext::isFinished).anyMatch(b -> b == false),
            equalTo(false)
        );
        finishedReleasables.stream().flatMap(Set::stream).forEach(Releasable::close);
    }

    public void testWaitForAsyncActions() {
        DriverContext driverContext = new AssertingDriverContext();
        driverContext.addAsyncAction();
        driverContext.addAsyncAction();
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        driverContext.waitForAsyncActions(future);
        assertFalse(future.isDone());
        driverContext.finish();
        assertFalse(future.isDone());
        IllegalStateException error = expectThrows(IllegalStateException.class, driverContext::addAsyncAction);
        assertThat(error.getMessage(), equalTo("DriverContext was finished already"));
        driverContext.removeAsyncAction();
        assertFalse(future.isDone());
        driverContext.removeAsyncAction();
        assertTrue(future.isDone());
        Releasables.closeExpectNoException(driverContext.getSnapshot());
    }

    public void testMeteredCpu() {
        assumeTrue("needs thread CPU time", ThreadCpuTimer.currentNanos() >= 0);
        DriverContext driverContext = new AssertingDriverContext();
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(between(1, 5));
        driverContext.meteredCpu(() -> burnCpu(burnNanos));
        assertThat(driverContext.cpuNanos(), greaterThanOrEqualTo(burnNanos));
    }

    public void testNestedMeteredCpuOfSameDriverCountsOnce() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(clock);
        driverContext.meteredCpu(() -> {
            clock.burn(10);
            driverContext.meteredCpu(() -> clock.burn(20));
        });
        assertThat(driverContext.cpuNanos(), equalTo(30L));
    }

    public void testNestedMeteredCpuOfAnotherDriverPausesOuter() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext outer = driverContext(clock);
        DriverContext inner = driverContext(clock);
        outer.meteredCpu(() -> {
            clock.burn(10);
            inner.meteredCpu(() -> clock.burn(20));
            clock.burn(30);
        });
        assertThat(outer.cpuNanos(), equalTo(40L));
        assertThat(inner.cpuNanos(), equalTo(20L));
    }

    /**
     * CPU time measured on another node is added as is: it is not read from a clock, so it is counted once whether or not
     * a measurement of this driver is open on the thread, and it does not touch the time the driver held a thread.
     */
    public void testAddRemoteCpuNanos() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(clock);
        driverContext.addRemoteCpuNanos(100);
        assertThat(driverContext.cpuNanos(), equalTo(100L));
        driverContext.meteredCpu(() -> {
            clock.burn(7);
            driverContext.addRemoteCpuNanos(30);
            clock.burn(3);
        });
        assertThat(driverContext.cpuNanos(), equalTo(140L));
        // nothing to add, or nothing measurable: no change
        driverContext.addRemoteCpuNanos(0);
        driverContext.addRemoteCpuNanos(-5);
        assertThat(driverContext.cpuNanos(), equalTo(140L));
        driverContext.finish();
        Releasables.closeExpectNoException(driverContext.getSnapshot());
    }

    /**
     * Remote CPU added before the last async action is removed is in the total when the driver publishes its final status.
     */
    public void testRemoteCpuNanosAddedBeforeRemoveAsyncActionIsInTheFinalStatus() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(clock);
        driverContext.addAsyncAction();
        driverContext.finish();
        long[] cpuNanosAtCompletion = new long[1];
        driverContext.waitForAsyncActions(ActionListener.running(() -> cpuNanosAtCompletion[0] = driverContext.cpuNanos()));
        driverContext.addRemoteCpuNanos(42);
        driverContext.removeAsyncAction();
        assertThat(cpuNanosAtCompletion[0], equalTo(42L));
        Releasables.closeExpectNoException(driverContext.getSnapshot());
    }

    /**
     * Removing the last async action completes {@link DriverContext#waitForAsyncActions}, which is where the driver
     * publishes its final status. The CPU time measured on the removing thread up to that point must already be in the
     * total; only what runs after the removal can be missed.
     */
    public void testRemoveAsyncActionAddsOpenMeasurement() {
        FakeCpuClock clock = new FakeCpuClock();
        DriverContext driverContext = driverContext(clock);
        driverContext.addAsyncAction();
        driverContext.finish();
        long[] cpuNanosAtCompletion = new long[1];
        driverContext.waitForAsyncActions(ActionListener.running(() -> cpuNanosAtCompletion[0] = driverContext.cpuNanos()));
        driverContext.meteredCpu(() -> {
            clock.burn(50);
            driverContext.removeAsyncAction();
            clock.burn(5);
        });
        assertThat(cpuNanosAtCompletion[0], equalTo(50L));
        assertThat(driverContext.cpuNanos(), equalTo(55L));
        Releasables.closeExpectNoException(driverContext.getSnapshot());
    }

    /**
     * Work on a pool thread can let the driver report its load before the pool charges the task, so the task is charged when
     * it removes an async action and when the work returns.
     */
    public void testMeteredCpuChargesTheLoadOfItsTask() throws Exception {
        EsThreadPoolExecutor pool = EsExecutors.newFixed(
            "test",
            1,
            -1,
            EsExecutors.daemonThreadFactory("test", "load"),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.builder().trackExecutionTime(0.3).attributeTaskLoad().build()
        );
        try {
            AtomicLong charged = new AtomicLong();
            TaskLoadAttribution.Target target = (nanos, cpuNanos, finishNanos) -> charged.addAndGet(nanos);
            DriverContext driverContext = new AssertingDriverContext();
            driverContext.addAsyncAction();
            PlainActionFuture<Long> chargedOnRemoval = new PlainActionFuture<>();
            PlainActionFuture<Long> chargedOnReturn = new PlainActionFuture<>();
            pool.execute(ActionRunnable.supply(chargedOnReturn, () -> {
                TaskLoadAttribution.attribute(target);
                driverContext.meteredCpu(() -> {
                    spin(1_000);
                    driverContext.removeAsyncAction();
                    chargedOnRemoval.onResponse(charged.get());
                    spin(1_000);
                });
                return charged.get();
            }));
            long onRemoval = chargedOnRemoval.get(10, TimeUnit.SECONDS);
            assertThat(onRemoval, greaterThan(0L));
            assertThat(chargedOnReturn.get(10, TimeUnit.SECONDS), greaterThan(onRemoval));
        } finally {
            ThreadPool.terminate(pool, 10, TimeUnit.SECONDS);
        }
    }

    /**
     * Work that throws is charged too, as the driver can report the usage of its failure before the pool charges the task.
     */
    public void testMeteredCpuChargesTheLoadOfFailedWork() throws Exception {
        AtomicLong charged = new AtomicLong();
        Exception failure = runFailingMeteredWork((nanos, cpuNanos, finishNanos) -> charged.addAndGet(nanos), () -> charged.get() > 0);
        assertThat(failure.getMessage(), equalTo("work"));
        assertThat(failure.getSuppressed(), emptyArray());
    }

    /**
     * A failure to charge the load of work that throws doesn't hide the failure of the work.
     */
    public void testMeteredCpuKeepsTheFailureOfTheWorkWhenTheChargeFails() throws Exception {
        // only the first charge fails, so the pool can charge the rest of the task
        AtomicBoolean failCharge = new AtomicBoolean(true);
        Exception failure = runFailingMeteredWork((nanos, cpuNanos, finishNanos) -> {
            if (failCharge.getAndSet(false)) {
                throw new IllegalStateException("charge");
            }
        }, () -> failCharge.get() == false);
        assertThat(failure.getMessage(), equalTo("work"));
        assertThat(failure.getSuppressed().length, equalTo(1));
        assertThat(failure.getSuppressed()[0].getMessage(), equalTo("charge"));
    }

    /**
     * Runs metered work that throws on a pool task charged to {@code target}, and returns the failure the work threw, once
     * {@code chargedBeforeTheTaskEnds} held on the task right after the work threw.
     */
    private static Exception runFailingMeteredWork(TaskLoadAttribution.Target target, BooleanSupplier chargedBeforeTheTaskEnds)
        throws Exception {
        EsThreadPoolExecutor pool = EsExecutors.newFixed(
            "test",
            1,
            -1,
            EsExecutors.daemonThreadFactory("test", "load"),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.builder().trackExecutionTime(0.3).attributeTaskLoad().build()
        );
        try {
            DriverContext driverContext = new AssertingDriverContext();
            PlainActionFuture<Exception> thrown = new PlainActionFuture<>();
            pool.execute(ActionRunnable.supply(thrown, () -> {
                TaskLoadAttribution.attribute(target);
                try {
                    driverContext.meteredCpu(() -> {
                        spin(1_000);
                        throw new IllegalArgumentException("work");
                    });
                } catch (IllegalArgumentException e) {
                    assertTrue("charged before the task ends", chargedBeforeTheTaskEnds.getAsBoolean());
                    return e;
                }
                throw new AssertionError("the work must throw");
            }));
            return thrown.get(10, TimeUnit.SECONDS);
        } finally {
            ThreadPool.terminate(pool, 10, TimeUnit.SECONDS);
        }
    }

    private static DriverContext driverContext(FakeCpuClock clock) {
        return new DriverContext(
            BigArrays.NON_RECYCLING_INSTANCE,
            TestBlockFactory.getNonBreakingInstance(),
            null,
            null,
            DriverContext.WarningsMode.COLLECT,
            new CpuTracker(clock)
        );
    }

    /** Spins until the current thread has used at least {@code nanos} of CPU time. */
    static void burnCpu(long nanos) {
        long start = ThreadCpuTimer.currentNanos();
        while (ThreadCpuTimer.currentNanos() - start < nanos) {
            Thread.onSpinWait();
        }
    }

    static TestDriver newTestDriver(int unused) {
        var driverContext = new AssertingDriverContext();
        return new TestDriver(driverContext, randomInt(128), driverContext.bigArrays());
    }

    static class AssertingDriverContext extends DriverContext {
        volatile Thread thread;

        AssertingDriverContext() {
            super(
                new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, new NoneCircuitBreakerService()),
                TestBlockFactory.getNonBreakingInstance(),
                null
            );
        }

        @Override
        public boolean addReleasable(Releasable releasable) {
            checkThread();
            return super.addReleasable(releasable);
        }

        @Override
        public boolean removeReleasable(Releasable releasable) {
            checkThread();
            return super.removeReleasable(releasable);
        }

        @Override
        public Snapshot getSnapshot() {
            // can be called by either the Driver thread or the runner thread, but typically the runner
            return super.getSnapshot();
        }

        @Override
        public boolean isFinished() {
            // can be called by either the Driver thread or the runner thread
            return super.isFinished();
        }

        public void finish() {
            checkThread();
            super.finish();
        }

        void checkThread() {
            if (thread == null) {
                thread = Thread.currentThread();
            }
            assertThat(thread, equalTo(Thread.currentThread()));
        }

    }

    record TestDriver(DriverContext driverContext, int numReleasables, BigArrays bigArrays) implements Callable<Void> {
        @Override
        public Void call() {
            int extraToAdd = randomInt(16);
            Set<Releasable> releasables = IntStream.range(0, numReleasables + extraToAdd)
                .mapToObj(i -> randomReleasable(bigArrays))
                .collect(toIdentitySet());
            assertThat(releasables, hasSize(numReleasables + extraToAdd));
            Set<Releasable> toRemove = randomNFromCollection(releasables, extraToAdd);
            for (var r : releasables) {
                driverContext.addReleasable(r);
                if (toRemove.contains(r)) {
                    driverContext.removeReleasable(r);
                    r.close();
                }
            }
            assertThat(driverContext.workingSet, hasSize(numReleasables));
            driverContext.finish();
            return null;
        }
    }

    // Selects a number of random elements, n, from the given Set.
    static <T> Set<T> randomNFromCollection(Set<T> input, int n) {
        final int size = input.size();
        if (n < 0 || n > size) {
            throw new IllegalArgumentException(n + " is out of bounds for set of size:" + size);
        }
        if (n == size) {
            return input;
        }
        Set<T> result = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Integer> selected = new HashSet<>();
        while (selected.size() < n) {
            int idx = randomValueOtherThanMany(selected::contains, () -> randomInt(size - 1));
            selected.add(idx);
            result.add(input.stream().skip(idx).findFirst().get());
        }
        assertThat(result.size(), equalTo(n));
        assertTrue(input.containsAll(result));
        return result;
    }

    static Releasable randomReleasable(BigArrays bigArrays) {
        return switch (randomInt(3)) {
            case 0 -> new NoOpReleasable();
            case 1 -> new ReleasablePoint(1, 2);
            case 2 -> new CheckableReleasable();
            case 3 -> bigArrays.newLongArray(32, false);
            default -> throw new AssertionError();
        };
    }

    record ReleasablePoint(int x, int y) implements Releasable {
        @Override
        public void close() {}
    }

    static class CheckableReleasable implements Releasable {

        boolean closed;

        @Override
        public void close() {
            closed = true;
        }
    }

    static <T> Collector<T, ?, Set<T>> toIdentitySet() {
        return Collectors.toCollection(() -> Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private TestThreadPool threadPool;

    @Before
    public void setThreadPool() {
        int numThreads = randomBoolean() ? 1 : between(2, 16);
        threadPool = new TestThreadPool(
            "test",
            new FixedExecutorBuilder(Settings.EMPTY, ESQL_TEST_EXECUTOR, numThreads, 1024, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
    }

    @After
    public void shutdownThreadPool() {
        terminate(threadPool);
    }
}
