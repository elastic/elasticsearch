/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.DriverSleeps;
import org.elasticsearch.compute.operator.PlanProfile;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.sameInstance;

public class ComputeListenerTests extends ESTestCase {
    private ThreadPool threadPool;

    @Before
    public void setUpTransportService() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void shutdownTransportService() {
        terminate(threadPool);
    }

    private DriverCompletionInfo randomCompletionInfo() {
        return new DriverCompletionInfo(
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            0,
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            SearchLoadMetrics.EMPTY,
            0L,
            randomList(
                0,
                2,
                () -> new DriverProfile(
                    randomIdentifier(),
                    randomIdentifier(),
                    randomIdentifier(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    List.of(),
                    DriverSleeps.empty()
                )
            ),
            randomList(
                0,
                2,
                () -> new PlanProfile(
                    randomIdentifier(),
                    randomIdentifier(),
                    randomIdentifier(),
                    randomAlphaOfLengthBetween(1, 1024),
                    randomBoolean() ? null : randomAlphaOfLengthBetween(1, 1024),
                    randomPlanTimeProfile()
                )
            ),
            java.util.Map.of(),
            randomBoolean(),
            randomBoolean(),
            new LinkedHashSet<>(randomList(0, 2, () -> randomAlphaOfLengthBetween(1, 64)))
        );
    }

    private PlanTimeProfile randomPlanTimeProfile() {
        return randomBoolean() ? null : new PlanTimeProfile(randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong());
    }

    public void testEmpty() {
        PlainActionFuture<DriverCompletionInfo> results = new PlainActionFuture<>();
        try (var ignored = new ComputeListener(() -> {}, results)) {
            assertFalse(results.isDone());
        }
        assertTrue(results.isDone());
        assertThat(results.actionGet(10, TimeUnit.SECONDS).driverProfiles(), empty());
    }

    public void testCollectComputeResults() {
        PlainActionFuture<DriverCompletionInfo> future = new PlainActionFuture<>();
        long documentsFound = 0;
        long valuesLoaded = 0;
        boolean partial = false;
        List<DriverProfile> allProfiles = new ArrayList<>();
        AtomicInteger onFailure = new AtomicInteger();
        try (var computeListener = new ComputeListener(onFailure::incrementAndGet, future)) {
            int tasks = randomIntBetween(1, 100);
            for (int t = 0; t < tasks; t++) {
                if (randomBoolean()) {
                    ActionListener<Void> subListener = computeListener.acquireAvoid();
                    threadPool.schedule(
                        ActionRunnable.wrap(subListener, l -> l.onResponse(null)),
                        TimeValue.timeValueNanos(between(0, 100)),
                        threadPool.generic()
                    );
                } else {
                    var info = randomCompletionInfo();
                    documentsFound += info.documentsFound();
                    valuesLoaded += info.valuesLoaded();
                    partial |= info.partial();
                    allProfiles.addAll(info.driverProfiles());
                    ActionListener<DriverCompletionInfo> subListener = computeListener.acquireCompute();
                    threadPool.schedule(
                        ActionRunnable.wrap(subListener, l -> l.onResponse(info)),
                        TimeValue.timeValueNanos(between(0, 100)),
                        threadPool.generic()
                    );
                }
            }
        }
        DriverCompletionInfo actual = future.actionGet(10, TimeUnit.SECONDS);
        assertThat(actual.documentsFound(), equalTo(documentsFound));
        assertThat(actual.valuesLoaded(), equalTo(valuesLoaded));
        assertThat(actual.partial(), equalTo(partial));
        assertThat(
            actual.driverProfiles().stream().collect(Collectors.toMap(p -> p, p -> 1, Integer::sum)),
            equalTo(allProfiles.stream().collect(Collectors.toMap(p -> p, p -> 1, Integer::sum)))
        );
        assertThat(onFailure.get(), equalTo(0));
    }

    public void testCancelOnFailure() {
        Queue<Exception> rootCauseExceptions = ConcurrentCollections.newQueue();
        IntStream.range(0, between(1, 100))
            .forEach(
                n -> rootCauseExceptions.add(new CircuitBreakingException("breaking exception " + n, CircuitBreaker.Durability.TRANSIENT))
            );
        int successTasks = between(1, 50);
        int failedTasks = between(1, 100);
        PlainActionFuture<DriverCompletionInfo> rootListener = new PlainActionFuture<>();
        final AtomicInteger onFailure = new AtomicInteger();
        try (var computeListener = new ComputeListener(onFailure::incrementAndGet, rootListener)) {
            for (int i = 0; i < successTasks; i++) {
                ActionListener<DriverCompletionInfo> subListener = computeListener.acquireCompute();
                threadPool.schedule(
                    ActionRunnable.wrap(subListener, l -> l.onResponse(randomCompletionInfo())),
                    TimeValue.timeValueNanos(between(0, 100)),
                    threadPool.generic()
                );
            }
            for (int i = 0; i < failedTasks; i++) {
                ActionListener<?> subListener = randomBoolean() ? computeListener.acquireAvoid() : computeListener.acquireCompute();
                threadPool.schedule(ActionRunnable.wrap(subListener, l -> {
                    Exception ex = rootCauseExceptions.poll();
                    if (ex == null) {
                        ex = new TaskCancelledException("task was cancelled");
                    }
                    l.onFailure(ex);
                }), TimeValue.timeValueNanos(between(0, 100)), threadPool.generic());
            }
        }
        ExecutionException failure = expectThrows(ExecutionException.class, () -> rootListener.get(10, TimeUnit.SECONDS));
        Throwable cause = failure.getCause();
        assertNotNull(failure);
        assertThat(cause, instanceOf(CircuitBreakingException.class));
        assertThat(failure.getSuppressed().length, lessThan(10));
        assertThat(onFailure.get(), greaterThanOrEqualTo(1));
    }

    public void testFailureReportsUsageOfSucceededAndFailedSlots() {
        PlainActionFuture<DriverCompletionInfo> rootListener = new PlainActionFuture<>();
        AtomicReference<DriverCompletionInfo> reportedUsage = new AtomicReference<>();
        var succeeded = randomCompletionInfo();
        var failedWithUsage = randomCompletionInfo();
        try (var computeListener = new ComputeListener(() -> {}, rootListener, reportedUsage::set)) {
            computeListener.acquireCompute().onResponse(succeeded);
            computeListener.acquireCompute().onFailure(new IllegalStateException("failed"), failedWithUsage);
            // a slot that fails without saying what it did, and one that does not collect usage, add nothing
            computeListener.acquireCompute().onFailure(new IllegalStateException("failed too"));
            computeListener.acquireAvoid().onFailure(new IllegalStateException("failed as well"));
        }
        expectThrows(ExecutionException.class, () -> rootListener.get(10, TimeUnit.SECONDS));
        assertNotNull(reportedUsage.get());
        assertThat(reportedUsage.get().documentsFound(), equalTo(succeeded.documentsFound() + failedWithUsage.documentsFound()));
        assertThat(reportedUsage.get().bytesRead(), equalTo(succeeded.bytesRead() + failedWithUsage.bytesRead()));
        assertThat(reportedUsage.get().readCpuNanos(), equalTo(succeeded.readCpuNanos() + failedWithUsage.readCpuNanos()));
    }

    public void testSuccessDoesNotReportFailureUsage() {
        PlainActionFuture<DriverCompletionInfo> rootListener = new PlainActionFuture<>();
        AtomicInteger reports = new AtomicInteger();
        try (var computeListener = new ComputeListener(() -> {}, rootListener, usage -> reports.incrementAndGet())) {
            computeListener.acquireCompute().onResponse(randomCompletionInfo());
        }
        rootListener.actionGet(10, TimeUnit.SECONDS);
        assertThat(reports.get(), equalTo(0));
    }

    public void testFailureIsDeliveredWhenReportingUsageFails() {
        PlainActionFuture<DriverCompletionInfo> rootListener = new PlainActionFuture<>();
        IllegalStateException failure = new IllegalStateException("failed");
        try (
            var computeListener = new ComputeListener(() -> {}, rootListener, usage -> { throw new IllegalArgumentException("broken"); })
        ) {
            computeListener.acquireCompute().onFailure(failure, randomCompletionInfo());
        }
        ExecutionException e = expectThrows(ExecutionException.class, () -> rootListener.get(10, TimeUnit.SECONDS));
        assertThat(e.getCause(), sameInstance(failure));
    }

    public void testUsageIsReportedBeforeTheFailureIsDelivered() {
        List<String> events = new ArrayList<>();
        ActionListener<DriverCompletionInfo> delegate = ActionListener.wrap(
            info -> fail("the compute failed"),
            e -> events.add("failure delivered")
        );
        try (var computeListener = new ComputeListener(() -> {}, delegate, usage -> events.add("usage reported"))) {
            computeListener.acquireCompute().onFailure(new IllegalStateException("failed"), randomCompletionInfo());
        }
        assertThat(events, equalTo(List.of("usage reported", "failure delivered")));
    }

    public void testFailureWithoutUsageAddsNothing() {
        AtomicReference<DriverCompletionInfo> reportedUsage = new AtomicReference<>();
        var succeeded = randomCompletionInfo();
        try (
            var computeListener = new ComputeListener(
                () -> {},
                ActionListener.wrap(info -> fail("the compute failed"), e -> {}),
                reportedUsage::set
            )
        ) {
            computeListener.acquireCompute().onResponse(succeeded);
            // the plain failure of a ComputeCompletionListener reports no usage
            computeListener.acquireCompute().onFailure(new IllegalStateException("failed"));
        }
        assertThat(reportedUsage.get().bytesRead(), equalTo(succeeded.bytesRead()));
        assertThat(reportedUsage.get().cpuNanos(), equalTo(succeeded.cpuNanos()));
    }

    public void testNestedListenerReportsItsUsageOnlyToItsOwnConsumer() {
        AtomicReference<DriverCompletionInfo> outerUsage = new AtomicReference<>();
        AtomicReference<DriverCompletionInfo> innerUsage = new AtomicReference<>();
        PlainActionFuture<DriverCompletionInfo> rootListener = new PlainActionFuture<>();
        var outerSucceeded = randomCompletionInfo();
        var innerSucceeded = randomCompletionInfo();
        var innerFailed = randomCompletionInfo();
        try (var outer = new ComputeListener(() -> {}, rootListener, outerUsage::set)) {
            outer.acquireCompute().onResponse(outerSucceeded);
            var outerSlot = outer.acquireCompute();
            try (var inner = new ComputeListener(() -> {}, outerSlot.delegateFailure((l, info) -> l.onResponse(info)), innerUsage::set)) {
                inner.acquireCompute().onResponse(innerSucceeded);
                inner.acquireCompute().onFailure(new IllegalStateException("failed"), innerFailed);
            }
        }
        expectThrows(ExecutionException.class, () -> rootListener.get(10, TimeUnit.SECONDS));
        assertNotNull(innerUsage.get());
        assertThat(innerUsage.get().bytesRead(), equalTo(innerSucceeded.bytesRead() + innerFailed.bytesRead()));
        // to the outer listener the failed inner listener is a slot that failed without saying what it did
        assertThat(outerUsage.get().bytesRead(), equalTo(outerSucceeded.bytesRead()));
    }

    public void testNotifyOnceDeliversOnlyTheFirstCompletionWithItsUsage() {
        List<String> events = new ArrayList<>();
        AtomicReference<DriverCompletionInfo> usage = new AtomicReference<>();
        ComputeCompletionListener delegate = new ComputeCompletionListener() {
            @Override
            public void onResponse(DriverCompletionInfo info) {
                events.add("response");
            }

            @Override
            public void onFailure(Exception e, DriverCompletionInfo failedUsage) {
                events.add("failure");
                usage.set(failedUsage);
            }
        };
        ComputeCompletionListener once = ComputeCompletionListener.notifyOnce(delegate);
        var firstUsage = randomCompletionInfo();
        once.onFailure(new IllegalStateException("first"), firstUsage);
        once.onFailure(new IllegalStateException("second"), randomCompletionInfo());
        once.onResponse(randomCompletionInfo());
        assertThat(events, equalTo(List.of("failure")));
        assertThat(usage.get(), sameInstance(firstUsage));
    }
}
