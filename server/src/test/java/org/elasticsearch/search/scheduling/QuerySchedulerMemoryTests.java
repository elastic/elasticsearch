/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.PeakRecordingCircuitBreaker;
import org.elasticsearch.common.breaker.PreallocatedCircuitBreakerService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.RemovedTaskListener;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.Scheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The lifecycle of the queries a {@link QueryScheduler} tracks, and the memory they account.
 */
public class QuerySchedulerMemoryTests extends ESTestCase {

    private final CircuitBreakerService breakerService = newLimitedBreakerService(ByteSizeValue.ofKb(100));
    private final CircuitBreaker request = breakerService.getBreaker(CircuitBreaker.REQUEST);
    private final QueryScheduler scheduler = new QueryScheduler(System::nanoTime, request);
    private final RemovedTaskListener removed = scheduler.removedTaskListener();
    private final long owner = 1;

    /**
     * Every byte a query charges is on the request breaker too. Its peak is the most it held at once.
     */
    public void testChargesTheRequestBreaker() {
        try (var part = scheduler.part(queryId("q"), owner)) {
            CircuitBreaker breaker = part.breaker();
            breaker.addEstimateBytesAndMaybeBreak(100, "test");
            breaker.addWithoutBreaking(50);
            assertThat(part.memoryBytes(), equalTo(150L));
            assertThat(request.getUsed(), equalTo(150L));

            breaker.addWithoutBreaking(-120, "test");
            breaker.addEstimateBytesAndMaybeBreak(20, "test");
            assertThat(part.memoryBytes(), equalTo(50L));
            assertThat(scheduler.memoryBytes(), equalTo(50L));
            assertThat(request.getUsed(), equalTo(50L));
            assertThat(part.peakMemoryBytes(), equalTo(150L));
            breaker.addWithoutBreaking(-50);
        }
        assertThat(request.getUsed(), equalTo(0L));
        assertThat(scheduler.memoryBytes(), equalTo(0L));
        assertThat(scheduler.queries(), equalTo(0));
    }

    /**
     * The breaker of a query reads as the request breaker, so a check that projects a charge, like the one on query
     * construction, sees the whole node. The scheduler reads the bytes of each query.
     */
    public void testReadsAsTheRequestBreaker() {
        HierarchyCircuitBreakerService node = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "100kb").build(),
            List.of(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        CircuitBreaker nodeRequest = node.getBreaker(CircuitBreaker.REQUEST);
        QueryScheduler onNode = new QueryScheduler(System::nanoTime, nodeRequest);
        try (var part = onNode.part(queryId("q"), owner); var other = onNode.part(queryId("other"), owner)) {
            CircuitBreaker breaker = part.breaker();
            other.breaker().addEstimateBytesAndMaybeBreak(30_000, "test");
            breaker.addEstimateBytesAndMaybeBreak(1000, "test");
            assertThat(breaker.getName(), equalTo(nodeRequest.getName()));
            assertThat(breaker.getUsed(), equalTo(nodeRequest.getUsed()));
            assertThat(breaker.getLimit(), equalTo(nodeRequest.getLimit()));
            assertThat(onNode.memoryBytes(queryId("q")), equalTo(1000L));
            assertThat(onNode.memoryBytes(queryId("other")), equalTo(30_000L));
            assertThat(onNode.memoryBytes(queryId("none")), equalTo(0L));
            assertThat(onNode.memoryBytes(), equalTo(31_000L));
            expectThrows(CircuitBreakingException.class, () -> breaker.circuitBreak("query", nodeRequest.getLimit() + 1));

            breaker.addWithoutBreaking(-1000);
            other.breaker().addWithoutBreaking(-30_000);
            assertThat(onNode.memoryBytes(), equalTo(0L));
        }
        assertThat(nodeRequest.getUsed(), equalTo(0L));
        assertThat(onNode.memoryBytes(), equalTo(0L));
    }

    /**
     * A charge the request breaker rejects is not counted for the query.
     */
    public void testRejectedChargeIsNotCounted() {
        try (var part = scheduler.part(queryId("q"), owner)) {
            CircuitBreaker breaker = part.breaker();
            breaker.addEstimateBytesAndMaybeBreak(1024, "test");
            expectThrows(
                CircuitBreakingException.class,
                () -> breaker.addEstimateBytesAndMaybeBreak(ByteSizeValue.ofKb(200).getBytes(), "test")
            );
            assertThat(part.memoryBytes(), equalTo(1024L));
            assertThat(request.getUsed(), equalTo(1024L));
            assertThat(part.peakMemoryBytes(), equalTo(1024L));
            breaker.addWithoutBreaking(-1024);
        }
    }

    /**
     * A query releases only what it charged, even when the request breaker holds more.
     */
    public void testReleasingMoreThanChargedFails() {
        request.addWithoutBreaking(100);
        try (var part = scheduler.part(queryId("q"), owner)) {
            CircuitBreaker breaker = part.breaker();
            breaker.addWithoutBreaking(10);
            AssertionError e = expectThrows(AssertionError.class, () -> breaker.addWithoutBreaking(-20));
            assertThat(e.getMessage(), equalTo("the query released more than it charged: -10"));
            breaker.addWithoutBreaking(10);
        }
        request.addWithoutBreaking(-100);
    }

    /**
     * A query hands bytes to the request breaker it counts them on without the request breaker letting go of them, so no other
     * charge can take their place in between.
     */
    public void testHandOverToTheRequestBreakerKeepsItsUsage() {
        PeakRecordingCircuitBreaker node = new PeakRecordingCircuitBreaker(request);
        QueryScheduler onNode = new QueryScheduler(System::nanoTime, node);
        try (var part = onNode.part(queryId("q"), owner)) {
            part.breaker().addEstimateBytesAndMaybeBreak(1000, "test");
            part.breaker().handOver(1000, "test", node, "other");
            assertThat(node.released(), equalTo(0L));
            assertThat(node.getUsed(), equalTo(1000L));
            assertThat(part.memoryBytes(), equalTo(0L));
        }
        assertThat(onNode.queries(), equalTo(0));
        node.addWithoutBreaking(-1000);
    }

    /**
     * Bytes handed to a breaker the query doesn't count on leave the query and the request breaker.
     */
    public void testHandOverToAnotherBreaker() {
        CircuitBreaker elsewhere = newLimitedBreakerService(ByteSizeValue.ofKb(100)).getBreaker(CircuitBreaker.REQUEST);
        try (var part = scheduler.part(queryId("q"), owner)) {
            part.breaker().addEstimateBytesAndMaybeBreak(1000, "test");
            part.breaker().handOver(1000, "test", elsewhere, "other");
            assertThat(part.memoryBytes(), equalTo(0L));
            assertThat(request.getUsed(), equalTo(0L));
            assertThat(elsewhere.getUsed(), equalTo(1000L));
        }
        assertThat(scheduler.queries(), equalTo(0));
        elsewhere.addWithoutBreaking(-1000);
    }

    /**
     * The parts of a query on a node share one breaker.
     */
    public void testPartsOfAQueryShareItsBreaker() {
        var coordination = scheduler.part(queryId("q"), owner);
        var context = scheduler.part(queryId("q"), 2);
        var other = scheduler.part(queryId("other"), owner);
        assertThat(context.breaker(), sameInstance(coordination.breaker()));
        assertThat(other.breaker(), not(sameInstance(coordination.breaker())));
        assertThat(scheduler.queries(), equalTo(2));

        coordination.breaker().addWithoutBreaking(10);
        context.breaker().addWithoutBreaking(20);
        other.breaker().addWithoutBreaking(5);
        assertThat(coordination.peakMemoryBytes(), equalTo(30L));
        assertThat(context.peakMemoryBytes(), equalTo(30L));
        assertThat(other.peakMemoryBytes(), equalTo(5L));
        assertThat(request.getUsed(), equalTo(35L));
        context.breaker().addWithoutBreaking(-30);
        other.breaker().addWithoutBreaking(-5);

        coordination.close();
        coordination.close();
        assertThat(scheduler.queries(), equalTo(2));
        context.close();
        other.close();
        assertThat(scheduler.queries(), equalTo(0));
    }

    /**
     * A query stays tracked while a task it submitted runs, after its last part closed.
     */
    public void testTasksKeepTheQueryTracked() {
        List<Runnable> pool = new ArrayList<>();
        var part = scheduler.part(queryId("q"), owner);
        scheduler.executor(queryId("q"), pool::add, List.of(), null).execute(() -> {});
        part.close();
        assertThat(scheduler.queries(), equalTo(1));
        pool.removeFirst().run();
        assertThat(scheduler.queries(), equalTo(0));
    }

    /**
     * Removing a task closes the parts it owns, so a part its engine fails to close does not keep its query.
     */
    public void testRemovingTheOwnerClosesItsParts() {
        long otherOwner = 2;
        var first = scheduler.part(queryId("q"), owner);
        var second = scheduler.part(queryId("q"), owner);
        var unrelated = scheduler.part(queryId("other"), otherOwner);
        assertThat(scheduler.queries(), equalTo(2));

        removed.onRemoved(task(3));
        assertThat(scheduler.queries(), equalTo(2));

        removed.onRemoved(task(owner));
        assertThat(scheduler.queries(), equalTo(1));
        assertTrue(first.isClosed());
        assertTrue(second.isClosed());
        assertFalse(unrelated.isClosed());
        first.close();

        unrelated.close();
        removed.onRemoved(task(otherOwner));
        assertThat(scheduler.queries(), equalTo(0));
        assertTrue(scheduler.ownedParts().isEmpty());
    }

    /**
     * A part closed before its owner is removed is no longer owned.
     */
    public void testClosedPartsAreNoLongerOwned() {
        scheduler.part(queryId("q"), owner).close();
        scheduler.part(queryId("other"), owner).close();
        assertTrue(scheduler.ownedParts().isEmpty());
        assertThat(scheduler.queries(), equalTo(0));
    }

    /**
     * A query stays tracked while it holds memory, after its last part closed. Its next part shares its breaker. Releasing
     * the memory forgets the query.
     */
    public void testMemoryKeepsTheQueryTracked() {
        CircuitBreaker breaker;
        try (var part = scheduler.part(queryId("q"), owner)) {
            breaker = part.breaker();
            breaker.addEstimateBytesAndMaybeBreak(64, "test");
        }
        assertThat(scheduler.queries(), equalTo(1));
        try (var part = scheduler.part(queryId("q"), owner)) {
            assertThat(part.breaker(), sameInstance(breaker));
            assertThat(part.peakMemoryBytes(), equalTo(64L));
        }
        assertThat(scheduler.queries(), equalTo(1));

        breaker.addWithoutBreaking(-64);
        assertThat(scheduler.queries(), equalTo(0));
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * A charge on a {@code QueryCircuitBreaker} after the node forgot its query still lands on the
     * request breaker, and {@link QueryScheduler#memoryBytes} does not see it. A later part of the same
     * id starts from zero on a new breaker. A DF producer that outlives its compute part is how this
     * shows up on an EXTERNAL read; the breaker itself is unchanged.
     */
    public void testForgottenQueryDoesNotCountLaterChargesOnOldBreaker() {
        CircuitBreaker queryBreaker;
        try (var part = scheduler.part(queryId("q"), owner)) {
            queryBreaker = part.breaker();
        }
        assertThat("closing the last part with no bytes forgets the query", scheduler.queries(), equalTo(0));
        assertThat(scheduler.memoryBytes(queryId("q")), equalTo(0L));

        queryBreaker.addWithoutBreaking(64);
        assertThat("the request breaker still sees a charge on the old QueryCircuitBreaker", request.getUsed(), equalTo(64L));
        assertThat(
            "memoryBytes looks up the tracked query, which was forgotten, so it does not see the old breaker",
            scheduler.memoryBytes(queryId("q")),
            equalTo(0L)
        );

        try (var part = scheduler.part(queryId("q"), owner)) {
            assertThat("a later part starts tracking from zero on a new breaker", part.breaker(), not(sameInstance(queryBreaker)));
            assertThat(scheduler.memoryBytes(queryId("q")), equalTo(0L));
        }
        queryBreaker.addWithoutBreaking(-64);
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * The big arrays of a part charge the query.
     */
    public void testBigArraysChargeTheQuery() {
        BigArrays nodeBigArrays = new BigArrays(null, breakerService, CircuitBreaker.REQUEST).withCircuitBreaking();
        try (var part = scheduler.part(queryId("q"), owner)) {
            BigArrays bigArrays = part.bigArrays(nodeBigArrays);
            try (LongArray array = bigArrays.newLongArray(1000)) {
                array.set(0, 1);
                assertThat(part.memoryBytes(), greaterThan(0L));
                assertThat(part.memoryBytes(), equalTo(request.getUsed()));
            }
            assertThat(part.memoryBytes(), equalTo(0L));
            assertThat(part.peakMemoryBytes(), greaterThan(0L));
        }
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * Big arrays that charge no breaker stay as they are.
     */
    public void testBigArraysWithoutBreaker() {
        try (var part = scheduler.part(queryId("q"), owner)) {
            assertThat(part.bigArrays(BigArrays.NON_RECYCLING_INSTANCE), sameInstance(BigArrays.NON_RECYCLING_INSTANCE));
        }
    }

    /**
     * Closing a used-up preallocation moves its bytes between categories of the node's request breaker. It never
     * releases them, not even briefly.
     */
    public void testPreallocationOnTheNodeBreaker() {
        HierarchyCircuitBreakerService node = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        CircuitBreaker nodeRequest = node.getBreaker(CircuitBreaker.REQUEST);
        QueryScheduler onNode = new QueryScheduler(System::nanoTime, nodeRequest);
        try (var part = onNode.part(queryId("q"), owner)) {
            var preallocated = new PreallocatedCircuitBreakerService(part.breakerService(node), CircuitBreaker.REQUEST, 1024, "aggs");
            CircuitBreaker breaker = preallocated.getBreaker(CircuitBreaker.REQUEST);
            breaker.addEstimateBytesAndMaybeBreak(4096, "aggs");
            assertThat(part.memoryBytes(), equalTo(4096L));
            breaker.addWithoutBreaking(-4096);
            preallocated.close();
            assertThat(part.memoryBytes(), equalTo(0L));
            assertThat(nodeRequest.getUsed(), equalTo(0L));
        }
    }

    /**
     * Concurrent charges and releases keep the query and the request breaker aligned.
     */
    public void testConcurrentCharges() throws Exception {
        int threads = between(2, 8);
        int iterations = between(100, 1000);
        try (var part = scheduler.part(queryId("q"), owner)) {
            CircuitBreaker breaker = part.breaker();
            CyclicBarrier barrier = new CyclicBarrier(threads);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Thread worker = new Thread(() -> {
                    safeAwait(barrier);
                    for (int i = 0; i < iterations; i++) {
                        breaker.addEstimateBytesAndMaybeBreak(8, "test");
                        breaker.addWithoutBreaking(-8);
                    }
                });
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }
            assertThat(part.memoryBytes(), equalTo(0L));
            assertThat(request.getUsed(), equalTo(0L));
            assertThat(part.peakMemoryBytes(), greaterThan(0L));
        }
    }

    /**
     * Parts opened and closed concurrently, by their engines or by removing their owner, leave no query tracked.
     */
    public void testConcurrentLifecycle() throws Exception {
        int threads = between(2, 8);
        int iterations = between(100, 1000);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            int thread = t;
            Thread worker = new Thread(() -> {
                safeAwait(barrier);
                for (int i = 0; i < iterations; i++) {
                    Task task = task(thread * iterations + i);
                    var part = scheduler.part(queryId("q" + (i % 3)), task.getId());
                    part.breaker().addWithoutBreaking(1);
                    part.breaker().addWithoutBreaking(-1);
                    if (randomBoolean()) {
                        part.close();
                    }
                    removed.onRemoved(task);
                }
            });
            workers.add(worker);
            worker.start();
        }
        for (Thread worker : workers) {
            worker.join();
        }
        assertThat(scheduler.queries(), equalTo(0));
        assertTrue(scheduler.ownedParts().isEmpty());
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * With no memory limit (-1), admitAsync grants immediately with zero ticket reservation; under a limit,
     * requests within capacity are granted immediately.
     */
    public void testAdmitAsyncNoLimitAndUnderLimit() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);

        assertFalse(asyncScheduler.hasMemoryLimit());
        PlainActionFuture<QueryScheduler.QueryPart> unlimited = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-unlim"), cancellableTask(10), 10_000, TimeValue.timeValueSeconds(30), unlimited);
        assertTrue(unlimited.isDone());
        try (var part = unlimited.get()) {
            assertThat(part.ticketBytes(), equalTo(0L));
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
        }

        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);
        assertTrue(asyncScheduler.hasMemoryLimit());
        assertThat(limit, greaterThan(2_000L));

        PlainActionFuture<QueryScheduler.QueryPart> underLimit = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-under"), cancellableTask(11), 1_000, TimeValue.timeValueSeconds(30), underLimit);
        assertTrue(underLimit.isDone());
        try (var part = underLimit.get()) {
            assertThat(part.ticketBytes(), equalTo(1_000L));
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(1));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
        }
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Proves the Dekker publish-before-check protocol prevents lost wakeups when memory drops to zero between
     * the effective-memory check and queuing the waiter.
     */
    public void testAdmitAsyncForcedLostWakeup() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        var holder = asyncScheduler.part(queryId("q-holder"), 100);
        holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");

        CountDownLatch enteredHook = new CountDownLatch(1);
        AtomicBoolean releaserDone = new AtomicBoolean(false);
        Thread releaser = new Thread(() -> {
            try {
                assertTrue(enteredHook.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            holder.breaker().addWithoutBreaking(-limit);
            releaserDone.set(true);
        });
        releaser.start();

        asyncScheduler.beforeEnqueueCheck = () -> {
            enteredHook.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (releaserDone.get() == false && releaser.getState() != Thread.State.BLOCKED) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("releaser did not reach drainWaiters or complete in time");
                }
                Thread.onSpinWait();
            }
        };

        PlainActionFuture<QueryScheduler.QueryPart> waiter = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-wait"), cancellableTask(101), 1_000, TimeValue.timeValueSeconds(30), waiter);
        releaser.join(10_000);
        assertFalse("releaser thread should have finished", releaser.isAlive());

        // Never fired timeout: releaser saw waiterCount > 0 and woke the waiter.
        try (var part = waiter.get(5, TimeUnit.SECONDS)) {
            assertThat(part.ticketBytes(), equalTo(1_000L));
        }
        holder.close();
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Cancellation racing between queuing and listener registration fires inline inside CancellableTask.addListener
     * without holding admissionLock, completing the listener exactly once.
     */
    public void testAdmitAsyncOutOfLockInlineCancel() {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        try (var holder = asyncScheduler.part(queryId("q-hold"), 100)) {
            holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");
            CancellableTask task = cancellableTask(102);
            asyncScheduler.beforeListenerRegistration = () -> TaskCancelHelper.cancel(task, "inline cancel");

            AtomicInteger completions = new AtomicInteger();
            AtomicBoolean heldLockInListener = new AtomicBoolean(true);
            AtomicReference<Exception> failure = new AtomicReference<>();
            asyncScheduler.admitAsync(queryId("q-inline"), task, 1_000, TimeValue.timeValueSeconds(30), new ActionListener<>() {
                @Override
                public void onResponse(QueryScheduler.QueryPart part) {
                    completions.incrementAndGet();
                }

                @Override
                public void onFailure(Exception e) {
                    completions.incrementAndGet();
                    heldLockInListener.set(asyncScheduler.holdsAdmissionLock());
                    failure.set(e);
                }
            });

            assertThat(completions.get(), equalTo(1));
            assertFalse("listener must not run under admissionLock", heldLockInListener.get());
            assertThat(failure.get(), instanceOf(TaskCancelledException.class));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
            holder.breaker().addWithoutBreaking(-limit);
        }
    }

    /**
     * Estimates exceeding maxQueryMemory are clamped to maxQueryMemory so oversized queries wait for an idle node
     * instead of failing with 429 on small heaps.
     */
    public void testAdmitAsyncClampsOversizedEstimate() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> idleOversized = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-idle-big"), cancellableTask(103), limit * 4, TimeValue.timeValueSeconds(30), idleOversized);
        assertTrue(idleOversized.isDone());
        try (var part = idleOversized.get()) {
            assertThat(part.ticketBytes(), equalTo(limit));
            PlainActionFuture<QueryScheduler.QueryPart> second = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-busy-big"), cancellableTask(104), limit * 4, TimeValue.timeValueSeconds(30), second);
            assertFalse(second.isDone());
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
            part.close();
            try (var secondPart = second.get(5, TimeUnit.SECONDS)) {
                assertThat(secondPart.ticketBytes(), equalTo(limit));
            }
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Parked waiters wake on all three coarse signals: full memory release (current == 0), ticketed part close,
     * and raising/disabling the memory limit.
     */
    public void testAdmitAsyncWakesOnMemoryReleasePartCloseAndLimitRaise() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        // (a) Full memory release (current == 0)
        try (var p1 = asyncScheduler.part(queryId("q1"), 110)) {
            p1.breaker().addEstimateBytesAndMaybeBreak(limit, "use");
            PlainActionFuture<QueryScheduler.QueryPart> w1 = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("w1"), cancellableTask(111), limit / 2, TimeValue.timeValueSeconds(30), w1);
            assertFalse(w1.isDone());
            // Partial release does not wake waiter.
            p1.breaker().addWithoutBreaking(-(limit / 2 + 1));
            assertFalse(w1.isDone());
            p1.breaker().addWithoutBreaking(-(limit - (limit / 2 + 1)));
            try (var granted = w1.get(5, TimeUnit.SECONDS)) {
                assertThat(granted.ticketBytes(), equalTo(limit / 2));
            }
        }

        // (b) Ticketed QueryPart.close()
        PlainActionFuture<QueryScheduler.QueryPart> heldTicket = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q2"), cancellableTask(112), limit, TimeValue.timeValueSeconds(30), heldTicket);
        var p2 = heldTicket.get();
        PlainActionFuture<QueryScheduler.QueryPart> w2 = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("w2"), cancellableTask(113), limit / 2, TimeValue.timeValueSeconds(30), w2);
        assertFalse(w2.isDone());
        p2.close();
        try (var granted = w2.get(5, TimeUnit.SECONDS)) {
            assertThat(granted.ticketBytes(), equalTo(limit / 2));
        }

        // (c) Raising / disabling maxQueryMemoryPercent
        try (var p3 = asyncScheduler.part(queryId("q3"), 114)) {
            p3.breaker().addEstimateBytesAndMaybeBreak(limit, "use");
            PlainActionFuture<QueryScheduler.QueryPart> w3 = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("w3"), cancellableTask(115), limit / 2, TimeValue.timeValueSeconds(30), w3);
            assertFalse(w3.isDone());
            asyncScheduler.setMaxQueryMemoryPercent(-1);
            try (var granted = w3.get(5, TimeUnit.SECONDS)) {
                assertThat(granted.ticketBytes(), equalTo(0L));
            }
            p3.breaker().addWithoutBreaking(-limit);
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
    }

    /**
     * Strict FIFO head-of-line: a smaller waiter behind a large waiter still waits until the large waiter is served.
     */
    public void testAdmitAsyncStrictFifoHeadOfLine() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(120), limit - 1_000, TimeValue.timeValueSeconds(30), holdFuture);
        var holder = holdFuture.get();

        PlainActionFuture<QueryScheduler.QueryPart> bigWaiter = new PlainActionFuture<>();
        PlainActionFuture<QueryScheduler.QueryPart> smallWaiter = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-big"), cancellableTask(121), limit, TimeValue.timeValueSeconds(30), bigWaiter);
        // 1,000 bytes are free so smallWaiter would fit, but bigWaiter is ahead in FIFO.
        asyncScheduler.admitAsync(queryId("q-small"), cancellableTask(122), 500, TimeValue.timeValueSeconds(30), smallWaiter);

        assertFalse(bigWaiter.isDone());
        assertFalse(smallWaiter.isDone());
        assertThat(asyncScheduler.waitingCount(), equalTo(2));

        holder.close();
        try (var bigPart = bigWaiter.get(5, TimeUnit.SECONDS)) {
            assertFalse(smallWaiter.isDone());
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
        }
        try (var smallPart = smallWaiter.get(5, TimeUnit.SECONDS)) {
            assertThat(smallPart.ticketBytes(), equalTo(500L));
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
    }

    /**
     * Timeout fails the waiter with 429 EsRejectedExecutionException and leaks no part or ticket.
     */
    public void testAdmitAsyncTimeoutRejectsWithoutLeaks() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(130), limit, TimeValue.timeValueSeconds(30), holdFuture);
        try (var ignored = holdFuture.get()) {
            PlainActionFuture<QueryScheduler.QueryPart> timedOut = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-timeout"), cancellableTask(131), 1_000, TimeValue.timeValueMillis(250), timedOut);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
            assertThat(timeouts.activeCount(), equalTo(1));

            timeouts.fireNext();
            EsRejectedExecutionException ex = expectThrows(EsRejectedExecutionException.class, timedOut::actionGet);
            assertThat(ex.getMessage(), containsString("timed out after [250ms] waiting for query memory"));
            assertThat(ex.getMessage(), not(containsString("query memory [")));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(1));
        }
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Cancelling a parked task fails it immediately with TaskCancelledException and cancels its timeout handle.
     */
    public void testAdmitAsyncCancelWhileParked() {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        try (var holder = asyncScheduler.part(queryId("q-hold"), 140)) {
            holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");
            CancellableTask task = cancellableTask(141);
            PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-cancel"), task, 1_000, TimeValue.timeValueSeconds(30), parked);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
            assertThat(timeouts.activeCount(), equalTo(1));

            TaskCancelHelper.cancel(task, "user cancel");
            expectThrows(TaskCancelledException.class, parked::actionGet);
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
            holder.breaker().addWithoutBreaking(-limit);
        }
    }

    /**
     * Real charges shrink the ticket's residual so bytes are never double-counted.
     */
    public void testAdmitAsyncTicketShrinksAsChargesArrive() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> future = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-shrink"), cancellableTask(150), 2_000, TimeValue.timeValueSeconds(30), future);
        try (var part = future.get()) {
            assertThat(asyncScheduler.effectiveMemory(), equalTo(2_000L));
            part.breaker().addEstimateBytesAndMaybeBreak(800, "read");
            assertThat(asyncScheduler.effectiveMemory(), equalTo(2_000L));
            part.breaker().addEstimateBytesAndMaybeBreak(1_500, "read");
            assertThat(asyncScheduler.effectiveMemory(), equalTo(2_300L));
            part.breaker().addWithoutBreaking(-2_300);
            assertThat(asyncScheduler.effectiveMemory(), equalTo(2_000L));
        }
        assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Task removal via removedTaskListener closes the ticketed part, wakes a parked waiter, and leaves no leaks.
     */
    public void testAdmitAsyncRemovedTaskReleasesTicketAndWakesWaiter() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        CancellableTask ownerTask = cancellableTask(160);
        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-owner"), ownerTask, limit, TimeValue.timeValueSeconds(30), holdFuture);
        var held = holdFuture.get();

        PlainActionFuture<QueryScheduler.QueryPart> waiter = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-waiter"), cancellableTask(161), limit, TimeValue.timeValueSeconds(30), waiter);
        assertFalse(waiter.isDone());
        assertThat(asyncScheduler.waitingCount(), equalTo(1));

        asyncRemoved.onRemoved(ownerTask);
        assertTrue(held.isClosed());
        try (var granted = waiter.get(5, TimeUnit.SECONDS)) {
            assertThat(granted.ticketBytes(), equalTo(limit));
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Closing the scheduler fails all parked waiters, cancels timeout handles, and rejects subsequent admitAsync calls.
     */
    public void testCloseFailsParkedWaitersAndRejectsNewRequests() {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        try (var holder = asyncScheduler.part(queryId("q-hold"), 170)) {
            holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");
            PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-parked"), cancellableTask(171), 1_000, TimeValue.timeValueSeconds(30), parked);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
            assertThat(timeouts.activeCount(), equalTo(1));

            asyncScheduler.close();
            EsRejectedExecutionException parkedEx = expectThrows(EsRejectedExecutionException.class, parked::actionGet);
            assertTrue(parkedEx.isExecutorShutdown());
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));

            PlainActionFuture<QueryScheduler.QueryPart> afterClose = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-after"), cancellableTask(172), 1_000, TimeValue.timeValueSeconds(30), afterClose);
            EsRejectedExecutionException afterEx = expectThrows(EsRejectedExecutionException.class, afterClose::actionGet);
            assertTrue(afterEx.isExecutorShutdown());

            holder.breaker().addWithoutBreaking(-limit);
        }
    }

    /**
     * An Exception thrown by an admission listener closes its part, logs at WARN, and still delivers all remaining
     * queued outcomes exactly once with zero residual tickets.
     */
    public void testAdmitAsyncExceptionInListenerDrainsRemainingAndLogsWarn() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(205), limit, TimeValue.timeValueSeconds(30), holdFuture);
        var holder = holdFuture.get();

        AtomicInteger w1Calls = new AtomicInteger();
        AtomicInteger w2Calls = new AtomicInteger();
        AtomicInteger w3Calls = new AtomicInteger();
        PlainActionFuture<QueryScheduler.QueryPart> second = new PlainActionFuture<>();
        PlainActionFuture<QueryScheduler.QueryPart> third = new PlainActionFuture<>();

        try (var mockLog = MockLog.capture(QueryScheduler.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "warn logged when listener throws",
                    QueryScheduler.class.getCanonicalName(),
                    Level.WARN,
                    "*query admission listener threw exception*"
                )
            );
            asyncScheduler.admitAsync(
                queryId("q-exc-1"),
                cancellableTask(206),
                limit / 2,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        w1Calls.incrementAndGet();
                        throw new RuntimeException("listener 1 failure");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        fail("unexpected failure: " + e);
                    }
                }
            );
            asyncScheduler.admitAsync(
                queryId("q-ok-2"),
                cancellableTask(207),
                limit / 2,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        w2Calls.incrementAndGet();
                        part.close();
                        second.onResponse(part);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        second.onFailure(e);
                    }
                }
            );
            asyncScheduler.admitAsync(
                queryId("q-ok-3"),
                cancellableTask(208),
                limit,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        w3Calls.incrementAndGet();
                        part.close();
                        third.onResponse(part);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        third.onFailure(e);
                    }
                }
            );

            holder.close();
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(w1Calls.get(), equalTo(1));
        assertThat(w2Calls.get(), equalTo(1));
        assertThat(w3Calls.get(), equalTo(1));
        assertTrue(second.isDone());
        assertTrue(third.isDone());
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * In {@link QueryScheduler#removedTaskListener()}, an exception triggered while closing one owned part does not
     * prevent remaining parts of that owner from closing.
     */
    public void testRemovedTaskListenerClosesRemainingPartsWhenListenerThrowsException() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        CancellableTask ownerTask = cancellableTask(209);
        PlainActionFuture<QueryScheduler.QueryPart> part1Future = new PlainActionFuture<>();
        PlainActionFuture<QueryScheduler.QueryPart> part2Future = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-own-1"), ownerTask, limit / 2, TimeValue.timeValueSeconds(30), part1Future);
        asyncScheduler.admitAsync(queryId("q-own-2"), ownerTask, limit / 2, TimeValue.timeValueSeconds(30), part2Future);
        var part1 = part1Future.get();
        var part2 = part2Future.get();

        PlainActionFuture<QueryScheduler.QueryPart> okWaiter = new PlainActionFuture<>();
        try (var mockLog = MockLog.capture(QueryScheduler.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "warn logged when woken listener throws",
                    QueryScheduler.class.getCanonicalName(),
                    Level.WARN,
                    "*query admission listener threw exception*"
                )
            );
            asyncScheduler.admitAsync(
                queryId("q-bad-waiter"),
                cancellableTask(210),
                limit / 2,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        throw new RuntimeException("boom during removal drain");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        fail("unexpected failure: " + e);
                    }
                }
            );
            asyncScheduler.admitAsync(queryId("q-good-waiter"), cancellableTask(211), limit, TimeValue.timeValueSeconds(30), okWaiter);

            asyncRemoved.onRemoved(ownerTask);
            mockLog.assertAllExpectationsMatched();
        }

        assertTrue(part1.isClosed());
        assertTrue(part2.isClosed());
        try (var granted = okWaiter.get(5, TimeUnit.SECONDS)) {
            assertThat(granted.ticketBytes(), equalTo(limit));
        }
        assertTrue(asyncScheduler.ownedParts().isEmpty());
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * As a safety net, the timeout path re-checks eligibility at the deadline and grants a fitting head waiter instead
     * of returning 429 (e.g. after a partial unticketed release that does not trigger a zero-byte wake).
     */
    public void testAdmitAsyncTimeoutRechecksFitBeforeRejecting() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        try (var holder = asyncScheduler.part(queryId("q-hold"), 185)) {
            holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");
            PlainActionFuture<QueryScheduler.QueryPart> waiter = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-recheck"), cancellableTask(186), limit / 2, TimeValue.timeValueMillis(250), waiter);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));

            // Partial release leaves memory > 0 (no zero wake), yet enough room for the head waiter.
            holder.breaker().addWithoutBreaking(-(limit / 2 + 10));
            assertFalse(waiter.isDone());

            timeouts.fireNext();
            assertTrue("deadline re-check must grant fitting head waiter", waiter.isDone());
            try (var granted = waiter.get()) {
                assertThat(granted.ticketBytes(), equalTo(limit / 2));
            }
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            holder.breaker().addWithoutBreaking(-(limit - (limit / 2 + 10)));
        }
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Inline close of granted parts across 1,000 waiters uses iterative trampoline delivery with bounded stack depth,
     * completing each waiter once and leaving no residual tickets.
     */
    public void testAdmitAsyncNonReentrantDrainAcross1000Waiters() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(190), limit, TimeValue.timeValueSeconds(30), holdFuture);
        var holder = holdFuture.get();

        int waiterCount = 1_000;
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();
        AtomicInteger maxDepth = new AtomicInteger();
        int baseDepth = Thread.currentThread().getStackTrace().length;

        for (int i = 0; i < waiterCount; i++) {
            asyncScheduler.admitAsync(
                queryId("q-trampoline-" + i),
                cancellableTask(1000L + i),
                limit,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        completions.incrementAndGet();
                        int depth = Thread.currentThread().getStackTrace().length;
                        maxDepth.accumulateAndGet(depth, Math::max);
                        part.close();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failures.incrementAndGet();
                    }
                }
            );
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(waiterCount));

        holder.close();

        assertThat(completions.get(), equalTo(waiterCount));
        assertThat(failures.get(), equalTo(0));
        assertThat("stack depth must stay bounded across 1000 waiters", maxDepth.get() - baseDepth, lessThan(50));
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * A throwing listener logs at WARN, closes its granted part if any, and still delivers subsequent drained outcomes
     * without leaking tickets.
     */
    public void testAdmitAsyncThrowingListenerDoesNotLeakOrStrandWaiters() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(200), limit, TimeValue.timeValueSeconds(30), holdFuture);
        var holder = holdFuture.get();

        PlainActionFuture<QueryScheduler.QueryPart> second = new PlainActionFuture<>();
        try (var mockLog = MockLog.capture(QueryScheduler.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "warn logged when listener throws",
                    QueryScheduler.class.getCanonicalName(),
                    Level.WARN,
                    "*query admission listener threw exception*"
                )
            );
            asyncScheduler.admitAsync(
                queryId("q-throw"),
                cancellableTask(201),
                limit / 2,
                TimeValue.timeValueSeconds(30),
                new ActionListener<>() {
                    @Override
                    public void onResponse(QueryScheduler.QueryPart part) {
                        throw new RuntimeException("boom in listener");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        fail("unexpected failure: " + e);
                    }
                }
            );
            asyncScheduler.admitAsync(queryId("q-second"), cancellableTask(202), limit / 2, TimeValue.timeValueSeconds(30), second);

            holder.close();

            try (var secondPart = second.get(5, TimeUnit.SECONDS)) {
                assertThat(secondPart.ticketBytes(), equalTo(limit / 2));
            }
            mockLog.assertAllExpectationsMatched();
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * A clamped (oversized) estimate is admitted when no other ticket is outstanding and totalMemory &lt; limit (even
     * with unticketed traffic holding bytes), and parks when another ticket is outstanding.
     */
    public void testAdmitAsyncClampedFitWithUnticketedMemoryAndBlockedByTicket() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        // 1 byte of unticketed memory must not starve a clamped waiter.
        try (var unticketed = asyncScheduler.part(queryId("q-unticketed"), 210)) {
            unticketed.breaker().addEstimateBytesAndMaybeBreak(1, "search");
            PlainActionFuture<QueryScheduler.QueryPart> oversized = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-oversized"), cancellableTask(211), limit * 4, TimeValue.timeValueSeconds(30), oversized);
            assertTrue("clamped waiter must fit with unticketed memory < limit", oversized.isDone());
            try (var oversizedPart = oversized.get()) {
                assertThat(oversizedPart.ticketBytes(), equalTo(limit));
            }
            unticketed.breaker().addWithoutBreaking(-1);
        }

        // With another ticket outstanding (even with 0 bytes charged), an oversized waiter must park.
        PlainActionFuture<QueryScheduler.QueryPart> smallFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-small-ticket"), cancellableTask(212), 100, TimeValue.timeValueSeconds(30), smallFuture);
        var smallPart = smallFuture.get();
        PlainActionFuture<QueryScheduler.QueryPart> blockedOversized = new PlainActionFuture<>();
        asyncScheduler.admitAsync(
            queryId("q-oversized-2"),
            cancellableTask(213),
            limit * 2,
            TimeValue.timeValueSeconds(30),
            blockedOversized
        );
        assertFalse("clamped waiter must wait while another ticket is outstanding", blockedOversized.isDone());
        assertThat(asyncScheduler.waitingCount(), equalTo(1));

        smallPart.close();
        try (var granted = blockedOversized.get(5, TimeUnit.SECONDS)) {
            assertThat(granted.ticketBytes(), equalTo(limit));
        }
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * When maxQueryMemory is 0, admitAsync rejects positive estimates immediately without queueing, and draining after
     * a charge reaches zero under limit 0 also rejects with 429.
     */
    public void testAdmitAsyncZeroLimitRejectsImmediatelyAndOnDrain() {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        asyncScheduler.setMaxQueryMemoryPercent(0.0d);
        assertThat(asyncScheduler.maxQueryMemory(), equalTo(0L));

        PlainActionFuture<QueryScheduler.QueryPart> immediateZero = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-zero"), cancellableTask(220), 1_000, TimeValue.timeValueSeconds(30), immediateZero);
        EsRejectedExecutionException ex = expectThrows(EsRejectedExecutionException.class, immediateZero::actionGet);
        assertThat(ex.getMessage(), containsString("limit [0]"));
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(timeouts.activeCount(), equalTo(0));

        // Park under a positive limit, then drop limit to 0 and release the holder to zero.
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);
        try (var holder = asyncScheduler.part(queryId("q-hold"), 221)) {
            holder.breaker().addEstimateBytesAndMaybeBreak(limit, "hold");
            PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-parked-zero"), cancellableTask(222), 500, TimeValue.timeValueSeconds(30), parked);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));

            asyncScheduler.setMaxQueryMemoryPercent(0.0d);
            holder.breaker().addWithoutBreaking(-limit);

            EsRejectedExecutionException drainEx = expectThrows(EsRejectedExecutionException.class, parked::actionGet);
            assertThat(drainEx.getMessage(), containsString("limit [0]"));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
        }
    }

    /**
     * Forces a charge moving bytes from query A's ticket into its breaker to pause before updating {@code totalMemory}.
     * A concurrent admit for query B must still observe A's full ticket and park instead of overshooting capacity.
     */
    public void testAdmitAsyncForcedHandoverInterleavingDoesNotOvershoot() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        long[] targetCharge = new long[1];
        CountDownLatch enteredTotalMemoryAdd = new CountDownLatch(1);
        CountDownLatch resumeTotalMemoryAdd = new CountDownLatch(1);
        LongAdder pausingTotalMemory = new LongAdder() {
            @Override
            public void add(long x) {
                if (x > 0 && x == targetCharge[0]) {
                    enteredTotalMemoryAdd.countDown();
                    try {
                        assertTrue(resumeTotalMemoryAdd.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                super.add(x);
            }
        };
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts, pausingTotalMemory);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);
        long ticketA = (limit * 8) / 10;
        long chargeA = limit / 2;
        long requestB = (limit * 3) / 10;
        assertThat(ticketA + requestB, greaterThan(limit));
        targetCharge[0] = chargeA;

        PlainActionFuture<QueryScheduler.QueryPart> futureA = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-handover-a"), cancellableTask(230), ticketA, TimeValue.timeValueSeconds(30), futureA);
        var partA = futureA.get();

        Thread charger = new Thread(() -> partA.breaker().addEstimateBytesAndMaybeBreak(chargeA, "handover"), "handover-charger");
        charger.start();
        assertTrue(enteredTotalMemoryAdd.await(10, TimeUnit.SECONDS));
        assertThat("used must already reflect charge while totalMemory is paused", partA.memoryBytes(), equalTo(chargeA));
        assertThat(pausingTotalMemory.sum(), equalTo(0L));

        PlainActionFuture<QueryScheduler.QueryPart> futureB = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-handover-b"), cancellableTask(231), requestB, TimeValue.timeValueSeconds(30), futureB);
        assertFalse("second admit must not overshoot during ticket-to-breaker handover", futureB.isDone());
        assertThat(asyncScheduler.waitingCount(), equalTo(1));

        resumeTotalMemoryAdd.countDown();
        charger.join(10_000);
        assertFalse(charger.isAlive());
        assertThat(asyncScheduler.effectiveMemory(), equalTo(ticketA));

        partA.breaker().addWithoutBreaking(-chargeA);
        partA.close();
        try (var partB = futureB.get(5, TimeUnit.SECONDS)) {
            assertThat(partB.ticketBytes(), equalTo(requestB));
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
        assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
    }

    /**
     * Normal unregistration of a non-cancellable owner task while parked fails the waiter and leaks no part or ticket.
     */
    public void testAdmitAsyncNormalOwnerRemovalWhileParkedFailsWaiterWithoutLeak() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(240), limit, TimeValue.timeValueSeconds(30), holdFuture);
        try (var holder = holdFuture.get()) {
            Task plainOwner = task(241);
            PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-plain-owner"), plainOwner, limit, TimeValue.timeValueSeconds(30), parked);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));
            assertThat(timeouts.activeCount(), equalTo(1));

            asyncRemoved.onRemoved(plainOwner);
            IllegalStateException ex = expectThrows(IllegalStateException.class, parked::actionGet);
            assertThat(ex.getMessage(), containsString("owner task [241] removed"));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
        }
        assertTrue(asyncScheduler.ownedParts().isEmpty());
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Cancelling the handle returned by admitAsync aborts a parked waiter without cancelling its task and wakes the next waiter.
     */
    public void testAdmitAsyncHandleCancelAbortsWaiterAndWakesNext() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(250), limit / 2, TimeValue.timeValueSeconds(30), holdFuture);
        try (var holder = holdFuture.get()) {
            CancellableTask abortedTask = cancellableTask(251);
            PlainActionFuture<QueryScheduler.QueryPart> first = new PlainActionFuture<>();
            Scheduler.Cancellable handle = asyncScheduler.admitAsync(
                queryId("q-abort"),
                abortedTask,
                limit,
                TimeValue.timeValueSeconds(30),
                first
            );
            PlainActionFuture<QueryScheduler.QueryPart> second = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-behind"), cancellableTask(252), limit / 2, TimeValue.timeValueSeconds(30), second);
            assertThat(asyncScheduler.waitingCount(), equalTo(2));

            assertTrue(handle.cancel());
            assertFalse(handle.cancel());
            assertFalse("aborting the wait must not cancel the task itself", abortedTask.isCancelled());
            expectThrows(CancellationException.class, first::actionGet);
            try (var secondPart = second.get(5, TimeUnit.SECONDS)) {
                assertThat(secondPart.ticketBytes(), equalTo(limit / 2));
            }
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
        }
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * Pauses a drain between waiter removal and part registration while owner removal runs concurrently, verifying that
     * serialization across the handoff still closes the granted part and releases its ticket.
     */
    public void testAdmitAsyncOwnerRemovalDuringWaiterToPartHandoffClosesPartAndReleasesTicket() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(253), limit, TimeValue.timeValueSeconds(30), holdFuture);
        var holder = holdFuture.get();

        Task handoffOwner = task(254);
        PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-handoff"), handoffOwner, limit, TimeValue.timeValueSeconds(30), parked);
        assertThat(asyncScheduler.waitingCount(), equalTo(1));

        Thread remover = new Thread(() -> asyncRemoved.onRemoved(handoffOwner), "handoff-owner-remover");
        asyncScheduler.beforePartRegistration = () -> {
            asyncScheduler.beforePartRegistration = null;
            remover.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (remover.getState() != Thread.State.BLOCKED && remover.getState() != Thread.State.TERMINATED) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("owner removal did not reach admissionLock or finish during handoff");
                }
                Thread.onSpinWait();
            }
        };

        holder.close();
        remover.join(10_000);
        assertFalse(remover.isAlive());

        assertTrue("handoff waiter must be completed", parked.isDone());
        try {
            QueryScheduler.QueryPart part = parked.get(5, TimeUnit.SECONDS);
            assertTrue("part granted during handoff must be closed by owner removal", part.isClosed());
        } catch (ExecutionException e) {
            assertThat(e.getCause(), instanceOf(IllegalStateException.class));
            assertThat(e.getCause().getMessage(), containsString("owner task [254] removed"));
        }
        assertTrue(asyncScheduler.ownedParts().isEmpty());
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
        assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(timeouts.activeCount(), equalTo(0));
    }

    /**
     * Owner removal that completes or invalidates liveness just before admitAsync enqueues rejects immediately without
     * registering a waiter, opening a part, or reserving a ticket.
     */
    public void testAdmitAsyncOwnerRemovedJustBeforeEnqueueRejectsWithoutLeak() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        Set<Long> liveOwners = ConcurrentHashMap.newKeySet();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts, liveOwners::contains);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        liveOwners.add(255L);
        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(255), limit, TimeValue.timeValueSeconds(30), holdFuture);
        try (var holder = holdFuture.get()) {
            // Case 1: owner removed before admitAsync enters admissionLock.
            Task preRemoved = task(256);
            asyncRemoved.onRemoved(preRemoved);
            PlainActionFuture<QueryScheduler.QueryPart> preRemovedFuture = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-pre-removed"), preRemoved, limit, TimeValue.timeValueSeconds(30), preRemovedFuture);
            assertTrue("pre-removed owner must reject immediately without parking", preRemovedFuture.isDone());
            IllegalStateException preEx = expectThrows(IllegalStateException.class, preRemovedFuture::actionGet);
            assertThat(preEx.getMessage(), containsString("owner task [256] removed"));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));

            // Case 2: owner unregistered right before enqueue inside admissionLock.
            Task racingOwner = task(257);
            liveOwners.add(257L);
            asyncScheduler.beforeEnqueueCheck = () -> {
                asyncScheduler.beforeEnqueueCheck = null;
                liveOwners.remove(257L);
            };
            PlainActionFuture<QueryScheduler.QueryPart> racingFuture = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-race-enqueue"), racingOwner, limit, TimeValue.timeValueSeconds(30), racingFuture);
            assertTrue("owner removed before enqueue must reject immediately without parking", racingFuture.isDone());
            IllegalStateException raceEx = expectThrows(IllegalStateException.class, racingFuture::actionGet);
            assertThat(raceEx.getMessage(), containsString("owner task [257] removed"));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));
        }
        assertTrue(asyncScheduler.ownedParts().isEmpty());
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
        assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));

        // Case 3: immediate grant when capacity is free also rejects a removed owner without leaving a part or ticket.
        Task immediateRemoved = task(258);
        PlainActionFuture<QueryScheduler.QueryPart> immediateFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(
            queryId("q-immediate-removed"),
            immediateRemoved,
            limit / 2,
            TimeValue.timeValueSeconds(30),
            immediateFuture
        );
        IllegalStateException immEx = expectThrows(IllegalStateException.class, immediateFuture::actionGet);
        assertThat(immEx.getMessage(), containsString("owner task [258] removed"));
        assertTrue(asyncScheduler.ownedParts().isEmpty());
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
        assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
    }

    /**
     * Removing an unrelated task with no waiters and no parts skips {@code admissionLock} completely.
     */
    public void testRemovedTaskListenerSkipsAdmissionLockForUnrelatedTask() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(259), limit, TimeValue.timeValueSeconds(30), holdFuture);
        try (var holder = holdFuture.get()) {
            CountDownLatch lockHeld = new CountDownLatch(1);
            CountDownLatch releaseLock = new CountDownLatch(1);
            asyncScheduler.beforeEnqueueCheck = () -> {
                asyncScheduler.beforeEnqueueCheck = null;
                lockHeld.countDown();
                try {
                    assertTrue(releaseLock.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            };

            PlainActionFuture<QueryScheduler.QueryPart> parkedFuture = new PlainActionFuture<>();
            Thread lockHolder = new Thread(
                () -> asyncScheduler.admitAsync(
                    queryId("q-lock-holder"),
                    cancellableTask(260),
                    limit,
                    TimeValue.timeValueSeconds(30),
                    parkedFuture
                ),
                "admission-lock-holder"
            );
            lockHolder.start();
            assertTrue(lockHeld.await(10, TimeUnit.SECONDS));

            // Run removal on a separate thread and assert bounded completion before releasing the monitor.
            Thread unrelatedRemover = new Thread(() -> asyncRemoved.onRemoved(task(999_999)), "unrelated-task-remover");
            boolean finishedBeforeRelease;
            try {
                unrelatedRemover.start();
                unrelatedRemover.join(5_000);
                finishedBeforeRelease = unrelatedRemover.isAlive() == false;
            } finally {
                releaseLock.countDown();
            }
            unrelatedRemover.join(5_000);
            assertTrue("unrelated task removal must not block on admissionLock", finishedBeforeRelease);

            lockHolder.join(10_000);
            assertFalse(lockHolder.isAlive());
            asyncRemoved.onRemoved(cancellableTask(260));
            ExecutionException ex = expectThrows(ExecutionException.class, () -> parkedFuture.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(IllegalStateException.class));
        }
        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    /**
     * In JDK {@code ConcurrentHashMap}, {@code putVal} publishes a node before {@code addCount} increments the aggregate
     * counter, so a concurrent insert+remove of another key can transiently leave {@code isEmpty()} true while another
     * owner's part is already in {@code partsByOwner} (forcing that internal CHM timing gap from outside {@code CHM} is
     * impractical). Because {@link QueryScheduler#removedTaskListener()} uses per-key {@code partsByOwner.remove(ownerId)}
     * without an {@code isEmpty()} guard, removing owner A while an unrelated owner B's {@code compute} is in flight
     * still closes A's part and releases its ticket.
     */
    public void testRemovedTaskListenerClosesOwnerPartWhileUnrelatedComputeInFlight() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        Task ownerA = task(270);
        PlainActionFuture<QueryScheduler.QueryPart> futureA = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-a"), ownerA, limit / 2, TimeValue.timeValueSeconds(30), futureA);
        QueryScheduler.QueryPart partA = futureA.get(5, TimeUnit.SECONDS);
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(1));

        CountDownLatch enteredComputeB = new CountDownLatch(1);
        CountDownLatch releaseComputeB = new CountDownLatch(1);
        Thread computeB = new Thread(() -> asyncScheduler.ownedParts().compute(271L, (id, existing) -> {
            enteredComputeB.countDown();
            try {
                assertTrue(releaseComputeB.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return existing;
        }), "unrelated-parts-compute");
        try {
            computeB.start();
            assertTrue(enteredComputeB.await(10, TimeUnit.SECONDS));

            asyncRemoved.onRemoved(ownerA);
            assertTrue("owner A part must be closed even while owner B compute is in flight", partA.isClosed());
            assertFalse(asyncScheduler.ownedParts().containsKey(270L));
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
            assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
        } finally {
            releaseComputeB.countDown();
            computeB.join(10_000);
            assertFalse(computeB.isAlive());
        }
    }

    /**
     * If an owner's task-map entry disappears after admission parked the waiter and before the removal listener runs,
     * delivering a queued grant from drain re-checks liveness, closes the part, fails the waiter, and leaves no ticket.
     */
    public void testAdmitAsyncQueuedGrantFailsAndClosesPartWhenOwnerBecomesNotLiveBeforeDelivery() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        Set<Long> liveOwners = ConcurrentHashMap.newKeySet();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts, liveOwners::contains);
        RemovedTaskListener asyncRemoved = asyncScheduler.removedTaskListener();
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        liveOwners.add(272L);
        liveOwners.add(273L);
        PlainActionFuture<QueryScheduler.QueryPart> holdFuture = new PlainActionFuture<>();
        asyncScheduler.admitAsync(queryId("q-hold"), cancellableTask(272), limit, TimeValue.timeValueSeconds(30), holdFuture);
        try (var holder = holdFuture.get(5, TimeUnit.SECONDS)) {
            Task parkedOwner = task(273);
            PlainActionFuture<QueryScheduler.QueryPart> parked = new PlainActionFuture<>();
            asyncScheduler.admitAsync(queryId("q-queued-unregistered"), parkedOwner, limit, TimeValue.timeValueSeconds(30), parked);
            assertThat(asyncScheduler.waitingCount(), equalTo(1));

            // Simulate TaskManager deleting the task key before its RemovedTaskListener runs.
            liveOwners.remove(273L);

            holder.close();

            assertTrue("queued waiter must complete on drain", parked.isDone());
            ExecutionException ex = expectThrows(ExecutionException.class, () -> parked.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(IllegalStateException.class));
            assertThat(ex.getCause().getMessage(), containsString("owner task [273] removed"));
            assertTrue(asyncScheduler.ownedParts().isEmpty());
            assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
            assertThat(asyncScheduler.effectiveMemory(), equalTo(0L));
            assertThat(asyncScheduler.waitingCount(), equalTo(0));
            assertThat(timeouts.activeCount(), equalTo(0));

            // Removal listener running later finds everything already cleaned up.
            asyncRemoved.onRemoved(parkedOwner);
        }
    }

    /**
     * The handle returned by admitAsync distinguishes cancellation/abort from normal grant, timeout, and other terminal
     * outcomes in {@link Scheduler.Cancellable#isCancelled()}.
     */
    public void testAdmitAsyncAbortHandleStatusDistinguishesCancelFromCompletion() throws Exception {
        FakeTimeoutScheduler timeouts = new FakeTimeoutScheduler();
        QueryScheduler asyncScheduler = new QueryScheduler(System::nanoTime, request, timeouts);
        long limit = setMemoryLimitApprox(asyncScheduler, 10_000);

        // 1. Immediate grant: not cancelled.
        PlainActionFuture<QueryScheduler.QueryPart> immediateFuture = new PlainActionFuture<>();
        Scheduler.Cancellable immediateHandle = asyncScheduler.admitAsync(
            queryId("q-immediate"),
            cancellableTask(260),
            limit / 2,
            TimeValue.timeValueSeconds(30),
            immediateFuture
        );
        try (var immediatePart = immediateFuture.get()) {
            assertFalse(immediateHandle.isCancelled());
            assertFalse(immediateHandle.cancel());
            assertFalse(immediateHandle.isCancelled());

            // 2. Parked then granted: not cancelled.
            PlainActionFuture<QueryScheduler.QueryPart> parkedGrantFuture = new PlainActionFuture<>();
            Scheduler.Cancellable parkedGrantHandle = asyncScheduler.admitAsync(
                queryId("q-parked-grant"),
                cancellableTask(261),
                limit,
                TimeValue.timeValueSeconds(30),
                parkedGrantFuture
            );
            assertFalse(parkedGrantHandle.isCancelled());

            // 3. Parked then timed out: not cancelled.
            PlainActionFuture<QueryScheduler.QueryPart> timeoutFuture = new PlainActionFuture<>();
            Scheduler.Cancellable timeoutHandle = asyncScheduler.admitAsync(
                queryId("q-timeout"),
                cancellableTask(262),
                limit,
                TimeValue.timeValueMillis(50),
                timeoutFuture
            );
            // 4. Parked then aborted via handle.cancel(): cancelled.
            PlainActionFuture<QueryScheduler.QueryPart> abortFuture = new PlainActionFuture<>();
            Scheduler.Cancellable abortHandle = asyncScheduler.admitAsync(
                queryId("q-abort-handle"),
                cancellableTask(263),
                limit,
                TimeValue.timeValueSeconds(30),
                abortFuture
            );
            // 5. Parked then owner task cancelled: cancelled.
            CancellableTask cancelledTask = cancellableTask(264);
            PlainActionFuture<QueryScheduler.QueryPart> taskCancelFuture = new PlainActionFuture<>();
            Scheduler.Cancellable taskCancelHandle = asyncScheduler.admitAsync(
                queryId("q-task-cancel"),
                cancelledTask,
                limit,
                TimeValue.timeValueSeconds(30),
                taskCancelFuture
            );

            assertTrue(abortHandle.cancel());
            assertTrue(abortHandle.isCancelled());
            assertFalse(abortHandle.cancel());
            expectThrows(CancellationException.class, abortFuture::actionGet);

            TaskCancelHelper.cancel(cancelledTask, "cancelled");
            assertTrue(taskCancelHandle.isCancelled());
            assertFalse(taskCancelHandle.cancel());
            expectThrows(TaskCancelledException.class, taskCancelFuture::actionGet);

            // Fire timeoutHandle (index 1) while parkedGrantHandle (index 0) remains parked for grant.
            timeouts.handles.get(1).fired = true;
            timeouts.handles.get(1).command.run();
            expectThrows(EsRejectedExecutionException.class, timeoutFuture::actionGet);
            assertFalse(timeoutHandle.isCancelled());
            assertFalse(timeoutHandle.cancel());

            immediatePart.close();
            try (var grantedPart = parkedGrantFuture.get(5, TimeUnit.SECONDS)) {
                assertFalse(parkedGrantHandle.isCancelled());
                assertFalse(parkedGrantHandle.cancel());
                assertFalse(parkedGrantHandle.isCancelled());
            }
        }

        // 6. Already-cancelled task at entry: cancelled.
        CancellableTask preCancelled = cancellableTask(265);
        TaskCancelHelper.cancel(preCancelled, "already cancelled");
        PlainActionFuture<QueryScheduler.QueryPart> preCancelFuture = new PlainActionFuture<>();
        Scheduler.Cancellable preCancelHandle = asyncScheduler.admitAsync(
            queryId("q-pre-cancel"),
            preCancelled,
            limit / 2,
            TimeValue.timeValueSeconds(30),
            preCancelFuture
        );
        assertTrue(preCancelHandle.isCancelled());
        assertFalse(preCancelHandle.cancel());
        expectThrows(TaskCancelledException.class, preCancelFuture::actionGet);

        assertThat(asyncScheduler.waitingCount(), equalTo(0));
        assertThat(asyncScheduler.ticketedQueriesCount(), equalTo(0));
    }

    private static long setMemoryLimitApprox(QueryScheduler scheduler, long targetBytes) {
        long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        double percent = targetBytes * 100.0d / heapMax;
        scheduler.setMaxQueryMemoryPercent(percent);
        return scheduler.maxQueryMemory();
    }

    private static CancellableTask cancellableTask(long id) {
        return new CancellableTask(id, "transport", "indices:data/read/esql/compute", "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static final class FakeTimeoutScheduler implements QueryScheduler.TimeoutScheduler {
        final List<FakeHandle> handles = new ArrayList<>();

        @Override
        public Scheduler.Cancellable schedule(Runnable command, TimeValue delay) {
            FakeHandle handle = new FakeHandle(command);
            handles.add(handle);
            return handle;
        }

        void fireNext() {
            for (FakeHandle handle : handles) {
                if (handle.cancelled == false && handle.fired == false) {
                    handle.fired = true;
                    handle.command.run();
                    return;
                }
            }
            fail("no active timeout handle to fire");
        }

        int activeCount() {
            int count = 0;
            for (FakeHandle handle : handles) {
                if (handle.cancelled == false && handle.fired == false) {
                    count++;
                }
            }
            return count;
        }

        private static final class FakeHandle implements Scheduler.Cancellable {
            final Runnable command;
            volatile boolean cancelled;
            boolean fired;

            FakeHandle(Runnable command) {
                this.command = command;
            }

            @Override
            public boolean cancel() {
                if (cancelled) {
                    return false;
                }
                cancelled = true;
                return true;
            }

            @Override
            public boolean isCancelled() {
                return cancelled;
            }
        }
    }

    private static Task task(long id) {
        return new Task(id, "transport", "action", "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static TaskId queryId(String node) {
        return new TaskId(node, 1);
    }
}
