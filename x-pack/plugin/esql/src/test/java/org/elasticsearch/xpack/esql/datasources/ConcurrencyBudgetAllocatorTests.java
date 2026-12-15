/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.instanceOf;

public class ConcurrencyBudgetAllocatorTests extends ESTestCase {

    public void testSingleQueryGetsFullBudget() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget budget = allocator.register();
        assertEquals(50, budget.maxPermits());
        assertEquals(1, allocator.activeQueryCount());
        budget.close();
    }

    public void testTwoQueriesGetHalf() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget b1 = allocator.register();
        QueryConcurrencyBudget b2 = allocator.register();

        assertEquals(2, allocator.activeQueryCount());
        assertEquals(25, b1.maxPermits());
        assertEquals(25, b2.maxPermits());

        b1.close();
        b2.close();
    }

    public void testFiveQueriesGetTenEach() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget[] budgets = new QueryConcurrencyBudget[5];
        for (int i = 0; i < 5; i++) {
            budgets[i] = allocator.register();
        }
        assertEquals(5, allocator.activeQueryCount());
        for (QueryConcurrencyBudget b : budgets) {
            assertEquals(10, b.maxPermits());
        }
        for (QueryConcurrencyBudget b : budgets) {
            b.close();
        }
    }

    public void testMinPermitsFloor() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(10);
        QueryConcurrencyBudget[] budgets = new QueryConcurrencyBudget[50];
        for (int i = 0; i < 50; i++) {
            budgets[i] = allocator.register();
        }
        assertEquals(50, allocator.activeQueryCount());
        for (QueryConcurrencyBudget b : budgets) {
            assertEquals(ConcurrencyBudgetAllocator.MIN_PERMITS_PER_QUERY, b.maxPermits());
        }
        for (QueryConcurrencyBudget b : budgets) {
            b.close();
        }
    }

    public void testRebalanceOnDeregister() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget b1 = allocator.register();
        QueryConcurrencyBudget b2 = allocator.register();
        assertEquals(25, b1.maxPermits());
        assertEquals(25, b2.maxPermits());

        b1.close();
        assertEquals(1, allocator.activeQueryCount());
        assertEquals(50, b2.maxPermits());

        b2.close();
    }

    public void testDisabledWithZeroBudget() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(0);
        QueryConcurrencyBudget budget = allocator.register();
        assertSame(QueryConcurrencyBudget.UNLIMITED, budget);
        assertFalse(budget.isEnabled());
        assertEquals(0, allocator.activeQueryCount());
    }

    public void testRegisterDeregisterCycle() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);

        QueryConcurrencyBudget b1 = allocator.register();
        assertEquals(50, b1.maxPermits());
        assertEquals(1, allocator.activeQueryCount());

        QueryConcurrencyBudget b2 = allocator.register();
        assertEquals(25, b1.maxPermits());
        assertEquals(25, b2.maxPermits());

        QueryConcurrencyBudget b3 = allocator.register();
        assertEquals(16, b1.maxPermits());
        assertEquals(16, b2.maxPermits());
        assertEquals(16, b3.maxPermits());

        b2.close();
        assertEquals(25, b1.maxPermits());
        assertEquals(25, b3.maxPermits());

        b1.close();
        assertEquals(50, b3.maxPermits());

        b3.close();
        assertEquals(0, allocator.activeQueryCount());
    }

    public void testDoubleDeregister() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget budget = allocator.register();
        assertEquals(1, allocator.activeQueryCount());

        budget.close();
        assertEquals(0, allocator.activeQueryCount());

        // Double close should be safe
        budget.close();
        assertEquals(0, allocator.activeQueryCount());
    }

    public void testTotalBudget() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(42);
        assertEquals(42, allocator.totalBudget());
    }

    public void testSchemeScopedGateName() {
        ConcurrencyBudgetAllocator unnamed = new ConcurrencyBudgetAllocator(10);
        assertEquals("budget", unnamed.name());
        ConcurrencyBudgetAllocator s3 = new ConcurrencyBudgetAllocator(10, 50L, null, "s3");
        assertEquals("budget/s3", s3.name());
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.ConcurrencyBudgetAllocator:DEBUG",
        reason = "register/deregister DEBUG names the query id"
    )
    public void testRegisterLogsDistinctQueryIdsThenDeregisters() {
        TaskId first = new TaskId("coord", 11);
        TaskId second = new TaskId("coord", 22);
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(50);
        QueryConcurrencyBudget b1;
        QueryConcurrencyBudget b2;
        try (MockLog mockLog = MockLog.capture(ConcurrencyBudgetAllocator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "register first",
                    ConcurrencyBudgetAllocator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*Registered query budget [coord:11]*"
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "register second",
                    ConcurrencyBudgetAllocator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*Registered query budget [coord:22]*"
                )
            );
            b1 = allocator.register(first);
            b2 = allocator.register(second);
            mockLog.assertAllExpectationsMatched();
        }
        assertEquals(first, b1.queryId());
        assertEquals(second, b2.queryId());
        assertEquals(2, allocator.activeQueryCount());

        try (MockLog mockLog = MockLog.capture(ConcurrencyBudgetAllocator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "deregister first",
                    ConcurrencyBudgetAllocator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*Deregistered query budget [coord:11]*"
                )
            );
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "deregister second",
                    ConcurrencyBudgetAllocator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*Deregistered query budget [coord:22]*"
                )
            );
            b1.close();
            b2.close();
            mockLog.assertAllExpectationsMatched();
        }
        assertEquals(0, allocator.activeQueryCount());
    }

    public void testBudgetWaiterLabelIncludesQueryId() throws Exception {
        List<String> waiters = new ArrayList<>();
        AdmissionTracker tracker = new AdmissionTracker() {
            @Override
            public Wait waitStarted(String gate, String waiter) {
                waiters.add(waiter);
                return NOOP_WAIT;
            }
        };
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(2, 50L, tracker, "s3");
        QueryConcurrencyBudget budget = allocator.register(new TaskId("coord", 7));
        budget.acquire();
        budget.acquire();
        expectThrows(TimeoutException.class, budget::acquire);
        assertEquals(1, waiters.size());
        assertEquals("coord:7/" + Thread.currentThread().getName(), waiters.get(0));
        budget.release();
        budget.release();
        budget.close();
        assertEquals(0, allocator.activeQueryCount());
    }

    public void testBindStampsQueryIdOnLease() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(10);
        QueryConcurrencyBudget budget = allocator.register(new TaskId("coord", 9));
        RowGroupIo lease = new RowGroupIo();
        budget.bind(lease);
        assertEquals(new TaskId("coord", 9), lease.queryId());
        budget.bind(lease);
        assertEquals(new TaskId("coord", 9), lease.queryId());
        budget.close();
    }

    public void testWaiterLabelOmitsUnsetAndCapsLength() {
        assertEquals("lease#1", QueryConcurrencyBudget.waiterLabel(null, "lease#1"));
        assertEquals("lease#1", QueryConcurrencyBudget.waiterLabel(TaskId.EMPTY_TASK_ID, "lease#1"));
        String id = QueryConcurrencyBudget.waiterLabel(new TaskId("coord", 3), "lease#1");
        assertEquals("coord:3/lease#1", id);
        TaskId longId = new TaskId("n".repeat(60), 1L);
        String capped = QueryConcurrencyBudget.waiterLabel(longId, "lease#1");
        assertEquals(QueryConcurrencyBudget.QUERY_ID_LABEL_MAX + "/lease#1".length(), capped.length());
        assertTrue(capped.contains(":1/lease#1"));
        assertFalse(capped.contains(longId.toString()));
    }

    public void testCloseIsolatesLeaseCancelFailureAndDeregisters() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(8);
        QueryConcurrencyBudget b1 = allocator.register();
        QueryConcurrencyBudget b2 = allocator.register();
        assertEquals(4, b1.maxPermits());
        assertEquals(4, b2.maxPermits());

        RowGroupIo l1 = new RowGroupIo();
        RowGroupIo l2 = new RowGroupIo();
        b1.bind(l1);
        b1.bind(l2);
        l1.setWake(new Object(), () -> { throw new IllegalStateException("wake failed"); });

        IllegalStateException thrown = expectThrows(IllegalStateException.class, b1::close);
        assertEquals("wake failed", thrown.getMessage());
        assertTrue(l1.isCancelled());
        assertTrue(l2.isCancelled());
        assertEquals(1, allocator.activeQueryCount());
        assertEquals(8, b2.maxPermits());
        b2.close();
    }

    public void testCloseIsolatesDuplicateWakeExceptionAndCancelsRemainingLeases() {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(8);
        QueryConcurrencyBudget b1 = allocator.register();
        QueryConcurrencyBudget b2 = allocator.register();

        RowGroupIo l1 = new RowGroupIo();
        RowGroupIo l2 = new RowGroupIo();
        RowGroupIo l3 = new RowGroupIo();
        b1.bind(l1);
        b1.bind(l2);
        b1.bind(l3);

        IllegalStateException shared = new IllegalStateException("shared wake failure");
        l1.setWake(new Object(), () -> { throw shared; });
        l2.setWake(new Object(), () -> { throw shared; });

        IllegalStateException thrown = expectThrows(IllegalStateException.class, b1::close);
        assertSame(shared, thrown);
        assertTrue(l1.isCancelled());
        assertTrue(l2.isCancelled());
        assertTrue(l3.isCancelled());
        assertEquals(1, allocator.activeQueryCount());
        assertEquals(8, b2.maxPermits());
        b2.close();
    }

    /** Multi-source queries share the fair per-query async cap rather than multiplying by source count. */
    public void testMultiSourceQueryAsyncCapLoweredToPerQueryShare() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget[] q1Budgets = new QueryConcurrencyBudget[6];
        for (int i = 0; i < 6; i++) {
            q1Budgets[i] = allocator.register(q1);
        }
        QueryConcurrencyBudget q2Budget = allocator.register(q2);
        // S=7, Q=2 => p_src=2, p_query=6, Q1 cap=min(12, 6)=6, Q2 cap=min(2, 6)=2.
        GatedStorageObject gatedQ1 = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedQ2 = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject[] q1Objs = new StorageObject[6];
        for (int i = 0; i < 6; i++) {
            q1Objs[i] = new QueryBudgetedStorageObject(gatedQ1, q1Budgets[i]);
        }
        StorageObject q2Obj = new QueryBudgetedStorageObject(gatedQ2, q2Budget);

        try {
            List<PlainActionFuture<DirectReadBuffer>> q1Held = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                for (int j = 0; j < 2; j++) {
                    q1Held.add(startAsyncFuture(q1Objs[i]));
                }
            }
            assertBusy(() -> assertEquals(6, gatedQ1.heldAsync.size()));

            // 7th async acquire on a cold sibling of Q1 must queue at per-query cap.
            PlainActionFuture<DirectReadBuffer> coldSeventh = startAsyncFuture(q1Objs[5]);
            assertEquals("7th async on Q1 cold sibling must not enter storage", 6, gatedQ1.heldAsync.size());
            assertFalse("7th async on Q1 cold sibling must queue at per-query cap 6", coldSeventh.isDone());

            // Q2 still acquires 2 async permits immediately; 3rd queues (no expansion above p_src=2).
            PlainActionFuture<DirectReadBuffer> q2First = startAsyncFuture(q2Obj);
            PlainActionFuture<DirectReadBuffer> q2Second = startAsyncFuture(q2Obj);
            assertBusy(() -> assertEquals(2, gatedQ2.heldAsync.size()));
            PlainActionFuture<DirectReadBuffer> q2Third = startAsyncFuture(q2Obj);
            assertEquals("Q2 3rd async must not enter storage", 2, gatedQ2.heldAsync.size());
            assertFalse("Q2 3rd async must queue at p_src=2", q2Third.isDone());

            // Release 1 on Q1 -> cold sibling granted.
            gatedQ1.completeOneHeldAsync();
            assertBusy(() -> assertEquals(6, gatedQ1.heldAsync.size()));
            q1Held.get(0).get(5, TimeUnit.SECONDS).close();

            gatedQ1.holdAsync.set(false);
            gatedQ1.completeAllHeldAsync();
            coldSeventh.get(5, TimeUnit.SECONDS).close();
            for (int i = 1; i < q1Held.size(); i++) {
                q1Held.get(i).get(5, TimeUnit.SECONDS).close();
            }

            gatedQ2.holdAsync.set(false);
            gatedQ2.completeAllHeldAsync();
            q2First.get(5, TimeUnit.SECONDS).close();
            q2Second.get(5, TimeUnit.SECONDS).close();
            q2Third.get(5, TimeUnit.SECONDS).close();
        } finally {
            gatedQ1.holdAsync.set(false);
            gatedQ1.completeAllHeldAsync();
            gatedQ2.holdAsync.set(false);
            gatedQ2.completeAllHeldAsync();
            for (QueryConcurrencyBudget b : q1Budgets) {
                b.close();
            }
            q2Budget.close();
        }
    }

    /** Closing one sibling fails only its own parked cap waiter while keeping healthy siblings queued. */
    public void testSiblingCloseWakesClosingHandleCapWaiterWithoutAffectingSibling() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget a = allocator.register(q1);
        QueryConcurrencyBudget b = allocator.register(q1);
        QueryConcurrencyBudget d = allocator.register(q1);
        QueryConcurrencyBudget e = allocator.register(q1);
        QueryConcurrencyBudget f = allocator.register(q1);
        QueryConcurrencyBudget c = allocator.register(q2);
        // S=6, Q=2 => p_src=2, p_query=6, Q1 async cap = min(10, 6) = 6.

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objA = new QueryBudgetedStorageObject(gated, a);
        StorageObject objB = new QueryBudgetedStorageObject(gated, b);
        StorageObject objD = new QueryBudgetedStorageObject(gated, d);
        StorageObject objE = new QueryBudgetedStorageObject(gated, e);
        StorageObject objF = new QueryBudgetedStorageObject(gated, f);

        try {
            List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                held.add(startAsyncFuture(objA));
                held.add(startAsyncFuture(objB));
                held.add(startAsyncFuture(objD));
            }
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));

            // E and F park in their own QueryConcurrencyBudget.waiters holding 0 source permits.
            PlainActionFuture<DirectReadBuffer> eWaiter = startAsyncFuture(objE);
            PlainActionFuture<DirectReadBuffer> fWaiter = startAsyncFuture(objF);
            assertFalse("E waiter must park at per-query async cap", eWaiter.isDone());
            assertFalse("F waiter must park at per-query async cap", fWaiter.isDone());
            assertEquals(0, e.inFlight());
            assertEquals(0, f.inFlight());
            assertEquals(1, e.waiterCount());
            assertEquals(1, f.waiterCount());

            // Closing E fails E's parked waiter promptly with TimeoutException; F stays queued.
            e.close();
            ExecutionException ex = expectThrows(ExecutionException.class, () -> eWaiter.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(TimeoutException.class));
            assertEquals(0, e.inFlight());
            assertEquals(0, e.waiterCount());
            assertFalse("sibling F waiter must remain queued", fWaiter.isDone());

            // Releasing 1 on A unblocks F.
            gated.completeOneHeldAsync();
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            fWaiter.get(5, TimeUnit.SECONDS).close();
            for (PlainActionFuture<DirectReadBuffer> h : held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            a.close();
            b.close();
            d.close();
            e.close();
            f.close();
            c.close();
        }
    }

    /** Rebalances the per-query async cap dynamically as sibling sources and other queries register or close. */
    public void testMultiSourceAsyncCapRebalancesOnSiblingRegisterAndDeregister() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget q1A = allocator.register(q1);
        QueryConcurrencyBudget q2C = allocator.register(q2);

        GatedStorageObject gatedQ1 = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedQ2 = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objQ1A = new QueryBudgetedStorageObject(gatedQ1, q1A);
        StorageObject objQ2C = new QueryBudgetedStorageObject(gatedQ2, q2C);

        List<QueryConcurrencyBudget> extraQ1 = new ArrayList<>();
        try {
            // S=2, Q=2 => p_src=6, p_query=6, Q1 cap=6.
            List<PlainActionFuture<DirectReadBuffer>> q1Held = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                q1Held.add(startAsyncFuture(objQ1A));
            }
            assertBusy(() -> assertEquals(6, gatedQ1.heldAsync.size()));
            assertEquals(6, allocator.holders());

            PlainActionFuture<DirectReadBuffer> q1Seventh = startAsyncFuture(objQ1A);
            assertFalse(q1Seventh.isDone());

            // Register Q1(B, D, E, F) => S=6, Q=2 => p_src=2, p_query=6, Q1 async cap=min(10, 6)=6.
            for (int i = 0; i < 4; i++) {
                extraQ1.add(allocator.register(q1));
            }
            StorageObject objQ1B = new QueryBudgetedStorageObject(gatedQ1, extraQ1.get(0));
            PlainActionFuture<DirectReadBuffer> q1BWaiter = startAsyncFuture(objQ1B);
            assertEquals("7th Q1 async on sibling B must not enter storage", 6, gatedQ1.heldAsync.size());
            assertFalse("7th Q1 async on sibling B must queue at async cap 6", q1BWaiter.isDone());

            // Q2(C) holds 2 and 3rd queues.
            List<PlainActionFuture<DirectReadBuffer>> q2Held = new ArrayList<>();
            q2Held.add(startAsyncFuture(objQ2C));
            q2Held.add(startAsyncFuture(objQ2C));
            assertBusy(() -> assertEquals(2, gatedQ2.heldAsync.size()));
            PlainActionFuture<DirectReadBuffer> q2Third = startAsyncFuture(objQ2C);
            assertFalse(q2Third.isDone());
            // 6 on Q1(A) + 0 on parked Q1(B) + 2 on Q2(C) = 8.
            assertEquals(8, allocator.holders());
            assertEquals(0, extraQ1.get(0).inFlight());

            // Close Q1(B, D, E, F) -> Q1(B)'s parked waiter fails with TimeoutException and Q2(C) rebalances back to 6.
            for (QueryConcurrencyBudget b : extraQ1) {
                b.close();
            }
            extraQ1.clear();
            ExecutionException cancelledB = expectThrows(ExecutionException.class, () -> q1BWaiter.get(5, TimeUnit.SECONDS));
            assertThat(cancelledB.getCause(), instanceOf(TimeoutException.class));

            assertBusy(() -> assertEquals(3, gatedQ2.heldAsync.size()));
            for (int i = 0; i < 3; i++) {
                q2Held.add(startAsyncFuture(objQ2C));
            }
            assertBusy(() -> assertEquals(6, gatedQ2.heldAsync.size()));
            assertEquals(12, allocator.holders());

            // Release all held async reads.
            gatedQ1.holdAsync.set(false);
            gatedQ1.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : q1Held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
            q1Seventh.get(5, TimeUnit.SECONDS).close();

            gatedQ2.holdAsync.set(false);
            gatedQ2.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : q2Held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
            q2Third.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, allocator.holders());

            // Flat-p_src cap-raise phase: S=7 -> 6 keeps p_src=2 while Q1 cap rises 3 -> 4.
            q1A.close();
            q2C.close();
            gatedQ1.holdAsync.set(true);
            QueryConcurrencyBudget fA = allocator.register(q1);
            QueryConcurrencyBudget fB = allocator.register(q1);
            QueryConcurrencyBudget fC = allocator.register(q1);
            QueryConcurrencyBudget fD = allocator.register(q1);
            QueryConcurrencyBudget fE = allocator.register(q2);
            QueryConcurrencyBudget fF = allocator.register(new TaskId("coord", 3));
            QueryConcurrencyBudget fG = allocator.register(new TaskId("coord", 4));
            try {
                // S=7, Q=4 => p_src=2, p_query=3, Q1 cap=3.
                assertEquals(2, fD.maxPermits());
                StorageObject objFA = new QueryBudgetedStorageObject(gatedQ1, fA);
                StorageObject objFB = new QueryBudgetedStorageObject(gatedQ1, fB);
                StorageObject objFD = new QueryBudgetedStorageObject(gatedQ1, fD);
                List<PlainActionFuture<DirectReadBuffer>> flatHeld = new ArrayList<>();
                flatHeld.add(startAsyncFuture(objFA));
                flatHeld.add(startAsyncFuture(objFA));
                flatHeld.add(startAsyncFuture(objFB));
                assertBusy(() -> assertEquals(3, gatedQ1.heldAsync.size()));

                PlainActionFuture<DirectReadBuffer> parkedD = startAsyncFuture(objFD);
                assertEquals(0, fD.inFlight());
                assertEquals(1, fD.waiterCount());
                assertFalse(parkedD.isDone());

                // Close Q4(G): S=6 => p_src stays 2, Q=3 => p_query=4, Q1 cap rises 3 -> 4.
                fG.close();
                assertEquals(2, fD.maxPermits());
                assertBusy(() -> assertEquals(4, gatedQ1.heldAsync.size()));

                gatedQ1.holdAsync.set(false);
                gatedQ1.completeAllHeldAsync();
                for (PlainActionFuture<DirectReadBuffer> h : flatHeld) {
                    h.get(5, TimeUnit.SECONDS).close();
                }
                parkedD.get(5, TimeUnit.SECONDS).close();
                assertEquals(0, allocator.holders());
            } finally {
                fA.close();
                fB.close();
                fC.close();
                fD.close();
                fE.close();
                fF.close();
                fG.close();
            }
        } finally {
            gatedQ1.holdAsync.set(false);
            gatedQ1.completeAllHeldAsync();
            gatedQ2.holdAsync.set(false);
            gatedQ2.completeAllHeldAsync();
            for (QueryConcurrencyBudget b : extraQ1) {
                b.close();
            }
            q1A.close();
            q2C.close();
        }
    }

    /** Synchronous streams and async reads within one query share budgets without starving sync streams on the limiter. */
    public void testMixedFormatSingleQueryDoesNotStarveSyncStreamOnLimiter() throws Exception {
        int totalSlots = 12;
        long timeoutMs = 150L;
        ConcurrencyLimiter limiter = new ConcurrencyLimiter(
            "s3",
            new ExternalSourceSettings.BlobStoreConcurrency(totalSlots, false),
            timeoutMs
        );
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(totalSlots, timeoutMs);

        TaskId q1 = new TaskId("coord", 1);
        QueryConcurrencyBudget budgetP = allocator.register(q1);
        QueryConcurrencyBudget budgetX = allocator.register(q1);
        assertEquals(6, budgetP.maxPermits());
        assertEquals(6, budgetX.maxPermits());

        CountDownLatch sixStarted = new CountDownLatch(6);
        GatedStorageObject gatedP = new GatedStorageObject(true, sixStarted, new CountDownLatch(1));
        StorageObject rawX = new ByteArrayStorageObject(StoragePath.of("s3://bucket/data.csv"), gatedP.payload, 0, gatedP.payload.length);

        StorageObject objP = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gatedP, limiter), budgetP);
        StorageObject objX = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(rawX, limiter), budgetX);

        List<InputStream> streams = new ArrayList<>();
        List<PlainActionFuture<DirectReadBuffer>> asyncReads = new ArrayList<>();
        try {
            for (int i = 0; i < 6; i++) {
                streams.add(objX.newStream());
            }
            for (int i = 0; i < 12; i++) {
                asyncReads.add(startAsyncFuture(objP));
            }
            assertTrue("expected 6 P GETs in delegate", sixStarted.await(5, TimeUnit.SECONDS));
            assertEquals(6, gatedP.heldAsync.size());
            assertEquals(6, budgetP.waiterCount());
            assertEquals("0 async tickets may queue in ConcurrencyLimiter", 0, limiter.asyncWaiterCount());

            // Release 1 P GET and close 1 X stream, then open a new X stream with 150ms timeout.
            gatedP.completeOneHeldAsync();
            asyncReads.get(0).get(5, TimeUnit.SECONDS).close();
            streams.remove(0).close();

            try (InputStream reopened = objX.newStream()) {
                assertNotNull(reopened);
                assertEquals(0, limiter.asyncWaiterCount());
            }

            gatedP.holdAsync.set(false);
            gatedP.completeAllHeldAsync();
            for (int i = 1; i < asyncReads.size(); i++) {
                asyncReads.get(i).get(5, TimeUnit.SECONDS).close();
            }
        } finally {
            gatedP.holdAsync.set(false);
            gatedP.completeAllHeldAsync();
            for (InputStream s : streams) {
                s.close();
            }
            budgetP.close();
            budgetX.close();
        }
    }

    /** Sync GETs on one source cannot exceed the per-source share even when node limiter slots remain idle. */
    public void testTiebreakerGetOnlySyncAcquireWithIdleNodeSlots() throws Exception {
        int totalSlots = 9;
        long timeoutMs = 5_000L;
        CountDownLatch extraParked = new CountDownLatch(1);
        CountDownLatch extraGranted = new CountDownLatch(1);
        AdmissionTracker tracker = new AdmissionTracker() {
            @Override
            public Wait waitStarted(String gate, String waiter) {
                extraParked.countDown();
                return new Wait() {
                    @Override
                    public void granted() {
                        extraGranted.countDown();
                    }

                    @Override
                    public void finished() {}
                };
            }
        };
        ConcurrencyLimiter limiter = new ConcurrencyLimiter(
            "s3",
            new ExternalSourceSettings.BlobStoreConcurrency(totalSlots, false),
            timeoutMs
        );
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(totalSlots, timeoutMs, tracker, "s3");

        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q2);

        RowGroupIo leaseA = new RowGroupIo();
        RowGroupIo leaseB = new RowGroupIo();
        budgetA.bind(leaseA);
        budgetB.bind(leaseB);

        CountDownLatch heldStarted = new CountDownLatch(4);
        CountDownLatch releaseHeld = new CountDownLatch(1);
        CountDownLatch releaseOneB = new CountDownLatch(1);
        GatedStorageObject gatedHeld = new GatedStorageObject(true, heldStarted, releaseHeld);
        GatedStorageObject gatedOneB = new GatedStorageObject(true, heldStarted, releaseOneB);
        GatedStorageObject fastB = new GatedStorageObject(false, null, new CountDownLatch(1));

        StorageObject objA = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gatedHeld, limiter), budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gatedHeld, limiter), budgetB);
        StorageObject objBOne = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gatedOneB, limiter), budgetB);
        StorageObject objBFast = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(fastB, limiter), budgetB);

        List<Thread> holders = new ArrayList<>(4);
        AtomicReference<Throwable> holderFailure = new AtomicReference<>();
        for (int i = 0; i < 4; i++) {
            final RowGroupIo lease = i == 0 ? leaseA : leaseB;
            final StorageObject obj = switch (i) {
                case 0 -> objA;
                case 1 -> objBOne;
                default -> objB;
            };
            Thread t = new Thread(() -> {
                try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
                    assertEquals(4, obj.readBytes(0, ByteBuffer.allocate(4)));
                } catch (Throwable err) {
                    holderFailure.compareAndSet(null, err);
                }
            }, "held-get-" + i);
            t.start();
            holders.add(t);
        }

        CountDownLatch extraDone = new CountDownLatch(1);
        AtomicInteger extraBytesRead = new AtomicInteger();
        AtomicReference<Throwable> extraFailure = new AtomicReference<>();
        Thread extraThread = null;
        try {
            assertTrue("expected 4 held GETs inside delegate", heldStarted.await(5, TimeUnit.SECONDS));
            assertEquals(3, budgetB.maxPermits());
            assertEquals(3, budgetB.inFlight());
            assertEquals(4, limiter.holders());
            assertEquals(5, limiter.availablePermits());

            extraThread = new Thread(() -> {
                try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(leaseB, true)) {
                    extraBytesRead.set(objBFast.readBytes(0, ByteBuffer.allocate(4)));
                } catch (Throwable err) {
                    extraFailure.compareAndSet(null, err);
                } finally {
                    extraDone.countDown();
                }
            }, "extra-b-get");
            extraThread.start();

            assertTrue("4th sync GET on B must wait at per-source share", extraParked.await(5, TimeUnit.SECONDS));
            assertEquals(1, budgetB.waiterCount());
            assertEquals(1, extraDone.getCount());
            assertEquals(5, limiter.availablePermits());

            releaseOneB.countDown();
            assertTrue("4th sync GET on B must be granted after one held read releases", extraGranted.await(5, TimeUnit.SECONDS));
            assertTrue("4th sync GET on B must complete after one held read releases", extraDone.await(5, TimeUnit.SECONDS));
            extraThread.join(5_000);
            assertFalse("extra thread still alive", extraThread.isAlive());
            assertEquals(0, budgetB.waiterCount());
            assertEquals(2, budgetB.inFlight());
            assertEquals(3, limiter.holders());
        } finally {
            releaseOneB.countDown();
            releaseHeld.countDown();
            if (extraThread != null) {
                extraThread.join(5_000);
                assertFalse("extra thread still alive", extraThread.isAlive());
            }
            for (Thread t : holders) {
                t.join(5_000);
                assertFalse("holder thread still alive", t.isAlive());
            }
            budgetA.close();
            budgetB.close();
            budgetC.close();
        }
        assertNull("holder thread failed", holderFailure.get());
        assertNull("extra thread failed", extraFailure.get());
        assertEquals(4, extraBytesRead.get());
    }

    /** Mixed sync and async readers in one query do not starve synchronous streams on the shared node limiter. */
    public void testMixedAsyncAndSyncWorkloadDoesNotStarveSyncStreamOnLimiter() throws Exception {
        int totalSlots = 12;
        long timeoutMs = 150L;
        ConcurrencyLimiter limiter = new ConcurrencyLimiter(
            "s3",
            new ExternalSourceSettings.BlobStoreConcurrency(totalSlots, false),
            timeoutMs
        );
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(totalSlots, timeoutMs);

        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget budgetP = allocator.register(q1);
        QueryConcurrencyBudget budgetX = allocator.register(q2);
        QueryConcurrencyBudget budgetY = allocator.register(q2);
        QueryConcurrencyBudget budgetZ = allocator.register(q2);

        assertEquals(3, budgetP.maxPermits());
        assertEquals(3, budgetZ.maxPermits());

        CountDownLatch threeAsyncStarted = new CountDownLatch(3);
        GatedStorageObject gatedP = new GatedStorageObject(true, threeAsyncStarted, new CountDownLatch(1));
        StorageObject raw = new ByteArrayStorageObject(
            StoragePath.of("s3://bucket/part.parquet"),
            gatedP.payload,
            0,
            gatedP.payload.length
        );

        StorageObject objP = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gatedP, limiter), budgetP);
        StorageObject objX = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(raw, limiter), budgetX);
        StorageObject objY = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(raw, limiter), budgetY);
        StorageObject objZ = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(raw, limiter), budgetZ);

        List<InputStream> openStreams = new ArrayList<>();
        List<PlainActionFuture<DirectReadBuffer>> pReads = new ArrayList<>();
        try {
            // 7 sync streams (3 on X, 3 on Y, 1 on Z) + 3 async GETs on P = 10 limiter slots (2 idle).
            for (int i = 0; i < 3; i++) {
                openStreams.add(objX.newStream());
                openStreams.add(objY.newStream());
            }
            openStreams.add(objZ.newStream());

            for (int i = 0; i < 6; i++) {
                pReads.add(startAsyncFuture(objP));
            }
            assertTrue(threeAsyncStarted.await(5, TimeUnit.SECONDS));
            assertEquals(3, gatedP.heldAsync.size());
            assertEquals(3, budgetP.waiterCount());
            assertEquals(0, limiter.asyncWaiterCount());
            assertEquals(2, limiter.availablePermits());

            // Z's 2nd and 3rd streams open immediately without starving.
            openStreams.add(objZ.newStream());
            openStreams.add(objZ.newStream());
            assertEquals(0, limiter.availablePermits());
            assertEquals(0, limiter.asyncWaiterCount());

            gatedP.holdAsync.set(false);
            gatedP.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> f : pReads) {
                f.get(5, TimeUnit.SECONDS).close();
            }
        } finally {
            gatedP.holdAsync.set(false);
            gatedP.completeAllHeldAsync();
            for (InputStream s : openStreams) {
                s.close();
            }
            budgetP.close();
            budgetX.close();
            budgetY.close();
            budgetZ.close();
        }
    }

    /** Null and empty TaskIds count as independent queries in fair-share without sharing an async group. */
    public void testUnsetAndEmptyTaskIdKeepCombinedPerSourcePool() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        QueryConcurrencyBudget nullId = allocator.register(null);
        QueryConcurrencyBudget emptyId = allocator.register(TaskId.EMPTY_TASK_ID);
        TaskId q3 = new TaskId("coord", 3);
        QueryConcurrencyBudget q3A = allocator.register(q3);
        QueryConcurrencyBudget q3B = allocator.register(q3);

        // S=4, Q=3 (null + empty + q3) => p_src=3, p_query=4 => q3 async cap = min(6, 4) = 4.
        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objNull = new QueryBudgetedStorageObject(gated, nullId);
        StorageObject objEmpty = new QueryBudgetedStorageObject(gated, emptyId);
        StorageObject objQ3A = new QueryBudgetedStorageObject(gated, q3A);
        StorageObject objQ3B = new QueryBudgetedStorageObject(gated, q3B);

        try {
            assertNull(nullId.asyncGroup());
            assertNull(emptyId.asyncGroup());
            assertNotNull(q3A.asyncGroup());
            assertSame(q3A.asyncGroup(), q3B.asyncGroup());

            // Unset handles keep a single combined pool (2 sync + 1 async = 3, 4th queues).
            try (InputStream s1 = objNull.newStream(); InputStream s2 = objNull.newStream()) {
                PlainActionFuture<DirectReadBuffer> a1 = startAsyncFuture(objNull);
                assertBusy(() -> assertEquals(1, gated.heldAsync.size()));
                PlainActionFuture<DirectReadBuffer> a2 = startAsyncFuture(objNull);
                assertFalse("unset handle must share combined pool", a2.isDone());

                // Empty TaskId is independent of null TaskId and also uses combined pool.
                try (InputStream e1 = objEmpty.newStream(); InputStream e2 = objEmpty.newStream()) {
                    PlainActionFuture<DirectReadBuffer> ea1 = startAsyncFuture(objEmpty);
                    assertBusy(() -> assertEquals(2, gated.heldAsync.size()));
                    PlainActionFuture<DirectReadBuffer> ea2 = startAsyncFuture(objEmpty);
                    assertFalse(ea2.isDone());

                    // Unset handles count toward Q=3 so q3 gets perQuery=4 (not 12/1=12 -> 6).
                    List<PlainActionFuture<DirectReadBuffer>> q3Held = new ArrayList<>();
                    q3Held.add(startAsyncFuture(objQ3A));
                    q3Held.add(startAsyncFuture(objQ3A));
                    q3Held.add(startAsyncFuture(objQ3B));
                    q3Held.add(startAsyncFuture(objQ3B));
                    assertBusy(() -> assertEquals(6, gated.heldAsync.size()));
                    PlainActionFuture<DirectReadBuffer> q3Fifth = startAsyncFuture(objQ3B);
                    assertEquals("5th Q3 async must queue at perQuery=4", 6, gated.heldAsync.size());
                    assertFalse("unset handles must count in Q so q3 async cap is 4", q3Fifth.isDone());

                    gated.holdAsync.set(false);
                    gated.completeAllHeldAsync();
                    a1.get(5, TimeUnit.SECONDS).close();
                    a2.get(5, TimeUnit.SECONDS).close();
                    ea1.get(5, TimeUnit.SECONDS).close();
                    ea2.get(5, TimeUnit.SECONDS).close();
                    for (PlainActionFuture<DirectReadBuffer> f : q3Held) {
                        f.get(5, TimeUnit.SECONDS).close();
                    }
                    q3Fifth.get(5, TimeUnit.SECONDS).close();
                }
            }
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            nullId.close();
            emptyId.close();
            q3A.close();
            q3B.close();
        }
    }

    /** Rebalance drains async grant callbacks off rebalanceLock so callbacks can register new budgets. */
    public void testRebalanceDeliversAsyncCompletionsOffLock() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        TaskId q3 = new TaskId("coord", 3);
        QueryConcurrencyBudget q1A = allocator.register(q1);
        QueryConcurrencyBudget q1B = allocator.register(q1);
        QueryConcurrencyBudget q2C = allocator.register(q2);
        // S=3, Q=2 => p_src=4, p_query=6, Q1 async cap = min(8, 6) = 6.

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objA = new QueryBudgetedStorageObject(gated, q1A);
        StorageObject objB = new QueryBudgetedStorageObject(gated, q1B);
        try {
            List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                held.add(startAsyncFuture(objA));
                held.add(startAsyncFuture(objB));
            }
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));

            CountDownLatch callbackEntered = new CountDownLatch(1);
            CountDownLatch q3Registered = new CountDownLatch(1);
            AtomicReference<Throwable> registerError = new AtomicReference<>();
            AtomicReference<QueryConcurrencyBudget> q3Budget = new AtomicReference<>();
            objB.startReadBytesAsync(
                0,
                4,
                len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                Runnable::run,
                new ActionListener<>() {
                    @Override
                    public void onResponse(DirectReadBuffer buf) {
                        callbackEntered.countDown();
                        Thread t = new Thread(() -> {
                            try {
                                q3Budget.set(allocator.register(q3));
                            } catch (Throwable err) {
                                registerError.set(err);
                            } finally {
                                q3Registered.countDown();
                            }
                        }, "rebalance-offlock-register");
                        t.start();
                        try {
                            assertTrue("allocator.register must not deadlock on rebalanceLock", q3Registered.await(5, TimeUnit.SECONDS));
                            t.join(5_000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        } finally {
                            buf.close();
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        registerError.set(e);
                        callbackEntered.countDown();
                    }
                }
            );

            gated.holdAsync.set(false);
            q2C.close();
            assertTrue(callbackEntered.await(5, TimeUnit.SECONDS));
            assertTrue(q3Registered.await(5, TimeUnit.SECONDS));
            assertNull(registerError.get());
            gated.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
            if (q3Budget.get() != null) {
                q3Budget.get().close();
            }
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            q1A.close();
            q1B.close();
            q2C.close();
        }
    }

    /** Cancelling, finishing, or closing fails parked cap waiters that hold zero source or group permits. */
    public void testCancelAndFinishWakeParkedCapWaiterHoldingNoPermits() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget a = allocator.register(q1);
        QueryConcurrencyBudget b = allocator.register(q1);
        QueryConcurrencyBudget d = allocator.register(q1);
        QueryConcurrencyBudget e = allocator.register(q1);
        QueryConcurrencyBudget f = allocator.register(q1);
        QueryConcurrencyBudget c = allocator.register(q2);
        // S=6, Q=2 => p_src=2, p_query=6, Q1 async cap = 6.

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objA = new QueryBudgetedStorageObject(gated, a);
        StorageObject objB = new QueryBudgetedStorageObject(gated, b);
        StorageObject objD = new QueryBudgetedStorageObject(gated, d);
        StorageObject objE = new QueryBudgetedStorageObject(gated, e);
        StorageObject objF = new QueryBudgetedStorageObject(gated, f);

        try {
            List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                held.add(startAsyncFuture(objA));
                held.add(startAsyncFuture(objB));
                held.add(startAsyncFuture(objD));
            }
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));

            // (a) Cancel Releasable wakes parked cap waiter (0 source permits held).
            PlainActionFuture<DirectReadBuffer> eFuture = new PlainActionFuture<>();
            Releasable eCancel = objE.startReadBytesAsync(
                0,
                4,
                len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                Runnable::run,
                eFuture
            );
            assertEquals(0, e.inFlight());
            assertEquals(1, e.waiterCount());
            eCancel.close();
            ExecutionException eEx = expectThrows(ExecutionException.class, () -> eFuture.get(5, TimeUnit.SECONDS));
            assertThat(eEx.getCause(), instanceOf(TaskCancelledException.class));
            assertBusy(() -> assertEquals(0, e.waiterCount()));
            assertEquals(0, e.inFlight());

            // (b) lease.finish() wakes parked cap waiter (0 source permits held).
            RowGroupIo fLease = new RowGroupIo();
            f.bind(fLease);
            PlainActionFuture<DirectReadBuffer> fFuture = new PlainActionFuture<>();
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(fLease, true)) {
                objF.startReadBytesAsync(0, 4, len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}), Runnable::run, fFuture);
            }
            assertEquals(0, f.inFlight());
            assertEquals(1, f.waiterCount());
            fLease.finish();
            ExecutionException fEx = expectThrows(ExecutionException.class, () -> fFuture.get(5, TimeUnit.SECONDS));
            assertThat(fEx.getCause(), instanceOf(TaskCancelledException.class));
            assertBusy(() -> assertEquals(0, f.waiterCount()));
            assertEquals(0, f.inFlight());

            // (c) lease.cancel() wakes parked cap waiter (0 source permits held).
            RowGroupIo e2Lease = new RowGroupIo();
            e.bind(e2Lease);
            PlainActionFuture<DirectReadBuffer> e2Future = new PlainActionFuture<>();
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(e2Lease, true)) {
                objE.startReadBytesAsync(0, 4, len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}), Runnable::run, e2Future);
            }
            assertEquals(0, e.inFlight());
            assertEquals(1, e.waiterCount());
            e2Lease.cancel();
            ExecutionException e2Ex = expectThrows(ExecutionException.class, () -> e2Future.get(5, TimeUnit.SECONDS));
            assertThat(e2Ex.getCause(), instanceOf(TaskCancelledException.class));
            assertBusy(() -> assertEquals(0, e.waiterCount()));
            assertEquals(0, e.inFlight());

            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            a.close();
            b.close();
            d.close();
            e.close();
            f.close();
            c.close();
        }
    }

    /** Cap-parked async waiters on a source do not block synchronous reads on the same source. */
    public void testCapParkedAsyncWaitersDoNotBlockSameSourceSyncRead() throws Exception {
        int totalSlots = 12;
        long timeoutMs = 150L;
        ConcurrencyLimiter limiter = new ConcurrencyLimiter(
            "s3",
            new ExternalSourceSettings.BlobStoreConcurrency(totalSlots, false),
            timeoutMs
        );
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(totalSlots, timeoutMs);

        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q1);
        QueryConcurrencyBudget budgetD = allocator.register(q1);
        QueryConcurrencyBudget budgetE = allocator.register(q2);
        // S=5, Q=2 => p_src=2, p_query=6, Q1 async cap = min(8, 6) = 6.

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject fastD = new GatedStorageObject(false, null, new CountDownLatch(1));
        fastD.holdAsync.set(false);

        StorageObject objA = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetB);
        StorageObject objC = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetC);
        StorageObject objD = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(fastD, limiter), budgetD);

        List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
        List<PlainActionFuture<DirectReadBuffer>> dReads = new ArrayList<>();
        try {
            for (int i = 0; i < 2; i++) {
                held.add(startAsyncFuture(objA));
                held.add(startAsyncFuture(objB));
                held.add(startAsyncFuture(objC));
            }
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));
            assertEquals(6, limiter.holders());
            assertEquals(6, limiter.availablePermits());

            dReads.add(startAsyncFuture(objD));
            dReads.add(startAsyncFuture(objD));

            // Core P2 invariant: idle node slots and idle source D must allow sync readBytes on D.
            assertEquals(4, objD.readBytes(0, ByteBuffer.allocate(4)));

            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> f : held) {
                f.get(5, TimeUnit.SECONDS).close();
            }
            for (PlainActionFuture<DirectReadBuffer> f : dReads) {
                f.get(5, TimeUnit.SECONDS).close();
            }
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            budgetA.close();
            budgetB.close();
            budgetC.close();
            budgetD.close();
            budgetE.close();
        }
    }

    /** Cap-parked async waiters hold zero source permits and receive grants when a sibling releases. */
    public void testCapParkedAsyncWaitersHoldZeroSourcePermitsAndGrantOnSiblingRelease() throws Exception {
        int totalSlots = 12;
        long timeoutMs = 150L;
        ConcurrencyLimiter limiter = new ConcurrencyLimiter(
            "s3",
            new ExternalSourceSettings.BlobStoreConcurrency(totalSlots, false),
            timeoutMs
        );
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(totalSlots, timeoutMs);

        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q1);
        QueryConcurrencyBudget budgetD = allocator.register(q1);
        QueryConcurrencyBudget budgetE = allocator.register(q2);
        // S=5, Q=2 => p_src=2, p_query=6, Q1 async cap = 6.

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objA = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetB);
        StorageObject objC = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetC);
        StorageObject objD = new QueryBudgetedStorageObject(new ConcurrencyLimitedStorageObject(gated, limiter), budgetD);

        List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
        try {
            for (int i = 0; i < 2; i++) {
                held.add(startAsyncFuture(objA));
                held.add(startAsyncFuture(objB));
                held.add(startAsyncFuture(objC));
            }
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));

            PlainActionFuture<DirectReadBuffer> d1 = startAsyncFuture(objD);
            PlainActionFuture<DirectReadBuffer> d2 = startAsyncFuture(objD);
            assertEquals("cap-parked async waiters must hold zero source permits", 0, budgetD.inFlight());
            assertEquals(2, budgetD.waiterCount());
            assertEquals(6, gated.heldAsync.size());
            assertFalse(d1.isDone());
            assertFalse(d2.isDone());

            // Sync readBytes on D succeeds immediately while both D async reads stay queued.
            assertEquals(4, objD.readBytes(0, ByteBuffer.allocate(4)));
            assertFalse(d1.isDone());
            assertFalse(d2.isDone());
            assertEquals(0, budgetD.inFlight());
            assertEquals(2, budgetD.waiterCount());

            // Releasing 1 GET on A grants 1 queued async read on D.
            gated.completeOneHeldAsync();
            held.get(0).get(5, TimeUnit.SECONDS).close();
            assertBusy(() -> assertEquals(6, gated.heldAsync.size()));
            assertEquals(1, budgetD.inFlight());
            assertEquals(1, budgetD.waiterCount());

            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            for (int i = 1; i < held.size(); i++) {
                held.get(i).get(5, TimeUnit.SECONDS).close();
            }
            d1.get(5, TimeUnit.SECONDS).close();
            d2.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, allocator.holders());
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            budgetA.close();
            budgetB.close();
            budgetC.close();
            budgetD.close();
            budgetE.close();
        }
    }

    /** Isolates throwing cancellation predicates (parked and at delivery) and throwing sibling wakes. */
    public void testThrowingCancellationPredicateAndSiblingWakeIsolation() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q1);
        QueryConcurrencyBudget budgetD = allocator.register(q1);
        QueryConcurrencyBudget budgetE = allocator.register(q2);
        // S=5, Q=2 => p_src=2, p_query=6, Q1 async cap = 6.

        GatedStorageObject gatedA = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedBC = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedD = new GatedStorageObject(false, null, new CountDownLatch(1));
        gatedD.holdAsync.set(false);

        StorageObject objA = new QueryBudgetedStorageObject(gatedA, budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(gatedBC, budgetB);
        StorageObject objC = new QueryBudgetedStorageObject(gatedBC, budgetC);
        StorageObject objD = new QueryBudgetedStorageObject(gatedD, budgetD);

        List<PlainActionFuture<DirectReadBuffer>> heldA = new ArrayList<>();
        List<PlainActionFuture<DirectReadBuffer>> heldBC = new ArrayList<>();
        try {
            for (int i = 0; i < 2; i++) {
                heldA.add(startAsyncFuture(objA));
                heldBC.add(startAsyncFuture(objB));
                heldBC.add(startAsyncFuture(objC));
            }
            assertBusy(() -> assertEquals(2, gatedA.heldAsync.size()));
            assertBusy(() -> assertEquals(4, gatedBC.heldAsync.size()));

            AtomicBoolean throwOnWake = new AtomicBoolean(false);
            PlainActionFuture<DirectReadBuffer> failingD = new PlainActionFuture<>();
            StorageRetryCancellation.runWithCancellation(() -> {
                if (throwOnWake.get()) {
                    throw new IllegalStateException("cancel check boom");
                }
                return false;
            },
                () -> objD.startReadBytesAsync(
                    0,
                    4,
                    len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                    Runnable::run,
                    failingD
                )
            );

            PlainActionFuture<DirectReadBuffer> healthyD = startAsyncFuture(objD);
            assertEquals(0, budgetD.inFlight());
            assertEquals(2, budgetD.waiterCount());
            assertFalse(failingD.isDone());
            assertFalse(healthyD.isDone());

            throwOnWake.set(true);
            gatedA.completeOneHeldAsync();

            // A's listener and permit complete normally.
            heldA.get(0).get(5, TimeUnit.SECONDS).close();
            assertEquals(1, budgetA.inFlight());

            // Waiter 1 receives the injected exception, and healthy waiter 2 on D is granted.
            ExecutionException injected = expectThrows(ExecutionException.class, () -> failingD.get(5, TimeUnit.SECONDS));
            assertThat(injected.getCause(), instanceOf(IllegalStateException.class));
            assertEquals("cancel check boom", injected.getCause().getMessage());
            healthyD.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, budgetD.inFlight());
            assertEquals(0, budgetD.waiterCount());

            gatedA.holdAsync.set(false);
            gatedA.completeAllHeldAsync();
            heldA.get(1).get(5, TimeUnit.SECONDS).close();

            gatedBC.holdAsync.set(false);
            gatedBC.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : heldBC) {
                h.get(5, TimeUnit.SECONDS).close();
            }
            assertEquals(0, allocator.holders());

            // P3: already-granted ticket whose cancellation check throws at delivery must fail once
            // and refund both the source permit and the shared group slot so a cap-blocked sibling starts.
            QueryConcurrencyBudget budgetF = allocator.register(q1);
            GatedStorageObject gatedF = new GatedStorageObject(false, null, new CountDownLatch(1));
            gatedF.holdAsync.set(false);
            StorageObject objF = new QueryBudgetedStorageObject(gatedF, budgetF);
            try {
                gatedA.holdAsync.set(true);
                gatedBC.holdAsync.set(true);
                List<PlainActionFuture<DirectReadBuffer>> heldA2 = new ArrayList<>();
                List<PlainActionFuture<DirectReadBuffer>> heldBC2 = new ArrayList<>();
                for (int i = 0; i < 2; i++) {
                    heldA2.add(startAsyncFuture(objA));
                    heldBC2.add(startAsyncFuture(objB));
                    heldBC2.add(startAsyncFuture(objC));
                }
                assertBusy(() -> assertEquals(2, gatedA.heldAsync.size()));
                assertBusy(() -> assertEquals(4, gatedBC.heldAsync.size()));

                budgetD.pauseGrantDelivery();
                AtomicBoolean throwAtDelivery = new AtomicBoolean(false);
                AtomicInteger deliveryResponses = new AtomicInteger();
                AtomicInteger deliveryFailures = new AtomicInteger();
                PlainActionFuture<DirectReadBuffer> deliveryFuture = new PlainActionFuture<>();
                StorageRetryCancellation.runWithCancellation(() -> {
                    if (throwAtDelivery.get()) {
                        throw new IllegalStateException("delivery cancel boom");
                    }
                    return false;
                },
                    () -> objD.startReadBytesAsync(
                        0,
                        4,
                        len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                        Runnable::run,
                        new ActionListener<>() {
                            @Override
                            public void onResponse(DirectReadBuffer result) {
                                deliveryResponses.incrementAndGet();
                                deliveryFuture.onResponse(result);
                            }

                            @Override
                            public void onFailure(Exception e) {
                                deliveryFailures.incrementAndGet();
                                deliveryFuture.onFailure(e);
                            }
                        }
                    )
                );
                assertEquals(0, budgetD.inFlight());
                assertEquals(1, budgetD.waiterCount());

                // Free one slot on A so D grants the ticket while delivery is paused.
                gatedA.completeOneHeldAsync();
                heldA2.get(0).get(5, TimeUnit.SECONDS).close();
                assertEquals(1, budgetD.inFlight());
                assertEquals(0, budgetD.waiterCount());
                assertFalse(deliveryFuture.isDone());

                // Sibling F is cap-blocked while D holds the undelivered 6th group slot.
                PlainActionFuture<DirectReadBuffer> siblingF = startAsyncFuture(objF);
                assertEquals(0, budgetF.inFlight());
                assertEquals(1, budgetF.waiterCount());
                assertFalse(siblingF.isDone());

                // Resuming delivery throws in the cancellation check, fails once, and returns both permits.
                throwAtDelivery.set(true);
                budgetD.resumeGrantDelivery();

                ExecutionException deliveryBoom = expectThrows(ExecutionException.class, () -> deliveryFuture.get(5, TimeUnit.SECONDS));
                assertThat(deliveryBoom.getCause(), instanceOf(IllegalStateException.class));
                assertEquals("delivery cancel boom", deliveryBoom.getCause().getMessage());
                assertEquals(1, deliveryFailures.get());
                assertEquals(0, deliveryResponses.get());
                assertEquals(0, budgetD.inFlight());
                assertEquals(0, budgetD.waiterCount());

                siblingF.get(5, TimeUnit.SECONDS).close();
                assertEquals(0, budgetF.inFlight());
                assertEquals(0, budgetF.waiterCount());

                gatedA.holdAsync.set(false);
                gatedA.completeAllHeldAsync();
                heldA2.get(1).get(5, TimeUnit.SECONDS).close();

                gatedBC.holdAsync.set(false);
                gatedBC.completeAllHeldAsync();
                for (PlainActionFuture<DirectReadBuffer> h : heldBC2) {
                    h.get(5, TimeUnit.SECONDS).close();
                }
                assertEquals(0, allocator.holders());
            } finally {
                budgetD.resumeGrantDelivery();
                budgetF.close();
            }

            // Sibling wake failure isolation and idle-sibling skipping in QueryAsyncGroup.wakeSources():
            // a throwing sibling must not abort waking remaining healthy siblings, idle siblings must
            // not be woken, and release() + wakeSources() wakes even when prev < cap.
            ConcurrencyBudgetAllocator.QueryAsyncGroup group = new ConcurrencyBudgetAllocator.QueryAsyncGroup();
            group.updateCapLocked(4);
            AtomicInteger healthyWakes = new AtomicInteger();
            QueryConcurrencyBudget idleSibling = new QueryConcurrencyBudget(2, 1_000L, null) {
                @Override
                void wakeAsyncWaiters() {
                    throw new AssertionError("must not wake sibling with no queued async waiters");
                }
            };
            QueryConcurrencyBudget throwingSibling = new QueryConcurrencyBudget(2, 1_000L, null) {
                @Override
                boolean hasQueuedAsyncWaiters() {
                    return true;
                }

                @Override
                void wakeAsyncWaiters() {
                    throw new IllegalStateException("sibling wake boom");
                }
            };
            QueryConcurrencyBudget healthySibling = new QueryConcurrencyBudget(2, 1_000L, null) {
                @Override
                boolean hasQueuedAsyncWaiters() {
                    return true;
                }

                @Override
                void wakeAsyncWaiters() {
                    healthyWakes.incrementAndGet();
                }
            };
            group.addSourceLocked(idleSibling);
            group.addSourceLocked(throwingSibling);
            group.addSourceLocked(healthySibling);
            assertTrue(group.tryAcquire());
            assertTrue(group.tryAcquire());
            group.release();
            group.wakeSources();
            assertEquals(1, healthyWakes.get());
        } finally {
            gatedA.holdAsync.set(false);
            gatedA.completeAllHeldAsync();
            gatedBC.holdAsync.set(false);
            gatedBC.completeAllHeldAsync();
            budgetA.close();
            budgetB.close();
            budgetC.close();
            budgetD.close();
            budgetE.close();
        }
    }

    /** Overlapping completions and a group cap decrease still wake queued sibling waiters without stranding. */
    public void testCapDecreaseOverlapWakesQueuedSibling() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        TaskId q3 = new TaskId("coord", 3);
        TaskId q4 = new TaskId("coord", 4);

        // Register A, B, D, C for Q1 and E, F for Q2/Q3: S=6, Q=3 => p_src=2, p_query=4, Q1 cap=4.
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetD = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q1);
        QueryConcurrencyBudget budgetE = allocator.register(q2);
        QueryConcurrencyBudget budgetF = allocator.register(q3);
        QueryConcurrencyBudget budgetG = null;

        GatedStorageObject gatedA = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedB = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedD = new GatedStorageObject(false, null, new CountDownLatch(1));
        GatedStorageObject gatedC = new GatedStorageObject(false, null, new CountDownLatch(1));

        StorageObject objA = new QueryBudgetedStorageObject(gatedA, budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(gatedB, budgetB);
        StorageObject objD = new QueryBudgetedStorageObject(gatedD, budgetD);
        StorageObject objC = new QueryBudgetedStorageObject(gatedC, budgetC);

        List<PlainActionFuture<DirectReadBuffer>> heldA = new ArrayList<>();
        List<PlainActionFuture<DirectReadBuffer>> heldB = new ArrayList<>();
        Thread t1 = null;
        Thread t2 = null;
        CountDownLatch allowW1LeaveD = new CountDownLatch(1);
        try {
            for (int i = 0; i < 2; i++) {
                heldA.add(startAsyncFuture(objA));
                heldB.add(startAsyncFuture(objB));
            }
            assertBusy(() -> assertEquals(2, gatedA.heldAsync.size()));
            assertBusy(() -> assertEquals(2, gatedB.heldAsync.size()));

            AtomicBoolean armPauseInD = new AtomicBoolean(false);
            CountDownLatch w1EnteredD = new CountDownLatch(1);
            PlainActionFuture<DirectReadBuffer> waiterD = new PlainActionFuture<>();
            StorageRetryCancellation.runWithCancellation(() -> {
                if (armPauseInD.compareAndSet(true, false)) {
                    w1EnteredD.countDown();
                    try {
                        assertTrue(allowW1LeaveD.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    return true;
                }
                return false;
            },
                () -> objD.startReadBytesAsync(
                    0,
                    4,
                    len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                    Runnable::run,
                    waiterD
                )
            );
            PlainActionFuture<DirectReadBuffer> queuedC = startAsyncFuture(objC);
            assertEquals(0, budgetD.inFlight());
            assertEquals(1, budgetD.waiterCount());
            assertEquals(0, budgetC.inFlight());
            assertEquals(1, budgetC.waiterCount());
            assertFalse(queuedC.isDone());

            armPauseInD.set(true);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            t1 = new Thread(() -> {
                try {
                    gatedA.completeOneHeldAsync();
                    heldA.get(0).get(5, TimeUnit.SECONDS).close();
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "release-w1");
            t1.start();
            assertTrue(w1EnteredD.await(10, TimeUnit.SECONDS));

            CountDownLatch r2Started = new CountDownLatch(1);
            t2 = new Thread(() -> {
                try {
                    r2Started.countDown();
                    gatedB.completeOneHeldAsync();
                    heldB.get(0).get(5, TimeUnit.SECONDS).close();
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "release-r2");
            t2.start();
            assertTrue(r2Started.await(10, TimeUnit.SECONDS));

            // Register Q4 while W1 is paused inside D and R2 is running under cap=4:
            // S=7, Q=4 => p_src stays 2, Q1 cap drops 4 -> 3.
            budgetG = allocator.register(q4);
            assertEquals(2, budgetC.maxPermits());
            assertEquals(2, budgetD.maxPermits());

            allowW1LeaveD.countDown();
            t1.join(10_000);
            t2.join(10_000);
            assertFalse(t1.isAlive());
            assertFalse(t2.isAlive());
            assertNull(failure.get());

            // Cancelled D does not take a slot; queued C starts into storage while A and B still hold 1 each.
            expectThrows(ExecutionException.class, () -> waiterD.get(5, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(1, gatedC.heldAsync.size()));
            assertEquals(1, budgetC.inFlight());
            assertEquals(0, budgetC.waiterCount());
            assertEquals(3, allocator.holders());

            gatedC.holdAsync.set(false);
            gatedC.completeAllHeldAsync();
            queuedC.get(5, TimeUnit.SECONDS).close();

            gatedA.holdAsync.set(false);
            gatedA.completeAllHeldAsync();
            heldA.get(1).get(5, TimeUnit.SECONDS).close();

            gatedB.holdAsync.set(false);
            gatedB.completeAllHeldAsync();
            heldB.get(1).get(5, TimeUnit.SECONDS).close();
            assertEquals(0, allocator.holders());
        } finally {
            allowW1LeaveD.countDown();
            if (t1 != null) {
                t1.join(5_000);
            }
            if (t2 != null) {
                t2.join(5_000);
            }
            gatedA.holdAsync.set(false);
            gatedA.completeAllHeldAsync();
            gatedB.holdAsync.set(false);
            gatedB.completeAllHeldAsync();
            gatedC.holdAsync.set(false);
            gatedC.completeAllHeldAsync();
            gatedD.holdAsync.set(false);
            gatedD.completeAllHeldAsync();
            if (budgetG != null) {
                budgetG.close();
            }
            budgetF.close();
            budgetE.close();
            budgetC.close();
            budgetD.close();
            budgetB.close();
            budgetA.close();
        }
    }

    /** Saturated single-source grouped releases grant queued waiters under one lock without self-wake. */
    public void testSingleSourceGroupedReleaseGrantsUnderSingleLock() throws Exception {
        // Direct k=1 group test: saturated release must grant the queued waiter under the single
        // release lock without invoking wakeAsyncWaiters() on self.
        ConcurrencyBudgetAllocator.QueryAsyncGroup group = new ConcurrencyBudgetAllocator.QueryAsyncGroup();
        group.updateCapLocked(2);
        AtomicInteger selfWakes = new AtomicInteger();
        QueryConcurrencyBudget singleBudget = new QueryConcurrencyBudget(
            2,
            1_000L,
            null,
            AdmissionTracker.NOOP,
            new TaskId("coord", 1),
            group
        ) {
            @Override
            void wakeAsyncWaiters() {
                selfWakes.incrementAndGet();
                super.wakeAsyncWaiters();
            }
        };
        group.addSourceLocked(singleBudget);

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject obj = new QueryBudgetedStorageObject(gated, singleBudget);
        try {
            PlainActionFuture<DirectReadBuffer> r1 = startAsyncFuture(obj);
            PlainActionFuture<DirectReadBuffer> r2 = startAsyncFuture(obj);
            assertBusy(() -> assertEquals(2, gated.heldAsync.size()));
            assertEquals(2, singleBudget.inFlight());

            PlainActionFuture<DirectReadBuffer> r3 = startAsyncFuture(obj);
            assertEquals(1, singleBudget.waiterCount());
            assertFalse(r3.isDone());

            gated.completeOneHeldAsync();
            r1.get(5, TimeUnit.SECONDS).close();
            assertEquals("single-source release must grant queued waiter without self-wake", 0, selfWakes.get());
            assertEquals(0, singleBudget.waiterCount());
            assertEquals(2, singleBudget.inFlight());
            assertBusy(() -> assertEquals(2, gated.heldAsync.size()));

            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            r2.get(5, TimeUnit.SECONDS).close();
            r3.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, singleBudget.inFlight());
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            singleBudget.close();
        }

        // Allocator-wired k=1 check: S=2, Q=2 => p_src=6, p_query=6, cap=6.
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        QueryConcurrencyBudget k1 = allocator.register(new TaskId("coord", 10));
        QueryConcurrencyBudget other = allocator.register(new TaskId("coord", 11));
        GatedStorageObject k1Gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject k1Obj = new QueryBudgetedStorageObject(k1Gated, k1);
        List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
        try {
            for (int i = 0; i < 6; i++) {
                held.add(startAsyncFuture(k1Obj));
            }
            assertBusy(() -> assertEquals(6, k1Gated.heldAsync.size()));
            PlainActionFuture<DirectReadBuffer> queued = startAsyncFuture(k1Obj);
            assertEquals(1, k1.waiterCount());

            k1Gated.completeOneHeldAsync();
            held.get(0).get(5, TimeUnit.SECONDS).close();
            assertEquals(0, k1.waiterCount());
            assertBusy(() -> assertEquals(6, k1Gated.heldAsync.size()));

            k1Gated.holdAsync.set(false);
            k1Gated.completeAllHeldAsync();
            for (int i = 1; i < held.size(); i++) {
                held.get(i).get(5, TimeUnit.SECONDS).close();
            }
            queued.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, allocator.holders());
        } finally {
            k1Gated.holdAsync.set(false);
            k1Gated.completeAllHeldAsync();
            k1.close();
            other.close();
        }
    }

    /**
     * Decreasing the group cap from 4 to 3 with unchanged source limits admits only one new sibling
     * read when held returns to 3 before another slot is released.
     */
    public void testSiblingAdmissionsRespectDecreasedCap() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        TaskId q3 = new TaskId("coord", 3);
        TaskId q4 = new TaskId("coord", 4);

        // S=6, Q=3 => p_src=2, p_query=4, Q1 cap=4.
        QueryConcurrencyBudget budgetA = allocator.register(q1);
        QueryConcurrencyBudget budgetB = allocator.register(q1);
        QueryConcurrencyBudget budgetC = allocator.register(q1);
        QueryConcurrencyBudget budgetD = allocator.register(q1);
        QueryConcurrencyBudget budgetE = allocator.register(q2);
        QueryConcurrencyBudget budgetF = allocator.register(q3);
        QueryConcurrencyBudget budgetG = null;

        GatedStorageObject gated = new GatedStorageObject(false, null, new CountDownLatch(1));
        StorageObject objA = new QueryBudgetedStorageObject(gated, budgetA);
        StorageObject objB = new QueryBudgetedStorageObject(gated, budgetB);
        StorageObject objC = new QueryBudgetedStorageObject(gated, budgetC);
        StorageObject objD = new QueryBudgetedStorageObject(gated, budgetD);

        List<PlainActionFuture<DirectReadBuffer>> held = new ArrayList<>();
        try {
            held.add(startAsyncFuture(objA));
            held.add(startAsyncFuture(objA));
            held.add(startAsyncFuture(objB));
            assertBusy(() -> assertEquals(3, gated.heldAsync.size()));

            // Register Q4: S=7, Q=4 => p_src stays 2, Q1 cap drops 4 -> 3.
            budgetG = allocator.register(q4);
            assertEquals(2, budgetC.maxPermits());
            assertEquals(2, budgetD.maxPermits());

            // Release one slot (held 3 -> 2) and submit on both idle siblings C and D.
            // Only one may start into storage (3 held == new cap 3); the other stays parked.
            gated.completeOneHeldAsync();
            held.remove(0).get(5, TimeUnit.SECONDS).close();
            PlainActionFuture<DirectReadBuffer> readC = startAsyncFuture(objC);
            PlainActionFuture<DirectReadBuffer> readD = startAsyncFuture(objD);

            assertBusy(() -> assertEquals(3, gated.heldAsync.size()));
            assertEquals(1, budgetC.inFlight() + budgetD.inFlight());
            assertEquals(1, budgetC.waiterCount() + budgetD.waiterCount());
            assertFalse(readC.isDone());
            assertFalse(readD.isDone());

            // Releasing another held read lets the parked sibling start.
            gated.completeOneHeldAsync();
            held.remove(0).get(5, TimeUnit.SECONDS).close();
            assertBusy(() -> assertEquals(3, gated.heldAsync.size()));
            assertEquals(2, budgetC.inFlight() + budgetD.inFlight());
            assertEquals(0, budgetC.waiterCount() + budgetD.waiterCount());

            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            for (PlainActionFuture<DirectReadBuffer> h : held) {
                h.get(5, TimeUnit.SECONDS).close();
            }
            readC.get(5, TimeUnit.SECONDS).close();
            readD.get(5, TimeUnit.SECONDS).close();
            assertEquals(0, allocator.holders());

            // Direct QueryAsyncGroup packed-state check: cap drop 4 -> 3 preserves held=3;
            // releasing 1 allows exactly one claim and rejects a second at held == cap == 3.
            ConcurrencyBudgetAllocator.QueryAsyncGroup group = new ConcurrencyBudgetAllocator.QueryAsyncGroup();
            group.updateCapLocked(4);
            for (int i = 0; i < 3; i++) {
                assertTrue(group.tryAcquire());
            }
            assertFalse(group.updateCapLocked(3));
            assertFalse(group.hasCapacity());
            assertFalse(group.tryAcquire());
            group.release();
            assertTrue(group.hasCapacity());
            assertTrue(group.tryAcquire());
            assertFalse(group.tryAcquire());
        } finally {
            gated.holdAsync.set(false);
            gated.completeAllHeldAsync();
            if (budgetG != null) {
                budgetG.close();
            }
            budgetF.close();
            budgetE.close();
            budgetD.close();
            budgetC.close();
            budgetB.close();
            budgetA.close();
        }
    }

    /** Cold siblings make progress against saturated hot siblings under a binding group cap. */
    public void testBindingCapMultiSiblingStress() throws Exception {
        ConcurrencyBudgetAllocator allocator = new ConcurrencyBudgetAllocator(12);
        TaskId q1 = new TaskId("coord", 1);
        TaskId q2 = new TaskId("coord", 2);
        QueryConcurrencyBudget[] siblings = new QueryConcurrencyBudget[6];
        for (int i = 0; i < siblings.length; i++) {
            siblings[i] = allocator.register(q1);
        }
        QueryConcurrencyBudget idleQ2 = allocator.register(q2);
        // S=7, Q=2 => p_src=2, p_query=6, Q1 cap=6.

        ExecutorService ioPool = Executors.newFixedThreadPool(4, r -> new Thread(r, "stress-async-io"));
        StorageObject asyncLeaf = new AbstractTestStorageObject() {
            private final byte[] payload = "abcd".getBytes(StandardCharsets.UTF_8);

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("s3://bucket/stress.parquet");
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                ioPool.execute(() -> listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(payload.clone()), () -> {})));
                return () -> {};
            }
        };

        StorageObject[] objs = new StorageObject[siblings.length];
        for (int i = 0; i < siblings.length; i++) {
            objs[i] = new QueryBudgetedStorageObject(asyncLeaf, siblings[i]);
        }

        AtomicBoolean stopHot = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch coldDone = new CountDownLatch(3);
        AtomicInteger hotCompleted = new AtomicInteger();
        AtomicInteger coldCompleted = new AtomicInteger();
        List<Thread> workers = new ArrayList<>();

        try {
            // 3 hot siblings keep pressure on the binding cap while 3 cold siblings each complete 15 reads.
            for (int i = 0; i < 3; i++) {
                final StorageObject hotObj = objs[i];
                Thread t = new Thread(() -> {
                    try {
                        while (stopHot.get() == false) {
                            PlainActionFuture<DirectReadBuffer> f1 = startAsyncFuture(hotObj);
                            PlainActionFuture<DirectReadBuffer> f2 = startAsyncFuture(hotObj);
                            f1.get(10, TimeUnit.SECONDS).close();
                            f2.get(10, TimeUnit.SECONDS).close();
                            hotCompleted.addAndGet(2);
                        }
                    } catch (Throwable err) {
                        failure.compareAndSet(null, err);
                    }
                }, "hot-sibling-" + i);
                t.start();
                workers.add(t);
            }

            for (int i = 3; i < 6; i++) {
                final StorageObject coldObj = objs[i];
                Thread t = new Thread(() -> {
                    try {
                        for (int iter = 0; iter < 15; iter++) {
                            startAsyncFuture(coldObj).get(10, TimeUnit.SECONDS).close();
                            coldCompleted.incrementAndGet();
                        }
                    } catch (Throwable err) {
                        failure.compareAndSet(null, err);
                    } finally {
                        coldDone.countDown();
                    }
                }, "cold-sibling-" + i);
                t.start();
                workers.add(t);
            }

            assertTrue("cold siblings must make progress under binding cap", coldDone.await(10, TimeUnit.SECONDS));
            stopHot.set(true);
            for (Thread t : workers) {
                t.join(10_000);
                assertFalse("worker still alive: " + t.getName(), t.isAlive());
            }
            assertNull("worker failed", failure.get());
            assertEquals(45, coldCompleted.get());
            assertTrue(hotCompleted.get() > 0);
            assertEquals(0, allocator.holders());
            for (QueryConcurrencyBudget b : siblings) {
                assertEquals(0, b.inFlight());
                assertEquals(0, b.waiterCount());
            }
        } finally {
            stopHot.set(true);
            for (Thread t : workers) {
                t.join(5_000);
            }
            terminate(ioPool);
            for (QueryConcurrencyBudget b : siblings) {
                b.close();
            }
            idleQ2.close();
        }
    }

    private static PlainActionFuture<DirectReadBuffer> startAsyncFuture(StorageObject obj) {
        PlainActionFuture<DirectReadBuffer> future = new PlainActionFuture<>();
        obj.startReadBytesAsync(0, 4, len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}), Runnable::run, future);
        return future;
    }

    /** Test StorageObject fixture that queues async callbacks and gates sync reads via latches. */
    private static final class GatedStorageObject extends AbstractTestStorageObject {
        private final byte[] payload = "abcd".getBytes(StandardCharsets.UTF_8);
        private final StorageObject raw = new ByteArrayStorageObject(
            StoragePath.of("s3://bucket/part.parquet"),
            payload,
            0,
            payload.length
        );
        private final AtomicBoolean gateReads;
        private final AtomicBoolean holdAsync = new AtomicBoolean(true);
        private final CountDownLatch heldStarted;
        private final CountDownLatch releaseHeld;
        private final Queue<ActionListener<DirectReadBuffer>> heldAsync = new ConcurrentLinkedQueue<>();

        private GatedStorageObject(boolean gateReads, CountDownLatch heldStarted, CountDownLatch releaseHeld) {
            this.gateReads = new AtomicBoolean(gateReads);
            this.heldStarted = heldStarted;
            this.releaseHeld = releaseHeld;
        }

        @Override
        public InputStream newStream() throws IOException {
            return raw.newStream();
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return raw.newStream(position, length);
        }

        @Override
        public long length() throws IOException {
            return raw.length();
        }

        @Override
        public Instant lastModified() throws IOException {
            return raw.lastModified();
        }

        @Override
        public boolean exists() throws IOException {
            return raw.exists();
        }

        @Override
        public StoragePath path() {
            return raw.path();
        }

        @Override
        public boolean supportsNativeAsync() {
            return true;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) throws IOException {
            if (gateReads.get()) {
                heldStarted.countDown();
                try {
                    if (releaseHeld.await(10, TimeUnit.SECONDS) == false) {
                        throw new IOException("timed out waiting to release held GET");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            return raw.readBytes(position, target);
        }

        @Override
        public Releasable startReadBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            if (holdAsync.get()) {
                heldAsync.add(listener);
                if (heldStarted != null && gateReads.get()) {
                    heldStarted.countDown();
                }
                return () -> {};
            }
            listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(payload.clone()), () -> {}));
            return () -> {};
        }

        private void completeOneHeldAsync() {
            ActionListener<DirectReadBuffer> listener = heldAsync.poll();
            if (listener != null) {
                listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(payload.clone()), () -> {}));
            }
        }

        private void completeAllHeldAsync() {
            ActionListener<DirectReadBuffer> listener;
            while ((listener = heldAsync.poll()) != null) {
                listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(payload.clone()), () -> {}));
            }
        }
    }
}
