/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.spill.spi.SpillStore;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The query scope: leases keep it open and the last release closes it, asynchronously when a backend has to delete;
 * a driver's allocation charges blocks and arrays to the query and the request alike, and a block passed on releases
 * against the query's factory; the spill policy reads the budget and the own-state minimum.
 */
public class QueryScopeTests extends ComputeTestCase {

    private static final long MIN = ByteSizeValue.ofKb(16).getBytes();

    private QueryScope newScope(BlockFactory node, long budget, @Nullable SpillStore store, List<QueryScope> closing) {
        return QueryScope.create("q", node, budget, MIN, store, closing::add);
    }

    private static boolean closed(QueryScope scope) {
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        scope.addCloseListener(done);
        return done.isDone();
    }

    public void testLeasesKeepTheScopeOpenAndTheLastReleaseClosesIt() {
        List<QueryScope> closing = new ArrayList<>();
        QueryScope scope = newScope(blockFactory(), ByteSizeValue.ofMb(1).getBytes(), null, closing);
        QueryScope.Lease first = scope.tryAcquire();
        QueryScope.Lease second = scope.tryAcquire();
        assertThat(scope.leaseCount(), equalTo(2));
        first.close();
        first.close(); // idempotent
        assertThat(scope.leaseCount(), equalTo(1));
        assertFalse(closed(scope));
        assertThat(closing.size(), equalTo(0));
        second.close();
        assertTrue(scope.isClosing());
        assertTrue("no backend, so the close is immediate", closed(scope));
        assertThat(closing, equalTo(List.of(scope)));
        assertThat("a closing scope hands out no lease", scope.tryAcquire(), nullValue());
    }

    public void testTheCloseWaitsForTheBackend() {
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            null,
            Long.MAX_VALUE,
            "test.limit",
            new Random(random().nextLong())
        );
        List<QueryScope> closing = new ArrayList<>();
        QueryScope scope = newScope(blockFactory(), ByteSizeValue.ofMb(1).getBytes(), store, closing);
        QueryScope.Lease lease = scope.tryAcquire();
        assertThat(scope.spillScope(), sameInstance(scope.spillScope()));
        assertThat(store.liveScopes(), equalTo(1));
        lease.close();
        assertThat("the closing hook runs before the backend is asked", closing, equalTo(List.of(scope)));
        assertFalse("the backend has not deleted yet", closed(scope));
        store.releaseAll();
        assertTrue(closed(scope));
        assertThat(store.liveScopes(), equalTo(0));
    }

    /**
     * A question about the budget stops at the query's peak for as long as the peak says no: the count, which every
     * charge of the query writes, is read only once the query has been near the line.
     */
    public void testTheCountIsReadOnlyOnceThePeakAllowsAYes() {
        long budget = ByteSizeValue.ofKb(100).getBytes();
        AtomicLong used = new AtomicLong(budget / 4);
        AtomicLong peak = new AtomicLong(budget / 4);
        AtomicInteger countReads = new AtomicInteger();
        QueryScope.Memory memory = new QueryScope.Memory() {
            @Override
            public long usedBytes() {
                countReads.incrementAndGet();
                return used.get();
            }

            @Override
            public long peakBytes() {
                return peak.get();
            }
        };
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.limit",
            new Random(1)
        );
        QueryScope scope = QueryScope.create("q", blockFactory(), memory, budget, MIN, store, EsExecutors.DIRECT_EXECUTOR_SERVICE, s -> {});
        QueryScope.Lease lease = scope.tryAcquire();
        assertFalse(scope.wouldCrossBudget(budget / 2));
        assertFalse(scope.shouldSpill(MIN, budget / 2));
        assertFalse(scope.halfWayToBudget());
        assertThat("the peak answered", countReads.get(), equalTo(0));

        // the query went past the line and came back: the peak cannot say no any more, the count does
        peak.set(budget);
        assertFalse(scope.wouldCrossBudget(budget / 2));
        assertFalse(scope.halfWayToBudget());
        assertThat(countReads.get(), equalTo(2));

        used.set(budget * 3 / 4);
        assertTrue(scope.wouldCrossBudget(budget / 2));
        assertTrue(scope.shouldSpill(MIN, budget / 2));
        assertFalse("under the own-state minimum the count is not read", scope.shouldSpill(MIN - 1, budget / 2));
        assertTrue(scope.halfWayToBudget());
        assertThat(countReads.get(), equalTo(5));
        lease.close();
    }

    public void testSpillScopeRequiresAStore() {
        QueryScope scope = newScope(blockFactory(), ByteSizeValue.ofMb(1).getBytes(), null, new ArrayList<>());
        assertFalse(scope.spillEnabled());
        expectThrows(IllegalStateException.class, scope::spillScope);
        scope.tryAcquire().close();
    }

    public void testShouldSpillReadsTheBudgetAndTheMinimum() {
        long budget = ByteSizeValue.ofKb(100).getBytes();
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.limit",
            new Random(1)
        );
        QueryScope disabled = newScope(blockFactory(), budget, null, new ArrayList<>());
        assertFalse("never without a store", disabled.shouldSpill(MIN * 2, budget * 2));
        disabled.tryAcquire().close();

        QueryScope scope = newScope(blockFactory(), budget, store, new ArrayList<>());
        QueryScope.Lease lease = scope.tryAcquire();
        assertFalse("below the own-state minimum", scope.shouldSpill(MIN - 1, budget * 2));
        assertFalse("not crossing", scope.shouldSpill(MIN, budget / 2));
        assertTrue("crossing, above the minimum", scope.shouldSpill(MIN, budget + 1));
        assertFalse(scope.halfWayToBudget());
        scope.breaker().addEstimateBytesAndMaybeBreak(budget / 2, "test");
        assertThat(scope.usedBytes(), equalTo(budget / 2));
        assertTrue("the query's current use counts", scope.shouldSpill(MIN, budget / 2 + 1));
        assertTrue(scope.wouldCrossBudget(budget / 2 + 1));
        assertFalse(scope.wouldCrossBudget(budget / 2));
        assertTrue(scope.halfWayToBudget());
        scope.breaker().addWithoutBreaking(-budget / 2);
        lease.close();
    }

    /**
     * The own-state minimum is the configured one, or an operator's even share of half the budget where that is less:
     * the budget over twice the operators counted. It is the configured one for as long as the budget is twice that
     * for every operator, and both questions answer from it.
     */
    public void testTheMinimumIsAnOperatorsShareOfHalfTheBudget() {
        // room for 32 operators at the configured minimum, twice over
        long budget = 64 * MIN;
        QueryScope scope = newScope(blockFactory(), budget, inlineStore(), new ArrayList<>());
        QueryScope.Lease lease = scope.tryAcquire();
        assertThat("no operator counted", scope.minSpillBytes(), equalTo(MIN));
        for (int operators = 1; operators <= 32; operators++) {
            scope.countSpiller();
            assertThat("the share of [" + operators + "] is the configured minimum or more", scope.minSpillBytes(), equalTo(MIN));
        }
        scope.countSpiller();
        assertThat("the share of 33, rounded up", scope.minSpillBytes(), equalTo(budget / 66 + 1));
        assertThat(scope.minSpillBytes(), lessThan(MIN));
        while (scope.minSpillBytes() > MIN / 2) {
            scope.countSpiller();
        }
        long share = MIN / 2;
        assertThat("the share of 64", scope.minSpillBytes(), equalTo(share));

        // half way to the budget, which is when 64 operators that hold it evenly hold the share each
        scope.breaker().addEstimateBytesAndMaybeBreak(budget / 2, "test");
        assertTrue("an operator at its share may prepare", scope.mayArm(share));
        assertFalse("one under it may not", scope.mayArm(share - 1));
        assertTrue("an operator at its share spills at a crossing", scope.shouldSpill(share, budget / 2 + 1));
        assertFalse("one under it does not", scope.shouldSpill(share - 1, budget / 2 + 1));
        assertFalse("and none without a crossing", scope.shouldSpill(share, budget / 2));
        scope.breaker().addWithoutBreaking(-budget / 2);
        lease.close();
    }

    /**
     * The share never raises the minimum: a configured minimum of nothing stays nothing, and one under the share stays
     * as configured however large the budget. And it is rounded up: of a budget of a byte, which every page crosses,
     * an operator that holds nothing has no share, so a minimum of a byte still keeps it from preparing.
     */
    public void testTheShareNeverRaisesTheMinimum() {
        QueryScope none = QueryScope.create("q", blockFactory(), 64 * MIN, 0, inlineStore(), s -> {});
        QueryScope.Lease lease = none.tryAcquire();
        none.countSpiller();
        assertThat(none.minSpillBytes(), equalTo(0L));
        lease.close();

        QueryScope tiny = QueryScope.create("q", blockFactory(), 1, 1, inlineStore(), s -> {});
        lease = tiny.tryAcquire();
        for (int operators = 0; operators < 10; operators++) {
            tiny.countSpiller();
            assertThat(tiny.minSpillBytes(), equalTo(1L));
        }
        lease.close();

        // no budget at all: the share is a byte, not nothing, so an operator that holds nothing is left alone
        QueryScope broke = QueryScope.create("q", blockFactory(), 0, MIN, inlineStore(), s -> {});
        lease = broke.tryAcquire();
        for (int operators = 0; operators < 10; operators++) {
            broke.countSpiller();
            assertThat(broke.minSpillBytes(), equalTo(1L));
            assertFalse(broke.mayArm(0));
            assertFalse(broke.shouldSpill(0, 1));
        }
        lease.close();

        QueryScope roomy = QueryScope.create("q", blockFactory(), Long.MAX_VALUE / 4, MIN, inlineStore(), s -> {});
        lease = roomy.tryAcquire();
        for (int operators = 0; operators < 1000; operators++) {
            roomy.countSpiller();
        }
        assertThat(roomy.minSpillBytes(), equalTo(MIN));
        lease.close();
    }

    /**
     * A query on a node as a compute builds it: a part of a scheduler over the node's request breaker and the query's
     * factory over the part's breaker. What the query holds is read through the part, where the node counts it, and
     * what the node holds through the query's breaker, which reports the request breaker's count and limit as its own.
     */
    private record PartQuery(QueryScheduler.QueryPart part, BlockFactory factory) implements QueryScope.Memory {

        static PartQuery open(BlockFactory node) {
            QueryScheduler scheduler = new QueryScheduler(System::nanoTime, node.breaker());
            QueryScheduler.QueryPart part = scheduler.part(new TaskId("coordinator", 1), 1);
            return new PartQuery(part, node.newQueryFactory(part.breaker(), part.bigArrays(node.bigArrays())));
        }

        @Override
        public long usedBytes() {
            return part.memoryBytes();
        }

        @Override
        public long peakBytes() {
            return part.peakMemoryBytes();
        }

        QueryScope scope(long budget, @Nullable SpillStore store) {
            return QueryScope.create("q", factory, this, budget, MIN, store, EsExecutors.DIRECT_EXECUTOR_SERVICE, s -> {});
        }
    }

    /**
     * A node whose request breaker is a real one, with a limit it reports, which the breaker of a test's block factory
     * does not.
     */
    private static BlockFactory nodeWithARequestLimit(long limit) {
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), ByteSizeValue.ofBytes(limit))
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .build();
        CircuitBreakerService service = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, service).withCircuitBreaking();
        return BlockFactory.builder(bigArrays).breaker(service.getBreaker(CircuitBreaker.REQUEST)).build();
    }

    private static MemorySpillStore inlineStore() {
        return new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "test.limit", new Random(1));
    }

    /**
     * An operator may prepare to spill only with spilling on, when it is big enough and memory is under pressure, the
     * query's or the node's: each of the three flips the answer. The query is a part of a scheduler over a real request
     * breaker, as a compute's is, so the node's side is read the way it is read on a node.
     */
    public void testMayArmNeedsABigOperatorAndPressure() {
        long limit = ByteSizeValue.ofMb(1).getBytes();
        // a quarter of the node's limit, so that the query is half way to it long before the node is half way to its own
        long budget = limit / 4;
        BlockFactory node = nodeWithARequestLimit(limit);
        CircuitBreaker request = node.breaker();
        assertThat(request.getLimit(), equalTo(limit));
        PartQuery query = PartQuery.open(node);
        QueryScope scope = query.scope(budget, inlineStore());
        QueryScope off = query.scope(budget, null);
        QueryScope.Lease lease = scope.tryAcquire();
        QueryScope.Lease offLease = off.tryAcquire();

        assertFalse("big enough, and nothing presses", scope.mayArm(MIN));
        assertFalse("however big", scope.mayArm(Long.MAX_VALUE));

        // the query half way to its budget, the node far from half its limit
        scope.breaker().addEstimateBytesAndMaybeBreak(budget / 2 - 1, "test");
        assertFalse("one byte short of half the budget", scope.mayArm(MIN));
        scope.breaker().addEstimateBytesAndMaybeBreak(1, "test");
        assertThat(scope.usedBytes(), equalTo(budget / 2));
        assertThat(request.getUsed(), lessThan(limit / 2));
        assertTrue("the query is half way to its budget", scope.mayArm(MIN));
        assertFalse("too small to be the one that spills", scope.mayArm(MIN - 1));
        assertFalse("never without a store", off.mayArm(MIN));
        scope.breaker().addWithoutBreaking(-budget / 2);
        assertFalse("the query let go of it", scope.mayArm(MIN));

        // the node half way to its limit on what others hold, the query holding nothing
        request.addEstimateBytesAndMaybeBreak(limit / 2 - 1, "another query");
        assertFalse("one byte short of half the limit", scope.mayArm(MIN));
        request.addEstimateBytesAndMaybeBreak(1, "another query");
        assertThat(scope.usedBytes(), equalTo(0L));
        assertThat(scope.breaker().getUsed(), equalTo(limit / 2));
        assertTrue("the node is half way to its limit", scope.mayArm(MIN));
        assertFalse("too small to be the one that spills", scope.mayArm(MIN - 1));
        assertFalse("never without a store", off.mayArm(MIN));
        request.addWithoutBreaking(-limit / 2);
        assertFalse("the others let go of it", scope.mayArm(MIN));

        lease.close();
        offLease.close();
        query.part().close();
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * A breaker that reports no limit takes no part: whatever it holds, the node is not half way to anything, and only
     * the query's budget can make an operator prepare. The breaker of a test's block factory is such a one, and so is
     * a request breaker set to no limit.
     */
    public void testMayArmIgnoresANodeWithoutALimit() {
        long budget = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory();
        CircuitBreaker request = node.breaker();
        assertThat("no limit to be half way to", request.getLimit(), lessThan(0L));
        PartQuery query = PartQuery.open(node);
        QueryScope scope = query.scope(budget, inlineStore());
        QueryScope.Lease lease = scope.tryAcquire();

        assertFalse("nothing held", scope.mayArm(MIN));
        long others = ByteSizeValue.ofMb(16).getBytes();
        request.addEstimateBytesAndMaybeBreak(others, "another query");
        assertThat(scope.breaker().getUsed(), equalTo(others));
        assertFalse("what the node holds is past any negative limit, and does not count", scope.mayArm(MIN));
        assertFalse(scope.mayArm(Long.MAX_VALUE));

        scope.breaker().addEstimateBytesAndMaybeBreak(budget / 2, "test");
        assertTrue("the query's budget still answers", scope.mayArm(MIN));
        scope.breaker().addWithoutBreaking(-budget / 2);
        request.addWithoutBreaking(-others);

        lease.close();
        query.part().close();
        assertThat(request.getUsed(), equalTo(0L));
    }

    /**
     * What a driver allocates is on two accounts, the query's and, through it, the request's. The query is a part of a
     * scheduler over the node's request breaker, as a compute's is, and the request breaker holds something of another
     * query's as well, so that the two counts are not one read twice: they differ by what the other query holds.
     */
    public void testDriverAllocationChargesTheQueryAndTheRequest() {
        BlockFactory node = blockFactory();
        CircuitBreaker request = node.breaker();
        PartQuery query = PartQuery.open(node);
        QueryScope scope = query.scope(ByteSizeValue.ofMb(8).getBytes(), null);
        QueryScope.Lease lease = scope.tryAcquire();
        long others = ByteSizeValue.ofKb(64).getBytes();
        request.addEstimateBytesAndMaybeBreak(others, "another query");
        assertThat(scope.usedBytes(), equalTo(0L));

        QueryScope.DriverAllocation allocation = scope.newDriverAllocation(new LocalCircuitBreaker.SizeSettings(1024, 4096));
        assertThat(allocation.blockFactory().parent(), sameInstance(scope.blockFactory()));

        LongBlock block;
        try (LongBlock.Builder builder = allocation.blockFactory().newLongBlockBuilder(2000)) {
            for (int i = 0; i < 2000; i++) {
                builder.appendLong(i);
            }
            block = builder.build();
        }
        LongArray array = allocation.bigArrays().newLongArray(5000, false);
        long live = block.ramBytesUsed() + array.ramBytesUsed();
        assertThat("the query holds the live bytes and the driver's reserve", scope.usedBytes(), greaterThan(live - 1));
        assertThat("the request holds what the query does and what the other does", request.getUsed(), equalTo(scope.usedBytes() + others));
        assertThat("the scope's breaker is the query's", scope.breaker(), sameInstance(query.part().breaker()));
        assertThat("and its factory", scope.blockFactory(), sameInstance(query.factory()));
        assertThat(scope.rootView(), sameInstance(scope.breaker()));

        // the block is handed on: it now releases against the query's factory, from any thread, after the driver closed
        block.allowPassingToDifferentDriver();
        assertThat(block.blockFactory(), sameInstance(scope.blockFactory()));
        allocation.close();
        assertThat("the driver's reserve chunk went back, the live bytes stay", scope.usedBytes(), equalTo(live));
        assertThat(request.getUsed(), equalTo(live + others));
        block.close();
        array.close();
        assertThat(scope.usedBytes(), equalTo(0L));
        assertThat("only the other query's bytes are left", request.getUsed(), equalTo(others));
        request.addWithoutBreaking(-others);
        lease.close();
        assertTrue(closed(scope));
        query.part().close();
        assertThat(request.getUsed(), equalTo(0L));
    }

    public void testCloseListenerRunsInlineOnceClosed() {
        QueryScope scope = newScope(blockFactory(), ByteSizeValue.ofMb(1).getBytes(), null, new ArrayList<>());
        scope.tryAcquire().close();
        PlainActionFuture<Void> late = new PlainActionFuture<>();
        scope.addCloseListener(late);
        assertTrue(late.isDone());
        scope.addCloseListener(ActionListener.noop());
    }
}
