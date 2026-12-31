/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.spill.FramedRunLayout;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.spi.SpillLimitExceededException;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.MockBlockFactory;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.hamcrest.Matcher;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.compute.operator.topn.TopNEncoder.DEFAULT_UNSORTABLE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * The value run of {@link TopNOperator}: under a budget every page crosses, the values of the rows kept go to segments
 * from the second page on, as the rows are kept, the rows evicted leave dead bytes that a compaction reclaims, and the
 * output is the resident run's, page for page and row for row, the values read back in physical order and returned in
 * the sort's.
 */
public class TopNOperatorSpillTests extends ComputeTestCase {

    /** The most rows {@link #runAndCompare} puts into an input page. */
    private static final int MAX_INPUT_PAGE_ROWS = 1_000;

    private TestThreadPool threadPool;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopThreadPool() throws Exception {
        // the scopes' spilled data goes on the pool, before the pool stops
        closeSpillingScopes();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    /**
     * An eviction-heavy stream: many more rows than are kept, so the dead bytes outgrow the live ones and the lane
     * compacts, more than once.
     */
    public void testEvictionsCompactAndTheOrderIsExact() throws Exception {
        int rows = between(20_000, 40_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 100, 500);
        int topCount = between(500, 1_500);
        TopNOperatorStatus status = runAndCompare(keys, values, topCount, randomBoolean(), between(100, 1_000), null);
        assertThat(status.rowsSpilled(), greaterThan((long) topCount));
        assertThat("the dead bytes were reclaimed", status.compactions(), greaterThan(0));
        assertThat(status.spill().spillRuns(), greaterThan(status.compactions()));
        assertThat(status.spill().readBackBytes(), greaterThan(0L));
    }

    /**
     * Keys from a tiny domain: the rows tie on the key and the resident run's tie order is the spilling run's.
     */
    public void testTiesKeepTheirOrder() throws Exception {
        int rows = between(1_000, 5_000);
        long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
            keys[i] = between(0, 3);
        }
        BytesRef[] values = randomValues(rows, 10, 100);
        TopNOperatorStatus status = runAndCompare(keys, values, between(10, 200), randomBoolean(), between(10, 500), null);
        assertThat(status.rowsSpilled(), greaterThan(0L));
    }

    /**
     * Rows inserted from the worst key to the best, so that each one enters and the physical order of the values is
     * the reverse of the output's: the gather reads in the one and returns in the other.
     */
    public void testPhysicalOrderIsNotTheOutputOrder() throws Exception {
        int rows = between(2_000, 5_000);
        long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
            keys[i] = rows - i;
        }
        BytesRef[] values = randomValues(rows, 10, 100);
        TopNOperatorStatus status = runAndCompare(keys, values, between(100, 1_000), true, between(10, 500), null);
        // the policy is read between pages: the rows the first page pushed out again never saw the lane
        assertThat("every row entered the heap", status.rowsSpilled(), greaterThanOrEqualTo((long) rows - MAX_INPUT_PAGE_ROWS));
    }

    /**
     * Values a value run would free too little of the heap by taking, as narrow as the document reference a fetch plan
     * sorts with: under a budget every page crosses the operator arms no run, asks the store for nothing and answers as
     * the resident run does.
     */
    public void testNarrowValuesStayResident() throws Exception {
        int rows = between(2_000, 5_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 0, 12);
        TopNOperatorStatus status = runAndCompare(keys, values, between(10, 2_000), randomBoolean(), between(10, 500), null, equalTo(0));
        assertThat(status.rowsSpilled(), equalTo(0L));
        assertThat(status.spill().spillRuns(), equalTo(0));
    }

    /**
     * Values larger than a segment's chunk, which span chunks in the run.
     */
    public void testLargeValues() throws Exception {
        int rows = between(10, 30);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, TopNValueStore.CHUNK_BYTES + 1, 4 * TopNValueStore.CHUNK_BYTES);
        TopNOperatorStatus status = runAndCompare(keys, values, between(3, 5), randomBoolean(), between(1, 10), null);
        assertThat(status.rowsSpilled(), greaterThan(0L));
        assertThat(status.spill().readBackBytes(), greaterThan((long) TopNValueStore.CHUNK_BYTES));
    }

    /**
     * A store too small for the compaction's new segment next to the old ones: the compaction fails, the rows keep
     * their pointers and the output is still exact.
     */
    public void testACompactionThatDoesNotFitFailsCleanly() throws Exception {
        int topCount = 1_000;
        int valueLength = 300;
        int rows = 2_300;
        long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
            keys[i] = rows - i;
        }
        BytesRef[] values = new BytesRef[rows];
        for (int i = 0; i < rows; i++) {
            values[i] = new BytesRef(randomByteArrayOfLength(valueLength));
        }
        // the live values are 300 KB, the dead ones outgrow them past two thousand rows, and the compaction's copy of
        // the live values would take the store past its limit
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            ByteSizeValue.ofKb(800).getBytes(),
            "test.spill",
            new Random(randomLong())
        );
        List<Page> expected = runResident(keys, values, topCount, true, 100, null);
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(topCount, true, 100, null).get(ctx);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input(ctx.blockFactory(), keys, values, 100)).run(op);
            try {
                assertRows(expected, actual);
                assertThat(op.valueStore(), not(nullValue()));
                assertThat("the compaction was refused", op.valueStore().compactionsFailed(), equalTo(1));
                assertThat(op.valueStore().compactions(), equalTo(0));
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The values of a heap of more rows than a segment takes records go to the lane over as many segments as that
     * takes, a segment's worth a page: the breaker has no room for an index entry past the ones a segment's writer
     * does not check, so one more record in any segment would have failed its run, and the query with it.
     */
    public void testAHandOverOfMoreRowsThanASegmentTakes() throws Exception {
        int segmentRecords = 64 << between(0, 2);
        int rows = 2_000;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 100, 400);
        boolean asc = randomBoolean();
        // every row is kept, and the heap holds 500 when its values are handed over, at the second page
        SegmentRun run = runWithNoRoomForAnIndex(keys, values, rows, asc, 500, segmentRecords);
        assertThat("more rows went to the lane than a segment takes", run.status.rowsSpilled(), greaterThan((long) segmentRecords));
        assertThat("no segment took more than its records", run.status.rowsSpilled() % segmentRecords, equalTo(0L));
        assertThat(
            "a segment for every lot of them",
            (long) run.status.spill().spillRuns(),
            equalTo(run.status.rowsSpilled() / segmentRecords)
        );
        assertThat("no index entry asked for room", run.refused, equalTo(0));
    }

    /**
     * The segment a compaction writes takes every live value, more than a lane's segment takes records: its index past
     * those is a charge that can be refused, and is here. The compaction fails, the rows keep their pointers, the
     * operator goes on and the output is exact.
     */
    public void testACompactionRefusedItsIndexLeavesTheRowsWhereTheyWere() throws Exception {
        int segmentRecords = 64 << between(0, 2);
        int topCount = 1_000;
        int rows = 2_300;
        long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
            keys[i] = rows - i;
        }
        // ascending over descending keys: every row evicts one, and past two thousand rows the dead values outgrow
        // the live ones, a few hundred of which have gone to the lane, a segment's worth a page
        SegmentRun run = runWithNoRoomForAnIndex(keys, randomValues(rows, 300, 300), topCount, true, 100, segmentRecords);
        assertThat("the compaction was refused", run.compactionsFailed, equalTo(1));
        assertThat("by the breaker, at its index", run.refused, equalTo(1));
        assertThat(run.status.compactions(), equalTo(0));
        assertThat("rows went to the lane after it", run.status.rowsSpilled(), greaterThan((long) segmentRecords));
    }

    /**
     * What {@link #runWithNoRoomForAnIndex} saw.
     *
     * @param refused the charges for a run's index the breaker refused
     */
    private record SegmentRun(TopNOperatorStatus status, int compactionsFailed, int refused) {}

    /**
     * Runs the operator under a budget of one byte with segments of {@code segmentRecords} records, over a breaker
     * that refuses every checked charge for the index of a run, and checks the output against the resident run's.
     */
    private SegmentRun runWithNoRoomForAnIndex(
        long[] keys,
        BytesRef[] values,
        int topCount,
        boolean asc,
        int inputPageRows,
        int segmentRecords
    ) throws Exception {
        List<Page> expected = runResident(keys, values, topCount, asc, 50, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking();
        NoRoomForAnIndex breaker = new NoRoomForAnIndex(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        MockBlockFactory node = new MockBlockFactory(BlockFactory.builder(bigArrays).breaker(breaker));
        try {
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(topCount, asc, 50, null).get(ctx);
            op.valueSegmentRecords(segmentRecords);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input(ctx.blockFactory(), keys, values, inputPageRows)).run(op);
            try {
                assertRows(expected, actual);
                return new SegmentRun((TopNOperatorStatus) op.status(), op.valueStore().compactionsFailed(), breaker.refused.get());
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
            node.ensureAllBlocksAreReleased();
            assertThat("everything went back", breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A breaker with no room for the index of a run: every charge for one that asks is refused, as it is on a node at
     * its limit, where what other charges give back meanwhile is taken by other queries. A run's writer asks only for
     * the entries past the ones it does not check, see {@link org.elasticsearch.compute.spill.FramedRunWriter}. Every
     * other charge goes to the breaker of the test.
     */
    private static final class NoRoomForAnIndex implements CircuitBreaker {
        private final CircuitBreaker delegate;
        final AtomicInteger refused = new AtomicInteger();

        NoRoomForAnIndex(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes > 0 && label.startsWith("spill run index")) {
                refused.incrementAndGet();
                throw new CircuitBreakingException("no room for [" + label + "]", bytes, getLimit(), getDurability());
            }
            delegate.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            delegate.addWithoutBreaking(bytes);
        }

        @Override
        public long getUsed() {
            return delegate.getUsed();
        }

        @Override
        public long getLimit() {
            return delegate.getLimit();
        }

        @Override
        public double getOverhead() {
            return delegate.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return delegate.getTrippedCount();
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public Durability getDurability() {
            return delegate.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            delegate.setLimitAndOverhead(limit, overhead);
        }
    }

    /**
     * The parallel variant: every worker spills into its lane of the shared store, and the merge gathers across them.
     */
    public void testParallelWorkersSpill() throws Exception {
        int rows = between(10_000, 30_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 10, 200);
        var parallel = new TopNOperator.ParallelWorkerConfig(threadPool.executor(ThreadPool.Names.SEARCH), between(1, 4), 4, 100);
        runAndCompare(keys, values, between(100, 1_000), randomBoolean(), between(100, 1_000), parallel);
    }

    /**
     * Closed with a gather in flight, as a cancelled driver closes it: the read lands into nothing and everything
     * borrowed goes back. The values are wider than a reader's window, so that every page's gather reads the store.
     */
    public void testCloseWithAGatherInFlightReleasesEverything() throws Exception {
        int rows = between(6, 12);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 3 * TopNValueStore.CHUNK_BYTES, 4 * TopNValueStore.CHUNK_BYTES);
        // every row is kept: none is evicted, so no compaction takes the lane away from a row, each goes to it as it
        // is admitted and each page of the output needs a read
        int topCount = rows;
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> output = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.executor(ThreadPool.Names.SEARCH));
            TopNOperator op = factory(topCount, true, 1, null).get(ctx);
            // three pages or more: the policy arms the run before the second and switches before the third
            List<Page> input = input(ctx.blockFactory(), keys, values, between(1, 2));
            int rounds = 0;
            for (Page page : input) {
                while (op.needsInput() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(100_000));
                    if (op.isBlocked().listener().isDone() == false) {
                        awaitHeld(store);
                        assertTrue("blocked on a held completion", store.releaseRandom());
                    }
                }
                op.addInput(page);
            }
            op.finish();
            Page first = null;
            while (first == null) {
                assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(100_000));
                if (op.isBlocked().listener().isDone() == false) {
                    awaitHeld(store);
                    assertTrue("blocked on a held completion", store.releaseRandom());
                    continue;
                }
                first = op.getOutput();
            }
            output.add(first);
            assertThat(first.getPositionCount(), equalTo(1));
            // the next page's gather is issued and its read held by the store
            boolean gatherInFlight = false;
            while (op.isFinished() == false) {
                Page next = op.getOutput();
                if (next != null) {
                    output.add(next);
                    continue;
                }
                if (op.isBlocked().listener().isDone() == false) {
                    gatherInFlight = true;
                    break;
                }
            }
            assertTrue("a gather is held by the store", gatherInFlight);
            op.close();
            ctx.finish();
            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
            ctx.waitForAsyncActions(quiet);
            releaseUntilDone(store, quiet);
        } finally {
            Releasables.close(output);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * The parallel variant over a store that holds every completion: the workers' lanes take pages without the
     * operator's say and the merge target may be fed while its lane has no writer, so rows stay resident until the
     * lane is ready and the merged result mixes resident and spilled rows. The output is the resident run's.
     */
    public void testParallelWorkersWithADelayedStore() throws Exception {
        int rows = between(5_000, 10_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 10, 100);
        int topCount = between(100, 500);
        int pageRows = between(10, 100);
        var parallel = new TopNOperator.ParallelWorkerConfig(threadPool.executor(ThreadPool.Names.SEARCH), between(1, 4), 4, 100);
        List<Page> expected = runResident(keys, values, topCount, true, pageRows, parallel);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> output = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.executor(ThreadPool.Names.GENERIC));
            Operator op = factory(topCount, true, pageRows, parallel).get(ctx);
            try {
                List<Page> input = input(ctx.blockFactory(), keys, values, between(10, 100));
                int rounds = 0;
                for (Page page : input) {
                    while (op.needsInput() == false) {
                        assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(1_000_000));
                        nudge(store, op);
                    }
                    op.addInput(page);
                    op = op.tryPromote(ctx);
                }
                assertThat("the operator was promoted", op, instanceOf(ParallelTopNOperator.class));
                op.finish();
                while (op.isFinished() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(1_000_000));
                    if (op.isBlocked().listener().isDone() == false) {
                        nudge(store, op);
                        continue;
                    }
                    Page page = op.getOutput();
                    if (page != null) {
                        output.add(page);
                    }
                }
            } finally {
                op.close();
            }
            ctx.finish();
            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
            ctx.waitForAsyncActions(quiet);
            releaseUntilDone(store, quiet);
            assertThat("the run spilled", store.operationsAccepted(), greaterThan(0));
            assertRows(expected, output);
        } finally {
            Releasables.close(output);
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * Closed with appends in flight, as a cancelled driver closes it: the abort fails what the codec still holds, the
     * driver's wait for the appends ends and what they held goes back. The values fill a chunk each, so that the codec
     * parks on the store holding the chunks and the appends are still in flight at the close.
     */
    public void testCloseWithAppendsInFlightReleasesEverything() throws Exception {
        int rows = between(6, 12);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, TopNValueStore.CHUNK_BYTES, 2 * TopNValueStore.CHUNK_BYTES);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.executor(ThreadPool.Names.SEARCH));
            TopNOperator op = factory(between(3, 5), true, 1, null).get(ctx);
            // three pages or more: the policy arms the run before the second and switches before the third
            List<Page> input = input(ctx.blockFactory(), keys, values, between(1, 2));
            int rounds = 0;
            for (Page page : input) {
                while (op.needsInput() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(100_000));
                    if (op.isBlocked().listener().isDone() == false) {
                        awaitHeld(store);
                        assertTrue("blocked on a held completion", store.releaseRandom());
                    }
                }
                op.addInput(page);
            }
            assertThat("values went to the lane", ((TopNOperatorStatus) op.status()).rowsSpilled(), greaterThan(0L));
            awaitHeld(store);
            op.close();
            ctx.finish();
            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
            ctx.waitForAsyncActions(quiet);
            releaseUntilDone(store, quiet);
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * With a store that holds every completion, the operator reports blocked rather than spinning, and the output is
     * still exact.
     */
    public void testADelayedStoreBlocksTheOperator() throws Exception {
        int rows = between(500, 3_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 10, 100);
        int topCount = between(50, 300);
        int pageRows = between(5, 50);
        List<Page> expected = runResident(keys, values, topCount, true, pageRows, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> output = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, threadPool.executor(ThreadPool.Names.SEARCH));
            try (TopNOperator op = factory(topCount, true, pageRows, null).get(ctx)) {
                List<Page> input = input(ctx.blockFactory(), keys, values, between(10, 100));
                int rounds = 0;
                for (Page page : input) {
                    while (op.needsInput() == false) {
                        assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(100_000));
                        if (op.isBlocked().listener().isDone() == false) {
                            awaitHeld(store);
                            assertTrue("blocked on a held completion", store.releaseRandom());
                        }
                    }
                    op.addInput(page);
                }
                op.finish();
                while (op.isFinished() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(100_000));
                    if (op.isBlocked().listener().isDone() == false) {
                        awaitHeld(store);
                        assertTrue("blocked on a held completion", store.releaseRandom());
                        continue;
                    }
                    Page page = op.getOutput();
                    if (page != null) {
                        output.add(page);
                    }
                }
                assertThat(((TopNOperatorStatus) op.status()).rowsSpilled(), greaterThan(0L));
            }
            ctx.finish();
            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
            ctx.waitForAsyncActions(quiet);
            releaseUntilDone(store, quiet);
            assertRows(expected, output);
        } finally {
            Releasables.close(output);
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * Wide values under a node breaker that holds a few pages of them but not the whole top-N: each page's gather takes
     * the rows the jumbo bound allows and no more, so the breaker never trips, where a gather of the page's count of
     * rows at once would.
     */
    public void testWideValuesAreGatheredOnePageAtATime() throws Exception {
        int rows = 128;
        int valueLength = 64 * 1024;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, valueLength, valueLength);
        int topCount = 64;
        long jumboPageBytes = 2L * valueLength;
        List<Page> expected = runResident(keys, values, topCount, true, topCount, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            // the top-N's values are 4 MB, which a gather of all of them would charge at once; a page's worth and the
            // reader's window fit
            BlockFactory node = blockFactory(ByteSizeValue.ofMb(2));
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(topCount, true, topCount, jumboPageBytes, null).get(ctx);
            // the input is built apart from the node breaker, which is to account the operator's own state alone
            List<Page> input = input(blockFactory(), keys, values, 8);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input).run(op);
            try {
                assertThat("the run spilled", ((TopNOperatorStatus) op.status()).rowsSpilled(), greaterThan(0L));
                assertRows(expected, actual);
                assertThat(node.breaker().getTrippedCount(), equalTo(0L));
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * A sibling tightens the shared competitive bound after the spilled result's first page: the rows the bound has come
     * to dominate are dropped before the next gather, as the resident result drops them, and nothing is read for them.
     */
    public void testSpilledResultDropsDominatedRowsBetweenPages() throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            BlockFactory siblingFactory = blockFactory();
            DriverContext siblingCtx = new DriverContext(siblingFactory.bigArrays(), siblingFactory, null);
            SharedMinCompetitive.Supplier minCompetitive = new SharedMinCompetitive.Supplier(
                siblingFactory.breaker(),
                List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE, false, false))
            );
            // the best four by descending key, two to an output page
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                4,
                List.of(ElementType.LONG, ElementType.BYTES_REF),
                List.of(TopNEncoder.DEFAULT_SORTABLE, DEFAULT_UNSORTABLE),
                List.of(new TopNOperator.SortOrder(0, false, false)),
                2,
                Long.MAX_VALUE,
                TopNOperator.InputOrdering.NOT_SORTED,
                minCompetitive
            );
            try (
                SharedMinCompetitive held = minCompetitive.get();
                TopNOperator spilling = factory.get(ctx);
                TopNOperator sibling = factory.get(siblingCtx)
            ) {
                // three pages: the policy switches before the second
                for (Page page : input(ctx.blockFactory(), new long[] { 100, 90, 80, 70, 60, 50 }, randomValues(6, 200, 200), 2)) {
                    assertTrue(spilling.needsInput());
                    spilling.addInput(page);
                }
                spilling.finish();
                assertThat(((TopNOperatorStatus) spilling.status()).rowsSpilled(), equalTo(4L));

                Page first = spilling.getOutput();
                assertNotNull("the store completes inline", first);
                try {
                    LongBlock firstKeys = first.getBlock(0);
                    assertThat(first.getPositionCount(), equalTo(2));
                    assertThat(firstKeys.getLong(0), equalTo(100L));
                    assertThat(firstKeys.getLong(1), equalTo(90L));
                } finally {
                    first.releaseBlocks();
                }
                long readForTheFirstPage = ((TopNOperatorStatus) spilling.status()).spill().readBackBytes();
                assertThat("two values of 200 bytes", readForTheFirstPage, greaterThanOrEqualTo(400L));

                // the sibling's worst kept row is 95: the rows of 80 and 70 no longer compete
                for (Page page : input(siblingFactory, new long[] { 200, 190, 180, 95 }, randomValues(4, 200, 200), 4)) {
                    sibling.addInput(page);
                }
                assertNull(spilling.getOutput());
                assertTrue(spilling.isFinished());
                assertThat(((TopNOperatorStatus) spilling.status()).spill().readBackBytes(), equalTo(readForTheFirstPage));
            }
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * A query that may spill and stays clear of its budget: the operator makes neither a store nor a lane, asks the
     * store for nothing, and its rows are those of an operator that never spills.
     */
    public void testNoValueRunFarFromTheBudget() throws Exception {
        int rows = between(1_000, 3_000);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 100, 500);
        int topCount = between(100, 1_000);
        int pageRows = between(10, 500);
        List<Page> expected = runResident(keys, values, topCount, true, pageRows, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> output = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            try (TopNOperator op = factory(topCount, true, pageRows, null).get(ctx)) {
                for (Page page : input(ctx.blockFactory(), keys, values, inputPageRows(rows))) {
                    assertTrue(op.needsInput());
                    op.addInput(page);
                }
                assertThat(op.valueStore(), nullValue());
                for (TopNRow row : op.inputQueue) {
                    assertSame(TopNRow.class, row.getClass());
                }
                op.finish();
                Page page;
                while ((page = op.getOutput()) != null) {
                    output.add(page);
                }
                assertTrue(op.isFinished());
                assertThat(op.valueStore(), nullValue());
                assertThat(((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            }
            assertThat(store.operationsAccepted(), equalTo(0));
            assertRows(expected, output);
        } finally {
            Releasables.close(output);
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The rows are plain rows until the switch. At the switch those in the heap are replaced, each in its slot, by rows
     * that point into a segment, and the rows admitted from then on are of that kind.
     */
    public void testTheSwitchReplacesTheRowsOfTheHeap() throws Exception {
        int topCount = between(8, 64);
        int rows = 3 * topCount;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 100, 300);
        List<Page> expected = runResident(keys, values, topCount, true, topCount, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> output = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            try (TopNOperator op = factory(topCount, true, topCount, null).get(ctx)) {
                List<Page> input = input(ctx.blockFactory(), keys, values, topCount);
                assertThat(input.size(), equalTo(3));
                op.addInput(input.get(0));
                assertThat("the policy is read before a page, and the heap was empty then", op.valueStore(), nullValue());
                assertThat(op.inputQueue.size(), equalTo(topCount));
                for (TopNRow row : op.inputQueue) {
                    assertSame(TopNRow.class, row.getClass());
                }

                assertTrue(op.needsInput());
                op.addInput(input.get(1));
                assertThat(op.valueStore(), not(nullValue()));
                assertThat(op.inputQueue.size(), equalTo(topCount));
                for (TopNRow row : op.inputQueue) {
                    assertTrue("the store completes inline, so no row waits for the lane", SpillableTopNRow.spilled(row));
                    assertThat(row.values, nullValue());
                }
                assertThat(((TopNOperatorStatus) op.status()).rowsSpilled(), greaterThanOrEqualTo((long) topCount));

                assertTrue(op.needsInput());
                op.addInput(input.get(2));
                op.finish();
                while (op.isFinished() == false) {
                    Page page = op.getOutput();
                    assertNotNull("the store completes inline", page);
                    output.add(page);
                }
            }
            assertRows(expected, output);
        } finally {
            Releasables.close(output);
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The backstop of a policy that is read between pages: with a run armed and the budget not crossed, a row far wider
     * than the rows before it trips the node's breaker. The heap's values go to the lane there and then, the row fits
     * after them, and the query does not fail.
     */
    public void testABreakerTripSwitchesAnArmedRun() throws Exception {
        // 6 MB of values in rows of 4 KB, every one kept, then one row of 1 MB, which the ascending keys put last and in
        // a page of its own
        int narrowRows = 1_500;
        long[] keys = new long[narrowRows + 1];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i;
        }
        BytesRef[] values = randomValues(narrowRows + 1, 4 * 1024, 4 * 1024);
        values[narrowRows] = new BytesRef(randomByteArrayOfLength(1024 * 1024));
        int topCount = narrowRows + 1;
        List<Page> expected = runResident(keys, values, topCount, true, 50, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            // the rows before the wide one and the run's writer come to 7.7 MB. The run is armed past 5.5 MB, half the
            // budget, and the policy does not switch before 11 MB less a page, the wide row's included; the node holds
            // 0.7 MB more than the rows before the wide one, which is room to move them and none for the wide one
            BlockFactory node = blockFactory(ByteSizeValue.ofKb(8 * 1024 + 100));
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofMb(11), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(topCount, true, 50, null).get(ctx);
            // the input is built apart from the node breaker, which is to account the operator's own state alone
            List<Page> input = input(blockFactory(), keys, values, 50);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input).run(op);
            try {
                assertThat("the wide row tripped the breaker", node.breaker().getTrippedCount(), equalTo(1L));
                assertThat("every row went to the lane", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(narrowRows + 1L));
                assertRows(expected, actual);
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    // ---- the runs

    /**
     * Rows of one width fill the node, so the row that trips finds less room than the values of any row take: the
     * heap's values can leave only if their bytes are moved, not charged a second time on the way. The driver allocates
     * as the planner's does for a Top-N, through a local breaker over the query's, here with no reserve of its own so
     * that what is free at the trip is known to be under one row's values.
     */
    public void testABreakerTripSwitchesAnArmedRunOfRowsOfOneWidth() throws Exception {
        int rows = 2_200;
        long[] keys = new long[rows];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i;
        }
        BytesRef[] values = randomValues(rows, 4 * 1024, 4 * 1024);
        List<Page> expected = runResident(keys, values, rows, true, 50, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            // the run is armed past 5.5 MB, half the budget, and the policy does not switch before 11 MB less a page;
            // the node is full at 8.1 MB, with some 1,600 of the rows and the run's writer
            BlockFactory node = blockFactory(ByteSizeValue.ofKb(8 * 1024 + 100));
            QueryScope scope = QueryScope.create(
                "rows-of-one-width",
                node,
                ByteSizeValue.ofMb(11).getBytes(),
                0,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                ignored -> {}
            );
            QueryScope.Lease lease = scope.tryAcquire();
            LocalCircuitBreaker.SizeSettings noReserve = new LocalCircuitBreaker.SizeSettings(0, 0);
            LocalCircuitBreaker local = new LocalCircuitBreaker(node.breaker(), 0, 0);
            try {
                DriverContext ctx = new DriverContext(node.bigArrays(), node.newChildFactory(local), noReserve, "top-n", scope);
                TopNOperator op = factory(rows, true, 50, null).get(ctx);
                // the input is built apart from the node breaker, which is to account the operator's own state alone
                List<Page> input = input(blockFactory(), keys, values, 50);
                List<Page> actual = new TestDriverRunner().builder(ctx).input(input).run(op);
                try {
                    assertThat("a row tripped the breaker", node.breaker().getTrippedCount(), equalTo(1L));
                    assertThat("every row went to the lane", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo((long) rows));
                    assertRows(expected, actual);
                } finally {
                    Releasables.close(actual);
                }
            } finally {
                local.close();
                PlainActionFuture<Void> closed = new PlainActionFuture<>();
                scope.addCloseListener(closed);
                lease.close();
                closed.get(30, TimeUnit.SECONDS);
            }
        } finally {
            Releasables.close(expected);
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The store refuses the run's headroom, the writer of its first segment: the run never switches, every value stays
     * in memory and the query answers as one that never spills, the refusal being no failure of a query that fits.
     */
    public void testAHeadroomRefusedByTheStoreStillAnswersResident() throws Exception {
        int rows = between(300, 900);
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 200, 400);
        List<Page> expected = runResident(keys, values, rows, true, 100, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        store.setFailureInjection(op -> op.equals("createWriter") ? new IOException("no room for a writer") : null);
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(rows, true, 100, null).get(ctx);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input(ctx.blockFactory(), keys, values, 100)).run(op);
            try {
                assertNotNull("a run was armed", op.valueStore());
                assertThat("the writer was asked for", store.operationsAccepted(), greaterThan(0));
                assertThat("nothing went to the store", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
                assertRows(expected, actual);
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The breaker refuses the run's headroom: the node has no room for the writer's buffers when the run is armed. The
     * rows that follow fit, nothing is spilled, and the query answers.
     */
    public void testAHeadroomRefusedByTheBreakerStillAnswersResident() throws Exception {
        int rows = 1_500;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 4 * 1024, 4 * 1024);
        long nodeLimit = ByteSizeValue.ofKb(6_000).getBytes();
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> expected = new ArrayList<>();
        List<Page> actual = new ArrayList<>();
        // the input is built apart from the node breaker, which is to account the operator's own state alone
        List<Page> input = input(blockFactory(), keys, values, 10);
        try {
            // the run is armed past 5.5 MB, half the budget, where the writer's 512 KB of buffers no longer fit under the
            // node's 6,000 KB
            BlockFactory node = blockFactory(ByteSizeValue.ofBytes(nodeLimit));
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofMb(11), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            int fed = 0;
            try (TopNOperator op = factory(rows, true, 10, null).get(ctx)) {
                for (int p = 0; p < input.size(); p++) {
                    // the feed stops well short of the limit: no row of the query trips the breaker
                    if (node.breaker().getUsed() > nodeLimit - ByteSizeValue.ofKb(150).getBytes()) {
                        break;
                    }
                    assertTrue(op.needsInput());
                    Page page = input.get(p);
                    input.set(p, null);
                    fed += page.getPositionCount();
                    op.addInput(page);
                }
                assertNotNull("a run was armed", op.valueStore());
                assertThat("only the headroom tripped the breaker", node.breaker().getTrippedCount(), equalTo(1L));
                assertThat("nothing went to the store", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
                op.finish();
                Page page;
                while ((page = op.getOutput()) != null) {
                    // copied out of the node's breaker, which has no room for the output next to the heap
                    actual.addAll(BlockTestUtils.deepCopyOf(List.of(page), TestBlockFactory.getNonBreakingInstance()));
                    page.releaseBlocks();
                }
                assertTrue(op.isFinished());
            }
            expected.addAll(runResident(Arrays.copyOf(keys, fed), Arrays.copyOf(values, fed), rows, true, 10, null));
            assertRows(expected, actual);
        } finally {
            Releasables.close(expected);
            Releasables.close(actual);
            for (Page page : input) {
                if (page != null) {
                    page.releaseBlocks();
                }
            }
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * A run that was armed and never switched, the budget never being crossed, asks nothing more of the store at the
     * finish than to drop the writer it did not use: the store here completes nothing by itself, not even the writer's
     * creation, and the output is all there without one completion being released. No run is reported.
     */
    public void testAnArmedRunThatNeverSwitchedDoesNotWaitForTheStore() throws Exception {
        runArmedNeverSwitched(MemorySpillStore.Completion.DEFERRED, false);
    }

    /**
     * The same with a store that has the writer in hand and fails whatever it is asked at the finish: every value is in
     * memory, so the query answers.
     */
    public void testAnArmedRunThatNeverSwitchedDoesNotDependOnTheStore() throws Exception {
        runArmedNeverSwitched(MemorySpillStore.Completion.INLINE, true);
    }

    private void runArmedNeverSwitched(MemorySpillStore.Completion completion, boolean failAtTheFinish) throws Exception {
        int rows = 1_000;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 1024, 1024);
        List<Page> expected = runResident(keys, values, rows, true, 100, null);
        MemorySpillStore store = new MemorySpillStore(
            completion,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> actual = new ArrayList<>();
        Set<String> asked = ConcurrentHashMap.newKeySet();
        AtomicBoolean failing = new AtomicBoolean();
        store.setFailureInjection(operation -> {
            asked.add(operation);
            return failing.get() ? new IOException("the disk is gone") : null;
        });
        try {
            // 1.2 MB of rows and half a megabyte of writer buffers under a budget of 2 MB: armed past 1 MB, never crossed
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofMb(2), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(rows, true, 100, null).get(ctx);
            try {
                for (Page page : input(ctx.blockFactory(), keys, values, 50)) {
                    assertTrue(op.needsInput());
                    op.addInput(page);
                }
                assertNotNull("a run was armed", op.valueStore());
                assertThat("the writer was asked for", store.operationsAccepted(), equalTo(1));
                failing.set(failAtTheFinish);
                op.finish();
                Page page;
                while ((page = op.getOutput()) != null) {
                    actual.add(page);
                }
                assertTrue("the output did not wait for the store", op.isFinished());
                assertRows(expected, actual);
                TopNOperatorStatus status = (TopNOperatorStatus) op.status();
                assertThat(status.rowsSpilled(), equalTo(0L));
                assertThat("no run is reported", status.spill().spillRuns(), equalTo(0));
                assertThat(status.spill().spilledBytes(), equalTo(0L));
            } finally {
                Releasables.close(actual);
                op.close();
                ctx.finish();
                PlainActionFuture<Void> quiet = new PlainActionFuture<>();
                ctx.waitForAsyncActions(quiet);
                releaseUntilDone(store, quiet);
            }
            assertThat("the unused writer is dropped, no more", asked, equalTo(Set.of("createWriter", "abort")));
            assertThat("nothing is left in the store", store.bytesInUse(), equalTo(0L));
        } finally {
            Releasables.close(expected);
            // the scopes' close and the shutdown are the test's own, not the operator's
            store.setFailureInjection(operation -> null);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * The third place a row can trip the breaker in the first regime: the heap is full and the row beats its top.
     * 1,400 rows of 4 KB fill the heap and arm a run, 200 more each replace the top, then a row of 1.5 MB with the best
     * key finds no room. The heap's values go to the lane and the wide row after them.
     */
    public void testABreakerTripOnARowThatEntersAFullHeap() throws Exception {
        int narrowRows = 1_600;
        int topCount = 1_400;
        long[] keys = new long[narrowRows + 1];
        for (int i = 0; i < keys.length; i++) {
            // ascending sort, descending input: every row beats every row before it
            keys[i] = 100_000 - i;
        }
        BytesRef[] values = randomValues(narrowRows + 1, 4 * 1024, 4 * 1024);
        values[narrowRows] = new BytesRef(randomByteArrayOfLength(1536 * 1024));
        List<Page> expected = runResident(keys, values, topCount, true, 100, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> actual = new ArrayList<>();
        // the input is built apart from the node breaker, which is to account the operator's own state alone
        List<Page> input = input(blockFactory(), keys, values, 50);
        try {
            // armed past 6 MB, which the full heap of 6.4 MB is; the policy would switch only past 12 MB less the page,
            // so it is the breaker, at 8.1 MB, that says no to the wide row
            BlockFactory node = blockFactory(ByteSizeValue.ofKb(8 * 1024 + 100));
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofMb(12), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            try (TopNOperator op = factory(topCount, true, 100, null).get(ctx)) {
                for (int p = 0; p < input.size(); p++) {
                    assertTrue(op.needsInput());
                    if (p == input.size() - 1) {
                        assertThat("the heap is full before the wide row", op.inputQueue.size(), equalTo(topCount));
                        assertThat("no trip before the wide row", node.breaker().getTrippedCount(), equalTo(0L));
                        assertThat(((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
                        assertNotNull("a run is armed", op.valueStore());
                    }
                    Page page = input.get(p);
                    input.set(p, null);
                    op.addInput(page);
                }
                assertThat("the wide row tripped the breaker", node.breaker().getTrippedCount(), equalTo(1L));
                assertThat(
                    "the heap and the wide row went to the lane",
                    ((TopNOperatorStatus) op.status()).rowsSpilled(),
                    equalTo(topCount + 1L)
                );
                op.finish();
                while (op.isFinished() == false) {
                    Page page = op.getOutput();
                    if (page != null) {
                        actual.add(page);
                    }
                }
            }
            assertRows(expected, actual);
        } finally {
            Releasables.close(expected);
            Releasables.close(actual);
            for (Page page : input) {
                if (page != null) {
                    page.releaseBlocks();
                }
            }
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The node's side of the question whether to arm: the query is far from its budget, and it is other queries that
     * hold half of the node's request breaker, a real one here, which reports its limit as a test's block factory's
     * does not. The operator arms a run, which it does not on a node with room; nothing is spilled, the budget being
     * far. A query that holds less than an operator has to hold to arm does not arm whatever the node's pressure.
     */
    public void testThePressureOfTheNodeArmsARun() throws Exception {
        assertFalse("a node with room", runOnANode(false, 0));
        assertTrue("a node half way to its limit", runOnANode(true, 0));
        assertFalse("too small a query to hold a heap that arms", runOnANode(true, ByteSizeValue.ofMb(64).getBytes()));
    }

    /**
     * Runs a Top-N over 1.2 MB of rows in a query that is a part of a scheduler over the node's request breaker, as a
     * compute's is, and returns whether it armed a value run.
     */
    private boolean runOnANode(boolean othersHoldHalf, long minSpillBytes) throws Exception {
        int rows = 1_000;
        long[] keys = uniqueKeys(rows);
        BytesRef[] values = randomValues(rows, 1024, 1024);
        List<Page> expected = runResident(keys, values, rows, true, 100, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        long limit = ByteSizeValue.ofMb(64).getBytes();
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
        CircuitBreaker request = service.getBreaker(CircuitBreaker.REQUEST);
        BlockFactory node = BlockFactory.builder(new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, service).withCircuitBreaking())
            .breaker(request)
            .build();
        QueryScheduler.QueryPart part = new QueryScheduler(System::nanoTime, request).part(new TaskId("coordinator", 1), 1);
        BlockFactory query = node.newQueryFactory(part.breaker(), part.bigArrays(node.bigArrays()));
        QueryScope scope = QueryScope.create("node", query, new QueryScope.Memory() {
            @Override
            public long usedBytes() {
                return part.memoryBytes();
            }

            @Override
            public long peakBytes() {
                return part.peakMemoryBytes();
            }
        }, ByteSizeValue.ofGb(1).getBytes(), minSpillBytes, store, EsExecutors.DIRECT_EXECUTOR_SERVICE, ignored -> {});
        QueryScope.Lease lease = scope.tryAcquire();
        LocalCircuitBreaker.SizeSettings reserve = new LocalCircuitBreaker.SizeSettings(4 * 1024, 16 * 1024);
        QueryScope.DriverAllocation allocation = scope.newDriverAllocation(reserve);
        long others = othersHoldHalf ? limit / 2 : 0;
        boolean armed;
        try {
            request.addEstimateBytesAndMaybeBreak(others, "other queries");
            DriverContext ctx = new DriverContext(allocation.bigArrays(), allocation.blockFactory(), reserve, "top-n", scope);
            TopNOperator op = factory(rows, true, 100, null).get(ctx);
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input(ctx.blockFactory(), keys, values, 50)).run(op);
            try {
                armed = op.valueStore() != null;
                assertThat("the budget is far", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
                assertThat("a run that is armed asks for its writer", store.operationsAccepted(), armed ? greaterThan(0) : equalTo(0));
                assertRows(expected, actual);
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            request.addWithoutBreaking(-others);
            allocation.close();
            PlainActionFuture<Void> closed = new PlainActionFuture<>();
            scope.addCloseListener(closed);
            lease.close();
            closed.get(30, TimeUnit.SECONDS);
            part.close();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
        assertThat("everything went back", request.getUsed(), equalTo(0L));
        return armed;
    }

    /**
     * The dead bytes outgrow the live ones in the last page: no compaction is started at the finish, where its only use
     * would be the output that follows, which would wait for every live value to be read and written once more.
     */
    public void testNoCompactionIsStartedAtTheFinish() throws Exception {
        int kept = between(100, 200);
        int rows = 4 * kept;
        long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
            // ascending sort, descending input: every row beats every row before it
            keys[i] = rows - i;
        }
        // of one width, so that the dead bytes equal the live ones after the second page and no compaction starts
        // there; after the last they are three times the live ones, 900 KB or more, well past a chunk
        BytesRef[] values = randomValues(rows, 3 * 1024, 3 * 1024);
        List<Page> expected = runResident(keys, values, kept, true, 50, null);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(kept, true, 50, null).get(ctx);
            // the run is armed and, the store completing inline, switches before the second page, which replaces the
            // heap once; the third replaces it twice more
            List<Page> input = new ArrayList<>();
            input.addAll(input(ctx.blockFactory(), Arrays.copyOfRange(keys, 0, 2 * kept), Arrays.copyOfRange(values, 0, 2 * kept), kept));
            input.addAll(
                input(ctx.blockFactory(), Arrays.copyOfRange(keys, 2 * kept, rows), Arrays.copyOfRange(values, 2 * kept, rows), 2 * kept)
            );
            assertThat(input.size(), equalTo(3));
            List<Page> actual = new TestDriverRunner().builder(ctx).input(input).run(op);
            try {
                TopNOperatorStatus status = (TopNOperatorStatus) op.status();
                assertThat("the heap at the switch and every row since went to the lane", status.rowsSpilled(), equalTo(4L * kept));
                assertThat(status.compactions(), equalTo(0));
                assertRows(expected, actual);
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The reserves of a driver's local breaker, over-reserve and maximum: none, {@link #spillingDriverContext}'s, and the
     * planner's defaults for a heap under 4 GB, under 8 GB and above.
     */
    private static final long[][] LOCAL_RESERVES = {
        { 0, 0 },
        { 4 * 1024, 16 * 1024 },
        { 8 * 1024, 512 * 1024 },
        { 128 * 1024, 2 * 1024 * 1024 },
        { 512 * 1024, 4 * 1024 * 1024 } };

    /**
     * The backstop with a codec that runs between pages only, as a codec pool that lags does: the values the trip hands
     * over free nothing while the page that tripped is still being read, so its next row trips as well, with whatever
     * the local breaker has in reserve. The rest of the page is parked, the operator is blocked and takes no input
     * until the codec has landed the values, and the query answers.
     */
    public void testATripAfterTheHandOverParksThePageUntilTheCodecLands() throws Exception {
        long[] reserve = randomFrom(LOCAL_RESERVES);
        TripRun run = runTrip(Codec.BETWEEN_PAGES, reserve[0], reserve[1], AtTheFirstWait.GO_ON);
        assertThat("the operator waited for the codec", run.waits, greaterThan(0));
    }

    /**
     * The hand-over is net zero on the node's breaker while it runs: with a codec that has not landed a byte of it, the
     * breaker stands over its limit by no more than the few bytes a row that the hand-over adds without a check, the
     * larger row and its entry in the run's index, and not by what the driver's local breaker would keep in reserve of
     * the values released, half a megabyte to four with the planner's settings.
     */
    public void testTheHandOverLeavesTheBreakerWhereItWas() throws Exception {
        long[] reserve = LOCAL_RESERVES[between(2, LOCAL_RESERVES.length - 1)];
        TripRun run = runTrip(Codec.BETWEEN_PAGES, reserve[0], reserve[1], AtTheFirstWait.GO_ON);
        // every row of the run, though the heap held some 1,900 of them at the trip
        long unchecked = 2_500 * (SpillableTopNRow.EXTRA_SHALLOW_SIZE + 2 * FramedRunLayout.INDEX_ENTRY_BYTES);
        assertThat("over the limit after the page that tripped", run.peakOverLimit, lessThanOrEqualTo(unchecked));
    }

    /**
     * The backstop with the codec on the driver's thread, under a driver: the values are landed as they are handed
     * over, and the query answers whatever the local breaker keeps in reserve.
     */
    public void testATripWithAnInlineCodecUnderTheLocalReserves() throws Exception {
        long[] reserve = randomFrom(LOCAL_RESERVES);
        runTrip(Codec.INLINE, reserve[0], reserve[1], AtTheFirstWait.GO_ON);
    }

    /**
     * A breaker's refusal that reaches the lane from the store's side fails the query as itself, a rejection the
     * client may retry, whether it is the failure of the record that met it or comes wrapped, as the failure of a
     * record that was queued behind that one or of a chunk the writer could not append.
     */
    public void testABreakerRefusalInTheStoreFailsTheQueryAsOne() throws Exception {
        MemorySpillStore store = valueStore(Long.MAX_VALUE);
        store.setFailureInjection(
            op -> op.equals("append") ? new CircuitBreakingException("no room for a chunk", CircuitBreaker.Durability.TRANSIENT) : null
        );
        Exception e = failedValueRun(store, randomBoolean() ? EsExecutors.DIRECT_EXECUTOR_SERVICE : threadPool.generic());
        assertThat(e, instanceOf(CircuitBreakingException.class));
        assertThat(e.getMessage(), equalTo("no room for a chunk"));
    }

    /**
     * So does the store's limit, met by a chunk of a value run: the query fails with the store's exception and its
     * status, not with what the stream or the writer wrapped it in, with the codec on the driver's thread and on a pool.
     */
    public void testTheStoresLimitFailsTheQueryAsItself() throws Exception {
        for (Executor codec : List.of(EsExecutors.DIRECT_EXECUTOR_SERVICE, threadPool.generic())) {
            // the values are megabytes: the limit is passed while the pages come in
            Exception e = failedValueRun(valueStore(ByteSizeValue.ofKb(between(1, 512)).getBytes()), codec);
            assertThat(e.toString(), e, instanceOf(SpillLimitExceededException.class));
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.INSUFFICIENT_STORAGE));
        }
    }

    /**
     * And a pool with no room for the codec: the query fails with the rejection, which the client may retry, not with
     * the writer's note of an earlier failure around it.
     */
    public void testARejectedCodecTaskFailsTheQueryAsARejection() throws Exception {
        AtomicInteger room = new AtomicInteger(between(0, 3));
        Exception e = failedValueRun(valueStore(Long.MAX_VALUE), task -> {
            if (room.getAndDecrement() == 0) {
                throw new EsRejectedExecutionException("no room for the codec");
            }
            task.run();
        });
        assertThat(e.toString(), e, instanceOf(EsRejectedExecutionException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.TOO_MANY_REQUESTS));
    }

    private static MemorySpillStore valueStore(long limitBytes) {
        return new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, limitBytes, "test.spill", new Random(randomLong()));
    }

    /** What fails a Top-N that keeps every row and sends the values to a run over {@code store} from its first page on. */
    private Exception failedValueRun(MemorySpillStore store, Executor codec) throws Exception {
        int rows = between(2_000, 4_000);
        long[] keys = uniqueKeys(rows);
        // wide enough for the chunks of the lane's segment to reach the store while the pages come in
        BytesRef[] values = randomValues(rows, 1024, 2048);
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec);
            TopNOperator op = factory(rows, true, 50, null).get(ctx);
            List<Page> input = input(ctx.blockFactory(), keys, values, inputPageRows(rows));
            return expectThrows(Exception.class, () -> Releasables.close(new TestDriverRunner().builder(ctx).input(input).run(op)));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The backstop with the codec on a thread of its own, under a driver, which has to be woken when the codec has
     * landed what a parked page waits for.
     */
    public void testATripAfterTheHandOverWithACodecOnItsOwnThread() throws Exception {
        long[] reserve = randomFrom(LOCAL_RESERVES);
        runTrip(Codec.OWN_THREAD, reserve[0], reserve[1], AtTheFirstWait.GO_ON);
    }

    /**
     * The input ends while the rest of a page is parked: the operator is finished once, and its output takes the
     * parked rows up before it seals the lane, so none of them is lost.
     */
    public void testFinishWithTheRestOfAPageParked() throws Exception {
        // no reserve: the row after the hand-over finds none to draw on, so the page is parked for certain
        TripRun run = runTrip(Codec.BETWEEN_PAGES, 0, 0, AtTheFirstWait.FINISH);
        assertThat("the operator waited for the codec", run.waits, equalTo(1));
    }

    /**
     * The operator is closed while the rest of a page is parked, as on a failure elsewhere in the driver: the page's
     * blocks and everything else go back.
     */
    public void testCloseWithTheRestOfAPageParked() throws Exception {
        TripRun run = runTrip(Codec.BETWEEN_PAGES, 0, 0, AtTheFirstWait.CLOSE);
        assertThat("the operator waited for the codec", run.waits, equalTo(1));
    }

    private enum Codec {
        /** On the driver's thread, under a driver. */
        INLINE,
        /** On the test's thread and only between pages, the operator being fed by hand as a driver feeds it. */
        BETWEEN_PAGES,
        /** On a thread of its own, under a driver. */
        OWN_THREAD
    }

    /** What a run with the codec between pages does when the operator first refuses input. */
    private enum AtTheFirstWait {
        GO_ON,
        FINISH,
        CLOSE
    }

    /**
     * What a run of {@link #runTrip} saw.
     *
     * @param waits how often the operator refused input until the codec had run, blocked meanwhile
     * @param peakOverLimit the most the node's breaker stood over its limit after a page, the codec not having run
     */
    private record TripRun(int waits, long peakOverLimit) {}

    /**
     * Rows of one width fill the node until one trips its breaker, with a run armed: 2,500 rows of 4 KB in pages of
     * 500, every one kept, on a node that holds some 1,900 of them, the limit moved by a few KB so that the room left
     * at the trip varies. The driver allocates as the planner's does, through a local breaker over the query's. The
     * output is checked against the resident run's over the rows that were fed.
     */
    private TripRun runTrip(Codec codecMode, long overReserved, long maxOverReserved, AtTheFirstWait atTheFirstWait) throws Exception {
        int rows = 2_500;
        long[] keys = new long[rows];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i;
        }
        BytesRef[] values = randomValues(rows, 4 * 1024, 4 * 1024);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        ArrayDeque<Runnable> codecTasks = new ArrayDeque<>();
        Executor codec = switch (codecMode) {
            case INLINE -> EsExecutors.DIRECT_EXECUTOR_SERVICE;
            case BETWEEN_PAGES -> codecTasks::add;
            case OWN_THREAD -> threadPool.generic();
        };
        Runnable runCodec = () -> {
            Runnable task;
            while ((task = codecTasks.poll()) != null) {
                task.run();
            }
        };
        long nodeLimit = ByteSizeValue.ofKb(8 * 1024 + 100 + between(0, 11)).getBytes();
        int waits = 0;
        int fed = 0;
        boolean closed = false;
        long peakOverLimit = Long.MIN_VALUE;
        List<Page> expected = new ArrayList<>();
        try {
            // the run is armed past 5.5 MB, half the budget, and the policy does not switch before 11 MB less a page
            BlockFactory node = blockFactory(ByteSizeValue.ofBytes(nodeLimit));
            QueryScope scope = QueryScope.create("trip", node, ByteSizeValue.ofMb(11).getBytes(), 0, store, codec, ignored -> {});
            QueryScope.Lease lease = scope.tryAcquire();
            LocalCircuitBreaker.SizeSettings settings = new LocalCircuitBreaker.SizeSettings(overReserved, maxOverReserved);
            LocalCircuitBreaker local = new LocalCircuitBreaker(node.breaker(), overReserved, maxOverReserved);
            List<Page> actual = new ArrayList<>();
            // the input is built apart from the node breaker, which is to account the operator's own state alone
            List<Page> input = input(blockFactory(), keys, values, 500);
            try {
                DriverContext ctx = new DriverContext(node.bigArrays(), node.newChildFactory(local), settings, "top-n", scope);
                TopNOperator op = factory(rows, true, 50, null).get(ctx);
                switch (codecMode) {
                    case BETWEEN_PAGES -> {
                        try {
                            feed: for (int p = 0; p < input.size(); p++) {
                                while (op.needsInput() == false) {
                                    // each round returns what the lane had in flight, which the rows that follow get to use
                                    assertThat("a parked page makes progress", ++waits, lessThanOrEqualTo(rows));
                                    assertFalse("an operator that takes no input is blocked", op.isBlocked().listener().isDone());
                                    if (atTheFirstWait != AtTheFirstWait.GO_ON) {
                                        break feed;
                                    }
                                    runCodec.run();
                                    assertTrue("the codec landing the values wakes it", op.isBlocked().listener().isDone());
                                }
                                Page page = input.get(p);
                                input.set(p, null);
                                fed += page.getPositionCount();
                                op.addInput(page);
                                peakOverLimit = Math.max(peakOverLimit, node.breaker().getUsed() - nodeLimit);
                            }
                            if (atTheFirstWait == AtTheFirstWait.CLOSE) {
                                assertThat("the operator refused input", waits, equalTo(1));
                                closed = true;
                            } else {
                                op.finish();
                                while (op.isFinished() == false) {
                                    Page page = op.getOutput();
                                    if (page != null) {
                                        // copied out of the node's breaker, which does not hold the whole output
                                        actual.addAll(BlockTestUtils.deepCopyOf(List.of(page), TestBlockFactory.getNonBreakingInstance()));
                                        page.releaseBlocks();
                                    } else {
                                        runCodec.run();
                                    }
                                }
                            }
                        } finally {
                            op.close();
                            runCodec.run();
                            ctx.finish();
                            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
                            ctx.waitForAsyncActions(quiet);
                            runCodec.run();
                            quiet.get(30, TimeUnit.SECONDS);
                        }
                    }
                    case INLINE, OWN_THREAD -> {
                        fed = rows;
                        actual.addAll(new TestDriverRunner().builder(ctx).input(input).run(op));
                    }
                }
                assertThat("a row tripped the breaker", node.breaker().getTrippedCount(), greaterThanOrEqualTo(1L));
                if (closed == false) {
                    assertThat("every row went to the lane", ((TopNOperatorStatus) op.status()).rowsSpilled(), equalTo((long) fed));
                    expected.addAll(runResident(Arrays.copyOf(keys, fed), Arrays.copyOf(values, fed), rows, true, 50, null));
                    assertRows(expected, actual);
                }
            } finally {
                Releasables.close(actual);
                for (Page page : input) {
                    if (page != null) {
                        page.releaseBlocks();
                    }
                }
                local.close();
                PlainActionFuture<Void> scopeClosed = new PlainActionFuture<>();
                scope.addCloseListener(scopeClosed);
                lease.close();
                runCodec.run();
                scopeClosed.get(30, TimeUnit.SECONDS);
            }
            assertThat("everything went back", node.breaker().getUsed(), equalTo(0L));
        } finally {
            Releasables.close(expected);
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
        return new TripRun(waits, peakOverLimit);
    }

    /**
     * As {@link #runAndCompare(long[], BytesRef[], int, boolean, int, TopNOperator.ParallelWorkerConfig, Matcher)}, for
     * a run that has to spill.
     */
    private TopNOperatorStatus runAndCompare(
        long[] keys,
        BytesRef[] values,
        int topCount,
        boolean asc,
        int pageRows,
        @Nullable TopNOperator.ParallelWorkerConfig parallel
    ) throws Exception {
        return runAndCompare(keys, values, topCount, asc, pageRows, parallel, greaterThan(0));
    }

    /**
     * Runs the operator over the rows resident and under a budget of one byte, with an in-memory store that completes
     * inline, and checks the two outputs match row for row; returns the spilling run's status.
     *
     * @param storeOperations what the spilling run is to have asked of the store
     */
    private TopNOperatorStatus runAndCompare(
        long[] keys,
        BytesRef[] values,
        int topCount,
        boolean asc,
        int pageRows,
        @Nullable TopNOperator.ParallelWorkerConfig parallel,
        Matcher<Integer> storeOperations
    ) throws Exception {
        List<Page> expected = runResident(keys, values, topCount, asc, pageRows, parallel);
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            TopNOperator op = factory(topCount, asc, pageRows, parallel).get(ctx);
            List<Page> actual = new TestDriverRunner().builder(ctx)
                .input(input(ctx.blockFactory(), keys, values, inputPageRows(keys.length)))
                .run(op);
            try {
                assertThat("what the run asked of the store", store.operationsAccepted(), storeOperations);
                assertRows(expected, actual);
                return (TopNOperatorStatus) op.status();
            } finally {
                Releasables.close(actual);
            }
        } finally {
            Releasables.close(expected);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    private List<Page> runResident(
        long[] keys,
        BytesRef[] values,
        int topCount,
        boolean asc,
        int pageRows,
        @Nullable TopNOperator.ParallelWorkerConfig parallel
    ) {
        var blockFactory = blockFactory();
        DriverContext ctx = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        List<Page> input = input(blockFactory, keys, values, between(10, 1_000));
        List<Page> output = new TestDriverRunner().builder(ctx).input(input).run(factory(topCount, asc, pageRows, parallel).get(ctx));
        // the pages outlive the context's breaker checks: copy them out
        List<Page> copy = BlockTestUtils.deepCopyOf(output, TestBlockFactory.getNonBreakingInstance());
        Releasables.close(output);
        return copy;
    }

    private static TopNOperator.TopNOperatorFactory factory(
        int topCount,
        boolean asc,
        int pageRows,
        @Nullable TopNOperator.ParallelWorkerConfig parallel
    ) {
        return factory(topCount, asc, pageRows, Long.MAX_VALUE, parallel);
    }

    private static TopNOperator.TopNOperatorFactory factory(
        int topCount,
        boolean asc,
        int pageRows,
        long jumboPageBytes,
        @Nullable TopNOperator.ParallelWorkerConfig parallel
    ) {
        return new TopNOperator.TopNOperatorFactory(
            topCount,
            List.of(ElementType.LONG, ElementType.BYTES_REF),
            List.of(DEFAULT_UNSORTABLE, DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, asc, false)),
            pageRows,
            jumboPageBytes,
            TopNOperator.InputOrdering.NOT_SORTED,
            null,
            parallel
        );
    }

    /**
     * A page size that cuts {@code rows} into three pages or more: the spill policy is read between pages, so a run
     * that is to spill needs a page after the one that fills its heap.
     */
    private static int inputPageRows(int rows) {
        return between(Math.min(10, rows / 3), Math.min(MAX_INPUT_PAGE_ROWS, rows / 3));
    }

    private static List<Page> input(BlockFactory blockFactory, long[] keys, BytesRef[] values, int pageSize) {
        List<Page> pages = new ArrayList<>();
        for (int start = 0; start < keys.length; start += pageSize) {
            int end = Math.min(keys.length, start + pageSize);
            try (
                LongBlock.Builder keyBuilder = blockFactory.newLongBlockBuilder(end - start);
                BytesRefBlock.Builder valueBuilder = blockFactory.newBytesRefBlockBuilder(end - start)
            ) {
                for (int i = start; i < end; i++) {
                    keyBuilder.appendLong(keys[i]);
                    valueBuilder.appendBytesRef(values[i]);
                }
                pages.add(new Page(keyBuilder.build(), valueBuilder.build()));
            }
        }
        return pages;
    }

    private static void assertRows(List<Page> expected, List<Page> actual) {
        assertThat(rows(actual), equalTo(rows(expected)));
    }

    private static List<String> rows(List<Page> pages) {
        List<String> rows = new ArrayList<>();
        for (Page page : pages) {
            LongBlock keys = page.getBlock(0);
            BytesRefBlock values = page.getBlock(1);
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < page.getPositionCount(); p++) {
                rows.add(keys.getLong(p) + "|" + values.getBytesRef(p, scratch));
            }
        }
        return rows;
    }

    private static long[] uniqueKeys(int rows) {
        List<Long> keys = new ArrayList<>(rows);
        for (long i = 0; i < rows; i++) {
            keys.add(i);
        }
        Collections.shuffle(keys, random());
        long[] array = new long[rows];
        for (int i = 0; i < rows; i++) {
            array[i] = keys.get(i);
        }
        return array;
    }

    private static BytesRef[] randomValues(int rows, int minLength, int maxLength) {
        BytesRef[] values = new BytesRef[rows];
        for (int i = 0; i < rows; i++) {
            values[i] = new BytesRef(randomByteArrayOfLength(between(minLength, maxLength)));
        }
        return values;
    }

    /**
     * Moves a blocked operator along: a held completion is released when the store holds one, else the workers get a
     * moment.
     */
    private static void nudge(MemorySpillStore store, Operator op) throws Exception {
        if (store.heldOperations() > 0) {
            assertTrue(store.releaseRandom());
        } else if (op.isBlocked().listener().isDone() == false) {
            Thread.sleep(1);
        } else {
            Thread.yield();
        }
    }

    private static void awaitHeld(MemorySpillStore store) throws Exception {
        assertBusy(() -> assertThat("the store holds an operation", store.heldOperations(), greaterThan(0)));
    }

    /**
     * Releases what the store holds until {@code done} completes: an operation may still be on its way from a pool
     * thread when the store holds nothing, so the wait is a deadline rather than a number of rounds.
     */
    private static void releaseUntilDone(MemorySpillStore store, PlainActionFuture<Void> done) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (done.isDone() == false) {
            if (store.releaseAll() > 0) {
                continue;
            }
            assertTrue("the store's operations did not complete in time", System.nanoTime() < deadline);
            Thread.sleep(1);
        }
        done.get();
    }
}
