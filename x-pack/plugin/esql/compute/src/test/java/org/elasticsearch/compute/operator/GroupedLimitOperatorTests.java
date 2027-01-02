/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.spill.spi.SpillLimitExceededException;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.operator.blocksource.SequenceLongBlockSourceOperator;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.hamcrest.Matcher;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.LongStream;

import static org.elasticsearch.compute.operator.KeyedSpill.ROUTING_RESERVE_BYTES;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class GroupedLimitOperatorTests extends OperatorTestCase {
    /** The budget of a query whose tests put it half way and past: well below the test breaker's limit. */
    private static final ByteSizeValue BUDGET = ByteSizeValue.ofMb(64);

    @Override
    protected GroupedLimitOperator.Factory simple(SimpleOptions options) {
        return new GroupedLimitOperator.Factory(100, List.of(0), List.of(ElementType.LONG));
    }

    private TestThreadPool threadPool;

    @Before
    public void startCodecPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopCodecPool() throws Exception {
        pastBudget.forEach((ctx, bytes) -> ctx.queryScope().breaker().addWithoutBreaking(-bytes));
        pastBudget.clear();
        // the scopes complete their close on this pool, so they go before it; the base class's hook then finds none
        closeSpillingScopes();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    /** What {@link #pastBudget} charged to each query, as the rest of it. */
    private final Map<DriverContext, Long> pastBudget = new IdentityHashMap<>();

    /**
     * Puts the query of {@code ctx} past its budget, or half way to it, as the rest of the query would: half way arms
     * its operators, see {@code QueryScope#mayArm}, and past it they spill. What the query holds is the count of its
     * block factory's breaker, so the rest of the query is a charge to it.
     */
    private void pastBudget(DriverContext ctx, boolean past) {
        long budget = ctx.queryScope().budgetBytes();
        long target = past ? budget : budget / 2;
        long held = pastBudget.getOrDefault(ctx, 0L);
        ctx.queryScope().breaker().addWithoutBreaking(target - held);
        pastBudget.put(ctx, target);
    }

    @Override
    protected boolean supportsSpilling() {
        return true;
    }

    @Override
    protected boolean spillChangesOutputOrder() {
        return true;
    }

    private MemorySpillStore store(MemorySpillStore.Completion completion) {
        // the store's own random: its reads complete on the pool's threads
        return new MemorySpillStore(completion, threadPool.generic(), Long.MAX_VALUE, "test.spill", new Random(randomLong()));
    }

    /**
     * The codec pool, apart from the pool the store completes on: a codec task waits for an append's completion, which
     * must not need the thread it parks.
     */
    private Executor codec() {
        return threadPool.executor(ThreadPool.Names.SEARCH);
    }

    /**
     * Waits for the codec thread to hand the store an operation, which the store then holds.
     */
    private static void awaitHeld(MemorySpillStore store) throws Exception {
        assertBusy(() -> assertThat("the store holds an operation", store.heldOperations(), greaterThan(0)));
    }

    private static List<Long> longs(Page page, int channel) {
        LongBlock block = page.getBlock(channel);
        List<Long> values = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            values.add(block.getLong(block.getFirstValueIndex(p)));
        }
        return values;
    }

    private static Page longPage(BlockFactory blockFactory, long... values) {
        List<Object> boxed = new ArrayList<>();
        for (long value : values) {
            boxed.add(value);
        }
        return new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, boxed));
    }

    /** Shard references that count what is taken and given back: what a source hands its doc vectors. */
    private static final class CountingShards implements IndexedByShardId<RefCounted> {
        final List<AbstractRefCounted> shards = new ArrayList<>();

        CountingShards(int count) {
            for (int i = 0; i < count; i++) {
                shards.add(AbstractRefCounted.of(() -> {}));
            }
        }

        @Override
        public RefCounted get(int shardId) {
            return shards.get(shardId);
        }

        @Override
        public Iterable<? extends RefCounted> iterable() {
            return shards;
        }

        @Override
        public int size() {
            return shards.size();
        }

        @Override
        public <S> IndexedByShardId<S> map(Function<RefCounted, S> mapper) {
            throw new UnsupportedOperationException();
        }

        int references(int shard) {
            return shards.get(shard).refCount();
        }
    }

    private static Page docPage(BlockFactory blockFactory, CountingShards shards, int[] shardOfRow, long[] keys) {
        int size = shardOfRow.length;
        int[] segments = new int[size];
        int[] docs = new int[size];
        for (int i = 0; i < size; i++) {
            docs[i] = i;
        }
        DocVector vector = new DocVector(
            shards,
            blockFactory.newIntArrayVector(shardOfRow, size),
            blockFactory.newIntArrayVector(segments, size),
            blockFactory.newIntArrayVector(docs, size),
            DocVector.config()
        );
        return new Page(vector.asBlock(), blockFactory.newLongArrayVector(keys, size).asBlock());
    }

    /**
     * Spilled rows that reference documents keep their shards alive: the operator holds a reference on every shard
     * they name from the spill to its close, the pages read back and the output take their own, and all go back.
     */
    public void testSpilledDocumentsKeepTheirShardsPinned() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        BlockFactory blockFactory = ctx.blockFactory();
        CountingShards shards = new CountingShards(2);
        List<Page> output = new ArrayList<>();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(1), List.of(ElementType.DOC, ElementType.LONG)).get(ctx)
        ) {
            // every row spills at the first page: keys 1, 2, 1 on shards 0, 1, 0
            op.addInput(docPage(blockFactory, shards, new int[] { 0, 1, 0 }, new long[] { 1, 2, 1 }));
            assertThat(op.getOutput(), nullValue());
            // the end of the input makes the records of the rows gathered
            op.finish();
            assertThat("the page's own references went with it, the operator's pin stays", shards.references(0), equalTo(2));
            assertThat(shards.references(1), equalTo(2));
            for (int i = 0; i < 1000 && op.isFinished() == false; i++) {
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            assertTrue(op.isFinished());
            assertThat(
                "one row per key came back, each holding its shard",
                output.stream().mapToInt(Page::getPositionCount).sum(),
                equalTo(2)
            );
            assertThat(shards.references(0), equalTo(3));
            assertThat(shards.references(1), equalTo(3));
        }
        assertThat("the pins went with the operator", shards.references(0), equalTo(2));
        assertThat(shards.references(1), equalTo(2));
        output.forEach(Page::releaseBlocks);
        assertThat(shards.references(0), equalTo(1));
        assertThat(shards.references(1), equalTo(1));
    }

    /**
     * Pages whose documents come from several sources, each with references of its own over the request-wide shard
     * ids, as a query over several indices hands an operator: every shard named is pinned through the references of
     * the source that named it, the pages read back resolve each shard through the merged references, and all go back.
     */
    public void testSpilledDocumentsFromSeveralSourcesKeepTheirShardsPinned() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        BlockFactory blockFactory = ctx.blockFactory();
        CountingShards first = new CountingShards(3);
        CountingShards second = new CountingShards(3);
        List<Page> output = new ArrayList<>();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(1), List.of(ElementType.DOC, ElementType.LONG)).get(ctx)
        ) {
            // shards 0 and 1 through the first source's references, shard 2 through the second's
            op.addInput(docPage(blockFactory, first, new int[] { 0, 1 }, new long[] { 1, 2 }));
            assertThat(op.getOutput(), nullValue());
            op.addInput(docPage(blockFactory, second, new int[] { 2 }, new long[] { 3 }));
            assertThat(op.getOutput(), nullValue());
            assertThat("pinned through the source that named it", first.references(0), equalTo(2));
            assertThat(first.references(1), equalTo(2));
            assertThat(first.references(2), equalTo(1));
            assertThat(second.references(2), equalTo(2));
            op.finish();
            for (int i = 0; i < 1000 && op.isFinished() == false; i++) {
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            assertTrue(op.isFinished());
            assertThat(output.stream().mapToInt(Page::getPositionCount).sum(), equalTo(3));
            assertThat("the rows read back hold the shard of their own source", second.references(2), equalTo(3));
            assertThat(first.references(2), equalTo(1));
        }
        output.forEach(Page::releaseBlocks);
        assertThat(first.references(0), equalTo(1));
        assertThat(first.references(1), equalTo(1));
        assertThat(second.references(2), equalTo(1));
    }

    /**
     * Keys seen before the freeze keep streaming, in order, with their counts; keys first seen after it come back from
     * the replay at the end, with the first {@code limit} rows of each in arrival order; nothing is emitted twice.
     */
    public void testFrozenKeysStreamAndNewKeysReplay() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(2, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            op.addInput(longPage(blockFactory, 1, 2, 1));
            output.add(op.getOutput());
            assertThat(longs(output.get(0), 0), equalTo(List.of(1L, 2L, 1L)));

            // the next page crosses the budget: 1 and 2 are frozen, 3 and 4 are new
            pastBudget(ctx, true);
            op.addInput(longPage(blockFactory, 3, 1, 2, 4, 3, 2));
            Page streamed = op.getOutput();
            assertThat("the frozen key 2 streams, 1 is full, 3 and 4 went to disk", longs(streamed, 0), equalTo(List.of(2L)));
            output.add(streamed);
            assertThat(op.status().rowsSpilled(), equalTo(3L));

            op.addInput(longPage(blockFactory, 4, 3, 5));
            assertThat("nothing streams from a page of new keys", op.getOutput(), nullValue());
            // the replay runs with the whole budget back, so no partition freezes again
            pastBudget(ctx, false);
            op.finish();
            assertFalse(op.isFinished());
            List<Long> replayed = new ArrayList<>();
            for (int i = 0; i < 1000 && op.isFinished() == false; i++) {
                assertTrue("inline completion: never blocked", op.isBlocked().listener().isDone());
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                    replayed.addAll(longs(page, 0));
                }
            }
            assertTrue(op.isFinished());
            assertThat(
                "two of each new key, arrival order kept within a key",
                replayed.stream().sorted().toList(),
                equalTo(List.of(3L, 3L, 4L, 4L, 5L))
            );
            assertThat(op.status().rowsSpilled(), equalTo(6L));
            assertThat(op.status().partitionsReplayed(), greaterThan(0));
            assertThat(op.status().spill().spillRuns(), equalTo(1));
            assertThat(op.status().spill().spilledBytes(), greaterThan(0L));
            assertThat(Strings.toString(op.status()), containsString("\"rows_spilled\":6"));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
        assertThat(store.liveScopes(), equalTo(1));
    }

    /**
     * A sequence number next to each key: the rows kept for a key are its first {@code limit} in arrival order, the
     * streamed ones and the replayed ones alike, across a freeze part way through the input and, half the time, replays
     * that freeze again because the budget stays crossed.
     */
    public void testFirstRowsOfAKeyInArrivalOrder() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        int limit = between(1, 4);
        int pages = between(4, 12);
        int freezeAt = between(1, pages - 1);
        boolean replaysFreeze = randomBoolean();
        Map<Long, List<Long>> expected = new HashMap<>();
        List<Page> output = new ArrayList<>();
        long seq = 0;
        GroupedLimitOperator.Factory factory = new GroupedLimitOperator.Factory(
            limit,
            List.of(0),
            List.of(ElementType.LONG, ElementType.LONG)
        );
        try (GroupedLimitOperator op = factory.get(ctx)) {
            for (int p = 0; p < pages; p++) {
                if (p == freezeAt) {
                    pastBudget(ctx, true);
                }
                int n = between(50, 300);
                long[] keys = new long[n];
                long[] seqs = new long[n];
                for (int i = 0; i < n; i++) {
                    // later pages bring new keys and more rows of the old ones
                    keys[i] = between(0, 40 * (p + 1));
                    seqs[i] = seq++;
                    List<Long> first = expected.computeIfAbsent(keys[i], k -> new ArrayList<>());
                    if (first.size() < limit) {
                        first.add(seqs[i]);
                    }
                }
                op.addInput(
                    new Page(blockFactory.newLongArrayVector(keys, n).asBlock(), blockFactory.newLongArrayVector(seqs, n).asBlock())
                );
                Page streamed = op.getOutput();
                if (streamed != null) {
                    output.add(streamed);
                }
            }
            if (replaysFreeze == false) {
                pastBudget(ctx, false);
            }
            output.addAll(drain(op));
            assertThat(op.status().rowsSpilled(), greaterThan(0L));
            if (replaysFreeze) {
                assertThat("the replays froze again", op.status().spill().spillRuns(), greaterThan(1));
            }
            Map<Long, List<Long>> kept = new HashMap<>();
            for (Page page : output) {
                List<Long> pageKeys = longs(page, 0);
                List<Long> pageSeqs = longs(page, 1);
                for (int i = 0; i < pageKeys.size(); i++) {
                    kept.computeIfAbsent(pageKeys.get(i), k -> new ArrayList<>()).add(pageSeqs.get(i));
                }
            }
            kept.values().forEach(Collections::sort);
            assertThat("the first rows of each key in arrival order", kept, equalTo(expected));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Pages of new keys spread over every partition after the freeze: the rows of a partition gather over pages into
     * records of many rows, so the replay emits pages of about the input's size rather than a page per page and
     * partition, a few dozen rows each.
     */
    public void testReplayPagesGatherTheRowsOfManyPages() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        int rowsPerPage = 2000;
        int pages = between(20, 60);
        List<Page> output = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            op.addInput(longPage(blockFactory, LongStream.range(0, rowsPerPage).toArray()));
            output.add(op.getOutput());
            pastBudget(ctx, true);
            for (int p = 1; p < pages; p++) {
                op.addInput(longPage(blockFactory, LongStream.range((long) p * rowsPerPage, (p + 1L) * rowsPerPage).toArray()));
                assertThat("every key is new", op.getOutput(), nullValue());
            }
            pastBudget(ctx, false);
            List<Page> replayed = drain(op);
            output.addAll(replayed);
            long rows = replayed.stream().mapToLong(Page::getPositionCount).sum();
            assertThat(rows, equalTo((pages - 1L) * rowsPerPage));
            double rowsPerReplayedPage = (double) rows / replayed.size();
            logger.info("replayed [{}] rows in [{}] pages, [{}] rows per page", rows, replayed.size(), rowsPerReplayedPage);
            assertThat(rowsPerReplayedPage, greaterThan(rowsPerPage / 4.0));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Multivalued, null and large keys, under a budget that makes every operator freeze at once, so the replay freezes
     * again and partitions with another seed, down to the depth where it stops spilling: the output is what the
     * resident operator produces, as a multiset, and it comes in several pages.
     */
    public void testMultivaluesNullsAndLargeKeysThroughRecursivePartitions() {
        DriverContext inputContext = driverContext();
        List<Page> input = new ArrayList<>();
        int pages = between(5, 20);
        for (int i = 0; i < pages; i++) {
            int positions = between(1, 60);
            try (
                LongBlock.Builder longs = inputContext.blockFactory().newLongBlockBuilder(positions);
                BytesRefBlock.Builder bytes = inputContext.blockFactory().newBytesRefBlockBuilder(positions)
            ) {
                for (int p = 0; p < positions; p++) {
                    switch (between(0, 3)) {
                        case 0 -> longs.appendNull();
                        case 1 -> longs.appendLong(between(0, 50));
                        case 2, 3 -> {
                            longs.beginPositionEntry();
                            int count = between(1, 3);
                            for (int v = 0; v < count; v++) {
                                longs.appendLong(between(0, 5));
                            }
                            longs.endPositionEntry();
                        }
                        default -> throw new AssertionError("unexpected case");
                    }
                    if (rarely()) {
                        bytes.appendNull();
                    } else {
                        bytes.appendBytesRef(
                            new BytesRef(randomAlphaOfLength(between(1, 3)) + (rarely() ? randomAlphaOfLength(5000) : ""))
                        );
                    }
                }
                input.add(new Page(longs.build(), bytes.build()));
            }
        }
        List<Page> origInput = CannedSourceOperator.deepCopyOf(inputContext.blockFactory(), input);
        GroupedLimitOperator.Factory factory = new GroupedLimitOperator.Factory(
            between(1, 3),
            List.of(0, 1),
            List.of(ElementType.LONG, ElementType.BYTES_REF)
        );
        DriverContext residentContext = driverContext();
        List<Page> resident = new TestDriverRunner().builder(residentContext).input(origInput).run(factory.get(residentContext));

        MemorySpillStore.Completion completion = randomFrom(MemorySpillStore.Completion.INLINE, MemorySpillStore.Completion.EXECUTOR);
        MemorySpillStore store = store(completion);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        GroupedLimitOperator op = factory.get(ctx);
        // every row goes through the maximum depth of runs here, one record per run at the bottom: slow by design
        List<Page> results = new TestDriverRunner().timeout(TimeValue.timeValueMinutes(3)).builder(ctx).input(input).run(op);
        try {
            assertThat(rows(results, true), equalTo(rows(resident, true)));
            GroupedLimitOperator.Status status = op.status();
            if (completion == MemorySpillStore.Completion.INLINE) {
                // a writer that lands with its request freezes from the first page, and again in every replay; one that
                // lands later leaves the pages before it resident, which may be all of them
                assertThat("every page froze at once", status.rowsSpilled(), greaterThan(0L));
                assertThat("the replay froze again", status.spill().spillRuns(), greaterThan(1));
                assertThat(status.partitionsReplayed(), greaterThan(0));
            }
            if (resident.stream().mapToInt(Page::getPositionCount).sum() > 100) {
                assertThat("the replay emits several pages", results.size(), greaterThan(1));
            }
        } finally {
            results.forEach(Page::releaseBlocks);
            resident.forEach(Page::releaseBlocks);
        }
    }

    /**
     * With a store that holds every completion: the operator stays in memory while its writer is being created, and
     * freezes at the first page once it landed; from then on it reports blocked rather than spinning, as the appends,
     * the finish, the open and every read complete only when the test releases them, in random order, and the output
     * is still right.
     */
    public void testADelayedStoreBlocksTheOperator() throws Exception {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        List<Long> seen = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            op.addInput(longPage(blockFactory, 1, 2, 1));
            assertFalse("no freeze before the writer lands", op.status().rowsSpilled() > 0);
            output.add(op.getOutput());
            seen.addAll(longs(output.getFirst(), 0));
            assertFalse("armed, no page before the writer lands", op.needsInput());
            assertFalse("the driver waits for the writer", op.isBlocked().listener().isDone());
            assertThat(store.releaseAll(), greaterThan(0));
            assertTrue("the writer landed", op.isBlocked().listener().isDone());
            assertTrue(op.needsInput());
            op.addInput(longPage(blockFactory, 3, 1, 4));
            assertThat("the writer landed: 3 and 4 go to the runs", op.status().rowsSpilled(), equalTo(2L));
            assertThat("1 is full", op.getOutput(), nullValue());
            op.finish();
            int rounds = 0;
            while (op.isFinished() == false) {
                assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                if (op.isBlocked().listener().isDone() == false) {
                    // what the operator waits for is either held already or on its way from the codec thread
                    awaitHeld(store);
                    assertTrue("blocked on a held completion", store.releaseRandom());
                    continue;
                }
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                    seen.addAll(longs(page, 0));
                }
            }
            assertThat(seen.stream().sorted().toList(), equalTo(List.of(1L, 2L, 3L, 4L)));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Closed with a write in flight, as a cancelled driver closes it: the abort fails what was queued, the pending
     * operations complete, the driver's wait ends and everything borrowed goes back.
     */
    public void testCloseWithAPendingWriteReleasesEverything() throws Exception {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        BlockFactory blockFactory = ctx.blockFactory();
        GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx);
        op.addInput(longPage(blockFactory, 1, 2, 3));
        op.getOutput().releaseBlocks();
        assertThat("the writer is being created", store.releaseAll(), greaterThan(0));
        op.addInput(longPage(blockFactory, 4, 5, 6));
        assertThat("the writer landed and the operator froze", op.getOutput(), nullValue());
        // the end of the input writes the records of the rows gathered
        op.finish();
        awaitHeld(store);
        op.close();
        ctx.finish();
        // the driver's wait may need operations issued after it starts, from the codec thread as well: release them
        // for as long as it waits
        PlainActionFuture<Void> quiet = new PlainActionFuture<>();
        ctx.waitForAsyncActions(quiet);
        assertBusy(() -> {
            store.releaseAll();
            assertTrue("the driver's async actions are done", quiet.isDone());
        }, 30, TimeUnit.SECONDS);
        quiet.get();
        assertThat(store.liveScopes(), equalTo(1));
    }

    /**
     * Two key columns, so one packed hash holds every key: the keys seen before the freeze keep streaming with their
     * counts, the others come back from the replay, and the output is the resident operator's as a multiset.
     */
    public void testTwoKeysFreeze() {
        BlockFactory inputFactory = driverContext().blockFactory();
        List<Page> input = randomLongAndBytesRefPages(inputFactory, false);
        GroupedLimitOperator.Factory factory = new GroupedLimitOperator.Factory(
            between(1, 3),
            List.of(0, 1),
            List.of(ElementType.LONG, ElementType.BYTES_REF)
        );
        assertFreezingMatchesResident(factory, input, between(1, input.size() - 1));
    }

    /**
     * One keyword key read through ordinals, as a field loaded from an index arrives: the frozen lookup goes through the
     * ordinals as the add does, and the output is the resident operator's as a multiset.
     */
    public void testKeywordOrdinalsFreeze() {
        BlockFactory inputFactory = driverContext().blockFactory();
        List<Page> input = new ArrayList<>();
        for (Page page : randomLongAndBytesRefPages(inputFactory, true)) {
            input.add(BlockTestUtils.convertBytesRefsToOrdinals(page));
        }
        GroupedLimitOperator.Factory factory = new GroupedLimitOperator.Factory(
            between(1, 3),
            List.of(1),
            List.of(ElementType.LONG, ElementType.BYTES_REF)
        );
        assertFreezingMatchesResident(factory, input, between(1, input.size() - 1));
    }

    /**
     * A {@code null} and a multivalue first seen after the freeze aren't frozen keys, though the key hash hands {@code null}
     * an id before any was added: they go to disk and come back from the replay, while a {@code null} seen before the
     * freeze keeps streaming.
     */
    public void testNullAndMultivalueFirstSeenAfterTheFreeze() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator.Factory(2, List.of(0, 1), List.of(ElementType.LONG, ElementType.LONG)).get(
                ctx
            );
            GroupedLimitOperator single = new GroupedLimitOperator.Factory(2, List.of(0), List.of(ElementType.LONG)).get(ctx)
        ) {
            // one key column, whose specialized hash reserves an id for null
            single.addInput(new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L))));
            output.add(single.getOutput());
            pastBudget(ctx, true);
            single.addInput(
                new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(null, 1L, null, null, List.of(1L, 2L))))
            );
            Page streamed = single.getOutput();
            output.add(streamed);
            assertThat("only the frozen key 1 streams", longs(streamed, 0), equalTo(List.of(1L)));
            assertThat(single.status().rowsSpilled(), equalTo(4L));
            pastBudget(ctx, false);
            List<Page> replayed = drain(single);
            output.addAll(replayed);
            int nulls = 0;
            int multivalues = 0;
            for (Page page : replayed) {
                LongBlock block = page.getBlock(0);
                for (int p = 0; p < block.getPositionCount(); p++) {
                    nulls += block.isNull(p) ? 1 : 0;
                    multivalues += block.getValueCount(p) > 1 ? 1 : 0;
                }
            }
            assertThat("two nulls come back", nulls, equalTo(2));
            assertThat("the multivalue comes back", multivalues, equalTo(1));
            assertThat(replayed.stream().mapToInt(Page::getPositionCount).sum(), equalTo(3));

            // two key columns, with a null seen before the freeze
            pastBudget(ctx, false);
            op.addInput(
                new Page(
                    BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(1L, null)),
                    BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(null, 1L))
                )
            );
            output.add(op.getOutput());
            pastBudget(ctx, true);
            op.addInput(
                new Page(
                    BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(1L, null, null, 1L)),
                    BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(null, 1L, null, null))
                )
            );
            streamed = op.getOutput();
            output.add(streamed);
            assertThat("the frozen keys (1, null) and (null, 1) stream, up to their limit", streamed.getPositionCount(), equalTo(2));
            assertThat("the new key (null, null) went to disk", op.status().rowsSpilled(), equalTo(1L));
            pastBudget(ctx, false);
            List<Page> replayedPairs = drain(op);
            output.addAll(replayedPairs);
            assertThat(replayedPairs.stream().mapToInt(Page::getPositionCount).sum(), equalTo(1));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A state spread over several operators of one query that are each small: the minimum an operator has to hold is
     * production's 16 MB, which none of them ever holds, and the query's budget is far under it. Each operator arms at
     * its even share of half the budget and spills when the query crosses the budget, and no key is lost or doubled.
     */
    public void testOperatorsThatShareTheStateSpillAtTheirShare() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        int operators = between(2, 6);
        long min = ByteSizeValue.ofMb(16).getBytes();
        // 128 KB an operator at half the budget
        ByteSizeValue budget = ByteSizeValue.ofKb(256L * operators);
        List<DriverContext> contexts = new ArrayList<>();
        contexts.add(spillingDriverContext(budget, min, store, EsExecutors.DIRECT_EXECUTOR_SERVICE));
        while (contexts.size() < operators) {
            contexts.add(spillingDriverContext(contexts.get(0)));
        }
        List<GroupedLimitOperator> ops = new ArrayList<>();
        List<List<Long>> seen = new ArrayList<>();
        try {
            for (DriverContext ctx : contexts) {
                ops.add(new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx));
                seen.add(new ArrayList<>());
            }
            assertThat(
                "the share of half the budget",
                contexts.get(0).queryScope().minSpillBytes(),
                equalTo(budget.getBytes() / 2 / operators)
            );
            long largest = 0;
            int pages = 40;
            int keysPerPage = 1000;
            // every row a new key, the operators taking their pages in turn, well past the budget
            for (int p = 0; p < pages; p++) {
                for (int o = 0; o < operators; o++) {
                    long from = ((long) p * operators + o) * keysPerPage;
                    GroupedLimitOperator op = ops.get(o);
                    op.addInput(longPage(contexts.get(o).blockFactory(), LongStream.range(from, from + keysPerPage).toArray()));
                    largest = Math.max(largest, op.ramBytesUsed());
                    Page out = op.getOutput();
                    if (out != null) {
                        seen.get(o).addAll(longs(out, 0));
                        out.releaseBlocks();
                    }
                }
            }
            assertThat("no operator ever held the configured minimum", largest, lessThan(min));
            for (int o = 0; o < operators; o++) {
                GroupedLimitOperator op = ops.get(o);
                assertThat("operator [" + o + "] of [" + operators + "] spilled", op.status().rowsSpilled(), greaterThan(0L));
                for (Page out : drain(op)) {
                    seen.get(o).addAll(longs(out, 0));
                    out.releaseBlocks();
                }
                List<Long> expected = new ArrayList<>();
                for (int p = 0; p < pages; p++) {
                    long from = ((long) p * operators + o) * keysPerPage;
                    LongStream.range(from, from + keysPerPage).forEach(expected::add);
                }
                Collections.sort(seen.get(o));
                assertThat("operator [" + o + "]", seen.get(o), equalTo(expected));
            }
        } finally {
            Releasables.close(ops);
        }
    }

    /**
     * An operator whose query may spill and that is not armed runs the loop it runs without spilling, the method
     * itself and no copy of it: a trip while a page is counted comes out of that method, not out of the armed
     * operator's.
     */
    public void testAnUnarmedOperatorRunsTheResidentLoop() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        BlockFactory node = blockFactory(ByteSizeValue.ofKb(256));
        // far from its budget: the operator never arms
        DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the input is built apart from the node breaker, so that the trip is one of the operator's own allocations
        BlockFactory inputFactory = blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> {
                for (int p = 0; p < 1000; p++) {
                    op.addInput(longPage(inputFactory, LongStream.range(p * 2000L, (p + 1) * 2000L).toArray()));
                    Page out = op.getOutput();
                    if (out != null) {
                        out.releaseBlocks();
                    }
                }
            });
            List<String> frames = Arrays.stream(e.getStackTrace()).map(f -> f.getClassName() + "." + f.getMethodName()).toList();
            assertThat(frames, hasItem(GroupedLimitOperator.class.getName() + ".admit"));
            assertThat(frames, not(hasItem(containsString("admitOrFreeze"))));
            assertThat("nothing was asked of the store", store.operationsAccepted(), equalTo(0));
        }
    }

    /**
     * The operator reserves nothing before a page: a reservation of the page's upper bound would fail a query whose state
     * fits. Here the page's upper bound is above the node's limit and its actual growth isn't, and the query is far from
     * its budget, so no headroom is taken either.
     */
    public void testNoReservationBeforeTheHeadroom() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        // the node's limit, which the test's breaker does not report
        ByteSizeValue limit = ByteSizeValue.ofMb(2);
        BlockFactory node = blockFactory(limit);
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofGb(1),
            ByteSizeValue.ofGb(1).getBytes(),
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the input is built apart from the node breaker, which is to account the operator's own state alone
        BlockFactory inputFactory = blockFactory();
        int positions = 200_000;
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            for (int p = 0; p < 3; p++) {
                long[] values = new long[positions];
                Arrays.fill(values, p);
                Page page = new Page(inputFactory.newLongArrayVector(values, positions).asBlock());
                assertThat(
                    "the page's upper bound is above the node's limit",
                    2 * page.ramBytesUsedByBlocks(),
                    greaterThan(limit.getBytes())
                );
                op.addInput(page);
                Page out = op.getOutput();
                assertThat(longs(out, 0), equalTo(List.of((long) p)));
                out.releaseBlocks();
            }
            assertThat(op.status().rowsSpilled(), equalTo(0L));
        }
        assertThat(node.breaker().getTrippedCount(), equalTo(0L));
    }

    /**
     * The store's cap refuses a write of the run after the freeze, the codec on a pool of its own: the query fails
     * with the store's exception as the driver's own, which has the status of a full store and names the setting to
     * raise, not with a server error two causes above it, and releases everything.
     */
    public void testAWritePastTheStoresCapFailsWithTheStoresException() throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            randomFrom(MemorySpillStore.Completion.INLINE, MemorySpillStore.Completion.EXECUTOR),
            threadPool.generic(),
            ByteSizeValue.ofKb(600).getBytes(),
            "test.spill",
            new Random(randomLong())
        );
        DriverContext inputContext = driverContext();
        List<Page> input = new ArrayList<>();
        for (int p = 0; p < 200; p++) {
            input.add(longPage(inputContext.blockFactory(), LongStream.range(p * 2000L, (p + 1) * 2000L).toArray()));
        }
        // a budget of a byte: the operator freezes at its first page and every key goes to the run, past the cap
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx);
        Exception e = expectThrows(Exception.class, () -> new TestDriverRunner().builder(ctx).input(input).run(op));
        assertThat(e.toString(), e, instanceOf(SpillLimitExceededException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.INSUFFICIENT_STORAGE));
        assertThat(e.getMessage(), containsString("test.spill"));
        assertThat(op.status().rowsSpilled(), greaterThan(0L));
        assertBusy(() -> assertThat(store.pendingOperations(), equalTo(0)));
        assertThat(store.liveReaders(), equalTo(0));
    }

    /**
     * The breaker refuses a write of the run after the freeze, as the run writer's index past its allowance or a
     * backend that charges the breaker would: the query fails with the breaker's exception as the driver's own, not
     * with the writer's "failed earlier" wrapping it for the records queued after it, and releases everything.
     */
    public void testARefusedWriteAfterTheFreezeFailsWithTheBreakersException() throws Exception {
        MemorySpillStore store = store(randomFrom(MemorySpillStore.Completion.INLINE, MemorySpillStore.Completion.EXECUTOR));
        store.setFailureInjection(
            op -> op.equals("append") ? new CircuitBreakingException("spill run refused", 16, 8, CircuitBreaker.Durability.TRANSIENT) : null
        );
        DriverContext inputContext = driverContext();
        List<Page> input = new ArrayList<>();
        for (int p = 0; p < 20; p++) {
            input.add(longPage(inputContext.blockFactory(), LongStream.range(p * 2000L, (p + 1) * 2000L).toArray()));
        }
        // a budget of a byte: the operator freezes at its first page and every key goes to the run
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx);
        Exception e = expectThrows(Exception.class, () -> new TestDriverRunner().builder(ctx).input(input).run(op));
        assertThat(e.toString(), e, instanceOf(CircuitBreakingException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(op.status().rowsSpilled(), greaterThan(0L));
        assertBusy(() -> assertThat(store.pendingOperations(), equalTo(0)));
        assertThat(store.liveReaders(), equalTo(0));
    }

    /**
     * A store that refuses the run writer: the operator, past the query's budget, stays in memory with nothing routed,
     * gives back the reserve it took and asks the store no more, and the query goes on with the resident output.
     */
    public void testARefusedWriterLeavesTheOperatorResident() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        store.setFailureInjection(op -> op.equals("createWriter") ? new IOException("no room on the spill disk") : null);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        pastBudget(ctx, true);
        long restOfTheQuery = ctx.breaker().getUsed();
        BlockFactory blockFactory = ctx.blockFactory();
        List<Long> seen = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            for (long[] keys : new long[][] { { 1, 2, 1 }, { 3, 1, 4 }, { 4, 5, 2 } }) {
                op.addInput(longPage(blockFactory, keys));
                assertThat("the writer was asked for once", store.operationsAccepted(), equalTo(1));
                assertThat("the reserve went back", ctx.breaker().getUsed() - restOfTheQuery, lessThan(ROUTING_RESERVE_BYTES));
                Page out = op.getOutput();
                if (out != null) {
                    seen.addAll(longs(out, 0));
                    out.releaseBlocks();
                }
            }
            op.finish();
            assertThat(op.status().rowsSpilled(), equalTo(0L));
            assertThat(op.isFinished(), equalTo(true));
        }
        assertThat(seen, equalTo(List.of(1L, 2L, 3L, 4L, 5L)));
    }

    /**
     * A writer the store refuses only once the operator waits for it: the wait ends with the refusal and the operator
     * goes on in memory.
     */
    public void testALateRefusalOfTheWriterEndsTheWait() {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        store.setFailureInjection(op -> op.equals("createWriter") ? new IOException("no room on the spill disk") : null);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        BlockFactory blockFactory = ctx.blockFactory();
        List<Long> seen = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            for (long[] keys : new long[][] { { 1, 2, 1 }, { 3, 1, 4 } }) {
                assertTrue(op.needsInput());
                op.addInput(longPage(blockFactory, keys));
                Page out = op.getOutput();
                seen.addAll(longs(out, 0));
                out.releaseBlocks();
                if (store.heldOperations() > 0) {
                    assertFalse("armed, no page before the store answers", op.needsInput());
                    assertThat("the reserve is held", ctx.breaker().getUsed(), greaterThanOrEqualTo(ROUTING_RESERVE_BYTES));
                    assertThat(store.releaseAll(), greaterThan(0));
                    assertTrue("refused: nothing to wait for", op.isBlocked().listener().isDone());
                    assertThat("and the reserve went back with it", ctx.breaker().getUsed(), lessThan(ROUTING_RESERVE_BYTES));
                }
            }
            assertThat("the writer was asked for once", store.operationsAccepted(), equalTo(1));
            op.finish();
            assertThat(op.status().rowsSpilled(), equalTo(0L));
            assertThat(op.isFinished(), equalTo(true));
        }
        assertThat(seen, equalTo(List.of(1L, 2L, 3L, 4L)));
    }

    /** How the creation of the run writer ends for a driver that waits for it, see {@link #driverWaitsForItsWriter}. */
    private enum LateWriter {
        /** The store creates the writer. */
        LANDS,
        /** The store refuses the writer. */
        REFUSED,
        /** The driver is cancelled while it waits. */
        CANCELLED,
        /** The input ends at the page that armed the operator: the driver has nothing to wait for but its own end. */
        INPUT_ENDS
    }

    /** In a driver: the page after the one that arms waits for the writer to land, and freezes the operator. */
    public void testADriverWaitsForAWriterThatLandsLate() throws Exception {
        driverWaitsForItsWriter(LateWriter.LANDS);
    }

    /** In a driver: a writer refused while the driver waits wakes it, and the operator takes its input in memory. */
    public void testADriverGoesOnInMemoryAfterALateRefusal() throws Exception {
        driverWaitsForItsWriter(LateWriter.REFUSED);
    }

    /** In a driver: a cancel while the driver waits ends it once the store has answered, with everything released. */
    public void testADriverCancelledWhileItWaitsEnds() throws Exception {
        driverWaitsForItsWriter(LateWriter.CANCELLED);
    }

    /** In a driver: an input that ends at the page that arms gives its rows, and the driver ends with the store's answer. */
    public void testADriverWhoseInputEndsAtTheArmingPageEnds() throws Exception {
        driverWaitsForItsWriter(LateWriter.INPUT_ENDS);
    }

    /**
     * Runs the operator in a driver over a store that holds the creation of the run writer. Armed at its first page,
     * the operator takes no other until the store has answered, and the driver is parked on it, not spinning; however
     * the creation ends, the driver ends after it, as the creation is the driver's to wait for.
     */
    private void driverWaitsForItsWriter(LateWriter how) throws Exception {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        if (how == LateWriter.REFUSED) {
            store.setFailureInjection(op -> op.equals("createWriter") ? new IOException("no room on the spill disk") : null);
        }
        // a budget of a byte: the operator arms at its first page
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        // the input is built on the test's thread, so not by the driver's factory
        BlockFactory inputFactory = blockFactory();
        int pages = how == LateWriter.INPUT_ENDS ? 1 : 8;
        int rows = 300;
        List<Page> input = new ArrayList<>();
        List<Long> expected = new ArrayList<>();
        for (int p = 0; p < pages; p++) {
            long[] keys = LongStream.range((long) p * rows, (p + 1L) * rows).toArray();
            input.add(longPage(inputFactory, keys));
            Arrays.stream(keys).forEach(expected::add);
        }
        AtomicInteger taken = new AtomicInteger();
        Iterator<Page> pagesToGive = input.iterator();
        SourceOperator source = new CannedSourceOperator(new Iterator<>() {
            @Override
            public boolean hasNext() {
                return pagesToGive.hasNext();
            }

            @Override
            public Page next() {
                taken.incrementAndGet();
                return pagesToGive.next();
            }
        });
        List<Page> results = Collections.synchronizedList(new ArrayList<>());
        GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx);
        Driver driver = TestDriverFactory.create(ctx, source, List.of(op), new TestResultPageSinkOperator(results::add));
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        Driver.start(threadPool.getThreadContext(), threadPool.executor(ThreadPool.Names.GENERIC), driver, between(1, 1000), done);
        try {
            if (how == LateWriter.INPUT_ENDS) {
                // nothing to wait for: the rows come without the store
                assertBusy(() -> {
                    int got;
                    // the driver adds to the list meanwhile, and a synchronized list leaves its iteration to the caller
                    synchronized (results) {
                        got = results.stream().mapToInt(Page::getPositionCount).sum();
                    }
                    assertThat(got, equalTo(rows));
                });
            } else {
                assertBusy(() -> {
                    assertThat("the store holds the creation", store.heldOperations(), equalTo(1));
                    assertThat("and the driver is parked", driver.status().status(), equalTo(DriverStatus.Status.ASYNC));
                });
                assertThat("no page past the one that armed", taken.get(), equalTo(1));
            }
            assertThat("nothing but the creation was asked for", store.operationsAccepted(), equalTo(1));
            assertFalse("the driver ends after the store has answered", done.isDone());
            if (how == LateWriter.CANCELLED) {
                driver.cancel("test");
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (done.isDone() == false) {
                assertTrue("the driver ends once the store answers", System.nanoTime() < deadline);
                if (store.releaseAll() == 0) {
                    Thread.yield();
                }
            }
            switch (how) {
                case LANDS -> {
                    done.actionGet();
                    assertThat("the page after the wait froze the operator", op.status().rowsSpilled(), greaterThan(0L));
                    assertThat(results.stream().flatMap(page -> longs(page, 0).stream()).sorted().toList(), equalTo(expected));
                }
                case REFUSED, INPUT_ENDS -> {
                    done.actionGet();
                    assertThat("the operator stayed in memory", op.status().rowsSpilled(), equalTo(0L));
                    assertThat(results.stream().flatMap(page -> longs(page, 0).stream()).sorted().toList(), equalTo(expected));
                }
                case CANCELLED -> {
                    Exception e = expectThrows(Exception.class, done::actionGet);
                    assertThat(ExceptionsHelper.unwrap(e, TaskCancelledException.class), notNullValue());
                }
                default -> throw new AssertionError(how);
            }
        } finally {
            results.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A node too full for the reserve: the breaker refuses it once and the operator, armed, stays in memory with
     * nothing routed and no writer, and asks no more, so the node's breaker trips once rather than at every page.
     */
    public void testARefusedReserveLeavesTheOperatorResident() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long otherDrivers = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(otherDrivers + ROUTING_RESERVE_BYTES / 2));
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(2 * otherDrivers),
            0,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the query's other drivers hold half its budget, which arms the operator from its first page
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        List<Long> seen = new ArrayList<>();
        try (GroupedLimitOperator op = new GroupedLimitOperator.Factory(1, List.of(0), List.of(ElementType.LONG)).get(ctx)) {
            for (long[] keys : new long[][] { { 1, 2, 1 }, { 3, 1, 4 }, { 4, 5, 2 } }) {
                op.addInput(longPage(ctx.blockFactory(), keys));
                assertThat("the reserve was refused once", node.breaker().getTrippedCount(), equalTo(1L));
                Page out = op.getOutput();
                if (out != null) {
                    seen.addAll(longs(out, 0));
                    out.releaseBlocks();
                }
            }
            op.finish();
            assertThat(op.status().rowsSpilled(), equalTo(0L));
            assertThat(op.isFinished(), equalTo(true));
        } finally {
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
        }
        assertThat("no writer was asked for", store.operationsAccepted(), equalTo(0));
        assertThat(seen, equalTo(List.of(1L, 2L, 3L, 4L, 5L)));
    }

    /**
     * A node with a real limit over a range of room for the operator, the input charged to it as a driver's is, and
     * what each room makes of it. Without the room for the minimum, the reserve and the writer the operator fails with
     * the trip, as it does without spilling. From there on it freezes at a trip of its own, the frozen path allocating
     * from the reserve it held, takes the whole input with no other trip, which {@link #tripOnAFullNode} fails for,
     * and its replay gives the right rows; a room that holds every key and the headroom never freezes.
     * <p>
     * The outcomes are those of this input, byte for byte; the rooms are 200 kb or more from where one changes. Two
     * rooms of 100 kb are left out for that, 3,800 and 7,200 kb with one key column: there the page the source builds
     * trips while the operator is armed and not frozen yet, a trip that is not the operator's and that it cannot
     * freeze on, in room the headroom took.
     */
    public void testATripOnAFullNodeFreezesOrFailsAsResident() {
        tripsOnAFullNode(1);
    }

    /**
     * As {@link #testATripOnAFullNodeFreezesOrFailsAsResident} with two key columns, whose hash gives a key its group as
     * it adds it: after a trip the hash holds keys of the page that tripped, which have groups but no count.
     */
    public void testATripOnAFullNodeFreezesOrFailsAsResidentWithTwoColumnKeys() {
        tripsOnAFullNode(2);
    }

    /**
     * A replay at the deepest level never spills, so it asks for nothing: not for the reserve, which the node here
     * would refuse, at any page, and not for a writer.
     */
    public void testTheDeepestReplayAsksForNoReserve() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long otherDrivers = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(otherDrivers + ROUTING_RESERVE_BYTES / 2));
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(2 * otherDrivers),
            0,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the query's other drivers hold half its budget, which arms an operator that can spill from its first page
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        List<Long> seen = new ArrayList<>();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator(
                1,
                new int[] { 0 },
                List.of(ElementType.LONG),
                ctx.blockFactory(),
                ctx,
                KeyedSpill.MAX_DEPTH,
                0
            )
        ) {
            for (long[] keys : new long[][] { { 1, 2, 1 }, { 3, 1, 4 }, { 4, 5, 2 } }) {
                op.addInput(longPage(ctx.blockFactory(), keys));
                assertThat("the reserve was not asked for", node.breaker().getTrippedCount(), equalTo(0L));
                Page out = op.getOutput();
                if (out != null) {
                    seen.addAll(longs(out, 0));
                    out.releaseBlocks();
                }
            }
        } finally {
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
        }
        assertThat("no writer was asked for", store.operationsAccepted(), equalTo(0));
        assertThat(seen, equalTo(List.of(1L, 2L, 3L, 4L, 5L)));
    }

    /**
     * After the freeze the node's other drivers take what is free between two pages, but for what routing one page
     * takes for the moment. The frozen path goes on: the room its gathered rows grow into stays the operator's.
     */
    public void testNeighboursTakeWhatIsFreeAfterTheFreeze() {
        int keyColumns = between(1, 2);
        // pages of 2,000 longs a column, see tripOnAFullNode
        long slack = KeyedSpill.RECORD_BYTES + 2 * keyColumns * 2000 * Long.BYTES;
        for (long roomKb : new long[] { 4200, 5000, 6000 }) {
            assertThat(
                "room [" + roomKb + "] kb",
                tripOnAFullNode(keyColumns, ByteSizeValue.ofKb(roomKb).getBytes(), slack),
                equalTo(FullNode.FROZE_AND_FINISHED)
            );
        }
    }

    private void tripsOnAFullNode(int keyColumns) {
        Map<Long, FullNode> rooms = new LinkedHashMap<>();
        for (long roomKb : new long[] { 1100, 1500, 2000, 2600, 3000, 3400 }) {
            rooms.put(roomKb, FullNode.TRIPPED_RESIDENT);
        }
        for (long roomKb : new long[] { 4200, 5000, 6000, 6900 }) {
            rooms.put(roomKb, FullNode.FROZE_AND_FINISHED);
        }
        // one long a key fits with the headroom from 7,300 kb; a second column takes more than these rooms have
        rooms.put(7600L, keyColumns == 1 ? FullNode.FINISHED_RESIDENT : FullNode.FROZE_AND_FINISHED);
        rooms.put(8000L, keyColumns == 1 ? FullNode.FINISHED_RESIDENT : FullNode.FROZE_AND_FINISHED);
        rooms.forEach(
            (roomKb, outcome) -> assertThat(
                "room [" + roomKb + "] kb, key columns [" + keyColumns + "]",
                tripOnAFullNode(keyColumns, ByteSizeValue.ofKb(roomKb).getBytes(), -1),
                equalTo(outcome)
            )
        );
    }

    /**
     * The own size below which the operators of the full-node tests don't arm: a replay of a partition far below the
     * room doesn't take headroom of its own, as with the default minimum, which is larger than these rooms.
     */
    private static final long MIN_SPILL_BYTES = ByteSizeValue.ofMb(1).getBytes();

    /** What a node with little room made of the operator, see {@link #tripOnAFullNode}. */
    private enum FullNode {
        /** A trip before the freeze: the query fails as it does without spilling. */
        TRIPPED_RESIDENT,
        /** The input fit, with no freeze. */
        FINISHED_RESIDENT,
        /** The operator froze and took the whole input, and the replay tripped. */
        FROZE_AND_TRIPPED_AT_THE_FINISH,
        /** The operator froze, took the whole input and gave the right rows. */
        FROZE_AND_FINISHED
    }

    /**
     * What a node with {@code room} for the operator and its input makes of it; the rows are counted when it finishes.
     * A trip while the input comes fails here unless it comes before the freeze.
     * @param slack what the node's other drivers leave free between two pages once the operator has frozen: they take
     *              the rest, each time, and give it back when the input has ended; negative if they never move
     */
    private FullNode tripOnAFullNode(int keyColumns, long room, long slack) {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long otherDrivers = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(room + otherDrivers));
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(2 * otherDrivers),
            MIN_SPILL_BYTES,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the query's other drivers hold half its budget, which arms the operator; the budget is never crossed
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        int half = 1000;
        List<Integer> channels = keyColumns == 1 ? List.of(0) : List.of(0, 1);
        List<ElementType> types = keyColumns == 1 ? List.of(ElementType.LONG) : List.of(ElementType.LONG, ElementType.LONG);
        int limit = 2;
        Map<Long, Integer> received = new HashMap<>();
        long emitted = 0;
        boolean froze = false;
        long neighbours = 0;
        GroupedLimitOperator op = new GroupedLimitOperator.Factory(limit, channels, types).get(ctx);
        try {
            for (int p = 0; p < 400; p++) {
                long[] values = new long[2 * half];
                for (int k = 0; k < half; k++) {
                    values[k] = (long) p * half / 2 + k;
                    values[half + k] = values[k];
                }
                Block[] blocks = new Block[keyColumns];
                try {
                    blocks[0] = ctx.blockFactory().newLongArrayVector(values, values.length).asBlock();
                    if (keyColumns == 2) {
                        long[] second = new long[values.length];
                        for (int i = 0; i < values.length; i++) {
                            second[i] = values[i] % 7;
                        }
                        blocks[1] = ctx.blockFactory().newLongArrayVector(second, second.length).asBlock();
                    }
                } catch (CircuitBreakingException e) {
                    // the input's own trip, as a source on a full node would see it
                    Releasables.close(blocks);
                    assertFalse("room [" + room + "]: a trip after the freeze, at page [" + p + "]: " + e, froze);
                    logger.info("keys [{}] room [{}]: a trip before the freeze, at page [{}]", keyColumns, room, p);
                    return FullNode.TRIPPED_RESIDENT;
                }
                if (froze && slack >= 0) {
                    // the node's limit, which the test's breaker does not report
                    long free = room + otherDrivers - node.breaker().getUsed() - slack;
                    if (free > 0) {
                        node.breaker().addWithoutBreaking(free);
                        neighbours += free;
                    }
                }
                try {
                    // the operator owns the page from here on, thrown or not
                    op.addInput(new Page(blocks));
                } catch (CircuitBreakingException e) {
                    assertFalse("room [" + room + "]: a trip after the freeze, at page [" + p + "]: " + e, froze);
                    logger.info("keys [{}] room [{}]: a trip before the freeze, at page [{}]", keyColumns, room, p);
                    return FullNode.TRIPPED_RESIDENT;
                }
                for (long value : values) {
                    received.merge(value, 1, Integer::sum);
                }
                froze |= op.status().rowsSpilled() > 0;
                Page page = op.getOutput();
                if (page != null) {
                    emitted += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            // the input is over: the neighbours leave, so that the replay has the room it has without them
            node.breaker().addWithoutBreaking(-neighbours);
            neighbours = 0;
            op.finish();
            try {
                for (int rounds = 0; rounds < 1_000_000 && op.isFinished() == false; rounds++) {
                    Page page = op.getOutput();
                    if (page != null) {
                        emitted += page.getPositionCount();
                        page.releaseBlocks();
                    }
                }
            } catch (CircuitBreakingException e) {
                // the replay reads the run back and fills operators of its own: a trip there fails the query as one
                // without spilling fails, with everything released
                logger.info("keys [{}] room [{}]: a trip at the finish, frozen [{}]: {}", keyColumns, room, froze, e.getMessage());
                return froze ? FullNode.FROZE_AND_TRIPPED_AT_THE_FINISH : FullNode.TRIPPED_RESIDENT;
            }
            assertTrue(op.isFinished());
            long expected = received.values().stream().mapToLong(count -> Math.min(count, limit)).sum();
            assertThat("room [" + room + "]", emitted, equalTo(expected));
            logger.info("keys [{}] room [{}]: finished, frozen [{}]", keyColumns, room, froze);
            return froze ? FullNode.FROZE_AND_FINISHED : FullNode.FINISHED_RESIDENT;
        } finally {
            op.close();
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
            node.breaker().addWithoutBreaking(-neighbours);
        }
    }

    private List<Page> drain(GroupedLimitOperator op) {
        op.finish();
        List<Page> output = new ArrayList<>();
        for (int i = 0; i < 10_000 && op.isFinished() == false; i++) {
            Page page = op.getOutput();
            if (page != null) {
                output.add(page);
            }
        }
        assertTrue(op.isFinished());
        return output;
    }

    /**
     * Pages of a {@code long} and a {@code keyword} column, with nulls and, unless {@code singleValued}, multivalues; keys
     * repeat across pages, so some are seen on both sides of a freeze.
     */
    private List<Page> randomLongAndBytesRefPages(BlockFactory blockFactory, boolean singleValued) {
        List<Page> input = new ArrayList<>();
        int pages = between(3, 10);
        for (int i = 0; i < pages; i++) {
            int positions = between(20, 200);
            try (
                LongBlock.Builder longs = blockFactory.newLongBlockBuilder(positions);
                BytesRefBlock.Builder bytes = blockFactory.newBytesRefBlockBuilder(positions)
            ) {
                for (int p = 0; p < positions; p++) {
                    if (singleValued == false && rarely()) {
                        longs.beginPositionEntry();
                        longs.appendLong(between(0, 5));
                        longs.appendLong(between(0, 5));
                        longs.endPositionEntry();
                    } else if (rarely()) {
                        longs.appendNull();
                    } else {
                        longs.appendLong(between(0, 20));
                    }
                    if (rarely()) {
                        bytes.appendNull();
                    } else if (singleValued == false && rarely()) {
                        bytes.beginPositionEntry();
                        bytes.appendBytesRef(new BytesRef("k" + between(0, 5)));
                        bytes.appendBytesRef(new BytesRef("k" + between(0, 5)));
                        bytes.endPositionEntry();
                    } else {
                        bytes.appendBytesRef(new BytesRef("k" + between(0, 20 * (i + 1))));
                    }
                }
                input.add(new Page(longs.build(), bytes.build()));
            }
        }
        return input;
    }

    /**
     * Runs {@code input} through a spilling operator that freezes at page {@code freezeAt}, and checks that the output is
     * the resident operator's as a multiset, that the keys frozen kept streaming in their order and that it spilled.
     */
    private void assertFreezingMatchesResident(GroupedLimitOperator.Factory factory, List<Page> input, int freezeAt) {
        long inputRows = input.stream().mapToInt(Page::getPositionCount).sum();
        List<Page> origInput = CannedSourceOperator.deepCopyOf(driverContext().blockFactory(), input);
        DriverContext residentContext = driverContext();
        List<Page> resident = new TestDriverRunner().builder(residentContext).input(origInput).run(factory.get(residentContext));

        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        List<Page> output = new ArrayList<>();
        try (GroupedLimitOperator op = factory.get(ctx)) {
            for (int i = 0; i < input.size(); i++) {
                if (i == freezeAt) {
                    pastBudget(ctx, true);
                }
                op.addInput(input.get(i));
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            // the replay runs with the whole budget back
            pastBudget(ctx, false);
            output.addAll(drain(op));
            assertThat(rows(output, true), equalTo(rows(resident, true)));
            GroupedLimitOperator.Status status = op.status();
            assertThat(status.rowsReceived(), equalTo(inputRows));
            assertThat("the pages after the freeze held new keys", status.rowsSpilled(), greaterThan(0L));
            assertThat(status.rowsEmitted(), equalTo((long) output.stream().mapToInt(Page::getPositionCount).sum()));
        } finally {
            output.forEach(Page::releaseBlocks);
            resident.forEach(Page::releaseBlocks);
        }
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new SequenceLongBlockSourceOperator(blockFactory, LongStream.range(0, size));
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("GroupedLimitOperator[limitPerGroup = 100]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("GroupedLimitOperator[limitPerGroup = 100, groupKeys = [0], groups = 0]");
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        int inputPositionCount = input.stream().mapToInt(Page::getPositionCount).sum();
        int outputPositionCount = results.stream().mapToInt(Page::getPositionCount).sum();
        assertThat(outputPositionCount, equalTo(inputPositionCount));
    }

    public void testStatus() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = simple(SimpleOptions.DEFAULT).get(ctx)) {
            GroupedLimitOperator.Status status = op.status();
            assertThat(status.pagesProcessed(), equalTo(0));
            assertThat(status.rowsReceived(), equalTo(0L));
            assertThat(status.rowsEmitted(), equalTo(0L));

            Page p = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 1L)));
            op.addInput(p);
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(3));
            } finally {
                output.releaseBlocks();
            }

            status = op.status();
            assertThat(status.pagesProcessed(), equalTo(1));
            assertThat(status.rowsReceived(), equalTo(3L));
            assertThat(status.rowsEmitted(), equalTo(3L));
        }
    }

    /**
     * The operator reports what it holds on the breaker: the key hash and the counts.
     */
    public void testRamBytesUsed() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(1, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            int pages = between(1, 10);
            for (int p = 0; p < pages; p++) {
                long[] keys = LongStream.range(p * 1000L, (p + 1) * 1000L).toArray();
                op.addInput(new Page(blockFactory.newLongArrayVector(keys, keys.length).asBlock()));
                op.getOutput().releaseBlocks();
                assertThat(op.ramBytesUsed(), greaterThanOrEqualTo(blockFactory.breaker().getUsed()));
            }
        }
    }

    public void testNeedInput() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = simple(SimpleOptions.DEFAULT).get(ctx)) {
            assertTrue(op.needsInput());
            Page p = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 3L)));
            op.addInput(p);
            assertFalse(op.needsInput());
            op.getOutput().releaseBlocks();
            assertTrue(op.needsInput());
            op.finish();
            assertFalse(op.needsInput());
        }
    }

    /**
     * With limit=2, group 1 appears 3 times and group 2 appears 2 times.
     * Only the first 2 rows of group 1 should be retained.
     */
    public void testLimitPerGroupSinglePage() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(2, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            Page p = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 1L, 1L, 2L)));
            op.addInput(p);
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(4));
                LongBlock resultBlock = output.getBlock(0);
                assertThat(resultBlock.getLong(0), equalTo(1L));
                assertThat(resultBlock.getLong(1), equalTo(2L));
                assertThat(resultBlock.getLong(2), equalTo(1L));
                assertThat(resultBlock.getLong(3), equalTo(2L));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    /**
     * Group limits are enforced across page boundaries: a group saturated
     * in the first page rejects further rows in subsequent pages.
     */
    public void testLimitPerGroupAcrossPages() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(2, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            Page p1 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 1L, 2L)));
            op.addInput(p1);
            Page out1 = op.getOutput();
            try {
                assertThat(out1.getPositionCount(), equalTo(3));
            } finally {
                out1.releaseBlocks();
            }

            Page p2 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 2L)));
            op.addInput(p2);
            Page out2 = op.getOutput();
            try {
                assertThat(out2.getPositionCount(), equalTo(1));
                LongBlock b = out2.getBlock(0);
                assertThat(b.getLong(0), equalTo(2L));
            } finally {
                out2.releaseBlocks();
            }
        }
    }

    /**
     * When every row in a page belongs to an already-saturated group,
     * the entire page is dropped and getOutput returns null.
     */
    public void testEntirePageFiltered() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(1, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            Page p1 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L)));
            op.addInput(p1);
            Page out1 = op.getOutput();
            try {
                assertThat(out1.getPositionCount(), equalTo(1));
            } finally {
                out1.releaseBlocks();
            }

            Page p2 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 1L, 1L)));
            op.addInput(p2);
            assertThat(op.getOutput(), nullValue());
        }
    }

    public void testPagePassesThroughWhenAllAccepted() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator(10, new int[] { 0 }, List.of(ElementType.LONG), blockFactory);
            Page p = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 3L)));
        ) {
            op.addInput(p.shallowCopy());
            try (Page output = op.getOutput()) {
                for (int b = 0; b < output.getBlockCount(); b++) {
                    assertThat(output.getBlock(b), sameInstance(p.getBlock(b)));
                }
            }
        }
    }

    /**
     * With limitPerGroup=0 every row is dropped regardless of the group key.
     * No keys should be tracked and status must reflect zero emitted rows.
     */
    public void testLimitPerGroupZero() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(0, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            Page p1 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L, 3L)));
            op.addInput(p1);
            assertThat(op.getOutput(), nullValue());

            Page p2 = new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 1L, 2L)));
            op.addInput(p2);
            assertThat(op.getOutput(), nullValue());

            GroupedLimitOperator.Status status = op.status();
            assertThat(status.rowsReceived(), equalTo(6L));
            assertThat(status.rowsEmitted(), equalTo(0L));
            assertThat(status.pagesProcessed(), equalTo(0));
            assertThat(status.groupCount(), equalTo(0));
        }
    }

    /**
     * Groups are determined by composite keys across multiple channels.
     * (1,10), (1,20), and (2,10) are three distinct groups.
     */
    public void testMultipleGroupChannels() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (
            GroupedLimitOperator op = new GroupedLimitOperator(
                1,
                new int[] { 0, 1 },
                List.of(ElementType.LONG, ElementType.LONG),
                blockFactory
            )
        ) {
            Page p = new Page(
                BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 1L, 1L, 2L)),
                BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(10L, 20L, 10L, 10L))
            );
            op.addInput(p);
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(3));
                LongBlock col0 = output.getBlock(0);
                LongBlock col1 = output.getBlock(1);
                assertThat(col0.getLong(0), equalTo(1L));
                assertThat(col1.getLong(0), equalTo(10L));
                assertThat(col0.getLong(1), equalTo(1L));
                assertThat(col1.getLong(1), equalTo(20L));
                assertThat(col0.getLong(2), equalTo(2L));
                assertThat(col1.getLong(2), equalTo(10L));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    /**
     * A multivalue {@code [1,2]} and a single value {@code 1} are different groups.
     */
    public void testMultivalueAndSingleValueAreDifferentGroups() {
        assertDistinctGroups(2, List.of(1L, 2L), 1L);
    }

    /**
     * A null position and a multivalue {@code [1,2]} are different groups.
     */
    public void testNullAndMultivalueAreDifferentGroups() {
        assertDistinctGroups(2, null, List.of(1L, 2L));
    }

    /**
     * Two identical multivalues {@code [1,2]} belong to the same group.
     */
    public void testIdenticalMultivaluesAreSameGroup() {
        assertDistinctGroups(1, List.of(1L, 2L), List.of(1L, 2L));
    }

    /**
     * {@code [1,2]} and {@code [2,1]} are different groups because
     * multivalues use order-sensitive list semantics.
     */
    public void testMultivaluesWithDifferentOrderAreDifferentGroups() {
        assertDistinctGroups(2, List.of(1L, 2L), List.of(2L, 1L));
    }

    /**
     * A single-element multivalue {@code [1]} and a scalar {@code 1} are the
     * same group because the block representation is identical (valueCount=1).
     */
    public void testSingleElementMultivalueAndScalarAreSameGroup() {
        assertDistinctGroups(1, 1L, 1L);
    }

    /**
     * A multivalue with duplicates {@code [1,1]} and a single value {@code 1}
     * are different groups because the value count differs.
     */
    public void testMultivalueWithDuplicatesAndSingleValueAreDifferentGroups() {
        assertDistinctGroups(2, List.of(1L, 1L), 1L);
    }

    /**
     * Two identical multivalues with duplicates {@code [1,1]} are the same group.
     */
    public void testIdenticalMultivaluesWithDuplicatesAreSameGroup() {
        assertDistinctGroups(1, List.of(1L, 1L), List.of(1L, 1L));
    }

    /**
     * Multivalues of different lengths sharing a prefix are different groups:
     * {@code [1,2,3]} vs {@code [1,2]}.
     */
    public void testDifferentLengthMultivaluesAreDifferentGroups() {
        assertDistinctGroups(2, List.of(1L, 2L, 3L), List.of(1L, 2L));
    }

    /**
     * Multivalue semantics apply within composite keys: {@code ([1,2], 10)},
     * {@code ([1,2], 20)}, {@code ([2,1], 10)} and {@code ([2,1], 10)} are three distinct groups.
     */
    public void testMultivalueInCompositeKey() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        Page p = new Page(
            BlockTestUtils.asBlock(
                blockFactory,
                ElementType.LONG,
                List.of(List.of(1L, 2L), List.of(1L, 2L), List.of(2L, 1L), List.of(2L, 1L))
            ),
            BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(10L, 20L, 10L, 10L))
        );
        try (
            GroupedLimitOperator op = new GroupedLimitOperator(
                1,
                new int[] { 0, 1 },
                List.of(ElementType.LONG, ElementType.LONG),
                blockFactory
            )
        ) {
            op.addInput(p);
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(3));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    /**
     * A key is counted in the same group whether its page holds multivalues or not: the first page is a vector,
     * the second has a multivalue next to the same single value.
     */
    public void testSameKeyAcrossPagesWithAndWithoutMultivalues() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(1, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            op.addInput(new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(1L, 2L))));
            Page first = op.getOutput();
            try {
                assertThat(first.getPositionCount(), equalTo(2));
            } finally {
                first.releaseBlocks();
            }
            op.addInput(new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, List.of(List.of(1L, 2L), 1L, 3L, 2L))));
            Page second = op.getOutput();
            try {
                LongBlock keys = second.getBlock(0);
                assertThat(second.getPositionCount(), equalTo(2));
                assertThat(keys.getValueCount(0), equalTo(2));
                assertThat(keys.getLong(keys.getFirstValueIndex(1)), equalTo(3L));
            } finally {
                second.releaseBlocks();
            }
        }
    }

    /**
     * Keyword keys follow the same rules as long keys, with nulls and multivalues in a composite key.
     */
    public void testBytesRefCompositeKeyWithNullsAndMultivalues() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        Page p = new Page(
            BlockTestUtils.asBlock(
                blockFactory,
                ElementType.BYTES_REF,
                Arrays.asList(
                    new BytesRef("a"),
                    new BytesRef("a"),
                    null,
                    null,
                    List.of(new BytesRef("a"), new BytesRef("b")),
                    List.of(new BytesRef("a"), new BytesRef("b")),
                    List.of(new BytesRef("b"), new BytesRef("a"))
                )
            ),
            BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(1L, 1L, 1L, null, 1L, 1L, 1L))
        );
        try (
            GroupedLimitOperator op = new GroupedLimitOperator(
                1,
                new int[] { 0, 1 },
                List.of(ElementType.BYTES_REF, ElementType.LONG),
                blockFactory
            )
        ) {
            op.addInput(p);
            Page output = op.getOutput();
            try {
                // ("a", 1), (null, 1), (null, null), (["a", "b"], 1), (["b", "a"], 1)
                assertThat(output.getPositionCount(), equalTo(5));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    /**
     * Float keys, as read for {@code dense_vector}, are whole lists too.
     */
    public void testFloatMultivalueKeys() {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(1, new int[] { 0 }, List.of(ElementType.FLOAT), blockFactory)) {
            op.addInput(
                new Page(
                    BlockTestUtils.asBlock(
                        blockFactory,
                        ElementType.FLOAT,
                        List.of(List.of(1f, 2f), List.of(1f, 2f), List.of(2f, 1f), List.of(1f), 1f)
                    )
                )
            );
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(3));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    /**
     * Two null positions belong to the same group.
     */
    public void testTwoNullsAreSameGroup() {
        assertDistinctGroups(1, null, null);
    }

    /**
     * Feeds the given values through a {@code limit=1} single-channel operator
     * and asserts the number of output positions (i.e. distinct groups).
     * Each entry can be: {@code null} for a null position, a {@code Long} scalar,
     * or a {@code List<Long>} for a multivalue.
     */
    private void assertDistinctGroups(int expectedGroups, Object... values) {
        DriverContext ctx = driverContext();
        BlockFactory blockFactory = ctx.blockFactory();
        try (GroupedLimitOperator op = new GroupedLimitOperator(1, new int[] { 0 }, List.of(ElementType.LONG), blockFactory)) {
            op.addInput(new Page(BlockTestUtils.asBlock(blockFactory, ElementType.LONG, Arrays.asList(values))));
            Page output = op.getOutput();
            try {
                assertThat(output.getPositionCount(), equalTo(expectedGroups));
            } finally {
                output.releaseBlocks();
            }
        }
    }

    @Override
    protected void assertStatus(Map<String, Object> map, List<Page> input, List<Page> output) {
        var emittedRows = output.stream().mapToInt(Page::getPositionCount).sum();
        var inputRows = input.stream().mapToInt(Page::getPositionCount).sum();

        var mapMatcher = matchesMap().entry("limit_per_group", 100)
            .entry("group_count", greaterThanOrEqualTo(0))
            .entry("pages_processed", output.size())
            .entry("rows_received", allOf(greaterThanOrEqualTo(emittedRows), lessThanOrEqualTo(inputRows)))
            .entry("rows_emitted", emittedRows)
            .entry("ram_bytes_used", greaterThanOrEqualTo(0))
            .entry("ram_used", notNullValue());
        if (map.containsKey("rows_spilled")) {
            // present by value: only a run that froze reports its spill
            mapMatcher = mapMatcher.entry("rows_spilled", greaterThan(0))
                .entry("partitions_replayed", greaterThan(0))
                .entry("spilled_bytes", greaterThan(0))
                .entry("spilled", notNullValue())
                .entry("read_back_bytes", greaterThan(0))
                .entry("read_back", notNullValue())
                .entry("spill_runs", greaterThan(0))
                .entry("spill_nanos", greaterThanOrEqualTo(0));
        }

        assertMap(map, mapMatcher);
    }
}
