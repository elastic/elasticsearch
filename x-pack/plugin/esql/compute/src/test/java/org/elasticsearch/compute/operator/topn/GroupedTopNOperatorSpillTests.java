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
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverStatus;
import org.elasticsearch.compute.operator.KeyedSpill;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.compute.spill.spi.SpillLimitExceededException;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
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

/**
 * Spilling of {@link GroupedTopNOperator}: the groups held at the freeze keep competing in memory, the others come back
 * from the replay, and the output is the resident operator's as a multiset.
 * <p>
 * Most tests sort by a column of distinct values, so that a group's top rows are one set whatever the order the rows
 * arrive in; the tie tests add a sequence column to tell apart rows that tie. Every test puts the group key in channel 1.
 */
public class GroupedTopNOperatorSpillTests extends ComputeTestCase {
    /** The budget of a query whose tests put it half way and past: well below the test breaker's limit. */
    private static final ByteSizeValue BUDGET = ByteSizeValue.ofMb(64);
    private static final List<ElementType> TYPES = List.of(ElementType.LONG, ElementType.LONG);
    private static final List<TopNEncoder> ENCODERS = List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE);
    private static final List<TopNOperator.SortOrder> ASC = List.of(new TopNOperator.SortOrder(0, true, false));

    private TestThreadPool threadPool;

    @Before
    public void startCodecPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopCodecPool() throws Exception {
        pastBudget.forEach((ctx, bytes) -> ctx.queryScope().breaker().addWithoutBreaking(-bytes));
        pastBudget.clear();
        // the scopes complete their close on this pool, so they go before it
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

    private MemorySpillStore store(MemorySpillStore.Completion completion) {
        return new MemorySpillStore(completion, threadPool.generic(), Long.MAX_VALUE, "test.spill", new Random(randomLong()));
    }

    /** The codec pool, apart from the pool the store completes on. */
    private Executor codec() {
        return threadPool.executor(ThreadPool.Names.SEARCH);
    }

    private static GroupedTopNOperator.GroupedTopNOperatorFactory factory(int limit, GroupedTopNOperator.OutputOrdering ordering) {
        return new GroupedTopNOperator.GroupedTopNOperatorFactory(limit, TYPES, ENCODERS, ASC, List.of(1), 100, Long.MAX_VALUE, ordering);
    }

    private static GroupedTopNOperator.GroupedTopNOperatorFactory factory(int limit) {
        return factory(limit, GroupedTopNOperator.OutputOrdering.NOT_SORTED);
    }

    /** A page of {@code (sort, group)} rows. */
    private static Page page(BlockFactory blockFactory, long[] sorts, long[] groups) {
        return new Page(
            blockFactory.newLongArrayVector(sorts, sorts.length).asBlock(),
            blockFactory.newLongArrayVector(groups, groups.length).asBlock()
        );
    }

    /**
     * Runs {@code input} through a resident operator: what the spilling one must give, as a multiset.
     */
    private List<String> resident(int limit, List<Page> input) {
        BlockFactory blockFactory = blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit).get(new DriverContext(blockFactory.bigArrays(), blockFactory, null))) {
            for (Page page : input) {
                op.addInput(page);
            }
            op.finish();
            while (op.isFinished() == false) {
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            return rows(output);
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    private static List<Page> copy(List<Page> pages) {
        return BlockTestUtils.deepCopyOf(pages, TestBlockFactory.getNonBreakingInstance());
    }

    /** The rows of {@code pages}, each as one string of its values, sorted: the output as a multiset. */
    private static List<String> rows(List<Page> pages) {
        List<String> rows = new ArrayList<>();
        for (Page page : pages) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                StringBuilder row = new StringBuilder();
                for (int b = 0; b < page.getBlockCount(); b++) {
                    row.append(BlockTestUtils.valuesAtPositions(page.getBlock(b), p, p + 1)).append('|');
                }
                rows.add(row.toString());
            }
        }
        Collections.sort(rows);
        return rows;
    }

    /** The sort values of each group in {@code pages}, sorted. */
    private static Map<Long, List<Long>> byGroup(List<Page> pages) {
        Map<Long, List<Long>> byGroup = new HashMap<>();
        for (Page page : pages) {
            LongBlock sorts = page.getBlock(0);
            LongBlock groups = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                byGroup.computeIfAbsent(groups.getLong(p), k -> new ArrayList<>()).add(sorts.getLong(p));
            }
        }
        byGroup.values().forEach(Collections::sort);
        return byGroup;
    }

    private static List<Page> drain(GroupedTopNOperator op) {
        op.finish();
        List<Page> output = new ArrayList<>();
        for (int i = 0; i < 100_000 && op.isFinished() == false; i++) {
            Page page = op.getOutput();
            if (page != null) {
                output.add(page);
            }
        }
        assertTrue(op.isFinished());
        return output;
    }

    /**
     * Pages of distinct sort values and group keys with nulls and, rarely, multivalues; later pages bring new groups, so
     * that some are seen on both sides of a freeze, and some held groups get rows after it with room in their queue.
     */
    private List<Page> randomPages(BlockFactory blockFactory) {
        List<Long> sorts = new ArrayList<>();
        int pages = between(3, 10);
        int[] sizes = new int[pages];
        for (int i = 0; i < pages; i++) {
            sizes[i] = between(20, 200);
            for (int p = 0; p < sizes[i]; p++) {
                sorts.add((long) sorts.size());
            }
        }
        Collections.shuffle(sorts, random());
        List<Page> input = new ArrayList<>();
        int next = 0;
        for (int i = 0; i < pages; i++) {
            try (
                LongBlock.Builder sort = blockFactory.newLongBlockBuilder(sizes[i]);
                LongBlock.Builder group = blockFactory.newLongBlockBuilder(sizes[i])
            ) {
                for (int p = 0; p < sizes[i]; p++) {
                    sort.appendLong(sorts.get(next++));
                    if (rarely()) {
                        group.appendNull();
                    } else if (rarely()) {
                        group.beginPositionEntry();
                        group.appendLong(between(0, 5));
                        group.appendLong(between(0, 5));
                        group.endPositionEntry();
                    } else {
                        group.appendLong(between(0, 20 * (i + 1)));
                    }
                }
                input.add(new Page(sort.build(), group.build()));
            }
        }
        return input;
    }

    /**
     * A freeze part way through the input: the groups held keep competing in memory, a held group whose queue has room
     * when a row comes gives up memory and takes its top rows in the replay, new groups replay, multivalued and null
     * keys included, and the output is the resident operator's.
     */
    public void testFrozenGroupsKeepCompetingAndNewGroupsReplay() {
        int limit = between(1, 4);
        List<Page> input = randomPages(blockFactory());
        List<String> expected = resident(limit, copy(input));
        long inputRows = input.stream().mapToInt(Page::getPositionCount).sum();
        int freezeAt = between(1, input.size() - 1);
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit).get(ctx)) {
            for (int i = 0; i < input.size(); i++) {
                if (i == freezeAt) {
                    pastBudget(ctx, true);
                }
                op.addInput(input.get(i));
                assertThat("nothing is emitted before the end of the input", op.getOutput(), equalTo(null));
            }
            // the replay runs with the whole budget back
            pastBudget(ctx, false);
            output.addAll(drain(op));
            assertThat(rows(output), equalTo(expected));
            GroupedTopNOperatorStatus status = (GroupedTopNOperatorStatus) op.status();
            assertThat(status.rowsReceived(), equalTo(inputRows));
            assertThat("the pages after the freeze held new groups", status.rowsSpilled(), greaterThan(0L));
            assertThat(status.partitionsReplayed(), greaterThan(0));
            assertThat(status.rowsEmitted(), equalTo((long) output.stream().mapToInt(Page::getPositionCount).sum()));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * The three kinds of rows after the freeze, one by one: a row of a full held group competes in memory, a row of a
     * held group with room sends it to the runs with the rows it holds, ahead of its own, and a row of a new group goes
     * to the runs.
     */
    public void testHeldGroupsCompeteSplitOrStay() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(3).get(ctx)) {
            // group 1 holds two rows, room for one more; group 2 is full
            op.addInput(page(blockFactory, new long[] { 10, 20, 1, 2, 3 }, new long[] { 1, 1, 2, 2, 2 }));
            pastBudget(ctx, true);
            // 5 splits group 1, 0 beats group 2's worst and 9 doesn't, 7 starts group 3
            op.addInput(page(blockFactory, new long[] { 5, 0, 9, 7 }, new long[] { 1, 2, 2, 3 }));
            pastBudget(ctx, false);
            GroupedTopNOperatorStatus frozen = (GroupedTopNOperatorStatus) op.status();
            assertThat("the rows of groups 1 and 3, and the two rows group 1 held", frozen.rowsSpilled(), equalTo(4L));
            output.addAll(drain(op));
            assertThat(byGroup(output), equalTo(Map.of(1L, List.of(5L, 10L, 20L), 2L, List.of(0L, 1L, 2L), 3L, List.of(7L))));
            GroupedTopNOperatorStatus status = (GroupedTopNOperatorStatus) op.status();
            assertThat("nothing more at the end of the input", status.rowsSpilled(), equalTo(4L));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    private static final List<ElementType> TIE_TYPES = List.of(ElementType.LONG, ElementType.LONG, ElementType.LONG);
    private static final List<TopNEncoder> TIE_ENCODERS = List.of(
        TopNEncoder.DEFAULT_SORTABLE,
        TopNEncoder.DEFAULT_UNSORTABLE,
        TopNEncoder.DEFAULT_UNSORTABLE
    );

    /** Rows of {@code (sort, group, sequence)}: the sequence tells apart rows that tie on the sort key. */
    private static GroupedTopNOperator.GroupedTopNOperatorFactory tieFactory(int limit, GroupedTopNOperator.OutputOrdering ordering) {
        return new GroupedTopNOperator.GroupedTopNOperatorFactory(
            limit,
            TIE_TYPES,
            TIE_ENCODERS,
            ASC,
            List.of(1),
            100,
            Long.MAX_VALUE,
            ordering
        );
    }

    private static Page tiePage(BlockFactory blockFactory, long[] sorts, long[] groups, long[] seqs) {
        return new Page(
            blockFactory.newLongArrayVector(sorts, sorts.length).asBlock(),
            blockFactory.newLongArrayVector(groups, groups.length).asBlock(),
            blockFactory.newLongArrayVector(seqs, seqs.length).asBlock()
        );
    }

    /** The {@code sort|sequence} of the rows each group kept, sorted: which of the rows that tie were kept. */
    private static Map<Long, List<String>> keptByGroup(List<Page> pages) {
        Map<Long, List<String>> kept = new HashMap<>();
        for (Page page : pages) {
            LongBlock sorts = page.getBlock(0);
            LongBlock groups = page.getBlock(1);
            LongBlock seqs = page.getBlock(2);
            for (int p = 0; p < page.getPositionCount(); p++) {
                kept.computeIfAbsent(groups.getLong(p), k -> new ArrayList<>()).add(sorts.getLong(p) + "|" + seqs.getLong(p));
            }
        }
        kept.values().forEach(Collections::sort);
        return kept;
    }

    private List<Page> runResident(GroupedTopNOperator.GroupedTopNOperatorFactory factory, List<Page> input) {
        BlockFactory blockFactory = blockFactory();
        try (GroupedTopNOperator op = factory.get(new DriverContext(blockFactory.bigArrays(), blockFactory, null))) {
            for (Page page : input) {
                op.addInput(page);
            }
            return drain(op);
        }
    }

    /**
     * A group with room at the freeze gets rows that tie with the one it holds: the resident operator keeps the rows
     * that came first, and so does the spilling one, which sends the held row to the run ahead of the later ones.
     */
    public void testTiesOfASplitGroupKeepTheRowsThatCameFirst() {
        GroupedTopNOperator.OutputOrdering ordering = randomFrom(GroupedTopNOperator.OutputOrdering.values());
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = tieFactory(2, ordering).get(ctx)) {
            op.addInput(tiePage(blockFactory, new long[] { 5 }, new long[] { 1 }, new long[] { 0 }));
            pastBudget(ctx, true);
            op.addInput(tiePage(blockFactory, new long[] { 5, 5 }, new long[] { 1, 1 }, new long[] { 1, 2 }));
            pastBudget(ctx, false);
            output.addAll(drain(op));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(3L));
            assertThat(keptByGroup(output), equalTo(Map.of(1L, List.of("5|0", "5|1"))));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Sort values of a handful of distinct values, so that rows tie at every group's cut, across a freeze part way and,
     * half the time, replays that freeze again down to the deepest level: every group keeps the very rows the resident
     * operator keeps, which of those that tie being up to its queue's heap, and a sorted stage gives them in sort order.
     */
    public void testTiesKeepTheRowsOfTheResidentOperatorAtEveryStage() {
        GroupedTopNOperator.OutputOrdering ordering = randomFrom(GroupedTopNOperator.OutputOrdering.values());
        int limit = between(1, 4);
        BlockFactory inputFactory = blockFactory();
        List<Page> input = new ArrayList<>();
        int pages = between(3, 10);
        long seq = 0;
        for (int i = 0; i < pages; i++) {
            int size = between(20, 200);
            long[] sorts = new long[size];
            long[] groups = new long[size];
            long[] seqs = new long[size];
            for (int p = 0; p < size; p++) {
                sorts[p] = between(0, 3);
                // later pages bring new groups, and more rows of the old ones, some of which have room at the freeze
                groups[p] = between(0, 10 * (i + 1));
                seqs[p] = seq++;
            }
            input.add(tiePage(inputFactory, sorts, groups, seqs));
        }
        List<Page> residentOutput = runResident(tieFactory(limit, ordering), copy(input));
        Map<Long, List<String>> expected;
        try {
            expected = keptByGroup(residentOutput);
        } finally {
            residentOutput.forEach(Page::releaseBlocks);
        }
        boolean replaysFreeze = randomBoolean();
        int freezeAt = between(1, pages - 1);
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = tieFactory(limit, ordering).get(ctx)) {
            for (int i = 0; i < pages; i++) {
                if (i == freezeAt) {
                    pastBudget(ctx, true);
                }
                op.addInput(input.get(i));
            }
            if (replaysFreeze == false) {
                pastBudget(ctx, false);
            }
            output.addAll(drain(op));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), greaterThan(0L));
            assertThat(keptByGroup(output), equalTo(expected));
            if (ordering == GroupedTopNOperator.OutputOrdering.SORTED) {
                List<Long> sorts = new ArrayList<>();
                for (Page page : output) {
                    LongBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        sorts.add(block.getLong(p));
                    }
                }
                assertThat("in sort order", sorts, equalTo(sorts.stream().sorted().toList()));
            }
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * With the budget gone, every replay freezes again with another seed, down to the deepest level, which stays in memory:
     * the output is still the resident operator's.
     */
    public void testReplaysFreezeAgainDownToTheDeepestLevel() {
        int limit = between(1, 3);
        List<Page> input = randomPages(blockFactory());
        List<String> expected = resident(limit, copy(input));
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit).get(ctx)) {
            for (Page page : input) {
                op.addInput(page);
            }
            output.addAll(drain(op));
            assertThat(rows(output), equalTo(expected));
            assertThat("runs at more than one level", op.spillStatus().spillRuns(), greaterThan(1));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A breaker trip at a row is the freeze, in the middle of a page: the rows before it are in their queues and stay
     * there, the row that tripped and the rest of the page go through the frozen path. Each group has two rows in each
     * of two pages, so a row offered twice, or lost, shows in the groups' top rows. The query's budget is never crossed.
     */
    public void testATripAtARowFreezesInTheMiddleOfThePage() {
        int limit = between(1, 3);
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        // the query's other drivers hold half its budget, which arms the operator; the budget is far from crossed, so
        // only the trip freezes
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        long otherDrivers = ByteSizeValue.ofMb(512).getBytes();
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        BlockFactory blockFactory = ctx.blockFactory();
        TrippingBreaker breaker = new TrippingBreaker(ctx.breaker());
        int half = 50;
        int pages = 10;
        List<Long> sorts = new ArrayList<>();
        for (long s = 0; s < pages * 2L * half; s++) {
            sorts.add(s);
        }
        Collections.shuffle(sorts, random());
        Map<Long, List<Long>> expected = new HashMap<>();
        List<Page> output = new ArrayList<>();
        int trippedAt = between(2, pages - 2);
        long rows = 0;
        try (
            GroupedTopNOperator op = new GroupedTopNOperator(
                blockFactory,
                breaker,
                limit,
                TYPES,
                ENCODERS,
                ASC,
                new int[] { 1 },
                100,
                Long.MAX_VALUE,
                GroupedTopNOperator.OutputOrdering.NOT_SORTED,
                ctx,
                0,
                0,
                null
            )
        ) {
            int next = 0;
            for (int p = 0; p < pages; p++) {
                // the second half of the last page's groups and as many new ones, each twice
                long[] groups = new long[2 * half];
                long[] values = new long[2 * half];
                for (int i = 0; i < 2 * half; i++) {
                    groups[i] = (long) p * half / 2 + (i % half);
                    values[i] = sorts.get(next++);
                    expected.computeIfAbsent(groups[i], k -> new ArrayList<>()).add(values[i]);
                }
                rows += groups.length;
                if (p == trippedAt) {
                    // the page's own allocations come first: trip a few rows in
                    breaker.tripAt = between(1, 20);
                }
                op.addInput(page(blockFactory, values, groups));
            }
            assertThat("the breaker tripped", breaker.tripped, equalTo(true));
            GroupedTopNOperatorStatus frozen = (GroupedTopNOperatorStatus) op.status();
            assertThat("and froze the operator", frozen.rowsSpilled(), greaterThan(0L));
            output.addAll(drain(op));
            Map<Long, List<Long>> emitted = byGroup(output);
            for (List<Long> values : expected.values()) {
                Collections.sort(values);
                values.subList(Math.min(limit, values.size()), values.size()).clear();
            }
            assertThat(emitted, equalTo(expected));
            assertThat(op.status().toString(), ((GroupedTopNOperatorStatus) op.status()).rowsReceived(), equalTo(rows));
        } finally {
            output.forEach(Page::releaseBlocks);
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
        }
    }

    /**
     * Under pressure the operator arms once its own size reaches the minimum, which it works out from walks over its
     * queues spaced by the rows it created, extrapolated between them: the writer is asked for at the first page after
     * the operator's size passed the minimum, give or take the share the extrapolation may miss.
     */
    public void testArmsAtTheOwnStateMinimum() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long min = ByteSizeValue.ofKb(between(256, 2048)).getBytes();
        DriverContext ctx = spillingDriverContext(BUDGET, min, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // half way to the budget: the pressure that arms an operator past the minimum
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        int limit = between(1, 4);
        int rowsPerGroup = between(1, 2 * limit);
        long next = 0;
        try (GroupedTopNOperator op = factory(limit).get(ctx)) {
            for (int p = 0; p < 10_000; p++) {
                long before = op.ramBytesUsed();
                int positions = between(100, 1000);
                long[] sorts = new long[positions];
                long[] groups = new long[positions];
                for (int i = 0; i < positions; i++) {
                    sorts[i] = randomLong();
                    groups[i] = next++ / rowsPerGroup;
                }
                op.addInput(page(blockFactory, sorts, groups));
                if (store.operationsAccepted() > 0) {
                    assertThat("armed at page [" + p + "]", before, greaterThan(min * 7 / 8));
                    return;
                }
                assertThat("not armed at page [" + p + "]", before, lessThan(min + min / 8));
            }
            fail("never armed");
        }
    }

    /**
     * A state spread over several operators of one query that are each small: the minimum an operator has to hold is
     * production's 16 MB, which none of them ever holds, and the query's budget is far under it. Each operator arms at
     * its even share of half the budget and spills when the query crosses the budget, with the right rows.
     */
    public void testOperatorsThatShareTheStateSpillAtTheirShare() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        int operators = between(2, 6);
        long min = ByteSizeValue.ofMb(16).getBytes();
        // 1 MB an operator at half the budget
        ByteSizeValue budget = ByteSizeValue.ofMb(2L * operators);
        List<DriverContext> contexts = new ArrayList<>();
        contexts.add(spillingDriverContext(budget, min, store, EsExecutors.DIRECT_EXECUTOR_SERVICE));
        while (contexts.size() < operators) {
            contexts.add(spillingDriverContext(contexts.get(0)));
        }
        List<GroupedTopNOperator> ops = new ArrayList<>();
        List<Map<Long, List<Long>>> expected = new ArrayList<>();
        List<Page> output = new ArrayList<>();
        try {
            for (DriverContext ctx : contexts) {
                ops.add(factory(1).get(ctx));
                expected.add(new HashMap<>());
            }
            assertThat(
                "the share of half the budget",
                contexts.get(0).queryScope().minSpillBytes(),
                equalTo(budget.getBytes() / 2 / operators)
            );
            long largest = 0;
            long next = 0;
            // every row a new group, the operators taking their pages in turn, well past the budget
            for (int p = 0; p < 40; p++) {
                for (int o = 0; o < operators; o++) {
                    long[] sorts = new long[500];
                    long[] groups = new long[500];
                    for (int i = 0; i < sorts.length; i++) {
                        sorts[i] = randomLong();
                        groups[i] = next++;
                        expected.get(o).put(groups[i], List.of(sorts[i]));
                    }
                    ops.get(o).addInput(page(contexts.get(o).blockFactory(), sorts, groups));
                    largest = Math.max(largest, ops.get(o).ramBytesUsed());
                }
            }
            assertThat("no operator ever held the configured minimum", largest, lessThan(min));
            for (int o = 0; o < operators; o++) {
                GroupedTopNOperatorStatus status = (GroupedTopNOperatorStatus) ops.get(o).status();
                assertThat("operator [" + o + "] of [" + operators + "] spilled", status.rowsSpilled(), greaterThan(0L));
                List<Page> pages = drain(ops.get(o));
                output.addAll(pages);
                assertThat("operator [" + o + "]", byGroup(pages), equalTo(expected.get(o)));
            }
        } finally {
            output.forEach(Page::releaseBlocks);
            Releasables.close(ops);
        }
    }

    /**
     * Rows that grow in place create no row: wide rows that take the place of narrow ones in queues that are full. The
     * operator's own size follows them all the same, and it arms within a few pages of holding the minimum.
     */
    public void testRowsThatGrowInPlaceArmTheOperator() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long min = ByteSizeValue.ofMb(1).getBytes();
        DriverContext ctx = spillingDriverContext(BUDGET, min, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // half way to the budget: the pressure that arms an operator past the minimum
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        int limit = 4;
        int groups = 16;
        long sort = 1_000_000;
        int pastTheMinimumAt = -1;
        GroupedTopNOperator.GroupedTopNOperatorFactory factory = new GroupedTopNOperator.GroupedTopNOperatorFactory(
            limit,
            List.of(ElementType.LONG, ElementType.LONG, ElementType.BYTES_REF),
            List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE, TopNEncoder.DEFAULT_UNSORTABLE),
            ASC,
            List.of(1),
            100,
            Long.MAX_VALUE,
            GroupedTopNOperator.OutputOrdering.NOT_SORTED
        );
        try (GroupedTopNOperator op = factory.get(ctx)) {
            for (int p = 0; p < 40; p++) {
                if (pastTheMinimumAt < 0 && op.ramBytesUsed() >= min) {
                    pastTheMinimumAt = p;
                }
                // the first page fills every queue with narrow rows; each later row beats its group's top and is wide
                int rows = p == 0 ? limit * groups : groups;
                byte[] payload = new byte[p == 0 ? 8 : 64 * 1024];
                long[] sorts = new long[rows];
                long[] keys = new long[rows];
                try (BytesRefBlock.Builder payloads = blockFactory.newBytesRefBlockBuilder(rows)) {
                    for (int i = 0; i < rows; i++) {
                        sorts[i] = sort--;
                        keys[i] = i % groups;
                        payloads.appendBytesRef(new BytesRef(payload));
                    }
                    Page page = page(blockFactory, sorts, keys);
                    op.addInput(page.appendBlock(payloads.build()));
                }
                if (store.operationsAccepted() > 0) {
                    assertThat("not armed below the minimum", pastTheMinimumAt, greaterThan(0));
                    // a sample reads one row of each queue, another at every page: in as many pages as a queue holds rows
                    assertThat("armed soon after", p, lessThanOrEqualTo(pastTheMinimumAt + limit));
                    return;
                }
            }
            fail("never armed, holding [" + op.ramBytesUsed() + "] bytes with a minimum of [" + min + "]");
        }
    }

    /**
     * An operator whose query may spill and that is not armed runs the loop it runs without spilling, the method
     * itself and no copy of it: a trip at a row comes out of that method, not out of the armed operator's.
     */
    public void testAnUnarmedOperatorRunsTheResidentLoop() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        // far from its budget: the operator never arms
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        BlockFactory blockFactory = ctx.blockFactory();
        TrippingBreaker breaker = new TrippingBreaker(ctx.breaker());
        try (
            GroupedTopNOperator op = new GroupedTopNOperator(
                blockFactory,
                breaker,
                1,
                TYPES,
                ENCODERS,
                ASC,
                new int[] { 1 },
                100,
                Long.MAX_VALUE,
                GroupedTopNOperator.OutputOrdering.NOT_SORTED,
                ctx,
                0,
                0,
                null
            )
        ) {
            op.addInput(page(blockFactory, new long[] { 5, 3, 4 }, new long[] { 1, 2, 1 }));
            // the rows of new groups charge the breaker: trip at one of them
            breaker.tripAt = between(0, 3);
            Page page = page(blockFactory, new long[] { 0, 7, 6, 9 }, new long[] { 3, 4, 5, 6 });
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> op.addInput(page));
            List<String> frames = Arrays.stream(e.getStackTrace()).map(f -> f.getClassName() + "." + f.getMethodName()).toList();
            assertThat(frames, hasItem(GroupedTopNOperator.class.getName() + ".addInputResident"));
            assertThat(frames, not(hasItem(containsString("admitOrFreeze"))));
            assertThat("nothing was asked of the store", store.operationsAccepted(), equalTo(0));
        }
    }

    /**
     * Wide rows in the last groups only, of a count the sample of the operator's size does not divide: they take the
     * place of narrow rows, and the groups before them stay narrow. The sample comes to those groups as to any
     * other, and the operator arms as soon as it holds the minimum.
     */
    public void testWideRowsOfTheLastGroupsArmTheOperator() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long min = ByteSizeValue.ofMb(1).getBytes();
        DriverContext ctx = spillingDriverContext(BUDGET, min, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // half way to the budget: the pressure that arms an operator past the minimum
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        // one row a group; the wide rows are those of the groups past the last multiple of the sample's rows
        int groups = between(1, 3) * GroupedQueue.SAMPLE_ROWS + between(8, GroupedQueue.SAMPLE_ROWS - 1);
        int wideGroups = groups % GroupedQueue.SAMPLE_ROWS;
        long sort = 1_000_000;
        int pastTheMinimumAt = -1;
        GroupedTopNOperator.GroupedTopNOperatorFactory factory = new GroupedTopNOperator.GroupedTopNOperatorFactory(
            1,
            List.of(ElementType.LONG, ElementType.LONG, ElementType.BYTES_REF),
            List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE, TopNEncoder.DEFAULT_UNSORTABLE),
            ASC,
            List.of(1),
            100,
            Long.MAX_VALUE,
            GroupedTopNOperator.OutputOrdering.NOT_SORTED
        );
        try (GroupedTopNOperator op = factory.get(ctx)) {
            for (int p = 0; p < 40; p++) {
                if (pastTheMinimumAt < 0 && op.ramBytesUsed() >= min) {
                    pastTheMinimumAt = p;
                }
                // the first page gives every group a narrow row, in the order of the groups; each later row beats the
                // row of one of the last groups and is wide
                int rows = p == 0 ? groups : wideGroups;
                byte[] payload = new byte[p == 0 ? 8 : 256 * 1024];
                long[] sorts = new long[rows];
                long[] keys = new long[rows];
                try (BytesRefBlock.Builder payloads = blockFactory.newBytesRefBlockBuilder(rows)) {
                    for (int i = 0; i < rows; i++) {
                        sorts[i] = sort--;
                        keys[i] = p == 0 ? i : groups - wideGroups + i;
                        payloads.appendBytesRef(new BytesRef(payload));
                    }
                    Page page = page(blockFactory, sorts, keys);
                    op.addInput(page.appendBlock(payloads.build()));
                }
                if (store.operationsAccepted() > 0) {
                    assertThat("not armed below the minimum", pastTheMinimumAt, greaterThan(0));
                    // whichever group a sample starts at, two or more of those it reads are among the last: enough
                    // of these rows to put the estimate past the minimum
                    assertThat("armed at once", p, equalTo(pastTheMinimumAt));
                    return;
                }
            }
            fail("never armed, holding [" + op.ramBytesUsed() + "] bytes with a minimum of [" + min + "]");
        }
    }

    /**
     * The store's cap refuses a write of the partition runs after the freeze, the codec on a pool of its own: the
     * query fails with the store's exception as the driver's own, which has the status of a full store and names the
     * setting to raise, not with a server error two causes above it, and releases everything.
     */
    public void testAWritePastTheStoresCapFailsWithTheStoresException() throws Exception {
        // frozen from the start: every group goes to the partition runs, which pass the cap
        storesCapAfterTheFreeze(randomFrom(GroupedTopNOperator.OutputOrdering.values()), 0, 200);
    }

    /**
     * As {@link #testAWritePastTheStoresCapFailsWithTheStoresException} for the sorted stage, whose writers and merge
     * the operator drives itself, not the replay: the partition runs stay below the cap, and the run of the groups
     * held at the freeze, written at the finish, passes it.
     */
    public void testASortedWritePastTheStoresCapFailsWithTheStoresException() throws Exception {
        storesCapAfterTheFreeze(GroupedTopNOperator.OutputOrdering.SORTED, 40, 43);
    }

    /**
     * @param pagesHeld the pages taken before the query passes its budget: their groups stay in memory, the page after
     *                  them arms the operator and the one after that freezes it
     */
    private void storesCapAfterTheFreeze(GroupedTopNOperator.OutputOrdering ordering, int pagesHeld, int pages) throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            randomFrom(MemorySpillStore.Completion.INLINE, MemorySpillStore.Completion.EXECUTOR),
            threadPool.generic(),
            ByteSizeValue.ofKb(600).getBytes(),
            "test.spill",
            new Random(randomLong())
        );
        List<Page> input = new ArrayList<>();
        BlockFactory inputFactory = blockFactory();
        for (int p = 0; p < pages; p++) {
            long[] sorts = new long[2000];
            long[] groups = new long[2000];
            for (int i = 0; i < 2000; i++) {
                sorts[i] = randomLong();
                groups[i] = p * 2000L + i;
            }
            input.add(page(inputFactory, sorts, groups));
        }
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, codec());
        Iterator<Page> pagesToGive = input.iterator();
        AtomicInteger given = new AtomicInteger();
        Iterator<Page> source = new Iterator<>() {
            @Override
            public boolean hasNext() {
                return pagesToGive.hasNext();
            }

            @Override
            public Page next() {
                if (given.getAndIncrement() == pagesHeld) {
                    // the rest of the query takes it past its budget
                    pastBudget(ctx, true);
                }
                return pagesToGive.next();
            }
        };
        GroupedTopNOperator op = factory(1, ordering).get(ctx);
        Exception e = expectThrows(Exception.class, () -> new TestDriverRunner().builder(ctx).input(source).run(op));
        assertThat(e.toString(), e, instanceOf(SpillLimitExceededException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.INSUFFICIENT_STORAGE));
        assertThat(e.getMessage(), containsString("test.spill"));
        assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), greaterThan(0L));
        assertBusy(() -> assertThat(store.pendingOperations(), equalTo(0)));
        assertThat(store.liveReaders(), equalTo(0));
    }

    /**
     * The breaker refuses a write of a run after the freeze, as the run writer's index past its allowance or a backend
     * that charges the breaker would, the partition runs' or the sorted stage's: the query fails with the breaker's
     * exception as the driver's own, not with the writer's "failed earlier" wrapping it for the records queued after
     * it, and releases everything.
     */
    public void testARefusedWriteAfterTheFreezeFailsWithTheBreakersException() throws Exception {
        MemorySpillStore store = store(randomFrom(MemorySpillStore.Completion.INLINE, MemorySpillStore.Completion.EXECUTOR));
        store.setFailureInjection(
            op -> op.equals("append") ? new CircuitBreakingException("spill run refused", 16, 8, CircuitBreaker.Durability.TRANSIENT) : null
        );
        List<Page> input = new ArrayList<>();
        BlockFactory inputFactory = blockFactory();
        for (int p = 0; p < 20; p++) {
            long[] sorts = new long[2000];
            long[] groups = new long[2000];
            for (int i = 0; i < 2000; i++) {
                sorts[i] = randomLong();
                groups[i] = p * 2000L + i;
            }
            input.add(page(inputFactory, sorts, groups));
        }
        // a budget of a byte: the operator freezes at its first page and every group goes to the runs
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        GroupedTopNOperator op = factory(1, randomFrom(GroupedTopNOperator.OutputOrdering.values())).get(ctx);
        Exception e = expectThrows(Exception.class, () -> new TestDriverRunner().builder(ctx).input(input).run(op));
        assertThat(e.toString(), e, instanceOf(CircuitBreakingException.class));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.TOO_MANY_REQUESTS));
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
        refusedHeadroomLeavesTheOperatorResident(ctx, store, 1);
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
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(1).get(ctx)) {
            op.addInput(page(blockFactory, new long[] { 3, 2, 1 }, new long[] { 1, 2, 1 }));
            assertFalse("armed, no page before the store answers", op.needsInput());
            assertThat("the reserve is held", ctx.breaker().getUsed(), greaterThanOrEqualTo(KeyedSpill.ROUTING_RESERVE_BYTES));
            assertThat(store.releaseAll(), greaterThan(0));
            assertTrue("refused: nothing to wait for", op.isBlocked().listener().isDone());
            assertThat("and the reserve went back with it", ctx.breaker().getUsed(), lessThan(KeyedSpill.ROUTING_RESERVE_BYTES));
            assertTrue(op.needsInput());
            op.addInput(page(blockFactory, new long[] { 0, 5 }, new long[] { 1, 3 }));
            assertThat("the writer was asked for once", store.operationsAccepted(), equalTo(1));
            output.addAll(drain(op));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            assertThat(byGroup(output), equalTo(Map.of(1L, List.of(0L), 2L, List.of(2L), 3L, List.of(5L))));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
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
        Map<Long, List<Long>> expected = new HashMap<>();
        for (int p = 0; p < pages; p++) {
            long[] sorts = new long[rows];
            long[] groups = new long[rows];
            for (int i = 0; i < rows; i++) {
                sorts[i] = randomLongBetween(0, 1000);
                // a row a group: every row is its group's top
                groups[i] = (long) p * rows + i;
                expected.put(groups[i], List.of(sorts[i]));
            }
            input.add(page(inputFactory, sorts, groups));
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
        GroupedTopNOperator op = factory(1, randomFrom(GroupedTopNOperator.OutputOrdering.values())).get(ctx);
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
                    assertThat(
                        "the page after the wait froze the operator",
                        ((GroupedTopNOperatorStatus) op.status()).rowsSpilled(),
                        greaterThan(0L)
                    );
                    assertThat(byGroup(results), equalTo(expected));
                }
                case REFUSED, INPUT_ENDS -> {
                    done.actionGet();
                    assertThat("the operator stayed in memory", ((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
                    assertThat(byGroup(results), equalTo(expected));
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
     * The breaker refuses the key encoder, which is made with the reserve and before a writer is asked for: the
     * operator gives the reserve back and stays in memory, and the store never hears of it.
     */
    public void testATripAtTheKeyEncoderAsksForNoWriter() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext scoped = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // half way to the budget: the pressure that arms the operator at its first page
        pastBudget(scoped, false);
        TrippingBreaker breaker = new TrippingBreaker(scoped.breaker());
        breaker.tripOn = "group-key-encoder";
        // a driver of the same query whose breaker refuses the encoder
        BlockFactory blockFactory = new BlockFactory(breaker, scoped.bigArrays());
        DriverContext ctx = new DriverContext(scoped.bigArrays(), blockFactory, null, "test", scoped.queryScope());
        long restOfTheQuery = scoped.breaker().getUsed();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(1).get(ctx)) {
            op.addInput(page(blockFactory, new long[] { 5, 3, 4 }, new long[] { 1, 2, 1 }));
            op.addInput(page(blockFactory, new long[] { 0, 7, 6 }, new long[] { 3, 1, 4 }));
            assertThat("the encoder was refused", breaker.tripped, equalTo(true));
            assertThat("no writer was asked for", store.operationsAccepted(), equalTo(0));
            assertThat("the reserve went back", scoped.breaker().getUsed() - restOfTheQuery, lessThan(KeyedSpill.ROUTING_RESERVE_BYTES));
            op.addInput(page(blockFactory, new long[] { 2, 8, 1 }, new long[] { 4, 5, 2 }));
            assertThat("and is not asked for again", store.operationsAccepted(), equalTo(0));
            output.addAll(drain(op));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            assertThat(
                byGroup(output),
                equalTo(Map.of(1L, List.of(4L), 2L, List.of(1L), 3L, List.of(0L), 4L, List.of(2L), 5L, List.of(8L)))
            );
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A node too full for the reserve: the breaker refuses it once and the operator, armed, stays in memory with
     * nothing routed and no writer, and asks no more, so the node's breaker trips once rather than at every page.
     */
    public void testARefusedReserveLeavesTheOperatorResident() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long otherDrivers = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(otherDrivers + KeyedSpill.ROUTING_RESERVE_BYTES / 2));
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(2 * otherDrivers),
            0,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the query's other drivers hold half its budget, which arms the operator from its first page
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        try {
            refusedHeadroomLeavesTheOperatorResident(ctx, store, 0);
        } finally {
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
        }
        assertThat("the reserve was refused once", node.breaker().getTrippedCount(), equalTo(1L));
    }

    private void refusedHeadroomLeavesTheOperatorResident(DriverContext ctx, MemorySpillStore store, int writersAskedFor) {
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(1).get(ctx)) {
            op.addInput(page(blockFactory, new long[] { 5, 3, 4 }, new long[] { 1, 2, 1 }));
            op.addInput(page(blockFactory, new long[] { 0, 7, 6 }, new long[] { 3, 1, 4 }));
            op.addInput(page(blockFactory, new long[] { 2, 8, 1 }, new long[] { 4, 5, 2 }));
            assertThat("the writer was asked for no more", store.operationsAccepted(), equalTo(writersAskedFor));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            output.addAll(drain(op));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            assertThat(
                byGroup(output),
                equalTo(Map.of(1L, List.of(4L), 2L, List.of(1L), 3L, List.of(0L), 4L, List.of(2L), 5L, List.of(8L)))
            );
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A node with a real limit over a range of room for the operator, the input charged to it as a driver's is, and
     * what each room makes of it. Without the room for the minimum, the reserve and the writer the operator fails with
     * the trip, as it does without spilling. From there on it freezes at a trip of its own, the frozen path allocating
     * from the reserve it held, takes the whole input with no other trip, which {@link #tripOnAFullNode} fails for,
     * and finishes with each group's top rows.
     * <p>
     * In between lies a band, kept here as it is: with two or three rows a group a partition's operator is large
     * enough to arm in turn, and where the room holds its reserve and its writer and then less than a window of the
     * run, the reader of the run trips. The query fails with the breaker's exception and everything released, as one
     * without spilling does on a full node. A smaller room refuses that reserve and the partition is replayed in
     * memory; a larger one has the window.
     * <p>
     * The outcomes are those of this input, byte for byte; the rooms are 200 kb or more from where one changes.
     */
    public void testATripOnAFullNodeFreezesOrFailsAsResident() {
        int limit = between(1, 3);
        GroupedTopNOperator.OutputOrdering ordering = randomFrom(GroupedTopNOperator.OutputOrdering.values());
        Map<Long, FullNode> rooms = new LinkedHashMap<>();
        for (long roomKb : new long[] { 1100, 1500, 2000, 2600, 3000, 3400 }) {
            rooms.put(roomKb, FullNode.TRIPPED_RESIDENT);
        }
        switch (limit) {
            case 1 -> {
                rooms.put(4000L, FullNode.FROZE_AND_FINISHED);
                rooms.put(5000L, FullNode.FROZE_AND_FINISHED);
            }
            case 2 -> {
                rooms.put(4400L, FullNode.FROZE_AND_TRIPPED_AT_THE_FINISH);
                rooms.put(5000L, FullNode.FROZE_AND_FINISHED);
            }
            case 3 -> rooms.put(4700L, FullNode.FROZE_AND_TRIPPED_AT_THE_FINISH);
            default -> throw new AssertionError(limit);
        }
        for (long roomKb : new long[] { 6000, 8000, 12000, 16000 }) {
            rooms.put(roomKb, FullNode.FROZE_AND_FINISHED);
        }
        rooms.forEach(
            (roomKb, outcome) -> assertThat(
                "room [" + roomKb + "] kb, top [" + limit + "], " + ordering,
                tripOnAFullNode(limit, ordering, ByteSizeValue.ofKb(roomKb).getBytes(), -1),
                equalTo(outcome)
            )
        );
    }

    /**
     * A replay at the deepest level never spills, so it asks for nothing: not for the reserve, which the node here
     * would refuse, at any page, and not for a writer.
     */
    public void testTheDeepestReplayAsksForNoReserve() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        long otherDrivers = ByteSizeValue.ofMb(64).getBytes();
        BlockFactory node = blockFactory(ByteSizeValue.ofBytes(otherDrivers + KeyedSpill.ROUTING_RESERVE_BYTES / 2));
        DriverContext ctx = spillingDriverContext(
            node,
            ByteSizeValue.ofBytes(2 * otherDrivers),
            0,
            store,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        // the query's other drivers hold half its budget, which arms an operator that can spill from its first page
        ctx.queryScope().breaker().addEstimateBytesAndMaybeBreak(otherDrivers, "other drivers");
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (
            GroupedTopNOperator op = new GroupedTopNOperator(
                blockFactory,
                ctx.breaker(),
                1,
                TYPES,
                ENCODERS,
                ASC,
                new int[] { 1 },
                100,
                Long.MAX_VALUE,
                GroupedTopNOperator.OutputOrdering.NOT_SORTED,
                ctx,
                KeyedSpill.MAX_DEPTH,
                0,
                null
            )
        ) {
            op.addInput(page(blockFactory, new long[] { 5, 3, 4 }, new long[] { 1, 2, 1 }));
            op.addInput(page(blockFactory, new long[] { 0, 7, 6 }, new long[] { 3, 1, 4 }));
            op.addInput(page(blockFactory, new long[] { 2, 8, 1 }, new long[] { 4, 5, 2 }));
            assertThat("the reserve was not asked for", node.breaker().getTrippedCount(), equalTo(0L));
            output.addAll(drain(op));
            assertThat(
                byGroup(output),
                equalTo(Map.of(1L, List.of(4L), 2L, List.of(1L), 3L, List.of(0L), 4L, List.of(2L), 5L, List.of(8L)))
            );
        } finally {
            output.forEach(Page::releaseBlocks);
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
        }
        assertThat("no writer was asked for", store.operationsAccepted(), equalTo(0));
    }

    /**
     * After the freeze the node's other drivers take what is free between two pages, but for what routing one page
     * takes for the moment. The frozen path goes on: the room its gathered rows grow into stays the operator's.
     */
    public void testNeighboursTakeWhatIsFreeAfterTheFreeze() {
        int limit = between(1, 3);
        GroupedTopNOperator.OutputOrdering ordering = randomFrom(GroupedTopNOperator.OutputOrdering.values());
        // pages of 2,000 rows of two longs, see tripOnAFullNode
        long slack = KeyedSpill.RECORD_BYTES + 2 * 2 * 2000 * Long.BYTES;
        // the finish has the room it has without the neighbours: past the band of testATripOnAFullNodeFreezesOrFailsAsResident
        for (long roomKb : limit == 1 ? new long[] { 4000, 6000, 8000, 12000, 16000 } : new long[] { 6000, 8000, 12000, 16000 }) {
            assertThat(
                "room [" + roomKb + "] kb",
                tripOnAFullNode(limit, ordering, ByteSizeValue.ofKb(roomKb).getBytes(), slack),
                equalTo(FullNode.FROZE_AND_FINISHED)
            );
        }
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
        /** The operator froze and took the whole input, and the finish tripped. */
        FROZE_AND_TRIPPED_AT_THE_FINISH,
        /** The operator froze, took the whole input and gave the right rows. */
        FROZE_AND_FINISHED
    }

    /**
     * What a node with {@code room} for the operator and its input makes of it; the rows are checked when it finishes.
     * A trip while the input comes fails here unless it comes before the freeze.
     * @param slack what the node's other drivers leave free between two pages once the operator has frozen: they take
     *              the rest, each time, and give it back when the input has ended; negative if they never move
     */
    private FullNode tripOnAFullNode(int limit, GroupedTopNOperator.OutputOrdering ordering, long room, long slack) {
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
        Map<Long, List<Long>> expected = new HashMap<>();
        Map<Long, List<Long>> emitted = new HashMap<>();
        boolean froze = false;
        long neighbours = 0;
        long row = 0;
        GroupedTopNOperator op = factory(limit, ordering).get(ctx);
        try {
            for (int p = 0; p < 400; p++) {
                // the second half of the last page's groups and as many new ones, each twice, with distinct sort values
                long[] groups = new long[2 * half];
                long[] sorts = new long[2 * half];
                for (int i = 0; i < 2 * half; i++) {
                    groups[i] = (long) p * half / 2 + (i % half);
                    sorts[i] = row++ * 2654435761L % 1_000_000_007L;
                }
                Block[] blocks = new Block[2];
                try {
                    blocks[0] = ctx.blockFactory().newLongArrayVector(sorts, sorts.length).asBlock();
                    blocks[1] = ctx.blockFactory().newLongArrayVector(groups, groups.length).asBlock();
                } catch (CircuitBreakingException e) {
                    // the input's own trip, as a source on a full node would see it; it keeps no half of a page
                    Releasables.close(blocks);
                    assertFalse("room [" + room + "]: a trip after the freeze, at page [" + p + "]: " + e, froze);
                    logger.info("limit [{}] {} room [{}]: a trip before the freeze, at page [{}]", limit, ordering, room, p);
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
                    logger.info("limit [{}] {} room [{}]: a trip before the freeze, at page [{}]", limit, ordering, room, p);
                    return FullNode.TRIPPED_RESIDENT;
                }
                for (int i = 0; i < groups.length; i++) {
                    List<Long> top = expected.computeIfAbsent(groups[i], k -> new ArrayList<>());
                    top.add(sorts[i]);
                    Collections.sort(top);
                    if (top.size() > limit) {
                        top.remove(limit);
                    }
                }
                froze |= ((GroupedTopNOperatorStatus) op.status()).rowsSpilled() > 0;
            }
            // the input is over: the neighbours leave, so that the finish has the room it has without them
            node.breaker().addWithoutBreaking(-neighbours);
            neighbours = 0;
            try {
                // each page is read and released as it comes, as a consumer would, so that the node holds no output
                op.finish();
                for (int rounds = 0; rounds < 1_000_000 && op.isFinished() == false; rounds++) {
                    Page page = op.getOutput();
                    if (page != null) {
                        try {
                            byGroup(List.of(page)).forEach(
                                (group, top) -> emitted.computeIfAbsent(group, k -> new ArrayList<>()).addAll(top)
                            );
                        } finally {
                            page.releaseBlocks();
                        }
                    }
                }
                assertTrue(op.isFinished());
            } catch (CircuitBreakingException e) {
                // the output is built at the finish, and a replay reads its run back and fills operators of its own: a
                // trip there fails the query as one without spilling fails, with everything released
                logger.info("limit [{}] {} room [{}]: a trip at the finish, frozen [{}]: {}", limit, ordering, room, froze, e.getMessage());
                return froze ? FullNode.FROZE_AND_TRIPPED_AT_THE_FINISH : FullNode.TRIPPED_RESIDENT;
            }
            emitted.values().forEach(Collections::sort);
            assertThat("room [" + room + "]", emitted, equalTo(expected));
            logger.info("limit [{}] {} room [{}]: finished, frozen [{}]", limit, ordering, room, froze);
            return froze ? FullNode.FROZE_AND_FINISHED : FullNode.FINISHED_RESIDENT;
        } finally {
            op.close();
            ctx.queryScope().breaker().addWithoutBreaking(-otherDrivers);
            node.breaker().addWithoutBreaking(-neighbours);
        }
    }

    /**
     * Charges the driver's breaker, and trips at the {@link #tripAt}-th charge once that's set: a trip at a chosen row,
     * with memory to spare for what the frozen path allocates. The operator's own state is what it charges here.
     */
    private static final class TrippingBreaker implements CircuitBreaker {
        private final CircuitBreaker delegate;
        private int tripAt = -1;
        /** The label of the charges to refuse, if any. */
        private String tripOn;
        private boolean tripped;

        TrippingBreaker(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (label.equals(tripOn) || (tripAt >= 0 && tripAt-- == 0)) {
                tripped = true;
                throw new CircuitBreakingException("tripped", bytes, Long.MAX_VALUE, Durability.TRANSIENT);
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
     * With a store that completes later: the operator takes no page while its writer is being created, and freezes at
     * the first page once it landed; from then on it waits for the store rather than spinning, every operation
     * blocking it until the store completes it.
     */
    public void testADelayedStoreBlocksTheOperator() throws Exception {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        BlockFactory blockFactory = ctx.blockFactory();
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(1).get(ctx)) {
            op.addInput(page(blockFactory, new long[] { 3, 2, 1 }, new long[] { 1, 2, 1 }));
            assertThat("no freeze before the writer lands", ((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(0L));
            assertFalse("armed, no page before the writer lands", op.needsInput());
            assertFalse("the driver waits for the writer", op.isBlocked().listener().isDone());
            assertThat(store.releaseAll(), greaterThan(0));
            assertTrue("the writer landed", op.isBlocked().listener().isDone());
            assertTrue(op.needsInput());
            // 0 beats group 1's row in memory, 5 starts group 3 in the runs
            op.addInput(page(blockFactory, new long[] { 0, 5 }, new long[] { 1, 3 }));
            assertThat("the writer landed", ((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(1L));
            assertThat(op.getOutput(), equalTo(null));
            op.finish();
            int rounds = 0;
            while (op.isFinished() == false) {
                assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                if (op.isBlocked().listener().isDone() == false) {
                    // what the operator waits for is either held already or on its way from the codec thread
                    assertBusy(() -> assertThat("the store holds an operation", store.heldOperations(), greaterThan(0)));
                    assertTrue("blocked on a held completion", store.releaseRandom());
                    continue;
                }
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            assertThat(byGroup(output), equalTo(Map.of(1L, List.of(0L), 2L, List.of(2L), 3L, List.of(5L))));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Closed with a write in flight, as a cancelled driver closes it: the pending operations complete, the driver's wait
     * ends and everything borrowed goes back.
     */
    public void testCloseWithAPendingWriteReleasesEverything() throws Exception {
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        BlockFactory blockFactory = ctx.blockFactory();
        GroupedTopNOperator op = factory(1).get(ctx);
        op.addInput(page(blockFactory, new long[] { 1, 2, 3 }, new long[] { 1, 2, 3 }));
        assertThat("the writer is being created", store.releaseAll(), greaterThan(0));
        op.addInput(page(blockFactory, new long[] { 4, 5 }, new long[] { 4, 5 }));
        // the end of the input writes the records of the rows gathered; the groups of the first page stay in memory
        op.finish();
        for (Page out = op.getOutput(); out != null; out = op.getOutput()) {
            out.releaseBlocks();
        }
        assertBusy(() -> assertThat("the store holds an operation", store.heldOperations(), greaterThan(0)));
        op.close();
        ctx.finish();
        awaitQuiet(ctx, store);
        assertThat(store.liveScopes(), equalTo(1));
    }

    /**
     * Waits for the driver's async actions, releasing what the store holds for as long as it waits: an operation the
     * driver waits on may be issued after the wait starts, from the codec thread as well as from this one.
     */
    static void awaitQuiet(DriverContext ctx, MemorySpillStore store) throws Exception {
        PlainActionFuture<Void> quiet = new PlainActionFuture<>();
        ctx.waitForAsyncActions(quiet);
        assertBusy(() -> {
            store.releaseAll();
            assertTrue("the driver's async actions are done", quiet.isDone());
        }, 30, TimeUnit.SECONDS);
        quiet.get();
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

    /**
     * Rows that reference documents and that a split group held in memory: they are rebuilt into pages at the end of
     * the input and spilled, and their shards stay referenced from the spill to the output, then all go back.
     */
    public void testDocumentsOfASplitGroupKeepTheirShardsPinned() {
        documentsKeepTheirShardsPinned(GroupedTopNOperator.OutputOrdering.NOT_SORTED);
    }

    /**
     * As {@link #testDocumentsOfASplitGroupKeepTheirShardsPinned}, with sorted output: the rows also pass through sorted
     * runs, which hold their shards until the merge has emitted them.
     */
    public void testDocumentsOfASortedStageKeepTheirShardsPinned() {
        documentsKeepTheirShardsPinned(GroupedTopNOperator.OutputOrdering.SORTED);
    }

    private void documentsKeepTheirShardsPinned(GroupedTopNOperator.OutputOrdering ordering) {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        BlockFactory blockFactory = ctx.blockFactory();
        CountingShards shards = new CountingShards(2);
        List<Page> output = new ArrayList<>();
        GroupedTopNOperator.GroupedTopNOperatorFactory factory = new GroupedTopNOperator.GroupedTopNOperatorFactory(
            2,
            List.of(ElementType.LONG, ElementType.LONG, ElementType.DOC),
            List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE, new DocVectorEncoder(shards)),
            ASC,
            List.of(1),
            100,
            Long.MAX_VALUE,
            ordering
        );
        try (GroupedTopNOperator op = factory.get(ctx)) {
            // group 1 holds one row, on shard 0, with room for another
            op.addInput(docPage(blockFactory, shards, new long[] { 10 }, new long[] { 1 }, new int[] { 0 }));
            pastBudget(ctx, true);
            // a row with room splits the group: its own row goes to the runs now, the row in memory at the end
            op.addInput(docPage(blockFactory, shards, new long[] { 5 }, new long[] { 1 }, new int[] { 1 }));
            pastBudget(ctx, false);
            output.addAll(drain(op));
            assertThat(output.stream().mapToInt(Page::getPositionCount).sum(), equalTo(2));
            if (ordering == GroupedTopNOperator.OutputOrdering.SORTED) {
                assertThat("the merge emits the better row first", ((LongBlock) output.get(0).getBlock(0)).getLong(0), equalTo(5L));
            }
            assertThat("the output holds its shards", shards.references(0), greaterThan(1));
            assertThat(shards.references(1), greaterThan(1));
            assertThat(((GroupedTopNOperatorStatus) op.status()).rowsSpilled(), equalTo(2L));
        } finally {
            Releasables.close(() -> output.forEach(Page::releaseBlocks));
        }
        assertThat("everything went back", shards.references(0), equalTo(1));
        assertThat(shards.references(1), equalTo(1));
    }

    private static Page docPage(BlockFactory blockFactory, CountingShards shards, long[] sorts, long[] groups, int[] shardOfRow) {
        int size = sorts.length;
        DocVector vector = new DocVector(
            shards,
            blockFactory.newIntArrayVector(shardOfRow, size),
            blockFactory.newIntArrayVector(new int[size], size),
            blockFactory.newIntArrayVector(new int[size], size),
            DocVector.config()
        );
        Block[] blocks = new Block[] {
            blockFactory.newLongArrayVector(sorts, size).asBlock(),
            blockFactory.newLongArrayVector(groups, size).asBlock(),
            vector.asBlock() };
        return new Page(blocks);
    }

    /** The rows of {@code pages}, each as one string of its values, in the order they come. */
    private static List<String> rowsInOrder(List<Page> pages) {
        List<String> rows = new ArrayList<>();
        for (Page page : pages) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                StringBuilder row = new StringBuilder();
                for (int b = 0; b < page.getBlockCount(); b++) {
                    row.append(BlockTestUtils.valuesAtPositions(page.getBlock(b), p, p + 1)).append('|');
                }
                rows.add(row.toString());
            }
        }
        return rows;
    }

    /** What a resident sorted operator gives, in its order. */
    private List<String> residentSorted(int limit, List<Page> input) {
        BlockFactory blockFactory = blockFactory();
        List<Page> output = new ArrayList<>();
        DriverContext ctx = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        try (GroupedTopNOperator op = factory(limit, GroupedTopNOperator.OutputOrdering.SORTED).get(ctx)) {
            for (Page page : input) {
                op.addInput(page);
            }
            output.addAll(drain(op));
            return rowsInOrder(output);
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Output sorted across groups, the coordinator's stage, under a freeze part way through the input: the held groups'
     * rows and each replay's go to sorted runs, and their merge is the resident operator's output in its order. The
     * sort values are distinct, so that order is the only one.
     */
    public void testSortedOutputSpillsAndMergesInOrder() {
        int limit = between(1, 4);
        List<Page> input = randomPages(blockFactory());
        List<String> expected = residentSorted(limit, copy(input));
        int freezeAt = between(1, input.size() - 1);
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(BUDGET, 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        // the rest of the query holds half its budget, which arms the operator from its first page
        pastBudget(ctx, false);
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit, GroupedTopNOperator.OutputOrdering.SORTED).get(ctx)) {
            for (int i = 0; i < input.size(); i++) {
                if (i == freezeAt) {
                    pastBudget(ctx, true);
                }
                op.addInput(input.get(i));
                assertThat("nothing is emitted before the end of the input", op.getOutput(), equalTo(null));
            }
            pastBudget(ctx, false);
            output.addAll(drain(op));
            assertThat(rowsInOrder(output), equalTo(expected));
            GroupedTopNOperatorStatus status = (GroupedTopNOperatorStatus) op.status();
            assertThat(status.rowsSpilled(), greaterThan(0L));
            assertFalse(status.sortedOutputResident());
            assertThat("the partition run and the sorted runs", status.spill().spillRuns(), greaterThan(1));
            assertThat(status.rowsEmitted(), equalTo((long) expected.size()));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * With the budget gone, every replay of a sorted operator freezes again down to the deepest level, and every level
     * hands its rows to the planned operator's runs: one merge, in order.
     */
    public void testSortedReplaysFreezeAgainDownToTheDeepestLevel() {
        int limit = between(1, 3);
        List<Page> input = randomPages(blockFactory());
        List<String> expected = residentSorted(limit, copy(input));
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit, GroupedTopNOperator.OutputOrdering.SORTED).get(ctx)) {
            for (Page page : input) {
                op.addInput(page);
            }
            output.addAll(drain(op));
            assertThat(rowsInOrder(output), equalTo(expected));
            assertThat("runs at more than one level", op.spillStatus().spillRuns(), greaterThan(2));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A sorted stage over a store that completes later: it waits on every write, seal, open and read of its runs, and
     * gives the resident order.
     */
    public void testSortedOutputWithADelayedStore() throws Exception {
        int limit = between(1, 3);
        List<Page> input = randomPages(blockFactory());
        List<String> expected = residentSorted(limit, copy(input));
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        List<Page> output = new ArrayList<>();
        try (GroupedTopNOperator op = factory(limit, GroupedTopNOperator.OutputOrdering.SORTED).get(ctx)) {
            int rounds = 0;
            int next = 0;
            long blockedSince = -1;
            while (op.isFinished() == false) {
                if (op.isBlocked().listener().isDone() == false) {
                    // blocked on an operation the store holds or on the codec thread: how long that takes is the
                    // scheduler's business, so the wait is bounded by time rather than counted
                    long now = System.nanoTime();
                    if (blockedSince < 0) {
                        blockedSince = now;
                    }
                    assertThat("the operator is unblocked in time", now - blockedSince, lessThanOrEqualTo(TimeUnit.SECONDS.toNanos(30)));
                    store.releaseRandom();
                    Thread.onSpinWait();
                    continue;
                }
                blockedSince = -1;
                // a round per step the operator takes, and the budget leaves the merge a fan-in of two: hundreds of runs
                // merged in passes take tens of thousands of steps
                assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(2_000_000));
                if (next < input.size()) {
                    if (op.needsInput()) {
                        op.addInput(input.get(next++));
                    }
                } else if (next == input.size()) {
                    op.finish();
                    next++;
                }
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            assertThat(rowsInOrder(output), equalTo(expected));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * A sorted stage closed at a random point of its output, with the store holding what is in flight: once it lands,
     * the runs, the merge's windows and the frames are all gone.
     */
    public void testSortedOutputClosedMidwayReleasesEverything() throws Exception {
        List<Page> input = randomPages(blockFactory());
        MemorySpillStore store = store(MemorySpillStore.Completion.DEFERRED);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, codec());
        GroupedTopNOperator op = factory(between(1, 3), GroupedTopNOperator.OutputOrdering.SORTED).get(ctx);
        List<Page> output = new ArrayList<>();
        int stopAt = between(0, 2000);
        try {
            int next = 0;
            for (int round = 0; round < stopAt && op.isFinished() == false; round++) {
                if (op.isBlocked().listener().isDone() == false) {
                    store.release(between(0, 1));
                    continue;
                }
                if (next < input.size()) {
                    if (op.needsInput()) {
                        op.addInput(input.get(next++));
                    }
                } else if (next == input.size()) {
                    op.finish();
                    next++;
                }
                Page page = op.getOutput();
                if (page != null) {
                    output.add(page);
                }
            }
            Releasables.close(input.subList(Math.min(next, input.size()), input.size()));
        } finally {
            op.close();
            output.forEach(Page::releaseBlocks);
        }
        ctx.finish();
        awaitQuiet(ctx, store);
        // an abort completes before the store delivers what it had in flight, which holds its chunk until then, and the
        // codec thread gives back the parts of a routed page once it has serialized them, which the driver doesn't wait for
        assertBusy(() -> {
            store.releaseAll();
            assertThat("the store has nothing in flight", store.pendingOperations(), equalTo(0));
            assertThat("every run is gone", store.bytesInUse(), equalTo(0L));
            // the driver keeps some reservation until its allocation closes, the local breaker's over-reservation and,
            // after a resident sorted output, another page's worth; less than any one window, frame or chunk buffer,
            // the smallest of which is 64 kb. The breakers are checked to be empty once the test's scopes close
            assertThat(
                "the windows, frames and buffers are back",
                ctx.queryScope().rootView().getUsed(),
                lessThan(ByteSizeValue.ofKb(64).getBytes())
            );
        });
    }

    /**
     * A sorted stage whose rows hold document references detached from their node stays in memory, and says so: its
     * replays would number the references' origins in tables of their own.
     */
    public void testSortedOutputWithDetachedDocumentsStaysResident() {
        MemorySpillStore store = store(MemorySpillStore.Completion.INLINE);
        DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        GroupedTopNOperator.GroupedTopNOperatorFactory factory = new GroupedTopNOperator.GroupedTopNOperatorFactory(
            1,
            List.of(ElementType.LONG, ElementType.LONG, ElementType.DOC),
            List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE, DocVectorEncoder.detached()),
            ASC,
            List.of(1),
            100,
            Long.MAX_VALUE,
            GroupedTopNOperator.OutputOrdering.SORTED
        );
        try (GroupedTopNOperator op = factory.get(ctx)) {
            GroupedTopNOperatorStatus status = (GroupedTopNOperatorStatus) op.status();
            assertTrue("the status says why it doesn't spill", status.sortedOutputResident());
            assertThat(op.spillStatus(), equalTo(SpillStatus.NONE));
        }
    }
}
