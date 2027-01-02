/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.MaxIpAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumIntGroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.ValuesIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.CompositeBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.spill.CreditBreaker;
import org.elasticsearch.compute.spill.spi.SpillLimitExceededException;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The freeze route of {@link HashAggregationOperator} over every hash the route looks keys up in, with {@code SUM} over
 * ints, whose function partitions and so is eligible, under an initial stage per input page and one final stage:
 * single keys of each type, including the hashes that reserve an id for null, and composite keys over longs,
 * keywords and mixed types. A spilling run under a budget every page crosses must give the result of a resident run,
 * with no group twice, which is what a null key or a group first seen after the freeze would produce if the lookup
 * answered for a key the hash did not hold.
 */
public class HashAggregationFreezeTests extends ComputeTestCase {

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

    private static final List<List<ElementType>> SINGLE_KEYS = List.of(
        List.of(ElementType.LONG),
        List.of(ElementType.INT),
        List.of(ElementType.DOUBLE),
        List.of(ElementType.BOOLEAN),
        List.of(ElementType.BYTES_REF)
    );

    private static final List<List<ElementType>> COMPOSITE_KEYS = List.of(
        List.of(ElementType.LONG, ElementType.LONG),
        List.of(ElementType.LONG, ElementType.INT),
        List.of(ElementType.LONG, ElementType.BYTES_REF),
        List.of(ElementType.BYTES_REF, ElementType.BYTES_REF),
        List.of(ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF),
        List.of(ElementType.INT, ElementType.DOUBLE, ElementType.BOOLEAN)
    );

    /**
     * Null keys that first appear once the operator is likely frozen, for every single-key hash.
     */
    public void testNullKeyAfterTheFreeze() throws Exception {
        for (List<ElementType> keys : SINGLE_KEYS) {
            run(keys, true);
        }
    }

    public void testSingleKeys() throws Exception {
        for (List<ElementType> keys : SINGLE_KEYS) {
            run(keys, false);
        }
    }

    public void testCompositeKeys() throws Exception {
        for (List<ElementType> keys : COMPOSITE_KEYS) {
            run(keys, randomBoolean());
        }
    }

    /**
     * Keys alone, no function: what an ungrouped exact count distinct is planned as. The stages freeze and replay as
     * with a function, over every hash.
     */
    public void testKeysAlone() throws Exception {
        for (List<ElementType> keys : SINGLE_KEYS) {
            run(keys, randomBoolean(), false);
        }
        for (List<ElementType> keys : COMPOSITE_KEYS) {
            run(keys, randomBoolean(), false);
        }
    }

    /**
     * A top-N pushed into the final stage, as {@code STATS c = COUNT(*), s = SUM(v) BY k | SORT c, k | LIMIT n} is
     * planned, does not keep the stage resident: it freezes, and the frozen groups and each replay send the top of
     * their own groups. What the query's Top-N then needs is among what they send: every group that counts more than
     * the last of the top does and, where the sort has a tie-breaker, every group that ties with it; without one, as
     * many of those as the limit asks for. Every group that is sent carries its whole count and sum.
     */
    public void testATopAggregationFreezesAndSendsTheQuerysTop() throws Exception {
        List<ElementType> keys = randomFrom(
            List.of(ElementType.LONG),
            List.of(ElementType.BYTES_REF),
            List.of(ElementType.LONG, ElementType.BYTES_REF)
        );
        int k = keys.size();
        int groupCount = between(500, 3_000);
        int limit = between(1, 20);
        boolean asc = randomBoolean();
        boolean tieBreaker = randomBoolean();
        // the partial rows of COUNT and of SUM over a long, two or three for a group, as its data drivers would send
        // them; few distinct counts, so that groups tie at the boundary
        List<List<Object>> rows = new ArrayList<>();
        Map<List<Object>, long[]> expected = new HashMap<>();
        for (int g = 0; g < groupCount; g++) {
            List<Object> key = new ArrayList<>(k);
            for (ElementType type : keys) {
                key.add(key(type, g));
            }
            long[] total = new long[2];
            for (int r = between(2, 3); r > 0; r--) {
                long count = between(1, 50);
                long sum = randomLongBetween(-1_000_000, 1_000_000);
                List<Object> row = new ArrayList<>(key);
                row.addAll(List.of(count, true, sum, true, false));
                rows.add(row);
                total[0] += count;
                total[1] += sum;
            }
            expected.put(key, total);
        }
        Randomness.shuffle(rows);
        List<BlockHash.GroupSpec> groups = IntStream.range(0, k).mapToObj(i -> new BlockHash.GroupSpec(i, keys.get(i))).toList();
        HashAggregationOperator.Factory last = new HashAggregationOperator.Builder().groups(groups)
            .mode(AggregatorMode.FINAL)
            .aggregators(
                List.of(
                    CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.FINAL, List.of(k, k + 1)),
                    new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(
                        AggregatorMode.FINAL,
                        List.of(k + 2, k + 3, k + 4)
                    )
                )
            )
            .topAggregation(new HashAggregationOperator.TopAggregation(0, asc, limit, tieBreaker))
            .build();
        assertTrue("the driver of a stage that may freeze gets a credit to reserve on", last.reservesMemory());
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            // no minimum freezes the stage before its first page, on no group; a few bytes on the groups of that page
            long minSpillBytes = randomBoolean() ? 0 : between(1, 48);
            DriverContext spilling = spillingDriverContext(
                ByteSizeValue.ofKb(1),
                minSpillBytes,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            BlockFactory inputFactory = spillingDriverContext(spilling).blockFactory();
            int rowsPerPage = between(20, 200);
            List<Page> input = new ArrayList<>();
            for (int start = 0; start < rows.size(); start += rowsPerPage) {
                input.add(new Page(BlockUtils.fromList(inputFactory, rows.subList(start, Math.min(rows.size(), start + rowsPerPage)))));
            }
            List<Page> results = new ArrayList<>();
            DriverProfile profile;
            try (
                Driver d = TestDriverFactory.create(
                    spilling,
                    new CannedSourceOperator(input.iterator()),
                    List.of(last.get(spilling)),
                    new TestResultPageSinkOperator(results::add)
                )
            ) {
                new TestDriverRunner().run(d);
                profile = d.profile();
            }
            HashAggregationOperator.FreezeStatus freeze = null;
            for (OperatorStatus status : profile.operators()) {
                HashAggregationOperator.FreezeStatus found = freezeOf(status.status());
                if (found != null) {
                    freeze = found;
                }
            }
            assertNotNull("the final stage froze: " + profile.operators(), freeze);
            assertThat(freeze.rowsSpilled(), greaterThan(0L));

            Map<List<Object>, long[]> sent = new HashMap<>();
            try {
                for (Page page : results) {
                    LongBlock counts = page.getBlock(k);
                    LongBlock sums = page.getBlock(k + 1);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> key = new ArrayList<>(k);
                        for (int i = 0; i < k; i++) {
                            key.add(BlockUtils.toJavaObject(page.getBlock(i), p));
                        }
                        assertNull("group " + key + " sent twice", sent.put(key, new long[] { counts.getLong(p), sums.getLong(p) }));
                    }
                }
            } finally {
                Releasables.close(results);
            }
            String shape = "keys " + keys + " limit " + limit + (asc ? " asc" : " desc") + (tieBreaker ? " with a tie-breaker" : "");
            for (Map.Entry<List<Object>, long[]> group : sent.entrySet()) {
                assertThat(shape + " group " + group.getKey(), group.getValue(), equalTo(expected.get(group.getKey())));
            }
            // the count of the last group of the query's top, and how many groups count better than that
            long[] ordered = expected.values().stream().mapToLong(v -> asc ? v[0] : -v[0]).sorted().toArray();
            long boundary = ordered[Math.min(limit, ordered.length) - 1];
            int atLeastAsGood = 0;
            for (Map.Entry<List<Object>, long[]> group : expected.entrySet()) {
                long rank = asc ? group.getValue()[0] : -group.getValue()[0];
                if (rank < boundary || (tieBreaker && rank == boundary)) {
                    assertTrue(shape + " group " + group.getKey() + " of the query's top was sent", sent.containsKey(group.getKey()));
                }
                if (rank <= boundary && sent.containsKey(group.getKey())) {
                    atLeastAsGood++;
                }
            }
            assertThat(shape, atLeastAsGood, greaterThanOrEqualTo(Math.min(limit, expected.size())));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    private void run(List<ElementType> keys, boolean nullsLate) throws Exception {
        run(keys, nullsLate, true);
    }

    /**
     * @param sum whether the stages sum the value; without it they hold keys alone
     */
    private void run(List<ElementType> keys, boolean nullsLate, boolean sum) throws Exception {
        int pages = between(8, 40);
        int rowsPerPage = between(10, 200);
        int domain = between(5, 200);
        List<List<Object>> rows = new ArrayList<>();
        for (int page = 0; page < pages; page++) {
            boolean late = page >= pages / 2;
            for (int r = 0; r < rowsPerPage; r++) {
                List<Object> row = new ArrayList<>(keys.size() + 1);
                for (ElementType type : keys) {
                    boolean nullKey = (nullsLate == false || late) && randomInt(10) == 0;
                    row.add(nullKey ? null : key(type, between(0, late ? 2 * domain : domain)));
                }
                row.add(randomIntBetween(-1_000_000, 1_000_000));
                rows.add(row);
            }
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE,
            sum
        );
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            // zero freezes before the first page, on no group; the boolean keys make the smallest hash, two keys and
            // the null, which holds more than the other minimum before its second page. Stages of the keys alone make
            // partial pages of a few dozen bytes, which a kilobyte holds: a byte and no minimum freeze them at once too
            long minSpillBytes = sum == false || randomBoolean() ? 0 : between(1, 48);
            // the one stage that holds no byte before its first page: a boolean key keeps no table and there is no
            // state. A query that holds nothing is not half way to any budget, so that stage prepares to spill only
            // once its first page has charged the driver, and freezes on the groups of that page
            boolean holdsNothingEmpty = sum == false && keys.equals(List.of(ElementType.BOOLEAN));
            // Under a kilobyte, or a byte, the pages a frozen stage keeps to gather reach their cap one by one, and
            // every page's rows go out by themselves. Half the runs have a budget whose cap holds several partial
            // pages, with the query held past it so that the stage freezes where it does under the small one: the
            // rows are then gathered across pages, null keys among the others, and keys of every type
            boolean gathers = holdsNothingEmpty == false && randomBoolean();
            long budget = gathers ? ByteSizeValue.ofKb(between(256, 1024)).getBytes() : sum ? ByteSizeValue.ofKb(1).getBytes() : 1;
            DriverContext spilling = spillingDriverContext(
                ByteSizeValue.ofBytes(budget),
                minSpillBytes,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            CircuitBreaker query = spilling.queryScope().breaker();
            long pressure = gathers ? budget : 0;
            query.addWithoutBreaking(pressure);
            Map<List<Object>, Long> actual;
            try {
                actual = runChain(
                    () -> spillingDriverContext(spilling),
                    spilling,
                    keys,
                    rows,
                    rowsPerPage,
                    minSpillBytes == 0 && holdsNothingEmpty == false ? Freeze.ON_NO_GROUP : Freeze.ON_FIRST_GROUPS,
                    sum
                );
            } finally {
                query.addWithoutBreaking(-pressure);
            }
            assertThat("keys " + keys + (gathers ? " gathered under " + budget : ""), actual, equalTo(expected));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The smallest budget the route is promised under: four chunks of a run, the headroom's two and the window a
     * replay's read holds twice, and an eighth of the budget, the pages a frozen stage keeps to gather by partition and
     * the parts it gathers them into.
     */
    private static final long FLOOR_BYTES = Math.ceilDiv(4L * SpillReplay.CHUNK_BYTES * 8, 7);

    /**
     * The route against a breaker that refuses at twice the budget, from the smallest budget it is promised under, see
     * {@link #FLOOR_BYTES}. The final stage of wide keys in small pages, and of long keys, over several budgets of
     * groups freezes, routes and replays to the end. Under that budget the headroom is refused and the stage stays
     * resident, or the replay's read is.
     */
    public void testFreezesWithinTwiceTheBudgetFromTheFloorUp() throws Exception {
        List<ElementType> wide = List.of(ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF);
        for (List<ElementType> keys : List.of(wide, List.of(ElementType.LONG))) {
            // what a group takes: four 120-byte keys with their offsets, or a long in its hash
            long groupBytes = keys == wide ? 4 * 124 : 48;
            int rowsPerPage = keys == wide ? 64 : 8000;
            for (int i = 0; i < 6; i++) {
                long budget = (long) (FLOOR_BYTES * Math.pow(4, i / 5.0));
                assertFreezesWithinTwiceTheBudget(keys, (int) (3 * budget / groupBytes), rowsPerPage, budget);
            }
        }
    }

    /**
     * The same in pages of a few rows, as a final stage gets them from many small shards: long keys, sixteen and
     * sixty-four to a page, over three and six budgets of groups at the floor. A page of sixteen rows has a row for
     * fourteen partitions on average, and a record per page and partition is a run of more records than the query has
     * room to index: the stage gathers the rows of a partition from the pages it holds, so that what it writes is a
     * record per partition for every sixteenth of the budget routed, whatever the pages are.
     * <p>
     * And wide keys sixteen to a page, whose blocks take 66kb for 8kb of keys: such a page is a sixteenth of this
     * budget by itself and goes out alone, a record for nearly every row, so that the run's index is a good part of
     * what it holds. Three budgets of groups complete; the index is what ends such a stage, two dozen budgets on.
     */
    public void testSmallPagesFreezeWithinTwiceTheBudget() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        for (int rowsPerPage : new int[] { 16, 64 }) {
            for (int budgets : new int[] { 3, 6 }) {
                assertFreezesWithinTwiceTheBudget(keys, (int) (budgets * FLOOR_BYTES / 48), rowsPerPage, FLOOR_BYTES);
            }
        }
        List<ElementType> wide = List.of(ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF);
        assertFreezesWithinTwiceTheBudget(wide, (int) (3 * FLOOR_BYTES / (4 * 124)), 16, FLOOR_BYTES);
    }

    private void assertFreezesWithinTwiceTheBudget(List<ElementType> keys, int rows, int rowsPerPage, long budget) throws Exception {
        MemorySpillStore store = inlineStore();
        try {
            DriverContext ctx = spillingDriverContext(
                blockFactory(ByteSizeValue.ofBytes(2 * budget)),
                ByteSizeValue.ofBytes(budget),
                0,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            AtomicLong groups = new AtomicLong();
            DriverProfile profile;
            try (Driver d = finalStageDriver(ctx, keys, rows, rowsPerPage, groups)) {
                new TestDriverRunner().run(d);
                profile = d.profile();
            }
            String shape = "keys " + keys + " in pages of " + rowsPerPage + " budget " + budget + " rows " + rows;
            assertThat(shape, groups.get(), equalTo((long) rows));
            HashAggregationOperator.FreezeStatus freeze = null;
            for (OperatorStatus status : profile.operators()) {
                HashAggregationOperator.FreezeStatus found = freezeOf(status.status());
                if (found != null) {
                    freeze = found;
                }
            }
            assertNotNull(shape, freeze);
            assertThat(shape, freeze.rowsSpilled(), greaterThan(0L));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Once frozen the stage keeps the pages it routed and sends their rows to the run a partition at a time: when the
     * pages reach the cap, a sixteenth of the budget here, and when the input ends. Until one of the two no row is
     * counted as spilled, and a flush sends every row that waited. A page whose keys are all null carries a block of
     * nulls, which is gathered with the pages whose keys are longs. A stage closed while pages wait releases them.
     */
    public void testRoutedRowsWaitForTheCapOrTheEndOfTheInput() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = 100;
        int pages = between(30, 60);
        int nullPage = between(1, pages - 2);
        List<List<Object>> rows = new ArrayList<>();
        for (int page = 0; page < pages; page++) {
            for (int r = 0; r < rowsPerPage; r++) {
                List<Object> row = new ArrayList<>(2);
                row.add(page == nullPage ? null : (long) page * rowsPerPage + r);
                row.add(randomIntBetween(-1_000_000, 1_000_000));
                rows.add(row);
            }
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE
        );
        MemorySpillStore store = inlineStore();
        // a cap of four or five of the pages; the query is held past its budget, so that the stage freezes before its
        // first page
        long budget = ByteSizeValue.ofKb(160).getBytes();
        long cap = budget / 16;
        List<Page> results = new ArrayList<>();
        List<Page> partials = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(
                blockFactory(ByteSizeValue.ofMb(64)),
                ByteSizeValue.ofBytes(budget),
                0,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            Stages stages = stages(keys);
            partials.addAll(partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage));
            assertThat(partials, hasSize(pages));
            // the one group of the null page with its keys as a block of nulls, as a page of nulls alone may come
            Page nulls = partials.get(nullPage);
            Block sum = nulls.getBlock(1);
            Block seen = nulls.getBlock(2);
            sum.incRef();
            seen.incRef();
            partials.set(nullPage, new Page(ctx.blockFactory().newConstantNullBlock(nulls.getPositionCount()), sum, seen));
            nulls.releaseBlocks();
            CircuitBreaker query = ctx.queryScope().breaker();
            query.addWithoutBreaking(budget);
            try {
                // a stage that is closed with a page waiting
                try (Operator op = stages.last().get(spillingDriverContext(ctx))) {
                    Page page = partials.removeLast();
                    assertThat("under the cap", page.ramBytesUsedByBlocks(), lessThan(cap));
                    op.addInput(page);
                    HashAggregationOperator.FreezeStatus freeze = freezeOf(op.status());
                    assertNotNull("frozen before its first page", freeze);
                    assertThat(freeze.groupsFrozen(), equalTo(0L));
                    assertThat("the page waits", freeze.rowsSpilled(), equalTo(0L));
                }
                // the groups of that page are not in what follows
                expected.keySet().removeIf(key -> key.get(0) != null && (long) key.get(0) >= (long) (pages - 1) * rowsPerPage);
                // the bytes of the pages that wait, the rows that wait and the rows sent
                long waiting = 0;
                long rowsWaiting = 0;
                long rowsSent = 0;
                int flushes = 0;
                int waits = 0;
                try (Operator op = stages.last().get(ctx)) {
                    while (partials.isEmpty() == false) {
                        Page page = partials.removeFirst();
                        waiting += page.ramBytesUsedByBlocks();
                        rowsWaiting += page.getPositionCount();
                        assertTrue("an inline store never blocks", op.needsInput());
                        op.addInput(page);
                        long spilled = freezeOf(op.status()).rowsSpilled();
                        if (spilled == rowsSent) {
                            // the cap counts the pages and the positions of their rows: under it the pages alone are too
                            assertThat("the pages that wait are under the cap", waiting, lessThan(cap));
                            waits++;
                        } else {
                            assertThat("a flush sends every row that waited", spilled, equalTo(rowsSent + rowsWaiting));
                            rowsSent = spilled;
                            waiting = 0;
                            rowsWaiting = 0;
                            flushes++;
                        }
                    }
                    assertThat("the cap was reached", flushes, greaterThan(1));
                    assertThat("pages waited for it", waits, greaterThan(flushes));
                    op.finish();
                    assertThat("the end of the input sends the rest", freezeOf(op.status()).rowsSpilled(), equalTo(rowsSent + rowsWaiting));
                    int rounds = 0;
                    while (op.isFinished() == false) {
                        assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                        assertTrue("an inline store never blocks", op.isBlocked().listener().isDone());
                        Page page = op.getOutput();
                        if (page != null) {
                            results.add(page);
                        }
                    }
                }
            } finally {
                query.addWithoutBreaking(-budget);
            }
            assertThat(sums(results, stages.k()), equalTo(expected));
        } finally {
            Releasables.close(results);
            Releasables.close(partials);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Pages with a block no builder gathers go out a page at a time, also when several of them wait: each page's rows
     * for a partition are a record of their own, as before the pages were kept. The block here is a composite one
     * that rides along in a channel the stage does not read, in every partial page; a builder for it does not exist,
     * so that gathering these pages would throw. Six pages wait under the cap and go out when the input ends.
     */
    public void testPagesNoBuilderGathersGoOutAPageAtATime() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = 100;
        int pages = 6;
        List<List<Object>> rows = new ArrayList<>();
        for (int page = 0; page < pages; page++) {
            for (int r = 0; r < rowsPerPage; r++) {
                List<Object> row = new ArrayList<>(2);
                // a key in three of four rows is new, the others merge into a group of an earlier page
                row.add((long) between(0, (page + 1) * rowsPerPage));
                row.add(randomIntBetween(-1_000_000, 1_000_000));
                rows.add(row);
            }
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE
        );
        MemorySpillStore store = inlineStore();
        // a cap of 256kb, which the six pages are far from; the query is held past its budget, so that the stage
        // freezes before its first page
        long budget = ByteSizeValue.ofMb(4).getBytes();
        List<Page> results = new ArrayList<>();
        List<Page> partials = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(
                blockFactory(ByteSizeValue.ofMb(64)),
                ByteSizeValue.ofBytes(budget),
                0,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            Stages stages = stages(keys);
            for (Page partial : partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage)) {
                Block[] blocks = new Block[partial.getBlockCount() + 1];
                for (int b = 0; b < partial.getBlockCount(); b++) {
                    blocks[b] = partial.getBlock(b);
                }
                Block[] inner = { ctx.blockFactory().newConstantIntBlockWith(partials.size(), partial.getPositionCount()) };
                blocks[partial.getBlockCount()] = new CompositeBlock(inner);
                partials.add(new Page(blocks));
            }
            assertThat(partials, hasSize(pages));
            CircuitBreaker query = ctx.queryScope().breaker();
            query.addWithoutBreaking(budget);
            try (Operator op = stages.last().get(ctx)) {
                long routed = 0;
                while (partials.isEmpty() == false) {
                    Page page = partials.removeFirst();
                    routed += page.getPositionCount();
                    op.addInput(page);
                    HashAggregationOperator.FreezeStatus freeze = freezeOf(op.status());
                    assertNotNull("frozen before its first page", freeze);
                    assertThat("no group is frozen, every row is routed", freeze.groupsFrozen(), equalTo(0L));
                    assertThat("the pages wait", freeze.rowsSpilled(), equalTo(0L));
                }
                op.finish();
                assertThat("the end of the input sends them", freezeOf(op.status()).rowsSpilled(), equalTo(routed));
                int rounds = 0;
                while (op.isFinished() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                    assertTrue("an inline store never blocks", op.isBlocked().listener().isDone());
                    Page page = op.getOutput();
                    if (page != null) {
                        results.add(page);
                    }
                }
            } finally {
                query.addWithoutBreaking(-budget);
            }
            assertThat(sums(results, stages.k()), equalTo(expected));
        } finally {
            Releasables.close(results);
            Releasables.close(partials);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Under a budget of less than four chunks the stage still freezes where it gets its headroom, and where it cannot
     * go on the query fails as any query the breaker refuses does: with the breaker's exception, not with a writer's
     * or a reader's word about an earlier failure, and with nothing left in the breaker or in the store. Budgets from
     * under two chunks to under four, with the store and the codec on the calling thread and on threads of their own:
     * which of them fail, and whether while gathering the rows of the pages it routed or at a replay's read, moves
     * with what a hash allocates, so each run may complete, and some must fail after they spilled.
     */
    public void testUnderFourChunksTheBreakerFailsTheQueryAndNothingStays() throws Exception {
        List<ElementType> keys = List.of(ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF);
        int rowsPerPage = 64;
        // three megabytes of keys, more than twice any of the budgets
        int rows = 100 * rowsPerPage;
        int failedAfterSpilling = 0;
        for (boolean threads : new boolean[] { false, true }) {
            for (int i = 0; i < 4; i++) {
                long budget = SpillReplay.CHUNK_BYTES * (18 + 6 * i) / 10;
                String shape = "budget " + budget + (threads ? " on threads" : " inline");
                MemorySpillStore store = new MemorySpillStore(
                    threads ? MemorySpillStore.Completion.EXECUTOR : MemorySpillStore.Completion.INLINE,
                    threadPool.generic(),
                    Long.MAX_VALUE,
                    "test.spill",
                    new Random(randomLong())
                );
                try {
                    BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
                    DriverContext ctx = spillingDriverContext(
                        node,
                        ByteSizeValue.ofBytes(budget),
                        0,
                        store,
                        threads ? threadPool.generic() : EsExecutors.DIRECT_EXECUTOR_SERVICE
                    );
                    AtomicLong groups = new AtomicLong();
                    try (Driver d = finalStageDriver(ctx, keys, rows, rowsPerPage, groups)) {
                        new TestDriverRunner().run(d);
                        assertThat(shape, groups.get(), equalTo((long) rows));
                    } catch (CircuitBreakingException e) {
                        failedAfterSpilling += store.operationsAccepted() > 0 ? 1 : 0;
                    }
                    closeSpillingScopes();
                    // an operation of a failed query may still be on its way from another thread
                    assertBusy(() -> assertThat(shape, store.pendingOperations(), equalTo(0)));
                    assertThat(shape, store.bytesInUse(), equalTo(0L));
                    assertThat(shape, store.liveReaders(), equalTo(0));
                    assertBusy(() -> assertThat(shape, node.breaker().getUsed(), equalTo(0L)));
                } finally {
                    closeSpillingScopes();
                    PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
                    store.shutdown(shutdown);
                    shutdown.get(30, TimeUnit.SECONDS);
                }
            }
        }
        assertThat("some budget under four chunks fails after it spilled", failedAfterSpilling, greaterThan(0));
    }

    /**
     * A writer that failed answers every later record, and its finish, with a note of the earlier failure, and the
     * stream wraps what the store said. Whichever of them the driver hears first, the query fails with what is under
     * it when that carries a status of its own: the breaker's refusal, past its allowance of records a run's index is
     * a charge like any other; the store's limit; a pool with no room for the codec. Anything else keeps its type.
     */
    public void testAWritersEarlierFailureKeepsItsOwnStatus() {
        CircuitBreakingException refused = new CircuitBreakingException("spill run index", CircuitBreaker.Durability.TRANSIENT);
        SpillLimitExceededException full = new SpillLimitExceededException("test.spill", 1, 1, 1);
        EsRejectedExecutionException rejected = new EsRejectedExecutionException("the codec pool is full");
        for (RuntimeException own : List.of(refused, full, rejected)) {
            assertSame(own, SpillReplay.rethrow(own));
            IllegalStateException earlier = new IllegalStateException("spill run [x] failed earlier", own);
            assertSame(own, SpillReplay.rethrow(earlier));
            assertSame(own, SpillReplay.rethrow(new IOException("spill append failed", earlier)));
            assertSame(own, SpillReplay.rethrow(new IllegalStateException("spill run [x] failed earlier", new IOException("append", own))));
        }
        assertThat(ExceptionsHelper.status(full), equalTo(RestStatus.INSUFFICIENT_STORAGE));
        assertThat(ExceptionsHelper.status(rejected), equalTo(RestStatus.TOO_MANY_REQUESTS));
        IllegalStateException other = new IllegalStateException("spill run [x] failed earlier", new IOException("disk"));
        assertSame(other, SpillReplay.rethrow(other));
        assertThat(SpillReplay.rethrow(new IOException("disk")), instanceOf(ElasticsearchException.class));
    }

    /**
     * The same from end to end, with the store and the codec on the calling thread and on threads of their own, where
     * the records of a page queue behind the one that fails and the first thing the stage hears is the note. The store
     * fails a chunk of a frozen stage's run with a breaker's refusal, as a run past its index allowance is refused; it
     * runs into its limit; the codec's pool takes no task. The driver fails with that failure itself, and nothing
     * stays in the breaker or in the store.
     */
    public void testARefusalWhileRoutingFailsTheQueryAsTheBreakerDoes() throws Exception {
        for (boolean threads : new boolean[] { false, true }) {
            Executor codec = threads ? threadPool.generic() : EsExecutors.DIRECT_EXECUTOR_SERVICE;
            assertAWritersFailureFailsTheQuery(
                threads,
                Long.MAX_VALUE,
                codec,
                store -> store.setFailureInjection(
                    operation -> operation.equals("append")
                        ? new CircuitBreakingException("spill run index", CircuitBreaker.Durability.TRANSIENT)
                        : null
                ),
                CircuitBreakingException.class,
                "spill run index"
            );
            assertAWritersFailureFailsTheQuery(
                threads,
                ByteSizeValue.ofKb(300).getBytes(),
                codec,
                store -> {},
                SpillLimitExceededException.class,
                "test.spill"
            );
            assertAWritersFailureFailsTheQuery(
                threads,
                Long.MAX_VALUE,
                command -> { throw new EsRejectedExecutionException("the codec pool is full"); },
                store -> {},
                EsRejectedExecutionException.class,
                "the codec pool is full"
            );
        }
    }

    private void assertAWritersFailureFailsTheQuery(
        boolean threads,
        long storeLimit,
        Executor codec,
        Consumer<MemorySpillStore> failing,
        Class<? extends RuntimeException> expected,
        String message
    ) throws Exception {
        List<ElementType> keys = List.of(ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF, ElementType.BYTES_REF);
        long budget = 8L * SpillReplay.CHUNK_BYTES;
        MemorySpillStore store = new MemorySpillStore(
            threads ? MemorySpillStore.Completion.EXECUTOR : MemorySpillStore.Completion.INLINE,
            threadPool.generic(),
            storeLimit,
            "test.spill",
            new Random(randomLong())
        );
        failing.accept(store);
        String shape = expected.getSimpleName() + (threads ? " on threads" : " inline");
        try {
            BlockFactory node = blockFactory(ByteSizeValue.ofBytes(2 * budget));
            DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofBytes(budget), 0, store, codec);
            try (Driver d = finalStageDriver(ctx, keys, (int) (3 * budget / (4 * 124)), 64, new AtomicLong())) {
                RuntimeException e = expectThrows(expected, () -> new TestDriverRunner().run(d));
                assertThat(shape, e.getMessage(), containsString(message));
            }
            closeSpillingScopes();
            assertBusy(() -> assertThat(shape, store.pendingOperations(), equalTo(0)));
            assertThat(shape, store.bytesInUse(), equalTo(0L));
            assertThat(shape, store.liveReaders(), equalTo(0));
            assertBusy(() -> assertThat(shape, node.breaker().getUsed(), equalTo(0L)));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    private MemorySpillStore inlineStore() {
        return new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, Long.MAX_VALUE, "test.spill", new Random(randomLong()));
    }

    /**
     * A driver of the final stage of {@code SUM(value) BY keys} over {@code rows} groups in streamed partial pages,
     * counting the groups it emits.
     */
    private static Driver finalStageDriver(DriverContext ctx, List<ElementType> keys, int rows, int rowsPerPage, AtomicLong groups) {
        return TestDriverFactory.create(
            ctx,
            new PartialsSource(ctx.blockFactory(), keys, rows, rowsPerPage),
            List.of(stages(keys).last().get(ctx)),
            new PageConsumerOperator(page -> {
                groups.addAndGet(page.getPositionCount());
                page.releaseBlocks();
            })
        );
    }

    /**
     * Partial pages of {@code SUM(value) BY keys} with a group per row, made a page at a time by the driver's block
     * factory, so that they count against the query as the pages an exchange receives do: the keys, wide when they
     * are strings, then the sum's intermediate state.
     */
    private static final class PartialsSource extends SourceOperator {
        private final BlockFactory blockFactory;
        private final List<ElementType> keys;
        private final int rows;
        private final int rowsPerPage;
        private int next;
        private boolean finished;

        PartialsSource(BlockFactory blockFactory, List<ElementType> keys, int rows, int rowsPerPage) {
            this.blockFactory = blockFactory;
            this.keys = keys;
            this.rows = rows;
            this.rowsPerPage = rowsPerPage;
        }

        @Override
        public Page getOutput() {
            if (next >= rows) {
                finished = true;
                return null;
            }
            int count = Math.min(rowsPerPage, rows - next);
            int k = keys.size();
            Block[] blocks = new Block[k + 2];
            try {
                for (int c = 0; c < k; c++) {
                    switch (keys.get(c)) {
                        case BYTES_REF -> {
                            try (var builder = blockFactory.newBytesRefBlockBuilder(count)) {
                                for (int r = next; r < next + count; r++) {
                                    builder.appendBytesRef(new BytesRef(Strings.format("%120d", (long) r * k + c)));
                                }
                                blocks[c] = builder.build();
                            }
                        }
                        case LONG -> {
                            try (var builder = blockFactory.newLongBlockBuilder(count)) {
                                for (int r = next; r < next + count; r++) {
                                    builder.appendLong(r);
                                }
                                blocks[c] = builder.build();
                            }
                        }
                        default -> throw new IllegalArgumentException(keys.get(c).toString());
                    }
                }
                blocks[k] = blockFactory.newConstantLongBlockWith(1, count);
                blocks[k + 1] = blockFactory.newConstantBooleanBlockWith(true, count);
                Page page = new Page(blocks);
                blocks = null;
                next += count;
                return page;
            } finally {
                if (blocks != null) {
                    Releasables.close(blocks);
                }
            }
        }

        @Override
        public boolean isFinished() {
            return finished;
        }

        @Override
        public void finish() {
            finished = true;
        }

        @Override
        public boolean canProduceMoreDataWithoutExtraInput() {
            // pages are made on demand: nothing is buffered
            return false;
        }

        @Override
        public void close() {}
    }

    /** What the final stage must have done. */
    private enum Freeze {
        NONE,
        /** Frozen before its first page, with every row gone to a run. */
        ON_NO_GROUP,
        /** Frozen on the groups of its first pages, with the rows of the groups first seen after that gone to the runs. */
        ON_FIRST_GROUPS
    }

    private DriverContext residentDriverContext() {
        var blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private static Object key(ElementType type, int n) {
        return switch (type) {
            case LONG -> (long) n;
            case INT -> n;
            case DOUBLE -> (double) n;
            case BOOLEAN -> n % 2 == 0;
            case BYTES_REF -> new BytesRef("key-" + n);
            default -> throw new IllegalArgumentException(type.toString());
        };
    }

    /**
     * Runs an initial aggregation of {@code SUM(value) BY keys} over each input page in a driver of its own, as a
     * data node's drivers would, then the final aggregation over all the partial pages in one driver, and returns the
     * groups with their sums, failing on a group emitted twice. Under spilling the final stage must have frozen.
     *
     * @param initialContexts a context per initial driver, siblings of {@code finalContext} under spilling
     */
    private Map<List<Object>, Long> runChain(
        Supplier<DriverContext> initialContexts,
        DriverContext finalContext,
        List<ElementType> keys,
        List<List<Object>> rows,
        int rowsPerPage,
        Freeze expectFreeze
    ) {
        return runChain(initialContexts, finalContext, keys, rows, rowsPerPage, expectFreeze, true);
    }

    private Map<List<Object>, Long> runChain(
        Supplier<DriverContext> initialContexts,
        DriverContext finalContext,
        List<ElementType> keys,
        List<List<Object>> rows,
        int rowsPerPage,
        Freeze expectFreeze,
        boolean sum
    ) {
        Stages stages = stages(keys, sum);
        List<Page> partials = partials(initialContexts, stages, rows, rowsPerPage);
        List<Page> results = new ArrayList<>();
        DriverProfile profile;
        try (
            Driver d = TestDriverFactory.create(
                finalContext,
                new CannedSourceOperator(partials.iterator()),
                List.of(stages.last().get(finalContext)),
                new TestResultPageSinkOperator(results::add)
            )
        ) {
            new TestDriverRunner().run(d);
            profile = d.profile();
        }
        Map<List<Object>, Long> out = sums(results, stages.k());
        if (expectFreeze != Freeze.NONE) {
            HashAggregationOperator.FreezeStatus freeze = null;
            for (OperatorStatus status : profile.operators()) {
                HashAggregationOperator.FreezeStatus found = freezeOf(status.status());
                if (found != null) {
                    freeze = found;
                }
            }
            assertNotNull("the final stage froze: " + profile.operators(), freeze);
            assertThat(freeze.spill().spillRuns(), greaterThan(0));
            switch (expectFreeze) {
                case ON_NO_GROUP -> {
                    assertThat("keys " + keys, freeze.groupsFrozen(), equalTo(0L));
                    assertThat("keys " + keys, freeze.rowsSpilled(), greaterThan(0L));
                }
                case ON_FIRST_GROUPS -> {
                    assertThat("keys " + keys, freeze.groupsFrozen(), greaterThan(0L));
                    // a boolean key alone is all seen before the freeze, the other domains double after it
                    if (keys.equals(List.of(ElementType.BOOLEAN)) == false) {
                        assertThat("keys " + keys, freeze.rowsSpilled(), greaterThan(0L));
                    }
                }
                default -> throw new AssertionError(expectFreeze);
            }
        }
        return out;
    }

    /**
     * The upstream finishes while a page waits for the writer: the freeze fires as the headroom is still being created,
     * so the page is held, and the operator is finished before the page is routed. The held page's rows of frozen
     * groups must merge before the frozen groups go out, for the result to be the resident run's. The store holds
     * every completion until the test releases it, so the operator is driven by hand.
     */
    public void testHeldPageAtFinish() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = 100;
        List<List<Object>> rows = new ArrayList<>();
        // the first page's groups are the frozen ones; the second page has rows of them and of new groups
        for (int page = 0; page < 2; page++) {
            for (int r = 0; r < rowsPerPage; r++) {
                rows.add(List.of((long) between(0, page == 0 ? 9 : 19), randomIntBetween(-1_000_000, 1_000_000)));
            }
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE
        );
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.DEFERRED,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        List<Page> results = new ArrayList<>();
        try {
            // a budget any page crosses and an own-state minimum the first page's groups reach; the codec pool is not
            // the pool the store completes on, since a codec task waits for an append's completion
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(1), 1, store, threadPool.executor(ThreadPool.Names.SEARCH));
            Stages stages = stages(keys);
            List<Page> partials = partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage);
            assertThat(partials, hasSize(2));
            HashAggregationOperator.FreezeStatus freeze;
            try (Operator op = stages.last().get(ctx)) {
                op.addInput(partials.get(0));
                assertTrue("the first page is resident", op.needsInput());
                op.addInput(partials.get(1));
                assertFalse("the second page waits for the writer", op.needsInput());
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
                        results.add(page);
                    }
                }
                freeze = freezeOf(op.status());
            }
            ctx.finish();
            PlainActionFuture<Void> quiet = new PlainActionFuture<>();
            ctx.waitForAsyncActions(quiet);
            releaseUntilDone(store, quiet);
            assertNotNull("the final stage froze", freeze);
            assertThat("on the first page's groups", freeze.groupsFrozen(), greaterThan(0L));
            assertThat("the second page's new groups went to a run", freeze.rowsSpilled(), greaterThan(0L));
            assertThat(sums(results, stages.k()), equalTo(expected));
        } finally {
            Releasables.close(results);
            closeSpillingScopes();
            // the store holds the shutdown's own completion as well
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            releaseUntilDone(store, shutdown);
        }
    }

    /**
     * What the final stage keeps on its driver's credit between pages. Nothing while it is not armed: the query holds
     * under half its budget, and the stage must cost what it costs without a scope. Once another operator of the query
     * holds half the budget the stage is armed, and keeps what a page may add reserved from page to page rather than
     * reserving and returning it around each: pages that grow nothing leave the credit as it was, at no more than the
     * estimate of the largest page, and the end of the input gives it back.
     */
    public void testReservationKeptWhileArmed() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = between(50, 500);
        int pages = between(8, 12);
        // every page carries the same groups: the pages after the first grow nothing
        List<List<Object>> rows = new ArrayList<>();
        for (int page = 0; page < pages; page++) {
            for (int r = 0; r < rowsPerPage; r++) {
                rows.add(List.of((long) r, randomIntBetween(-1_000_000, 1_000_000)));
            }
        }
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        long budget = ByteSizeValue.ofMb(64).getBytes();
        try {
            Map<List<Object>, Long> unarmed = null;
            for (boolean armed : new boolean[] { false, true }) {
                DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
                Stages stages = stages(keys);
                List<Page> partials = partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage);
                assertThat(partials, hasSize(pages));
                CircuitBreaker query = ctx.queryScope().breaker();
                CreditBreaker credit = ctx.queryView();
                // what the rest of the query holds: the pressure that arms the stage, or none
                long others = armed ? budget / 2 : 0;
                query.addWithoutBreaking(others);
                List<Page> results = new ArrayList<>();
                try (Operator op = stages.last().get(ctx)) {
                    long largestEstimate = 0;
                    for (int p = 0; p < pages; p++) {
                        largestEstimate = Math.max(largestEstimate, 2 * partials.get(p).ramBytesUsedByBlocks());
                        op.addInput(partials.get(p));
                        assertTrue(op.needsInput());
                        if (armed == false) {
                            assertThat("nothing is reserved until the stage is armed", credit.credit(), equalTo(0L));
                        } else if (p >= pages / 2) {
                            // the first pages grow the groups and warm the driver's local breaker; the rest grow nothing
                            assertThat("page [" + p + "] left the reservation whole", credit.credit(), equalTo(largestEstimate));
                        }
                        assertThat("at most the estimate is held", credit.credit(), lessThanOrEqualTo(largestEstimate));
                    }
                    op.finish();
                    assertThat("the end of the input returns the reservation", credit.credit(), equalTo(0L));
                    Page page;
                    while ((page = op.getOutput()) != null) {
                        results.add(page);
                    }
                    assertTrue(op.isFinished());
                    assertNull("the budget was never crossed", freezeOf(op.status()));
                } finally {
                    query.addWithoutBreaking(-others);
                }
                Map<List<Object>, Long> sums = sums(results, stages.k());
                if (armed) {
                    assertThat(sums, equalTo(unarmed));
                } else {
                    unarmed = sums;
                }
            }
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * The breaker refuses what an armed stage lacks for a page: that is the freeze, at the safe point before the page,
     * and not a failure of the query. The groups of the pages before it stay, the page's new groups go to a run, and
     * the result is the resident run's.
     */
    public void testRefusedReservationFreezes() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = 8000;
        List<List<Object>> rows = new ArrayList<>();
        // the first page's few groups are the frozen ones; half the second page's rows are groups of their own
        for (int r = 0; r < rowsPerPage; r++) {
            rows.add(List.of((long) (r % 10), randomIntBetween(-1_000_000, 1_000_000)));
        }
        for (int r = 0; r < rowsPerPage; r++) {
            rows.add(List.of((long) (r % 2 == 0 ? r % 10 : 100 + r), randomIntBetween(-1_000_000, 1_000_000)));
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE
        );
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        long limit = ByteSizeValue.ofMb(64).getBytes();
        // a budget the query gets half way to and never crosses: the breaker's limit comes first
        long budget = ByteSizeValue.ofMb(100).getBytes();
        List<Page> results = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(
                blockFactory(ByteSizeValue.ofBytes(limit)),
                ByteSizeValue.ofBytes(budget),
                0,
                store,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            Stages stages = stages(keys);
            List<Page> partials = partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage);
            assertThat(partials, hasSize(2));
            CircuitBreaker query = ctx.queryScope().breaker();
            long others = budget / 2;
            query.addWithoutBreaking(others);
            HashAggregationOperator.FreezeStatus freeze;
            try (Operator op = stages.last().get(ctx)) {
                op.addInput(partials.get(0));
                assertNull("the first page is resident", freezeOf(op.status()));
                // room to route the second page, and not for the twice its size the stage would reserve
                long squeeze = limit - query.getUsed() - partials.get(1).ramBytesUsedByBlocks() * 3 / 2;
                query.addWithoutBreaking(squeeze);
                try {
                    op.addInput(partials.get(1));
                } finally {
                    query.addWithoutBreaking(-squeeze);
                }
                op.finish();
                int rounds = 0;
                while (op.isFinished() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                    assertTrue("an inline store never blocks", op.isBlocked().listener().isDone());
                    Page page = op.getOutput();
                    if (page != null) {
                        results.add(page);
                    }
                }
                freeze = freezeOf(op.status());
            } finally {
                query.addWithoutBreaking(-others);
            }
            assertNotNull("the stage froze", freeze);
            assertThat("on the first page's groups", freeze.groupsFrozen(), equalTo(10L));
            assertThat("the second page's new groups went to a run", freeze.rowsSpilled(), equalTo((long) rowsPerPage / 2));
            assertThat(sums(results, stages.k()), equalTo(expected));
        } finally {
            Releasables.close(results);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * A page a periodic emit deferred has a safe point of its own when its turn comes. A middle stage takes a page of
     * groups, meets the emit threshold with the next page and sets it aside while the batch goes out; meanwhile the
     * rest of the query grows to the budget. The page must not go into a fresh hash as if nothing had changed: the
     * stage freezes before it, on no group, since the batch it emitted is not its to keep, and the page's rows go to
     * the runs. Every group reaches the final stage once.
     */
    public void testDeferredPageHasItsSafePoint() throws Exception {
        List<ElementType> keys = List.of(ElementType.LONG);
        int rowsPerPage = between(20, 200);
        // every row a group of its own, so the first page's batch is at the emit threshold when the second comes
        List<List<Object>> rows = new ArrayList<>();
        for (int r = 0; r < 2 * rowsPerPage; r++) {
            rows.add(List.of((long) r, randomIntBetween(-1_000_000, 1_000_000)));
        }
        Map<List<Object>, Long> expected = runChain(
            this::residentDriverContext,
            residentDriverContext(),
            keys,
            rows,
            rowsPerPage,
            Freeze.NONE
        );
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        long budget = ByteSizeValue.ofMb(8).getBytes();
        List<Page> middleOut = new ArrayList<>();
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofBytes(budget), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            Stages stages = stages(keys);
            List<Page> partials = partials(() -> spillingDriverContext(ctx), stages, rows, rowsPerPage);
            assertThat(partials, hasSize(2));
            CircuitBreaker query = ctx.queryScope().breaker();
            HashAggregationOperator.FreezeStatus freeze;
            long others = 0;
            try (Operator op = stages.middle().get(ctx)) {
                op.addInput(partials.get(0));
                op.addInput(partials.get(1));
                assertFalse("the second page waits for the first batch to go out", op.needsInput());
                assertNull("nothing is armed yet", freezeOf(op.status()));
                others = budget - ctx.queryScope().usedBytes();
                query.addWithoutBreaking(others);
                op.finish();
                int rounds = 0;
                while (op.isFinished() == false) {
                    assertThat("the operator makes progress", ++rounds, lessThanOrEqualTo(10_000));
                    assertTrue("an inline store never blocks", op.isBlocked().listener().isDone());
                    Page page = op.getOutput();
                    if (page != null) {
                        middleOut.add(page);
                    }
                }
                freeze = freezeOf(op.status());
            } finally {
                query.addWithoutBreaking(-others);
            }
            assertNotNull("the stage froze before the deferred page", freeze);
            assertThat("the batch already emitted is not kept", freeze.groupsFrozen(), equalTo(0L));
            assertThat("the deferred page's rows went to the runs", freeze.rowsSpilled(), equalTo((long) rowsPerPage));
            List<Page> results = new ArrayList<>();
            DriverContext resident = residentDriverContext();
            // the source owns the pages from here on
            List<Page> input = List.copyOf(middleOut);
            middleOut.clear();
            try (
                Driver d = TestDriverFactory.create(
                    resident,
                    new CannedSourceOperator(input.iterator()),
                    List.of(stages.last().get(resident)),
                    new TestResultPageSinkOperator(results::add)
                )
            ) {
                new TestDriverRunner().run(d);
            }
            assertThat(sums(results, stages.k()), equalTo(expected));
        } finally {
            Releasables.close(middleOut);
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * What the factory says while planning, which decides whether the driver gets a credit breaker, is what the
     * operator it builds finds for itself: over every hash, every stage, functions that are bounded or not and
     * partition or not, with and without a parallel configuration. A driver must not be given a credit breaker nobody
     * reserves on, and an operator that may freeze must have one. The hash is asked through its group specs, so that
     * answer is checked against the hash those specs build.
     */
    public void testFactoryKnowsWhatFreezes() throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext ctx = spillingDriverContext(ByteSizeValue.ofMb(64), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            var parallel = new HashAggregationOperator.ParallelConfig(EsExecutors.DIRECT_EXECUTOR_SERVICE, 2, 2, 1024);
            // bounded and partitioning, twice, the first one also selecting a top-N; bounded only; partitioning only
            List<AggregatorFunctionSupplier> suppliers = List.of(
                CountAggregatorFunction.supplier(),
                new SumIntAggregatorFunctionSupplier(),
                new MaxIpAggregatorFunctionSupplier(),
                new ValuesIntAggregatorFunctionSupplier()
            );
            List<List<ElementType>> shapes = new ArrayList<>(SINGLE_KEYS);
            shapes.addAll(COMPOSITE_KEYS);
            int freezing = 0;
            int topFreezing = 0;
            for (List<ElementType> keys : shapes) {
                int k = keys.size();
                List<BlockHash.GroupSpec> groups = IntStream.range(0, k).mapToObj(i -> new BlockHash.GroupSpec(i, keys.get(i))).toList();
                try (BlockHash hash = BlockHash.build(groups, ctx.blockFactory(), 1024, false, true)) {
                    assertThat("keys " + keys, BlockHash.buildsPartitioned(groups), equalTo(hash instanceof PartitionedBlockHash));
                }
                for (AggregatorMode mode : AggregatorMode.values()) {
                    for (AggregatorFunctionSupplier supplier : suppliers) {
                        List<Integer> channels = mode.isInputPartial()
                            ? IntStream.range(k, k + supplier.groupingIntermediateStateDesc().size()).boxed().toList()
                            : List.of(k);
                        // a top-N is pushed into a stage whose output is final, and only on a function that selects one
                        boolean mayTop = mode.isOutputPartial() == false && supplier.supportsTopAggregation();
                        for (HashAggregationOperator.ParallelConfig config : Arrays.asList(null, parallel)) {
                            for (boolean top : mayTop ? List.of(false, true) : List.of(false)) {
                                HashAggregationOperator.Builder builder = new HashAggregationOperator.Builder().groups(groups)
                                    .mode(mode)
                                    .aggregators(List.of(supplier.groupingAggregatorFactory(mode, channels)))
                                    .parallelConfig(config);
                                if (top) {
                                    builder.topAggregation(
                                        new HashAggregationOperator.TopAggregation(0, randomBoolean(), 10, randomBoolean())
                                    );
                                }
                                HashAggregationOperator.Factory factory = builder.build();
                                try (HashAggregationOperator op = factory.get(ctx)) {
                                    String shape = "keys "
                                        + keys
                                        + " "
                                        + mode
                                        + " "
                                        + supplier.describe()
                                        + " parallel "
                                        + (config != null);
                                    shape += top ? " with a top-N" : "";
                                    assertThat(shape, factory.reservesMemory(), equalTo(op.freezeEligible()));
                                    freezing += factory.reservesMemory() ? 1 : 0;
                                    topFreezing += top && factory.reservesMemory() ? 1 : 0;
                                }
                            }
                        }
                    }
                }
            }
            assertThat("some shapes freeze", freezing, greaterThan(0));
            assertThat("some shapes with a top-N pushed into them freeze", topFreezing, greaterThan(0));
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Releases what the store holds until {@code done} completes: an operation may still be on its way from the codec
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

    /**
     * The stages of {@code SUM(value) BY keys}: the value is the channel after the {@code k} keys. The middle stage,
     * partial pages in and out, emits its batch once it holds ten groups and as many groups as rows.
     */
    private record Stages(
        HashAggregationOperator.Factory initial,
        HashAggregationOperator.Factory middle,
        HashAggregationOperator.Factory last,
        int k
    ) {}

    private static Stages stages(List<ElementType> keys) {
        return stages(keys, true);
    }

    /**
     * @param sum false for stages of the keys alone, with no function
     */
    private static Stages stages(List<ElementType> keys, boolean sum) {
        int k = keys.size();
        List<BlockHash.GroupSpec> groups = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            groups.add(new BlockHash.GroupSpec(i, keys.get(i)));
        }
        var supplier = new SumIntAggregatorFunctionSupplier();
        int intermediate = SumIntGroupingAggregatorFunction.intermediateStateDesc().size();
        List<Integer> partialChannels = IntStream.range(k, k + intermediate).boxed().toList();
        Function<AggregatorMode, List<GroupingAggregator.Factory>> aggregators = mode -> sum
            ? List.of(supplier.groupingAggregatorFactory(mode, mode.isInputPartial() ? partialChannels : List.of(k)))
            : List.of();
        var initial = new HashAggregationOperator.Builder().groups(groups)
            .mode(AggregatorMode.INITIAL)
            .aggregators(aggregators.apply(AggregatorMode.INITIAL))
            .build();
        var middle = new HashAggregationOperator.Builder().groups(groups)
            .mode(AggregatorMode.INTERMEDIATE)
            .aggregators(aggregators.apply(AggregatorMode.INTERMEDIATE))
            .partialEmit(10, 1.0)
            .build();
        var last = new HashAggregationOperator.Builder().groups(groups)
            .mode(AggregatorMode.FINAL)
            .aggregators(aggregators.apply(AggregatorMode.FINAL))
            .build();
        return new Stages(initial, middle, last, k);
    }

    /**
     * The initial stage over each page of {@code rowsPerPage} rows in a driver of its own, as a data node's drivers
     * would run it: one partial page per input page.
     */
    private static List<Page> partials(Supplier<DriverContext> contexts, Stages stages, List<List<Object>> rows, int rowsPerPage) {
        List<Page> partials = new ArrayList<>();
        for (int start = 0; start < rows.size(); start += rowsPerPage) {
            DriverContext context = contexts.get();
            Block[] blocks = BlockUtils.fromList(context.blockFactory(), rows.subList(start, Math.min(rows.size(), start + rowsPerPage)));
            try (
                Driver d = TestDriverFactory.create(
                    context,
                    new CannedSourceOperator(List.of(new Page(blocks)).iterator()),
                    List.of(stages.initial().get(context)),
                    new TestResultPageSinkOperator(partials::add)
                )
            ) {
                new TestDriverRunner().run(d);
            }
        }
        return partials;
    }

    /**
     * The groups and their sums out of the final stage's pages, zero for stages of the keys alone, failing on a group
     * emitted twice; the pages are released.
     */
    private static Map<List<Object>, Long> sums(List<Page> results, int k) {
        Map<List<Object>, Long> out = new HashMap<>();
        try {
            for (Page page : results) {
                LongBlock sums = page.getBlockCount() > k ? page.getBlock(k) : null;
                for (int p = 0; p < page.getPositionCount(); p++) {
                    List<Object> key = new ArrayList<>(k);
                    for (int i = 0; i < k; i++) {
                        key.add(BlockUtils.toJavaObject(page.getBlock(i), p));
                    }
                    Long previous = out.put(key, sums == null ? 0L : sums.getLong(p));
                    assertNull("group " + key + " emitted twice", previous);
                }
            }
        } finally {
            Releasables.close(results);
            results.clear();
        }
        return out;
    }

    @Nullable
    private static HashAggregationOperator.FreezeStatus freezeOf(Operator.Status status) {
        if (status instanceof HashAggregationOperator.Status hashStatus) {
            for (Operator.Status.ExtraStatus extra : hashStatus.extraFields()) {
                if (extra instanceof HashAggregationOperator.FreezeStatus freeze) {
                    return freeze;
                }
            }
        }
        return null;
    }
}
