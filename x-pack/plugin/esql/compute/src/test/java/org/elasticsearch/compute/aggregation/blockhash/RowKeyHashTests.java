/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Checks {@link RowKeyHash} against a model where the key of a row is the list of values of each key column.
 */
public class RowKeyHashTests extends BlockHashTestCase {
    /**
     * The element types {@code LIMIT ... BY} accepts as keys.
     */
    private static final List<ElementType> TYPES = List.of(
        ElementType.BOOLEAN,
        ElementType.INT,
        ElementType.LONG,
        ElementType.FLOAT,
        ElementType.DOUBLE,
        ElementType.BYTES_REF,
        ElementType.DOUBLE_RANGE,
        ElementType.NULL
    );

    /**
     * How a page holds its keys. Each takes a different path through the hashes.
     */
    private enum Shape {
        /** One value at every position: the batch paths over vectors. */
        VECTORS,
        /** At most one value, with nulls: the batch paths that handle nulls, where a hash has one. */
        NULLS,
        /** Nulls and multivalues: the multivalue path. */
        MULTIVALUES
    }

    public void testOneColumn() {
        assertGroups(blockFactory, List.of(randomFrom(TYPES)), between(1, 10));
    }

    public void testSeveralColumns() {
        assertGroups(blockFactory, randomList(2, 5, () -> randomFrom(TYPES)), between(1, 10));
    }

    public void testLookupOneColumn() {
        assertLookups(blockFactory, List.of(randomFrom(TYPES)), between(1, 10));
    }

    public void testLookupSeveralColumns() {
        assertLookups(blockFactory, randomList(2, 5, () -> randomFrom(TYPES)), between(1, 10));
    }

    public void testLookupSixtyFourColumns() {
        List<ElementType> types = new ArrayList<>(Collections.nCopies(63, ElementType.LONG));
        types.add(ElementType.BYTES_REF);
        Collections.shuffle(types, random());
        assertLookups(blockFactory, types, between(1, 5));
    }

    /**
     * A single key's hash answers the id it reserves for {@code null} whether or not a {@code null} key was added: the row
     * has a group only once one was. The same goes for a multivalue before the first one is added.
     */
    public void testLookupNullAndMultivalueBeforeAndAfterTheyAreAdded() {
        ElementType type = randomFrom(ElementType.BOOLEAN, ElementType.INT, ElementType.LONG, ElementType.BYTES_REF);
        Object value = BlockTestUtils.randomValue(type);
        List<Object> multivalue = List.of(value, value);
        try (RowKeyHash hash = new RowKeyHash(new int[] { 0 }, List.of(type), blockFactory)) {
            int[] first = addOrLookup(hash, type, true, Arrays.asList(value, value));
            assertThat(addOrLookup(hash, type, false, Arrays.asList(null, value, multivalue)), equalTo(new int[] { -1, first[0], -1 }));
            int[] second = addOrLookup(hash, type, true, Arrays.asList(null, multivalue));
            assertThat(
                addOrLookup(hash, type, false, Arrays.asList(multivalue, value, null)),
                equalTo(new int[] { second[1], first[0], second[0] })
            );
            assertThat(hash.numKeys(), equalTo(3));
        }
    }

    private int[] addOrLookup(RowKeyHash hash, ElementType type, boolean add, List<Object> column) {
        Page page = new Page(BlockTestUtils.asBlock(blockFactory, type, column));
        try {
            return add ? hash.add(page) : hash.lookup(page);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * Sixty four columns fill the null bits of eight bytes, so the multivalue bit goes in a ninth.
     */
    public void testSixtyFourColumns() {
        List<ElementType> types = new ArrayList<>(Collections.nCopies(63, ElementType.LONG));
        types.add(ElementType.BYTES_REF);
        Collections.shuffle(types, random());
        assertGroups(blockFactory, types, between(1, 5));
    }

    /**
     * A single double key groups like several keys: two NaNs with different bits are different keys.
     */
    public void testNaNsKeepTheirBits() {
        double nan = Double.NaN;
        double otherNan = Double.longBitsToDouble(Double.doubleToRawLongBits(Double.NaN) | 1L);
        try (RowKeyHash hash = new RowKeyHash(new int[] { 0 }, List.of(ElementType.DOUBLE), blockFactory)) {
            // A vector page, through the batch path.
            Page vectors = new Page(blockFactory.newDoubleArrayVector(new double[] { nan, otherNan, nan }, 3).asBlock());
            int[] first;
            try {
                first = hash.add(vectors);
            } finally {
                vectors.releaseBlocks();
            }
            assertThat(first[0], equalTo(first[2]));
            assertThat(first[0] == first[1], equalTo(false));
            // A page with a null and a multivalue, through the other paths: the same keys keep their groups.
            Page mixed = new Page(
                BlockTestUtils.asBlock(blockFactory, ElementType.DOUBLE, Arrays.asList(otherNan, null, nan, List.of(1.0, 2.0)))
            );
            try {
                int[] second = hash.add(mixed);
                assertThat(second[0], equalTo(first[1]));
                assertThat(second[2], equalTo(first[0]));
            } finally {
                mixed.releaseBlocks();
            }
        }
    }

    public void testCircuitBreaking() {
        CrankyCircuitBreakerService crankyService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, crankyService);
        BlockFactory crankyFactory = BlockFactory.builder(bigArrays).build();
        try {
            assertGroups(crankyFactory, randomList(1, 3, () -> randomFrom(TYPES)), between(1, 5));
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
        // The hash charges its own breaker, which the shared teardown doesn't check.
        assertThat(crankyService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    public void testLookupCircuitBreaking() {
        CrankyCircuitBreakerService crankyService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, crankyService);
        BlockFactory crankyFactory = BlockFactory.builder(bigArrays).build();
        try {
            assertLookups(crankyFactory, randomList(1, 3, () -> randomFrom(TYPES)), between(1, 5));
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
        assertThat(crankyService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    /**
     * A breaker trip while a page is added keeps the hash usable: every key added before keeps its group, a key of that
     * page that made it in has a group at or above the count before the page, so a caller can tell it from the groups
     * it had, and adding the page again once memory is back gives each row the group its key has.
     */
    public void testATrippedAddKeepsTheGroups() {
        TrippingBreakerService service = new TrippingBreakerService();
        BlockFactory hashFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, service).withCircuitBreaking()
        ).build();
        List<ElementType> types = randomList(1, 3, () -> randomFrom(TYPES));
        int[] channels = IntStream.range(0, types.size()).toArray();
        // many values per column, so the tables grow
        List<List<Object>> pools = new ArrayList<>();
        for (ElementType type : types) {
            pools.add(randomList(1000, 1000, () -> BlockTestUtils.randomValue(type)));
        }
        Map<Integer, List<List<Object>>> keyOfGroup = new HashMap<>();
        Map<List<List<Object>>, Integer> groupOfKey = new HashMap<>();
        try (RowKeyHash hash = new RowKeyHash(channels, types, hashFactory)) {
            int pages = between(5, 20);
            for (int p = 0; p < pages; p++) {
                List<List<List<Object>>> rows = randomRows(types, pools, randomFrom(Shape.values()), between(1, 500));
                assertAddAfterATrip(hash, service.breaker, between(0, 50), types, rows, groupOfKey, keyOfGroup);
            }
            assertThat(hash.numKeys(), equalTo(groupOfKey.size()));
        }
        assertThat(service.breaker.getUsed(), equalTo(0L));
    }

    /**
     * As {@link #testATrippedAddKeepsTheGroups}, tripping each allocation of one add in turn, until the add makes none
     * that trips. The page holds the first multivalues, so the hash for them and their groups are among the allocations.
     */
    public void testATripAtEachAllocationOfAnAdd() {
        List<ElementType> types = randomBoolean()
            ? List.of(randomFrom(ElementType.BOOLEAN, ElementType.INT, ElementType.LONG, ElementType.BYTES_REF))
            : randomList(2, 3, () -> randomFrom(TYPES));
        int[] channels = IntStream.range(0, types.size()).toArray();
        List<List<Object>> pools = new ArrayList<>();
        for (ElementType type : types) {
            pools.add(randomList(1, 100, () -> BlockTestUtils.randomValue(type)));
        }
        List<List<List<Object>>> first = randomRows(types, pools, Shape.NULLS, between(1, 200));
        List<List<List<Object>>> second = randomRows(types, pools, Shape.MULTIVALUES, between(1, 200));
        boolean tripped = true;
        for (int tripAt = 0; tripped; tripAt++) {
            TrippingBreakerService service = new TrippingBreakerService();
            BlockFactory hashFactory = BlockFactory.builder(
                new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, service).withCircuitBreaking()
            ).build();
            Map<Integer, List<List<Object>>> keyOfGroup = new HashMap<>();
            Map<List<List<Object>>, Integer> groupOfKey = new HashMap<>();
            try (RowKeyHash hash = new RowKeyHash(channels, types, hashFactory)) {
                assertAdd(hash, types, first, groupOfKey, keyOfGroup);
                tripped = assertAddAfterATrip(hash, service.breaker, tripAt, types, second, groupOfKey, keyOfGroup);
                assertThat(hash.numKeys(), equalTo(groupOfKey.size()));
            }
            assertThat(service.breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * Adds {@code rows} with the breaker set to trip at its {@code tripAt}-th charge. If it trips, checks the hash with a
     * lookup that can't trip, then adds the rows again with nothing to trip, and checks their groups against the model.
     * @return whether the breaker tripped
     */
    private boolean assertAddAfterATrip(
        RowKeyHash hash,
        TrippingBreaker breaker,
        int tripAt,
        List<ElementType> types,
        List<List<List<Object>>> rows,
        Map<List<List<Object>>, Integer> groupOfKey,
        Map<Integer, List<List<Object>>> keyOfGroup
    ) {
        int groupsBefore = hash.numKeys();
        boolean tripped = false;
        Page page = page(types, rows);
        try {
            breaker.tripAt = tripAt;
            hash.add(page);
        } catch (CircuitBreakingException e) {
            tripped = true;
            breaker.tripAt = -1;
            int[] found = hash.lookup(page);
            for (int r = 0; r < rows.size(); r++) {
                Integer group = groupOfKey.get(rows.get(r));
                if (group != null) {
                    assertThat("a key added before keeps its group", found[r], equalTo(group));
                } else if (found[r] >= 0) {
                    assertThat("a key of the page that tripped", found[r], greaterThanOrEqualTo(groupsBefore));
                }
            }
        } finally {
            breaker.tripAt = -1;
            page.releaseBlocks();
        }
        // with memory back the page adds, and its rows get the groups their keys have
        assertAdd(hash, types, rows, groupOfKey, keyOfGroup);
        for (int group = 0; group < hash.numKeys(); group++) {
            assertTrue("group ids are dense, missing " + group, keyOfGroup.containsKey(group));
        }
        return tripped;
    }

    /**
     * A breaker that trips at its {@link #tripAt}-th charge from when that's set, and never while it's negative, so that a
     * test can trip a hash at a chosen allocation and look it up right after.
     */
    private static class TrippingBreaker extends NoopCircuitBreaker {
        private final AtomicLong used = new AtomicLong();
        private int tripAt = -1;

        TrippingBreaker() {
            super(CircuitBreaker.REQUEST);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (tripAt >= 0 && bytes > 0 && tripAt-- == 0) {
                throw new CircuitBreakingException("tripped", bytes, Long.MAX_VALUE, Durability.TRANSIENT);
            }
            used.addAndGet(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used.addAndGet(bytes);
        }

        @Override
        public long getUsed() {
            return used.get();
        }
    }

    private static class TrippingBreakerService extends CircuitBreakerService {
        private final TrippingBreaker breaker = new TrippingBreaker();

        @Override
        public CircuitBreaker getBreaker(String name) {
            return breaker;
        }

        @Override
        public AllCircuitBreakerStats stats() {
            return null;
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            return null;
        }
    }

    /**
     * The hash reports what it holds on the breaker, give or take the shallow size of its objects.
     */
    public void testRamBytesUsed() {
        List<ElementType> types = randomList(1, 3, () -> randomFrom(TYPES));
        int[] channels = IntStream.range(0, types.size()).toArray();
        // Many values per column, so the tables grow.
        List<List<Object>> pools = new ArrayList<>();
        for (ElementType type : types) {
            pools.add(randomList(1000, 1000, () -> BlockTestUtils.randomValue(type)));
        }
        try (RowKeyHash hash = new RowKeyHash(channels, types, blockFactory)) {
            int pages = between(1, 20);
            for (int p = 0; p < pages; p++) {
                Page page = page(types, randomRows(types, pools, randomFrom(Shape.values()), 1000));
                try {
                    hash.add(page);
                } finally {
                    page.releaseBlocks();
                }
                // The hash is all that's left on the breaker.
                long held = breaker.getUsed();
                assertThat(hash.ramBytesUsed(), greaterThanOrEqualTo(held));
                assertThat(hash.ramBytesUsed(), lessThanOrEqualTo(held + ByteSizeValue.ofKb(1).getBytes()));
            }
        }
    }

    /**
     * The packed hash reports what it holds over keys of a fixed width too. It keeps those as words, in a table that
     * {@link RowKeyHash} never builds, since it packs multivalues whole.
     */
    public void testPackedHashOfFixedWidthKeysReportsWhatItHolds() {
        List<ElementType> types = randomList(
            2,
            4,
            () -> randomFrom(ElementType.BOOLEAN, ElementType.INT, ElementType.LONG, ElementType.DOUBLE)
        );
        List<BlockHash.GroupSpec> specs = IntStream.range(0, types.size()).mapToObj(c -> new BlockHash.GroupSpec(c, types.get(c))).toList();
        List<List<Object>> pools = new ArrayList<>();
        for (ElementType type : types) {
            pools.add(randomList(1000, 1000, () -> BlockTestUtils.randomValue(type)));
        }
        try (PackedValuesBlockHash hash = new PackedValuesBlockHash(specs, blockFactory, 128, false)) {
            int pages = between(1, 20);
            for (int p = 0; p < pages; p++) {
                Page page = page(types, randomRows(types, pools, randomFrom(Shape.VECTORS, Shape.NULLS), 1000));
                try {
                    hash.add(page, new PositionGroupIds(new int[page.getPositionCount()], null));
                } finally {
                    page.releaseBlocks();
                }
                long held = breaker.getUsed();
                assertThat(hash.ramBytesUsed(), greaterThanOrEqualTo(held));
                assertThat(hash.ramBytesUsed(), lessThanOrEqualTo(held + ByteSizeValue.ofKb(1).getBytes()));
            }
        }
    }

    /**
     * @param hashFactory builds the hash, while the pages always come from {@link #blockFactory}
     */
    private void assertGroups(BlockFactory hashFactory, List<ElementType> types, int pages) {
        int[] channels = new int[types.size()];
        for (int c = 0; c < channels.length; c++) {
            channels[c] = c;
        }
        // A few values per column, so keys repeat.
        List<List<Object>> pools = new ArrayList<>();
        for (ElementType type : types) {
            pools.add(randomList(1, 4, () -> BlockTestUtils.randomValue(type)));
        }
        Map<Integer, List<List<Object>>> keyOfGroup = new HashMap<>();
        Map<List<List<Object>>, Integer> groupOfKey = new HashMap<>();
        try (RowKeyHash hash = new RowKeyHash(channels, types, hashFactory)) {
            for (int p = 0; p < pages; p++) {
                Shape shape = randomFrom(Shape.values());
                int positions = between(1, 200);
                List<List<List<Object>>> rows = randomRows(types, pools, shape, positions);
                assertAdd(hash, types, rows, groupOfKey, keyOfGroup);
            }
            assertThat(hash.numKeys(), equalTo(groupOfKey.size()));
            for (int group = 0; group < hash.numKeys(); group++) {
                assertTrue("group ids are dense, missing " + group, keyOfGroup.containsKey(group));
            }
        }
    }

    /**
     * Adds {@code rows} and checks their groups against the model, which it extends with the new keys.
     */
    private void assertAdd(
        RowKeyHash hash,
        List<ElementType> types,
        List<List<List<Object>>> rows,
        Map<List<List<Object>>, Integer> groupOfKey,
        Map<Integer, List<List<Object>>> keyOfGroup
    ) {
        Page page = page(types, rows);
        try {
            int[] groupIds = hash.add(page);
            for (int r = 0; r < rows.size(); r++) {
                List<List<Object>> key = rows.get(r);
                Integer expected = groupOfKey.putIfAbsent(key, groupIds[r]);
                if (expected != null) {
                    assertThat("same key, same group: " + key, groupIds[r], equalTo(expected));
                }
                List<List<Object>> previous = keyOfGroup.putIfAbsent(groupIds[r], key);
                if (previous != null) {
                    assertThat("one key per group", key, equalTo(previous));
                }
            }
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * Adds pages and looks pages up in turn: a looked up row gets the group {@code add} gave its key, or {@code -1} for a
     * key never added, and the lookup adds nothing. The pages looked up draw from more values than the pages added, so
     * some of their keys are new.
     * @param hashFactory builds the hash, while the pages always come from {@link #blockFactory}
     */
    private void assertLookups(BlockFactory hashFactory, List<ElementType> types, int rounds) {
        int[] channels = IntStream.range(0, types.size()).toArray();
        List<List<Object>> pools = new ArrayList<>();
        List<List<Object>> lookupPools = new ArrayList<>();
        for (ElementType type : types) {
            List<Object> pool = randomList(1, 4, () -> BlockTestUtils.randomValue(type));
            pools.add(pool);
            List<Object> lookupPool = new ArrayList<>(pool);
            lookupPool.addAll(randomList(1, 2, () -> BlockTestUtils.randomValue(type)));
            lookupPools.add(lookupPool);
        }
        Map<Integer, List<List<Object>>> keyOfGroup = new HashMap<>();
        Map<List<List<Object>>, Integer> groupOfKey = new HashMap<>();
        try (RowKeyHash hash = new RowKeyHash(channels, types, hashFactory)) {
            for (int round = 0; round < rounds; round++) {
                // Some rounds add nothing, so a lookup can come first, or find no multivalue ever added.
                for (int p = between(0, 2); p > 0; p--) {
                    assertAdd(hash, types, randomRows(types, pools, randomFrom(Shape.values()), between(1, 200)), groupOfKey, keyOfGroup);
                }
                for (int p = between(1, 3); p > 0; p--) {
                    List<List<List<Object>>> rows = randomRows(types, lookupPools, randomFrom(Shape.values()), between(1, 200));
                    Page page = page(types, rows);
                    try {
                        long usedBefore = breaker.getUsed();
                        int[] groupIds = hash.lookup(page);
                        assertThat("a lookup leaves nothing on the breaker", breaker.getUsed(), equalTo(usedBefore));
                        assertThat(groupIds.length, equalTo(rows.size()));
                        for (int r = 0; r < rows.size(); r++) {
                            List<List<Object>> key = rows.get(r);
                            assertThat("lookup of " + key, groupIds[r], equalTo(groupOfKey.getOrDefault(key, -1)));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                    assertThat("a lookup adds no group", hash.numKeys(), equalTo(groupOfKey.size()));
                }
            }
        }
    }

    private List<List<List<Object>>> randomRows(List<ElementType> types, List<List<Object>> pools, Shape shape, int positions) {
        List<List<List<Object>>> rows = new ArrayList<>();
        for (int r = 0; r < positions; r++) {
            List<List<Object>> row = new ArrayList<>();
            for (int c = 0; c < types.size(); c++) {
                int count = switch (shape) {
                    case VECTORS -> 1;
                    case NULLS -> between(0, 1);
                    case MULTIVALUES -> between(0, 3);
                };
                List<Object> values = new ArrayList<>();
                if (types.get(c) != ElementType.NULL) {
                    for (int v = 0; v < count; v++) {
                        values.add(randomFrom(pools.get(c)));
                    }
                }
                row.add(values);
            }
            rows.add(row);
        }
        return rows;
    }

    private Page page(List<ElementType> types, List<List<List<Object>>> rows) {
        Block[] blocks = new Block[types.size()];
        for (int c = 0; c < types.size(); c++) {
            List<Object> column = new ArrayList<>();
            boolean allNull = true;
            for (List<List<Object>> row : rows) {
                List<Object> values = row.get(c);
                allNull &= values.isEmpty();
                column.add(values.isEmpty() ? null : values.size() == 1 ? values.get(0) : values);
            }
            // A column with no value is often a constant null block, whatever its type.
            blocks[c] = allNull && randomBoolean()
                ? blockFactory.newConstantNullBlock(rows.size())
                : BlockTestUtils.asBlock(blockFactory, types.get(c), column);
        }
        Page page = new Page(blocks);
        // Keywords read from doc values often come as ordinals over a dictionary.
        return randomBoolean() ? BlockTestUtils.convertBytesRefsToOrdinals(page) : page;
    }
}
