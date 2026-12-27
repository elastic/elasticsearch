/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CountingCircuitBreaker;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.topn.TopNOperator.InputOrdering;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Unit tests for {@link SharedGlobalTopK}: global heap merge, publish timing, and correctness
 * under multiple merge rounds.
 */
public class SharedGlobalTopKTests extends ESTestCase {
    private final CircuitBreaker breaker = NoopCircuitBreaker.INSTANCE;
    private final BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();

    public void testPartialGlobalHeapDoesNotPublish() {
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitiveSupplier(false, false);
        try (
            SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get();
            SharedGlobalTopK globalTopK = globalTopKSupplier(3, minCompetitiveSupplier).get()
        ) {
            assertFalse(globalTopK.mergeKeys(encodedKeys(false, false, 100L, 200L)));
            assertThat(minCompetitive.rawBound(), nullValue());
            assertThat(globalTopK.publishCount(), equalTo(0));
        }
    }

    public void testMergePublishesWhenGlobalHeapFull() {
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitiveSupplier(false, false);
        try (SharedGlobalTopK globalTopK = globalTopKSupplier(2, minCompetitiveSupplier).get()) {
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1_000L, 2_000L)));
            assertThat(globalTopK.publishCount(), equalTo(1));
        }
    }

    public void testEmptyKeyListIsNoOp() {
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitiveSupplier(false, false);
        try (SharedGlobalTopK globalTopK = globalTopKSupplier(2, minCompetitiveSupplier).get()) {
            // First fill the global heap so it would publish if any key were contributed.
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1_000L, 2_000L)));
            int publishesBefore = globalTopK.publishCount();

            // Passing an empty list must be a no-op: no publish, no exception.
            assertFalse(globalTopK.mergeKeys(List.of()));
            assertThat(globalTopK.publishCount(), equalTo(publishesBefore));
        }
    }

    /**
     * Two merge rounds for the same driver: the second round passes only the new key that entered
     * the local queue (evicting the previous worst). The bound must reflect the N-th best row
     * across both rounds, not be skewed by re-adding already-contributed rows.
     *
     * <p>Scenario (N=3, DESC sort — keeping largest timestamps):
     * <ol>
     *   <li>Round 1 delta = {ts=1, ts=2, ts=3}. Global fills: bound = ts=1 (worst of {1,2,3}).</li>
     *   <li>ts=4 arrives; local evicts ts=1. Round 2 delta = {ts=4}.
     *       Correct global after merge: {ts=2, ts=3, ts=4}; bound = ts=2.</li>
     * </ol>
     * If the full local queue {ts=2, ts=3, ts=4} were re-passed in round 2, the global heap would
     * contain duplicates and publish a bound of ts=3 instead of the correct ts=2, which would cause
     * documents with timestamps between 2 and 3 to be incorrectly skipped.
     */
    public void testSecondMergeRoundDoesNotBiasGlobalBound() {
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitiveSupplier(false, false);
        try (
            SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get();
            SharedGlobalTopK globalTopK = globalTopKSupplier(3, minCompetitiveSupplier).get()
        ) {
            // Round 1: contribute {ts=1, ts=2, ts=3}.
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1L, 2L, 3L)));
            BytesRef boundAfterRound1 = minCompetitive.rawBound();
            assertThat(boundAfterRound1, equalTo(encodedKey(false, false, 1L)));

            // Round 2: only the new row (ts=4) entered the local queue; old rows must NOT be re-passed.
            globalTopK.mergeKeys(encodedKeys(false, false, 4L));

            // The bound should now reflect {ts=2, ts=3, ts=4}: worst = ts=2.
            // If the full queue {ts=2, ts=3, ts=4} were re-added, duplicates would shift the bound to ts=3.
            BytesRef boundAfterRound2 = minCompetitive.rawBound();
            assertThat(boundAfterRound2, equalTo(encodedKey(false, false, 2L)));
        }
    }

    /**
     * Regression test for a refcount leak: {@link SharedGlobalTopK#closeSideChannel()} must also
     * close the {@link SharedMinCompetitive} reference it acquired in {@code build()}, otherwise the
     * {@code BreakingBytesRefBuilder} inside {@link SharedMinCompetitive} is never released.
     */
    public void testNoCircuitBreakerLeakAfterClose() {
        CircuitBreaker tracked = newLimitedBreaker(ByteSizeValue.ofGb(1));
        SharedMinCompetitive.Supplier minCompetitiveSupplier = new SharedMinCompetitive.Supplier(
            tracked,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE.toSortable(false), false, false))
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(tracked, 2, minCompetitiveSupplier);
        try (SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get(); SharedGlobalTopK globalTopK = globalTopKSupplier.get()) {
            // Trigger a publish so SharedMinCompetitive.value holds a live allocation.
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1_000L, 2_000L)));
        }
        // ESTestCase @After asserts tracked.getUsed() == 0, catching any breaker leak.
    }

    public void testAllNullGlobalTopKMarksNoFurtherCandidates() {
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitiveSupplier(false, true);
        try (
            SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get();
            SharedGlobalTopK globalTopK = globalTopKSupplier(2, minCompetitiveSupplier).get()
        ) {
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, true, null, null)));
            assertTrue(minCompetitive.noFurtherCandidates());
            assertThat(globalTopK.publishCount(), equalTo(1));
        }
    }

    /**
     * Guardrail: once the global heap is full, merging keys that are worse than or tied with the
     * published bound must perform zero {@link TopNRow} allocations and zero breaker requests,
     * both before and after the reusable spare row is populated.
     */
    public void testNonCompetitiveKeysDoNotAllocate() {
        CircuitBreaker base = newLimitedBreaker(ByteSizeValue.ofGb(1));
        CountingCircuitBreaker counting = new CountingCircuitBreaker(base);
        SharedMinCompetitive.Supplier minCompetitiveSupplier = new SharedMinCompetitive.Supplier(
            counting,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE.toSortable(false), false, false))
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(counting, 3, minCompetitiveSupplier);
        try (SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get(); SharedGlobalTopK globalTopK = globalTopKSupplier.get()) {
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1_000L, 2_000L, 3_000L)));
            assertThat(minCompetitive.rawBound(), equalTo(encodedKey(false, false, 1_000L)));
            assertThat(globalTopK.publishCount(), equalTo(1));

            // 10k non-competitive keys including exact tie at the bound (1000L).
            List<BytesRef> worseOrTied = new ArrayList<>(10_000);
            BytesRef tie = encodedKey(false, false, 1_000L);
            BytesRef worse = encodedKey(false, false, 500L);
            for (int i = 0; i < 10_000; i++) {
                worseOrTied.add((i & 1) == 0 ? tie : worse);
            }
            long usedBefore = counting.getUsed();
            long reqsBefore = counting.getMemoryRequestCount();
            assertFalse(globalTopK.mergeKeys(worseOrTied));
            assertThat("non-competitive keys must not allocate breaker bytes", counting.getUsed(), equalTo(usedBefore));
            assertThat("non-competitive keys must not touch the circuit breaker", counting.getMemoryRequestCount(), equalTo(reqsBefore));
            assertThat("ties must not tighten or republish the bound", globalTopK.publishCount(), equalTo(1));
            assertThat(minCompetitive.rawBound(), equalTo(encodedKey(false, false, 1_000L)));

            // Replace one slot so spare is populated, then confirm another 10k worse/tied keys stay zero-alloc.
            assertTrue(globalTopK.mergeKeys(encodedKeys(false, false, 1_500L)));
            assertThat(minCompetitive.rawBound(), equalTo(encodedKey(false, false, 1_500L)));
            int publishesAfterReplace = globalTopK.publishCount();
            long usedAfterReplace = counting.getUsed();
            long reqsAfterReplace = counting.getMemoryRequestCount();
            List<BytesRef> worseThan1500 = new ArrayList<>(10_000);
            BytesRef newTie = encodedKey(false, false, 1_500L);
            for (int i = 0; i < 10_000; i++) {
                worseThan1500.add((i & 1) == 0 ? newTie : worse);
            }
            assertFalse(globalTopK.mergeKeys(worseThan1500));
            assertThat("non-competitive keys after spare fill must not allocate", counting.getUsed(), equalTo(usedAfterReplace));
            assertThat(
                "non-competitive keys after spare fill must not touch breaker",
                counting.getMemoryRequestCount(),
                equalTo(reqsAfterReplace)
            );
            assertThat(globalTopK.publishCount(), equalTo(publishesAfterReplace));
        }
    }

    /**
     * Randomized correctness oracle guarding evicted-before-merge skipping, full-key pre-filter
     * strictness (ties preserved), and spare reuse across 1-8 drivers, random ASC/DESC,
     * NULLS FIRST/LAST, 1-3 keys (LONG, DOUBLE incl. -0.0/NaN, BYTES_REF), and duplicates.
     */
    public void testRandomizedOracle() {
        Random rng = random();
        for (int trial = 0; trial < 20; trial++) {
            int driverCount = 1 + rng.nextInt(8);
            int topCount = 2 + rng.nextInt(15);
            int keyCount = 1 + rng.nextInt(3);
            int batchPages = randomBoolean() ? 1 : 2 + rng.nextInt(4);

            List<ElementType> elementTypes = new ArrayList<>(keyCount);
            List<TopNEncoder> encoders = new ArrayList<>(keyCount);
            List<TopNOperator.SortOrder> sortOrders = new ArrayList<>(keyCount);
            List<SharedMinCompetitive.KeyConfig> keyConfigs = new ArrayList<>(keyCount);
            for (int k = 0; k < keyCount; k++) {
                ElementType type = switch (rng.nextInt(3)) {
                    case 0 -> ElementType.LONG;
                    case 1 -> ElementType.DOUBLE;
                    default -> ElementType.BYTES_REF;
                };
                TopNEncoder encoder = type == ElementType.BYTES_REF ? TopNEncoder.UTF8 : TopNEncoder.DEFAULT_SORTABLE;
                boolean asc = rng.nextBoolean();
                boolean nullsFirst = rng.nextBoolean();
                elementTypes.add(type);
                encoders.add(encoder);
                sortOrders.add(new TopNOperator.SortOrder(k, asc, nullsFirst));
                keyConfigs.add(new SharedMinCompetitive.KeyConfig(type, encoder.toSortable(asc), asc, nullsFirst));
            }

            SharedMinCompetitive.Supplier mcSupplier = new SharedMinCompetitive.Supplier(breaker, keyConfigs);
            SharedGlobalTopK.Supplier globalSupplier = new SharedGlobalTopK.Supplier(breaker, topCount, mcSupplier);
            TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalSupplier, batchPages, 10_000);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                64,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                mcSupplier,
                mergeConfig,
                null
            );

            // Generate rows with heavy duplicates across drivers and encode each row's ground-truth key.
            int totalRows = rng.nextInt(driverCount * topCount * 5 + 1);
            List<Object[]> rows = new ArrayList<>(totalRows);
            List<BytesRef> bruteKeys = new ArrayList<>(totalRows);
            String[] vocab = { "a", "b", "c", "d", "e" };
            Long[] longPool = { -10L, -1L, 0L, 1L, 2L, 10L, 100L };
            Double[] doublePool = { -10.0, -0.0, +0.0, 1.5, Double.NaN, 10.0 };
            for (int r = 0; r < totalRows; r++) {
                Object[] row = new Object[keyCount];
                for (int k = 0; k < keyCount; k++) {
                    if (rng.nextInt(5) == 0) {
                        row[k] = null;
                    } else {
                        row[k] = switch (elementTypes.get(k)) {
                            case LONG -> longPool[rng.nextInt(longPool.length)];
                            case DOUBLE -> doublePool[rng.nextInt(doublePool.length)];
                            case BYTES_REF -> new BytesRef(vocab[rng.nextInt(vocab.length)]);
                            default -> throw new AssertionError();
                        };
                    }
                }
                rows.add(row);
                bruteKeys.add(encodeRowKey(elementTypes, encoders, sortOrders, row));
            }

            List<BytesRef> sortedBrute = new ArrayList<>(bruteKeys);
            sortedBrute.sort(
                (a, b) -> Arrays.compareUnsigned(a.bytes, a.offset, a.offset + a.length, b.bytes, b.offset, b.offset + b.length)
            );
            BytesRef expectedBound = sortedBrute.size() >= topCount ? sortedBrute.get(topCount - 1) : null;

            // Distribute rows into pages across drivers with random interleaving.
            List<List<List<Object[]>>> driverPages = new ArrayList<>(driverCount);
            for (int d = 0; d < driverCount; d++) {
                driverPages.add(new ArrayList<>());
            }
            int idx = 0;
            while (idx < rows.size()) {
                int d = rng.nextInt(driverCount);
                int len = Math.min(1 + rng.nextInt(12), rows.size() - idx);
                driverPages.get(d).add(rows.subList(idx, idx + len));
                idx += len;
            }

            List<BytesRef> unionOutputKeys = new ArrayList<>();
            int[] pageCursor = new int[driverCount];
            try (SharedMinCompetitive mc = mcSupplier.get()) {
                List<TopNOperator> ops = new ArrayList<>(driverCount);
                try {
                    for (int d = 0; d < driverCount; d++) {
                        ops.add(factory.get(new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null)));
                    }
                    // Interleave addInput randomly across drivers.
                    List<Integer> remaining = new ArrayList<>();
                    for (int d = 0; d < driverCount; d++) {
                        if (driverPages.get(d).isEmpty() == false) {
                            remaining.add(d);
                        }
                    }
                    while (remaining.isEmpty() == false) {
                        int pick = rng.nextInt(remaining.size());
                        int d = remaining.get(pick);
                        List<Object[]> pageRows = driverPages.get(d).get(pageCursor[d]++);
                        ops.get(d).addInput(buildPage(elementTypes, pageRows));
                        if (pageCursor[d] >= driverPages.get(d).size()) {
                            remaining.remove(pick);
                        }
                    }
                    for (TopNOperator op : ops) {
                        op.finish();
                        Page out;
                        while ((out = op.getOutput()) != null) {
                            try {
                                for (int i = 0; i < out.getPositionCount(); i++) {
                                    Object[] row = new Object[keyCount];
                                    for (int k = 0; k < keyCount; k++) {
                                        Block b = out.getBlock(k);
                                        if (b.isNull(i)) {
                                            row[k] = null;
                                        } else {
                                            row[k] = switch (elementTypes.get(k)) {
                                                case LONG -> ((LongBlock) b).getLong(i);
                                                case DOUBLE -> ((DoubleBlock) b).getDouble(i);
                                                case BYTES_REF -> {
                                                    BytesRef tmp = new BytesRef();
                                                    ((BytesRefBlock) b).getBytesRef(i, tmp);
                                                    yield BytesRef.deepCopyOf(tmp);
                                                }
                                                default -> throw new AssertionError();
                                            };
                                        }
                                    }
                                    unionOutputKeys.add(encodeRowKey(elementTypes, encoders, sortOrders, row));
                                }
                            } finally {
                                out.releaseBlocks();
                            }
                        }
                    }
                    assertThat("trial " + trial + " published bound must match brute-force Nth key", mc.rawBound(), equalTo(expectedBound));
                } finally {
                    Releasables.close(ops);
                }
            }

            // Multiset containment: every key in brute-force top-N must appear at least as many times in unionOutputKeys.
            int expectedCount = Math.min(topCount, sortedBrute.size());
            List<BytesRef> available = new ArrayList<>(unionOutputKeys);
            for (int i = 0; i < expectedCount; i++) {
                BytesRef wanted = sortedBrute.get(i);
                assertTrue(
                    "trial " + trial + " missing top-N key index " + i + " (" + wanted + ") in union output",
                    available.remove(wanted)
                );
            }
            assertThat(unionOutputKeys.size(), lessThanOrEqualTo(driverCount * topCount));
        }
    }

    private Page buildPage(List<ElementType> elementTypes, List<Object[]> rows) {
        Block[] blocks = new Block[elementTypes.size()];
        for (int k = 0; k < elementTypes.size(); k++) {
            blocks[k] = switch (elementTypes.get(k)) {
                case LONG -> {
                    LongBlock.Builder b = blockFactory.newLongBlockBuilder(rows.size());
                    for (Object[] row : rows) {
                        if (row[k] == null) {
                            b.appendNull();
                        } else {
                            b.appendLong((Long) row[k]);
                        }
                    }
                    yield b.build();
                }
                case DOUBLE -> {
                    DoubleBlock.Builder b = blockFactory.newDoubleBlockBuilder(rows.size());
                    for (Object[] row : rows) {
                        if (row[k] == null) {
                            b.appendNull();
                        } else {
                            b.appendDouble((Double) row[k]);
                        }
                    }
                    yield b.build();
                }
                case BYTES_REF -> {
                    BytesRefBlock.Builder b = blockFactory.newBytesRefBlockBuilder(rows.size());
                    for (Object[] row : rows) {
                        if (row[k] == null) {
                            b.appendNull();
                        } else {
                            b.appendBytesRef((BytesRef) row[k]);
                        }
                    }
                    yield b.build();
                }
                default -> throw new AssertionError();
            };
        }
        return new Page(blocks);
    }

    private BytesRef encodeRowKey(
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        Object[] row
    ) {
        Page page = buildPage(elementTypes, java.util.Collections.singletonList(row));
        TopNRow tmp = new TopNRow(breaker, 32, 0);
        try {
            boolean[] channelInKey = new boolean[elementTypes.size()];
            for (TopNOperator.SortOrder so : sortOrders) {
                channelInKey[so.channel()] = true;
            }
            TopNOperator.RowFiller filler = new TopNOperator.RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);
            filler.writeKey(0, tmp);
            return BytesRef.deepCopyOf(tmp.keys.bytesRefView());
        } finally {
            page.releaseBlocks();
            tmp.close();
        }
    }

    private SharedMinCompetitive.Supplier minCompetitiveSupplier(boolean asc, boolean nullsFirst) {
        return new SharedMinCompetitive.Supplier(
            breaker,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE.toSortable(asc), asc, nullsFirst))
        );
    }

    private SharedGlobalTopK.Supplier globalTopKSupplier(int topCount, SharedMinCompetitive.Supplier minCompetitive) {
        return new SharedGlobalTopK.Supplier(breaker, topCount, minCompetitive);
    }

    /** Returns encoded sort keys for the given values as a list ready to pass to {@link SharedGlobalTopK#mergeKeys}. */
    private List<BytesRef> encodedKeys(boolean asc, boolean nullsFirst, Long... values) {
        List<BytesRef> keys = new java.util.ArrayList<>(values.length);
        for (Long value : values) {
            keys.add(encodedKey(asc, nullsFirst, value));
        }
        return keys;
    }

    private BytesRef encodedKey(boolean asc, boolean nullsFirst, Long value) {
        LongBlock block = value == null
            ? blockFactory.newLongBlockBuilder(1).appendNull().build()
            : blockFactory.newLongBlockBuilder(1).appendLong(value).build();
        TopNRow row = new TopNRow(breaker, 32, 0);
        try {
            TopNEncoder encoder = TopNEncoder.DEFAULT_SORTABLE.toSortable(asc);
            byte nul = nullsFirst ? TopNOperator.SMALL_NULL : TopNOperator.BIG_NULL;
            byte nonNul = nullsFirst ? TopNOperator.BIG_NULL : TopNOperator.SMALL_NULL;
            KeyExtractorForLong extractor = KeyExtractorForLong.extractorFor(encoder, asc, nul, nonNul, block);
            extractor.writeKey(row.keys, 0);
            return BytesRef.deepCopyOf(row.keys.bytesRefView());
        } finally {
            Releasables.close(block, row);
        }
    }
}
