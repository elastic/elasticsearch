/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperatorTests;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.matchesPattern;

/**
 * {@code SUM(int)}, {@code COUNT(field)}, {@code COUNT(*)} and {@code VALUES(int)} over an int key whose group ids reach the
 * aggregators as runs when equal keys are adjacent. Combining a run before touching its group's state must give what adding
 * every position does, so each case is compared with the result computed from the rows themselves. {@code VALUES} has no run
 * form of its own, so it covers the default that expands the runs. The aggregators that do have a run form, like
 * {@code MIN}, {@code MAX} and the other sums, are covered by {@link RunAwareNumericAggregationTests}.
 */
public class RunAwareGroupingAggregationTests extends ComputeTestCase {

    /** The key and value of every row of every page; a null value is a row whose value is missing. */
    private record Input(List<int[]> keys, List<Integer[]> values) {}

    /** Runs far longer than a page, so they cross page boundaries, over ints large enough that a run's sum leaves the int range. */
    public void testLongRunsAcrossPages() {
        final List<int[]> keys = new ArrayList<>();
        final List<Integer[]> values = new ArrayList<>();
        int key = 0;
        int left = 0;
        for (int page = 0; page < between(2, 5); page++) {
            final int[] pageKeys = new int[between(3_000, 6_000)];
            final Integer[] pageValues = new Integer[pageKeys.length];
            for (int row = 0; row < pageKeys.length; row++) {
                if (left == 0) {
                    key += between(1, 5);
                    left = between(100, 4_000);
                }
                left--;
                pageKeys[row] = key;
                pageValues[row] = randomBoolean() ? randomIntBetween(Integer.MAX_VALUE - 1000, Integer.MAX_VALUE) : randomInt();
            }
            keys.add(pageKeys);
            values.add(pageValues);
        }
        assertAllWays(new Input(keys, values), true);
    }

    /**
     * A group that appears in several runs of one page is added by each of them. The runs are five rows long, so the page
     * takes the runs path, which needs an average run length of four.
     */
    public void testGroupInSeveralRuns() {
        final int[] groups = { 1, 2, 1, 3, 2, 1 };
        final int runLength = 5;
        final int[] keys = new int[groups.length * runLength];
        final Integer[] values = new Integer[keys.length];
        for (int row = 0; row < keys.length; row++) {
            keys[row] = groups[row / runLength];
            values[row] = row + 1;
        }
        assertAllWays(new Input(List.of(keys), List.<Integer[]>of(values)), true);
    }

    public void testOneGroupPage() {
        final int[] keys = new int[between(4, 300)];
        Arrays.fill(keys, randomInt());
        final Integer[] values = new Integer[keys.length];
        Arrays.setAll(values, i -> randomInt());
        assertAllWays(new Input(List.of(keys), List.<Integer[]>of(values)), true);
    }

    public void testPagesOfOneRow() {
        final List<int[]> keys = new ArrayList<>();
        final List<Integer[]> values = new ArrayList<>();
        for (int page = 0; page < between(5, 40); page++) {
            keys.add(new int[] { randomIntBetween(0, 4) });
            values.add(new Integer[] { randomInt() });
        }
        assertAllWays(new Input(keys, values));
    }

    /** Nearly unique keys have nothing to gain from runs, so the hash hands them over row by row. */
    public void testNearlyUniqueKeys() {
        final List<int[]> keys = new ArrayList<>();
        final List<Integer[]> values = new ArrayList<>();
        int key = 0;
        for (int page = 0; page < between(2, 5); page++) {
            final int[] pageKeys = new int[between(1, 3_000)];
            final Integer[] pageValues = new Integer[pageKeys.length];
            for (int row = 0; row < pageKeys.length; row++) {
                key += randomIntBetween(0, 1);
                pageKeys[row] = key;
                pageValues[row] = randomInt();
            }
            keys.add(pageKeys);
            values.add(pageValues);
        }
        assertAllWays(new Input(keys, values));
    }

    /** Keys that are not sorted at all: the runs are only a statement about the shape of the ids, never about their order. */
    public void testKeysThatAreNotSorted() {
        final List<int[]> keys = new ArrayList<>();
        final List<Integer[]> values = new ArrayList<>();
        for (int page = 0; page < between(2, 6); page++) {
            final int[] pageKeys = new int[between(1, 2_000)];
            final Integer[] pageValues = new Integer[pageKeys.length];
            for (int row = 0; row < pageKeys.length; row++) {
                pageKeys[row] = randomIntBetween(0, 30);
                pageValues[row] = randomInt();
            }
            keys.add(pageKeys);
            values.add(pageValues);
        }
        assertAllWays(new Input(keys, values));
    }

    /** Missing values take the aggregators' other paths, which have no run form and fall back. */
    public void testMissingValues() {
        final List<int[]> keys = new ArrayList<>();
        final List<Integer[]> values = new ArrayList<>();
        int key = 0;
        for (int page = 0; page < between(2, 5); page++) {
            final int[] pageKeys = new int[between(1_000, 3_000)];
            final Integer[] pageValues = new Integer[pageKeys.length];
            for (int row = 0; row < pageKeys.length; row++) {
                if (randomInt(200) == 0) {
                    key++;
                }
                pageKeys[row] = key;
                pageValues[row] = randomInt(5) == 0 ? null : randomInt();
            }
            keys.add(pageKeys);
            values.add(pageValues);
        }
        assertAllWays(new Input(keys, values), true);
    }

    private void assertAllWays(Input input) {
        assertAllWays(input, false);
    }

    /**
     * @param expectRunPath whether some page must take the runs path, so a fixture whose runs are too short for the hash
     *                      to use them cannot pass by exercising only the row by row path
     */
    private void assertAllWays(Input input, boolean expectRunPath) {
        assertThat(read(input), equalTo(expected(input)));
        if (expectRunPath) {
            assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
        }
    }

    /**
     * Per key: the sum of its values or null when it has none, the count of its values, the count of its rows, and the sorted
     * distinct values or null when it has none.
     */
    private static Map<Integer, List<Object>> expected(Input input) {
        final Map<Integer, long[]> acc = new TreeMap<>();
        final Map<Integer, TreeSet<Integer>> distinct = new TreeMap<>();
        for (int page = 0; page < input.keys().size(); page++) {
            final int[] keys = input.keys().get(page);
            final Integer[] values = input.values().get(page);
            for (int row = 0; row < keys.length; row++) {
                final long[] counts = acc.computeIfAbsent(keys[row], k -> new long[3]);
                counts[2]++;
                if (values[row] != null) {
                    counts[0] += values[row];
                    counts[1]++;
                    distinct.computeIfAbsent(keys[row], k -> new TreeSet<>()).add(values[row]);
                }
            }
        }
        final Map<Integer, List<Object>> result = new TreeMap<>();
        acc.forEach(
            (key, counts) -> result.put(
                key,
                Arrays.asList(
                    distinct.containsKey(key) ? counts[0] : null,
                    counts[1],
                    counts[2],
                    distinct.containsKey(key) ? new ArrayList<>(distinct.get(key)) : null
                )
            )
        );
        return result;
    }

    /** The description of the operator after the last {@link #read}, which includes the counters of its hash. */
    private String hashDescription;

    private Map<Integer, List<Object>> read(Input input) {
        final DriverContext driverContext = driverContext();
        final AggregatorMode mode = AggregatorMode.SINGLE;
        final Map<Integer, List<Object>> result = new TreeMap<>();
        try (
            Operator operator = HashAggregationOperatorTests.randomBuilder()
                .groups(List.of(new BlockHash.GroupSpec(0, ElementType.INT)))
                .mode(mode)
                .aggregators(
                    List.of(
                        new SumIntAggregatorFunctionSupplier().groupingAggregatorFactory(mode, List.of(1)),
                        CountAggregatorFunction.supplier().groupingAggregatorFactory(mode, List.of(1)),
                        CountAggregatorFunction.supplier().groupingAggregatorFactory(mode, List.of()),
                        new ValuesIntAggregatorFunctionSupplier().groupingAggregatorFactory(mode, List.of(1))
                    )
                )
                .build()
                .get(driverContext)
        ) {
            for (int page = 0; page < input.keys().size(); page++) {
                operator.addInput(page(driverContext, input.keys().get(page), input.values().get(page)));
            }
            hashDescription = operator.toString();
            operator.finish();
            Page out;
            while ((out = operator.getOutput()) != null) {
                try {
                    final IntBlock keys = out.getBlock(0);
                    final LongBlock sums = out.getBlock(1);
                    final LongBlock valueCounts = out.getBlock(2);
                    final LongBlock rowCounts = out.getBlock(3);
                    final IntBlock distinctValues = out.getBlock(4);
                    for (int p = 0; p < out.getPositionCount(); p++) {
                        final List<Object> row = Arrays.asList(
                            sums.isNull(p) ? null : sums.getLong(sums.getFirstValueIndex(p)),
                            valueCounts.getLong(valueCounts.getFirstValueIndex(p)),
                            rowCounts.getLong(rowCounts.getFirstValueIndex(p)),
                            sortedValues(distinctValues, p)
                        );
                        assertNull("a group read twice", result.put(keys.getInt(keys.getFirstValueIndex(p)), row));
                    }
                } finally {
                    out.releaseBlocks();
                }
            }
        }
        return result;
    }

    /** The values of position {@code p}, sorted because {@code VALUES} does not promise an order, or null when it has none. */
    private static List<Integer> sortedValues(IntBlock block, int p) {
        if (block.isNull(p)) {
            return null;
        }
        final List<Integer> values = new ArrayList<>();
        for (int i = block.getFirstValueIndex(p), end = i + block.getValueCount(p); i < end; i++) {
            values.add(block.getInt(i));
        }
        Collections.sort(values);
        return values;
    }

    /** A page whose values are a vector when none is missing, as the loaders hand them over, and a block with nulls otherwise. */
    private static Page page(DriverContext driverContext, int[] keys, Integer[] values) {
        final Block keyBlock = driverContext.blockFactory().newIntArrayVector(keys.clone(), keys.length).asBlock();
        if (Arrays.stream(values).noneMatch(v -> v == null)) {
            final int[] plain = Arrays.stream(values).mapToInt(Integer::intValue).toArray();
            return new Page(keyBlock, driverContext.blockFactory().newIntArrayVector(plain, plain.length).asBlock());
        }
        try (IntBlock.Builder builder = driverContext.blockFactory().newIntBlockBuilder(values.length)) {
            for (Integer value : values) {
                if (value == null) {
                    builder.appendNull();
                } else {
                    builder.appendInt(value);
                }
            }
            return new Page(keyBlock, builder.build());
        }
    }

    private DriverContext driverContext() {
        return new DriverContext(blockFactory().bigArrays(), blockFactory(), null);
    }
}
