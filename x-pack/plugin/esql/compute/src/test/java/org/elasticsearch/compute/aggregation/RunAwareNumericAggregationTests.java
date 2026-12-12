/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperatorTests;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestWarningsSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.matchesPattern;

/**
 * {@code MIN}, {@code MAX} and {@code SUM} over int, long, float and double values, grouped by an int key whose group ids
 * reach the aggregators as runs when equal keys are adjacent. Combining a run before touching its group's state must give
 * what adding every value in turn does, so every group's result is compared with a reference that folds the group's values
 * one by one, in row order, computed from the rows themselves and not from another path of the engine. The shapes cover a
 * run that crosses pages, a group in several runs of one page, a single group, keys with no runs to find, unsorted keys
 * and missing values, which leave the run path for the row by row one.
 */
public class RunAwareNumericAggregationTests extends ComputeTestCase {

    /** How the keys of the rows are laid out. */
    private enum Shape {
        RUNS_ACROSS_PAGES,
        GROUP_IN_SEVERAL_RUNS,
        ONE_GROUP,
        NEARLY_UNIQUE,
        UNSORTED,
        RUNS_WITH_MISSING_VALUES;

        /** Does the hash hand some page to the aggregators as runs? Other shapes must still give the same results. */
        boolean usesRuns() {
            return switch (this) {
                case RUNS_ACROSS_PAGES, GROUP_IN_SEVERAL_RUNS, ONE_GROUP, RUNS_WITH_MISSING_VALUES -> true;
                case NEARLY_UNIQUE, UNSORTED -> false;
            };
        }
    }

    /** One aggregation: how to build it and the result for the values of a group, which are never empty, in row order. */
    private record Agg(
        String name,
        Function<AggregatorMode, AggregatorFunctionSupplier> supplier,
        Function<List<Object>, Object> reference
    ) {
        @Override
        public String toString() {
            return name;
        }
    }

    private static final Agg MIN_INT = new Agg(
        "MIN(int)",
        m -> new MinIntAggregatorFunctionSupplier(),
        values -> values.stream().mapToInt(v -> (Integer) v).min().getAsInt()
    );
    private static final Agg MAX_INT = new Agg(
        "MAX(int)",
        m -> new MaxIntAggregatorFunctionSupplier(),
        values -> values.stream().mapToInt(v -> (Integer) v).max().getAsInt()
    );
    private static final Agg MIN_LONG = new Agg(
        "MIN(long)",
        m -> new MinLongAggregatorFunctionSupplier(),
        values -> values.stream().mapToLong(v -> (Long) v).min().getAsLong()
    );
    private static final Agg MAX_LONG = new Agg(
        "MAX(long)",
        m -> new MaxLongAggregatorFunctionSupplier(),
        values -> values.stream().mapToLong(v -> (Long) v).max().getAsLong()
    );
    /** A sum that overflows is null, as the aggregator reports it with a warning. */
    private static final Agg SUM_LONG = new Agg(
        "SUM(long)",
        m -> new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE),
        values -> {
            long sum = 0;
            try {
                for (Object v : values) {
                    sum = Math.addExact(sum, (Long) v);
                }
            } catch (ArithmeticException e) {
                return null;
            }
            return sum;
        }
    );
    private static final Agg MIN_FLOAT = new Agg("MIN(float)", m -> new MinFloatAggregatorFunctionSupplier(), values -> {
        float min = (Float) values.get(0);
        for (Object v : values) {
            min = Math.min(min, (Float) v);
        }
        return min;
    });
    private static final Agg MAX_FLOAT = new Agg("MAX(float)", m -> new MaxFloatAggregatorFunctionSupplier(), values -> {
        float max = (Float) values.get(0);
        for (Object v : values) {
            max = Math.max(max, (Float) v);
        }
        return max;
    });
    private static final Agg SUM_FLOAT = new Agg(
        "SUM(float)",
        m -> new SumFloatAggregatorFunctionSupplier(),
        values -> compensatedSum(values.stream().map(v -> (double) (Float) v).toList())
    );
    /** {@code NaN} is skipped unless it is all there is, and {@code -0.0} is below {@code 0.0}. */
    private static final Agg MIN_DOUBLE = new Agg("MIN(double)", m -> new MinDoubleAggregatorFunctionSupplier(), values -> {
        double min = Double.NaN;
        for (Object v : values) {
            double d = (Double) v;
            if (Double.isNaN(d) == false) {
                min = Double.isNaN(min) ? d : Math.min(min, d);
            }
        }
        return min;
    });
    private static final Agg MAX_DOUBLE = new Agg("MAX(double)", m -> new MaxDoubleAggregatorFunctionSupplier(), values -> {
        double max = Double.NaN;
        for (Object v : values) {
            double d = (Double) v;
            if (Double.isNaN(d) == false) {
                max = Double.isNaN(max) ? d : Math.max(max, d);
            }
        }
        return max;
    });
    /** The two zeros are equal, so the first one seen stays; the order of the rows matters. */
    private static final Agg MIN_NON_FINITE = new Agg(
        "MIN(non finite)",
        m -> new MinNonFiniteDoubleAggregatorFunctionSupplier(),
        values -> {
            double min = Double.NaN;
            for (Object v : values) {
                double d = (Double) v;
                min = Double.isNaN(min) || min > d ? d : min;
            }
            return min;
        }
    );
    private static final Agg MAX_NON_FINITE = new Agg(
        "MAX(non finite)",
        m -> new MaxNonFiniteDoubleAggregatorFunctionSupplier(),
        values -> {
            double max = Double.NaN;
            for (Object v : values) {
                double d = (Double) v;
                max = Double.isNaN(max) || max < d ? d : max;
            }
            return max;
        }
    );
    private static final Agg SUM_DOUBLE = new Agg(
        "SUM(double)",
        m -> new SumDoubleAggregatorFunctionSupplier(),
        values -> compensatedSum(values.stream().map(v -> (Double) v).toList())
    );
    /** Used on whole numbers only, which a plain sum adds exactly, whatever the order and the partial sums. */
    private static final Agg LOSSY_SUM_DOUBLE = new Agg(
        "SUM(double, lossy)",
        m -> new LossySumDoubleAggregatorFunctionSupplier(),
        values -> values.stream().mapToDouble(v -> (Double) v).sum()
    );

    /**
     * The compensated sum the aggregator is specified to compute, value by value and in order: a non-finite value is added
     * to the total as it is, a total that is not finite stays as it is, and the others are added with a running correction.
     */
    private static double compensatedSum(List<Double> values) {
        double value = 0;
        double delta = 0;
        for (double v : values) {
            if (Double.isFinite(v) == false) {
                value += v;
                continue;
            }
            if (Double.isFinite(value) == false) {
                continue;
            }
            double corrected = v + delta;
            double updated = value + corrected;
            delta = corrected - (updated - value);
            value = updated;
        }
        return value;
    }

    public void testInt() {
        final Supplier<Object> any = () -> randomBoolean() ? randomInt() : randomFrom(Integer.MIN_VALUE, Integer.MAX_VALUE, 0, -1, 1);
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.INT, any, List.of(MIN_INT, MAX_INT));
        }
    }

    /** Values small enough that sums do not overflow, so the sums are real numbers and not all null. */
    public void testLongSmall() {
        final Supplier<Object> small = () -> randomLongBetween(-1_000_000_000L, 1_000_000_000L);
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.LONG, small, List.of(MIN_LONG, MAX_LONG, SUM_LONG));
        }
    }

    /** Values anywhere in the long range, so most sums overflow and the groups that do not are the interesting ones. */
    public void testLongAnywhere() {
        final Supplier<Object> any = () -> randomBoolean() ? randomLong() : randomFrom(Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L, 1L);
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.LONG, any, List.of(MIN_LONG, MAX_LONG, SUM_LONG));
        }
    }

    public void testFloat() {
        final Supplier<Object> any = () -> switch (randomInt(5)) {
            case 0 -> Float.NaN;
            case 1 -> 0.0f;
            case 2 -> -0.0f;
            case 3 -> randomFloat() * 1e6f;
            case 4 -> -randomFloat() * 1e6f;
            case 5 -> randomFrom(Float.MAX_VALUE, -Float.MAX_VALUE, Float.MIN_VALUE);
            default -> throw new AssertionError();
        };
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.FLOAT, any, List.of(MIN_FLOAT, MAX_FLOAT, SUM_FLOAT));
        }
    }

    /** {@code NaN}, infinities and both zeros, which the minimum, the maximum and the compensated sum treat apart. */
    public void testDoubleSpecialValues() {
        final Supplier<Object> any = () -> switch (randomInt(7)) {
            case 0 -> Double.NaN;
            case 1 -> 0.0;
            case 2 -> -0.0;
            case 3 -> Double.POSITIVE_INFINITY;
            case 4 -> Double.NEGATIVE_INFINITY;
            case 5, 6 -> randomDoubleBetween(-1e6, 1e6, true);
            case 7 -> randomFrom(Double.MAX_VALUE, -Double.MAX_VALUE, Double.MIN_VALUE);
            default -> throw new AssertionError();
        };
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.DOUBLE, any, List.of(MIN_DOUBLE, MAX_DOUBLE, MIN_NON_FINITE, MAX_NON_FINITE, SUM_DOUBLE));
        }
    }

    /** Whole numbers, which every kind of sum, the lossy one included, adds exactly. */
    public void testDoubleWholeNumbers() {
        final Supplier<Object> whole = () -> (double) randomLongBetween(-1_000_000L, 1_000_000L);
        for (Shape shape : Shape.values()) {
            check(shape, ElementType.DOUBLE, whole, List.of(MIN_DOUBLE, MAX_DOUBLE, SUM_DOUBLE, LOSSY_SUM_DOUBLE));
        }
    }

    /**
     * The sum of a group has to overflow at the same value as when every value is added in turn: the state is {@code MAX - 5}
     * and a run of {@code +10, -10} follows. A run total of 0 would not overflow, a row by row sum does.
     */
    public void testSumLongOverflowsAtTheSameValue() {
        final long[] longs = new long[40];
        Arrays.fill(longs, 0);
        longs[0] = Long.MAX_VALUE - 5;
        final int[] keys = new int[longs.length];
        Arrays.fill(keys, 7);
        // The first group is [MAX - 5, +10, -10 ...] so its running sum overflows at the +10, though the run totals MAX - 5.
        longs[1] = 10;
        longs[2] = -10;
        final Object[] values = Arrays.stream(longs).boxed().toArray();
        final List<Object[]> pages = new ArrayList<>();
        pages.add(values);
        assertThat(read(ElementType.LONG, List.of(keys), pages, List.of(SUM_LONG)), equalTo(Map.of(7, Arrays.asList((Object) null))));
        assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
        // the run is replayed row by row, which is what reports the overflow. The text of the exception itself is not
        // asserted: once addExact is compiled the JVM may throw it without its message, which only changes the second warning.
        assertThat(warnings(), hasItem(containsString("treating result as null")));
    }

    /** A group that failed in a run stays failed for the runs that follow, in the page and in the next ones. */
    public void testSumLongFailureSticks() {
        final int[] keys = new int[24];
        final Object[] values = new Object[24];
        for (int row = 0; row < keys.length; row++) {
            keys[row] = row / 8;
            values[row] = row < 8 ? (row == 3 ? Long.MAX_VALUE : 1L) : (long) row;
        }
        values[2] = 1L;
        final Object[] second = new Object[24];
        for (int row = 0; row < second.length; row++) {
            second[row] = 1L;
        }
        // Group 0 holds MAX_VALUE and then four more ones in the first page: it overflows and must not recover
        assertThat(
            read(ElementType.LONG, List.of(keys, keys.clone()), List.of(values, second), List.of(SUM_LONG)),
            equalTo(
                Map.of(
                    0,
                    Arrays.asList((Object) null),
                    1,
                    Arrays.asList((Object) (8L + 9 + 10 + 11 + 12 + 13 + 14 + 15 + 8)),
                    2,
                    Arrays.asList((Object) (16L + 17 + 18 + 19 + 20 + 21 + 22 + 23 + 8))
                )
            )
        );
        assertThat(warnings(), hasItem(containsString("treating result as null")));
    }

    /** The order of the rows decides which zero the non finite minimum keeps, so the run must fold its rows in order. */
    public void testNonFiniteMinKeepsTheFirstZero() {
        final int[] keys = new int[8];
        final Object[] values = new Object[8];
        for (int row = 0; row < 8; row++) {
            values[row] = row % 2 == 0 ? 0.0 : -0.0;
        }
        final Map<Integer, List<Object>> result = read(
            ElementType.DOUBLE,
            List.of(keys),
            List.<Object[]>of(values),
            List.of(MIN_NON_FINITE, MAX_NON_FINITE)
        );
        assertThat(Double.doubleToRawLongBits((Double) result.get(0).get(0)), equalTo(Double.doubleToRawLongBits(0.0)));
        assertThat(Double.doubleToRawLongBits((Double) result.get(0).get(1)), equalTo(Double.doubleToRawLongBits(0.0)));
    }

    /**
     * The minimum and the maximum of a run may be its first or its last value, which random values almost never are in a long
     * run. Three groups of eight rows: ascending values, descending values and a middle value with the extremes at both ends.
     */
    public void testExtremesAtTheEndsOfRuns() {
        final int[] keys = new int[24];
        final long[] order = new long[24];
        for (int row = 0; row < 24; row++) {
            keys[row] = row / 8;
            final int i = row % 8;
            order[row] = switch (row / 8) {
                case 0 -> i;
                case 1 -> 7 - i;
                case 2 -> i == 0 || i == 7 ? (i == 0 ? -100 : 100) : 10 + i;
                default -> throw new AssertionError();
            };
        }
        final Map<ElementType, List<Agg>> aggs = Map.of(
            ElementType.INT,
            List.of(MIN_INT, MAX_INT),
            ElementType.LONG,
            List.of(MIN_LONG, MAX_LONG, SUM_LONG),
            ElementType.FLOAT,
            List.of(MIN_FLOAT, MAX_FLOAT, SUM_FLOAT),
            ElementType.DOUBLE,
            List.of(MIN_DOUBLE, MAX_DOUBLE, MIN_NON_FINITE, MAX_NON_FINITE, SUM_DOUBLE, LOSSY_SUM_DOUBLE)
        );
        for (ElementType type : List.of(ElementType.INT, ElementType.LONG, ElementType.FLOAT, ElementType.DOUBLE)) {
            final Object[] values = new Object[24];
            for (int row = 0; row < 24; row++) {
                values[row] = switch (type) {
                    case INT -> (int) order[row];
                    case LONG -> order[row];
                    case FLOAT -> (float) order[row];
                    case DOUBLE -> (double) order[row];
                    default -> throw new AssertionError();
                };
            }
            assertThat(
                "type " + type,
                read(type, List.of(keys), List.<Object[]>of(values), aggs.get(type)),
                equalTo(expected(List.of(keys), List.<Object[]>of(values), aggs.get(type)))
            );
            assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
        }
    }

    /**
     * A big value, many small ones and the big value negated: a plain sum loses every small value, the compensated one keeps
     * them. A run that dropped the compensation would give the plain sum, which the random values do not tell apart.
     */
    public void testCompensationKeepsSmallValues() {
        final int rows = 40;
        final int[] keys = new int[rows];
        final Object[] doubles = new Object[rows];
        final Object[] floats = new Object[rows];
        for (int row = 0; row < rows; row++) {
            doubles[row] = row == 0 ? 1e16 : row == rows - 1 ? -1e16 : 1.0;
            floats[row] = row == 0 ? 1e16f : row == rows - 1 ? -1e16f : 3.0f;
        }
        for (Object[] values : List.of(doubles, floats)) {
            final ElementType type = values == doubles ? ElementType.DOUBLE : ElementType.FLOAT;
            final Agg sum = type == ElementType.DOUBLE ? SUM_DOUBLE : SUM_FLOAT;
            final double plain = Arrays.stream(values).mapToDouble(v -> ((Number) v).doubleValue()).reduce(0, Double::sum);
            final Object result = read(type, List.of(keys), List.<Object[]>of(values), List.of(sum)).get(0).get(0);
            assertThat(type.toString(), result, equalTo(sum.reference().apply(Arrays.asList(values))));
            assertNotEquals("the fixture must tell a compensated sum from a plain one", plain, ((Number) result).doubleValue(), 0.0);
        }
    }

    /**
     * The correction of a compensated sum is state of the group: a group that appears in two runs of one page must carry it from
     * the first run into the second. The big value and half of the small ones are in the first run and the rest, with the
     * negated big value, in the second, so a run that did not save its correction gives a different total.
     */
    public void testCompensationCarriesAcrossRuns() {
        final int rows = 24;
        final int[] keys = new int[rows];
        final Object[] doubles = new Object[rows];
        final Object[] floats = new Object[rows];
        for (int row = 0; row < rows; row++) {
            keys[row] = (row / 8) == 1 ? 1 : 0;
            final boolean first = row == 0;
            final boolean last = row == rows - 1;
            doubles[row] = first ? 1e16 : last ? -1e16 : 1.0;
            floats[row] = first ? 1e16f : last ? -1e16f : 3.0f;
        }
        for (Object[] values : List.of(doubles, floats)) {
            final ElementType type = values == doubles ? ElementType.DOUBLE : ElementType.FLOAT;
            final Agg sum = type == ElementType.DOUBLE ? SUM_DOUBLE : SUM_FLOAT;
            final Map<Integer, List<Object>> expected = expected(List.of(keys), List.<Object[]>of(values), List.of(sum));
            assertThat(type.toString(), read(type, List.of(keys), List.<Object[]>of(values), List.of(sum)), equalTo(expected));
            assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
            final double plain = IntStream.range(0, rows)
                .filter(row -> keys[row] == 0)
                .mapToDouble(row -> ((Number) values[row]).doubleValue())
                .reduce(0, Double::sum);
            assertNotEquals("the fixture must tell a compensated sum from a plain one", plain, (Double) expected.get(0).get(0), 0.0);
        }
    }

    /**
     * The lossy sum of a run starts from the group's current sum, as the row by row path does. A group that holds
     * {@code -MAX_VALUE} and then meets a run of two {@code MAX_VALUE} ends at {@code MAX_VALUE}, where a run summed from zero
     * first would overflow to infinity.
     */
    public void testLossySumStartsFromTheGroupsSum() {
        final int[] keys = new int[15];
        final Object[] values = new Object[15];
        for (int row = 0; row < 15; row++) {
            keys[row] = row / 5 == 1 ? 1 : 0;
            values[row] = row == 0 ? -Double.MAX_VALUE : row == 10 || row == 11 ? Double.MAX_VALUE : row / 5 == 1 ? 1.0 : 0.0;
        }
        // the sum in row order, which is what the row by row path computes
        double expected = 0.0;
        for (int row = 0; row < 15; row++) {
            if (keys[row] == 0) {
                expected += (Double) values[row];
            }
        }
        assertThat(expected, equalTo(Double.MAX_VALUE));
        final Map<Integer, List<Object>> result = read(
            ElementType.DOUBLE,
            List.of(keys),
            List.<Object[]>of(values),
            List.of(LOSSY_SUM_DOUBLE)
        );
        assertThat(result.get(0), equalTo(Arrays.asList((Object) Double.MAX_VALUE)));
        assertThat(result.get(1), equalTo(Arrays.asList((Object) 5.0)));
        assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
    }

    /**
     * A page that is one run keeps the subtotal of the page, as a page of one group did before runs. The group already holds
     * {@code MAX_VALUE} and the next page is {@code MAX_VALUE, -MAX_VALUE}, whose subtotal is zero: adding the values to the
     * group one by one would overflow to infinity on the first, where the subtotal leaves it finite.
     */
    public void testLossySumOfASingleRunPageKeepsItsSubtotal() {
        final int[] keys = new int[5];
        final Object[] first = { Double.MAX_VALUE, 0.0, 0.0, 0.0, 0.0 };
        final Object[] second = { Double.MAX_VALUE, -Double.MAX_VALUE, 0.0, 0.0, 0.0 };
        final Map<Integer, List<Object>> result = read(
            ElementType.DOUBLE,
            List.of(keys, keys.clone()),
            List.of(first, second),
            List.of(LOSSY_SUM_DOUBLE)
        );
        assertThat(result.get(0), equalTo(Arrays.asList((Object) Double.MAX_VALUE)));
        assertThat(hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
    }

    private void check(Shape shape, ElementType type, Supplier<Object> value, List<Agg> aggs) {
        final List<int[]> keys = new ArrayList<>();
        final List<Object[]> values = new ArrayList<>();
        final int pages = shape == Shape.ONE_GROUP || shape == Shape.GROUP_IN_SEVERAL_RUNS ? between(1, 3) : between(2, 5);
        int key = 0;
        int left = 0;
        for (int page = 0; page < pages; page++) {
            final int[] pageKeys = switch (shape) {
                case RUNS_ACROSS_PAGES, RUNS_WITH_MISSING_VALUES -> new int[between(3_000, 6_000)];
                case GROUP_IN_SEVERAL_RUNS -> new int[30];
                case ONE_GROUP -> new int[between(4, 600)];
                case NEARLY_UNIQUE, UNSORTED -> new int[between(1, 3_000)];
            };
            for (int row = 0; row < pageKeys.length; row++) {
                switch (shape) {
                    case RUNS_ACROSS_PAGES, RUNS_WITH_MISSING_VALUES -> {
                        if (left == 0) {
                            key += between(1, 5);
                            left = between(100, 4_000);
                        }
                        left--;
                        pageKeys[row] = key;
                    }
                    case GROUP_IN_SEVERAL_RUNS -> pageKeys[row] = new int[] { 1, 2, 1, 3, 2, 1 }[row / 5];
                    case ONE_GROUP -> pageKeys[row] = 42;
                    case NEARLY_UNIQUE -> {
                        key += randomIntBetween(0, 1);
                        pageKeys[row] = key;
                    }
                    case UNSORTED -> pageKeys[row] = randomIntBetween(0, 30);
                }
            }
            final Object[] pageValues = new Object[pageKeys.length];
            for (int row = 0; row < pageValues.length; row++) {
                pageValues[row] = shape == Shape.RUNS_WITH_MISSING_VALUES && randomInt(5) == 0 ? null : value.get();
            }
            keys.add(pageKeys);
            values.add(pageValues);
        }
        assertThat("shape " + shape, read(type, keys, values, aggs), equalTo(expected(keys, values, aggs)));
        if (shape.usesRuns()) {
            assertThat("shape " + shape, hashDescription, matchesPattern(".*runPages=[1-9][0-9]*.*"));
        }
    }

    /** Per key, the reference result of every aggregation over the key's non null values in row order, null when it has none. */
    private static Map<Integer, List<Object>> expected(List<int[]> keys, List<Object[]> values, List<Agg> aggs) {
        final Map<Integer, List<Object>> byKey = new TreeMap<>();
        for (int page = 0; page < keys.size(); page++) {
            for (int row = 0; row < keys.get(page).length; row++) {
                final List<Object> group = byKey.computeIfAbsent(keys.get(page)[row], k -> new ArrayList<>());
                if (values.get(page)[row] != null) {
                    group.add(values.get(page)[row]);
                }
            }
        }
        final Map<Integer, List<Object>> result = new TreeMap<>();
        byKey.forEach((key, group) -> {
            final List<Object> row = new ArrayList<>();
            for (Agg agg : aggs) {
                row.add(group.isEmpty() ? null : agg.reference().apply(group));
            }
            result.put(key, row);
        });
        return result;
    }

    /** The description of the operator after the last {@link #read}, which includes the counters of its hash. */
    private String hashDescription;

    /** The context of the last {@link #read}, whose warnings {@link #warnings()} returns. */
    private DriverContext lastDriverContext;

    /** The warnings the aggregators registered during the last {@link #read}, for example a long overflow. */
    private List<String> warnings() {
        if (lastDriverContext.isFinished() == false) {
            lastDriverContext.finish();
        }
        return lastDriverContext.warnings();
    }

    private Map<Integer, List<Object>> read(ElementType type, List<int[]> keys, List<Object[]> values, List<Agg> aggs) {
        final DriverContext driverContext = new DriverContext(blockFactory().bigArrays(), blockFactory(), null);
        lastDriverContext = driverContext;
        final AggregatorMode mode = AggregatorMode.SINGLE;
        final List<GroupingAggregator.Factory> factories = new ArrayList<>();
        for (Agg agg : aggs) {
            factories.add(agg.supplier().apply(mode).groupingAggregatorFactory(mode, List.of(1)));
        }
        final Map<Integer, List<Object>> result = new TreeMap<>();
        try (
            Operator operator = HashAggregationOperatorTests.randomBuilder()
                .groups(List.of(new BlockHash.GroupSpec(0, ElementType.INT)))
                .mode(mode)
                .aggregators(factories)
                .build()
                .get(driverContext)
        ) {
            for (int page = 0; page < keys.size(); page++) {
                operator.addInput(page(driverContext, type, keys.get(page), values.get(page)));
            }
            hashDescription = operator.toString();
            operator.finish();
            Page out;
            while ((out = operator.getOutput()) != null) {
                try {
                    final IntBlock keyBlock = out.getBlock(0);
                    for (int p = 0; p < out.getPositionCount(); p++) {
                        final List<Object> row = new ArrayList<>();
                        for (int agg = 0; agg < aggs.size(); agg++) {
                            row.add(BlockUtils.toJavaObject(out.getBlock(1 + agg), p));
                        }
                        assertNull("a group read twice", result.put(keyBlock.getInt(keyBlock.getFirstValueIndex(p)), row));
                    }
                } finally {
                    out.releaseBlocks();
                }
            }
        }
        return result;
    }

    /** A page whose values are a vector when none is missing, as the loaders hand them over, and a block with nulls otherwise. */
    private Page page(DriverContext driverContext, ElementType type, int[] keys, Object[] values) {
        final Block keyBlock = driverContext.blockFactory().newIntArrayVector(keys.clone(), keys.length).asBlock();
        final boolean anyNull = Arrays.stream(values).anyMatch(v -> v == null);
        final int n = values.length;
        final Block valueBlock;
        switch (type) {
            case INT -> {
                if (anyNull) {
                    try (IntBlock.Builder b = driverContext.blockFactory().newIntBlockBuilder(n)) {
                        for (Object v : values) {
                            if (v == null) {
                                b.appendNull();
                            } else {
                                b.appendInt((Integer) v);
                            }
                        }
                        valueBlock = b.build();
                    }
                } else {
                    valueBlock = driverContext.blockFactory()
                        .newIntArrayVector(Arrays.stream(values).mapToInt(v -> (Integer) v).toArray(), n)
                        .asBlock();
                }
            }
            case LONG -> {
                if (anyNull) {
                    try (LongBlock.Builder b = driverContext.blockFactory().newLongBlockBuilder(n)) {
                        for (Object v : values) {
                            if (v == null) {
                                b.appendNull();
                            } else {
                                b.appendLong((Long) v);
                            }
                        }
                        valueBlock = b.build();
                    }
                } else {
                    valueBlock = driverContext.blockFactory()
                        .newLongArrayVector(Arrays.stream(values).mapToLong(v -> (Long) v).toArray(), n)
                        .asBlock();
                }
            }
            case FLOAT -> {
                if (anyNull) {
                    try (FloatBlock.Builder b = driverContext.blockFactory().newFloatBlockBuilder(n)) {
                        for (Object v : values) {
                            if (v == null) {
                                b.appendNull();
                            } else {
                                b.appendFloat((Float) v);
                            }
                        }
                        valueBlock = b.build();
                    }
                } else {
                    final float[] plain = new float[n];
                    for (int i = 0; i < n; i++) {
                        plain[i] = (Float) values[i];
                    }
                    valueBlock = driverContext.blockFactory().newFloatArrayVector(plain, n).asBlock();
                }
            }
            case DOUBLE -> {
                if (anyNull) {
                    try (DoubleBlock.Builder b = driverContext.blockFactory().newDoubleBlockBuilder(n)) {
                        for (Object v : values) {
                            if (v == null) {
                                b.appendNull();
                            } else {
                                b.appendDouble((Double) v);
                            }
                        }
                        valueBlock = b.build();
                    }
                } else {
                    valueBlock = driverContext.blockFactory()
                        .newDoubleArrayVector(Arrays.stream(values).mapToDouble(v -> (Double) v).toArray(), n)
                        .asBlock();
                }
            }
            default -> throw new IllegalArgumentException("unsupported type " + type);
        }
        return new Page(keyBlock, valueBlock);
    }
}
