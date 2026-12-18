/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.CountDistinctDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.FilteredAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBigArrayBlock;
import org.elasticsearch.compute.data.LongBigArrayVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.AggregationOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.IntUnaryOperator;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * Benchmark for many different kinds of aggregator and groupings.
 */
@Warmup(iterations = 5)
@Measurement(iterations = 7)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
public class AggregatorBenchmark {
    static final int BLOCK_LENGTH = 8 * 1024;
    private static final int OP_COUNT = 1024;
    private static final int GROUPS = 5;
    private static final int TOP_N_LIMIT = 3;

    static {
        BenchmarkLogging.configure();
    }

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static final String LONGS = "longs";
    private static final String INTS = "ints";
    private static final String DOUBLES = "doubles";
    private static final String BOOLEANS = "booleans";
    private static final String BYTES_REFS = "bytes_refs";
    private static final String ORDINALS = "ordinals";
    /**
     * Dense ordinals over a dictionary a quarter the size of the page, of which only {@link #GROUPS} entries are referenced.
     */
    private static final String PADDED_ORDINALS = "padded_" + ORDINALS;
    /**
     * Ordinals referencing {@link #GROUPS} entries of a dictionary four times the size of the page, so the page isn't dense.
     */
    private static final String SPARSE_ORDINALS = "sparse_" + ORDINALS;
    /**
     * Each row references its own entry of a dictionary four times the size of the page, so the page isn't dense and no
     * ordinal repeats, while the referenced entries hold only {@link #GROUPS} values. Measures giving up on such a page
     * after a bounded scan and falling back to per-row hashing; the small hash keeps that fallback cheap, so the
     * overhead shows. It does not exercise hash growth.
     */
    private static final String UNIQUE_ORDINALS = "unique_" + ORDINALS;
    private static final String NULLS_AS_LONGS = "nulls_as_longs";
    private static final String TWO_LONGS = "two_" + LONGS;
    private static final String TWO_BYTES_REFS = "two_" + BYTES_REFS;
    private static final String TWO_ORDINALS = "two_" + ORDINALS;
    private static final String LONGS_AND_BYTES_REFS = LONGS + "_and_" + BYTES_REFS;
    private static final String LONGS_AND_ORDINALS = LONGS + "_and_" + ORDINALS;
    private static final String LONGS_AND_PADDED_ORDINALS = LONGS + "_and_" + PADDED_ORDINALS;
    private static final String LONGS_AND_SPARSE_ORDINALS = LONGS + "_and_" + SPARSE_ORDINALS;
    private static final String LONGS_AND_UNIQUE_ORDINALS = LONGS + "_and_" + UNIQUE_ORDINALS;
    private static final String TWO_LONGS_AND_BYTES_REFS = "two_" + LONGS + "_and_" + BYTES_REFS;
    private static final String TOP_N_LONGS = "top_n_" + LONGS;

    private static final String VECTOR_DOUBLES = "vector_doubles";
    private static final String HALF_NULL_DOUBLES = "half_null_doubles";
    private static final String VECTOR_LONGS = "vector_" + LONGS;
    private static final String HALF_NULL_LONGS = "half_null_" + LONGS;
    private static final String BIG_ARRAY_HALF_NULL_LONGS = "big_array_half_null_" + LONGS;
    private static final String BIG_ARRAY_VECTOR_LONGS = "big_array_vector_" + LONGS;
    private static final String MULTIVALUED_LONGS = "multivalued";

    private static final String AVG = "avg";
    private static final String COUNT = "count";
    private static final String COUNT_DISTINCT = "count_distinct";
    private static final String MIN = "min";
    private static final String MAX = "max";
    private static final String SUM = "sum";

    private static final String NONE = "none";

    private static final String CONSTANT_TRUE = "constant_true";
    private static final String ALL_TRUE = "all_true";
    private static final String HALF_TRUE = "half_true";
    private static final String CONSTANT_FALSE = "constant_false";

    static {
        // Smoke test all the expected values and force loading subclasses more like prod
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String grouping : Utils.possibleValues(AggregatorBenchmark.class, "grouping")) {
            for (String op : Utils.possibleValues(AggregatorBenchmark.class, "op")) {
                for (String blockType : Utils.possibleValues(AggregatorBenchmark.class, "blockType")) {
                    for (String filter : Utils.possibleValues(AggregatorBenchmark.class, "filter")) {
                        run(grouping, op, blockType, filter, 10);
                    }
                }
            }
        }
    }

    @Param(
        {
            NONE,
            LONGS,
            INTS,
            DOUBLES,
            BOOLEANS,
            BYTES_REFS,
            ORDINALS,
            PADDED_ORDINALS,
            SPARSE_ORDINALS,
            UNIQUE_ORDINALS,
            NULLS_AS_LONGS,
            TWO_LONGS,
            TWO_BYTES_REFS,
            TWO_ORDINALS,
            LONGS_AND_BYTES_REFS,
            LONGS_AND_ORDINALS,
            LONGS_AND_PADDED_ORDINALS,
            LONGS_AND_SPARSE_ORDINALS,
            LONGS_AND_UNIQUE_ORDINALS,
            TWO_LONGS_AND_BYTES_REFS,
            TOP_N_LONGS }
    )
    public String grouping;

    @Param({ COUNT, COUNT_DISTINCT, MIN, MAX, SUM })
    public String op;

    @Param(
        {
            VECTOR_LONGS,
            HALF_NULL_LONGS,
            BIG_ARRAY_VECTOR_LONGS,
            BIG_ARRAY_HALF_NULL_LONGS,
            VECTOR_DOUBLES,
            HALF_NULL_DOUBLES,
            NULLS_AS_LONGS }
    )
    public String blockType;

    @Param({ NONE, CONSTANT_TRUE, ALL_TRUE, HALF_TRUE, CONSTANT_FALSE })
    public String filter;

    private static Operator operator(DriverContext driverContext, String grouping, String op, String dataType, String filter) {
        if (grouping.equals(NONE)) {
            return new AggregationOperator(
                List.of(supplier(op, dataType, filter).aggregatorFactory(AggregatorMode.SINGLE, List.of(0)).apply(driverContext)),
                driverContext
            );
        }
        List<BlockHash.GroupSpec> groups = switch (grouping) {
            case LONGS, NULLS_AS_LONGS -> List.of(new BlockHash.GroupSpec(0, ElementType.LONG));
            case INTS -> List.of(new BlockHash.GroupSpec(0, ElementType.INT));
            case DOUBLES -> List.of(new BlockHash.GroupSpec(0, ElementType.DOUBLE));
            case BOOLEANS -> List.of(new BlockHash.GroupSpec(0, ElementType.BOOLEAN));
            case BYTES_REFS, ORDINALS, PADDED_ORDINALS, SPARSE_ORDINALS, UNIQUE_ORDINALS -> List.of(
                new BlockHash.GroupSpec(0, ElementType.BYTES_REF)
            );
            case TWO_LONGS -> List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.LONG));
            case TWO_BYTES_REFS, TWO_ORDINALS -> List.of(
                new BlockHash.GroupSpec(0, ElementType.BYTES_REF),
                new BlockHash.GroupSpec(1, ElementType.BYTES_REF)
            );
            case LONGS_AND_BYTES_REFS, LONGS_AND_ORDINALS, LONGS_AND_PADDED_ORDINALS, LONGS_AND_SPARSE_ORDINALS,
                LONGS_AND_UNIQUE_ORDINALS -> List.of(
                    new BlockHash.GroupSpec(0, ElementType.LONG),
                    new BlockHash.GroupSpec(1, ElementType.BYTES_REF)
                );
            case TWO_LONGS_AND_BYTES_REFS -> List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.LONG),
                new BlockHash.GroupSpec(2, ElementType.BYTES_REF)
            );
            case TOP_N_LONGS -> List.of(
                new BlockHash.GroupSpec(
                    0,
                    ElementType.LONG,
                    null,
                    new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, true, true)), TOP_N_LIMIT)
                )
            );
            default -> throw new IllegalArgumentException("unsupported grouping [" + grouping + "]");
        };

        return new HashAggregationOperator.Builder().mode(AggregatorMode.SINGLE)
            .aggregators(List.of(supplier(op, dataType, filter).groupingAggregatorFactory(AggregatorMode.SINGLE, List.of(groups.size()))))
            .groups(groups)
            .build()
            .get(driverContext);
    }

    private static AggregatorFunctionSupplier supplier(String op, String dataType, String filter) {
        return filtered(switch (op) {
            case COUNT -> CountAggregatorFunction.supplier();
            case COUNT_DISTINCT -> switch (dataType) {
                case LONGS -> new CountDistinctLongAggregatorFunctionSupplier(3000);
                case DOUBLES -> new CountDistinctDoubleAggregatorFunctionSupplier(3000);
                default -> throw new IllegalArgumentException("unsupported data type [" + dataType + "]");
            };
            case MAX -> switch (dataType) {
                case LONGS -> new MaxLongAggregatorFunctionSupplier();
                case DOUBLES -> new MaxDoubleAggregatorFunctionSupplier();
                default -> throw new IllegalArgumentException("unsupported data type [" + dataType + "]");
            };
            case MIN -> switch (dataType) {
                case LONGS -> new MinLongAggregatorFunctionSupplier();
                case DOUBLES -> new MinDoubleAggregatorFunctionSupplier();
                default -> throw new IllegalArgumentException("unsupported data type [" + dataType + "]");
            };
            case SUM -> switch (dataType) {
                case LONGS -> new SumLongAggregatorFunctionSupplier(Source.EMPTY);
                case DOUBLES -> new SumDoubleAggregatorFunctionSupplier();
                default -> throw new IllegalArgumentException("unsupported data type [" + dataType + "]");
            };
            default -> throw new IllegalArgumentException("unsupported op [" + op + "]");
        }, filter);
    }

    private static void checkExpected(
        String grouping,
        String op,
        String blockType,
        String filter,
        String dataType,
        Page page,
        int opCount
    ) {
        if (filter.equals(CONSTANT_FALSE) || filter.equals(HALF_TRUE)) {
            // We don't verify these because it's hard to get the right answer.
            return;
        }
        String prefix = String.format("[%s][%s][%s] ", grouping, op, blockType);
        if (grouping.equals(NONE)) {
            checkUngrouped(prefix, op, dataType, blockType, page.getBlock(0), opCount);
            return;
        }
        if (grouping.equals(NULLS_AS_LONGS)) {
            if (blockType.startsWith("nulls") == false) {
                checkGroupingBlock(prefix, NULLS_AS_LONGS, page.getBlock(0));
                checkUngrouped(prefix, op, dataType, blockType, page.getBlock(page.getBlockCount() - 1), opCount);
            }
            return;
        }
        checkGrouped(prefix, grouping, op, dataType, blockType, page, opCount);
    }

    private static void checkGrouped(String prefix, String grouping, String op, String dataType, String blockType, Page page, int opCount) {
        switch (grouping) {
            case TWO_LONGS -> {
                checkGroupingBlock(prefix, LONGS, page.getBlock(0));
                checkGroupingBlock(prefix, LONGS, page.getBlock(1));
            }
            case TWO_BYTES_REFS, TWO_ORDINALS -> {
                checkGroupingBlock(prefix, BYTES_REFS, page.getBlock(0));
                checkGroupingBlock(prefix, BYTES_REFS, page.getBlock(1));
            }
            case LONGS_AND_BYTES_REFS, LONGS_AND_ORDINALS, LONGS_AND_PADDED_ORDINALS, LONGS_AND_SPARSE_ORDINALS,
                LONGS_AND_UNIQUE_ORDINALS -> {
                checkGroupingBlock(prefix, LONGS, page.getBlock(0));
                checkGroupingBlock(prefix, BYTES_REFS, page.getBlock(1));
            }
            case TWO_LONGS_AND_BYTES_REFS -> {
                checkGroupingBlock(prefix, LONGS, page.getBlock(0));
                checkGroupingBlock(prefix, LONGS, page.getBlock(1));
                checkGroupingBlock(prefix, BYTES_REFS, page.getBlock(2));
            }
            default -> checkGroupingBlock(prefix, grouping, page.getBlock(0));
        }
        Block values = page.getBlock(page.getBlockCount() - 1);
        int groups = switch (grouping) {
            case BOOLEANS -> 2;
            default -> GROUPS;
        };
        int availableGroups = switch (grouping) {
            case TOP_N_LONGS -> TOP_N_LIMIT;
            default -> groups;
        };
        switch (op) {
            case AVG -> {
                DoubleBlock dValues = (DoubleBlock) values;
                for (int g = 0; g < availableGroups; g++) {
                    long group = g;
                    long sum = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).sum();
                    long count = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).count();
                    double expected = (double) sum / count;
                    if (dValues.getDouble(g) != expected) {
                        throw new AssertionError(prefix + "expected [" + expected + "] but was [" + dValues.getDouble(g) + "]");
                    }
                }
            }
            case COUNT -> {
                LongBlock lValues = (LongBlock) values;
                for (int g = 0; g < availableGroups; g++) {
                    long group = g;
                    long expected = blockType.startsWith("nulls")
                        ? 0
                        : LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).count() * opCount;
                    if (lValues.getLong(g) != expected) {
                        throw new AssertionError(prefix + "expected [" + expected + "] but was [" + lValues.getLong(g) + "]");
                    }
                }
            }
            case COUNT_DISTINCT -> {
                LongBlock lValues = (LongBlock) values;
                for (int g = 0; g < availableGroups; g++) {
                    long group = g;
                    if (blockType.startsWith("nulls")) {
                        if (lValues.getLong(g) != 0) {
                            throw new AssertionError(prefix + "expected [0] but was [" + lValues.getLong(g) + "]");
                        }
                        continue;
                    }
                    long expected = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).distinct().count();
                    long count = lValues.getLong(g);
                    // count should be within 10% from the expected value
                    if (count < expected * 0.9 || count > expected * 1.1) {
                        throw new AssertionError(prefix + "expected [" + expected + "] but was [" + count + "]");
                    }
                }
            }
            case MIN -> {
                if (blockType.startsWith("nulls")) {
                    if (values.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    break;
                }
                switch (dataType) {
                    case LONGS -> {
                        LongBlock lValues = (LongBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            if (lValues.getLong(g) != (long) g) {
                                throw new AssertionError(prefix + "expected [" + g + "] but was [" + lValues.getLong(g) + "]");
                            }
                        }
                    }
                    case DOUBLES -> {
                        DoubleBlock dValues = (DoubleBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            if (dValues.getDouble(g) != (long) g) {
                                throw new AssertionError(prefix + "expected [" + g + "] but was [" + dValues.getDouble(g) + "]");
                            }
                        }
                    }
                    default -> throw new IllegalArgumentException("bad data type " + dataType);
                }
            }
            case MAX -> {
                if (blockType.startsWith("nulls")) {
                    if (values.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    break;
                }
                switch (dataType) {
                    case LONGS -> {
                        LongBlock lValues = (LongBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            long group = g;
                            long expected = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).max().getAsLong();
                            if (lValues.getLong(g) != expected) {
                                throw new AssertionError(prefix + "expected [" + expected + "] but was [" + lValues.getLong(g) + "]");
                            }
                        }
                    }
                    case DOUBLES -> {
                        DoubleBlock dValues = (DoubleBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            long group = g;
                            long expected = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).max().getAsLong();
                            if (dValues.getDouble(g) != expected) {
                                throw new AssertionError(prefix + "expected [" + expected + "] but was [" + dValues.getDouble(g) + "]");
                            }
                        }
                    }
                    default -> throw new IllegalArgumentException("bad data type " + dataType);
                }
            }
            case SUM -> {
                if (blockType.startsWith("nulls")) {
                    if (values.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    break;
                }
                switch (dataType) {
                    case LONGS -> {
                        LongBlock lValues = (LongBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            long group = g;
                            long expected = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).sum() * opCount;
                            if (lValues.getLong(g) != expected) {
                                throw new AssertionError(prefix + "expected [" + expected + "] but was [" + lValues.getLong(g) + "]");
                            }
                        }
                    }
                    case DOUBLES -> {
                        DoubleBlock dValues = (DoubleBlock) values;
                        for (int g = 0; g < availableGroups; g++) {
                            long group = g;
                            long expected = LongStream.range(0, BLOCK_LENGTH).filter(l -> l % groups == group).sum() * opCount;
                            if (dValues.getDouble(g) != expected) {
                                throw new AssertionError(prefix + "expected [" + expected + "] but was [" + dValues.getDouble(g) + "]");
                            }
                        }
                    }
                    default -> throw new IllegalArgumentException("bad data type " + dataType);
                }
            }
            default -> throw new IllegalArgumentException("bad op " + op);
        }
    }

    private static void checkGroupingBlock(String prefix, String grouping, Block block) {
        switch (grouping) {
            case LONGS -> {
                LongBlock groups = (LongBlock) block;
                for (int g = 0; g < GROUPS; g++) {
                    if (groups.getLong(g) != (long) g) {
                        throw new AssertionError(prefix + "bad group expected [" + g + "] but was [" + groups.getLong(g) + "]");
                    }
                }
            }
            case TOP_N_LONGS -> {
                LongBlock groups = (LongBlock) block;
                for (int g = 0; g < TOP_N_LIMIT; g++) {
                    if (groups.getLong(g) != (long) g) {
                        throw new AssertionError(prefix + "bad group expected [" + g + "] but was [" + groups.getLong(g) + "]");
                    }
                }
            }
            case INTS -> {
                IntBlock groups = (IntBlock) block;
                for (int g = 0; g < GROUPS; g++) {
                    if (groups.getInt(g) != g) {
                        throw new AssertionError(prefix + "bad group expected [" + g + "] but was [" + groups.getInt(g) + "]");
                    }
                }
            }
            case DOUBLES -> {
                DoubleBlock groups = (DoubleBlock) block;
                for (int g = 0; g < GROUPS; g++) {
                    if (groups.getDouble(g) != (double) g) {
                        throw new AssertionError(prefix + "bad group expected [" + (double) g + "] but was [" + groups.getDouble(g) + "]");
                    }
                }
            }
            case BOOLEANS -> {
                BooleanBlock groups = (BooleanBlock) block;
                if (groups.getBoolean(0) != false) {
                    throw new AssertionError(prefix + "bad group expected [false] but was [" + groups.getBoolean(0) + "]");
                }
                if (groups.getBoolean(1) != true) {
                    throw new AssertionError(prefix + "bad group expected [true] but was [" + groups.getBoolean(1) + "]");
                }
            }
            case BYTES_REFS, ORDINALS, PADDED_ORDINALS, SPARSE_ORDINALS, UNIQUE_ORDINALS -> {
                BytesRefBlock groups = (BytesRefBlock) block;
                for (int g = 0; g < GROUPS; g++) {
                    if (false == groups.getBytesRef(g, new BytesRef()).equals(bytesGroup(g))) {
                        throw new AssertionError(
                            prefix + "bad group expected [" + bytesGroup(g) + "] but was [" + groups.getBytesRef(g, new BytesRef()) + "]"
                        );
                    }
                }
            }
            case NULLS_AS_LONGS -> {
                if (block.areAllValuesNull() == false) {
                    throw new AssertionError(prefix + "expected all null");
                }
            }
            default -> throw new IllegalArgumentException("bad grouping [" + grouping + "]");
        }
    }

    private static void checkUngrouped(String prefix, String op, String dataType, String blockType, Block block, int opCount) {
        boolean nullInputs = blockType.startsWith("nulls");
        switch (op) {
            case AVG -> {
                DoubleBlock dBlock = (DoubleBlock) block;
                if (dBlock.getDouble(0) != (BLOCK_LENGTH - 1) / 2.0) {
                    throw new AssertionError(
                        prefix + "expected [" + ((BLOCK_LENGTH - 1) / 2.0) + "] but was [" + dBlock.getDouble(0) + "]"
                    );
                }
            }
            case COUNT -> {
                LongBlock lBlock = (LongBlock) block;
                long expected = nullInputs ? 0 : ((long) BLOCK_LENGTH * opCount);
                if (lBlock.getLong(0) != expected) {
                    throw new AssertionError(prefix + "expected [" + expected + "] but was [" + lBlock.getLong(0) + "]");
                }
            }
            case COUNT_DISTINCT -> {
                LongBlock lBlock = (LongBlock) block;
                long count = lBlock.getLong(0);
                if (nullInputs) {
                    if (count != 0) {
                        throw new AssertionError(prefix + "expected [0] but was [" + count + "]");
                    }
                    return;
                }
                // count should be within 10% from the expected value
                long expected = BLOCK_LENGTH;
                if (count < expected * 0.9 || count > expected * 1.1) {
                    throw new AssertionError(prefix + "expected [" + expected + "] but was [" + count + "]");
                }
            }
            case MIN -> {
                if (nullInputs) {
                    if (block.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    return;
                }
                long expected = 0L;
                var val = switch (dataType) {
                    case LONGS -> ((LongBlock) block).getLong(0);
                    case DOUBLES -> ((DoubleBlock) block).getDouble(0);
                    default -> throw new IllegalStateException("Unexpected aggregation type: " + dataType);
                };
                if (val != expected) {
                    throw new AssertionError(prefix + "expected [" + expected + "] but was [" + val + "]");
                }
            }
            case MAX -> {
                if (nullInputs) {
                    if (block.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    return;
                }
                long expected = BLOCK_LENGTH - 1;
                var val = switch (dataType) {
                    case LONGS -> ((LongBlock) block).getLong(0);
                    case DOUBLES -> ((DoubleBlock) block).getDouble(0);
                    default -> throw new IllegalStateException("Unexpected aggregation type: " + dataType);
                };
                if (val != expected) {
                    throw new AssertionError(prefix + "expected [" + expected + "] but was [" + val + "]");
                }
            }
            case SUM -> {
                if (nullInputs) {
                    if (block.areAllValuesNull() == false) {
                        throw new AssertionError(prefix + "expected null block");
                    }
                    return;
                }
                long expected = (BLOCK_LENGTH * (BLOCK_LENGTH - 1L)) * ((long) opCount) / 2;
                var val = switch (dataType) {
                    case LONGS -> ((LongBlock) block).getLong(0);
                    case DOUBLES -> ((DoubleBlock) block).getDouble(0);
                    default -> throw new IllegalStateException("Unexpected aggregation type: " + dataType);
                };
                if (val != expected) {
                    throw new AssertionError(prefix + "expected [" + expected + "] but was [" + val + "]");
                }
            }
            default -> throw new IllegalArgumentException("bad op " + op);
        }
    }

    private static Page page(BlockFactory blockFactory, String grouping, String blockType) {
        Block dataBlock = dataBlock(blockFactory, blockType);
        if (grouping.equals(NONE)) {
            return new Page(dataBlock);
        }
        List<Block> blocks = groupingBlocks(grouping, blockType);
        return new Page(Stream.concat(blocks.stream(), Stream.of(dataBlock)).toArray(Block[]::new));
    }

    private static Block dataBlock(BlockFactory blockFactory, String blockType) {
        return switch (blockType) {
            case VECTOR_LONGS -> blockFactory.newLongArrayVector(LongStream.range(0, BLOCK_LENGTH).toArray(), BLOCK_LENGTH).asBlock();
            case VECTOR_DOUBLES -> blockFactory.newDoubleArrayVector(
                LongStream.range(0, BLOCK_LENGTH).mapToDouble(l -> Long.valueOf(l).doubleValue()).toArray(),
                BLOCK_LENGTH
            ).asBlock();
            case MULTIVALUED_LONGS -> {
                var builder = blockFactory.newLongBlockBuilder(BLOCK_LENGTH);
                builder.beginPositionEntry();
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    builder.appendLong(i);
                    if (i % 5 == 0) {
                        builder.endPositionEntry();
                        builder.beginPositionEntry();
                    }
                }
                builder.endPositionEntry();
                yield builder.build();
            }
            case HALF_NULL_LONGS -> {
                var builder = blockFactory.newLongBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    builder.appendLong(i);
                    builder.appendNull();
                }
                yield builder.build();
            }
            case HALF_NULL_DOUBLES -> {
                var builder = blockFactory.newDoubleBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    builder.appendDouble(i);
                    builder.appendNull();
                }
                yield builder.build();
            }
            case BIG_ARRAY_VECTOR_LONGS -> {
                LongArray values = blockFactory.bigArrays().newLongArray(BLOCK_LENGTH, false);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    values.set(i, i);
                }
                yield new LongBigArrayVector(values, BLOCK_LENGTH, blockFactory).asBlock();
            }
            case BIG_ARRAY_HALF_NULL_LONGS -> {
                LongArray values = blockFactory.bigArrays().newLongArray(2 * BLOCK_LENGTH, false);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    values.set(2 * i, i);
                }
                BitSet nulls = new BitSet(2 * BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    nulls.set(2 * i + 1);
                }
                yield new LongBigArrayBlock(values, 2 * BLOCK_LENGTH, null, nulls, Block.MvOrdering.UNORDERED, blockFactory);
            }
            case NULLS_AS_LONGS -> blockFactory.newConstantNullBlock(BLOCK_LENGTH);
            default -> throw new IllegalArgumentException("bad blockType: " + blockType);
        };
    }

    private static List<Block> groupingBlocks(String grouping, String blockType) {
        return switch (grouping) {
            case TWO_LONGS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(LONGS, blockType));
            case TWO_BYTES_REFS -> List.of(groupingBlock(BYTES_REFS, blockType), groupingBlock(BYTES_REFS, blockType));
            case TWO_ORDINALS -> List.of(groupingBlock(ORDINALS, blockType), groupingBlock(ORDINALS, blockType));
            case LONGS_AND_BYTES_REFS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(BYTES_REFS, blockType));
            case LONGS_AND_ORDINALS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(ORDINALS, blockType));
            case LONGS_AND_PADDED_ORDINALS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(PADDED_ORDINALS, blockType));
            case LONGS_AND_SPARSE_ORDINALS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(SPARSE_ORDINALS, blockType));
            case LONGS_AND_UNIQUE_ORDINALS -> List.of(groupingBlock(LONGS, blockType), groupingBlock(UNIQUE_ORDINALS, blockType));
            case TWO_LONGS_AND_BYTES_REFS -> List.of(
                groupingBlock(LONGS, blockType),
                groupingBlock(LONGS, blockType),
                groupingBlock(BYTES_REFS, blockType)
            );
            default -> List.of(groupingBlock(grouping, blockType));
        };
    }

    private static Block groupingBlock(String grouping, String blockType) {
        int valuesPerGroup = switch (blockType) {
            case VECTOR_LONGS, BIG_ARRAY_VECTOR_LONGS, VECTOR_DOUBLES, NULLS_AS_LONGS -> 1;
            case HALF_NULL_LONGS, HALF_NULL_DOUBLES, BIG_ARRAY_HALF_NULL_LONGS -> 2;
            default -> throw new UnsupportedOperationException("bad grouping [" + grouping + "]");
        };
        return switch (grouping) {
            case TOP_N_LONGS, LONGS -> {
                var builder = blockFactory.newLongBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        builder.appendLong(i % GROUPS);
                    }
                }
                yield builder.build();
            }
            case INTS -> {
                var builder = blockFactory.newIntBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        builder.appendInt(i % GROUPS);
                    }
                }
                yield builder.build();
            }
            case DOUBLES -> {
                var builder = blockFactory.newDoubleBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        builder.appendDouble(i % GROUPS);
                    }
                }
                yield builder.build();
            }
            case BOOLEANS -> {
                BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        builder.appendBoolean(i % 2 == 1);
                    }
                }
                yield builder.build();
            }
            case BYTES_REFS -> {
                BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(BLOCK_LENGTH);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        builder.appendBytesRef(bytesGroup(i % GROUPS));
                    }
                }
                yield builder.build();
            }
            case ORDINALS -> {
                IntVector.Builder ordinals = blockFactory.newIntVectorBuilder(BLOCK_LENGTH * valuesPerGroup);
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    for (int v = 0; v < valuesPerGroup; v++) {
                        ordinals.appendInt(i % GROUPS);
                    }
                }
                BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(BLOCK_LENGTH * valuesPerGroup);
                for (int i = 0; i < GROUPS; i++) {
                    bytes.appendBytesRef(bytesGroup(i));
                }
                yield new OrdinalBytesRefVector(ordinals.build(), bytes.build()).asBlock();
            }
            case PADDED_ORDINALS -> spreadOrdinals(valuesPerGroup, BLOCK_LENGTH * valuesPerGroup / 4);
            case SPARSE_ORDINALS -> spreadOrdinals(valuesPerGroup, BLOCK_LENGTH * valuesPerGroup * 4);
            case UNIQUE_ORDINALS -> {
                int positions = BLOCK_LENGTH * valuesPerGroup;
                yield ordinals(
                    positions,
                    p -> p,
                    positions * 4,
                    k -> k < positions ? bytesGroup((k / valuesPerGroup) % GROUPS) : fillerEntry(k)
                );
            }
            case NULLS_AS_LONGS -> blockFactory.newConstantNullBlock(BLOCK_LENGTH * valuesPerGroup);
            default -> throw new UnsupportedOperationException("unsupported grouping [" + grouping + "]");
        };
    }

    private static BytesRef bytesGroup(int group) {
        return new BytesRef(switch (group) {
            case 0 -> "cat";
            case 1 -> "dog";
            case 2 -> "chicken";
            case 3 -> "pig";
            case 4 -> "cow";
            default -> throw new UnsupportedOperationException("can't handle [" + group + "]");
        });
    }

    private static BytesRef fillerEntry(int ord) {
        return new BytesRef("filler-" + ord);
    }

    /**
     * Ordinals referencing only {@link #GROUPS} entries, spread in increasing order over a dictionary of
     * {@code dictionarySize} otherwise unreferenced entries.
     */
    private static Block spreadOrdinals(int valuesPerGroup, int dictionarySize) {
        int step = dictionarySize / GROUPS;
        return ordinals(
            BLOCK_LENGTH * valuesPerGroup,
            p -> ((p / valuesPerGroup) % GROUPS) * step,
            dictionarySize,
            k -> k % step == 0 && k / step < GROUPS ? bytesGroup(k / step) : fillerEntry(k)
        );
    }

    private static Block ordinals(int positions, IntUnaryOperator ordinal, int dictionarySize, IntFunction<BytesRef> entry) {
        try (
            IntVector.Builder ords = blockFactory.newIntVectorBuilder(positions);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
        ) {
            for (int p = 0; p < positions; p++) {
                ords.appendInt(ordinal.applyAsInt(p));
            }
            for (int k = 0; k < dictionarySize; k++) {
                bytes.appendBytesRef(entry.apply(k));
            }
            return new OrdinalBytesRefVector(ords.build(), bytes.build()).asBlock();
        }
    }

    private static AggregatorFunctionSupplier filtered(AggregatorFunctionSupplier agg, String filter) {
        if (filter.equals(NONE)) {
            return agg;
        }
        BooleanBlock mask = mask(filter).asBlock();
        return new FilteredAggregatorFunctionSupplier(agg, context -> new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                mask.incRef();
                return mask;
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {
                mask.close();
            }
        });
    }

    private static BooleanVector mask(String filter) {
        // Usually BLOCK_LENGTH is the count of positions, but sometimes the blocks are longer
        int positionCount = BLOCK_LENGTH * 10;
        return switch (filter) {
            case CONSTANT_TRUE -> blockFactory.newConstantBooleanVector(true, positionCount);
            case ALL_TRUE -> {
                try (BooleanVector.Builder builder = blockFactory.newBooleanVectorFixedBuilder(positionCount)) {
                    for (int i = 0; i < positionCount; i++) {
                        builder.appendBoolean(true);
                    }
                    yield builder.build();
                }
            }
            case HALF_TRUE -> {
                try (BooleanVector.Builder builder = blockFactory.newBooleanVectorFixedBuilder(positionCount)) {
                    for (int i = 0; i < positionCount; i++) {
                        builder.appendBoolean(i % 2 == 0);
                    }
                    yield builder.build();
                }
            }
            case CONSTANT_FALSE -> blockFactory.newConstantBooleanVector(false, positionCount);
            default -> throw new IllegalArgumentException("unsupported filter [" + filter + "]");
        };
    }

    @Benchmark
    @OperationsPerInvocation(OP_COUNT * BLOCK_LENGTH)
    public void run() {
        run(grouping, op, blockType, filter, OP_COUNT);
    }

    private static void run(String grouping, String op, String blockType, String filter, int opCount) {
        // System.err.printf("[%s][%s][%s][%s][%s]\n", grouping, op, blockType, filter, opCount);
        String dataType = switch (blockType) {
            case VECTOR_LONGS, HALF_NULL_LONGS, BIG_ARRAY_VECTOR_LONGS, BIG_ARRAY_HALF_NULL_LONGS, NULLS_AS_LONGS -> LONGS;
            case VECTOR_DOUBLES, HALF_NULL_DOUBLES -> DOUBLES;
            default -> throw new IllegalArgumentException();
        };

        DriverContext driverContext = driverContext();
        try (Operator operator = operator(driverContext, grouping, op, dataType, filter)) {
            Page page = page(driverContext.blockFactory(), grouping, blockType);
            for (int i = 0; i < opCount; i++) {
                operator.addInput(page.shallowCopy());
            }
            operator.finish();
            checkExpected(grouping, op, blockType, filter, dataType, operator.getOutput(), opCount);
        }
    }

    static DriverContext driverContext() {
        return new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
    }
}
