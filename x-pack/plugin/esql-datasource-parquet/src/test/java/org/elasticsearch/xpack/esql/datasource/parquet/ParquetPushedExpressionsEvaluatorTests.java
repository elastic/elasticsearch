/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.DoubleArray;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.BytesRefVectorBlock;
import org.elasticsearch.compute.data.ConstantDoubleVector;
import org.elasticsearch.compute.data.ConstantIntVector;
import org.elasticsearch.compute.data.ConstantLongVector;
import org.elasticsearch.compute.data.DoubleArrayVector;
import org.elasticsearch.compute.data.DoubleBigArrayVector;
import org.elasticsearch.compute.data.DoubleVectorBlock;
import org.elasticsearch.compute.data.IntArrayVector;
import org.elasticsearch.compute.data.IntBigArrayVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVectorBlock;
import org.elasticsearch.compute.data.LongArrayVector;
import org.elasticsearch.compute.data.LongBigArrayVector;
import org.elasticsearch.compute.data.LongVectorBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

/**
 * Tests for the evaluateFilter path in {@link ParquetPushedExpressions}, which evaluates
 * pushed filter expressions against decoded block values to produce a row-survivor mask.
 */
public class ParquetPushedExpressionsEvaluatorTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    // ---- Test 1: All 6 comparison ops with LongBlock ----

    public void testComparisonOpsWithLongBlock() {
        // Block with values [10, 20, 30, 40, 50]
        long[] values = { 10L, 20L, 30L, 40L, 50L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        int rowCount = 5;
        WordMask reusable = new WordMask();

        // Equals: x == 30 -> positions [2]
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))),
            blocks,
            rowCount,
            reusable,
            new int[] { 2 }
        );

        // NotEquals: x != 30 -> positions [0, 1, 3, 4]
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new NotEquals(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))),
            blocks,
            rowCount,
            reusable,
            new int[] { 0, 1, 3, 4 }
        );

        // GreaterThan: x > 30 -> positions [3, 4]
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new GreaterThan(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))),
            blocks,
            rowCount,
            reusable,
            new int[] { 3, 4 }
        );

        // GreaterThanOrEqual: x >= 30 -> positions [2, 3, 4]
        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new GreaterThanOrEqual(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))
            ),
            blocks,
            rowCount,
            reusable,
            new int[] { 2, 3, 4 }
        );

        // LessThan: x < 30 -> positions [0, 1]
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new LessThan(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))),
            blocks,
            rowCount,
            reusable,
            new int[] { 0, 1 }
        );

        // LessThanOrEqual: x <= 30 -> positions [0, 1, 2]
        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new LessThanOrEqual(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null))
            ),
            blocks,
            rowCount,
            reusable,
            new int[] { 0, 1, 2 }
        );
    }

    // ---- Test 1b: UNSIGNED_LONG comparisons implement unsigned ordering over the encoded LongBlock ----

    /**
     * {@code UNSIGNED_LONG} blocks and literals both live in ESQL's canonical sign-flip-encoded domain (see
     * {@link ParquetColumnDecoding#encodeUnsignedLong}); this dispatch is type-blind on the block's runtime class
     * (see {@code evaluateComparison}'s {@code instanceof LongBlock} branch above), so ordinary signed
     * {@link Long#compare} over that encoded form must already implement TRUE unsigned ordering across the 2^63
     * boundary, with no {@code UNSIGNED_LONG}-specific branch needed.
     */
    public void testComparisonOpsWithUnsignedLongBlockAcrossSignBoundary() {
        // True unsigned magnitudes 2^63-2 .. 2^63+2 sign-flip-encode to -2 .. 2.
        long[] encoded = {
            ParquetColumnDecoding.encodeUnsignedLong(Long.MAX_VALUE - 1), // 2^63 - 2 -> -2
            ParquetColumnDecoding.encodeUnsignedLong(Long.MAX_VALUE),     // 2^63 - 1 -> -1
            ParquetColumnDecoding.encodeUnsignedLong(Long.MIN_VALUE),     // 2^63 -> 0
            ParquetColumnDecoding.encodeUnsignedLong(Long.MIN_VALUE + 1), // 2^63 + 1 -> 1
            ParquetColumnDecoding.encodeUnsignedLong(Long.MIN_VALUE + 2)  // 2^63 + 2 -> 2
        };
        Block block = blockFactory.newLongArrayVector(encoded, encoded.length).asBlock();
        Map<String, Block> blocks = Map.of("u", block);
        int rowCount = 5;
        WordMask reusable = new WordMask();

        long boundary = ParquetColumnDecoding.encodeUnsignedLong(Long.MIN_VALUE); // literal 2^63, encodes to 0

        // u > 2^63 -> the two truly-larger unsigned magnitudes, positions [3, 4]
        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new GreaterThan(Source.EMPTY, attr("u", DataType.UNSIGNED_LONG), lit(boundary, DataType.UNSIGNED_LONG), null))
            ),
            blocks,
            rowCount,
            reusable,
            new int[] { 3, 4 }
        );

        // u < 2^63 -> the two truly-smaller unsigned magnitudes, positions [0, 1]
        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new LessThan(Source.EMPTY, attr("u", DataType.UNSIGNED_LONG), lit(boundary, DataType.UNSIGNED_LONG), null))
            ),
            blocks,
            rowCount,
            reusable,
            new int[] { 0, 1 }
        );

        // u == 2^63 -> position [2]
        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new Equals(Source.EMPTY, attr("u", DataType.UNSIGNED_LONG), lit(boundary, DataType.UNSIGNED_LONG), null))
            ),
            blocks,
            rowCount,
            reusable,
            new int[] { 2 }
        );
    }

    // ---- Test 2: Equals across all 5 block types ----

    public void testEqualsWithIntBlock() {
        int[] values = { 1, 2, 3, 4 };
        Block block = blockFactory.newIntArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("i", block);
        WordMask reusable = new WordMask();

        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, attr("i", DataType.INTEGER), lit(3, DataType.INTEGER), null))),
            blocks,
            4,
            reusable,
            new int[] { 2 }
        );
    }

    /**
     * Mixed {@code integer < 5.5} must rewrite to {@code integer <= 5} before late-mat; truncating
     * via {@code intValue()} on 5.5 would wrongly drop the matching row at 5.
     */
    public void testIntegerLessThanDoubleKeepsFive() {
        int[] values = { 4, 5, 6 };
        Block block = blockFactory.newIntArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("i", block);
        WordMask reusable = new WordMask();

        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(
                    PushdownLiteralConversion.rewrite(
                        new LessThan(Source.EMPTY, attr("i", DataType.INTEGER), lit(5.5, DataType.DOUBLE), null)
                    )
                )
            ),
            blocks,
            3,
            reusable,
            new int[] { 0, 1 }
        );
    }

    public void testEqualsWithLongBlock() {
        long[] values = { 100L, 200L, 300L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("l", block);
        WordMask reusable = new WordMask();

        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, attr("l", DataType.LONG), lit(200L, DataType.LONG), null))),
            blocks,
            3,
            reusable,
            new int[] { 1 }
        );
    }

    public void testEqualsWithDoubleBlock() {
        double[] values = { 1.1, 2.2, 3.3 };
        Block block = blockFactory.newDoubleArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("d", block);
        WordMask reusable = new WordMask();

        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, attr("d", DataType.DOUBLE), lit(2.2, DataType.DOUBLE), null))),
            blocks,
            3,
            reusable,
            new int[] { 1 }
        );
    }

    /**
     * Late-mat double comparisons must match {@code Equals.processDoubles} and siblings: IEEE
     * operators, not {@code Double.compare}. Positions: 0=-0.0, 1=0.0, 2=1.0, 3=-1.0, 4=NaN.
     * Both zeros compare equal; NaN is unordered except {@code !=}.
     */
    public void testDoubleComparisonsMatchIeeeOperators() {
        double[] values = { -0.0, 0.0, 1.0, -1.0, Double.NaN };
        Block block = blockFactory.newDoubleArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("d", block);
        Attribute d = attr("d", DataType.DOUBLE);
        WordMask reusable = new WordMask();
        int rowCount = values.length;

        for (double bound : new double[] { 0.0, -0.0 }) {
            Literal lit = lit(bound, DataType.DOUBLE);
            // == / != / ordered vs either zero are identical under IEEE.
            assertSurvivors(pushed(new Equals(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 0, 1 });
            assertSurvivors(pushed(new NotEquals(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 2, 3, 4 });
            assertSurvivors(pushed(new LessThan(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 3 });
            assertSurvivors(pushed(new LessThanOrEqual(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 0, 1, 3 });
            assertSurvivors(pushed(new GreaterThan(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 2 });
            assertSurvivors(pushed(new GreaterThanOrEqual(Source.EMPTY, d, lit, null)), blocks, rowCount, reusable, new int[] { 0, 1, 2 });

            assertSurvivors(
                pushed(new Not(Source.EMPTY, new Equals(Source.EMPTY, d, lit, null))),
                blocks,
                rowCount,
                reusable,
                new int[] { 2, 3, 4 }
            );
            assertSurvivors(
                pushed(new Not(Source.EMPTY, new NotEquals(Source.EMPTY, d, lit, null))),
                blocks,
                rowCount,
                reusable,
                new int[] { 0, 1 }
            );
            assertSurvivors(
                pushed(new Not(Source.EMPTY, new LessThan(Source.EMPTY, d, lit, null))),
                blocks,
                rowCount,
                reusable,
                new int[] { 0, 1, 2, 4 }
            );
            assertSurvivors(
                pushed(new Not(Source.EMPTY, new GreaterThan(Source.EMPTY, d, lit, null))),
                blocks,
                rowCount,
                reusable,
                new int[] { 0, 1, 3, 4 }
            );
            assertSurvivors(
                pushed(new Not(Source.EMPTY, new GreaterThanOrEqual(Source.EMPTY, d, lit, null))),
                blocks,
                rowCount,
                reusable,
                new int[] { 3, 4 }
            );
        }

        // NaN != v is true for every v, including NaN; every ordered comparison with NaN is false.
        Literal nan = lit(Double.NaN, DataType.DOUBLE);
        assertSurvivors(pushed(new Equals(Source.EMPTY, d, nan, null)), blocks, rowCount, reusable, new int[] {});
        assertSurvivors(pushed(new NotEquals(Source.EMPTY, d, nan, null)), blocks, rowCount, reusable, new int[] { 0, 1, 2, 3, 4 });
        assertSurvivors(pushed(new GreaterThan(Source.EMPTY, d, nan, null)), blocks, rowCount, reusable, new int[] {});
        assertSurvivors(
            pushed(new Not(Source.EMPTY, new GreaterThan(Source.EMPTY, d, lit(0.0, DataType.DOUBLE), null))),
            blocks,
            rowCount,
            reusable,
            new int[] { 0, 1, 3, 4 }
        );
    }

    public void testDoubleRangeRejectsNaNSoNotKeepsIt() {
        double[] values = { -0.0, 0.0, 1.0, -1.0, Double.NaN };
        Block block = blockFactory.newDoubleArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("d", block);
        Attribute d = attr("d", DataType.DOUBLE);
        WordMask reusable = new WordMask();

        Expression range = new Range(Source.EMPTY, d, lit(0.0, DataType.DOUBLE), true, lit(1.0, DataType.DOUBLE), true, ZoneOffset.UTC);
        assertSurvivors(pushed(range), blocks, 5, reusable, new int[] { 0, 1, 2 });
        assertSurvivors(pushed(new Not(Source.EMPTY, range)), blocks, 5, reusable, new int[] { 3, 4 });
    }

    public void testDoubleInSeparatesSignedZerosMatchingEngineIn() {
        // Engine In.process still uses Double.compare, so IN (0.0, 5.0) does not keep -0.0.
        double[] values = { -0.0, 0.0, 1.0, 5.0, Double.NaN };
        Block block = blockFactory.newDoubleArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("d", block);
        Expression in = new In(Source.EMPTY, attr("d", DataType.DOUBLE), List.of(lit(0.0, DataType.DOUBLE), lit(5.0, DataType.DOUBLE)));
        assertSurvivors(pushed(in), blocks, 5, new WordMask(), new int[] { 1, 3 });
        assertSurvivors(pushed(new Not(Source.EMPTY, in)), blocks, 5, new WordMask(), new int[] { 0, 2, 4 });
    }

    private static ParquetPushedExpressions pushed(Expression expr) {
        return new ParquetPushedExpressions(List.of(expr));
    }

    public void testEqualsWithBytesRefBlock() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("foo"));
            builder.appendBytesRef(new BytesRef("bar"));
            builder.appendBytesRef(new BytesRef("baz"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            assertSurvivors(
                new ParquetPushedExpressions(
                    List.of(new Equals(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("bar"), DataType.KEYWORD), null))
                ),
                blocks,
                3,
                reusable,
                new int[] { 1 }
            );
        }
    }

    public void testEqualsWithBooleanBlock() {
        boolean[] values = { true, false, true, false };
        Block block = blockFactory.newBooleanArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("b", block);
        WordMask reusable = new WordMask();

        assertSurvivors(
            new ParquetPushedExpressions(
                List.of(new Equals(Source.EMPTY, attr("b", DataType.BOOLEAN), lit(false, DataType.BOOLEAN), null))
            ),
            blocks,
            4,
            reusable,
            new int[] { 1, 3 }
        );
    }

    // ---- Test 3: IsNull / IsNotNull ----

    public void testIsNullAndIsNotNull() {
        // Block: [10, null, 30, null, 50]
        try (var builder = blockFactory.newLongBlockBuilder(5)) {
            builder.appendLong(10L);
            builder.appendNull();
            builder.appendLong(30L);
            builder.appendNull();
            builder.appendLong(50L);
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int rowCount = 5;

            // IS NULL -> positions [1, 3]
            assertSurvivors(
                new ParquetPushedExpressions(List.of(new IsNull(Source.EMPTY, attr("x", DataType.LONG)))),
                blocks,
                rowCount,
                reusable,
                new int[] { 1, 3 }
            );

            // IS NOT NULL -> positions [0, 2, 4]
            assertSurvivors(
                new ParquetPushedExpressions(List.of(new IsNotNull(Source.EMPTY, attr("x", DataType.LONG)))),
                blocks,
                rowCount,
                reusable,
                new int[] { 0, 2, 4 }
            );
        }
    }

    // ---- Test 4: In expression ----

    public void testInExpression() {
        // Block: [1, 2, 3, 4, 5]
        long[] values = { 1L, 2L, 3L, 4L, 5L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // IN(2, 4) -> positions [1, 3]
        Expression inExpr = new In(Source.EMPTY, attr("x", DataType.LONG), List.of(lit(2L, DataType.LONG), lit(4L, DataType.LONG)));
        assertSurvivors(new ParquetPushedExpressions(List.of(inExpr)), blocks, 5, reusable, new int[] { 1, 3 });
    }

    public void testInExpressionWithNonFoldableItemsReturnsNull() {
        // When all items are non-foldable (no literal values), evaluateIn returns null
        // meaning all rows survive (conservative). We simulate this by using a Literal with null value.
        long[] values = { 1L, 2L, 3L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // IN with null literal values -> all null foldables -> empty values -> returns null -> all survive
        Expression inExpr = new In(Source.EMPTY, attr("x", DataType.LONG), List.of(lit(null, DataType.LONG), lit(null, DataType.LONG)));
        WordMask result = new ParquetPushedExpressions(List.of(inExpr)).evaluateFilter(blocks, 3, reusable);
        // null return means all rows survive
        assertNull(result);
    }

    // ---- Test 5: Range expression ----

    public void testRangeClosedInclusive() {
        // Block: [5, 10, 15, 20, 25, 30, 35]
        long[] values = { 5L, 10L, 15L, 20L, 25L, 30L, 35L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // 10 <= x <= 30 -> positions [1, 2, 3, 4, 5]
        Expression range = new Range(
            Source.EMPTY,
            attr("x", DataType.LONG),
            lit(10L, DataType.LONG),
            true,
            lit(30L, DataType.LONG),
            true,
            ZoneOffset.UTC
        );
        assertSurvivors(new ParquetPushedExpressions(List.of(range)), blocks, 7, reusable, new int[] { 1, 2, 3, 4, 5 });
    }

    public void testRangeExclusiveBounds() {
        // Block: [5, 10, 15, 20, 25, 30, 35]
        long[] values = { 5L, 10L, 15L, 20L, 25L, 30L, 35L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // 10 < x < 30 -> positions [2, 3, 4]
        Expression range = new Range(
            Source.EMPTY,
            attr("x", DataType.LONG),
            lit(10L, DataType.LONG),
            false,
            lit(30L, DataType.LONG),
            false,
            ZoneOffset.UTC
        );
        assertSurvivors(new ParquetPushedExpressions(List.of(range)), blocks, 7, reusable, new int[] { 2, 3, 4 });
    }

    public void testRangeLowerOnly() {
        // Block: [5, 10, 15, 20, 25]
        long[] values = { 5L, 10L, 15L, 20L, 25L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // x >= 15 (no upper bound) -> the Range needs both bounds for evaluateRange to produce a result.
        // Range with null upper literal: evaluateRange checks both and returns null if both are null.
        // With lower=15 inclusive and upper=null, the code returns null since upperBound will be null from buildPredicate.
        // However, evaluateRange returns null only when BOTH lower and upper are null.
        // With lower=15 and upper=null: lower is non-null, upper is null, so hasHi=false, which means no upper check.
        // -> positions [2, 3, 4]
        Expression range = new Range(
            Source.EMPTY,
            attr("x", DataType.LONG),
            lit(15L, DataType.LONG),
            true,
            lit(null, DataType.LONG),
            true,
            ZoneOffset.UTC
        );
        assertSurvivors(new ParquetPushedExpressions(List.of(range)), blocks, 5, reusable, new int[] { 2, 3, 4 });
    }

    public void testRangeUpperOnly() {
        // Block: [5, 10, 15, 20, 25]
        long[] values = { 5L, 10L, 15L, 20L, 25L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // x <= 15 -> positions [0, 1, 2]
        Expression range = new Range(
            Source.EMPTY,
            attr("x", DataType.LONG),
            lit(null, DataType.LONG),
            true,
            lit(15L, DataType.LONG),
            true,
            ZoneOffset.UTC
        );
        assertSurvivors(new ParquetPushedExpressions(List.of(range)), blocks, 5, reusable, new int[] { 0, 1, 2 });
    }

    // ---- Test 6: And / Or / Not composition ----

    public void testAndComposition() {
        // Block: [10, 20, 30, 40, 50]
        long[] values = { 10L, 20L, 30L, 40L, 50L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // x > 15 AND x < 45 -> positions [1, 2, 3]
        Expression left = new GreaterThan(Source.EMPTY, attr("x", DataType.LONG), lit(15L, DataType.LONG), null);
        Expression right = new LessThan(Source.EMPTY, attr("x", DataType.LONG), lit(45L, DataType.LONG), null);
        Expression and = new And(Source.EMPTY, left, right);
        assertSurvivors(new ParquetPushedExpressions(List.of(and)), blocks, 5, reusable, new int[] { 1, 2, 3 });
    }

    public void testOrWithBothArmsEvaluable() {
        // Block: [10, 20, 30, 40, 50]
        long[] values = { 10L, 20L, 30L, 40L, 50L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // x == 10 OR x == 50 -> positions [0, 4]
        Expression left = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(10L, DataType.LONG), null);
        Expression right = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(50L, DataType.LONG), null);
        Expression or = new Or(Source.EMPTY, left, right);
        assertSurvivors(new ParquetPushedExpressions(List.of(or)), blocks, 5, reusable, new int[] { 0, 4 });
    }

    public void testOrWithOneArmUnevaluableReturnsNull() {
        // When one arm of OR is unevaluable (keyword Range has no late-mat evaluator),
        // evaluateExpression returns null for that arm, so the OR returns null (all rows survive).
        long[] values = { 10L, 20L, 30L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("x", block, "s", s);
            WordMask reusable = new WordMask();

            Expression left = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(10L, DataType.LONG), null);
            Expression right = new Range(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                true,
                lit(new BytesRef("z"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            );
            Expression or = new Or(Source.EMPTY, left, right);

            WordMask result = new ParquetPushedExpressions(List.of(or)).evaluateFilter(blocks, 3, reusable);
            assertNull(result);
        }
    }

    public void testNotInvertsMask() {
        // Block: [10, 20, 30, 40, 50]
        long[] values = { 10L, 20L, 30L, 40L, 50L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // NOT(x == 30) -> positions [0, 1, 3, 4]
        Expression inner = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null);
        Expression not = new Not(Source.EMPTY, inner);
        assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 5, reusable, new int[] { 0, 1, 3, 4 });
    }

    public void testNotOverPartialAndDoesNotDropRows() {
        // NOT(a == 1 AND s IN [a..z]) with unevaluable keyword Range: positive AND over-admits by
        // dropping the unevaluable arm; bitwise-negating that superset would drop surviving rows.
        int[] values = { 1, 2, 3 };
        Block block = blockFactory.newIntArrayVector(values, values.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("a", block, "s", s);

            Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
            Expression kwRange = new Range(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                true,
                lit(new BytesRef("z"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            );
            Expression not = new Not(Source.EMPTY, new And(Source.EMPTY, eqA, kwRange));

            WordMask result = new ParquetPushedExpressions(List.of(not)).evaluateFilter(blocks, 3, new WordMask());
            assertNull(result);
        }
    }

    public void testNotOverCompleteAndStillPrunes() {
        // Both arms evaluable: NOT(a == 1 AND b == 2) must still drop the row where both hold.
        int[] aValues = { 1, 2, 3 };
        int[] bValues = { 2, 2, 2 };
        Block a = blockFactory.newIntArrayVector(aValues, aValues.length).asBlock();
        Block b = blockFactory.newIntArrayVector(bValues, bValues.length).asBlock();
        Map<String, Block> blocks = Map.of("a", a, "b", b);

        Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
        Expression eqB = new Equals(Source.EMPTY, attr("b", DataType.INTEGER), lit(2, DataType.INTEGER), null);
        Expression not = new Not(Source.EMPTY, new And(Source.EMPTY, eqA, eqB));
        assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, new WordMask(), new int[] { 1, 2 });
    }

    public void testNotOverAndWithLikeStillPrunes() {
        // NOT(a == 1 AND s LIKE "*x*") with both columns present still prunes the matching row.
        int[] aValues = { 1, 2, 3 };
        Block a = blockFactory.newIntArrayVector(aValues, aValues.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("xx"));
            builder.appendBytesRef(new BytesRef("yy"));
            builder.appendBytesRef(new BytesRef("zz"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("a", a, "s", s);

            Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*x*"));
            Expression not = new Not(Source.EMPTY, new And(Source.EMPTY, eqA, like));
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, new WordMask(), new int[] { 1, 2 });
        }
    }

    public void testNotOverPartialOrKeepsNegatedEvaluableArm() {
        // NOT(a == 1 OR kwRange) with unevaluable keyword Range: partial AND of Nots keeps Not(a==1).
        int[] values = { 1, 2, 3 };
        Block block = blockFactory.newIntArrayVector(values, values.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("a", block, "s", s);

            Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
            Expression kwRange = new Range(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                true,
                lit(new BytesRef("z"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            );
            Expression not = new Not(Source.EMPTY, new Or(Source.EMPTY, eqA, kwRange));
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, new WordMask(), new int[] { 1, 2 });
        }
    }

    public void testNotOverOrShortCircuitsWhenLeftNotIsEmpty() {
        // a == 1 on every row → Not(a==1) is empty → Not(a OR b) is empty without evaluating b.
        int[] aValues = { 1, 1, 1 };
        int[] bValues = { 9, 2, 9 };
        Block a = blockFactory.newIntArrayVector(aValues, aValues.length).asBlock();
        Block b = blockFactory.newIntArrayVector(bValues, bValues.length).asBlock();
        Map<String, Block> blocks = Map.of("a", a, "b", b);

        Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
        Expression eqB = new Equals(Source.EMPTY, attr("b", DataType.INTEGER), lit(2, DataType.INTEGER), null);
        Expression not = new Not(Source.EMPTY, new Or(Source.EMPTY, eqA, eqB));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(not));
        WordMask result = pushed.evaluateFilter(blocks, 3, new WordMask());
        assertNotNull(result);
        assertTrue(result.isEmpty());
        // evaluateExpression(Not) + evaluateNot(Or) + evaluateNot(eqA) + evaluateExpression(eqA)
        assertEquals(4, pushed.lastEvaluateExpressionCallsForTesting());
    }

    public void testNotNotOverPartialOrDoesNotDropRows() {
        // NOT(NOT(a == 1 OR kwRange)) ≡ a OR kwRange. Unevaluable kwRange → all survive, not the
        // under-admit from bitwise-negating the over-admitting Not(Or) mask.
        int[] values = { 1, 2, 3 };
        Block block = blockFactory.newIntArrayVector(values, values.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("a", block, "s", s);

            Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
            Expression kwRange = new Range(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                true,
                lit(new BytesRef("z"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            );
            Expression notNot = new Not(Source.EMPTY, new Not(Source.EMPTY, new Or(Source.EMPTY, eqA, kwRange)));
            WordMask result = new ParquetPushedExpressions(List.of(notNot)).evaluateFilter(blocks, 3, new WordMask());
            assertNull(result);
        }
    }

    public void testNotOverAndWithUnevaluableKeywordRangeDoesNotDropRows() {
        // evaluateRange is numeric-only; a keyword Range is unevaluable even with the column
        // present. NOT(AND(range, eq)) must not bitwise-negate the partial AND.
        int[] aValues = { 1, 2, 3 };
        Block a = blockFactory.newIntArrayVector(aValues, aValues.length).asBlock();
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("aa"));
            builder.appendBytesRef(new BytesRef("bb"));
            builder.appendBytesRef(new BytesRef("cc"));
            Block s = builder.build();
            Map<String, Block> blocks = Map.of("a", a, "s", s);

            Expression range = new Range(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                true,
                lit(new BytesRef("z"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            );
            Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
            Expression not = new Not(Source.EMPTY, new And(Source.EMPTY, range, eqA));
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(not));
            WordMask result = pushed.evaluateFilter(blocks, 3, new WordMask());
            assertNull(result);
            // evaluateExpression(Not) + evaluateNot(And) + evaluateNot(range) + evaluateExpression(range)
            assertEquals(4, pushed.lastEvaluateExpressionCallsForTesting());
        }
    }

    // ---- Test 6c: dictionary-match shape classifier and fast-path semantics ----

    public void testDictionaryMatchShapeClassifier() {
        // Pins the gating logic that drives the bulk fast path in applyDictionaryMatches.
        // The behavioural tests below exercise the integrated path; this one isolates the
        // tiny scanner so a regression in either branch (NONE/ALL/MIXED) localizes here.
        assertEquals(
            "empty dictionary maps to NONE (no row can pass)",
            ParquetPushedExpressions.DictionaryMatchShape.NONE,
            ParquetPushedExpressions.classifyDictionaryMatches(new boolean[0])
        );
        assertEquals(
            "all-false maps to NONE",
            ParquetPushedExpressions.DictionaryMatchShape.NONE,
            ParquetPushedExpressions.classifyDictionaryMatches(new boolean[] { false, false, false })
        );
        assertEquals(
            "all-true maps to ALL",
            ParquetPushedExpressions.DictionaryMatchShape.ALL,
            ParquetPushedExpressions.classifyDictionaryMatches(new boolean[] { true, true, true })
        );
        assertEquals(
            "mixed maps to MIXED (early exit after both polarities seen)",
            ParquetPushedExpressions.DictionaryMatchShape.MIXED,
            ParquetPushedExpressions.classifyDictionaryMatches(new boolean[] { true, false, true })
        );
        assertEquals(
            "mixed maps to MIXED regardless of position of the second polarity",
            ParquetPushedExpressions.DictionaryMatchShape.MIXED,
            ParquetPushedExpressions.classifyDictionaryMatches(new boolean[] { false, false, false, true })
        );
    }

    public void testDictionaryFastPathNoMatchProducesEmptyMask() {
        // Equals against a literal absent from the dictionary => dict bitmap is all-false =>
        // applyDictionaryMatches takes the NONE branch and returns the zero-initialized mask
        // without touching the per-row ordinals loop. The mask must be empty (zero survivors),
        // which is the same outcome the per-row loop would produce — so this test is a sound
        // regression guard if the NONE fast path is ever broken.
        String[] dict = { "alpha", "beta", "gamma", "delta" };
        int[] pattern = { 0, 2, 1, 0, 3, 2, 0 };
        int[] ordinals = repeatPattern(pattern, 21);
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();
            // "never_in_dict" appears nowhere in the dictionary -> dict bitmap is all-false.
            Expression expr = new Equals(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("never_in_dict"), DataType.KEYWORD),
                null
            );
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));
            WordMask result = pushed.evaluateFilter(blocks, ordinals.length, reusable);
            assertNotNull(result);
            assertTrue("expected zero survivors for absent literal", result.isEmpty());
        }
    }

    public void testDictionaryFastPathAllMatchReturnsAllSurvivors() {
        // NotEquals against a literal absent from the dictionary => dict bitmap is all-true =>
        // applyDictionaryMatches takes the ALL branch. Every non-null row survives. With the
        // ordinal block built without nulls, evaluateFilter returns null (the all-survive
        // sentinel) — the strongest signal that the bulk shortcut worked end-to-end.
        String[] dict = { "alpha", "beta", "gamma", "delta" };
        int[] pattern = { 0, 2, 1, 0, 3, 2, 0 };
        int[] ordinals = repeatPattern(pattern, 21);
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();
            Expression expr = new NotEquals(
                Source.EMPTY,
                attr("s", DataType.KEYWORD),
                lit(new BytesRef("never_in_dict"), DataType.KEYWORD),
                null
            );
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, allPositions(ordinals.length));
        }
    }

    public void testDictionaryFastPathAllMatchWithNullsExcludesNullRows() {
        // Dictionary all-true, but the ordinal block has nulls => the ALL branch must still
        // exclude null rows (SQL three-valued logic). Pins the non-null sweep inside the
        // ALL branch against the inverse mistake of bulk-setting every position regardless
        // of the null bitset.
        String[] dict = { "X", "Y" };
        int[] pattern = { 0, 0, 1, 0 };
        boolean[] nullPattern = { false, true, false, false };
        int[] ordinals = repeatPattern(pattern, 25);
        boolean[] nulls = repeatBoolPattern(nullPattern, 25);
        Block block = ordinalBlock(dict, ordinals, nulls);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();
            // "Z" is absent from the dictionary -> NotEquals dict bitmap is all-true.
            Expression expr = new NotEquals(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("Z"), DataType.KEYWORD), null);
            int[] expected = positionsWhere(ordinals, nulls, ord -> true);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testDictionaryFastPathEmptyStringNotEquals() {
        // The motivating ClickBench case for the ALL branch: WHERE col != "" on a column whose
        // dictionary contains no empty strings. Without the fast path this still requires an
        // O(rowCount) ordinal-to-boolean mapping despite every row trivially passing the
        // dictionary check; with the fast path it collapses to the null sweep (or setAll for
        // no-nulls). Cross-validates against the per-row path for invariant correctness.
        String[] dict = { "https://elastic.co", "https://kibana.dev", "https://lucene.apache.org" };
        int[] pattern = { 0, 1, 2, 0, 1 };
        int[] ordinals = repeatPattern(pattern, 25);
        Block ordinalsBlock = ordinalBlock(dict, ordinals, null);
        Block plainBlock = plainBytesRefBlock(dict, ordinals);
        try (ordinalsBlock; plainBlock) {
            Expression expr = new NotEquals(Source.EMPTY, attr("url", DataType.KEYWORD), lit(new BytesRef(""), DataType.KEYWORD), null);
            WordMask ordinalMask = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(
                Map.of("url", ordinalsBlock),
                ordinals.length,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(
                Map.of("url", plainBlock),
                ordinals.length,
                new WordMask()
            );
            // Both paths must produce the same survivor set; nulls in the dictionary fast
            // path get there via maskNonNullRows / the no-null setAll shortcut.
            if (ordinalMask == null) {
                assertNull("dictionary path returned null (all survive); per-row must agree", plainMask);
            } else {
                assertNotNull(plainMask);
                assertArrayEquals(plainMask.survivingPositions(), ordinalMask.survivingPositions());
            }
        }
    }

    public void testIsNotNullFastPathOnBlockWithoutNulls() {
        // Block with no nulls at all => IsNotNull should return a full mask without scanning
        // every position. The mayHaveNulls() gate is what makes this an O(1) decision plus a
        // word-level setAll; without the gate the loop runs rowCount times for the same
        // outcome. Test asserts the survivor set is the full range — semantically what the
        // per-row loop would compute, but the new path is the path under test.
        long[] values = { 1L, 2L, 3L, 4L, 5L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        Expression expr = new IsNotNull(Source.EMPTY, attr("x", DataType.LONG));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 5, reusable, allPositions(5));
    }

    public void testIsNullFastPathOnBlockWithoutNulls() {
        // Mirror of the IsNotNull case: no nulls => IsNull's survivor set is empty. The fast
        // path returns the zero-initialized mask without iterating; the integration assert is
        // that the result is an empty (non-null) WordMask.
        long[] values = { 1L, 2L, 3L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);

        Expression expr = new IsNull(Source.EMPTY, attr("x", DataType.LONG));
        WordMask result = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(blocks, 3, new WordMask());
        assertNotNull(result);
        assertTrue("IsNull on a no-null block must yield an empty mask", result.isEmpty());
    }

    private static int[] allPositions(int rowCount) {
        int[] out = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            out[i] = i;
        }
        return out;
    }

    // ---- Test 6a: dictionary match memoization reuse across batches within a row group ----

    public void testDictionaryBitmapPopulatedOnFirstUseAndReusedAcrossBatches() {
        // The cache is the iterator's per-row-group memo passed straight into evaluateFilter
        // as a plain map. The first call populates exactly one entry (one pushed predicate);
        // subsequent calls within the same "row group" hit the entry. Observing the map's
        // size after each batch is the cheapest way to assert that the memoization plumbing
        // actually puts (and never re-puts) the bitmap.
        String[] dict = { "apple", "application", "banana", "pineapple" };
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*app*"));
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like));
            Map<Expression, boolean[]> cache = new IdentityHashMap<>();

            int[] expected = positionsWithOrdinalIn(ordinals, 0, 1, 3);
            for (int batch = 0; batch < 5; batch++) {
                WordMask mask = pushed.evaluateFilter(blocks, ordinals.length, new WordMask(), cache);
                assertNotNull("batch " + batch + " returned null", mask);
                assertArrayEquals("batch " + batch + " survivors changed", expected, mask.survivingPositions());
                assertEquals("cache should hold exactly one entry after batch " + batch, 1, cache.size());
            }
        }
    }

    public void testDictionaryBitmapClearBetweenRowGroupsProducesCorrectResults() {
        // Regression guard for the row-group lifecycle: two consecutive row groups whose
        // dictionaries differ in content but happen to be referenced by the same Expression
        // identity must not share a memoized bitmap. The iterator's responsibility is to
        // pass a different (or cleared) map at the row-group boundary; here we simulate that
        // by clearing the map between calls. Without the clear, the second row group would
        // reuse the first row group's bitmap and return incorrect survivors. With the clear,
        // it recomputes from the second dictionary and produces an empty survivor set.
        String[] firstDict = { "apple", "banana", "cherry", "date" };
        String[] secondDict = { "elderberry", "fig", "grape", "honeydew" };
        int[] ordinals = { 0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3 };

        Map<Expression, boolean[]> cache = new IdentityHashMap<>();
        Expression expr = new Equals(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        Block firstBlock = ordinalBlock(firstDict, ordinals, null);
        try (firstBlock) {
            WordMask firstMask = pushed.evaluateFilter(Map.of("s", firstBlock), ordinals.length, new WordMask(), cache);
            assertNotNull(firstMask);
            // "apple" is ordinal 0 in the first dictionary -> positions 0, 4, 8 survive.
            assertArrayEquals(new int[] { 0, 4, 8 }, firstMask.survivingPositions());
            assertEquals("cache populated for first row group", 1, cache.size());
        }

        // Row-group boundary: the iterator's accessor wipes the map when rowGroupOrdinal
        // changes. Simulate that here. Without this clear the next evaluateFilter would
        // return wrong survivors because the bitmap was computed against the first dictionary.
        cache.clear();

        Block secondBlock = ordinalBlock(secondDict, ordinals, null);
        try (secondBlock) {
            WordMask secondMask = pushed.evaluateFilter(Map.of("s", secondBlock), ordinals.length, new WordMask(), cache);
            assertNotNull(secondMask);
            // "apple" is absent from the second dictionary -> no rows survive.
            assertTrue("expected zero survivors for absent literal in second row group", secondMask.isEmpty());
        }
    }

    public void testDictionaryBitmapCachedAndUncachedAgreeAcrossBatches() {
        // Behavioural cross-check: with and without the cache, every batch must produce the
        // same survivor set. The cache is a pure performance optimization — any divergence
        // means a correctness regression. This is the test most likely to fail if the cache
        // plumbing accidentally serves the wrong bitmap (e.g. identity collision, missed
        // clear, or a wrong key in memoizedDictionaryMatches).
        String[] dict = { "the", "quick", "brown", "fox", "jumps" };
        int rowCount = 200;
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        Block block = ordinalBlock(dict, randomOrdinals, null);
        try (block) {
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*o*"));
            ParquetPushedExpressions cached = new ParquetPushedExpressions(List.of(like));
            ParquetPushedExpressions uncached = new ParquetPushedExpressions(List.of(like));
            Map<Expression, boolean[]> cache = new IdentityHashMap<>();

            for (int batch = 0; batch < 3; batch++) {
                WordMask cachedMask = cached.evaluateFilter(Map.of("s", block), rowCount, new WordMask(), cache);
                WordMask uncachedMask = uncached.evaluateFilter(Map.of("s", block), rowCount, new WordMask());
                if (cachedMask == null) {
                    assertNull("batch " + batch + ": cached null implies uncached null", uncachedMask);
                } else {
                    assertNotNull("batch " + batch + ": cached non-null, uncached must agree", uncachedMask);
                    assertArrayEquals(
                        "batch " + batch + " survivors diverged between cached and uncached paths",
                        uncachedMask.survivingPositions(),
                        cachedMask.survivingPositions()
                    );
                }
            }
        }
    }

    // ---- Test 6b: empty-mask early exit in evaluateFilter ----

    public void testEvaluateFilterEarlyExitsWhenMaskBecomesEmpty() {
        // Two top-level expressions; the first eliminates every row (no Long equals 999).
        // After the first AND, the survivor mask is empty: any subsequent expression's evaluation
        // is pure waste (notably the per-batch dictionary scan that does not consult the
        // intermediate mask). The early exit short-circuits evaluation of the remainder.
        //
        // Asserted via the lastExpressionsEvaluatedForTesting() hook: only the first expression
        // is evaluated, even though the filter holds two. The mask returned is empty (zero
        // survivors), matching the non-early-exit semantics so behavior is preserved.
        long[] values = { 10L, 20L, 30L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);

        Expression first = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(999L, DataType.LONG), null);
        Expression second = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(20L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(first, second));

        WordMask result = pushed.evaluateFilter(blocks, 3, new WordMask());
        assertNotNull("expected an empty mask, not null", result);
        assertTrue("expected empty mask after first predicate eliminates all rows", result.isEmpty());
        assertEquals("only first expression should have been evaluated", 1, pushed.lastExpressionsEvaluatedForTesting());
    }

    public void testNestedAndShortCircuitsRightWhenLeftIsEmpty() {
        // Inside an And expression, when the left arm eliminates every row in the batch the
        // right arm cannot rescue a single survivor (AND is monotone over the survivor set),
        // so evaluating right is pure waste. The top-level evaluateFilter loop only short-
        // circuits between top-level conjuncts; this test pins the matching short-circuit
        // inside evaluateExpression's And branch, which the planner produces routinely.
        //
        // The Filter holds a single And; semantic output (empty mask) is identical whether
        // or not we short-circuit. Observed via lastEvaluateExpressionCallsForTesting():
        // - And node: 1 call
        // - And.left: 1 call
        // - And.right: 0 calls (short-circuited)
        // Total: 2. Without the short-circuit it would be 3.
        long[] values = { 10L, 20L, 30L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);

        Expression left = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(999L, DataType.LONG), null);
        Expression right = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(20L, DataType.LONG), null);
        Expression nestedAnd = new And(Source.EMPTY, left, right);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(nestedAnd));

        WordMask result = pushed.evaluateFilter(blocks, values.length, new WordMask());
        assertNotNull("expected an empty mask, not null", result);
        assertTrue("expected empty mask: left eliminates all rows", result.isEmpty());
        assertEquals("right arm should not be evaluated when left is already empty", 2, pushed.lastEvaluateExpressionCallsForTesting());
    }

    public void testNestedAndEvaluatesBothArmsWhenLeftIsNonEmpty() {
        // Companion to the short-circuit test: when left admits survivors, right must be
        // evaluated to compute their intersection. Pins that we only skip work when the
        // left arm is fully empty, never when it is just sparse — same contract the outer
        // evaluateFilter loop enforces between top-level conjuncts.
        long[] values = { 10L, 20L, 30L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);

        Expression left = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(20L, DataType.LONG), null);
        Expression right = new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(20L, DataType.LONG), null);
        Expression nestedAnd = new And(Source.EMPTY, left, right);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(nestedAnd));

        WordMask result = pushed.evaluateFilter(blocks, values.length, new WordMask());
        assertNotNull(result);
        assertArrayEquals(new int[] { 1 }, result.survivingPositions());
        assertEquals("both arms should be evaluated when left has survivors", 3, pushed.lastEvaluateExpressionCallsForTesting());
    }

    public void testEvaluateFilterEvaluatesAllExpressionsWhenSurvivorsRemain() {
        // Companion test to the early-exit case: when each predicate leaves at least one
        // survivor, the loop must evaluate every expression. Pins the contract that 6b only
        // skips work when the cumulative mask is fully empty — never when it is just sparse.
        long[] values = { 10L, 20L, 30L, 40L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);

        Expression first = new GreaterThan(Source.EMPTY, attr("x", DataType.LONG), lit(10L, DataType.LONG), null);
        Expression second = new LessThan(Source.EMPTY, attr("x", DataType.LONG), lit(40L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(first, second));

        WordMask result = pushed.evaluateFilter(blocks, 4, new WordMask());
        assertNotNull(result);
        assertArrayEquals(new int[] { 1, 2 }, result.survivingPositions());
        assertEquals("both expressions should have been evaluated", 2, pushed.lastExpressionsEvaluatedForTesting());
    }

    // ---- Test 7: StartsWith ----

    public void testStartsWithBasic() {
        // Block: ["apple", "application", "banana"]
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("application"));
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // STARTS_WITH(s, "app") -> positions [0, 1]
            Expression sw = new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("app"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(sw)), blocks, 3, reusable, new int[] { 0, 1 });
        }
    }

    public void testStartsWithExactMatch() {
        // Block: ["hello", "world"]
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("hello"));
            builder.appendBytesRef(new BytesRef("world"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // STARTS_WITH(s, "hello") -> position [0]
            Expression sw = new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("hello"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(sw)), blocks, 2, reusable, new int[] { 0 });
        }
    }

    public void testStartsWithPrefixLongerThanValue() {
        // Block: ["hi", "hey"]
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("hi"));
            builder.appendBytesRef(new BytesRef("hey"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // STARTS_WITH(s, "hello_world") -> no matches (prefix longer than values)
            Expression sw = new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("hello_world"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(sw)), blocks, 2, reusable, new int[] {});
        }
    }

    public void testNotStartsWithExcludesNulls() {
        // TVL: NOT(NULL STARTS_WITH x) is UNKNOWN -> null row must NOT survive.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendBytesRef(new BytesRef("application"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression notSw = new Not(
                Source.EMPTY,
                new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("app"), DataType.KEYWORD))
            );
            // Survivors: "banana" (index 2). "apple" and "application" match the predicate; null is UNKNOWN.
            assertSurvivors(new ParquetPushedExpressions(List.of(notSw)), blocks, 4, reusable, new int[] { 2 });
        }
    }

    // ---- EndsWith ----

    public void testEndsWithBasic() {
        // Block: ["apple", "pineapple", "banana"]
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("pineapple"));
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // ENDS_WITH(s, "apple") -> positions [0, 1]
            Expression ew = new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(ew)), blocks, 3, reusable, new int[] { 0, 1 });
        }
    }

    public void testEndsWithSuffixLongerThanValue() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("hi"));
            builder.appendBytesRef(new BytesRef("hey"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression ew = new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("hello_world"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(ew)), blocks, 2, reusable, new int[] {});
        }
    }

    public void testEndsWithNullValueDoesNotSurvive() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression ew = new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("le"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(ew)), blocks, 3, reusable, new int[] { 0 });
        }
    }

    public void testEndsWithOrdinalDictionaryShortCircuit() {
        // Pinning the dictionary short-circuit path: pattern repeated to satisfy
        // OrdinalBytesRefBlock#isDense (rows >= 2 * dictSize).
        String[] dict = { "apple", "application", "banana", "pineapple" };
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();
            // ENDS_WITH(s, "apple") matches dict entries 0 (apple) and 3 (pineapple)
            int[] expected = positionsWithOrdinalIn(ordinals, 0, 3);
            Expression ew = new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(ew)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testEndsWithOrdinalAndScalarAgree() {
        // Cross-check the dictionary short-circuit against the per-row scalar path.
        // Mirrors testWildcardLikeOrdinalAndScalarAgree.
        String[] dict = { "the", "quick", "brown", "fox.log", "jumps.tar.gz", "over.log", "lazy.dog" };
        int rowCount = 200;
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        Block ordinalsBlock = ordinalBlock(dict, randomOrdinals, null);
        Block plainBlock = plainBytesRefBlock(dict, randomOrdinals);
        try (ordinalsBlock; plainBlock) {
            Expression ew = new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef(".log"), DataType.KEYWORD));

            WordMask ordinalMask = new ParquetPushedExpressions(List.of(ew)).evaluateFilter(
                Map.of("s", ordinalsBlock),
                rowCount,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(ew)).evaluateFilter(
                Map.of("s", plainBlock),
                rowCount,
                new WordMask()
            );
            if (ordinalMask == null) {
                assertNull("ordinal returned null (all survive); plain must also", plainMask);
            } else {
                assertNotNull("ordinal produced a mask; plain must too", plainMask);
                assertArrayEquals(
                    "EndsWith ordinal and plain masks must agree",
                    plainMask.survivingPositions(),
                    ordinalMask.survivingPositions()
                );
            }
        }
    }

    public void testNotEndsWithOnOrdinalDictionaryAgreesWithScalar() {
        // NOT(EndsWith) on an OrdinalBytesRefBlock with null rows must agree with the per-row
        // scalar path: dictionary scatter + ordinal-mode null fixup must produce the same
        // TVL-correct survivor mask as the scalar loop. Mirrors
        // testWildcardLikeContainsLiteralNotOnOrdinalDictionaryAgreesWithAutomaton.
        String[] dict = { "apple", "application", "banana", "pineapple" };
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        boolean[] nulls = repeatBoolPattern(new boolean[] { false, true, false, false, false, true }, 24);
        Block ordinalsBlock = ordinalBlock(dict, ordinals, nulls);
        // Build the equivalent plain block (with nulls) to compare against.
        try (var plainBuilder = blockFactory.newBytesRefBlockBuilder(ordinals.length)) {
            for (int i = 0; i < ordinals.length; i++) {
                if (nulls[i]) {
                    plainBuilder.appendNull();
                } else {
                    plainBuilder.appendBytesRef(new BytesRef(dict[ordinals[i]]));
                }
            }
            Block plainBlock = plainBuilder.build();
            try (ordinalsBlock; plainBlock) {
                Expression notEw = new Not(
                    Source.EMPTY,
                    new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD))
                );

                WordMask ordinalMask = new ParquetPushedExpressions(List.of(notEw)).evaluateFilter(
                    Map.of("s", ordinalsBlock),
                    ordinals.length,
                    new WordMask()
                );
                WordMask plainMask = new ParquetPushedExpressions(List.of(notEw)).evaluateFilter(
                    Map.of("s", plainBlock),
                    ordinals.length,
                    new WordMask()
                );
                if (ordinalMask == null) {
                    assertNull("ordinal returned null (all survive); plain must also", plainMask);
                } else {
                    assertNotNull("ordinal produced a mask; plain must too", plainMask);
                    assertArrayEquals(
                        "NOT(EndsWith) ordinal and plain masks must agree under TVL",
                        plainMask.survivingPositions(),
                        ordinalMask.survivingPositions()
                    );
                }
            }
        }
    }

    public void testNotEndsWithExcludesNulls() {
        // TVL: NOT(NULL ENDS_WITH x) is UNKNOWN -> null row must NOT survive.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendBytesRef(new BytesRef("pineapple"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression notEw = new Not(
                Source.EMPTY,
                new EndsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD))
            );
            // Survivors: "banana" (index 2). "apple" and "pineapple" match the predicate; null is UNKNOWN.
            assertSurvivors(new ParquetPushedExpressions(List.of(notEw)), blocks, 4, reusable, new int[] { 2 });
        }
    }

    // ---- Contains ----

    public void testContainsBasic() {
        // Block: ["apple", "pineapple", "banana"]
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("pineapple"));
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // CONTAINS(s, "app") -> positions [0, 1] ("apple" and "pineapple")
            Expression c = new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("app"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(c)), blocks, 3, reusable, new int[] { 0, 1 });
        }
    }

    public void testContainsSubstrLongerThanValue() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("hi"));
            builder.appendBytesRef(new BytesRef("hey"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression c = new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("hello_world"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(c)), blocks, 2, reusable, new int[] {});
        }
    }

    public void testContainsNullValueDoesNotSurvive() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression c = new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("an"), DataType.KEYWORD));
            // "apple" does not contain "an"; "banana" does; null does not survive.
            assertSurvivors(new ParquetPushedExpressions(List.of(c)), blocks, 3, reusable, new int[] { 2 });
        }
    }

    public void testContainsOrdinalDictionaryShortCircuit() {
        // Dictionary mixing long entries (above SIMD activation threshold) and short ones —
        // mirrors testWildcardLikeContainsLiteralOrdinalDictionaryAgreesWithAutomaton.
        String[] dict = {
            "https://www.google.com/search?q=elasticsearch",
            "https://www.bing.com/search?q=opensearch",
            "https://duckduckgo.com/?q=lucene",
            "https://www.google.com/maps/place/London",
            "google" };
        int rowCount = 200;
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        Block ordinalsBlock = ordinalBlock(dict, randomOrdinals, null);
        Block plainBlock = plainBytesRefBlock(dict, randomOrdinals);
        try (ordinalsBlock; plainBlock) {
            Expression c = new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("google"), DataType.KEYWORD));

            WordMask ordinalMask = new ParquetPushedExpressions(List.of(c)).evaluateFilter(
                Map.of("s", ordinalsBlock),
                rowCount,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(c)).evaluateFilter(Map.of("s", plainBlock), rowCount, new WordMask());
            if (ordinalMask == null) {
                assertNull("ordinal returned null (all survive); plain must also", plainMask);
            } else {
                assertNotNull("ordinal produced a mask; plain must too", plainMask);
                assertArrayEquals(plainMask.survivingPositions(), ordinalMask.survivingPositions());
            }
        }
    }

    public void testNotContainsOnOrdinalDictionaryAgreesWithScalar() {
        // NOT(Contains) on an OrdinalBytesRefBlock with null rows must agree with the per-row
        // scalar path under TVL.
        String[] dict = { "apple", "application", "banana", "pineapple" };
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        boolean[] nulls = repeatBoolPattern(new boolean[] { false, true, false, false, false, true }, 24);
        Block ordinalsBlock = ordinalBlock(dict, ordinals, nulls);
        try (var plainBuilder = blockFactory.newBytesRefBlockBuilder(ordinals.length)) {
            for (int i = 0; i < ordinals.length; i++) {
                if (nulls[i]) {
                    plainBuilder.appendNull();
                } else {
                    plainBuilder.appendBytesRef(new BytesRef(dict[ordinals[i]]));
                }
            }
            Block plainBlock = plainBuilder.build();
            try (ordinalsBlock; plainBlock) {
                Expression notC = new Not(
                    Source.EMPTY,
                    new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("app"), DataType.KEYWORD))
                );

                WordMask ordinalMask = new ParquetPushedExpressions(List.of(notC)).evaluateFilter(
                    Map.of("s", ordinalsBlock),
                    ordinals.length,
                    new WordMask()
                );
                WordMask plainMask = new ParquetPushedExpressions(List.of(notC)).evaluateFilter(
                    Map.of("s", plainBlock),
                    ordinals.length,
                    new WordMask()
                );
                if (ordinalMask == null) {
                    assertNull("ordinal returned null (all survive); plain must also", plainMask);
                } else {
                    assertNotNull("ordinal produced a mask; plain must too", plainMask);
                    assertArrayEquals(
                        "NOT(Contains) ordinal and plain masks must agree under TVL",
                        plainMask.survivingPositions(),
                        ordinalMask.survivingPositions()
                    );
                }
            }
        }
    }

    public void testNotContainsExcludesNulls() {
        // TVL: NOT(NULL CONTAINS x) is UNKNOWN -> null row must NOT survive.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendBytesRef(new BytesRef("pineapple"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression notC = new Not(
                Source.EMPTY,
                new Contains(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("app"), DataType.KEYWORD))
            );
            // "banana" is the only non-null row that does not contain "app"; null is UNKNOWN.
            assertSurvivors(new ParquetPushedExpressions(List.of(notC)), blocks, 4, reusable, new int[] { 2 });
        }
    }

    public void testContainsPredicateColumnNamesIncludesField() {
        Expression c = new Contains(Source.EMPTY, attr("url", DataType.KEYWORD), lit(new BytesRef("google"), DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(c));
        assertEquals(java.util.Set.of("url"), pushed.predicateColumnNames());
    }

    public void testEndsWithPredicateColumnNamesIncludesField() {
        Expression ew = new EndsWith(Source.EMPTY, attr("path", DataType.KEYWORD), lit(new BytesRef(".log"), DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(ew));
        assertEquals(java.util.Set.of("path"), pushed.predicateColumnNames());
    }

    // ---- Test 8: Missing predicate column (null-constant block) ----

    public void testMissingPredicateColumnWithConstantNullBlock() {
        // When a predicate column is missing from the file, the reader inserts a constant-null block.
        // For a comparison like col > 5, all nulls should yield no matches.
        Block nullBlock = blockFactory.newConstantNullBlock(5);
        Map<String, Block> blocks = Map.of("col", nullBlock);
        WordMask reusable = new WordMask();

        // col > 5 on all-null block -> no survivors
        Expression expr = new GreaterThan(Source.EMPTY, attr("col", DataType.LONG), lit(5L, DataType.LONG), null);
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 5, reusable, new int[] {});
    }

    /**
     * An all-null batch of a KEYWORD column must filter to zero survivors, not fail the query.
     * {@code ConstantNullBlock} implements every typed block interface, so until this was fixed it
     * bound {@code evaluateComparison}'s first arm ({@code IntBlock}) regardless of the column's
     * real type and cast the {@link BytesRef} literal to {@code Number}
     * (elastic/elasticsearch#157313). The remaining shapes of this hazard are swept exhaustively
     * by {@link ParquetPushedExpressionsNullBatchMatrixTests}.
     */
    public void testKeywordComparisonsOnConstantNullBlock() {
        Block nullBlock = blockFactory.newConstantNullBlock(5);
        Map<String, Block> blocks = Map.of("col", nullBlock);
        WordMask reusable = new WordMask();
        BytesRef us = new BytesRef("US");

        for (Expression expr : List.<Expression>of(
            new Equals(Source.EMPTY, attr("col", DataType.KEYWORD), lit(us, DataType.KEYWORD), null),
            new NotEquals(Source.EMPTY, attr("col", DataType.KEYWORD), lit(us, DataType.KEYWORD), null),
            new GreaterThan(Source.EMPTY, attr("col", DataType.KEYWORD), lit(us, DataType.KEYWORD), null),
            new LessThanOrEqual(Source.EMPTY, attr("col", DataType.KEYWORD), lit(us, DataType.KEYWORD), null)
        )) {
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 5, reusable, new int[] {});
        }
    }

    /**
     * Pin locking in the LIKE family's already-correct behavior on an all-null batch.
     * {@code ConstantNullBlock} implements {@link org.elasticsearch.compute.data.BytesRefBlock}, so
     * it takes that arm and the per-row null guard empties the mask.
     */
    public void testWildcardLikeOnConstantNullBlock() {
        Block nullBlock = blockFactory.newConstantNullBlock(4);
        Map<String, Block> blocks = Map.of("col", nullBlock);
        WordMask reusable = new WordMask();

        Expression like = new WildcardLike(Source.EMPTY, attr("col", DataType.KEYWORD), new WildcardPattern("*US*"));
        assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, reusable, new int[] {});

        Expression notLike = new Not(Source.EMPTY, like);
        assertSurvivors(new ParquetPushedExpressions(List.of(notLike)), blocks, 4, reusable, new int[] {});
    }

    public void testMissingPredicateColumnIsNullWithConstantNullBlock() {
        // IS NULL on all-null block -> all rows survive
        Block nullBlock = blockFactory.newConstantNullBlock(4);
        Map<String, Block> blocks = Map.of("col", nullBlock);
        WordMask reusable = new WordMask();

        Expression expr = new IsNull(Source.EMPTY, attr("col", DataType.LONG));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 4, reusable, new int[] { 0, 1, 2, 3 });
    }

    public void testMissingPredicateColumnIsNotNullWithConstantNullBlock() {
        // IS NOT NULL on all-null block -> no rows survive
        Block nullBlock = blockFactory.newConstantNullBlock(4);
        Map<String, Block> blocks = Map.of("col", nullBlock);
        WordMask reusable = new WordMask();

        Expression expr = new IsNotNull(Source.EMPTY, attr("col", DataType.LONG));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 4, reusable, new int[] {});
    }

    public void testMissingPredicateColumnNotInBlockMap() {
        // Absent physical columns are SQL-NULL across the whole batch, so both bare and negated
        // scalar comparisons / IN return an empty (all-zero) survivor mask under TVL.
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression cmp = new GreaterThan(Source.EMPTY, attr("missing", DataType.LONG), lit(5L, DataType.LONG), null);
        Expression in = new In(Source.EMPTY, attr("missing", DataType.LONG), List.of(lit(5L, DataType.LONG)));
        for (Expression expr : List.of(cmp, new Not(Source.EMPTY, cmp), in, new Not(Source.EMPTY, in))) {
            WordMask result = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(blocks, 3, reusable);
            assertNotNull("Missing column must not return all-survive null for " + expr, result);
            assertTrue("Missing column must drop all rows for " + expr, result.isEmpty());
        }
    }

    // ---- Test: evaluateFilter returns null when all rows survive ----

    public void testEvaluateFilterReturnsNullWhenAllRowsSurvive() {
        long[] values = { 10L, 20L, 30L };
        Block block = blockFactory.newLongArrayVector(values, values.length).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        WordMask reusable = new WordMask();

        // x > 0 -> all rows survive
        Expression expr = new GreaterThan(Source.EMPTY, attr("x", DataType.LONG), lit(0L, DataType.LONG), null);
        WordMask result = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(blocks, 3, reusable);
        assertNull(result);
    }

    // ---- Test 9: OrdinalBytesRefBlock dictionary short-circuit ----

    public void testOrdinalEqualsMatchesDictionaryEntries() {
        // Dictionary: ["alpha", "beta", "gamma", "delta"] (4 entries).
        // Pattern repeated to satisfy OrdinalBytesRefBlock#isDense (rows >= 2 * dictSize),
        // which gates the dictionary short-circuit path.
        int[] pattern = { 0, 2, 1, 0, 3, 2, 0 };
        int[] ordinals = repeatPattern(pattern, 21);
        Block block = ordinalBlock(new String[] { "alpha", "beta", "gamma", "delta" }, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinal(ordinals, 0);
            Expression expr = new Equals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("alpha"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalNotEqualsExcludesDictionaryEntries() {
        // x != "beta" -> exclude rows where ordinal == 1.
        int[] pattern = { 0, 1, 2, 3, 0, 1 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(new String[] { "alpha", "beta", "gamma", "delta" }, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsExcludingOrdinal(ordinals, 1);
            Expression expr = new NotEquals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("beta"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalLessThanComparesDictionaryEntries() {
        // Dictionary: ["b", "d", "a", "c"]; "a" < "b" < "c" < "d" lexicographically.
        // x < "c" -> matching entries are "b" (ordinal 0) and "a" (ordinal 2).
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(new String[] { "b", "d", "a", "c" }, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalIn(ordinals, 0, 2);
            Expression expr = new LessThan(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("c"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalInMatchesAnyDictionaryEntry() {
        // x IN ("alpha", "gamma") -> dict matches at ordinals 0, 2.
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(new String[] { "alpha", "beta", "gamma", "delta" }, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalIn(ordinals, 0, 2);
            Expression expr = new In(
                Source.EMPTY,
                attr("x", DataType.KEYWORD),
                List.of(lit(new BytesRef("alpha"), DataType.KEYWORD), lit(new BytesRef("gamma"), DataType.KEYWORD))
            );
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalEqualsWithNullGapsUsesCorrectValueIndex() {
        // Regression test for the applyDictionaryMatches bug: ordinals.getInt(i) must use
        // getFirstValueIndex(i) as the value index, not the raw position index i.
        // A null at position 2 shifts subsequent value indices; without the fix, position 3
        // (ordinal 2 = "gamma") reads values[3] (wrong ordinal) instead of values[2].
        String[] dict = { "alpha", "beta", "gamma" };
        int[] ordinals = { 0, 1, 0, 2, 0, 1, 2, 0, 1, 2, 2 };
        boolean[] nulls = { false, false, true, false, false, false, false, false, false, false, false };
        Block block = ordinalBlock(dict, ordinals, nulls);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalAndNotNull(ordinals, nulls, 2);
            Expression expr = new Equals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("gamma"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    // ---- Test: WildcardLike (LIKE) evaluation ----

    public void testWildcardLikeBasicScalar() {
        // ["apple", "application", "banana", "pineapple"], pattern "*app*" matches indexes 0, 1, 3.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("application"));
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendBytesRef(new BytesRef("pineapple"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*app*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, reusable, new int[] { 0, 1, 3 });
        }
    }

    public void testWildcardLikeMatchAllExcludesNulls() {
        // LIKE "*" must accept every non-null value but reject nulls — SQL three-valued logic
        // says NULL LIKE anything is unknown, not true. The evaluateWildcardLike fast path
        // (matchesAll) is the one under test here; without the explicit null check it would
        // wrongly include null rows.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("foo"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("bar"));
            builder.appendNull();
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, reusable, new int[] { 0, 2 });
        }
    }

    public void testWildcardLikeQuestionMarkSingleChar() {
        // "?" matches exactly one character. "f?o" matches "foo" and "fxo" but not "fo" or "foooo".
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("foo"));
            builder.appendBytesRef(new BytesRef("fxo"));
            builder.appendBytesRef(new BytesRef("fo"));
            builder.appendBytesRef(new BytesRef("foooo"));
            builder.appendBytesRef(new BytesRef("bar"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("f?o"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 5, reusable, new int[] { 0, 1 });
        }
    }

    public void testWildcardLikeNoMatches() {
        // No row matches -> evaluateFilter must return a non-null empty mask (not null, which means
        // "all rows survive"). This guards against confusing the empty-mask and null sentinels.
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("alpha"));
            builder.appendBytesRef(new BytesRef("beta"));
            builder.appendBytesRef(new BytesRef("gamma"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*xyz*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 3, reusable, new int[] {});
        }
    }

    public void testWildcardLikeCaseInsensitive() {
        // The case-insensitive automaton path goes through RegExp(...) rather than
        // WildcardQuery.toAutomaton; this test pins the contract that case-insensitive matching
        // works end-to-end via the late-mat evaluator.
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("https://www.GOOGLE.com"));
            builder.appendBytesRef(new BytesRef("https://www.bing.com"));
            builder.appendBytesRef(new BytesRef("https://google.example.com"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("url", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"), true);
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 3, reusable, new int[] { 0, 2 });
        }
    }

    public void testWildcardLikeNotInvertsAndExcludesNulls() {
        // Pins SQL three-valued logic for NOT (col LIKE p): a null row evaluates to UNKNOWN
        // and must not survive the predicate, even though its bit in the inner LIKE mask is 0.
        // With ["x.google.com", "x.bing.com", null] and pattern "*google*":
        // LIKE mask = {1, 0, 0} (index 2 is 0 because null, not because no-match)
        // |= null mask = {1, 0, 1}
        // negate = {0, 1, 0} ← survivors
        // Without the Not(WildcardLike) special case in evaluateExpression, the result would be
        // {0, 1, 1} and the YES pushdown would silently change query results around nulls.
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("x.google.com"));
            builder.appendBytesRef(new BytesRef("x.bing.com"));
            builder.appendNull();
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("url", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
            Expression not = new Not(Source.EMPTY, like);
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, reusable, new int[] { 1 });
        }
    }

    public void testWildcardLikeNotOnAllNullColumn() {
        // Pure-null block: NOT (NULL LIKE p) is UNKNOWN for every row, so zero survivors.
        // Exercises the mayHaveNulls() fast path being false (always-null) — guards against
        // the inverse mistake of optimizing away the null scan when nulls are dense.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendNull();
            builder.appendNull();
            builder.appendNull();
            builder.appendNull();
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("url", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
            Expression not = new Not(Source.EMPTY, like);
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 4, reusable, new int[] {});
        }
    }

    public void testWildcardLikeNotWithoutNullsMatchesGenericNegate() {
        // When the block has no nulls, Not(WildcardLike) must agree with the generic "evaluate
        // then negate" path: the null-OR step is a no-op. This locks in that the TVL fix doesn't
        // perturb the no-null common case (e.g. dense URL columns on web-traffic logs).
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("alpha"));
            builder.appendBytesRef(new BytesRef("beta"));
            builder.appendBytesRef(new BytesRef("alphabet"));
            builder.appendBytesRef(new BytesRef("gamma"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("alpha*"));
            Expression not = new Not(Source.EMPTY, like);
            // alpha + alphabet match the inner LIKE; NOT flips to {beta, gamma}.
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 4, reusable, new int[] { 1, 3 });
        }
    }

    public void testWildcardLikeWithNulls() {
        // Per SQL three-valued logic, NULL LIKE anything is UNKNOWN, treated as not-matching
        // for filter purposes. Indexes 0 and 4 hold "foobar"/"foo" which match "foo*"; index 2
        // is null and must be excluded.
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("foobar"));
            builder.appendBytesRef(new BytesRef("bar"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("baz"));
            builder.appendBytesRef(new BytesRef("foo"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("foo*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 5, reusable, new int[] { 0, 4 });
        }
    }

    /**
     * When the predicate column is absent from the block map, a LIKE-family conjunct promoted to
     * {@code Pushability.YES} (dropped from FilterExec) must produce an empty survivor mask, not
     * the all-survive {@code null} sentinel. The column is null-filled above the reader under
    * union_by_name, and no pattern matches null.
     */
    public void testWildcardLikeWithMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression like = new WildcardLike(Source.EMPTY, attr("missing", DataType.KEYWORD), new WildcardPattern("*foo*"));
        assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 3, reusable, new int[] {});
    }

    /** NOT (col LIKE p) on a missing column must also yield no survivors (null does not match, NOT null is null). */
    public void testNotWildcardLikeWithMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression like = new WildcardLike(Source.EMPTY, attr("missing", DataType.KEYWORD), new WildcardPattern("*foo*"));
        Expression notLike = new Not(Source.EMPTY, like);
        assertSurvivors(new ParquetPushedExpressions(List.of(notLike)), blocks, 3, reusable, new int[] {});
    }

    /** StartsWith on a missing column yields no survivors. */
    public void testStartsWithMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression expr = new StartsWith(Source.EMPTY, attr("missing", DataType.KEYWORD), lit(new BytesRef("foo"), DataType.KEYWORD));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 3, reusable, new int[] {});
    }

    /** NOT StartsWith on a missing column yields no survivors. */
    public void testNotStartsWithMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression expr = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, attr("missing", DataType.KEYWORD), lit(new BytesRef("foo"), DataType.KEYWORD))
        );
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 3, reusable, new int[] {});
    }

    /** EndsWith on a missing column yields no survivors. */
    public void testEndsWithMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression expr = new EndsWith(Source.EMPTY, attr("missing", DataType.KEYWORD), lit(new BytesRef("bar"), DataType.KEYWORD));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 3, reusable, new int[] {});
    }

    /** Contains on a missing column yields no survivors. */
    public void testContainsMissingColumn() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        Expression expr = new Contains(Source.EMPTY, attr("missing", DataType.KEYWORD), lit(new BytesRef("baz"), DataType.KEYWORD));
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, 3, reusable, new int[] {});
    }

    /**
     * And(likeOnAbsentColumn, comparisonOnPresentColumn): the And short-circuits on the empty mask
     * and yields no survivors regardless of the comparison's result.
     */
    public void testAndWithLikeOnMissingColumnAndPresentComparison() {
        long[] values = { 10L, 20L, 30L };
        Block presentBlock = blockFactory.newLongArrayVector(values, values.length).asBlock();
        try (presentBlock) {
            Map<String, Block> blocks = new HashMap<>();
            blocks.put("score", presentBlock);
            WordMask reusable = new WordMask();

            // "missing" absent, "score" present with all rows > 5 (comparison passes all 3 rows).
            Expression like = new WildcardLike(Source.EMPTY, attr("missing", DataType.KEYWORD), new WildcardPattern("*foo*"));
            Expression comparison = new GreaterThan(Source.EMPTY, attr("score", DataType.LONG), lit(5L, DataType.LONG), null);
            Expression and = new And(Source.EMPTY, like, comparison);
            assertSurvivors(new ParquetPushedExpressions(List.of(and)), blocks, 3, reusable, new int[] {});
        }
    }

    /**
     * Or(likeOnAbsentColumn, comparisonOnPresentColumn): the absent-column LIKE returns an empty
     * mask (not null), so the Or result is exactly the comparison's survivors — more precise than
     * the old behavior where the null sentinel made the entire Or null ("all survive").
     */
    public void testOrWithLikeOnMissingColumnAndPresentComparison() {
        long[] values = { 10L, 20L, 30L };
        Block presentBlock = blockFactory.newLongArrayVector(values, values.length).asBlock();
        try (presentBlock) {
            Map<String, Block> blocks = new HashMap<>();
            blocks.put("score", presentBlock);
            WordMask reusable = new WordMask();

            // "missing" absent, "score > 15" matches rows 1 and 2.
            Expression like = new WildcardLike(Source.EMPTY, attr("missing", DataType.KEYWORD), new WildcardPattern("*foo*"));
            Expression comparison = new GreaterThan(Source.EMPTY, attr("score", DataType.LONG), lit(15L, DataType.LONG), null);
            Expression or = new Or(Source.EMPTY, like, comparison);
            // Or(empty, {1,2}) = {1,2}
            assertSurvivors(new ParquetPushedExpressions(List.of(or)), blocks, 3, reusable, new int[] { 1, 2 });
        }
    }

    /**
     * A LIKE whose field is not a NamedExpression still yields the conservative all-survive sentinel
     * (null), because there is no column name to check for absence.
     */
    public void testLikeOnNonNamedExpressionFieldYieldsNull() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        // A Literal is not a NamedExpression — namedBlock returns null and missingColumnMask
        // also returns null (the field-is-not-NamedExpression branch).
        Expression field = lit(new BytesRef("constant"), DataType.KEYWORD);
        Expression like = new WildcardLike(Source.EMPTY, field, new WildcardPattern("*foo*"));
        WordMask result = new ParquetPushedExpressions(List.of(like)).evaluateFilter(blocks, 3, reusable);
        assertNull(result);
    }

    /**
     * A LIKE on a virtual column (e.g. _file.name) that has no block still yields the conservative
     * all-survive sentinel. Virtual columns are materialized downstream with real values; returning
    * an empty mask would drop every row of the file. See and #149393.
     */
    public void testLikeOnVirtualColumnWithNoBlockYieldsNull() {
        Map<String, Block> blocks = new HashMap<>();
        WordMask reusable = new WordMask();

        // ExternalMetadataAttribute implements VirtualAttribute -> isVirtualColumn returns true.
        Expression field = new ExternalMetadataAttribute(Source.EMPTY, "_file.name", DataType.KEYWORD);
        Expression like = new WildcardLike(Source.EMPTY, field, new WildcardPattern("*foo*"));
        WordMask result = new ParquetPushedExpressions(List.of(like)).evaluateFilter(blocks, 3, reusable);
        assertNull(result);
    }

    public void testWildcardLikeOrdinalDictionaryShortCircuit() {
        // Dictionary: ["apple", "application", "banana", "pineapple"] (4 entries).
        // Pattern "*app*" matches 0, 1, 3. Ordinal pattern repeated to satisfy
        // OrdinalBytesRefBlock#isDense (rows >= 2 * dictSize) and exercise the dictionary
        // short-circuit, which is the main perf win for high-volume LIKE pushdown.
        String[] dict = { "apple", "application", "banana", "pineapple" };
        int[] pattern = { 0, 1, 2, 3, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalIn(ordinals, 0, 1, 3);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*app*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testWildcardLikeOrdinalAndScalarAgree() {
        // Cross-check the dictionary short-circuit against the per-row scalar path on the same
        // logical data. Any divergence between paths indicates a bug in either the dictionary
        // mapping or the scalar loop.
        String[] dict = { "the", "quick", "brown", "fox", "jumps", "over", "the_lazy_dog" };
        int rowCount = 200;
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        Block ordinalsBlock = ordinalBlock(dict, randomOrdinals, null);
        Block plainBlock = plainBytesRefBlock(dict, randomOrdinals);
        try (ordinalsBlock; plainBlock) {
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*o*"));

            WordMask ordinalMask = new ParquetPushedExpressions(List.of(like)).evaluateFilter(
                Map.of("s", ordinalsBlock),
                rowCount,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(like)).evaluateFilter(
                Map.of("s", plainBlock),
                rowCount,
                new WordMask()
            );
            if (ordinalMask == null) {
                assertNull("ordinal returned null (all survive); plain must also", plainMask);
            } else {
                assertNotNull("ordinal produced a mask; plain must too", plainMask);
                assertArrayEquals(plainMask.survivingPositions(), ordinalMask.survivingPositions());
            }
        }
    }

    public void testWildcardLikeAutomatonIsCachedAcrossBatches() {
        // The same ParquetPushedExpressions instance is reused across batches. We directly assert
        // memoization via the package-private cache-size hook: after the first evaluateFilter the
        // cache holds exactly one entry, and after subsequent evaluations the size never grows —
        // proving the second-and-later calls hit the cache instead of rebuilding the automaton.
        // Outcome stability is checked too as a regression guard.
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("application"));
            builder.appendBytesRef(new BytesRef("banana"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);

            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*app*"));
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like));
            assertEquals("cache should start empty", 0, pushed.automatonCacheSizeForTesting());

            for (int i = 0; i < 3; i++) {
                WordMask mask = pushed.evaluateFilter(blocks, 3, new WordMask());
                assertNotNull("iteration " + i + " produced a null mask", mask);
                assertArrayEquals("iteration " + i + " survivors changed", new int[] { 0, 1 }, mask.survivingPositions());
                assertEquals("automaton should be compiled exactly once after iteration " + i, 1, pushed.automatonCacheSizeForTesting());
            }
        }
    }

    // ---- IN literal sets are built once per expression and block type, not per batch ----

    public void testInLiteralSetBuiltOnceAcrossBatchesAndSharedWithNot() {
        Block block = blockFactory.newLongArrayVector(new long[] { 1L, 2L, 3L, 4L, 5L }, 5).asBlock();
        Map<String, Block> blocks = Map.of("x", block);
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), longLiterals(2L, 4L));
        Expression not = new Not(Source.EMPTY, in);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in, not));
        for (int i = 0; i < 3; i++) {
            assertArrayEquals(
                new int[] { 1, 3 },
                pushed.evaluateExpressions(List.of(in), blocks, 5, new WordMask(), null).survivingPositions()
            );
            assertArrayEquals(
                new int[] { 0, 2, 4 },
                pushed.evaluateExpressions(List.of(not), blocks, 5, new WordMask(), null).survivingPositions()
            );
            assertEquals(1, pushed.inLiteralsCacheSizeForTesting());
            assertEquals(1, pushed.inLiteralSetBuildsForTesting());
        }
    }

    public void testInLiteralSetSameResultsOnPlainAndDictionaryPages() {
        String[] dict = new String[64];
        List<Expression> items = new ArrayList<>();
        Set<Integer> wanted = new HashSet<>();
        for (int i = 0; i < dict.length; i++) {
            dict[i] = "v" + i;
            if (i % 3 == 0) {
                items.add(lit(new BytesRef(dict[i]), DataType.KEYWORD));
                wanted.add(i);
            }
        }
        for (int i = 0; i < 500; i++) {
            items.add(lit(new BytesRef("miss" + i), DataType.KEYWORD));
        }
        int rows = 4 * dict.length;
        int[] ordinals = new int[rows];
        List<Integer> expected = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            ordinals[i] = randomIntBetween(0, dict.length - 1);
            if (wanted.contains(ordinals[i])) {
                expected.add(i);
            }
        }
        Expression in = new In(Source.EMPTY, attr("s", DataType.KEYWORD), items);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in));
        int[] expectedRows = expected.stream().mapToInt(Integer::intValue).toArray();
        try (OrdinalBytesRefBlock ordinal = ordinalBlock(dict, ordinals, null); var builder = blockFactory.newBytesRefBlockBuilder(rows)) {
            for (int ord : ordinals) {
                builder.appendBytesRef(new BytesRef(dict[ord]));
            }
            try (Block plain = builder.build()) {
                Map<Expression, boolean[]> dictCache = new IdentityHashMap<>();
                for (int i = 0; i < 2; i++) {
                    assertArrayEquals(expectedRows, survivors(pushed, Map.of("s", plain), rows, null));
                    assertArrayEquals(expectedRows, survivors(pushed, Map.of("s", ordinal), rows, dictCache));
                }
            }
        }
        assertEquals(1, pushed.inLiteralSetBuildsForTesting());
    }

    public void testInLiteralSetPerBlockType() {
        // The same instance may meet the IN on another block type; each type's set is built once and kept, so
        // alternating types never rebuild.
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), longLiterals(2L, 4L));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in));
        Block ints = blockFactory.newIntArrayVector(new int[] { 1, 2, 3, 4 }, 4).asBlock();
        Block longs = blockFactory.newLongArrayVector(new long[] { 4L, 3L, 2L, 1L }, 4).asBlock();
        for (int i = 0; i < 2; i++) {
            assertArrayEquals(new int[] { 1, 3 }, survivors(pushed, Map.of("x", ints), 4, null));
            assertArrayEquals(new int[] { 0, 2 }, survivors(pushed, Map.of("x", longs), 4, null));
        }
        assertEquals(1, pushed.inLiteralsCacheSizeForTesting());
        assertEquals(2, pushed.inLiteralSetBuildsForTesting());
    }

    public void testInLiteralSetConcurrentBatches() {
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), longLiterals(2L, 4L));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in));
        Block ints = blockFactory.newIntArrayVector(new int[] { 1, 2, 3, 4 }, 4).asBlock();
        Block longs = blockFactory.newLongArrayVector(new long[] { 4L, 3L, 2L, 1L }, 4).asBlock();
        runInParallel(8, t -> {
            for (int i = 0; i < 100; i++) {
                boolean useInts = (t + i) % 2 == 0;
                int[] actual = survivors(pushed, Map.of("x", useInts ? ints : longs), 4, null);
                assertArrayEquals(useInts ? new int[] { 1, 3 } : new int[] { 0, 2 }, actual);
            }
        });
        // Racing first uses may build a set more than once, so only the entry count is exact here.
        assertEquals(1, pushed.inLiteralsCacheSizeForTesting());
    }

    public void testInLiteralSetAfterAllNullBatch() {
        // ConstantNullBlock is an IntBlock too: an all-null batch first must not build (and fail on) an int set.
        Expression in = new In(Source.EMPTY, attr("s", DataType.KEYWORD), List.of(lit(new BytesRef("b"), DataType.KEYWORD)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in));
        try (Block nulls = blockFactory.newConstantNullBlock(3); var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            assertArrayEquals(new int[0], survivors(pushed, Map.of("s", nulls), 3, null));
            assertEquals(0, pushed.inLiteralSetBuildsForTesting());
            builder.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            try (Block block = builder.build()) {
                assertArrayEquals(new int[] { 1 }, survivors(pushed, Map.of("s", block), 3, null));
            }
        }
        assertEquals(1, pushed.inLiteralSetBuildsForTesting());
    }

    public void testDeclinedInStaysDeclinedAcrossBatches() {
        Block block = blockFactory.newLongArrayVector(new long[] { 1L, 2L, 3L }, 3).asBlock();
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), List.of(lit(2L, DataType.LONG), attr("y", DataType.LONG)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in));
        for (int i = 0; i < 2; i++) {
            assertNull(pushed.evaluateFilter(Map.of("x", block), 3, new WordMask()));
        }
        assertEquals(1, pushed.inLiteralsCacheSizeForTesting());
        assertEquals(0, pushed.inLiteralSetBuildsForTesting());
    }

    public void testMvIntersectsLiteralSetBuiltOnceApartFromIn() {
        Block block = blockFactory.newLongArrayVector(new long[] { 10L, 20L, 30L }, 3).asBlock();
        Expression mv = new MvIntersects(Source.EMPTY, attr("x", DataType.LONG), new Literal(Source.EMPTY, List.of(20L), DataType.LONG));
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), longLiterals(10L, 20L));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(mv, in));
        for (int i = 0; i < 3; i++) {
            assertArrayEquals(new int[] { 1 }, survivors(pushed, Map.of("x", block), 3, null));
        }
        assertEquals(2, pushed.inLiteralsCacheSizeForTesting());
        assertEquals(2, pushed.inLiteralSetBuildsForTesting());
    }

    public void testInLiteralSetDoubleAndBoolean() {
        Expression d = new In(Source.EMPTY, attr("d", DataType.DOUBLE), List.of(lit(1.5, DataType.DOUBLE), lit(-0.0, DataType.DOUBLE)));
        Expression b = new In(Source.EMPTY, attr("b", DataType.BOOLEAN), List.of(lit(true, DataType.BOOLEAN)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(d, b));
        Map<String, Block> blocks = Map.of(
            "d",
            blockFactory.newDoubleArrayVector(new double[] { 1.5, 0.0, -0.0, 2.0 }, 4).asBlock(),
            "b",
            blockFactory.newBooleanArrayVector(new boolean[] { true, true, true, false }, 4).asBlock()
        );
        for (int i = 0; i < 2; i++) {
            assertArrayEquals(new int[] { 0, 2 }, survivors(pushed, blocks, 4, null));
        }
        assertEquals(2, pushed.inLiteralSetBuildsForTesting());
    }

    public void testAllNullLiteralsStayDeclinedAcrossBatches() {
        Block block = blockFactory.newLongArrayVector(new long[] { 1L, 2L, 3L }, 3).asBlock();
        Expression in = new In(Source.EMPTY, attr("x", DataType.LONG), List.of(lit(null, DataType.LONG)));
        Expression mv = new MvIntersects(
            Source.EMPTY,
            attr("x", DataType.LONG),
            new Literal(Source.EMPTY, Arrays.asList((Object) null), DataType.LONG)
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(in, mv));
        for (int i = 0; i < 2; i++) {
            assertNull(pushed.evaluateFilter(Map.of("x", block), 3, new WordMask()));
        }
        assertEquals(2, pushed.inLiteralsCacheSizeForTesting());
        assertEquals(0, pushed.inLiteralSetBuildsForTesting());
    }

    private static List<Expression> longLiterals(long... values) {
        return Arrays.stream(values).mapToObj(v -> (Expression) lit(v, DataType.LONG)).toList();
    }

    private static int[] survivors(
        ParquetPushedExpressions pushed,
        Map<String, Block> blocks,
        int rows,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        WordMask mask = pushed.evaluateExpressions(pushed.expressions(), blocks, rows, new WordMask(), dictCache);
        return mask == null ? IntStream.range(0, rows).toArray() : mask.survivingPositions();
    }

    public void testWildcardLikeUtf8Bytes() {
        // Pins UTF-32 -> UTF-8 byte handling for non-ASCII characters. The single-arg
        // ByteRunAutomaton constructor used in evaluateWildcardLike performs the conversion
        // internally; using the (Automaton, true) form would silently break this test.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("café"));
            builder.appendBytesRef(new BytesRef("Café"));
            builder.appendBytesRef(new BytesRef("naïve"));
            builder.appendBytesRef(new BytesRef("plain"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            WordMask reusable = new WordMask();

            // Case-sensitive "*café*" matches index 0 only — "Café" has uppercase C.
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*café*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, new WordMask(), new int[] { 0 });

            // Case-insensitive "*café*" matches both "café" and "Café".
            Expression likeCi = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*café*"), true);
            assertSurvivors(new ParquetPushedExpressions(List.of(likeCi)), blocks, 4, reusable, new int[] { 0, 1 });
        }
    }

    public void testWildcardLikePredicateColumnNamesIncludesField() {
        // Without including the WildcardLike field in predicateColumnNames, the late-mat path
        // would not request the column from the reader and the predicate would always evaluate
        // against a missing block (returning null/all-survive). This test pins the contract.
        Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like));
        assertEquals(java.util.Set.of("url"), pushed.predicateColumnNames());
    }

    // Shape-detection unit tests live in StringPatternTests now that Parquet maps
    // WildcardPattern.shape(). The evaluator tests below cross-check dispatch on representative LIKE patterns.

    public void testWildcardLikeContainsLiteralOrdinalDictionaryAgreesWithAutomaton() {
        // Cross-checks the SIMD contains path against the per-row scalar path on a dictionary
        // mixing entries above and below the ~24-byte SIMD activation threshold. Long URLs
        // exercise the Panama path inside ESVectorUtil#contains; the short "google" entry exercises
        // the scalar fallback inside the same helper. Any divergence between the two evaluator
        // paths (ordinal short-circuit vs per-row) surfaces as a failure.
        String[] dict = {
            "https://www.google.com/search?q=elasticsearch",
            "https://github.com/elastic/elasticsearch/issues",
            "https://www.bing.com/search?q=opensearch",
            "https://duckduckgo.com/?q=lucene+vector",
            "https://www.google.com/maps/place/London",
            "https://stackoverflow.com/questions/tagged/lucene",
            "google" };
        int rowCount = 200;
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        Block ordinalsBlock = ordinalBlock(dict, randomOrdinals, null);
        Block plainBlock = plainBytesRefBlock(dict, randomOrdinals);
        try (ordinalsBlock; plainBlock) {
            // Each entry exercises a distinct WildcardPattern.shape() branch through the affix-contains
            // dispatch (or its automaton fallback). The shape is a pre-existing cache key so the
            // dispatch is exercised end-to-end for every pattern; ordinal vs plain must agree on
            // every row, every pattern.
            for (String pattern : new String[] {
                "*google*",         // *literal*
                "*google.com*",     // *literal*
                "*xyz*",            // *literal* with no match anywhere
                "https*",           // prefix*
                "*lucene",          // *suffix
                "https*lucene",     // prefix*suffix (both ends fixed, no middle literal)
                "https*google*",    // prefix*literal*
                "*google*com",      // *literal*suffix
                "https*google*com", // prefix*literal*suffix (full affix-contains)
                "*go?gle*"          // automaton fallback (single-char wildcard)
            }) {
                Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern(pattern));

                WordMask ordinalMask = new ParquetPushedExpressions(List.of(like)).evaluateFilter(
                    Map.of("s", ordinalsBlock),
                    rowCount,
                    new WordMask()
                );
                WordMask plainMask = new ParquetPushedExpressions(List.of(like)).evaluateFilter(
                    Map.of("s", plainBlock),
                    rowCount,
                    new WordMask()
                );
                if (ordinalMask == null) {
                    assertNull("pattern [" + pattern + "]: ordinal returned null (all survive); plain must also", plainMask);
                } else {
                    assertNotNull("pattern [" + pattern + "]: ordinal produced a mask; plain must too", plainMask);
                    assertArrayEquals(
                        "pattern [" + pattern + "]: ordinal and plain masks diverge",
                        plainMask.survivingPositions(),
                        ordinalMask.survivingPositions()
                    );
                }
            }
        }
    }

    public void testWildcardLikeContainsLiteralScalarPath() {
        // Direct functional test of the SIMD contains path through a plain BytesRefBlock — values
        // are deliberately mixed: long enough to clear the SIMD activation threshold, short enough
        // to exercise the scalar fallback inside ESVectorUtil#contains, and one null for SQL TVL.
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("https://www.google.com/maps")); // long, contains "google"
            builder.appendBytesRef(new BytesRef("google")); // short, contains "google"
            builder.appendBytesRef(new BytesRef("https://www.bing.com/")); // long, no "google"
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("Google")); // wrong case, must NOT match case-sensitive *google*
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*google*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 5, new WordMask(), new int[] { 0, 1 });
        }
    }

    public void testStringEqualsRoutesThroughByteMatchers() {
        // Sanity-pin: Equals on KEYWORD now dispatches via ByteMatchers#equals (Arrays#equals
        // intrinsic + length pre-check) rather than BytesRef#compareTo. The functional answer must
        // not change. Mixed-length values exercise the length pre-check fast path.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("application")); // longer — length pre-check rejects
            builder.appendBytesRef(new BytesRef("appl")); // shorter — length pre-check rejects
            builder.appendBytesRef(new BytesRef("apple")); // equal again
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression eq = new Equals(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(eq)), blocks, 4, new WordMask(), new int[] { 0, 3 });
        }
    }

    public void testStringLessThanOnPlainBytesRefBlockUsesCompareTo() {
        // The Equals/NotEquals refactor introduced a Predicate-based dispatch in the BytesRefBlock
        // path; ordered comparisons (LT, LE, GT, GE) must keep the lex-order semantics of
        // BytesRef#compareTo. Pin the wire-up on a plain (non-dictionary) block — the existing
        // testOrdinalLessThanComparesDictionaryEntries only covers the dictionary path.
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendBytesRef(new BytesRef("cherry"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("aardvark")); // sorts before "apple"
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            // s < "banana" -> matches "apple" (0) and "aardvark" (4); null (3) excluded by SQL TVL.
            Expression lt = new LessThan(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("banana"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(lt)), blocks, 5, new WordMask(), new int[] { 0, 4 });
        }
    }

    public void testStringNotEqualsRoutesThroughByteMatchers() {
        // Cross-pin: NotEquals must agree with the inverse of Equals on the same data, including
        // the SQL-TVL null exclusion (nulls are not survivors of either Equals or NotEquals).
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("apple"));
            builder.appendBytesRef(new BytesRef("banana"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("cherry"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression ne = new NotEquals(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("apple"), DataType.KEYWORD), null);
            // Index 2 is null — must NOT survive (SQL TVL).
            assertSurvivors(new ParquetPushedExpressions(List.of(ne)), blocks, 4, new WordMask(), new int[] { 1, 3 });
        }
    }

    public void testWildcardLikeAffixContainsFullShape() {
        // Pins the prefix*literal*suffix dispatch end-to-end with a known survivor set. The
        // pattern carries all three components; rows are designed so each fails in a distinct way:
        // index 0 matches all three, index 1 fails the prefix, index 2 fails the suffix, index 3
        // fails the middle literal. Without affixContains routing the literal to the middle slice,
        // the substring scan would spuriously accept index 4 (literal lives in the prefix region).
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("https://www.google.com")); // 0: matches everything
            builder.appendBytesRef(new BytesRef("ftp://www.google.com")); // 1: prefix mismatch
            builder.appendBytesRef(new BytesRef("https://www.google.org")); // 2: suffix mismatch
            builder.appendBytesRef(new BytesRef("https://www.bing.com")); // 3: middle mismatch
            builder.appendBytesRef(new BytesRef("googleSurprise.com")); // 4: middle 'google' lives in prefix region — must NOT match
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("https*google*com"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 5, new WordMask(), new int[] { 0 });
        }
    }

    public void testWildcardLikePrefixOnlyShapeUsesByteMatchers() {
        // Functional pin for the prefix*-shape dispatch through WildcardPattern.shape().
        // Equivalent semantics to a plain StartsWith but reaches the affix-contains path through
        // WildcardLike, exercising the shared ByteMatchers#startsWith primitive on both prefixes
        // shorter and longer than the JDK partial-inline window.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("https://www.google.com"));
            builder.appendBytesRef(new BytesRef("https://github.com/"));
            builder.appendBytesRef(new BytesRef("ftp://example.com"));
            builder.appendBytesRef(new BytesRef("https"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("https://*"));
            // Index 3 ("https") is shorter than the prefix and must be rejected by the length pre-check.
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, new WordMask(), new int[] { 0, 1 });
        }
    }

    public void testWildcardLikeSuffixOnlyShapeUsesByteMatchers() {
        // Functional pin for the *suffix-shape dispatch — there was no EndsWith evaluator before
        // this change, so this is the first time the suffix-only LIKE shape gets a typed fast path.
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("photo.jpg"));
            builder.appendBytesRef(new BytesRef("ARCHIVE.JPG")); // case mismatch — must NOT match
            builder.appendBytesRef(new BytesRef("doc.pdf"));
            builder.appendBytesRef(new BytesRef(".jpg"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*.jpg"));
            // Index 3 (".jpg") is exactly the suffix — endsWith on a value of equal length is true.
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 4, new WordMask(), new int[] { 0, 3 });
        }
    }

    public void testWildcardLikePrefixSuffixShapeUsesByteMatchers() {
        // prefix*suffix has both ends fixed and no middle literal. Dispatch must rely on
        // startsWith + endsWith, with the combined-length guard preventing prefix and suffix
        // from overlapping inside a too-short value.
        try (var builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("https://www.example.com")); // 0: full match
            builder.appendBytesRef(new BytesRef("https://example.org")); // 1: wrong suffix
            builder.appendBytesRef(new BytesRef("ftp://example.com")); // 2: wrong prefix
            builder.appendBytesRef(new BytesRef("https://com")); // 3: prefix+suffix exactly fill the value (length 11) — match
            builder.appendBytesRef(new BytesRef("https:/")); // 4: shorter than prefix — combined-length guard rejects
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("https://*com"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 5, new WordMask(), new int[] { 0, 3 });
        }
    }

    public void testWildcardLikeContainsLiteralCaseInsensitiveStillCorrect() {
        // Case-insensitive *literal* is intentionally NOT on the SIMD path (lowercasing the haystack
        // would defeat the SIMD win). It must still produce the case-insensitive answer via the
        // automaton fallback.
        try (var builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("https://www.google.com/"));
            builder.appendBytesRef(new BytesRef("https://www.GOOGLE.com/maps"));
            builder.appendBytesRef(new BytesRef("https://www.bing.com/"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*google*"), true);
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 3, new WordMask(), new int[] { 0, 1 });
        }
    }

    public void testWildcardLikeContainsLiteralNotOnOrdinalDictionaryAgreesWithAutomaton() {
        // NOT (col LIKE *literal*) on an OrdinalBytesRefBlock now goes through the SIMD matcher
        // for the inner LIKE before the TVL null-fixup and the negate. The existing NOT tests
        // (testWildcardLikeNotInvertsAndExcludesNulls etc.) only cover plain BytesRefBlocks, so
        // they would not catch a bug where the dictionary scatter or the ordinal-mode null fixup
        // disagreed with the per-row scalar path under the new matcher. Cross-check the two paths
        // on a small fixed layout that includes a null row to exercise SQL three-valued logic.
        String[] dict = { "https://www.google.com/maps", "https://www.bing.com/", "google" };
        // 7 rows: ordinal 0 (match), 1 (no-match), 2 (match), null, 0 (match), 1 (no-match), 2 (match)
        int[] ordinals = { 0, 1, 2, 0, 0, 1, 2 };
        boolean[] nulls = { false, false, false, true, false, false, false };
        Block ordinalsBlock = ordinalBlock(dict, ordinals, nulls);
        // Plain block must reflect the same null mask, not just the ordinals.
        Block plainBlock;
        try (var builder = blockFactory.newBytesRefBlockBuilder(ordinals.length)) {
            for (int i = 0; i < ordinals.length; i++) {
                if (nulls[i]) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(new BytesRef(dict[ordinals[i]]));
                }
            }
            plainBlock = builder.build();
        }
        try (ordinalsBlock; plainBlock) {
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*google*"));
            Expression not = new Not(Source.EMPTY, like);

            WordMask ordinalMask = new ParquetPushedExpressions(List.of(not)).evaluateFilter(
                Map.of("s", ordinalsBlock),
                ordinals.length,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(not)).evaluateFilter(
                Map.of("s", plainBlock),
                ordinals.length,
                new WordMask()
            );
            // Survivors: NOT *google* on dict {0=match, 1=no-match, 2=match} excluding the null row.
            // -> ordinals 1 only (positions 1 and 5).
            int[] expected = new int[] { 1, 5 };
            assertNotNull(ordinalMask);
            assertNotNull(plainMask);
            assertArrayEquals("plain NOT survivors", expected, plainMask.survivingPositions());
            assertArrayEquals("ordinal NOT survivors must agree with plain", expected, ordinalMask.survivingPositions());
        }
    }

    public void testWildcardLikeContainsLiteralEscapeStillCorrect() {
        // *foo\*bar* unescapes in WildcardPattern.shape() to Contains("foo*bar") and DOES take
        // the affixContains fast path. Survivors stay the same: only the value with a literal '*'
        // matches. This used to stay on the automaton because the DF parser rejected any '\\'.
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("xfoo*barx"));
            builder.appendBytesRef(new BytesRef("xfooXbarx"));
            Block block = builder.build();
            Map<String, Block> blocks = Map.of("s", block);
            Expression like = new WildcardLike(Source.EMPTY, attr("s", DataType.KEYWORD), new WildcardPattern("*foo\\*bar*"));
            assertSurvivors(new ParquetPushedExpressions(List.of(like)), blocks, 2, new WordMask(), new int[] { 0 });
        }
    }

    public void testOrdinalStartsWithMatchesDictionaryPrefix() {
        // STARTS_WITH(x, "ap") -> matching entries are "apple" (0) and "application" (1).
        int[] pattern = { 0, 1, 2, 0, 2 };
        int[] ordinals = repeatPattern(pattern, 24);
        Block block = ordinalBlock(new String[] { "apple", "application", "banana" }, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalIn(ordinals, 0, 1);
            Expression expr = new StartsWith(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("ap"), DataType.KEYWORD));
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalRespectsNullPositions() {
        // Dictionary: ["X", "Y"] with interleaved nulls. Even null rows still occupy ordinal
        // slots in the underlying IntBlock, so the dense check uses the full row count.
        int[] pattern = { 0, 0, 1, 0, 0 };
        boolean[] nullPattern = { false, true, false, false, true };
        int[] ordinals = repeatPattern(pattern, 25);
        boolean[] nulls = repeatBoolPattern(nullPattern, 25);
        Block block = ordinalBlock(new String[] { "X", "Y" }, ordinals, nulls);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            int[] expected = positionsWithOrdinalAndNotNull(ordinals, nulls, 0);
            Expression expr = new Equals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("X"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, expected);
        }
    }

    public void testOrdinalSparseDictionaryFallsBackToScalarPath() {
        // Dictionary size > rowCount / 2 -> OrdinalBytesRefBlock#isDense returns false, so
        // the dictionary short-circuit is skipped. The scalar BytesRefBlock branch must
        // still produce correct results for the same predicate. This test guards the gate.
        // 6-entry dict, 8 rows -> rows < 2 * dictSize, so the block is not dense.
        String[] dict = { "a0", "a1", "a2", "a3", "a4", "a5" };
        int[] ordinals = { 0, 1, 2, 3, 4, 5, 0, 1 };
        Block block = ordinalBlock(dict, ordinals, null);
        try (block) {
            Map<String, Block> blocks = Map.of("x", block);
            WordMask reusable = new WordMask();
            Expression expr = new Equals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("a3"), DataType.KEYWORD), null);
            assertSurvivors(new ParquetPushedExpressions(List.of(expr)), blocks, ordinals.length, reusable, new int[] { 3 });
        }
    }

    public void testOrdinalShortCircuitMatchesScalarPathSemantics() {
        // Cross-check the dictionary fast path against the scalar per-row path under several
        // shapes: (a) a randomized partial-match case, (b) a deterministic "all rows match"
        // case that exercises evaluateFilter's null-mask optimization, and (c) a deterministic
        // "no rows match" case. Any divergence between the two paths surfaces as a failure.
        String[] dict = { "the", "quick", "brown", "fox", "jumps" };
        int rowCount = 200;

        // (a) Random partial match.
        int[] randomOrdinals = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            randomOrdinals[i] = randomIntBetween(0, dict.length - 1);
        }
        BytesRef randomLiteral = new BytesRef(dict[randomIntBetween(0, dict.length - 1)]);
        assertOrdinalAndScalarAgree(dict, randomOrdinals, randomLiteral);

        // (b) Every row matches the literal -> evaluateFilter should return null (all survive).
        int matchOrdinal = randomIntBetween(0, dict.length - 1);
        int[] allMatchOrdinals = new int[rowCount];
        Arrays.fill(allMatchOrdinals, matchOrdinal);
        assertOrdinalAndScalarAgree(dict, allMatchOrdinals, new BytesRef(dict[matchOrdinal]));

        // (c) No row matches the literal -> evaluateFilter should return an empty mask.
        int presentOrdinal = randomIntBetween(0, dict.length - 1);
        int[] noMatchOrdinals = new int[rowCount];
        Arrays.fill(noMatchOrdinals, presentOrdinal);
        assertOrdinalAndScalarAgree(dict, noMatchOrdinals, new BytesRef("never_in_dict"));
    }

    private void assertOrdinalAndScalarAgree(String[] dict, int[] ordinals, BytesRef literal) {
        int rowCount = ordinals.length;
        Block ordinalBlock = ordinalBlock(dict, ordinals, null);
        Block plainBlock = plainBytesRefBlock(dict, ordinals);
        try (ordinalBlock; plainBlock) {
            Expression expr = new Equals(Source.EMPTY, attr("x", DataType.KEYWORD), lit(literal, DataType.KEYWORD), null);

            WordMask ordinalMask = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(
                Map.of("x", ordinalBlock),
                rowCount,
                new WordMask()
            );
            WordMask plainMask = new ParquetPushedExpressions(List.of(expr)).evaluateFilter(
                Map.of("x", plainBlock),
                rowCount,
                new WordMask()
            );
            if (ordinalMask == null) {
                assertNull("ordinal returned null (all survive); plain must also", plainMask);
            } else {
                assertNotNull("ordinal produced a mask; plain must too", plainMask);
                assertArrayEquals(plainMask.survivingPositions(), ordinalMask.survivingPositions());
            }
        }
    }

    // ---- helpers ----

    /**
     * Builds an {@link OrdinalBytesRefBlock} from a string dictionary plus per-row ordinals
     * and an optional null mask. The block is owned by the caller and must be closed.
     */
    private OrdinalBytesRefBlock ordinalBlock(String[] dict, int[] ordinals, boolean[] nulls) {
        BytesRefVector dictVector = null;
        IntBlock ordinalsBlock = null;
        boolean success = false;
        try (BytesRefVector.Builder dictBuilder = blockFactory.newBytesRefVectorBuilder(dict.length)) {
            for (String s : dict) {
                dictBuilder.appendBytesRef(new BytesRef(s));
            }
            dictVector = dictBuilder.build();
            try (IntBlock.Builder ordinalsBuilder = blockFactory.newIntBlockBuilder(ordinals.length)) {
                for (int i = 0; i < ordinals.length; i++) {
                    if (nulls != null && nulls[i]) {
                        ordinalsBuilder.appendNull();
                    } else {
                        ordinalsBuilder.appendInt(ordinals[i]);
                    }
                }
                ordinalsBlock = ordinalsBuilder.build();
            }
            OrdinalBytesRefBlock result = new OrdinalBytesRefBlock(ordinalsBlock, dictVector);
            success = true;
            return result;
        } finally {
            if (success == false) {
                if (ordinalsBlock != null) ordinalsBlock.close();
                if (dictVector != null) dictVector.close();
            }
        }
    }

    /**
     * Builds an equivalent plain {@link Block} (BytesRefBlock) by materializing each row.
     * Used by {@link #testOrdinalShortCircuitMatchesScalarPathSemantics} to cross-check
     * that the dictionary fast path yields the same survivors as the per-row path.
     */
    private Block plainBytesRefBlock(String[] dict, int[] ordinals) {
        try (var builder = blockFactory.newBytesRefBlockBuilder(ordinals.length)) {
            for (int o : ordinals) {
                builder.appendBytesRef(new BytesRef(dict[o]));
            }
            return builder.build();
        }
    }

    /** Repeats {@code pattern} {@code times} times to produce a longer ordinal sequence. */
    private static int[] repeatPattern(int[] pattern, int times) {
        int[] out = new int[pattern.length * times];
        for (int t = 0; t < times; t++) {
            System.arraycopy(pattern, 0, out, t * pattern.length, pattern.length);
        }
        return out;
    }

    private static boolean[] repeatBoolPattern(boolean[] pattern, int times) {
        boolean[] out = new boolean[pattern.length * times];
        for (int t = 0; t < times; t++) {
            System.arraycopy(pattern, 0, out, t * pattern.length, pattern.length);
        }
        return out;
    }

    // ---- Multivalue block tests ----

    // Block layout for most MV int tests: pos0=[1,2] (MV), pos1=[3] (SV), pos2=null, pos3=[7,5] (MV)

    public void testEqualsOnMultivalueIntBlock() {
        Block block = buildMvIntBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("v", block);
            WordMask reusable = new WordMask();
            Equals equals = new Equals(Source.EMPTY, attr("v", DataType.INTEGER), lit(3, DataType.INTEGER), null);
            // only pos1 (single-value 3) must survive; pos0 and pos3 are MV, pos2 is null
            assertSurvivors(new ParquetPushedExpressions(List.of(equals)), blocks, 4, reusable, new int[] { 1 });
        }
    }

    public void testNotEqualsOnMultivalueIntBlock() {
        Block block = buildMvIntBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("v", block);
            WordMask reusable = new WordMask();
            // NOT(v == 7): pos1 (single-value 3, not equal to 7) survives; MV/null positions excluded
            Not not = new Not(Source.EMPTY, new Equals(Source.EMPTY, attr("v", DataType.INTEGER), lit(7, DataType.INTEGER), null));
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 4, reusable, new int[] { 1 });
        }
    }

    public void testInOnMultivalueIntBlock() {
        Block block = buildMvIntBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("v", block);
            WordMask reusable = new WordMask();
            In in = new In(Source.EMPTY, attr("v", DataType.INTEGER), List.of(lit(3, DataType.INTEGER), lit(7, DataType.INTEGER)));
            // pos3 has value 7 but is MV — must not survive; only pos1 (single-value 3) survives
            assertSurvivors(new ParquetPushedExpressions(List.of(in)), blocks, 4, reusable, new int[] { 1 });
        }
    }

    public void testRangeOnMultivalueIntBlock() {
        Block block = buildMvIntBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("v", block);
            WordMask reusable = new WordMask();
            Range range = new Range(
                Source.EMPTY,
                attr("v", DataType.INTEGER),
                lit(2, DataType.INTEGER),
                true,
                lit(6, DataType.INTEGER),
                true,
                ZoneOffset.UTC
            );
            // pos1 (value 3) is in [2,6]; MV and null positions excluded
            assertSurvivors(new ParquetPushedExpressions(List.of(range)), blocks, 4, reusable, new int[] { 1 });
        }
    }

    // Block layout for int MV tests: pos0=[1,2] (MV), pos1=3 (SV), pos2=null, pos3=[7,5] (MV)

    private Block buildMvIntBlock() {
        try (var b = blockFactory.newIntBlockBuilder(4)) {
            b.beginPositionEntry().appendInt(1).appendInt(2).endPositionEntry();
            b.appendInt(3);
            b.appendNull();
            b.beginPositionEntry().appendInt(7).appendInt(5).endPositionEntry();
            return b.build();
        }
    }

    // Block layout for BytesRef MV tests: pos0=["Senior Dev"] (SV), pos1=["Architect","Senior X"] (MV), pos2=["Manager"] (SV)

    private Block buildTagsMvBlock() {
        try (var b = blockFactory.newBytesRefBlockBuilder(3)) {
            b.beginPositionEntry().appendBytesRef(new BytesRef("Senior Dev")).endPositionEntry();
            b.beginPositionEntry().appendBytesRef(new BytesRef("Architect")).appendBytesRef(new BytesRef("Senior X")).endPositionEntry();
            b.beginPositionEntry().appendBytesRef(new BytesRef("Manager")).endPositionEntry();
            return b.build();
        }
    }

    public void testStartsWithOnMultivalueBytesRefBlock() {
        Block block = buildTagsMvBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("tags", block);
            WordMask reusable = new WordMask();
            StartsWith startsWith = new StartsWith(
                Source.EMPTY,
                attr("tags", DataType.KEYWORD),
                lit(new BytesRef("Sen"), DataType.KEYWORD)
            );
            // pos0 (single-value "Senior Dev") starts with "Sen"; pos1 is MV (excluded even though "Senior X" matches)
            assertSurvivors(new ParquetPushedExpressions(List.of(startsWith)), blocks, 3, reusable, new int[] { 0 });
        }
    }

    public void testNotStartsWithOnMultivalueBytesRefBlock() {
        Block block = buildTagsMvBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("tags", block);
            WordMask reusable = new WordMask();
            Not not = new Not(
                Source.EMPTY,
                new StartsWith(Source.EMPTY, attr("tags", DataType.KEYWORD), lit(new BytesRef("Sen"), DataType.KEYWORD))
            );
            // pos0 matches → excluded; pos1 is MV → excluded; pos2 ("Manager") doesn't match → survives
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, reusable, new int[] { 2 });
        }
    }

    public void testWildcardLikeMatchesAllOnMultivalueBytesRefBlock() {
        // Block: pos0=["hello"] (SV), pos1=["a","b"] (MV), pos2=null
        try (var b = blockFactory.newBytesRefBlockBuilder(3)) {
            b.beginPositionEntry().appendBytesRef(new BytesRef("hello")).endPositionEntry();
            b.beginPositionEntry().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).endPositionEntry();
            b.appendNull();
            Block block = b.build();
            Map<String, Block> blocks = Map.of("tags", block);
            WordMask reusable = new WordMask();
            WildcardLike wildcard = new WildcardLike(Source.EMPTY, attr("tags", DataType.KEYWORD), new WildcardPattern("*"));
            // "LIKE *" on MV row is null in scalar context; only SV non-null pos0 survives
            assertSurvivors(new ParquetPushedExpressions(List.of(wildcard)), blocks, 3, reusable, new int[] { 0 });
        }
    }

    public void testWildcardLikeOnMultivalueBytesRefBlock() {
        Block block = buildTagsMvBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("tags", block);
            WordMask reusable = new WordMask();
            WildcardLike wildcard = new WildcardLike(Source.EMPTY, attr("tags", DataType.KEYWORD), new WildcardPattern("Senior*"));
            // pos0 (single-value "Senior Dev") matches; pos1 is MV (excluded even though "Senior X" matches)
            assertSurvivors(new ParquetPushedExpressions(List.of(wildcard)), blocks, 3, reusable, new int[] { 0 });
        }
    }

    public void testNotWildcardLikeOnMultivalueBytesRefBlock() {
        Block block = buildTagsMvBlock();
        try (block) {
            Map<String, Block> blocks = Map.of("tags", block);
            WordMask reusable = new WordMask();
            Not not = new Not(Source.EMPTY, new WildcardLike(Source.EMPTY, attr("tags", DataType.KEYWORD), new WildcardPattern("Senior*")));
            // pos0 matches → excluded; pos1 is MV → excluded by MV semantics in NOT; pos2 ("Manager") → survives
            assertSurvivors(new ParquetPushedExpressions(List.of(not)), blocks, 3, reusable, new int[] { 2 });
        }
    }

    private static int[] positionsWithOrdinal(int[] ordinals, int target) {
        return positionsWhere(ordinals, null, ord -> ord == target);
    }

    private static int[] positionsExcludingOrdinal(int[] ordinals, int excluded) {
        return positionsWhere(ordinals, null, ord -> ord != excluded);
    }

    private static int[] positionsWithOrdinalIn(int[] ordinals, int... targets) {
        return positionsWhere(ordinals, null, ord -> {
            for (int t : targets) {
                if (ord == t) return true;
            }
            return false;
        });
    }

    private static int[] positionsWithOrdinalAndNotNull(int[] ordinals, boolean[] nulls, int target) {
        return positionsWhere(ordinals, nulls, ord -> ord == target);
    }

    private static int[] positionsWhere(int[] ordinals, boolean[] nulls, java.util.function.IntPredicate matcher) {
        int[] tmp = new int[ordinals.length];
        int n = 0;
        for (int i = 0; i < ordinals.length; i++) {
            if ((nulls == null || nulls[i] == false) && matcher.test(ordinals[i])) {
                tmp[n++] = i;
            }
        }
        return Arrays.copyOf(tmp, n);
    }

    // ---- multivalue comparison functions: exact row masks ----
    // Each form is answered by its scalar sibling's arm, with the bounds read exactly. The fixture carries a null at
    // position 1 because that is where the forms and their siblings part company: a null field is the empty set, so
    // the form answers false and its NOT answers true, while the scalar sibling answers null and its NOT drops the
    // row. Every NOT case below keeps position 1; the scalar contrast drops it.

    /** {@code [10, null, 30, 40, 50]} as a single-valued LONG block under {@code x}. */
    private Map<String, Block> tenNullThirtyFortyFifty() {
        try (var builder = blockFactory.newLongBlockBuilder(5)) {
            builder.appendLong(10L);
            builder.appendNull();
            builder.appendLong(30L);
            builder.appendLong(40L);
            builder.appendLong(50L);
            return Map.of("x", builder.build());
        }
    }

    private static Expression includeBound(boolean include) {
        return new MapExpression(
            Source.EMPTY,
            List.of(Literal.keyword(Source.EMPTY, MvCompare.INCLUDE_BOUND), new Literal(Source.EMPTY, include, DataType.BOOLEAN))
        );
    }

    private static Expression exclusiveBothBounds() {
        return new MapExpression(
            Source.EMPTY,
            List.of(
                Literal.keyword(Source.EMPTY, "include_lower"),
                new Literal(Source.EMPTY, false, DataType.BOOLEAN),
                Literal.keyword(Source.EMPTY, "include_upper"),
                new Literal(Source.EMPTY, false, DataType.BOOLEAN)
            )
        );
    }

    public void testMvFormsWithAColumnOperandDeclineInsteadOfThrowing() {
        // A user can write mv_greater(x, y); nested in an AND under OR it reaches the reader, whose arms read only
        // literal operands and must decline anything else rather than throw.
        Map<String, Block> blocks = tenNullThirtyFortyFifty();
        Attribute x = attr("x", DataType.LONG);
        Attribute y = attr("y", DataType.LONG);
        for (Expression mv : List.of(
            new MvContains(Source.EMPTY, x, y),
            new MvIntersects(Source.EMPTY, x, y),
            new MvInRange(Source.EMPTY, x, y, lit(35L, DataType.LONG)),
            new MvGreater(Source.EMPTY, x, y),
            new MvLess(Source.EMPTY, x, y)
        )) {
            assertNull(mv + " must decline", new ParquetPushedExpressions(List.of(mv)).evaluateFilter(blocks, 5, new WordMask()));
            Expression nested = new Or(
                Source.EMPTY,
                new And(Source.EMPTY, new Equals(Source.EMPTY, x, lit(30L, DataType.LONG), null), mv),
                new Equals(Source.EMPTY, x, lit(10L, DataType.LONG), null)
            );
            new ParquetPushedExpressions(List.of(nested)).evaluateFilter(blocks, 5, new WordMask());
        }
    }

    public void testMvFormsDeclineOnADoubleBlock() {
        // Scalar comparisons now use IEEE operators, matching the mv_ functions, but mv_ over a
        // double block is still declined so that path stays conservative until proven with FilterExec.
        Block block;
        try (var builder = blockFactory.newDoubleBlockBuilder(3)) {
            builder.appendDouble(-0.0);
            builder.appendDouble(Double.NaN);
            builder.appendDouble(1.0);
            block = builder.build();
        }
        Map<String, Block> blocks = Map.of("d", block);
        Attribute d = attr("d", DataType.DOUBLE);
        for (Expression mv : List.of(
            new MvContains(Source.EMPTY, d, lit(0.0, DataType.DOUBLE)),
            new MvIntersects(Source.EMPTY, d, new Literal(Source.EMPTY, List.of(0.0), DataType.DOUBLE)),
            new MvInRange(Source.EMPTY, d, lit(0.0, DataType.DOUBLE), lit(5.0, DataType.DOUBLE)),
            new MvGreater(Source.EMPTY, d, lit(5.0, DataType.DOUBLE)),
            new MvLess(Source.EMPTY, d, lit(0.0, DataType.DOUBLE))
        )) {
            assertNull(
                mv + " must decline over a double block",
                new ParquetPushedExpressions(List.of(mv)).evaluateFilter(blocks, 3, new WordMask())
            );
            assertNull(
                "NOT " + mv + " must decline over a double block",
                new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, mv))).evaluateFilter(blocks, 3, new WordMask())
            );
        }
        block.close();
    }

    private void assertMask(Expression expr, int[] expected) {
        assertSurvivors(new ParquetPushedExpressions(List.of(expr)), tenNullThirtyFortyFifty(), 5, new WordMask(), expected);
    }

    public void testMvContainsMaskAndItsNegationKeepsTheNullRow() {
        Expression mv = new MvContains(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG));
        assertMask(mv, new int[] { 2 });
        assertMask(new Not(Source.EMPTY, mv), new int[] { 0, 1, 3, 4 });
        // The contrast that makes the NOT case above a test: the scalar sibling's NOT drops the null row.
        assertMask(
            new Not(Source.EMPTY, new Equals(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), null)),
            new int[] { 0, 3, 4 }
        );
    }

    public void testMvIntersectsMaskIgnoresANullInTheSet() {
        Literal set = new Literal(Source.EMPTY, Arrays.asList(30L, 50L, null), DataType.LONG);
        Expression mv = new MvIntersects(Source.EMPTY, attr("x", DataType.LONG), set);
        assertMask(mv, new int[] { 2, 4 });
        assertMask(new Not(Source.EMPTY, mv), new int[] { 0, 1, 3 });
    }

    public void testMvGreaterReadsIncludeBoundExactly() {
        assertMask(new MvGreater(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG)), new int[] { 3, 4 });
        assertMask(
            new MvGreater(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), includeBound(true)),
            new int[] { 2, 3, 4 }
        );
        // Strict by default, so the row sitting on 30 is false and its NOT keeps it. An inclusive stand-in for the
        // strict bound would set bit 2 and the negation would drop it.
        assertMask(
            new Not(Source.EMPTY, new MvGreater(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG))),
            new int[] { 0, 1, 2 }
        );
    }

    public void testMvLessReadsIncludeBoundExactly() {
        assertMask(new MvLess(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG)), new int[] { 0 });
        assertMask(new MvLess(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), includeBound(true)), new int[] { 0, 2 });
        assertMask(
            new Not(Source.EMPTY, new MvLess(Source.EMPTY, attr("x", DataType.LONG), lit(30L, DataType.LONG), includeBound(true))),
            new int[] { 1, 3, 4 }
        );
    }

    public void testMvInRangeReadsExclusiveBoundsExactly() {
        Expression open = new MvInRange(
            Source.EMPTY,
            attr("x", DataType.LONG),
            lit(10L, DataType.LONG),
            lit(40L, DataType.LONG),
            exclusiveBothBounds()
        );
        assertMask(open, new int[] { 2 });
        // Both boundary rows are false under the open interval, so both survive the negation, as does the null.
        assertMask(new Not(Source.EMPTY, open), new int[] { 0, 1, 3, 4 });
    }

    public void testMvFormsDeclineOnAMultivaluedBlock() {
        // [10], [20, 30], [40]: the middle row holds a value that satisfies each form below. The scalar arms keep only
        // single-valued positions, so answering here would lose it; every form must decline and let all rows through.
        Block block;
        try (var builder = blockFactory.newLongBlockBuilder(3)) {
            builder.appendLong(10L);
            builder.beginPositionEntry();
            builder.appendLong(20L);
            builder.appendLong(30L);
            builder.endPositionEntry();
            builder.appendLong(40L);
            block = builder.build();
        }
        Map<String, Block> blocks = Map.of("x", block);
        Attribute x = attr("x", DataType.LONG);
        for (Expression mv : List.of(
            new MvContains(Source.EMPTY, x, lit(30L, DataType.LONG)),
            new MvIntersects(Source.EMPTY, x, new Literal(Source.EMPTY, List.of(30L), DataType.LONG)),
            new MvInRange(Source.EMPTY, x, lit(25L, DataType.LONG), lit(35L, DataType.LONG)),
            new MvGreater(Source.EMPTY, x, lit(25L, DataType.LONG)),
            new MvLess(Source.EMPTY, x, lit(25L, DataType.LONG))
        )) {
            assertNull(
                mv + " must decline over a multivalued block",
                new ParquetPushedExpressions(List.of(mv)).evaluateFilter(blocks, 3, new WordMask())
            );
        }
    }

    public void testNumericComparisonVectorFastPathsProperty() {
        WordMask reusable = new WordMask();
        int[] boundaryRowCounts = { 0, 1, 63, 64, 65, 128, 191 };
        int iterations = scaledRandomIntBetween(28, 42);
        for (int iter = 0; iter < iterations; iter++) {
            int rowCount = iter < boundaryRowCounts.length
                ? boundaryRowCounts[iter]
                : (randomBoolean() ? boundaryRowCounts[randomInt(boundaryRowCounts.length - 1)] : randomIntBetween(0, 300));
            for (int shape = 0; shape < 4; shape++) {
                verifyIntPropertyCase(rowCount, shape, reusable);
                verifyLongPropertyCase(rowCount, shape, reusable);
                verifyDoublePropertyCase(rowCount, shape, reusable);
            }
        }

        // Pinned 65-row constant-vector IEEE cases so coverage does not depend on the seed.
        verifyPinnedDoubleConstantCase(Double.NaN, Double.NaN, 65, reusable);
        verifyPinnedDoubleConstantCase(-0.0, 0.0, 65, reusable);

        // LongVectorBlock must still return null when the literal is not a Number.
        Block longVecBlock = blockFactory.newLongArrayVector(new long[] { 1L, 2L, 3L }, 3).asBlock();
        assertTrue(longVecBlock instanceof LongVectorBlock);
        EsqlBinaryComparison badLitCmp = new Equals(
            Source.EMPTY,
            attr("l", DataType.LONG),
            lit(new BytesRef("not-a-number"), DataType.KEYWORD),
            null
        );
        assertNull(ParquetPushedExpressions.evaluateComparison(badLitCmp, longVecBlock, "not-a-number", 3, null));
        longVecBlock.close();
    }

    private void verifyPinnedDoubleConstantCase(double constVal, double litVal, int rowCount, WordMask reusable) {
        Block block = blockFactory.newConstantDoubleBlockWith(constVal, rowCount);
        assertTrue(block instanceof DoubleVectorBlock dvb && dvb.asVector() instanceof ConstantDoubleVector);
        try {
            Attribute col = attr("c", DataType.DOUBLE);
            Literal litExpr = lit(litVal, DataType.DOUBLE);
            for (int op = 0; op < 6; op++) {
                EsqlBinaryComparison cmp = comparisonForOp(op, col, litExpr);
                int opIdx = op;
                boolean[] expected = computeOracleMask(rowCount, null, i -> evalPrimitiveDouble(constVal, litVal, opIdx));
                assertComparisonAndNotParity(cmp, col.name(), block, litVal, rowCount, reusable, expected);
            }
        } finally {
            block.close();
        }
    }

    private void verifyIntPropertyCase(int rowCount, int shape, WordMask reusable) {
        int[] specials = { Integer.MIN_VALUE, Integer.MAX_VALUE, -1, 0, 1 };
        int[] values = new int[rowCount];
        BitSet nulls = new BitSet(rowCount);
        int constVal = randomBoolean() ? specials[randomInt(specials.length - 1)] : randomInt();
        boolean useRange = shape == 2 && randomBoolean();
        for (int i = 0; i < rowCount; i++) {
            if (shape == 1) {
                values[i] = constVal;
            } else if (useRange) {
                values[i] = i;
            } else {
                values[i] = randomBoolean() ? specials[randomInt(specials.length - 1)] : randomInt();
            }
            if (shape == 3 && randomInt(3) == 0) {
                nulls.set(i);
            }
        }
        if (shape == 3 && rowCount >= 1) {
            nulls.set(randomInt(rowCount - 1));
            if (rowCount >= 2) {
                int nonNullIdx = randomInt(rowCount - 1);
                if (nulls.cardinality() == rowCount) {
                    nulls.clear(nonNullIdx);
                }
            }
        }

        Block block = buildIntBlockForShape(shape, values, nulls, rowCount, constVal, useRange);
        try {
            int litVal = (rowCount > 0 && randomBoolean())
                ? values[randomInt(rowCount - 1)]
                : (randomBoolean() ? specials[randomInt(specials.length - 1)] : randomInt());
            Attribute col = attr("c", DataType.INTEGER);
            Literal litExpr = lit(litVal, DataType.INTEGER);
            for (int op = 0; op < 6; op++) {
                EsqlBinaryComparison cmp = comparisonForOp(op, col, litExpr);
                int opIdx = op;
                boolean[] expected = computeOracleMask(
                    rowCount,
                    shape == 3 ? nulls : null,
                    i -> evalPrimitiveInt(values[i], litVal, opIdx)
                );
                assertComparisonAndNotParity(cmp, col.name(), block, litVal, rowCount, reusable, expected);
            }
        } finally {
            block.close();
        }
    }

    private void verifyLongPropertyCase(int rowCount, int shape, WordMask reusable) {
        long[] specials = { Long.MIN_VALUE, Long.MAX_VALUE, -1L, 0L, 1L, (1L << 53) + 1L };
        long[] values = new long[rowCount];
        BitSet nulls = new BitSet(rowCount);
        long constVal = randomBoolean() ? specials[randomInt(specials.length - 1)] : randomLong();
        for (int i = 0; i < rowCount; i++) {
            values[i] = shape == 1 ? constVal : (randomBoolean() ? specials[randomInt(specials.length - 1)] : randomLong());
            if (shape == 3 && randomInt(3) == 0) {
                nulls.set(i);
            }
        }
        if (shape == 3 && rowCount >= 1) {
            nulls.set(randomInt(rowCount - 1));
            if (rowCount >= 2 && nulls.cardinality() == rowCount) {
                nulls.clear(randomInt(rowCount - 1));
            }
        }

        Block block = buildLongBlockForShape(shape, values, nulls, rowCount, constVal);
        try {
            long litVal = (rowCount > 0 && randomBoolean())
                ? values[randomInt(rowCount - 1)]
                : (randomBoolean() ? specials[randomInt(specials.length - 1)] : randomLong());
            Attribute col = attr("c", DataType.LONG);
            Literal litExpr = lit(litVal, DataType.LONG);
            for (int op = 0; op < 6; op++) {
                EsqlBinaryComparison cmp = comparisonForOp(op, col, litExpr);
                int opIdx = op;
                boolean[] expected = computeOracleMask(
                    rowCount,
                    shape == 3 ? nulls : null,
                    i -> evalPrimitiveLong(values[i], litVal, opIdx)
                );
                assertComparisonAndNotParity(cmp, col.name(), block, litVal, rowCount, reusable, expected);
            }
        } finally {
            block.close();
        }
    }

    private void verifyDoublePropertyCase(int rowCount, int shape, WordMask reusable) {
        double[] specials = {
            -0.0,
            0.0,
            -1.0,
            1.0,
            Double.NaN,
            Double.POSITIVE_INFINITY,
            Double.NEGATIVE_INFINITY,
            -Double.MAX_VALUE,
            Double.MAX_VALUE,
            -Double.MIN_VALUE,
            Double.MIN_VALUE };
        double[] values = new double[rowCount];
        BitSet nulls = new BitSet(rowCount);
        double constVal = randomBoolean() ? specials[randomInt(specials.length - 1)] : randomDouble() * 1e6;
        for (int i = 0; i < rowCount; i++) {
            values[i] = shape == 1
                ? constVal
                : (randomBoolean() ? specials[randomInt(specials.length - 1)] : (randomDouble() * 2.0 - 1.0) * 1e6);
            if (shape == 3 && randomInt(3) == 0) {
                nulls.set(i);
            }
        }
        if (shape == 3 && rowCount >= 1) {
            nulls.set(randomInt(rowCount - 1));
            if (rowCount >= 2 && nulls.cardinality() == rowCount) {
                nulls.clear(randomInt(rowCount - 1));
            }
        }

        Block block = buildDoubleBlockForShape(shape, values, nulls, rowCount, constVal);
        try {
            double litVal = (rowCount > 0 && randomBoolean())
                ? values[randomInt(rowCount - 1)]
                : (randomBoolean() ? specials[randomInt(specials.length - 1)] : (randomDouble() * 2.0 - 1.0) * 1e6);
            Attribute col = attr("c", DataType.DOUBLE);
            Literal litExpr = lit(litVal, DataType.DOUBLE);
            for (int op = 0; op < 6; op++) {
                EsqlBinaryComparison cmp = comparisonForOp(op, col, litExpr);
                int opIdx = op;
                boolean[] expected = computeOracleMask(
                    rowCount,
                    shape == 3 ? nulls : null,
                    i -> evalPrimitiveDouble(values[i], litVal, opIdx)
                );
                assertComparisonAndNotParity(cmp, col.name(), block, litVal, rowCount, reusable, expected);
            }
        } finally {
            block.close();
        }
    }

    private Block buildIntBlockForShape(int shape, int[] values, BitSet nulls, int rowCount, int constVal, boolean useRange) {
        if (shape == 0) {
            Block b = blockFactory.newIntArrayVector(values, rowCount).asBlock();
            assertTrue(b instanceof IntVectorBlock ivb && ivb.asVector() instanceof IntArrayVector);
            return b;
        }
        if (shape == 1) {
            Block b = blockFactory.newConstantIntBlockWith(constVal, rowCount);
            assertTrue(b instanceof IntVectorBlock ivb && ivb.asVector() instanceof ConstantIntVector);
            return b;
        }
        if (shape == 2) {
            Block b;
            if (useRange) {
                b = blockFactory.newIntRangeVector(0, rowCount).asBlock();
            } else {
                IntArray bigArr = BigArrays.NON_RECYCLING_INSTANCE.newIntArray(rowCount, false);
                for (int i = 0; i < rowCount; i++) {
                    bigArr.set(i, values[i]);
                }
                b = new IntBigArrayVector(bigArr, rowCount, blockFactory).asBlock();
            }
            assertTrue(b instanceof IntVectorBlock ivb && (ivb.asVector() instanceof IntArrayVector) == false);
            assertFalse(((IntVectorBlock) b).asVector() instanceof ConstantIntVector);
            return b;
        }
        Block b = blockFactory.newIntArrayBlock(values, rowCount, null, nulls, Block.MvOrdering.UNORDERED);
        assertFalse(b instanceof IntVectorBlock);
        return b;
    }

    private Block buildLongBlockForShape(int shape, long[] values, BitSet nulls, int rowCount, long constVal) {
        if (shape == 0) {
            Block b = blockFactory.newLongArrayVector(values, rowCount).asBlock();
            assertTrue(b instanceof LongVectorBlock lvb && lvb.asVector() instanceof LongArrayVector);
            return b;
        }
        if (shape == 1) {
            Block b = blockFactory.newConstantLongBlockWith(constVal, rowCount);
            assertTrue(b instanceof LongVectorBlock lvb && lvb.asVector() instanceof ConstantLongVector);
            return b;
        }
        if (shape == 2) {
            LongArray bigArr = BigArrays.NON_RECYCLING_INSTANCE.newLongArray(rowCount, false);
            for (int i = 0; i < rowCount; i++) {
                bigArr.set(i, values[i]);
            }
            Block b = new LongBigArrayVector(bigArr, rowCount, blockFactory).asBlock();
            assertTrue(b instanceof LongVectorBlock lvb && (lvb.asVector() instanceof LongArrayVector) == false);
            assertFalse(((LongVectorBlock) b).asVector() instanceof ConstantLongVector);
            return b;
        }
        Block b = blockFactory.newLongArrayBlock(values, rowCount, null, nulls, Block.MvOrdering.UNORDERED);
        assertFalse(b instanceof LongVectorBlock);
        return b;
    }

    private Block buildDoubleBlockForShape(int shape, double[] values, BitSet nulls, int rowCount, double constVal) {
        if (shape == 0) {
            Block b = blockFactory.newDoubleArrayVector(values, rowCount).asBlock();
            assertTrue(b instanceof DoubleVectorBlock dvb && dvb.asVector() instanceof DoubleArrayVector);
            return b;
        }
        if (shape == 1) {
            Block b = blockFactory.newConstantDoubleBlockWith(constVal, rowCount);
            assertTrue(b instanceof DoubleVectorBlock dvb && dvb.asVector() instanceof ConstantDoubleVector);
            return b;
        }
        if (shape == 2) {
            DoubleArray bigArr = BigArrays.NON_RECYCLING_INSTANCE.newDoubleArray(rowCount, false);
            for (int i = 0; i < rowCount; i++) {
                bigArr.set(i, values[i]);
            }
            Block b = new DoubleBigArrayVector(bigArr, rowCount, blockFactory).asBlock();
            assertTrue(b instanceof DoubleVectorBlock dvb && (dvb.asVector() instanceof DoubleArrayVector) == false);
            assertFalse(((DoubleVectorBlock) b).asVector() instanceof ConstantDoubleVector);
            return b;
        }
        Block b = blockFactory.newDoubleArrayBlock(values, rowCount, null, nulls, Block.MvOrdering.UNORDERED);
        assertFalse(b instanceof DoubleVectorBlock);
        return b;
    }

    private static EsqlBinaryComparison comparisonForOp(int op, Attribute col, Literal lit) {
        return switch (op) {
            case 0 -> new Equals(Source.EMPTY, col, lit, null);
            case 1 -> new NotEquals(Source.EMPTY, col, lit, null);
            case 2 -> new LessThan(Source.EMPTY, col, lit, null);
            case 3 -> new LessThanOrEqual(Source.EMPTY, col, lit, null);
            case 4 -> new GreaterThan(Source.EMPTY, col, lit, null);
            case 5 -> new GreaterThanOrEqual(Source.EMPTY, col, lit, null);
            default -> throw new AssertionError("unexpected op " + op);
        };
    }

    private static boolean evalPrimitiveInt(int v, int lit, int op) {
        return switch (op) {
            case 0 -> v == lit;
            case 1 -> v != lit;
            case 2 -> v < lit;
            case 3 -> v <= lit;
            case 4 -> v > lit;
            case 5 -> v >= lit;
            default -> throw new AssertionError("unexpected op " + op);
        };
    }

    private static boolean evalPrimitiveLong(long v, long lit, int op) {
        return switch (op) {
            case 0 -> v == lit;
            case 1 -> v != lit;
            case 2 -> v < lit;
            case 3 -> v <= lit;
            case 4 -> v > lit;
            case 5 -> v >= lit;
            default -> throw new AssertionError("unexpected op " + op);
        };
    }

    private static boolean evalPrimitiveDouble(double v, double lit, int op) {
        return switch (op) {
            case 0 -> v == lit;
            case 1 -> v != lit;
            case 2 -> v < lit;
            case 3 -> v <= lit;
            case 4 -> v > lit;
            case 5 -> v >= lit;
            default -> throw new AssertionError("unexpected op " + op);
        };
    }

    private static boolean[] computeOracleMask(int rowCount, @Nullable BitSet nulls, IntPredicate nonNullPredicate) {
        boolean[] expected = new boolean[rowCount];
        for (int i = 0; i < rowCount; i++) {
            expected[i] = (nulls == null || nulls.get(i) == false) && nonNullPredicate.test(i);
        }
        return expected;
    }

    private static void assertComparisonAndNotParity(
        EsqlBinaryComparison cmp,
        String colName,
        Block block,
        Object litVal,
        int rowCount,
        WordMask reusable,
        boolean[] expected
    ) {
        int[] expectedPositions = toPositions(expected);

        // Check raw evaluateComparison mask directly (including trailing bits before WordMask#and).
        WordMask rawMask = ParquetPushedExpressions.evaluateComparison(cmp, block, litVal, rowCount, null);
        assertNotNull(rawMask);
        assertRawTrailingBitsZero(rawMask, rowCount);
        assertEquals(expectedPositions.length == 0, rawMask.isEmpty());
        assertEquals(expectedPositions.length == rowCount, rawMask.isAll());
        assertArrayEquals(expectedPositions, rawMask.survivingPositions());

        Map<String, Block> blocks = Map.of(colName, block);
        WordMask filterMask = pushed(cmp).evaluateFilter(blocks, rowCount, reusable);
        if (filterMask == null) {
            assertEquals(rowCount, expectedPositions.length);
        } else {
            assertRawTrailingBitsZero(filterMask, rowCount);
            assertEquals(expectedPositions.length == 0, filterMask.isEmpty());
            assertEquals(expectedPositions.length == rowCount, filterMask.isAll());
            assertArrayEquals(expectedPositions, filterMask.survivingPositions());
        }

        // Under NOT, non-null rows flip while null rows remain false (SQL TVL).
        boolean[] expectedNot = new boolean[rowCount];
        for (int i = 0; i < rowCount; i++) {
            expectedNot[i] = block.isNull(i) == false && expected[i] == false;
        }
        int[] expectedNotPositions = toPositions(expectedNot);
        WordMask notMask = pushed(new Not(Source.EMPTY, cmp)).evaluateFilter(blocks, rowCount, reusable);
        if (notMask == null) {
            assertEquals(rowCount, expectedNotPositions.length);
        } else {
            assertRawTrailingBitsZero(notMask, rowCount);
            assertEquals(expectedNotPositions.length == 0, notMask.isEmpty());
            assertEquals(expectedNotPositions.length == rowCount, notMask.isAll());
            assertArrayEquals(expectedNotPositions, notMask.survivingPositions());
        }
    }

    private static void assertRawTrailingBitsZero(WordMask mask, int rowCount) {
        int trailing = rowCount & 63;
        if (trailing != 0) {
            long lastWord = mask.wordAt(mask.wordCount() - 1);
            assertEquals("Trailing bits above rowCount=" + rowCount + " must be 0", 0L, lastWord & ~((1L << trailing) - 1));
        }
    }

    private static int[] toPositions(boolean[] mask) {
        int count = 0;
        for (boolean b : mask) {
            if (b) {
                count++;
            }
        }
        int[] positions = new int[count];
        int pos = 0;
        for (int i = 0; i < mask.length; i++) {
            if (mask[i]) {
                positions[pos++] = i;
            }
        }
        return positions;
    }

    private static void assertSurvivors(
        ParquetPushedExpressions pushed,
        Map<String, Block> blocks,
        int rowCount,
        WordMask reusable,
        int[] expectedPositions
    ) {
        WordMask result = pushed.evaluateFilter(blocks, rowCount, reusable);
        if (expectedPositions.length == rowCount) {
            // All rows survive: evaluateFilter may return null (optimization)
            if (result == null) {
                return;
            }
        }
        if (expectedPositions.length == 0) {
            assertNotNull("Expected zero survivors but got null (all survive)", result);
            assertTrue("Expected empty mask but got non-empty", result.isEmpty());
            return;
        }
        assertNotNull("Expected specific survivors but got null (all survive)", result);
        assertArrayEquals(expectedPositions, result.survivingPositions());
    }

    public void testYesNullMaskFailsClosedAssertionAndMissingColumnTvl() {
        // Direct call with mismatched block type for a YES conjunct trips the fail-closed assertion
        // rather than silently returning null (all-survive) without FilterExec — both standalone
        // and as either arm of an exact AND alongside a valid non-empty sibling.
        Expression yesIntEq = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
        Expression yesValidSibling = new GreaterThan(Source.EMPTY, attr("ok", DataType.INTEGER), lit(0, DataType.INTEGER), null);
        try (
            var builder = blockFactory.newBytesRefBlockBuilder(2);
            Block validOk = blockFactory.newIntArrayVector(new int[] { 10, 20 }, 2).asBlock()
        ) {
            builder.appendBytesRef(new BytesRef("x")).appendBytesRef(new BytesRef("y"));
            try (Block mismatched = builder.build()) {
                expectThrows(
                    AssertionError.class,
                    () -> new ParquetPushedExpressions(List.of(yesIntEq)).evaluateFilter(Map.of("a", mismatched), 2, new WordMask())
                );
                Map<String, Block> mixedBlocks = Map.of("ok", validOk, "a", mismatched);
                expectThrows(
                    AssertionError.class,
                    () -> new ParquetPushedExpressions(List.of(new And(Source.EMPTY, yesValidSibling, yesIntEq))).evaluateFilter(
                        mixedBlocks,
                        2,
                        new WordMask()
                    )
                );
                expectThrows(
                    AssertionError.class,
                    () -> new ParquetPushedExpressions(List.of(new And(Source.EMPTY, yesIntEq, yesValidSibling))).evaluateFilter(
                        mixedBlocks,
                        2,
                        new WordMask()
                    )
                );
            }
        }

        // Missing column under Or / Not(And) / Not(Or) preserves SQL TVL.
        Block a = blockFactory.newIntArrayVector(new int[] { 1, 2, 3 }, 3).asBlock();
        Map<String, Block> blocks = Map.of("a", a);
        Expression eqA = new Equals(Source.EMPTY, attr("a", DataType.INTEGER), lit(1, DataType.INTEGER), null);
        Expression missingTag = new Equals(Source.EMPTY, attr("missing", DataType.KEYWORD), lit(new BytesRef("x"), DataType.KEYWORD), null);

        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Or(Source.EMPTY, eqA, missingTag))),
            blocks,
            3,
            new WordMask(),
            new int[] { 0 }
        );
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, new And(Source.EMPTY, eqA, missingTag)))),
            blocks,
            3,
            new WordMask(),
            new int[] { 1, 2 }
        );
        assertSurvivors(
            new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, new Or(Source.EMPTY, eqA, missingTag)))),
            blocks,
            3,
            new WordMask(),
            new int[] {}
        );
    }

    public void testDirectPackedVectorMatchesScalarBlock() {
        // Covers empty strings, exact length == needle length, len == needle - 1, multibyte UTF-8,
        // overlapping affix boundary ("aXa"), and non-zero start offset with garbage guard bytes.
        String[] values = {
            "",
            "ab",
            "abc",
            "abcd",
            "aXa",
            "aXmidXa",
            "prefix-lit-suffix",
            "prefix-no-suffix",
            "préfix-çafé-süffix",
            "café",
            "x_y_z",
            "a1b2c",
            "a1b",
            "app" };
        int prefixGuard = 7;
        int suffixGuard = 5;
        int totalBytes = prefixGuard + suffixGuard;
        byte[][] encoded = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            encoded[i] = values[i].getBytes(StandardCharsets.UTF_8);
            totalBytes += encoded[i].length;
        }
        byte[] packed = new byte[totalBytes];
        Arrays.fill(packed, (byte) '!');
        int[] offsets = new int[values.length + 1];
        int cursor = prefixGuard;
        for (int i = 0; i < values.length; i++) {
            offsets[i] = cursor;
            System.arraycopy(encoded[i], 0, packed, cursor, encoded[i].length);
            cursor += encoded[i].length;
        }
        offsets[values.length] = cursor;

        Attribute s = attr("s", DataType.KEYWORD);
        List<Expression> predicates = List.of(
            new StartsWith(Source.EMPTY, s, lit(new BytesRef("abc"), DataType.KEYWORD)),
            new StartsWith(Source.EMPTY, s, lit(new BytesRef("préfix"), DataType.KEYWORD)),
            new EndsWith(Source.EMPTY, s, lit(new BytesRef("abc"), DataType.KEYWORD)),
            new EndsWith(Source.EMPTY, s, lit(new BytesRef("süffix"), DataType.KEYWORD)),
            new Contains(Source.EMPTY, s, lit(new BytesRef("abc"), DataType.KEYWORD)),
            new Contains(Source.EMPTY, s, lit(new BytesRef("çafé"), DataType.KEYWORD)),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("*lit*")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("*café*")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("prefix*")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("*suffix")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("prefix*lit*suffix")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("a*aXa*a")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("a?b*c")),
            new WildcardLike(Source.EMPTY, s, new WildcardPattern("*!*")),
            new Equals(Source.EMPTY, s, lit(new BytesRef(""), DataType.KEYWORD), null),
            new NotEquals(Source.EMPTY, s, lit(new BytesRef(""), DataType.KEYWORD), null),
            new Equals(Source.EMPTY, s, lit(new BytesRef("abc"), DataType.KEYWORD), null),
            new NotEquals(Source.EMPTY, s, lit(new BytesRef("abc"), DataType.KEYWORD), null),
            new Equals(Source.EMPTY, s, lit(new BytesRef("café"), DataType.KEYWORD), null),
            new NotEquals(Source.EMPTY, s, lit(new BytesRef("café"), DataType.KEYWORD), null),
            new Equals(Source.EMPTY, s, lit(new BytesRef("missing"), DataType.KEYWORD), null)
        );

        int rowCount = values.length;
        int[] gateValues = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            gateValues[i] = i & 1;
        }
        Expression gate = new Equals(Source.EMPTY, attr("k", DataType.INTEGER), lit(0, DataType.INTEGER));

        try (
            var scalarBuilder = blockFactory.newBytesRefBlockBuilder(rowCount);
            Block directBlock = blockFactory.newDirectBytesRefVector(packed, offsets, rowCount).asBlock();
            Block gateBlock = blockFactory.newIntArrayVector(gateValues, rowCount).asBlock()
        ) {
            for (byte[] bytes : encoded) {
                scalarBuilder.appendBytesRef(new BytesRef(bytes));
            }
            try (Block scalarBlock = scalarBuilder.build()) {
                assertTrue(directBlock instanceof BytesRefVectorBlock);
                Map<String, Block> scalarBlocks = Map.of("s", scalarBlock);
                Map<String, Block> directBlocks = Map.of("s", directBlock);
                Map<String, Block> scalarGated = Map.of("k", gateBlock, "s", scalarBlock);
                Map<String, Block> directGated = Map.of("k", gateBlock, "s", directBlock);

                for (Expression base : predicates) {
                    for (Expression expr : List.of(base, new Not(Source.EMPTY, base))) {
                        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));
                        WordMask scalarAll = pushed.evaluateFilter(scalarBlocks, rowCount, new WordMask());
                        WordMask directAll = pushed.evaluateFilter(directBlocks, rowCount, new WordMask());
                        assertArrayEquals(
                            "expr=" + expr,
                            toSurvivingPositions(scalarAll, rowCount),
                            toSurvivingPositions(directAll, rowCount)
                        );

                        ParquetPushedExpressions gated = new ParquetPushedExpressions(List.of(gate, expr));
                        WordMask scalarSparse = gated.evaluateFilter(scalarGated, rowCount, new WordMask());
                        WordMask directSparse = gated.evaluateFilter(directGated, rowCount, new WordMask());
                        assertArrayEquals(
                            "sparse expr=" + expr,
                            toSurvivingPositions(scalarSparse, rowCount),
                            toSurvivingPositions(directSparse, rowCount)
                        );
                    }
                }
            }
        }
    }

    private static int[] toSurvivingPositions(@Nullable WordMask mask, int rowCount) {
        if (mask == null) {
            int[] all = new int[rowCount];
            for (int i = 0; i < rowCount; i++) {
                all[i] = i;
            }
            return all;
        }
        return mask.survivingPositions();
    }

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static Literal lit(Object value, DataType type) {
        return new Literal(Source.EMPTY, value, type);
    }
}
