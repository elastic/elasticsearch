/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.conditional;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.util.List;
import java.util.TreeSet;

/**
 * Evaluates a {@link Case} whose conditions each bound the same {@code long} column to an interval and whose values are
 * constant keywords. Each position takes the arm of the first interval that holds its value, as ordinals into the arm
 * values. A page where the column has nulls or several values goes to the {@code fallback}.
 */
final class CaseIntervalEvaluator implements ExpressionEvaluator {
    static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_case_intervals");

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(CaseIntervalEvaluator.class);

    /** The factory for such a {@link Case}, or {@code null} if it isn't one. */
    @Nullable
    static ExpressionEvaluator.Factory factory(
        List<Case.Condition> conditions,
        Expression elseValue,
        DataType dataType,
        EvaluatorMapper.ToEvaluator toEvaluator,
        ExpressionEvaluator.Factory fallback
    ) {
        if (dataType != DataType.KEYWORD) {
            return null;
        }
        FoldContext ctx = toEvaluator.foldCtx();
        BytesRef[] arms = new BytesRef[conditions.size() + 1];
        for (int i = 0; i <= conditions.size(); i++) {
            Expression arm = i < conditions.size() ? conditions.get(i).value() : elseValue;
            if (arm.foldable() == false || (arm.fold(ctx) instanceof BytesRef) == false) {
                return null;
            }
            arms[i] = BytesRef.deepCopyOf((BytesRef) arm.fold(ctx));
        }
        Expression[] column = new Expression[1];
        long[] lows = new long[conditions.size()];
        long[] highs = new long[conditions.size()];
        for (int i = 0; i < conditions.size(); i++) {
            long[] bounds = { Long.MIN_VALUE, Long.MAX_VALUE };
            if (bound(conditions.get(i).condition(), ctx, column, bounds) == false) {
                return null;
            }
            lows[i] = bounds[0];
            highs[i] = bounds[1];
        }
        // An attribute is read, not computed, so evaluating it again for the fallback raises no warning twice.
        if ((column[0] instanceof Attribute) == false || column[0].dataType() != DataType.LONG) {
            return null;
        }
        long[] edges = edges(lows, highs);
        return new Factory(toEvaluator.apply(column[0]), edges, segmentArms(edges, lows, highs), arms, fallback);
    }

    /**
     * Narrows {@code bounds} to the values {@code condition} selects, or returns {@code false} if it isn't a comparison of
     * {@code column} to a constant, alone or under {@code AND}.
     */
    private static boolean bound(Expression condition, FoldContext ctx, Expression[] column, long[] bounds) {
        if (condition instanceof And and) {
            return bound(and.left(), ctx, column, bounds) && bound(and.right(), ctx, column, bounds);
        }
        if ((condition instanceof EsqlBinaryComparison) == false) {
            return false;
        }
        EsqlBinaryComparison comparison = (EsqlBinaryComparison) condition;
        if (comparison.right().foldable() == false) {
            return false;
        }
        if (column[0] == null) {
            column[0] = comparison.left();
        } else if (column[0].semanticEquals(comparison.left()) == false) {
            return false;
        }
        Object folded = comparison.right().fold(ctx);
        if ((folded instanceof Long || folded instanceof Integer) == false) {
            return false;
        }
        long c = ((Number) folded).longValue();
        switch (comparison) {
            case LessThan lt -> {
                if (c == Long.MIN_VALUE) {
                    empty(bounds);
                } else {
                    bounds[1] = Math.min(bounds[1], c - 1);
                }
            }
            case LessThanOrEqual lte -> bounds[1] = Math.min(bounds[1], c);
            case GreaterThan gt -> {
                if (c == Long.MAX_VALUE) {
                    empty(bounds);
                } else {
                    bounds[0] = Math.max(bounds[0], c + 1);
                }
            }
            case GreaterThanOrEqual gte -> bounds[0] = Math.max(bounds[0], c);
            default -> {
                return false;
            }
        }
        return true;
    }

    /** The values, ascending, where the arm a value takes may change. */
    private static long[] edges(long[] lows, long[] highs) {
        TreeSet<Long> edges = new TreeSet<>();
        for (int i = 0; i < lows.length; i++) {
            if (lows[i] != Long.MIN_VALUE) {
                edges.add(lows[i]);
            }
            if (highs[i] != Long.MAX_VALUE) {
                edges.add(highs[i] + 1);
            }
        }
        return edges.stream().mapToLong(Long::longValue).toArray();
    }

    /** The arm of the values below the first edge, then of the values from each edge to the next one. */
    private static int[] segmentArms(long[] edges, long[] lows, long[] highs) {
        int[] segmentArms = new int[edges.length + 1];
        for (int segment = 0; segment <= edges.length; segment++) {
            long value = segment == 0 ? Long.MIN_VALUE : edges[segment - 1];
            int arm = 0;
            while (arm < lows.length && (value < lows[arm] || value > highs[arm])) {
                arm++;
            }
            segmentArms[segment] = arm;
        }
        return segmentArms;
    }

    /** Makes {@code bounds} hold no value, which narrowing them further keeps. */
    private static void empty(long[] bounds) {
        bounds[0] = Long.MAX_VALUE;
        bounds[1] = Long.MIN_VALUE;
    }

    private record Factory(
        ExpressionEvaluator.Factory column,
        long[] edges,
        int[] segmentArms,
        BytesRef[] arms,
        ExpressionEvaluator.Factory fallback
    ) implements ExpressionEvaluator.Factory {

        @Override
        public ExpressionEvaluator get(DriverContext context) {
            ExpressionEvaluator columnEvaluator = column.get(context);
            ExpressionEvaluator fallbackEvaluator = null;
            try {
                fallbackEvaluator = fallback.get(context);
                ExpressionEvaluator result = new CaseIntervalEvaluator(
                    context.blockFactory(),
                    columnEvaluator,
                    edges,
                    segmentArms,
                    arms,
                    fallbackEvaluator
                );
                columnEvaluator = null;
                fallbackEvaluator = null;
                return result;
            } finally {
                Releasables.close(columnEvaluator, fallbackEvaluator);
            }
        }

        @Override
        public String toString() {
            return "CaseIntervalEvaluator[column=" + column + ", arms=" + arms.length + ']';
        }
    }

    private final BlockFactory blockFactory;
    private final ExpressionEvaluator column;
    private final long[] edges;
    private final int[] segmentArms;
    private final BytesRef[] arms;
    private final ExpressionEvaluator fallback;

    private CaseIntervalEvaluator(
        BlockFactory blockFactory,
        ExpressionEvaluator column,
        long[] edges,
        int[] segmentArms,
        BytesRef[] arms,
        ExpressionEvaluator fallback
    ) {
        this.blockFactory = blockFactory;
        this.column = column;
        this.edges = edges;
        this.segmentArms = segmentArms;
        this.arms = arms;
        this.fallback = fallback;
    }

    @Override
    public Block eval(Page page) {
        try (LongBlock block = (LongBlock) column.eval(page)) {
            LongVector vector = block.asVector();
            if (vector == null) {
                return fallback.eval(page);
            }
            int positions = vector.getPositionCount();
            long preAdjusted = blockFactory.preAdjustBreakerForInt(positions);
            IntVector ordinals = null;
            BytesRefVector dictionary = null;
            try {
                int[] values = new int[positions];
                for (int p = 0; p < positions; p++) {
                    long v = vector.getLong(p);
                    // Counts the edges at or below the value, without a branch the values could mispredict
                    int segment = 0;
                    for (long edge : edges) {
                        segment += v >= edge ? 1 : 0;
                    }
                    values[p] = segmentArms[segment];
                }
                ordinals = blockFactory.newIntArrayVector(values, positions, preAdjusted);
                preAdjusted = 0;
                try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(arms.length)) {
                    for (BytesRef arm : arms) {
                        builder.appendBytesRef(arm);
                    }
                    dictionary = builder.build();
                }
                Block result = new OrdinalBytesRefVector(ordinals, dictionary).asBlock();
                ordinals = null;
                dictionary = null;
                return result;
            } finally {
                if (preAdjusted != 0) {
                    blockFactory.adjustBreaker(-preAdjusted);
                }
                Releasables.closeExpectNoException(ordinals, dictionary);
            }
        }
    }

    @Override
    public long baseRamBytesUsed() {
        return BASE_RAM_BYTES_USED + column.baseRamBytesUsed() + fallback.baseRamBytesUsed();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(column, fallback);
    }

    @Override
    public String toString() {
        return "CaseIntervalEvaluator[column=" + column + ", arms=" + arms.length + ']';
    }
}
