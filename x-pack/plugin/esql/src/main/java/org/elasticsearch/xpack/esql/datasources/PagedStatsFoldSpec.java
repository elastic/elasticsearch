/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExternalSourceAggregatePushdown;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BinaryOperator;

/**
 * Plan-time stamp for runtime footer-stats folding of unfiltered ungrouped {@code STATS}
 * ({@code COUNT}/{@code MIN}/{@code MAX}) across paged listings in {@link ExternalSliceQueue}.
 */
public record PagedStatsFoldSpec(
    List<Expression> resolvedAggregates,
    List<DataType> dataTypes,
    boolean implicitNullsForAbsentColumn,
    Set<String> pathDerivedColumns,
    AttributeSet sourceOutput
) {
    public PagedStatsFoldSpec {
        resolvedAggregates = List.copyOf(resolvedAggregates);
        dataTypes = List.copyOf(dataTypes);
        if (resolvedAggregates.isEmpty() || resolvedAggregates.size() != dataTypes.size()) {
            throw new IllegalArgumentException(
                "resolvedAggregates ("
                    + resolvedAggregates.size()
                    + ") and dataTypes ("
                    + dataTypes.size()
                    + ") must be non-empty and equal"
            );
        }
        pathDerivedColumns = Set.copyOf(pathDerivedColumns);
        Objects.requireNonNull(sourceOutput, "sourceOutput must not be null");
    }

    /** O(1) running accumulator with all-or-nothing per-split acceptance. */
    static final class Accumulator {
        private static final Object INVALID_EXTREMUM = new Object();

        private final PagedStatsFoldSpec spec;
        private final Object[] runningValues;
        private final Object[] candidate;
        private int foldedSplits;

        Accumulator(PagedStatsFoldSpec spec) {
            this.spec = Objects.requireNonNull(spec, "spec must not be null");
            int size = spec.resolvedAggregates().size();
            this.runningValues = new Object[size];
            this.candidate = new Object[size];
        }

        boolean tryFold(ExternalSplit split) {
            var stats = split.splitStats();
            if (stats == null) {
                return false;
            }
            List<Expression> aggs = spec.resolvedAggregates();
            int size = aggs.size();
            for (int i = 0; i < size; i++) {
                Expression aggExpr = aggs.get(i);
                Object val = ExternalSourceAggregatePushdown.resolveFromStats(
                    aggExpr,
                    stats,
                    spec.implicitNullsForAbsentColumn(),
                    spec.pathDerivedColumns()
                );
                if (val == null
                    && ExternalSourceAggregatePushdown.noValuesExtremum(
                        aggExpr,
                        stats,
                        spec.pathDerivedColumns(),
                        spec.sourceOutput()
                    ) == false) {
                    return false;
                }
                Object next = switch (aggExpr) {
                    case Count ignored -> {
                        long incoming = ((Number) val).longValue();
                        long existing = runningValues[i] == null ? 0L : ((Number) runningValues[i]).longValue();
                        yield Math.addExact(existing, incoming);
                    }
                    case Min ignored -> mergeExtremum(i, val, SplitStats::mergedMin);
                    case Max ignored -> mergeExtremum(i, val, SplitStats::mergedMax);
                    default -> INVALID_EXTREMUM;
                };
                if (next == INVALID_EXTREMUM) {
                    return false;
                }
                candidate[i] = next;
            }
            System.arraycopy(candidate, 0, runningValues, 0, size);
            foldedSplits++;
            return true;
        }

        @Nullable
        private Object mergeExtremum(int i, @Nullable Object val, BinaryOperator<Object> combiner) {
            if (val == null) {
                return runningValues[i];
            }
            if (runningValues[i] == null) {
                return val;
            }
            Object merged = combiner.apply(runningValues[i], val);
            return merged != null && ExternalSourceAggregatePushdown.servableExtremum(merged, spec.dataTypes().get(i)) != null
                ? merged
                : INVALID_EXTREMUM;
        }

        int foldedSplits() {
            return foldedSplits;
        }

        @Nullable
        Page buildPageIfFolded() {
            if (foldedSplits == 0) {
                return null;
            }
            Block[] blocks = ExternalSourceAggregatePushdown.buildIntermediateBlocks(Arrays.asList(runningValues), spec.dataTypes());
            return new Page(blocks);
        }
    }
}
