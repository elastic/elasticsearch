/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.StatsLeafRules;

import java.util.Set;

/**
 * Null-safe min/max leaf rules for a Parquet column chunk. The bound comparisons are {@link StatsLeafRules},
 * which the planner's split classifier also uses. What Parquet adds here is the proof that the chunk has no
 * nulls.
 * <ul>
 *   <li>All-rows rules ({@link #equal}, {@link #notEqual}, {@link #greaterThan} and the like), used by
 *       {@link TriviallyPassesChecker}: every row satisfies the leaf. The caller must first rule out NaN
 *       rows that float extrema omit; the checker does so from {@code nan_count}.</li>
 *   <li>Existence rules ({@link #storesConstant}, {@link #storesConstantIn}), used by
 *       {@link FilterLevelUsefulness}: the literal is a stored value, which hidden NaN rows do not change.</li>
 *   <li>{@link #mayOmitNaN} and {@link #float16}, which {@link DictionaryPruning} and the checker reuse.</li>
 * </ul>
 */
final class NonNullableMinMax {

    private final Statistics<?> stats;

    private NonNullableMinMax(Statistics<?> stats) {
        this.stats = stats;
    }

    /**
     * Returns the rules for a chunk only when its statistics can prove a comparison on every row:
     * populated, at least one observed non-null value, and zero nulls. A single null row fails the
     * comparison, so any other chunk yields {@code null}.
     */
    @Nullable
    static NonNullableMinMax of(@Nullable ColumnChunkMetaData chunk) {
        if (chunk == null) {
            return null;
        }
        Statistics<?> stats = chunk.getStatistics();
        if (stats == null || stats.isEmpty() || stats.isNumNullsSet() == false) {
            return null;
        }
        if (stats.hasNonNullValue() == false || stats.getNumNulls() > 0) {
            return null;
        }
        return new NonNullableMinMax(stats);
    }

    /** Float, double, and float16 statistics do not include NaN in min/max. */
    static boolean mayOmitNaN(ColumnChunkMetaData chunk) {
        PrimitiveTypeName type = chunk.getPrimitiveType().getPrimitiveTypeName();
        return type == PrimitiveTypeName.FLOAT || type == PrimitiveTypeName.DOUBLE || float16(chunk);
    }

    static boolean float16(ColumnChunkMetaData chunk) {
        return chunk.getPrimitiveType().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation;
    }

    boolean greaterThan(Comparable<?> value) {
        return StatsLeafRules.greaterThan(minVs(value), false);
    }

    boolean greaterThanOrEqual(Comparable<?> value) {
        return StatsLeafRules.greaterThanOrEqual(minVs(value), false);
    }

    boolean lessThan(Comparable<?> value) {
        return StatsLeafRules.lessThan(maxVs(value), false);
    }

    boolean lessThanOrEqual(Comparable<?> value) {
        return StatsLeafRules.lessThanOrEqual(maxVs(value), false);
    }

    /** {@code min == max == value}. Float callers must have ruled out NaN rows first. */
    boolean equal(Comparable<?> value) {
        return StatsLeafRules.equal(minVs(value), maxVs(value), false);
    }

    /**
     * True when {@code min == max == value}, so {@code value} is a stored value of the column whatever NaN
     * rows the extrema omit. This is an existence proof, enough to show a bloom filter cannot reject
     * {@code value}. It does not prove every row equals {@code value}; use {@link #equal} for that.
     */
    boolean storesConstant(Comparable<?> value) {
        return equal(value);
    }

    /** True when {@link #storesConstant} holds for some non-null member of {@code values}. */
    boolean storesConstantIn(Set<? extends Comparable<?>> values) {
        for (Comparable<?> candidate : values) {
            if (candidate != null && storesConstant(candidate)) {
                return true;
            }
        }
        return false;
    }

    boolean notEqual(Comparable<?> value) {
        return StatsLeafRules.notEqual(minVs(value), maxVs(value));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private int minVs(Comparable value) {
        return ((Statistics) stats).compareMinToValue(value);
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private int maxVs(Comparable value) {
        return ((Statistics) stats).compareMaxToValue(value);
    }
}
