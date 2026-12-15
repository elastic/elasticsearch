/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.Float16;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.StatsLeafRules;

import java.util.Set;

/**
 * Null-safe min/max leaf rules for a Parquet column chunk. The bound comparisons are {@link StatsLeafRules},
 * which the planner's split classifier also uses. What Parquet adds here is the proof that the chunk has no
 * nulls, and whether its extrema may omit NaN.
 * <ul>
 *   <li>All-rows rules ({@link #equal}, {@link #in}, {@link #greaterThan} and the like), used by
 *       {@link TriviallyPassesChecker}: every row satisfies the leaf, so hidden NaN rows withhold the proof.</li>
 *   <li>Existence rules ({@link #storesConstant}, {@link #storesConstantIn}), used by
 *       {@link FilterLevelUsefulness}: the literal is a stored value, which hidden NaN rows do not change.</li>
 *   <li>{@link #mayOmitNaN} and {@link #float16}, which {@link DictionaryPruning} reuses.</li>
 * </ul>
 */
final class NonNullableMinMax {

    private final Statistics<?> stats;
    private final boolean mayHideNaN;
    private final boolean float16;

    private NonNullableMinMax(Statistics<?> stats, boolean mayHideNaN, boolean float16) {
        this.stats = stats;
        this.mayHideNaN = mayHideNaN;
        this.float16 = float16;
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
        return new NonNullableMinMax(stats, mayOmitNaN(chunk), float16(chunk));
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
        return StatsLeafRules.greaterThan(minVs(value), mayHideNaN);
    }

    boolean greaterThanOrEqual(Comparable<?> value) {
        return StatsLeafRules.greaterThanOrEqual(minVs(value), mayHideNaN);
    }

    boolean lessThan(Comparable<?> value) {
        return StatsLeafRules.lessThan(maxVs(value), mayHideNaN);
    }

    boolean lessThanOrEqual(Comparable<?> value) {
        return StatsLeafRules.lessThanOrEqual(maxVs(value), mayHideNaN);
    }

    boolean equal(Comparable<?> value) {
        return StatsLeafRules.equal(minVs(value), maxVs(value), mayHideNaN);
    }

    /**
     * True when {@code min == max == value}, so {@code value} is a stored value of the column whatever NaN
     * rows the extrema omit. This is an existence proof, enough to show a bloom filter cannot reject
     * {@code value}. It does not prove every row equals {@code value}; use {@link #equal} for that.
     */
    boolean storesConstant(Comparable<?> value) {
        return StatsLeafRules.equal(minVs(value), maxVs(value), false);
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

    /**
     * A hidden NaN row satisfies {@code != literal} for a finite literal. A NaN literal may equal it
     * ({@code Double.compare} orders NaN equal to itself), so only a literal known to be finite is trusted.
     */
    boolean notEqual(Comparable<?> value) {
        if (mayHideNaN && finite(value) == false) {
            return false;
        }
        return StatsLeafRules.notEqual(minVs(value), maxVs(value));
    }

    /**
     * {@code col IN (values)} holds for every row only when the column has a single distinct value
     * and that value is in the set. Null members are ignored.
     */
    boolean in(Set<? extends Comparable<?>> values) {
        for (Comparable<?> candidate : values) {
            if (candidate != null && equal(candidate)) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code col NOT IN (values)} holds for every row only when no member can equal a column value.
     * A null member makes the result unknowable, so it never matches.
     */
    boolean notIn(Set<? extends Comparable<?>> values) {
        for (Comparable<?> candidate : values) {
            if (candidate == null || notEqual(candidate) == false) {
                return false;
            }
        }
        return true;
    }

    private boolean finite(Comparable<?> value) {
        if (float16 && value instanceof Binary binary) {
            return binary.length() == 2 && Float16.isNaN(binary.get2BytesLittleEndian()) == false;
        }
        return (value instanceof Double d && d.isNaN() == false) || (value instanceof Float f && f.isNaN() == false);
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
