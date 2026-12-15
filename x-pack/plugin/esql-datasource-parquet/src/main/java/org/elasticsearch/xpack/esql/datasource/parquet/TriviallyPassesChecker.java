/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Determines whether a row group's statistics guarantee that ALL rows satisfy a
 * {@link FilterPredicate}. This is the logical complement of {@link StatisticsFilter},
 * which proves that NO rows match (so the row group can be skipped).
 *
 * <p>When this check returns {@code true} for a row group, the iterator can route that row
 * group through the standard read path: filter evaluation, survivor mask construction, and
 * compaction are all skipped. Decoding of predicate columns themselves is unchanged when those
 * columns are also part of the projection (the common case in this iterator).
 *
 * <p><b>Correctness invariants:</b>
 * <ul>
 *   <li>The check is conservative: any uncertainty (missing stats, unknown predicate forms,
 *       null counts that could affect the predicate) yields {@code false}.</li>
 *   <li>For comparison predicates the column must have NO nulls — a single null row would make
 *       the predicate return {@code false} for that row, so the filter cannot trivially pass.</li>
 *   <li>Row groups for which {@link Statistics#hasNonNullValue()} is {@code false} or
 *       {@link Statistics#isEmpty()} is {@code true} cannot be reasoned about.</li>
 * </ul>
 */
final class TriviallyPassesChecker {

    private TriviallyPassesChecker() {}

    /**
     * Returns {@code true} when row-group statistics prove every row satisfies {@code predicate}.
     *
     * @param predicate     the filter predicate (must be non-null)
     * @param rowGroup      the row group whose statistics are consulted
     * @return {@code true} if every row in the row group is guaranteed to pass the filter
     */
    static boolean check(FilterPredicate predicate, BlockMetaData rowGroup) {
        return check(predicate, rowGroup, Set.of());
    }

    /**
     * Returns {@code true} when row-group statistics prove every row satisfies {@code predicate},
     * additionally verifying that any column in {@code temporalBoundsColumns} has statistics
     * {@code min} and {@code max} that both decode to non-null via
     * {@link ParquetColumnDecoding#decodeTemporalStat}. Because that decode is monotone over the
     * representable range, finite non-null bounds guarantee no row in the group overflows to null.
     */
    static boolean check(FilterPredicate predicate, BlockMetaData rowGroup, Set<ColumnPath> temporalBoundsColumns) {
        return check(predicate, rowGroup, temporalBoundsColumns, Set.of());
    }

    /**
     * Returns {@code true} when row-group statistics prove every row satisfies {@code predicate},
     * additionally verifying:
     * <ul>
     *   <li>Any column in {@code temporalBoundsColumns} has statistics {@code min} and {@code max}
     *       that both decode to non-null via {@link ParquetColumnDecoding#decodeTemporalStat}.</li>
     *   <li>Any column in {@code nonNegativeLongColumns} (plain/signed {@code INT64} read as
     *       {@code UNSIGNED_LONG}) has a non-negative row-group minimum ({@code min >= 0}) when
     *       non-null rows exist.</li>
     * </ul>
     */
    static boolean check(
        FilterPredicate predicate,
        BlockMetaData rowGroup,
        Set<ColumnPath> temporalBoundsColumns,
        Set<ColumnPath> nonNegativeLongColumns
    ) {
        if (predicate == null || rowGroup == null) {
            return false;
        }
        Set<ColumnPath> bounded = temporalBoundsColumns == null ? Set.of() : temporalBoundsColumns;
        Set<ColumnPath> nonNegative = nonNegativeLongColumns == null ? Set.of() : nonNegativeLongColumns;
        return predicate.accept(new Visitor(rowGroup, bounded, nonNegative));
    }

    private static final class Visitor implements FilterPredicate.Visitor<Boolean> {

        private final BlockMetaData rowGroup;
        private final Map<ColumnPath, ColumnChunkMetaData> columns;
        private final Set<ColumnPath> temporalBoundsColumns;
        private final Set<ColumnPath> nonNegativeLongColumns;

        Visitor(BlockMetaData rowGroup, Set<ColumnPath> temporalBoundsColumns, Set<ColumnPath> nonNegativeLongColumns) {
            this.rowGroup = rowGroup;
            this.temporalBoundsColumns = temporalBoundsColumns;
            this.nonNegativeLongColumns = nonNegativeLongColumns;
            this.columns = new HashMap<>();
            for (ColumnChunkMetaData c : rowGroup.getColumns()) {
                columns.put(c.getPath(), c);
            }
        }

        private ColumnChunkMetaData column(Operators.Column<?> col) {
            return columns.get(col.getColumnPath());
        }

        /**
         * Returns column statistics suitable for reasoning about a null-check or baseline
         * non-nullableness. The result is non-null only when:
         * <ul>
         *   <li>the column exists and stats are populated ({@code !isEmpty} and {@code isNumNullsSet}),</li>
         *   <li>the stats observed at least one non-null value ({@code hasNonNullValue}),</li>
         *   <li>the column has no nulls ({@code getNumNulls() == 0}) — a single null row would make
         *       a comparison predicate return false for that row, breaking the trivial-pass guarantee.</li>
         * </ul>
         */
        @SuppressWarnings("rawtypes")
        private static Statistics nonNullableStats(ColumnChunkMetaData chunk) {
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
            return stats;
        }

        /**
         * Returns column statistics suitable for reasoning about a value comparison ({@code Eq},
         * {@code NotEq}, {@code Lt}, {@code LtEq}, {@code Gt}, {@code GtEq}, {@code In},
         * {@code NotIn}). In addition to {@link #nonNullableStats(ColumnChunkMetaData)}:
         * <ul>
         *   <li>Any column in {@link #temporalBoundsColumns} must have {@code min} and {@code max}
         *       that both decode to non-null via {@link ParquetColumnDecoding#decodeTemporalStat}.</li>
         *   <li>Any column in {@link #nonNegativeLongColumns} must have {@code LongStatistics}
         *       with {@code min >= 0}.</li>
         *   <li>Floating-point columns where statistics may omit {@code NaN}
         *       ({@link DictionaryPruning#mayOmitNaN}) are accepted under
         *       {@code TYPE_DEFINED_ORDER} or {@code IEEE_754_TOTAL_ORDER} only when
         *       {@code nan_count} is explicitly {@code 0} and both {@code min} and {@code max} are
         *       non-{@code NaN}, which together prove the row group contains no {@code NaN}.</li>
         * </ul>
         */
        @SuppressWarnings("rawtypes")
        private Statistics nonNullableStatsForValue(Operators.Column<?> col) {
            ColumnChunkMetaData chunk = column(col);
            Statistics stats = nonNullableStats(chunk);
            if (stats == null) {
                return null;
            }
            if (hasUsableTemporalBounds(chunk, stats) == false) {
                return null;
            }
            if (hasNonNegativeLongBounds(chunk, stats) == false) {
                return null;
            }
            if (DictionaryPruning.mayOmitNaN(chunk)) {
                ColumnOrder order = chunk.getPrimitiveType().columnOrder();
                if (order == null || order.getColumnOrderName() == ColumnOrder.ColumnOrderName.UNDEFINED) {
                    return null;
                }
                // Standard Parquet float/double statistics skip NaN in min/max and record NaNs
                // only in nan_count (both TYPE_ORDER and IEEE_754_TOTAL_ORDER). Require an explicit
                // nan_count == 0 and non-NaN min/max bounds so mixed or NaN row groups decline.
                if (stats.isNanCountSet() == false || stats.getNanCount() != 0L) {
                    return null;
                }
                if (stats instanceof DoubleStatistics doubleStats) {
                    if (Double.isNaN(doubleStats.getMin()) || Double.isNaN(doubleStats.getMax())) {
                        return null;
                    }
                } else if (stats instanceof FloatStatistics floatStats) {
                    if (Float.isNaN(floatStats.getMin()) || Float.isNaN(floatStats.getMax())) {
                        return null;
                    }
                } else {
                    return null;
                }
            } else {
                Class<?> colType = col.getColumnType();
                if (colType == Float.class || colType == Double.class) {
                    return null;
                }
            }
            return stats;
        }

        private boolean hasUsableTemporalBounds(ColumnChunkMetaData chunk, Statistics<?> stats) {
            if (temporalBoundsColumns.contains(chunk.getPath()) == false) {
                return true;
            }
            PrimitiveType ptype = chunk.getPrimitiveType();
            return ParquetColumnDecoding.decodeTemporalStat(stats.genericGetMin(), ptype) != null
                && ParquetColumnDecoding.decodeTemporalStat(stats.genericGetMax(), ptype) != null;
        }

        private boolean hasNonNegativeLongBounds(ColumnChunkMetaData chunk, Statistics<?> stats) {
            if (nonNegativeLongColumns.contains(chunk.getPath()) == false) {
                return true;
            }
            return stats instanceof LongStatistics longStats && longStats.hasNonNullValue() && longStats.getMin() >= 0L;
        }

        private static boolean isFloatingZeroOrNaN(Object value) {
            if (value instanceof Double d) {
                return Double.isNaN(d) || d == 0.0d;
            }
            if (value instanceof Float f) {
                return Float.isNaN(f) || f == 0.0f;
            }
            return false;
        }

        // ---------- comparison predicates ----------

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.Eq<T> eq) {
            T value = eq.getValue();
            if (value == null) {
                // Eq(col, null) == IsNull(col): trivially passes iff every row is null.
                ColumnChunkMetaData chunk = column(eq.getColumn());
                return chunk != null && chunk.getValueCount() == numNulls(chunk);
            }
            if (isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(eq.getColumn());
            if (stats == null) {
                return false;
            }
            // min == max == value
            return stats.compareMinToValue(value) == 0 && stats.compareMaxToValue(value) == 0;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.NotEq<T> notEq) {
            T value = notEq.getValue();
            if (value == null) {
                // NotEq(col, null) == IsNotNull(col): trivially passes iff no nulls (and the
                // column is neither decode-nullable via temporalBoundsColumns nor requiring
                // non-negative bounds via nonNegativeLongColumns without min >= 0).
                // Intentionally goes through nonNullableStats (which also requires hasNonNullValue)
                // so this branch is consistent with the comparison branches: stats with numNulls == 0
                // but no observed non-null value are too weak to prove "every row is non-null".
                ColumnChunkMetaData chunk = column(notEq.getColumn());
                Statistics stats = nonNullableStats(chunk);
                return stats != null && temporalBoundsColumns.contains(chunk.getPath()) == false && hasNonNegativeLongBounds(chunk, stats);
            }
            if (isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(notEq.getColumn());
            if (stats == null) {
                return false;
            }
            // value is strictly outside [min, max]
            return stats.compareMinToValue(value) > 0 || stats.compareMaxToValue(value) < 0;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.Lt<T> lt) {
            T value = lt.getValue();
            if (value == null || isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(lt.getColumn());
            // max < value
            return stats != null && stats.compareMaxToValue(value) < 0;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.LtEq<T> ltEq) {
            T value = ltEq.getValue();
            if (value == null || isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(ltEq.getColumn());
            return stats != null && stats.compareMaxToValue(value) <= 0;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.Gt<T> gt) {
            T value = gt.getValue();
            if (value == null || isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(gt.getColumn());
            return stats != null && stats.compareMinToValue(value) > 0;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.GtEq<T> gtEq) {
            T value = gtEq.getValue();
            if (value == null || isFloatingZeroOrNaN(value)) {
                return false;
            }
            Statistics stats = nonNullableStatsForValue(gtEq.getColumn());
            return stats != null && stats.compareMinToValue(value) >= 0;
        }

        /**
         * Maximum {@code max - min} span proved by {@link #isContiguousSignedIntInCovered}.
         * A span of {@code 4096} covers {@code 4097} inclusive integer values; wider spans fall
         * back to ordinary late-materialization filtering without probing the literal set.
         */
        private static final int MAX_CONTIGUOUS_IN_SPAN = 4096;

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.In<T> in) {
            Set<T> values = in.getValues();
            if (values == null || values.isEmpty()) {
                return false;
            }
            // In(col, set) where the set already includes null is treated like
            // Eq(col, null) || In(col, set\{null}) — handled conservatively here.
            ColumnChunkMetaData chunk = column(in.getColumn());
            Statistics stats = nonNullableStatsForValue(in.getColumn());
            if (stats == null) {
                return false;
            }
            Class<T> colType = in.getColumn().getColumnType();
            if ((stats instanceof IntStatistics && colType != Integer.class)
                || (stats instanceof LongStatistics && colType != Long.class)) {
                return false;
            }
            if (stats instanceof IntStatistics intStats) {
                int min = intStats.getMin();
                int max = intStats.getMax();
                if (min == max) {
                    return values.contains(min);
                }
                return isContiguousSignedIntInCovered(chunk, stats, values);
            }
            if (stats instanceof LongStatistics longStats) {
                long min = longStats.getMin();
                long max = longStats.getMax();
                if (min == max) {
                    return values.contains(min);
                }
                return isContiguousSignedIntInCovered(chunk, stats, values);
            }
            // Fast singleton check for non-integer stats: min == max and that single value is in the set.
            for (T candidate : values) {
                if (candidate == null || isFloatingZeroOrNaN(candidate)) {
                    continue;
                }
                if (stats.compareMinToValue(candidate) == 0 && stats.compareMaxToValue(candidate) == 0) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Proves all-match for a flat signed {@code INT32}/{@code INT64} column when every
         * integer in the row group's trusted {@code [min, max]} interval is present in
         * {@code values}.
         *
         * <p>The proof operates on physical integer values and therefore requires signed
         * statistics ordering ({@code min <= max} in signed order). Unsigned integer logical
         * annotations break signed ordering and are rejected; temporal and decimal annotations
         * are also conservatively rejected here even though their pushed sets use raw units.
         * Combined with {@code numNulls == 0} from {@link #nonNullableStats},
         * {@code chunk.getValueCount() == rowGroup.getRowCount()} guarantees every row holds
         * exactly one non-null scalar value.
         */
        private boolean isContiguousSignedIntInCovered(ColumnChunkMetaData chunk, Statistics<?> stats, Set<?> values) {
            if (chunk.getValueCount() != rowGroup.getRowCount()) {
                return false;
            }
            PrimitiveType ptype = chunk.getPrimitiveType();
            LogicalTypeAnnotation logical = ptype.getLogicalTypeAnnotation();
            if (logical != null) {
                if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation intLogical) {
                    if (intLogical.isSigned() == false) {
                        return false;
                    }
                } else {
                    return false;
                }
            }
            if (stats instanceof IntStatistics intStats && ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT32) {
                int min = intStats.getMin();
                int max = intStats.getMax();
                if (min >= max) {
                    return false;
                }
                long span = (long) max - (long) min;
                if (span > MAX_CONTIGUOUS_IN_SPAN || span >= values.size()) {
                    return false;
                }
                if (values.contains(min) == false || values.contains(max) == false) {
                    return false;
                }
                for (long v = (long) min + 1; v < max; v++) {
                    if (values.contains((int) v) == false) {
                        return false;
                    }
                }
                return true;
            }
            if (stats instanceof LongStatistics longStats && ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT64) {
                long min = longStats.getMin();
                long max = longStats.getMax();
                if (min >= max) {
                    return false;
                }
                long diff = max - min;
                if (diff < 0 || diff > MAX_CONTIGUOUS_IN_SPAN || diff >= values.size()) {
                    return false;
                }
                if (values.contains(min) == false || values.contains(max) == false) {
                    return false;
                }
                for (long v = min + 1; v < max; v++) {
                    if (values.contains(v) == false) {
                        return false;
                    }
                }
                return true;
            }
            return false;
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.NotIn<T> notIn) {
            Set<T> values = notIn.getValues();
            if (values == null || values.isEmpty()) {
                // NotIn(col, {}) is trivially true; filter translation does not emit an empty NotIn.
                return false;
            }
            Statistics stats = nonNullableStatsForValue(notIn.getColumn());
            if (stats == null) {
                return false;
            }
            // Trivially passes when every set value is strictly outside [min, max]: no value in
            // the column can equal any value in the set.
            for (T candidate : values) {
                if (candidate == null || isFloatingZeroOrNaN(candidate)) {
                    return false;
                }
                if (stats.compareMinToValue(candidate) <= 0 && stats.compareMaxToValue(candidate) >= 0) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Contains<T> contains) {
            // Contains is for repeated columns; we don't reason about it.
            return false;
        }

        // ---------- logical predicates ----------

        @Override
        public Boolean visit(Operators.And and) {
            return and.getLeft().accept(this) && and.getRight().accept(this);
        }

        @Override
        public Boolean visit(Operators.Or or) {
            return or.getLeft().accept(this) || or.getRight().accept(this);
        }

        @Override
        public Boolean visit(Operators.Not not) {
            // Not(p) trivially passes iff p is provably empty for every row AND no column
            // evaluated under p can yield UNKNOWN (null), omit NaN from finite bounds, or overflow
            // temporal bounds to null. Delegate the emptiness direction to Parquet's StatisticsFilter
            // only after verifying those preconditions on all non-null-check leaves.
            //
            // StatisticsFilter rejects nested Not nodes (its visit(Not) throws
            // IllegalArgumentException recommending LogicalInverseRewriter). Any other
            // RuntimeException thrown on malformed input is also degraded to "no optimization" so a
            // best-effort guard never breaks an otherwise-valid scan.
            FilterPredicate inner = not.getPredicate();
            if (allReferencedColumnsSafeForNot(inner) == false) {
                return false;
            }
            List<ColumnChunkMetaData> cols = rowGroup.getColumns();
            try {
                return StatisticsFilter.canDrop(inner, cols);
            } catch (RuntimeException e) {
                return false;
            }
        }

        private boolean isNullCheckSafeForNot(Operators.Column<?> col) {
            ColumnChunkMetaData chunk = column(col);
            if (chunk == null) {
                return true;
            }
            if (temporalBoundsColumns.contains(chunk.getPath())) {
                return false;
            }
            if (nonNegativeLongColumns.contains(chunk.getPath())) {
                return chunk.getValueCount() == numNulls(chunk) || hasNonNegativeLongBounds(chunk, chunk.getStatistics());
            }
            return true;
        }

        private boolean allReferencedColumnsSafeForNot(FilterPredicate pred) {
            if (pred instanceof Operators.Eq<?> eq) {
                if (eq.getValue() == null) {
                    return isNullCheckSafeForNot(eq.getColumn());
                }
                return isFloatingZeroOrNaN(eq.getValue()) == false && nonNullableStatsForValue(eq.getColumn()) != null;
            }
            if (pred instanceof Operators.NotEq<?> notEq) {
                if (notEq.getValue() == null) {
                    return isNullCheckSafeForNot(notEq.getColumn());
                }
                return isFloatingZeroOrNaN(notEq.getValue()) == false && nonNullableStatsForValue(notEq.getColumn()) != null;
            }
            if (pred instanceof Operators.Lt<?> lt) {
                return lt.getValue() != null
                    && isFloatingZeroOrNaN(lt.getValue()) == false
                    && nonNullableStatsForValue(lt.getColumn()) != null;
            }
            if (pred instanceof Operators.LtEq<?> ltEq) {
                return ltEq.getValue() != null
                    && isFloatingZeroOrNaN(ltEq.getValue()) == false
                    && nonNullableStatsForValue(ltEq.getColumn()) != null;
            }
            if (pred instanceof Operators.Gt<?> gt) {
                return gt.getValue() != null
                    && isFloatingZeroOrNaN(gt.getValue()) == false
                    && nonNullableStatsForValue(gt.getColumn()) != null;
            }
            if (pred instanceof Operators.GtEq<?> gtEq) {
                return gtEq.getValue() != null
                    && isFloatingZeroOrNaN(gtEq.getValue()) == false
                    && nonNullableStatsForValue(gtEq.getColumn()) != null;
            }
            if (pred instanceof Operators.In<?> in) {
                if (in.getValues() != null) {
                    for (Object v : in.getValues()) {
                        if (isFloatingZeroOrNaN(v)) {
                            return false;
                        }
                    }
                }
                return nonNullableStatsForValue(in.getColumn()) != null;
            }
            if (pred instanceof Operators.NotIn<?> notIn) {
                if (notIn.getValues() != null) {
                    for (Object v : notIn.getValues()) {
                        if (isFloatingZeroOrNaN(v)) {
                            return false;
                        }
                    }
                }
                return nonNullableStatsForValue(notIn.getColumn()) != null;
            }
            if (pred instanceof Operators.And and) {
                return allReferencedColumnsSafeForNot(and.getLeft()) && allReferencedColumnsSafeForNot(and.getRight());
            }
            if (pred instanceof Operators.Or or) {
                return allReferencedColumnsSafeForNot(or.getLeft()) && allReferencedColumnsSafeForNot(or.getRight());
            }
            return false;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(Operators.UserDefined<T, U> ud) {
            return false;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(Operators.LogicalNotUserDefined<T, U> ud) {
            return false;
        }

        // ---------- helpers ----------

        private static long numNulls(ColumnChunkMetaData col) {
            Statistics<?> stats = col.getStatistics();
            return stats != null && stats.isNumNullsSet() ? stats.getNumNulls() : -1L;
        }
    }
}
