/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Decides, per statistics-survivor row group, whether parquet-mr's DICTIONARY or BLOOMFILTER
 * levels could still drop the group. The open path uses this to skip preloading dictionary and
 * bloom pages that cannot change the survivor set.
 *
 * <p>The bloom bit is conservative: a group is useful if any leaf under AND/OR/NOT is useful.
 * The visitor decides bloom only. The dictionary bit is {@link DictionaryPruning#columns}: a
 * large dictionary and a range whose bounds do not already decide the leaf are fetched. An
 * exact min/max that already matches, or a bound that contains every value, is not, and an
 * {@code OR} with a branch that cannot be proved false is not dictionary-useful.
 * Skipping a useful bloom only keeps extra row groups.
 *
 * <p>{@code Contains} is not pushed by ES|QL today and is never dictionary-useful. Bloom follows
 * the leaf rules below.
 *
 * <p>Per leaf on a stats-survivor group, for bloom:
 * <ul>
 *   <li>MISS ({@link StatisticsFilter#canDrop}): the leaf cannot keep the group; bloom does not
 *       help.</li>
 *   <li>STORED (null-free {@code min == max == literal}, via {@link NonNullableMinMax}): the literal is a
 *       value in the column, so bloom cannot reject it. Hidden NaN rows do not matter here, unlike for
 *       {@link TriviallyPassesChecker}, which must prove every row matches.</li>
 *   <li>AMBIGUOUS or missing stats: bloom is useful when the chunk records a bloom offset and
 *       length and the op is {@code Eq} / {@code In}. Null-valued {@code Eq}/{@code NotEq} and
 *       {@code In}/{@code NotIn} sets that contain null are not useful: parquet-mr answers
 *       might-match without reading the bloom.</li>
 * </ul>
 */
final class FilterLevelUsefulness {

    private static final Logger logger = LogManager.getLogger(FilterLevelUsefulness.class);

    private FilterLevelUsefulness() {}

    /**
     * Fills {@code dictUseful} and {@code bloomUseful} for each stats-survivor in {@code blocks}.
     * Indexes where {@code statsSurvivors[i]} is {@code false} stay {@code false} — MISS groups
     * do not pre-warm dictionary or bloom pages. A {@code null} predicate is a no-op. Arrays must
     * be {@code blocks.size()} long. A {@code false} dictionary bit means that row group has no
     * column {@link DictionaryPruning} would read. A {@code false} bloom bit skips bloom pages.
     * When {@code dictionaryColumns} is non-null it is {@code blocks.size()} long and receives
     * the column set for each group (empty when the dictionary level does not run).
     */
    static void fill(
        FilterPredicate predicate,
        List<BlockMetaData> blocks,
        boolean[] statsSurvivors,
        boolean[] dictUseful,
        boolean[] bloomUseful
    ) {
        fill(predicate, blocks, statsSurvivors, dictUseful, bloomUseful, null);
    }

    static void fill(
        FilterPredicate predicate,
        List<BlockMetaData> blocks,
        boolean[] statsSurvivors,
        boolean[] dictUseful,
        boolean[] bloomUseful,
        @Nullable List<Set<String>> dictionaryColumns
    ) {
        if (predicate == null) {
            return;
        }
        for (int i = 0; i < blocks.size(); i++) {
            if (statsSurvivors[i] == false) {
                if (dictionaryColumns != null) {
                    dictionaryColumns.set(i, Set.of());
                }
                continue;
            }
            Set<String> columns = DictionaryPruning.columns(predicate, blocks.get(i));
            dictUseful[i] = columns.isEmpty() == false;
            bloomUseful[i] = predicate.accept(new Visitor(blocks.get(i)));
            if (dictionaryColumns != null) {
                dictionaryColumns.set(i, columns);
            }
        }
    }

    /**
     * Returns {@code true} when {@code rewrittenPredicate} (already passed through
     * {@link org.apache.parquet.filter2.predicate.LogicalInverseRewriter#rewrite}) has exactly
     * one Bloom-useful leaf in {@code rowGroup}, and that leaf is {@code Eq(columnPath, value)}
     * on an {@code AND}-conjunctive path. Reuses {@link Visitor}'s statistics, constant-page, and
     * bloom checks so selective probing does not decline when another Bloom column is already
     * decided by row-group statistics.
     */
    static boolean isSingleMatchingBloomLeaf(
        @Nullable FilterPredicate rewrittenPredicate,
        BlockMetaData rowGroup,
        ColumnPath columnPath,
        long value
    ) {
        if (rewrittenPredicate == null) {
            return false;
        }
        return rewrittenPredicate.accept(new SingleBloomLeafVisitor(new Visitor(rowGroup), columnPath, value)) == 1;
    }

    private static final class SingleBloomLeafVisitor implements FilterPredicate.Visitor<Integer> {

        private final Visitor bloomUseful;
        private final ColumnPath targetColumn;
        private final long targetValue;
        private boolean inOr;

        private SingleBloomLeafVisitor(Visitor bloomUseful, ColumnPath targetColumn, long targetValue) {
            this.bloomUseful = bloomUseful;
            this.targetColumn = targetColumn;
            this.targetValue = targetValue;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.Eq<T> eq) {
            if (bloomUseful.visit(eq) == false) {
                return 0;
            }
            if (inOr == false
                && eq.getColumn().getColumnPath().equals(targetColumn)
                && eq.getValue() instanceof Long l
                && l == targetValue) {
                return 1;
            }
            return 2;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.NotEq<T> notEq) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.Lt<T> lt) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.LtEq<T> ltEq) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.Gt<T> gt) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.GtEq<T> gtEq) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.In<T> in) {
            return bloomUseful.visit(in) ? 2 : 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.NotIn<T> notIn) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>> Integer visit(Operators.Contains<T> contains) {
            return 0;
        }

        @Override
        public Integer visit(Operators.And and) {
            int left = and.getLeft().accept(this);
            if (left >= 2) {
                return left;
            }
            return left + and.getRight().accept(this);
        }

        @Override
        public Integer visit(Operators.Or or) {
            boolean prev = inOr;
            inOr = true;
            try {
                int left = or.getLeft().accept(this);
                if (left >= 2) {
                    return left;
                }
                return left + or.getRight().accept(this);
            } finally {
                inOr = prev;
            }
        }

        @Override
        public Integer visit(Operators.Not not) {
            // LogicalInverseRewriter has already pushed Not past Eq/In/And/Or; remaining Not wrappers
            // (e.g. Not(Contains)) cannot use Bloom filters.
            return 0;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Integer visit(Operators.UserDefined<T, U> ud) {
            return 0;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Integer visit(Operators.LogicalNotUserDefined<T, U> ud) {
            return 0;
        }
    }

    /** Bloom only. Dictionary usefulness is {@link DictionaryPruning#columns}. */
    private static final class Visitor implements FilterPredicate.Visitor<Boolean> {

        private final List<ColumnChunkMetaData> columnsList;
        private final Map<ColumnPath, ColumnChunkMetaData> columns;

        Visitor(BlockMetaData rowGroup) {
            this.columnsList = rowGroup.getColumns();
            this.columns = new HashMap<>();
            for (ColumnChunkMetaData c : columnsList) {
                columns.put(c.getPath(), c);
            }
        }

        private ColumnChunkMetaData column(Operators.Column<?> col) {
            return columns.get(col.getColumnPath());
        }

        private boolean miss(FilterPredicate leaf) {
            try {
                return StatisticsFilter.canDrop(leaf, columnsList);
            } catch (RuntimeException e) {
                logger.debug("StatisticsFilter.canDrop failed; treating leaf as not MISS", e);
                return false;
            }
        }

        /** Bloom pages are only read for {@code Eq} and {@code In}. */
        private boolean bloom(Operators.Column<?> col) {
            ColumnChunkMetaData chunk = column(col);
            return chunk != null && chunk.getBloomFilterOffset() > 0 && chunk.getBloomFilterLength() > 0;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Eq<T> eq) {
            if (miss(eq) || eq.getValue() == null) {
                return false;
            }
            NonNullableMinMax rules = NonNullableMinMax.of(column(eq.getColumn()));
            if (rules != null && rules.storesConstant(eq.getValue())) {
                return false;
            }
            return bloom(eq.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.NotEq<T> notEq) {
            return false;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Lt<T> lt) {
            return false;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.LtEq<T> ltEq) {
            return false;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Gt<T> gt) {
            return false;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.GtEq<T> gtEq) {
            return false;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.In<T> in) {
            Set<T> values = in.getValues();
            if (miss(in) || containsNull(values)) {
                return false;
            }
            if (values != null && values.isEmpty() == false) {
                NonNullableMinMax rules = NonNullableMinMax.of(column(in.getColumn()));
                if (rules != null && rules.storesConstantIn(values)) {
                    return false;
                }
            }
            return bloom(in.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.NotIn<T> notIn) {
            return false;
        }

        /** ES|QL does not push {@code Contains}. */
        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Contains<T> contains) {
            return false;
        }

        @Override
        public Boolean visit(Operators.And and) {
            return and.getLeft().accept(this) || and.getRight().accept(this);
        }

        @Override
        public Boolean visit(Operators.Or or) {
            return or.getLeft().accept(this) || or.getRight().accept(this);
        }

        @Override
        public Boolean visit(Operators.Not not) {
            return not.getPredicate().accept(this);
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(Operators.UserDefined<T, U> ud) {
            return false;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(Operators.LogicalNotUserDefined<T, U> ud) {
            return false;
        }

        private static boolean containsNull(Set<?> values) {
            if (values == null) {
                return false;
            }
            for (Object value : values) {
                if (value == null) {
                    return true;
                }
            }
            return false;
        }
    }
}
