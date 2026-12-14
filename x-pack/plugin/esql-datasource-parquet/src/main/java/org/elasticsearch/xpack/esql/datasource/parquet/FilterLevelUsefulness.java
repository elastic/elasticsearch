/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.statistics.Statistics;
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
 *   <li>MATCH (same null-safe min/max rules as {@link TriviallyPassesChecker}): every row already
 *       satisfies the leaf, so bloom cannot drop the group.</li>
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

        /**
         * Returns column statistics suitable for MATCH reasoning on a comparison whose semantics
         * fail on null rows. Same contract as {@code TriviallyPassesChecker.Visitor#nonNullableStats}:
         * populated min/max, observed non-null values, and {@code getNumNulls() == 0}.
         */
        @SuppressWarnings("rawtypes")
        private Statistics nonNullableStats(Operators.Column<?> col) {
            ColumnChunkMetaData chunk = column(col);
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
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.Eq<T> eq) {
            if (miss(eq) || eq.getValue() == null) {
                return false;
            }
            Statistics stats = nonNullableStats(eq.getColumn());
            if (stats != null && stats.compareMinToValue(eq.getValue()) == 0 && stats.compareMaxToValue(eq.getValue()) == 0) {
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
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public <T extends Comparable<T>> Boolean visit(Operators.In<T> in) {
            if (miss(in) || containsNull(in.getValues())) {
                return false;
            }
            Set<T> values = in.getValues();
            if (values != null && values.isEmpty() == false) {
                Statistics stats = nonNullableStats(in.getColumn());
                if (stats != null) {
                    for (T candidate : values) {
                        if (stats.compareMinToValue(candidate) == 0 && stats.compareMaxToValue(candidate) == 0) {
                            return false;
                        }
                    }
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
