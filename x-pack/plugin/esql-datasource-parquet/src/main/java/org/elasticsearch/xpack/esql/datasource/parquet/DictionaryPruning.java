/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.dictionarylevel.DictionaryFilter;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.LogicalInverseRewriter;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Chooses the dictionary pages that can still eliminate a row group, then asks parquet-mr's
 * {@link DictionaryFilter} to probe them. Pages that cannot change the answer are not read:
 * {@link DictionaryFilter} sees a constant for those leaves, and {@link #canDrop} wraps the
 * store so an unselected path returns null instead of a GET.
 *
 * <p>A range is probed when footer min/max does not already decide it: the statistic is missing,
 * or a truncated bound still overlaps the literal. An exact numeric extreme that satisfies the
 * comparison is a stored value, so the group cannot be dropped. A bound that already contains
 * every value is not probed either. A large dictionary is still probed for an equality. A plain
 * page, and a column hidden by an {@code OR} that might match, are left unread.
 */
final class DictionaryPruning {

    private static final Logger logger = LogManager.getLogger(DictionaryPruning.class);

    /** Test hook. Counts dictionary pages {@link #canDrop} actually reads, per column path. */
    static final ThreadLocal<Map<String, Integer>> decodedPagesForTests = new ThreadLocal<>();

    /** {@link DictionaryFilter} drops {@code eq} on a column that is not in the file. */
    private static final FilterPredicate MUST_DROP = FilterApi.eq(FilterApi.intColumn("\0drop"), 0);
    /** {@link DictionaryFilter} keeps {@code eq(null)} without reading. */
    private static final FilterPredicate MUST_KEEP = FilterApi.eq(FilterApi.intColumn("\0keep"), (Integer) null);

    private DictionaryPruning() {}

    /**
     * Columns whose dictionary pages can still eliminate {@code block}. Empty when the dictionary
     * level should not run. Does not read a dictionary. The preload and the open path both use this
     * set, so a page that is probed was fetched and a page that was not fetched is not probed.
     */
    static Set<String> columns(FilterPredicate predicate, BlockMetaData block) {
        Decision decision = walk(predicate, block);
        return decision.kind == Kind.PROBE ? decision.columns : Set.of();
    }

    /**
     * {@code true} when no row in {@code block} can match {@code predicate}. Reads only columns
     * {@link #columns} would return, through {@code store}.
     */
    static boolean canDrop(FilterPredicate predicate, BlockMetaData block, DictionaryPageReadStore store) {
        Decision decision = walk(predicate, block);
        if (decision.kind == Kind.DROP) {
            return true;
        }
        if (decision.kind != Kind.PROBE) {
            return false;
        }
        return DictionaryFilter.canDrop(decision.predicate, block.getColumns(), new SelectedStore(store, decision.columns));
    }

    private static Decision walk(FilterPredicate predicate, BlockMetaData block) {
        return LogicalInverseRewriter.rewrite(predicate).accept(new Walker(block));
    }

    private enum Kind {
        /** Cannot prove the subtree false. */
        MIGHT,
        /** Proven false without a dictionary read. */
        DROP,
        /** Might be false; {@link Decision#columns} names the pages {@link DictionaryFilter} may read. */
        PROBE
    }

    private enum Bound {
        LT,
        LTE,
        GT,
        GTE
    }

    private record Decision(Kind kind, Set<String> columns, @Nullable FilterPredicate predicate) {
        static final Decision MIGHT = new Decision(Kind.MIGHT, Set.of(), null);
        static final Decision DROP = new Decision(Kind.DROP, Set.of(), null);

        static Decision probe(String column, FilterPredicate leaf) {
            return new Decision(Kind.PROBE, Set.of(column), leaf);
        }
    }

    private static final class Walker implements FilterPredicate.Visitor<Decision> {

        private final List<ColumnChunkMetaData> columnsList;
        private final Map<ColumnPath, ColumnChunkMetaData> columns;

        Walker(BlockMetaData block) {
            this.columnsList = block.getColumns();
            this.columns = new HashMap<>();
            for (ColumnChunkMetaData column : columnsList) {
                columns.put(column.getPath(), column);
            }
        }

        private ColumnChunkMetaData column(Operators.Column<?> col) {
            return columns.get(col.getColumnPath());
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Eq<T> eq) {
            T value = eq.getValue();
            if (value == null) {
                return Decision.MIGHT;
            }
            ColumnChunkMetaData meta = column(eq.getColumn());
            if (meta == null) {
                return Decision.DROP;
            }
            if (nanLiteral(meta, value) || readable(meta) == false || valueIsPresent(meta, value)) {
                return Decision.MIGHT;
            }
            if (miss(eq)) {
                return Decision.DROP;
            }
            return Decision.probe(meta.getPath().toDotString(), eq);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.NotEq<T> notEq) {
            T value = notEq.getValue();
            ColumnChunkMetaData meta = column(notEq.getColumn());
            if (value == null && meta == null) {
                return Decision.DROP;
            }
            if (value == null || meta == null || nanLiteral(meta, value) || readable(meta) == false || mayContainNull(meta)) {
                return Decision.MIGHT;
            }
            // A known min/max that is not this value is more than one dictionary entry, or the value
            // is absent. DictionaryFilter drops NotEq only for a singleton equal to the literal.
            // Float min/max omit NaN, so a column whose min and max equal the literal can still hold
            // NaN and must be read.
            if (hasMinMax(meta)) {
                if (valueIsPresent(meta, value) == false) {
                    return Decision.MIGHT;
                }
                if (mayOmitNaN(meta)) {
                    return Decision.probe(meta.getPath().toDotString(), notEq);
                }
                return Decision.DROP;
            }
            return Decision.probe(meta.getPath().toDotString(), notEq);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Lt<T> lt) {
            return range(lt, column(lt.getColumn()), lt.getValue(), Bound.LT);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.LtEq<T> ltEq) {
            return range(ltEq, column(ltEq.getColumn()), ltEq.getValue(), Bound.LTE);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Gt<T> gt) {
            return range(gt, column(gt.getColumn()), gt.getValue(), Bound.GT);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.GtEq<T> gtEq) {
            return range(gtEq, column(gtEq.getColumn()), gtEq.getValue(), Bound.GTE);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.In<T> in) {
            Set<T> values = in.getValues();
            if (values != null && values.isEmpty()) {
                return Decision.DROP;
            }
            ColumnChunkMetaData meta = column(in.getColumn());
            if (containsNull(values) || (meta != null && containsNan(meta, values))) {
                return Decision.MIGHT;
            }
            if (meta == null) {
                return Decision.DROP;
            }
            if (readable(meta) == false || anyValuePresent(meta, values)) {
                return Decision.MIGHT;
            }
            if (miss(in)) {
                return Decision.DROP;
            }
            return Decision.probe(meta.getPath().toDotString(), in);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.NotIn<T> notIn) {
            Set<T> values = notIn.getValues();
            ColumnChunkMetaData meta = column(notIn.getColumn());
            if (values != null && values.size() == 1 && containsNull(values) && meta == null) {
                return Decision.DROP;
            }
            if (containsNull(values) || meta == null || containsNan(meta, values) || readable(meta) == false || mayContainNull(meta)) {
                return Decision.MIGHT;
            }
            // Every non-null value sits outside the set, so NotIn is true for every row.
            if (notInMatchesAll(meta, values)) {
                return Decision.MIGHT;
            }
            return Decision.probe(meta.getPath().toDotString(), notIn);
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Contains<T> contains) {
            return Decision.MIGHT;
        }

        @Override
        public Decision visit(Operators.And and) {
            Decision left = and.getLeft().accept(this);
            if (left.kind == Kind.DROP) {
                return Decision.DROP;
            }
            Decision right = and.getRight().accept(this);
            if (right.kind == Kind.DROP) {
                return Decision.DROP;
            }
            if (left.kind == Kind.MIGHT && right.kind == Kind.MIGHT) {
                return Decision.MIGHT;
            }
            return new Decision(Kind.PROBE, union(left.columns, right.columns), FilterApi.and(pred(left), pred(right)));
        }

        @Override
        public Decision visit(Operators.Or or) {
            // A side that might match blocks the OR. Do not probe the other side.
            Decision left = or.getLeft().accept(this);
            if (left.kind == Kind.MIGHT) {
                return Decision.MIGHT;
            }
            Decision right = or.getRight().accept(this);
            if (right.kind == Kind.MIGHT) {
                return Decision.MIGHT;
            }
            if (left.kind == Kind.DROP && right.kind == Kind.DROP) {
                return Decision.DROP;
            }
            return new Decision(Kind.PROBE, union(left.columns, right.columns), FilterApi.or(pred(left), pred(right)));
        }

        @Override
        public Decision visit(Operators.Not not) {
            throw new IllegalArgumentException("dictionary pruning saw Not after LogicalInverseRewriter [" + not + "]");
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision visit(Operators.UserDefined<T, U> ud) {
            return userDefined(ud, ud, false);
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision visit(Operators.LogicalNotUserDefined<T, U> ud) {
            return userDefined(ud.getUserDefined(), ud, true);
        }

        private <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision userDefined(
            Operators.UserDefined<T, U> ud,
            FilterPredicate leaf,
            boolean inverted
        ) {
            ColumnChunkMetaData meta = column(ud.getColumn());
            UserDefinedPredicate<T> predicate = ud.getUserDefinedPredicate();
            if (meta == null) {
                boolean acceptsNull = predicate.acceptsNullValue();
                if (inverted) {
                    return acceptsNull ? Decision.DROP : Decision.MIGHT;
                }
                return acceptsNull ? Decision.MIGHT : Decision.DROP;
            }
            if (readable(meta) == false || predicate.acceptsNullValue()) {
                return Decision.MIGHT;
            }
            // DictionaryFilter drops NOT(udp) here: udp rejected nulls and kept every dictionary
            // value, so the negation is false on the dictionary. Null rows still match it.
            if (inverted && mayContainNull(meta)) {
                return Decision.MIGHT;
            }
            return Decision.probe(meta.getPath().toDotString(), leaf);
        }

        /**
         * Statistics that miss drop without a read. An exact extreme that satisfies the comparison,
         * or a bound that already contains every value, cannot drop. Anything still undecided is
         * probed, including a missing statistic and a truncated bound that overlaps the literal.
         */
        private Decision range(FilterPredicate leaf, @Nullable ColumnChunkMetaData meta, @Nullable Object value, Bound bound) {
            if (meta == null) {
                return Decision.DROP;
            }
            if (value == null || nanLiteral(meta, value) || readable(meta) == false) {
                return Decision.MIGHT;
            }
            if (miss(leaf)) {
                return Decision.DROP;
            }
            if (rangeCovers(meta, value, bound) || extremeMatches(meta, value, bound)) {
                return Decision.MIGHT;
            }
            return Decision.probe(meta.getPath().toDotString(), leaf);
        }

        private boolean readable(ColumnChunkMetaData meta) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            // DictionaryFilter reads these and then discards the page. Null from the store is the same answer.
            if (type == PrimitiveTypeName.BOOLEAN || type == PrimitiveTypeName.INT96) {
                return false;
            }
            return ParquetFormatReader.dictionaryFilterReadsDictionary(meta);
        }

        private boolean miss(FilterPredicate leaf) {
            try {
                return StatisticsFilter.canDrop(leaf, columnsList);
            } catch (RuntimeException e) {
                logger.debug("StatisticsFilter.canDrop failed; treating leaf as not MISS", e);
                return false;
            }
        }

        private boolean valueIsPresent(ColumnChunkMetaData meta, Object value) {
            Statistics<?> stats = minMax(meta);
            return stats != null && compareMin(stats, value) == 0 && compareMax(stats, value) == 0;
        }

        private boolean anyValuePresent(ColumnChunkMetaData meta, Set<?> values) {
            if (values == null) {
                return false;
            }
            for (Object value : values) {
                if (valueIsPresent(meta, value)) {
                    return true;
                }
            }
            return false;
        }

        /** Every non-null value is outside {@code values}, so NotIn matches every row. */
        private boolean notInMatchesAll(ColumnChunkMetaData meta, Set<?> values) {
            Statistics<?> stats = minMax(meta);
            if (stats == null || values == null || values.isEmpty()) {
                return false;
            }
            for (Object candidate : values) {
                if (candidate != null && compareMin(stats, candidate) <= 0 && compareMax(stats, candidate) >= 0) {
                    return false;
                }
            }
            return true;
        }

        private boolean rangeCovers(ColumnChunkMetaData meta, Object value, Bound bound) {
            Statistics<?> stats = minMax(meta);
            if (stats == null) {
                return false;
            }
            int min = compareMin(stats, value);
            int max = compareMax(stats, value);
            return switch (bound) {
                case LT -> max < 0;
                case LTE -> max <= 0;
                case GT -> min > 0;
                case GTE -> min >= 0;
            };
        }

        /**
         * Exact min/max is a value in the column, so the extreme that can satisfy {@code bound}
         * keeps the group. Truncated binary bounds are not that value.
         */
        private static boolean extremeMatches(ColumnChunkMetaData meta, Object value, Bound bound) {
            if (exactMinMax(meta) == false) {
                return false;
            }
            Statistics<?> stats = minMax(meta);
            if (stats == null) {
                return false;
            }
            return switch (bound) {
                case LT -> compareMin(stats, value) < 0;
                case LTE -> compareMin(stats, value) <= 0;
                case GT -> compareMax(stats, value) > 0;
                case GTE -> compareMax(stats, value) >= 0;
            };
        }

        /** Numeric and boolean bounds are stored values. Binary bounds may be a truncated prefix. */
        private static boolean exactMinMax(ColumnChunkMetaData meta) {
            return switch (meta.getPrimitiveType().getPrimitiveTypeName()) {
                case BOOLEAN, INT32, INT64, FLOAT, DOUBLE -> true;
                case FIXED_LEN_BYTE_ARRAY -> float16(meta);
                case BINARY, INT96 -> false;
            };
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static int compareMin(Statistics stats, Object value) {
            return stats.compareMinToValue((Comparable) value);
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static int compareMax(Statistics stats, Object value) {
            return stats.compareMaxToValue((Comparable) value);
        }

        private static Statistics<?> minMax(ColumnChunkMetaData meta) {
            Statistics<?> stats = meta.getStatistics();
            if (stats == null || stats.isEmpty() || stats.hasNonNullValue() == false) {
                return null;
            }
            return stats;
        }

        private boolean hasMinMax(ColumnChunkMetaData meta) {
            return minMax(meta) != null;
        }

        private static boolean mayContainNull(ColumnChunkMetaData meta) {
            Statistics<?> stats = meta.getStatistics();
            return stats == null || stats.isNumNullsSet() == false || stats.getNumNulls() > 0;
        }

        /** Float, double, and float16 statistics do not include NaN in min/max. */
        private static boolean mayOmitNaN(ColumnChunkMetaData meta) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            return type == PrimitiveTypeName.FLOAT || type == PrimitiveTypeName.DOUBLE || float16(meta);
        }

        private static boolean nanLiteral(ColumnChunkMetaData meta, Object value) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            return switch (type) {
                case FLOAT -> value instanceof Float f && Float.isNaN(f);
                case DOUBLE -> value instanceof Double d && Double.isNaN(d);
                case FIXED_LEN_BYTE_ARRAY -> float16(meta)
                    && value instanceof Binary binary
                    && binary.length() == 2
                    && org.apache.parquet.schema.Float16.isNaN(binary.get2BytesLittleEndian());
                case BOOLEAN, INT32, INT64, INT96, BINARY -> false;
            };
        }

        private static boolean containsNan(ColumnChunkMetaData meta, Set<?> values) {
            for (Object value : values) {
                if (nanLiteral(meta, value)) {
                    return true;
                }
            }
            return false;
        }

        private static boolean float16(ColumnChunkMetaData meta) {
            return meta.getPrimitiveType().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation;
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

    private static FilterPredicate pred(Decision decision) {
        return switch (decision.kind) {
            case DROP -> MUST_DROP;
            case MIGHT -> MUST_KEEP;
            case PROBE -> decision.predicate;
        };
    }

    private static Set<String> union(Set<String> left, Set<String> right) {
        if (left.isEmpty()) {
            return right;
        }
        if (right.isEmpty()) {
            return left;
        }
        Set<String> both = new HashSet<>(left);
        both.addAll(right);
        return both;
    }

    /** {@link DictionaryFilter} gets null, and no GET, for a column the selector left out. */
    private static final class SelectedStore implements DictionaryPageReadStore {
        private final DictionaryPageReadStore delegate;
        private final Set<String> columns;

        SelectedStore(DictionaryPageReadStore delegate, Set<String> columns) {
            this.delegate = delegate;
            this.columns = columns;
        }

        @Override
        public DictionaryPage readDictionaryPage(ColumnDescriptor descriptor) {
            String path = ColumnPath.get(descriptor.getPath()).toDotString();
            if (columns.contains(path) == false) {
                return null;
            }
            Map<String, Integer> decoded = decodedPagesForTests.get();
            if (decoded != null) {
                decoded.merge(path, 1, Integer::sum);
            }
            return delegate.readDictionaryPage(descriptor);
        }
    }
}
