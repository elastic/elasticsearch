/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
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
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Chooses the dictionary pages that can still eliminate a row group, then probes them. An
 * equality or a small {@code IN} on a fixed-width numeric dictionary scans the plain page bytes.
 * Every other shape goes to parquet-mr's {@link DictionaryFilter}. Pages that cannot change the
 * answer are not read: the walker substitutes a constant for those leaves, and {@link #canDrop}
 * wraps the store so an unselected path returns null instead of a GET.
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

    /** Test hook. When {@code true}, {@link #allMatch} proves nothing, so a test can read with the shortcut off. */
    static final ThreadLocal<Boolean> allMatchDisabledForTests = new ThreadLocal<>();

    /** Test hook. Counts plain numeric pages scanned without a {@link DictionaryFilter} set, per column path. */
    static final ThreadLocal<Map<String, Integer>> directScansForTests = new ThreadLocal<>();

    /**
     * Largest {@code IN} set scanned as raw values. A longer set is left to {@link DictionaryFilter},
     * which hashes the dictionary. Comparing a short literal list does not.
     */
    static final int DIRECT_IN_LIMIT = 32;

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
        Decision decision = walk(predicate, new Walker(block));
        return decision.kind == Kind.PROBE ? decision.columns : Set.of();
    }

    /**
     * {@code true} when no row in {@code block} can match {@code predicate}. Reads only columns
     * {@link #columns} would return, through {@code store}. Equality and a small {@code IN} scan
     * those pages first; the leaves left over go to one {@link DictionaryFilter} call per row group.
     */
    static boolean canDrop(FilterPredicate predicate, BlockMetaData block, DictionaryPageReadStore store) {
        Walker walker = new Walker(block);
        Decision decision = walk(predicate, walker);
        if (decision.kind == Kind.DROP) {
            return true;
        }
        if (decision.kind != Kind.PROBE) {
            return false;
        }
        SelectedStore selected = new SelectedStore(store, decision.columns);
        FilterPredicate rest = decision.predicate.accept(new Probe(walker.columns, selected));
        return rest == MUST_DROP || (rest != MUST_KEEP && DictionaryFilter.canDrop(rest, block.getColumns(), selected));
    }

    /**
     * The per-row-group answers of {@link #allMatch}, filled by the reader, and the columns whose decode the
     * statistics proof guards (a matching stored value could decode to a non-matching one): the dictionary proof skips
     * those columns.
     */
    record DictionaryAllMatch(boolean[] groups, Set<ColumnPath> temporalBoundsColumns, Set<ColumnPath> nonNegativeLongColumns) {}

    /**
     * {@code true} when every row in {@code block} matches {@code predicate}, so the scan can take the
     * trivially-passes path. Each top-level conjunct is proven either by footer statistics
     * ({@link TriviallyPassesChecker}) or by the dictionary pages already {@code fetched} for pruning: no entry
     * satisfies the conjunct's negation, its columns hold no null, and every data page is dictionary-encoded, so the
     * dictionary holds every value. A non-contiguous {@code IN} that covers every entry is the typical case. Reads no
     * page outside {@code fetched}.
     */
    static boolean allMatch(
        FilterPredicate predicate,
        BlockMetaData block,
        Set<String> fetched,
        DictionaryAllMatch guards,
        DictionaryPageReadStore store
    ) {
        if (Boolean.TRUE.equals(allMatchDisabledForTests.get())) {
            return false;
        }
        Map<ColumnPath, ColumnChunkMetaData> chunks = new HashMap<>();
        for (ColumnChunkMetaData chunk : block.getColumns()) {
            chunks.put(chunk.getPath(), chunk);
        }
        return conjunctsMatch(predicate, block, chunks, guards, new SelectedStore(store, fetched));
    }

    private static boolean conjunctsMatch(
        FilterPredicate predicate,
        BlockMetaData block,
        Map<ColumnPath, ColumnChunkMetaData> chunks,
        DictionaryAllMatch guards,
        SelectedStore store
    ) {
        if (predicate instanceof Operators.And and) {
            return conjunctsMatch(and.getLeft(), block, chunks, guards, store)
                && conjunctsMatch(and.getRight(), block, chunks, guards, store);
        }
        if (TriviallyPassesChecker.check(predicate, block, guards.temporalBoundsColumns(), guards.nonNegativeLongColumns())) {
            return true;
        }
        Set<ColumnPath> paths = new HashSet<>();
        if (predicate.accept(new LeafColumns(paths)) == false || paths.isEmpty()) {
            return false;
        }
        for (ColumnPath path : paths) {
            // An absent column is all null, and DictionaryFilter answers "cannot match" for it: never a proof here.
            ColumnChunkMetaData meta = chunks.get(path);
            if (meta == null
                || store.columns.contains(path.toDotString()) == false
                || guards.temporalBoundsColumns().contains(path)
                || guards.nonNegativeLongColumns().contains(path)
                || dictionaryProvable(meta) == false
                || meta.getValueCount() != block.getRowCount()
                || Walker.mayContainNull(meta)) {
                return false;
            }
        }
        try {
            // A dictionary larger than the IN list (one value for an Eq) cannot be covered by it; the page is cached,
            // expanding it is not.
            if (predicate instanceof Operators.In<?> in && dictionarySize(in.getColumn(), chunks, store) > in.getValues().size()) {
                return false;
            }
            if (predicate instanceof Operators.Eq<?> eq && dictionarySize(eq.getColumn(), chunks, store) > 1) {
                return false;
            }
            FilterPredicate negated = LogicalInverseRewriter.rewrite(FilterApi.not(predicate));
            return DictionaryFilter.canDrop(negated, block.getColumns(), store);
        } catch (RuntimeException e) {
            logger.debug("dictionary all-match proof failed; treating the row group as undecided", e);
            return false;
        }
    }

    private static int dictionarySize(
        Operators.Column<?> column,
        Map<ColumnPath, ColumnChunkMetaData> chunks,
        DictionaryPageReadStore store
    ) {
        ColumnChunkMetaData meta = chunks.get(column.getColumnPath());
        DictionaryPage page = store.readDictionaryPage(new ColumnDescriptor(meta.getPath().toArray(), meta.getPrimitiveType(), 0, 0));
        return page == null ? Integer.MAX_VALUE : page.getDictionarySize();
    }

    /**
     * Data pages that are all dictionary-encoded, so the dictionary holds every value, of a type whose dictionary
     * comparison is the ES|QL one. Floating point is left out: the dictionary compares with {@code equals}, so
     * {@code -0.0} differs from {@code 0.0} and NaN is ordered. {@code INT64} covers {@code UINT_64}, ordered by the
     * column's unsigned comparator like the statistics, and identity or scale-down timestamps; the decode-guarded
     * columns of {@link DictionaryAllMatch} (scale-up timestamps, signed {@code INT64} read as unsigned) are skipped.
     */
    private static boolean dictionaryProvable(ColumnChunkMetaData meta) {
        boolean comparable = switch (meta.getPrimitiveType().getPrimitiveTypeName()) {
            case INT32, INT64, BINARY -> true;
            case FIXED_LEN_BYTE_ARRAY -> NonNullableMinMax.float16(meta) == false;
            case BOOLEAN, INT96, FLOAT, DOUBLE -> false;
        };
        return comparable && ParquetFormatReader.dictionaryFilterReadsDictionary(meta);
    }

    /** Collects the columns of every leaf; {@code false} for a leaf {@link #allMatch} does not reason about. */
    private record LeafColumns(Set<ColumnPath> paths) implements FilterPredicate.Visitor<Boolean> {
        private Boolean leaf(Operators.Column<?> column) {
            paths.add(column.getColumnPath());
            return true;
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Eq<T> eq) {
            return leaf(eq.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.NotEq<T> notEq) {
            return leaf(notEq.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Lt<T> lt) {
            return leaf(lt.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.LtEq<T> ltEq) {
            return leaf(ltEq.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Gt<T> gt) {
            return leaf(gt.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.GtEq<T> gtEq) {
            return leaf(gtEq.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.In<T> in) {
            return leaf(in.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.NotIn<T> notIn) {
            return leaf(notIn.getColumn());
        }

        @Override
        public <T extends Comparable<T>> Boolean visit(Operators.Contains<T> contains) {
            return false;
        }

        @Override
        public Boolean visit(Operators.And and) {
            return and.getLeft().accept(this) && and.getRight().accept(this);
        }

        @Override
        public Boolean visit(Operators.Or or) {
            return or.getLeft().accept(this) && or.getRight().accept(this);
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
    }

    private static void noteDirectScan(String path) {
        Map<String, Integer> scans = directScansForTests.get();
        if (scans != null) {
            scans.merge(path, 1, Integer::sum);
        }
    }

    private static Decision walk(FilterPredicate predicate, Walker walker) {
        return LogicalInverseRewriter.rewrite(predicate).accept(walker);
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
                if (NonNullableMinMax.mayOmitNaN(meta)) {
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
                case FIXED_LEN_BYTE_ARRAY -> NonNullableMinMax.float16(meta);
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

        private static boolean nanLiteral(ColumnChunkMetaData meta, Object value) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            return switch (type) {
                case FLOAT -> value instanceof Float f && Float.isNaN(f);
                case DOUBLE -> value instanceof Double d && Double.isNaN(d);
                case FIXED_LEN_BYTE_ARRAY -> NonNullableMinMax.float16(meta)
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

    /**
     * Byte scan for fixed-width numeric {@code Eq} and small {@code In}. Returns what is left for
     * {@link DictionaryFilter}: {@link #MUST_DROP} or {@link #MUST_KEEP} once decided, otherwise a
     * tree of the leaves it did not scan. Scanned leaves run before those leaves, which changes only
     * which selected pages are read, and so which unchecked read failures surface.
     */
    private static final class Probe implements FilterPredicate.Visitor<FilterPredicate> {

        private final Map<ColumnPath, ColumnChunkMetaData> columns;
        private final DictionaryPageReadStore store;

        Probe(Map<ColumnPath, ColumnChunkMetaData> columns, DictionaryPageReadStore store) {
            this.columns = columns;
            this.store = store;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.Eq<T> eq) {
            T value = eq.getValue();
            if (value == null) {
                return MUST_KEEP;
            }
            ColumnChunkMetaData meta = columns.get(eq.getColumn().getColumnPath());
            if (meta == null) {
                return MUST_DROP;
            }
            long[] needles = literals(meta, List.of(value));
            return needles == null ? eq : scan(eq, meta, needles);
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.In<T> in) {
            Set<T> values = in.getValues();
            ColumnChunkMetaData meta = columns.get(in.getColumn().getColumnPath());
            if (meta == null || values == null || values.size() > DIRECT_IN_LIMIT) {
                return in;
            }
            long[] needles = literals(meta, values);
            return needles == null ? in : scan(in, meta, needles);
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.NotEq<T> notEq) {
            return notEq;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.Lt<T> lt) {
            return lt;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.LtEq<T> ltEq) {
            return ltEq;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.Gt<T> gt) {
            return gt;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.GtEq<T> gtEq) {
            return gtEq;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.NotIn<T> notIn) {
            return notIn;
        }

        @Override
        public <T extends Comparable<T>> FilterPredicate visit(Operators.Contains<T> contains) {
            return contains;
        }

        @Override
        public FilterPredicate visit(Operators.And and) {
            FilterPredicate left = and.getLeft().accept(this);
            if (left == MUST_DROP) {
                return MUST_DROP;
            }
            FilterPredicate right = and.getRight().accept(this);
            if (left == MUST_KEEP || right == MUST_DROP) {
                return right;
            }
            return right == MUST_KEEP ? left : FilterApi.and(left, right);
        }

        @Override
        public FilterPredicate visit(Operators.Or or) {
            FilterPredicate left = or.getLeft().accept(this);
            if (left == MUST_KEEP) {
                return MUST_KEEP;
            }
            FilterPredicate right = or.getRight().accept(this);
            if (left == MUST_DROP || right == MUST_KEEP) {
                return right;
            }
            return right == MUST_DROP ? left : FilterApi.or(left, right);
        }

        @Override
        public FilterPredicate visit(Operators.Not not) {
            throw new IllegalArgumentException("dictionary probe saw Not after LogicalInverseRewriter [" + not + "]");
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> FilterPredicate visit(Operators.UserDefined<T, U> ud) {
            return ud;
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> FilterPredicate visit(
            Operators.LogicalNotUserDefined<T, U> ud
        ) {
            return ud;
        }

        /**
         * {@link #MUST_DROP} when none of {@code needles} occurs. Float and double needles are
         * {@code floatToIntBits} / {@code doubleToLongBits}, so {@code +0} and {@code -0} do not match.
         * A null page or a failed read keeps the group. A short page or a non-plain encoding returns
         * {@code leaf}, so {@link DictionaryFilter} answers it, including its unchecked decode failures.
         */
        private FilterPredicate scan(FilterPredicate leaf, ColumnChunkMetaData meta, long[] needles) {
            try {
                ColumnDescriptor descriptor = new ColumnDescriptor(meta.getPath().toArray(), meta.getPrimitiveType(), -1, -1);
                DictionaryPage page = store.readDictionaryPage(descriptor);
                if (page == null) {
                    return MUST_KEEP;
                }
                Encoding encoding = page.getEncoding();
                if (encoding != Encoding.PLAIN && encoding != Encoding.PLAIN_DICTIONARY) {
                    return leaf;
                }
                int width = width(meta.getPrimitiveType().getPrimitiveTypeName());
                int count = page.getDictionarySize();
                ByteBuffer buf = page.getBytes().toByteBuffer().duplicate().order(ByteOrder.LITTLE_ENDIAN);
                long needed = (long) count * width;
                if (count < 0 || needed > buf.remaining()) {
                    return leaf;
                }
                noteDirectScan(meta.getPath().toDotString());
                return found(buf, count, width, needles) ? MUST_KEEP : MUST_DROP;
            } catch (IOException e) {
                logger.debug("dictionary probe failed; keeping the row group", e);
                return MUST_KEEP;
            }
        }

        /** {@code null} when a value is not a non-NaN literal of {@code meta}'s physical type. */
        private static long[] literals(ColumnChunkMetaData meta, Iterable<?> values) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            int width = width(type);
            if (width < 0) {
                return null;
            }
            int count = 0;
            for (Object ignored : values) {
                count++;
            }
            long[] needles = new long[count];
            int i = 0;
            for (Object value : values) {
                Long bits = literal(type, value);
                if (bits == null) {
                    return null;
                }
                needles[i++] = bits;
            }
            return needles;
        }

        private static Long literal(PrimitiveTypeName type, Object value) {
            return switch (type) {
                case INT32 -> value instanceof Integer number ? (long) number : null;
                case INT64 -> value instanceof Long number ? number : null;
                case FLOAT -> value instanceof Float number && Float.isNaN(number) == false
                    ? Integer.toUnsignedLong(Float.floatToIntBits(number))
                    : null;
                case DOUBLE -> value instanceof Double number && Double.isNaN(number) == false ? Double.doubleToLongBits(number) : null;
                case BOOLEAN, INT96, BINARY, FIXED_LEN_BYTE_ARRAY -> null;
            };
        }

        private static int width(PrimitiveTypeName type) {
            return switch (type) {
                case INT32, FLOAT -> Integer.BYTES;
                case INT64, DOUBLE -> Long.BYTES;
                case BOOLEAN, INT96, BINARY, FIXED_LEN_BYTE_ARRAY -> -1;
            };
        }

        /** Only the first {@code count} values. Trailing bytes are not dictionary entries. */
        private static boolean found(ByteBuffer buf, int count, int width, long[] needles) {
            if (width == Integer.BYTES) {
                for (int i = 0; i < count; i++) {
                    int bits = buf.getInt();
                    for (long needle : needles) {
                        if (bits == (int) needle) {
                            return true;
                        }
                    }
                }
                return false;
            }
            for (int i = 0; i < count; i++) {
                long bits = buf.getLong();
                for (long needle : needles) {
                    if (bits == needle) {
                        return true;
                    }
                }
            }
            return false;
        }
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
