/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.dictionarylevel.DictionaryFilter;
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

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Row-group dictionary pruning that reads a dictionary only when that column can prove the
 * group does not match. Equality, {@code IN}, not-equal and {@code NOT IN} probe the literals
 * against dictionary ids. Range comparisons and null checks never do: footer min/max already
 * cover them, and a dictionary page cannot prove a value is absent once a data page fell back
 * to a non-dictionary encoding or the dictionary is most of the column chunk.
 *
 * <p>Drop decisions for the leaves that still probe match {@link DictionaryFilter} after
 * {@link LogicalInverseRewriter}. A leaf this class refuses to probe can only keep a group
 * {@code DictionaryFilter} would have dropped.
 */
final class DictionaryPruning {

    private static final Logger logger = LogManager.getLogger(DictionaryPruning.class);

    /**
     * Skip an equality / {@code IN} dictionary when it is at least this large and at least half
     * the column chunk. Both sizes come from the footer. Below the floor a dictionary that
     * happens to be most of a tiny chunk is still cheap to probe.
     */
    static final long MIN_LARGE_DICTIONARY_BYTES = 64L * 1024;

    /** Test hook. Counts dictionary pages actually decoded by {@link #canDrop}, per column path. */
    static final ThreadLocal<Map<String, Integer>> decodedPagesForTests = new ThreadLocal<>();

    private DictionaryPruning() {}

    /**
     * Columns whose dictionary pages can still eliminate {@code block}. Empty when the dictionary
     * level should not run. Does not read a dictionary.
     */
    static Set<String> columns(FilterPredicate predicate, BlockMetaData block) {
        Decision decision = walk(predicate, block, null);
        return decision.kind == Kind.PROBE ? decision.columns : Set.of();
    }

    /**
     * {@code true} when no row in {@code block} can match {@code predicate} from dictionary ids.
     * Reads only columns {@link #columns} would return, and only through {@code store} (the
     * pre-warmed reader on the open path).
     */
    static boolean canDrop(FilterPredicate predicate, BlockMetaData block, DictionaryPageReadStore store) {
        return walk(predicate, block, store).kind == Kind.DROP;
    }

    private static Decision walk(FilterPredicate predicate, BlockMetaData block, @Nullable DictionaryPageReadStore store) {
        FilterPredicate rewritten = LogicalInverseRewriter.rewrite(predicate);
        // Selection does not read. Probing then reads only that set: an OR whose other branch
        // cannot prune is MIGHT and must not GET the equality column that columns() left out.
        Decision selected = rewritten.accept(new Walker(block, null, null));
        if (store == null || selected.kind != Kind.PROBE) {
            return selected;
        }
        return rewritten.accept(new Walker(block, store, selected.columns));
    }

    /**
     * On-disk dictionary page size from the footer, or {@code -1} when the footer does not
     * place the page before the first data page.
     */
    static long dictionaryBytes(ColumnChunkMetaData column) {
        long data = column.getFirstDataPageOffset();
        long dictOffset = column.getDictionaryPageOffset();
        long start = dictOffset > 0 ? dictOffset : column.getStartingPos();
        if (start > 0 && data > start) {
            return data - start;
        }
        return -1L;
    }

    /** Footer sizes only. {@code false} when either size is unknown. */
    static boolean dictionaryTooLarge(ColumnChunkMetaData column) {
        long dictBytes = dictionaryBytes(column);
        long chunkBytes = column.getTotalSize();
        if (dictBytes < MIN_LARGE_DICTIONARY_BYTES || chunkBytes <= 0) {
            return false;
        }
        return dictBytes * 2 >= chunkBytes;
    }

    private enum Kind {
        /** Cannot prove the subtree false. */
        MIGHT,
        /** Proven false without a dictionary read. */
        DROP,
        /** Might be false; {@link Decision#columns} names the pages to read. */
        PROBE
    }

    private record Decision(Kind kind, Set<String> columns) {
        static final Decision MIGHT = new Decision(Kind.MIGHT, Set.of());
        static final Decision DROP = new Decision(Kind.DROP, Set.of());

        static Decision probe(String column) {
            return new Decision(Kind.PROBE, Set.of(column));
        }
    }

    private static final class Walker implements FilterPredicate.Visitor<Decision> {

        private final List<ColumnChunkMetaData> columnsList;
        private final Map<ColumnPath, ColumnChunkMetaData> columns;
        /** {@code null} while selecting columns. Non-null while probing. */
        @Nullable
        private final DictionaryPageReadStore store;
        /** Columns selected for this group. {@code null} while selecting; probing refuses anything else. */
        @Nullable
        private final Set<String> readable;
        private final Map<String, Dictionary> loaded = new HashMap<>();
        private final Set<String> failed = new HashSet<>();

        Walker(BlockMetaData block, @Nullable DictionaryPageReadStore store, @Nullable Set<String> readable) {
            this.columnsList = block.getColumns();
            this.columns = new HashMap<>();
            for (ColumnChunkMetaData column : columnsList) {
                columns.put(column.getPath(), column);
            }
            this.store = store;
            this.readable = readable;
        }

        private ColumnChunkMetaData column(Operators.Column<?> col) {
            return columns.get(col.getColumnPath());
        }

        private boolean selecting() {
            return store == null;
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
            if (nanLiteral(meta, value) || probeable(meta) == false) {
                return Decision.MIGHT;
            }
            // Outside min/max on a pure dictionary is absence. Checked only after probeable:
            // a plain page or an unsupported type stays might-match, matching DictionaryFilter.
            if (miss(eq)) {
                return Decision.DROP;
            }
            if (eqMatchesAll(meta, value)) {
                return Decision.MIGHT;
            }
            if (selecting()) {
                return Decision.probe(meta.getPath().toDotString());
            }
            Dictionary dictionary = dictionary(meta);
            if (dictionary == null || contains(meta, dictionary, value)) {
                return Decision.MIGHT;
            }
            return Decision.DROP;
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.NotEq<T> notEq) {
            T value = notEq.getValue();
            ColumnChunkMetaData meta = column(notEq.getColumn());
            if (value == null && meta == null) {
                return Decision.DROP;
            }
            if (value == null || meta == null || nanLiteral(meta, value)) {
                return Decision.MIGHT;
            }
            // Unset null count is might-match even when min == max == literal: nulls satisfy !=.
            // StatisticsFilter drops that leaf; an OR of it with another drop must not.
            if (notEqMatchesAll(meta, value) || mayContainNull(meta) || hasMinMax(meta) || probeable(meta) == false) {
                return Decision.MIGHT;
            }
            if (selecting()) {
                return Decision.probe(meta.getPath().toDotString());
            }
            Dictionary dictionary = dictionary(meta);
            if (dictionary == null || singleton(meta, dictionary, value) == false) {
                return Decision.MIGHT;
            }
            return Decision.DROP;
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Lt<T> lt) {
            return range(lt, column(lt.getColumn()));
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.LtEq<T> ltEq) {
            return range(ltEq, column(ltEq.getColumn()));
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.Gt<T> gt) {
            return range(gt, column(gt.getColumn()));
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.GtEq<T> gtEq) {
            return range(gtEq, column(gtEq.getColumn()));
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.In<T> in) {
            Set<T> values = in.getValues();
            ColumnChunkMetaData meta = column(in.getColumn());
            if (containsNull(values) || (meta != null && containsNan(meta, values))) {
                return Decision.MIGHT;
            }
            if (meta == null) {
                return Decision.DROP;
            }
            if (probeable(meta) == false) {
                return Decision.MIGHT;
            }
            if (miss(in)) {
                return Decision.DROP;
            }
            if (inMatchesAll(meta, values)) {
                return Decision.MIGHT;
            }
            if (selecting()) {
                return Decision.probe(meta.getPath().toDotString());
            }
            Dictionary dictionary = dictionary(meta);
            if (dictionary == null || intersects(meta, dictionary, values)) {
                return Decision.MIGHT;
            }
            return Decision.DROP;
        }

        @Override
        public <T extends Comparable<T>> Decision visit(Operators.NotIn<T> notIn) {
            Set<T> values = notIn.getValues();
            ColumnChunkMetaData meta = column(notIn.getColumn());
            if (values.size() == 1 && containsNull(values) && meta == null) {
                return Decision.DROP;
            }
            if (containsNull(values) || meta == null || containsNan(meta, values)) {
                return Decision.MIGHT;
            }
            // StatisticsFilter never drops NotIn. mayContainNull still blocks a dictionary drop.
            if (notInMatchesAll(meta, values) || mayContainNull(meta) || probeable(meta) == false) {
                return Decision.MIGHT;
            }
            if (selecting()) {
                return Decision.probe(meta.getPath().toDotString());
            }
            Dictionary dictionary = dictionary(meta);
            if (dictionary == null || subset(meta, dictionary, values) == false) {
                return Decision.MIGHT;
            }
            return Decision.DROP;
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
            return new Decision(Kind.PROBE, union(left.columns, right.columns));
        }

        @Override
        public Decision visit(Operators.Or or) {
            // A side that might match blocks the OR. Do not probe the other side: one drop is not enough.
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
            return new Decision(Kind.PROBE, union(left.columns, right.columns));
        }

        @Override
        public Decision visit(Operators.Not not) {
            throw new IllegalArgumentException("dictionary pruning saw Not after LogicalInverseRewriter [" + not + "]");
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision visit(Operators.UserDefined<T, U> ud) {
            return userDefined(ud, false);
        }

        @Override
        public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision visit(Operators.LogicalNotUserDefined<T, U> ud) {
            return userDefined(ud.getUserDefined(), true);
        }

        private <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Decision userDefined(
            Operators.UserDefined<T, U> ud,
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
            if (probeable(meta) == false) {
                return Decision.MIGHT;
            }
            // NOT(udp) is true for null rows when udp rejects nulls. DictionaryFilter drops that
            // group anyway; keeping it is the only result that still returns those rows.
            if (inverted && predicate.acceptsNullValue() == false && mayContainNull(meta)) {
                return Decision.MIGHT;
            }
            if (predicate.acceptsNullValue()) {
                return Decision.MIGHT;
            }
            if (inverted == false && miss(ud)) {
                return Decision.DROP;
            }
            if (selecting()) {
                return Decision.probe(meta.getPath().toDotString());
            }
            Dictionary dictionary = dictionary(meta);
            if (dictionary == null || rejectsAll(meta, dictionary, predicate, inverted) == false) {
                return Decision.MIGHT;
            }
            return Decision.DROP;
        }

        /** Range and null checks never read a dictionary. A missing column is all nulls, which fails a comparison. */
        private Decision range(FilterPredicate leaf, @Nullable ColumnChunkMetaData meta) {
            if (meta == null) {
                return Decision.DROP;
            }
            // Plain pages stay might-match. A pure-dictionary statistics miss matches DictionaryFilter
            // without expanding the page. An ambiguous range is not probed.
            if (probeable(meta) && miss(leaf)) {
                return Decision.DROP;
            }
            return Decision.MIGHT;
        }

        private boolean probeable(ColumnChunkMetaData meta) {
            PrimitiveTypeName type = meta.getPrimitiveType().getPrimitiveTypeName();
            // expandDictionary returns null for these and the leaf stays might-match.
            if (type == PrimitiveTypeName.BOOLEAN || type == PrimitiveTypeName.INT96) {
                return false;
            }
            return ParquetFormatReader.dictionaryFilterReadsDictionary(meta) && dictionaryTooLarge(meta) == false;
        }

        private boolean miss(FilterPredicate leaf) {
            try {
                return StatisticsFilter.canDrop(leaf, columnsList);
            } catch (RuntimeException e) {
                logger.debug("StatisticsFilter.canDrop failed; treating leaf as not MISS", e);
                return false;
            }
        }

        private boolean eqMatchesAll(ColumnChunkMetaData meta, Object value) {
            Statistics<?> stats = nonNullableStats(meta);
            return stats != null && compareMin(stats, value) == 0 && compareMax(stats, value) == 0;
        }

        private boolean notEqMatchesAll(ColumnChunkMetaData meta, Object value) {
            Statistics<?> stats = nonNullableStats(meta);
            return stats != null && (compareMin(stats, value) > 0 || compareMax(stats, value) < 0);
        }

        private boolean inMatchesAll(ColumnChunkMetaData meta, Set<?> values) {
            Statistics<?> stats = nonNullableStats(meta);
            if (stats == null || values == null) {
                return false;
            }
            for (Object candidate : values) {
                if (compareMin(stats, candidate) == 0 && compareMax(stats, candidate) == 0) {
                    return true;
                }
            }
            return false;
        }

        private boolean notInMatchesAll(ColumnChunkMetaData meta, Set<?> values) {
            Statistics<?> stats = nonNullableStats(meta);
            if (stats == null || values == null || values.isEmpty()) {
                return false;
            }
            for (Object candidate : values) {
                if (compareMin(stats, candidate) <= 0 && compareMax(stats, candidate) >= 0) {
                    return false;
                }
            }
            return true;
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static int compareMin(Statistics stats, Object value) {
            return stats.compareMinToValue((Comparable) value);
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static int compareMax(Statistics stats, Object value) {
            return stats.compareMaxToValue((Comparable) value);
        }

        @SuppressWarnings("rawtypes")
        private Statistics nonNullableStats(ColumnChunkMetaData meta) {
            Statistics<?> stats = meta.getStatistics();
            if (stats == null || stats.isEmpty() || stats.isNumNullsSet() == false) {
                return null;
            }
            if (stats.hasNonNullValue() == false || stats.getNumNulls() > 0) {
                return null;
            }
            return stats;
        }

        private boolean hasMinMax(ColumnChunkMetaData meta) {
            Statistics<?> stats = meta.getStatistics();
            return stats != null && stats.isEmpty() == false && stats.hasNonNullValue();
        }

        private static boolean mayContainNull(ColumnChunkMetaData meta) {
            Statistics<?> stats = meta.getStatistics();
            return stats == null || stats.isNumNullsSet() == false || stats.getNumNulls() > 0;
        }

        private Dictionary dictionary(ColumnChunkMetaData meta) {
            String path = meta.getPath().toDotString();
            if (readable != null && readable.contains(path) == false) {
                return null;
            }
            if (failed.contains(path)) {
                return null;
            }
            Dictionary cached = loaded.get(path);
            if (cached != null || loaded.containsKey(path)) {
                return cached;
            }
            if (store == null) {
                return null;
            }
            try {
                ColumnDescriptor descriptor = new ColumnDescriptor(meta.getPath().toArray(), meta.getPrimitiveType(), -1, -1);
                DictionaryPage page = store.readDictionaryPage(descriptor);
                if (page == null) {
                    failed.add(path);
                    return null;
                }
                Dictionary dictionary = page.getEncoding().initDictionary(descriptor, page);
                loaded.put(path, dictionary);
                noteDecoded(path);
                return dictionary;
            } catch (IOException e) {
                logger.debug("Failed to read dictionary for [{}]", path, e);
                failed.add(path);
                return null;
            }
        }

        private static void noteDecoded(String path) {
            Map<String, Integer> decoded = decodedPagesForTests.get();
            if (decoded != null) {
                decoded.merge(path, 1, Integer::sum);
            }
        }

        private boolean contains(ColumnChunkMetaData meta, Dictionary dictionary, Object literal) {
            for (int i = 0; i <= dictionary.getMaxId(); i++) {
                if (same(meta, dictionary, i, literal)) {
                    return true;
                }
            }
            return false;
        }

        /** Every id equals {@code literal}. An empty dictionary does not. */
        private boolean singleton(ColumnChunkMetaData meta, Dictionary dictionary, Object literal) {
            if (dictionary.getMaxId() < 0) {
                return false;
            }
            for (int i = 0; i <= dictionary.getMaxId(); i++) {
                if (same(meta, dictionary, i, literal) == false) {
                    return false;
                }
            }
            return true;
        }

        private boolean intersects(ColumnChunkMetaData meta, Dictionary dictionary, Set<?> values) {
            for (int i = 0; i <= dictionary.getMaxId(); i++) {
                Object decoded = decode(meta, dictionary, i);
                // Compare before the next decode. Some decoders reuse the binary buffer.
                if (decoded != null && values.contains(decoded)) {
                    return true;
                }
            }
            return false;
        }

        /** Dictionary values are a subset of {@code values}, including the empty dictionary. */
        private boolean subset(ColumnChunkMetaData meta, Dictionary dictionary, Set<?> values) {
            int count = dictionary.getMaxId() + 1;
            if (count > values.size()) {
                return false;
            }
            for (int i = 0; i <= dictionary.getMaxId(); i++) {
                Object decoded = decode(meta, dictionary, i);
                if (decoded == null || values.contains(decoded) == false) {
                    return false;
                }
            }
            return true;
        }

        private <T extends Comparable<T>> boolean rejectsAll(
            ColumnChunkMetaData meta,
            Dictionary dictionary,
            UserDefinedPredicate<T> predicate,
            boolean inverted
        ) {
            for (int i = 0; i <= dictionary.getMaxId(); i++) {
                Object decoded = decode(meta, dictionary, i);
                if (decoded == null || nanLiteral(meta, decoded)) {
                    return false;
                }
                @SuppressWarnings("unchecked")
                boolean keep = predicate.keep((T) decoded);
                if ((keep && inverted == false) || (keep == false && inverted)) {
                    return false;
                }
            }
            return true;
        }

        private static Object decode(ColumnChunkMetaData meta, Dictionary dictionary, int id) {
            return switch (meta.getPrimitiveType().getPrimitiveTypeName()) {
                case INT32 -> dictionary.decodeToInt(id);
                case INT64 -> dictionary.decodeToLong(id);
                case FLOAT -> dictionary.decodeToFloat(id);
                case DOUBLE -> dictionary.decodeToDouble(id);
                case BOOLEAN -> dictionary.decodeToBoolean(id);
                case BINARY, FIXED_LEN_BYTE_ARRAY -> dictionary.decodeToBinary(id);
                case INT96 -> null;
            };
        }

        /** HashSet equality: {@code floatToIntBits} distinguishes {@code +0} and {@code -0}. */
        private static boolean same(ColumnChunkMetaData meta, Dictionary dictionary, int id, Object literal) {
            return switch (meta.getPrimitiveType().getPrimitiveTypeName()) {
                case INT32 -> literal instanceof Integer value && dictionary.decodeToInt(id) == value;
                case INT64 -> literal instanceof Long value && dictionary.decodeToLong(id) == value;
                case FLOAT -> literal instanceof Float value
                    && Float.floatToIntBits(dictionary.decodeToFloat(id)) == Float.floatToIntBits(value);
                case DOUBLE -> literal instanceof Double value
                    && Double.doubleToLongBits(dictionary.decodeToDouble(id)) == Double.doubleToLongBits(value);
                case BOOLEAN -> literal instanceof Boolean value && dictionary.decodeToBoolean(id) == value;
                case BINARY, FIXED_LEN_BYTE_ARRAY -> literal instanceof Binary value && value.equals(dictionary.decodeToBinary(id));
                case INT96 -> false;
            };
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
            // Set.of throws on contains(null). A null member is a might-match for the whole leaf.
            for (Object value : values) {
                if (value == null) {
                    return true;
                }
            }
            return false;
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
    }
}
