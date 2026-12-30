/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.elasticsearch.common.Strings;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Drops a row group when a positive string predicate matches no dictionary entry.
 *
 * <p>{@link Contains}, {@link EndsWith} and {@link WildcardLike} have no {@code FilterPredicate},
 * so {@link DictionaryPruning} never sees them. {@link StartsWith} does become a prefix range, but
 * parquet-mr's dictionary filter drops an {@code AND} when either bound alone misses, so a prefix
 * that falls between entries is kept. This probe runs the same per-entry matcher the late-mat
 * evaluator uses and drops the group only when the chunk is fully dictionary-encoded: a PLAIN
 * fallback page can hold a match the dictionary does not.
 */
final class StringDictionaryPruning {

    private static final Logger logger = LogManager.getLogger(StringDictionaryPruning.class);

    private StringDictionaryPruning() {}

    /**
     * Columns whose dictionary pages can still eliminate {@code block}. Empty when nothing should
     * be read. Does not read a dictionary.
     */
    static Set<String> columns(ParquetPushedExpressions pushed, MessageType schema, BlockMetaData block) {
        Result result = new Walk(pushed, schema, block, null, null).andAll();
        return result.kind == Kind.PROBE ? result.columns : Set.of();
    }

    /**
     * {@code true} when no row in {@code block} can match. Reads only columns {@link #columns}
     * would return, and only when {@code preWarmed} covers that dictionary page. A {@code null}
     * map allows the read (tests). A missing or unreadable page does not drop the group.
     */
    static boolean canDrop(
        ParquetPushedExpressions pushed,
        MessageType schema,
        BlockMetaData block,
        DictionaryPageReadStore store,
        @Nullable NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed
    ) {
        return new Walk(pushed, schema, block, store, preWarmed).andAll().kind == Kind.DROP;
    }

    private enum Kind {
        MIGHT,
        DROP,
        PROBE
    }

    private record Result(Kind kind, Set<String> columns) {
        static final Result MIGHT = new Result(Kind.MIGHT, Set.of());
        static final Result DROP = new Result(Kind.DROP, Set.of());

        static Result probe(String column) {
            return new Result(Kind.PROBE, Set.of(column));
        }
    }

    private static final class Walk {

        private final ParquetPushedExpressions pushed;
        private final MessageType schema;
        private final BlockMetaData block;
        private final Map<ColumnPath, ColumnChunkMetaData> columns;
        private final DictionaryPageReadStore store;
        private final NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed;
        private final boolean read;

        Walk(
            ParquetPushedExpressions pushed,
            MessageType schema,
            BlockMetaData block,
            @Nullable DictionaryPageReadStore store,
            @Nullable NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed
        ) {
            this.pushed = pushed;
            this.schema = schema;
            this.block = block;
            this.store = store;
            this.preWarmed = preWarmed;
            this.read = store != null;
            this.columns = new HashMap<>();
            for (ColumnChunkMetaData column : block.getColumns()) {
                columns.put(column.getPath(), column);
            }
        }

        Result andAll() {
            Result folded = null;
            for (Expression expr : pushed.expressions()) {
                Result next = walk(expr);
                if (next.kind == Kind.DROP) {
                    return Result.DROP;
                }
                folded = folded == null ? next : and(folded, next);
                if (folded.kind == Kind.DROP) {
                    return Result.DROP;
                }
            }
            return folded == null ? Result.MIGHT : folded;
        }

        private Result walk(Expression expr) {
            if (expr instanceof And and) {
                return walkAnd(and.left(), and.right());
            }
            if (expr instanceof Or or) {
                return walkOr(or.left(), or.right());
            }
            // A miss is a hit for NOT. Do not invert.
            if (expr instanceof Not) {
                return Result.MIGHT;
            }
            return leaf(expr);
        }

        private Result walkAnd(Expression left, Expression right) {
            Result l = walk(left);
            if (l.kind == Kind.DROP) {
                return Result.DROP;
            }
            Result r = walk(right);
            if (r.kind == Kind.DROP) {
                return Result.DROP;
            }
            return and(l, r);
        }

        private Result walkOr(Expression left, Expression right) {
            // A side that might match blocks the OR. Decide that before reading, so a contains
            // arm is not decoded when the other arm cannot be proved false.
            if (read && (mightWithoutRead(left) || mightWithoutRead(right))) {
                return Result.MIGHT;
            }
            Result l = walk(left);
            if (l.kind == Kind.MIGHT) {
                return Result.MIGHT;
            }
            Result r = walk(right);
            if (r.kind == Kind.MIGHT) {
                return Result.MIGHT;
            }
            if (l.kind == Kind.DROP && r.kind == Kind.DROP) {
                return Result.DROP;
            }
            return new Result(Kind.PROBE, union(l.columns, r.columns));
        }

        private boolean mightWithoutRead(Expression expr) {
            return new Walk(pushed, schema, block, null, null).walk(expr).kind == Kind.MIGHT;
        }

        private static Result and(Result left, Result right) {
            if (left.kind == Kind.DROP || right.kind == Kind.DROP) {
                return Result.DROP;
            }
            if (left.kind == Kind.MIGHT && right.kind == Kind.MIGHT) {
                return Result.MIGHT;
            }
            return new Result(Kind.PROBE, union(left.columns, right.columns));
        }

        private Result leaf(Expression expr) {
            ParquetPushedExpressions.DictionaryProbe probe = pushed.dictionaryProbe(expr);
            if (probe == null) {
                return Result.MIGHT;
            }
            String[] path = ParquetPushedExpressions.resolveColumnPath(schema, probe.column());
            if (path == null || ParquetPushedExpressions.binaryStatsHoldKeyword(schema, probe.column()) == false) {
                return Result.MIGHT;
            }
            ColumnChunkMetaData meta = columns.get(ColumnPath.get(path));
            if (meta == null || ParquetFormatReader.dictionaryFilterReadsDictionary(meta) == false) {
                return Result.MIGHT;
            }
            String dot = meta.getPath().toDotString();
            if (read == false) {
                return Result.probe(dot);
            }
            if (preWarmed != null && ParquetFormatReader.dictionaryFilterLevelApplies(block, Set.of(dot), preWarmed) == false) {
                return Result.MIGHT;
            }
            return scan(meta, probe.matcher()) == Scan.NONE ? Result.DROP : Result.MIGHT;
        }

        /**
         * Stops at the first matching entry. A hit cannot drop the group, and the common case is
         * a needle that matches most of the dictionary.
         */
        private Scan scan(ColumnChunkMetaData meta, Predicate<BytesRef> matcher) {
            try {
                ColumnDescriptor descriptor = new ColumnDescriptor(meta.getPath().toArray(), meta.getPrimitiveType(), 0, 0);
                DictionaryPage page = store.readDictionaryPage(descriptor);
                if (page == null) {
                    return Scan.UNKNOWN;
                }
                Dictionary dictionary = page.getEncoding().initDictionary(descriptor, page);
                BytesRef scratch = new BytesRef();
                int maxId = dictionary.getMaxId();
                for (int i = 0; i <= maxId; i++) {
                    Binary binary = dictionary.decodeToBinary(i);
                    scratch.bytes = binary.getBytes();
                    scratch.offset = 0;
                    scratch.length = scratch.bytes.length;
                    if (matcher.test(Utf8Sanitizer.sanitize(scratch))) {
                        return Scan.MATCH;
                    }
                }
                return Scan.NONE;
            } catch (IOException | RuntimeException e) {
                logger.debug(() -> Strings.format("string dictionary probe failed for [%s]", meta.getPath().toDotString()), e);
                return Scan.UNKNOWN;
            }
        }
    }

    private enum Scan {
        MATCH,
        NONE,
        UNKNOWN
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
