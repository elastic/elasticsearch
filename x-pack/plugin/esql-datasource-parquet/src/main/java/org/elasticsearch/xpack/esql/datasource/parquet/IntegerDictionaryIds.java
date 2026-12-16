/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.Dictionary;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetPushedExpressions.DictionaryMatchShape;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.function.LongPredicate;

/**
 * Dictionary ids of one batch of a flat, signed INT32/INT64 predicate column, aligned with the positions of the
 * {@code block} decoded with them. They let a pushed filter leaf be tested once per dictionary entry and looked up
 * by id, rather than tested on every row. A row read from a PLAIN page (the writer's dictionary fallback) has id
 * {@code -1} and is tested on its value; a null row's id is undefined.
 */
record IntegerDictionaryIds(Block block, ChunkDictionary dictionary, int[] ids, boolean hasPlainRows) {

    /** The decoded value at {@code position}, for the rows without an id. */
    long value(int position) {
        int index = block.getFirstValueIndex(position);
        return block instanceof IntBlock ib ? ib.getInt(index) : ((LongBlock) block).getLong(index);
    }

    /** A leaf's matches on a chunk's dictionary: their shape and, unless only that was asked for, one per entry. */
    record Matches(@Nullable boolean[] byEntry, DictionaryMatchShape shape) {}

    /**
     * One column chunk's dictionary, with the entry matches of each leaf tested on it and the ids buffer its batches
     * share. A {@link PageColumnReader} reads exactly one chunk and owns one of these, so the matches are keyed by
     * predicate and dictionary, and both they and the buffer stay charged to the breaker until the reader closes: at
     * most one {@code boolean} per entry and leaf, the dictionary itself being bounded by the writer's page size.
     */
    static final class ChunkDictionary implements Releasable {
        private final Dictionary dictionary;
        private final boolean longs;
        private final CircuitBreaker breaker;
        private final Map<Expression, Matches> matches = new IdentityHashMap<>();
        private int[] ids = new int[0];
        private long chargedBytes;
        /** Entries tested so far, for tests. */
        int entryTests;

        ChunkDictionary(Dictionary dictionary, boolean longs, CircuitBreaker breaker) {
            this.dictionary = dictionary;
            this.longs = longs;
            this.breaker = breaker;
        }

        Dictionary dictionary() {
            return dictionary;
        }

        /** The ids buffer for a batch of {@code rows}; a batch's ids are valid until the chunk's next batch. */
        int[] ids(int rows) {
            if (ids.length < rows) {
                charge((long) Integer.BYTES * (rows - ids.length), "parquet dictionary ids");
                ids = new int[rows];
            }
            return ids;
        }

        /**
         * The entry matches of the leaf {@code key}, testing each entry at most once per chunk. With {@code shapeOnly},
         * no per-entry table is kept and the testing stops as soon as the entries are known to be {@code MIXED}.
         * {@code null} when the leaf is not memoized yet and the dictionary has more entries than the batch has
         * {@code rows}: testing the entries would then cost more than testing the rows.
         */
        @Nullable
        Matches matches(Expression key, LongPredicate test, boolean shapeOnly, int rows) {
            Matches cached = matches.get(key);
            assert cached == null || shapeOnly || cached.byEntry() != null : "a leaf is either shape-only or not";
            int size = dictionary.getMaxId() + 1;
            if (cached != null || size > rows) {
                return cached;
            }
            boolean[] byEntry = null;
            if (shapeOnly == false) {
                charge(size, "parquet dictionary matches");
                byEntry = new boolean[size];
            }
            boolean any = false;
            boolean all = true;
            for (int id = 0; id < size && (byEntry != null || all || any == false); id++, entryTests++) {
                boolean match = test.test(longs ? dictionary.decodeToLong(id) : dictionary.decodeToInt(id));
                if (byEntry != null) {
                    byEntry[id] = match;
                }
                any |= match;
                all &= match;
            }
            Matches fresh = new Matches(
                byEntry,
                any == false ? DictionaryMatchShape.NONE : all ? DictionaryMatchShape.ALL : DictionaryMatchShape.MIXED
            );
            matches.put(key, fresh);
            return fresh;
        }

        private void charge(long bytes, String label) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, label);
            chargedBytes += bytes;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-chargedBytes);
            chargedBytes = 0;
        }
    }

    /**
     * The iterator's per-row-group dictionary memo: the keyword leaves' dictionary matches, as the map, plus the ids of
     * the batch's integer predicate blocks. Those are looked up by block identity, so a block compacted or read sparsely
     * (a new block, as a later stage of staged evaluation gets) is tested row by row.
     */
    static final class RowGroupMemo extends IdentityHashMap<Expression, boolean[]> {
        private final Map<Integer, IntegerDictionaryIds> idsByColumn = new HashMap<>();

        void putIds(int column, @Nullable IntegerDictionaryIds ids) {
            if (ids == null) {
                idsByColumn.remove(column);
            } else {
                idsByColumn.put(column, ids);
            }
        }

        @Nullable
        IntegerDictionaryIds idsOf(Block block) {
            for (IntegerDictionaryIds ids : idsByColumn.values()) {
                if (ids.block == block) {
                    return ids;
                }
            }
            return null;
        }

        /** Drops the ids, which reference their readers' buffers: called as those readers close and refund them. */
        void clearIds() {
            idsByColumn.clear();
        }

        @Override
        public void clear() {
            super.clear();
            clearIds();
        }
    }
}
