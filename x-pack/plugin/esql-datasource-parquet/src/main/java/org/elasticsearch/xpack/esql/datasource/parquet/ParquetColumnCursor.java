/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;

import java.io.Closeable;
import java.io.IOException;
import java.util.function.Predicate;

/**
 * Reads one column of one row group, moving forward only. This is the batch read contract for readers outside ES|QL (for example
 * a Lucene doc values format). The caller asks for the rows it wants, in ascending order and in one call. The cursor decodes each
 * Parquet page that holds one of them once and skips the pages in between without decompressing them. A dense read and a sparse
 * read (late materialization, fetch) are the same call. The only thing that changes is how many rows are asked for.
 *
 * <ul>
 *   <li>{@link #read} returns the values of the asked rows as one block.</li>
 *   <li>{@link #filter} evaluates a predicate over a run of rows in one pass and returns the rows that match. The caller then
 *   {@link #read}s the other columns at those rows, through their own cursors.</li>
 * </ul>
 *
 * <p>The window of a read is the row group: page boundaries differ from column to column, so the row group is the unit that all
 * columns of a row share. A caller that has rows in several row groups opens a cursor for each, and a caller that has to step
 * back opens a new one at the row it wants: the pages before that row are skipped without being decompressed.
 *
 * <p>Not thread-safe. The cursor holds the prefetched column chunk of its row group until it is closed or has read the last row.
 */
public final class ParquetColumnCursor implements Closeable {

    private final OptimizedParquetColumnIterator scan;
    private final int rowGroup;
    private final int groupRows;
    /** The row of the group that the next read starts at. */
    private int position;
    private boolean loaded;
    private int[] offsets = new int[0];

    ParquetColumnCursor(OptimizedParquetColumnIterator scan, int rowGroup, int groupRows, int startRow) {
        this.scan = scan;
        this.rowGroup = rowGroup;
        this.groupRows = groupRows;
        this.position = startRow;
    }

    /** The index of the row group in the footer. */
    public int rowGroup() {
        return rowGroup;
    }

    /** The number of rows of the row group. */
    public int groupRows() {
        return groupRows;
    }

    /** The row of the group that the next read may start at; a read of an earlier row needs a new cursor. */
    public int position() {
        return position;
    }

    /**
     * Reads the values of the rows {@code rows[offset .. offset + count)} of the group, which are ascending, without repeats, and
     * at or after {@link #position()}. Position {@code i} of the block holds the value of {@code rows[offset + i]}. Afterwards the
     * cursor is after the last of them. The caller owns the block.
     */
    public Block read(int[] rows, int offset, int count, BlockFactory factory) throws IOException {
        if (count == 0) {
            return factory.newConstantNullBlock(0);
        }
        int first = rows[offset];
        int last = rows[offset + count - 1];
        if (first < position || last >= groupRows) {
            throw new IllegalArgumentException(
                "rows [" + first + ", " + last + "] are outside [" + position + ", " + groupRows + ") of row group [" + rowGroup + "]"
            );
        }
        ensureLoaded();
        if (offsets.length < count) {
            offsets = new int[Math.max(count, offsets.length * 2)];
        }
        for (int i = 0; i < count; i++) {
            offsets[i] = rows[offset + i] - position;
        }
        int sourceRows = last + 1 - position;
        Block block = scan.readRowsOfCurrentGroup(sourceRows, offsets, count, factory);
        position += sourceRows;
        return block;
    }

    /** Reads the {@code count} consecutive rows from {@code from}, see {@link #read}. */
    public Block readRange(int from, int count, BlockFactory factory) throws IOException {
        if (count == 0) {
            return factory.newConstantNullBlock(0);
        }
        if (from < position || from + count > groupRows) {
            throw new IllegalArgumentException(
                "rows ["
                    + from
                    + ", "
                    + (from + count)
                    + ") are outside ["
                    + position
                    + ", "
                    + groupRows
                    + ") of row group ["
                    + rowGroup
                    + "]"
            );
        }
        ensureLoaded();
        if (from > position) {
            scan.skipRowsOfCurrentGroup(from - position);
            position = from;
        }
        if (offsets.length < count) {
            offsets = new int[Math.max(count, offsets.length * 2)];
        }
        for (int i = 0; i < count; i++) {
            offsets[i] = i;
        }
        Block block = scan.readRowsOfCurrentGroup(count, offsets, count, factory);
        position += count;
        return block;
    }

    /**
     * Evaluates a predicate over the string values of the {@code count} rows from {@code from} in one pass, and writes the rows that
     * match, relative to {@code from} and ascending, to {@code matches}. A row without a value does not match. On a dictionary page
     * the predicate is evaluated once for each entry the page uses, not once for each row. Afterwards the cursor is after the rows.
     *
     * @return the number of rows that match
     */
    public int filter(int from, int count, Predicate<BytesRef> predicate, int[] matches, BlockFactory factory) throws IOException {
        try (Block block = readRange(from, count, factory)) {
            if (block.areAllValuesNull()) {
                return 0;
            }
            if (block instanceof BytesRefBlock == false) {
                throw new IllegalStateException("cannot filter strings on a [" + block.getClass().getSimpleName() + "]");
            }
            BytesRefBlock strings = (BytesRefBlock) block;
            OrdinalBytesRefBlock ordinals = strings.asOrdinals();
            if (ordinals != null) {
                return filterOrdinals(ordinals, count, predicate, matches);
            }
            BytesRefVector vector = strings.asVector();
            BytesRef scratch = new BytesRef();
            if (vector != null && vector.isConstant()) {
                if (predicate.test(vector.getBytesRef(0, scratch)) == false) {
                    return 0;
                }
                for (int i = 0; i < count; i++) {
                    matches[i] = i;
                }
                return count;
            }
            int found = 0;
            for (int i = 0; i < count; i++) {
                if (strings.isNull(i) == false && predicate.test(strings.getBytesRef(singleValueIndex(strings, i), scratch))) {
                    matches[found++] = i;
                }
            }
            return found;
        }
    }

    private static int filterOrdinals(OrdinalBytesRefBlock block, int count, Predicate<BytesRef> predicate, int[] matches) {
        BytesRefVector dictionary = block.getDictionaryVector();
        IntBlock ordinals = block.getOrdinalsBlock();
        // 0 = not evaluated yet, 1 = matches, 2 = does not
        byte[] verdicts = new byte[dictionary.getPositionCount()];
        BytesRef scratch = new BytesRef();
        int found = 0;
        for (int i = 0; i < count; i++) {
            if (ordinals.isNull(i)) {
                continue;
            }
            int entry = ordinals.getInt(singleValueIndex(ordinals, i));
            byte verdict = verdicts[entry];
            if (verdict == 0) {
                verdict = predicate.test(dictionary.getBytesRef(entry, scratch)) ? (byte) 1 : (byte) 2;
                verdicts[entry] = verdict;
            }
            if (verdict == 1) {
                matches[found++] = i;
            }
        }
        return found;
    }

    private static int singleValueIndex(Block block, int position) {
        if (block.getValueCount(position) != 1) {
            throw new IllegalStateException("multi-valued Parquet columns are not supported by the cursor");
        }
        return block.getFirstValueIndex(position);
    }

    private void ensureLoaded() {
        if (loaded == false) {
            if (scan.hasNext() == false) {
                throw new IllegalStateException("row group [" + rowGroup + "] has no rows from [" + position + "]");
            }
            loaded = true;
        }
    }

    @Override
    public void close() throws IOException {
        scan.close();
    }
}
