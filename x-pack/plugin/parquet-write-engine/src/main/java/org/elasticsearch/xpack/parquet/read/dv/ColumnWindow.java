/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.dv;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetColumnCursor;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetPositionalReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;

/**
 * Reads one column of a segment for a doc values iterator, through a {@link ParquetColumnCursor} of the ES|QL reader. There is one
 * way to read: the window asks the cursor for the documents it wants, as a batch, and the cursor decodes each page once. The window
 * keeps the cursor open between calls, because consecutive calls usually continue where the last one ended, and opens a new one at
 * a document of another row group or behind the cursor.
 *
 * <ul>
 *   <li>A batch of documents ({@link #readRuns}, from {@code tryRead}) is read in one call for each row group it touches, and the
 *   blocks of the reader go to the caller as they are. Dense and sparse batches are the same call.</li>
 *   <li>A filter ({@link #filterBytes}) evaluates a run of documents in one pass and returns those that match.</li>
 *   <li>A Lucene iterator that moves one document at a time ({@link #ensure}) gets the fallback: the window reads a range of
 *   documents around the target, keeps it decoded, and serves the next targets from it.</li>
 * </ul>
 *
 * <p>Not thread-safe: one window belongs to one iterator.
 */
abstract class ColumnWindow {

    private final ParquetPositionalReader reader;
    private final FileLayout layout;
    /** The name of the field, which keys the shared pages: two fields of one column can have other conversions. */
    private final String field;
    private final String column;
    private final long firstRow;
    private final int maxDoc;
    private final int windowSize;
    @Nullable
    private final ParquetDocValuesProducer owner;
    @Nullable
    private final DecodedPageCache cache;
    /** Builds the blocks of the per-document fallback, which the window copies and releases at once. */
    private final BlockFactory blockFactory;

    /** The decoded range that holds the document that the iterator is on, or {@code null} before the first load. */
    private DecodedPageCache.ColumnPage current;
    /** The rows of a batch, relative to their row group. */
    private int[] rows = new int[0];

    /** The open cursor, guarded by this window: the {@link ScanRegistry} may close it from another thread. */
    private ParquetColumnCursor cursor;
    /** The thread that opened the cursor, to recognize the cursors that a thread leaves behind when it moves to a new iterator. */
    private volatile Thread scanThread;
    /** The last use of the open cursor, as {@link System#nanoTime()}. */
    private volatile long lastTouchNanos;

    ColumnWindow(
        ParquetPositionalReader reader,
        FileLayout layout,
        String field,
        String column,
        long firstRow,
        int maxDoc,
        int windowSize,
        @Nullable ParquetDocValuesProducer owner,
        @Nullable DecodedPageCache cache,
        BlockFactory blockFactory
    ) {
        this.reader = reader;
        this.layout = layout;
        this.field = field;
        this.column = column;
        this.firstRow = firstRow;
        this.maxDoc = maxDoc;
        this.windowSize = windowSize;
        this.owner = owner;
        this.cache = cache;
        this.blockFactory = blockFactory;
    }

    boolean ownedBy(ParquetDocValuesProducer producer) {
        return owner == producer;
    }

    /** Whether the window reads the same column of the same segment as the other one. */
    boolean readsSameColumnAs(ColumnWindow other) {
        return owner == other.owner && column.equals(other.column);
    }

    /**
     * Whether the thread opened the window's open cursor. It takes no lock, because the caller is another window's read that holds
     * that window's lock, and a read holds its lock for the whole read: two windows that checked each other under their locks would
     * wait for each other.
     */
    boolean scanOpenedBy(Thread thread) {
        return scanThread == thread;
    }

    /** Records the last use of the open cursor. It takes no lock. */
    void touchedAt(long nanos) {
        lastTouchNanos = nanos;
    }

    long lastTouchNanos() {
        return lastTouchNanos;
    }

    final int maxDoc() {
        return maxDoc;
    }

    /** The factory of the blocks that the window reads for itself, for a caller that has no factory of its own. */
    final BlockFactory blockFactory() {
        return blockFactory;
    }

    /** The decoded range that holds the document that the iterator is on; it is valid after {@link #ensure}. */
    protected final DecodedPageCache.ColumnPage page() {
        return current;
    }

    /** Whether the document, which must be in the loaded range, has a value. */
    final boolean has(int doc) {
        return current.has(doc);
    }

    /** The first document of the row group that holds the document, or of the segment if the segment starts inside the group. */
    final int groupStartDoc(int doc) {
        return (int) Math.max(0, layout.firstRowOf(layout.groupOf(firstRow + doc)) - firstRow);
    }

    /** The document after the last document of the row group that holds the document, or {@link #maxDoc()}. */
    final int groupEndDoc(int doc) {
        return (int) Math.min(maxDoc, layout.endRowOf(layout.groupOf(firstRow + doc)) - firstRow);
    }

    /**
     * Reads the documents {@code docs[offset .. offset + count)}, which are in order, as one block for each run of documents in one
     * row group, in the order of the documents. The caller owns the blocks, which the factory built.
     */
    final List<Block> readRuns(BlockLoader.Docs docs, int offset, int count, BlockFactory factory) throws IOException {
        List<Block> blocks = new ArrayList<>(1);
        boolean success = false;
        try {
            int i = 0;
            while (i < count) {
                int doc = docs.get(offset + i);
                int group = layout.groupOf(firstRow + doc);
                long groupFirstRow = layout.firstRowOf(group);
                int end = groupEndDoc(doc);
                if (rows.length < count - i) {
                    rows = new int[Math.max(count - i, rows.length * 2)];
                }
                int run = 0;
                int previous = -1;
                while (i < count) {
                    doc = docs.get(offset + i);
                    if (doc >= end || doc <= previous) {
                        break;
                    }
                    rows[run++] = (int) (firstRow + doc - groupFirstRow);
                    previous = doc;
                    i++;
                }
                blocks.add(read(group, rows, run, factory));
            }
            success = true;
            return blocks;
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * Evaluates a predicate over the strings of the documents {@code [from, to)}, which lie in one row group, in one pass, and writes
     * the documents that match, relative to {@code from}, to {@code matches}. A document without a value does not match.
     *
     * @return the number of documents that match
     */
    final int filterBytes(int from, int to, Predicate<BytesRef> predicate, int[] matches) throws IOException {
        int group = layout.groupOf(firstRow + from);
        int row = (int) (firstRow + from - layout.firstRowOf(group));
        synchronized (this) {
            ParquetColumnCursor open = cursorAt(group, row);
            int found = open.filter(row, to - from, predicate, matches, blockFactory);
            closeIfDone(open);
            return found;
        }
    }

    private Block read(int group, int[] groupRows, int count, BlockFactory factory) throws IOException {
        synchronized (this) {
            ParquetColumnCursor open = cursorAt(group, groupRows[0]);
            Block block = open.read(groupRows, 0, count, factory);
            closeIfDone(open);
            return block;
        }
    }

    /** Loads the range of documents that holds the document, unless it is loaded: the per-document fallback. */
    final void ensure(int doc) throws IOException {
        if (current != null && current.contains(doc)) {
            return;
        }
        if (cache != null) {
            DecodedPageCache.ColumnPage shared = cache.find(field, doc);
            if (shared != null) {
                // another iterator of the segment decoded this range
                current = shared;
                return;
            }
        }
        // a failed load leaves the window without a range instead of half filled
        current = null;
        int group = layout.groupOf(firstRow + doc);
        long groupFirstRow = layout.firstRowOf(group);
        int aligned = doc - doc % windowSize;
        // The range is aligned to the window size, so that the iterators of one column decode the same ranges and find each other's
        // in the cache. It starts later when an open cursor is already past the aligned start, to continue without opening a new one.
        int start = Math.max(groupStartDoc(doc), aligned);
        int end = Math.min(groupEndDoc(doc), aligned + windowSize);
        synchronized (this) {
            if (cursor != null && cursor.rowGroup() == group) {
                int cursorDoc = (int) (groupFirstRow + cursor.position() - firstRow);
                if (cursorDoc > start && cursorDoc <= doc) {
                    start = cursorDoc;
                }
            }
            int row = (int) (firstRow + start - groupFirstRow);
            ParquetColumnCursor open = cursorAt(group, row);
            try (Block block = open.readRange(row, end - start, blockFactory)) {
                current = load(block, end - start, start);
            }
            closeIfDone(open);
        }
        if (cache != null) {
            cache.put(field, current);
        }
    }

    /** The open cursor if it is in the row group and not past the row, else a new cursor at the row. */
    private ParquetColumnCursor cursorAt(int group, int row) throws IOException {
        assert Thread.holdsLock(this);
        if (cursor != null && cursor.rowGroup() == group && cursor.position() <= row) {
            ScanRegistry.INSTANCE.touch(this);
            return cursor;
        }
        closeScan();
        // free the budget that abandoned cursors hold before asking for more
        ScanRegistry.INSTANCE.beforeOpen(this);
        scanThread = Thread.currentThread();
        cursor = reader.openCursor(column, group, row);
        if (owner != null) {
            owner.scanOpened();
        }
        ScanRegistry.INSTANCE.opened(this);
        return cursor;
    }

    /** Closes the cursor once it has read its last row: an iterator that reached the end of a row group may never be called again. */
    private void closeIfDone(ParquetColumnCursor open) {
        if (open.position() >= open.groupRows()) {
            closeScan();
        }
    }

    /** Releases the open cursor, if any. */
    final synchronized void closeScan() {
        if (cursor != null) {
            try {
                cursor.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                cursor = null;
                scanThread = null;
                ScanRegistry.INSTANCE.remove(this);
            }
        }
    }

    private DecodedPageCache.ColumnPage load(Block block, int count, int startDoc) {
        boolean[] present = null;
        if (block.areAllValuesNull()) {
            present = new boolean[count];
        } else if (block.mayHaveNulls()) {
            present = new boolean[count];
            boolean all = true;
            for (int i = 0; i < count; i++) {
                present[i] = block.isNull(i) == false;
                all &= present[i];
            }
            if (all) {
                present = null;
            }
        }
        return decode(block, count, startDoc, present);
    }

    /**
     * Copies the {@code count} positions of the block into a range that starts at the document {@code startDoc}; {@code present} is
     * {@code null} when every position has a value.
     */
    protected abstract DecodedPageCache.ColumnPage decode(Block block, int count, int startDoc, @Nullable boolean[] present);

    /** The first document at or after {@code from} that has a value, or {@link DocIdSetIterator#NO_MORE_DOCS}. */
    final int nextPresent(int from) throws IOException {
        int doc = from;
        while (doc < maxDoc) {
            ensure(doc);
            int found = current.nextPresent(doc);
            if (found != DocIdSetIterator.NO_MORE_DOCS) {
                return found;
            }
            doc = current.end();
        }
        return DocIdSetIterator.NO_MORE_DOCS;
    }

    /** The first file row of every row group, which maps a file row to the row group that holds it. */
    static final class FileLayout {

        private final long[] firstRows;
        private final long rowCount;

        FileLayout(ParquetMetadata footer) {
            firstRows = new long[footer.getBlocks().size()];
            long rows = 0;
            int i = 0;
            for (BlockMetaData block : footer.getBlocks()) {
                firstRows[i++] = rows;
                rows += block.getRowCount();
            }
            rowCount = rows;
        }

        long rowCount() {
            return rowCount;
        }

        /** The index of the row group that holds the file row; the row must be in the file. */
        int groupOf(long row) {
            int index = Arrays.binarySearch(firstRows, row);
            // a miss returns -(insertion point) - 1, and the row group is the one before the insertion point; row groups with no rows
            // share their first row with the next group, which the search can return for either of them, so move to the last such group
            int group = index >= 0 ? index : -index - 2;
            while (group + 1 < firstRows.length && firstRows[group + 1] == firstRows[group]) {
                group++;
            }
            return group;
        }

        /** The file row after the last row of the group. */
        long endRowOf(int group) {
            return group + 1 < firstRows.length ? firstRows[group + 1] : rowCount;
        }

        long firstRowOf(int group) {
            return firstRows[group];
        }
    }
}
