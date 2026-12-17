/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.PageReadStore;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

/**
 * How the rows that {@link OptimizedParquetColumnIterator} decodes become the rows of its pages: {@link #AS_READ as they are},
 * or one per element of a list, which is {@link RowExpansion}.
 * <p>
 * For each batch of a row group: {@link #nextBatch}, then {@link #restOfLastRow}, and only if that gives no page, the rows are
 * read and given to {@link #emit}. Closing it lets go of the current row group, and another can be started then.
 */
interface RowEmitter extends Releasable {

    /** One row for each row read. */
    RowEmitter AS_READ = new RowEmitter() {
        @Override
        public void startRowGroup(PageReadStore rowGroup, int ordinal, boolean allPages) {}

        @Override
        public boolean owesRows() {
            return false;
        }

        @Override
        public int nextBatch(int maxRows, long rowsLeft) {
            return (int) Math.min(maxRows, rowsLeft);
        }

        @Override
        public Emitted restOfLastRow() {
            return null;
        }

        @Override
        public Emitted emit(Block[] blocks, ReadRows rows) {
            return new Emitted(
                new Page(rows.keptCount(), blocks),
                rows.read(),
                rows.droppedForErrors() ? rows.read() - rows.keptCount() : 0
            );
        }

        @Override
        public boolean needsEveryPage() {
            return false;
        }

        @Override
        public boolean needsKeptRows() {
            return false;
        }

        @Override
        public void close() {}
    };

    /**
     * @param ordinal  the place of {@code rowGroup} among the row groups that the iterator reads
     * @param allPages whether {@code rowGroup} has every page, and not only the first ones that a limit needs
     */
    void startRowGroup(PageReadStore rowGroup, int ordinal, boolean allPages);

    /** Whether there are rows to emit even when every row of the row group has been read. */
    boolean owesRows();

    /**
     * Starts a batch that emits at most {@code maxRows} rows.
     *
     * @param rowsLeft how many rows of the row group have not been read
     * @return how many of them to read for it
     */
    int nextBatch(int maxRows, long rowsLeft);

    /** The batch, when it is only more of the last row of the one before. Otherwise {@code null}, and its rows are to be read. */
    @Nullable
    Emitted restOfLastRow();

    /**
     * The batch, from the rows that were read for it. Puts the blocks of the page into {@code blocks}, which the caller closes
     * when this fails.
     */
    Emitted emit(Block[] blocks, ReadRows rows);

    /**
     * The rows read for a batch, of which {@code blocks} hold the kept ones.
     *
     * @param read             how many rows were read
     * @param kept             positions of the kept rows among those, ascending; may be {@code null} when all or none were kept,
     *                         or when the emitter does not need them
     * @param droppedForErrors whether the rows that were not kept held a value that could not be converted. Otherwise a filter
     *                         rejected them, which is no error.
     */
    record ReadRows(int read, @Nullable int[] kept, int keptCount, boolean droppedForErrors) {}

    /**
     * A batch as it is emitted.
     *
     * @param rows   what the batch counts as in the error budget of the read
     * @param errors how many of those were dropped for an error
     */
    record Emitted(Page page, int rows, int errors) {}

    /** Whether pages cannot be skipped by the rows that are wanted, so that a row group is read whole or not at all. */
    boolean needsEveryPage();

    /** Whether {@link #emit} looks at {@link ReadRows#kept}; when it does not, the positions need not be listed for it. */
    boolean needsKeptRows();
}
