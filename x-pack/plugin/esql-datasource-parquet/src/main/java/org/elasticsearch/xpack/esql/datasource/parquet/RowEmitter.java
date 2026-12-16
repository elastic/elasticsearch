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
        public void startRowGroup(PageReadStore rowGroup, int ordinal) {}

        @Override
        public boolean owesRows() {
            return false;
        }

        @Override
        public int nextBatch(int maxRows, long rowsLeft) {
            return (int) Math.min(maxRows, rowsLeft);
        }

        @Override
        public Page restOfLastRow() {
            return null;
        }

        @Override
        public Page emit(Block[] blocks, int rows) {
            return new Page(rows, blocks);
        }

        @Override
        public void close() {}
    };

    /** @param ordinal the place of {@code rowGroup} among the row groups that the iterator reads */
    void startRowGroup(PageReadStore rowGroup, int ordinal);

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
    Page restOfLastRow();

    /**
     * The batch, from the {@code rows} that were read for it. Puts the blocks of the page into {@code blocks}, which the caller
     * closes when this fails.
     */
    Page emit(Block[] blocks, int rows);
}
