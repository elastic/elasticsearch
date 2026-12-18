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
import org.elasticsearch.core.Releasable;

import java.util.Set;

/**
 * How the rows that {@link OptimizedParquetColumnIterator} decodes become the rows of its pages: {@link #AS_READ as they are},
 * or one per element of a list, which is {@link RowExpansion}.
 */
interface RowEmitter {

    /** One row for each row read. */
    RowEmitter AS_READ = new RowEmitter() {
        @Override
        public Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow) {
            return Rows.AS_READ;
        }

        @Override
        public boolean namesFileRows() {
            return false;
        }

        @Override
        public Set<String> leafPaths() {
            return Set.of();
        }
    };

    /**
     * @param ordinal  the place of {@code rowGroup} among the row groups that the iterator reads
     * @param firstRow the place of its first row in the file, when this {@link #namesFileRows}
     */
    Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow);

    /** Whether {@link #startRowGroup} needs where the row group starts in the file. */
    boolean namesFileRows();

    /** The dotted paths of the columns it reads itself, besides the ones the iterator decodes. */
    Set<String> leafPaths();

    /**
     * The rows of one row group. For each batch: {@link #nextBatch}, and then either {@link #restOfLastRow}, when the batch
     * {@link #continuesLastRow}, or the rows are read and given to {@link #emit}. Closing it lets go of the row group.
     */
    interface Rows extends Releasable {

        /** One row for each row read, and the rows of no row group. */
        Rows AS_READ = new Rows() {
            @Override
            public boolean owesRows() {
                return false;
            }

            @Override
            public int nextBatch(int maxRows, long rowsLeft) {
                return (int) Math.min(maxRows, rowsLeft);
            }

            @Override
            public boolean continuesLastRow() {
                return false;
            }

            @Override
            public Page restOfLastRow() {
                throw new IllegalStateException("a row is emitted whole");
            }

            @Override
            public Page emit(Block[] blocks, int rows) {
                return new Page(rows, blocks);
            }

            @Override
            public void close() {}
        };

        /** Whether there are rows to emit even when every row of the row group has been read. */
        boolean owesRows();

        /**
         * Starts a batch that emits at most {@code maxRows} rows.
         *
         * @param rowsLeft how many rows of the row group have not been read
         * @return how many of them to read for it
         */
        int nextBatch(int maxRows, long rowsLeft);

        /** Whether the batch is only more of the last row of the one before, so that no row is read for it. */
        boolean continuesLastRow();

        /** The batch, when it {@link #continuesLastRow}. */
        Page restOfLastRow();

        /**
         * The batch, from the {@code rows} that were read for it. Puts the blocks of the page into {@code blocks}, which the
         * caller closes when this fails.
         */
        Page emit(Block[] blocks, int rows);
    }
}
