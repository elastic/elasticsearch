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
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.util.Set;

/**
 * How the rows that {@link OptimizedParquetColumnIterator} decodes become the rows of its pages: {@link #AS_READ as they are},
 * or one per element of a list, which is {@link RowExpansion}.
 */
interface RowEmitter {

    /** One row for each row read. */
    RowEmitter AS_READ = new RowEmitter() {
        @Override
        public Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow, boolean allPages) {
            return Rows.AS_READ;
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
     * @param allPages whether {@code rowGroup} has every page, and not only the first ones that a limit needs
     */
    Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow, boolean allPages);

    /** Whether {@link #startRowGroup} needs where the row group starts in the file. */
    boolean namesFileRows();

    /** The dotted paths of the columns it reads itself, besides the ones the iterator decodes. */
    Set<String> leafPaths();

    /** Whether pages cannot be skipped by the rows that are wanted, so that a row group is read whole or not at all. */
    boolean needsEveryPage();

    /** Whether {@link Rows#emit} looks at {@link ReadRows#kept}; when it does not, the positions need not be listed for it. */
    boolean needsKeptRows();

    /**
     * The rows read for a batch, of which {@code blocks} hold the kept ones.
     *
     * @param read   how many rows were read
     * @param kept   positions of the kept rows among those, ascending; may be {@code null} when all or none were kept, or when
     *               the emitter does not need them
     * @param failed how many of the rows that were not kept held a value that could not be converted. A filter rejected the
     *               others, which is no error.
     */
    record ReadRows(int read, @Nullable int[] kept, int keptCount, int failed) {}

    /**
     * A batch as it is emitted.
     *
     * @param rows              what the batch counts as in the error budget of the read
     * @param errors            how many of those were dropped for an error
     * @param boundarySourceRow source position within the read batch of the row producing the {@code outputLimit}-th
     *                          emitted row, or {@code -1} when the batch did not reach {@code outputLimit}
     */
    record Emitted(Page page, int rows, int errors, int boundarySourceRow) {
        Emitted(Page page, int rows, int errors) {
            this(page, rows, errors, -1);
        }
    }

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
            public Emitted restOfLastRow() {
                throw new IllegalStateException("a row is emitted whole");
            }

            @Override
            public Emitted emit(Block[] blocks, ReadRows rows) {
                return emit(blocks, rows, FormatReader.NO_LIMIT);
            }

            @Override
            public Emitted emit(Block[] blocks, ReadRows rows, int outputLimit) {
                int boundary = -1;
                if (outputLimit != FormatReader.NO_LIMIT && rows.keptCount() >= outputLimit) {
                    boundary = rows.kept() == null ? outputLimit - 1 : rows.kept()[outputLimit - 1];
                }
                return new Emitted(new Page(rows.keptCount(), blocks), rows.read(), rows.failed(), boundary);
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
        Emitted restOfLastRow();

        /**
         * The batch, from the rows that were read for it. Puts the blocks of the page into {@code blocks}, which the caller
         * closes when this fails.
         */
        Emitted emit(Block[] blocks, ReadRows rows);

        /**
         * Same as {@link #emit(Block[], ReadRows)}, also recording {@link Emitted#boundarySourceRow()} for
         * {@code outputLimit} when the batch reaches it.
         */
        default Emitted emit(Block[] blocks, ReadRows rows, int outputLimit) {
            return emit(blocks, rows);
        }
    }
}
