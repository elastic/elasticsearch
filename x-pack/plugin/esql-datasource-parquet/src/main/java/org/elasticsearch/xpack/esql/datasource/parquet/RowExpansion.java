/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.PageReadStore;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Turns the rows of a read into one row per element of a list. {@link ListExpander} reads the children, one row group at a
 * time; this puts them into their columns and repeats the others, also for a row that is spread over several batches.
 */
final class RowExpansion implements RowEmitter {

    private final ExpansionPlan plan;
    /** For each column, its position among the fields of the plan, or {@code -1} for a column outside the list. */
    private final int[] childOfColumn;
    private final String fileLocation;
    private final BlockFactory blockFactory;
    private final boolean dropsFailed;
    @Nullable
    private final SkipWarnings coercionWarnings;
    @Nullable
    private final Consumer<String> warningSink;

    /** @param dropsFailed whether an element with a value that cannot be converted gives no row, rather than a null value */
    RowExpansion(
        ExpansionPlan plan,
        List<DatasetField> columns,
        String fileLocation,
        BlockFactory blockFactory,
        boolean dropsFailed,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> warningSink
    ) {
        this.plan = plan;
        this.fileLocation = fileLocation;
        this.blockFactory = blockFactory;
        this.dropsFailed = dropsFailed;
        this.coercionWarnings = coercionWarnings;
        this.warningSink = warningSink;
        Map<String, Integer> children = new HashMap<>();
        for (ExpansionPlan.Field field : plan.fields()) {
            children.put(field.name(), children.size());
        }
        this.childOfColumn = columns.stream().mapToInt(column -> children.getOrDefault(column.name(), -1)).toArray();
    }

    /** The first row names a row in a failure. */
    @Override
    public boolean namesFileRows() {
        return true;
    }

    @Override
    public Set<String> leafPaths() {
        return plan.leafPaths();
    }

    /** The positions of a child are list entries, which row ranges do not select. */
    @Override
    public boolean needsEveryPage() {
        return true;
    }

    /** To drop the elements of the rows that a bad value dropped. */
    @Override
    public boolean needsKeptRows() {
        return true;
    }

    @Override
    public Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow, boolean allPages) {
        ListExpander expander;
        try {
            expander = new ListExpander(
                plan,
                rowGroup::getPageReader,
                allPages,
                rowGroup.getRowCount(),
                firstRow,
                ordinal,
                fileLocation,
                blockFactory.breaker(),
                dropsFailed,
                coercionWarnings,
                warningSink
            );
        } catch (RuntimeException e) {
            throw failure(ordinal, e);
        }
        return new ExpandedRows(ordinal, expander);
    }

    /** What every call of the read throws for a list it cannot expand, so that a damaged file is reported in one way. */
    private RuntimeException failure(int rowGroupOrdinal, RuntimeException e) {
        String context = "Failed to expand ["
            + plan.column()
            + "] at row group ["
            + (rowGroupOrdinal + 1)
            + "] in file ["
            + fileLocation
            + "]";
        return ParquetReadFailures.placed(e, context);
    }

    /** The rows of one row group, one per element. */
    private final class ExpandedRows implements Rows {
        private final int rowGroupOrdinal;
        private final ListExpander expander;
        /** The last row of the last batch, one position per column, while its list may go on in the next one and it is kept. */
        @Nullable
        private Block[] heldRow;
        /**
         * Whether that row is already an error of the read, having lost an element in a batch before. A row that was dropped
         * needs no such mark: it is not kept, so no element of it is read to be lost.
         */
        private boolean continuedRowIsError;

        ExpandedRows(int rowGroupOrdinal, ListExpander expander) {
            this.rowGroupOrdinal = rowGroupOrdinal;
            this.expander = expander;
        }

        @Override
        public boolean owesRows() {
            try {
                return expander.hasMore();
            } catch (RuntimeException e) {
                throw failure(e);
            }
        }

        @Override
        public int nextBatch(int maxRows, long rowsLeft) {
            try {
                if (expander.nextBatch(maxRows) == false) {
                    // Called only while the row group has rows or entries left, so the rows are owed.
                    throw expander.endsBefore(rowsLeft);
                }
                return expander.rows();
            } catch (RuntimeException e) {
                throw failure(e);
            }
        }

        @Override
        public boolean continuesLastRow() {
            return expander.continuesRow();
        }

        /** A dropped row has no elements to give, so its columns are not held. */
        @Override
        public Emitted restOfLastRow() {
            Block[] blocks = heldRow == null ? new Block[childOfColumn.length] : heldRow;
            heldRow = null;
            try {
                for (int col = 0; col < blocks.length; col++) {
                    if (blocks[col] == null) {
                        blocks[col] = blockFactory.newConstantNullBlock(1);
                    }
                }
                // Whether the row is kept was decided where it started.
                try (ListExpander.Expanded expanded = readChildren(() -> expander.readRestOfRow(blockFactory))) {
                    if (expanded.lastRowGoesOn()) {
                        holdRow(blocks, 0);
                    }
                    // A batch that continues a row has that row only, which may be an error already.
                    int errors = continuedRowIsError ? 0 : expanded.rowsLosingElements();
                    continuedRowIsError |= expanded.lastRowLosesElements();
                    return new Emitted(expand(blocks, expanded), 0, errors);
                }
            } catch (RuntimeException | Error e) {
                ParquetReadFailures.closePreservingCause(e, blocks);
                throw e;
            }
        }

        // The read counts rows of the file, as it does without an expansion: a batch that starts rows has read that many, and a
        // row is one error when it is dropped or loses an element, however many elements and whichever batch they are in.
        @Override
        public Emitted emit(Block[] blocks, ReadRows rows) {
            return emit(blocks, rows, FormatReader.NO_LIMIT);
        }

        @Override
        public Emitted emit(Block[] blocks, ReadRows rows, int outputLimit) {
            assert expander.continuesRow() == false : "a batch that continues a row is the rest of that row";
            try (ListExpander.Expanded expanded = readChildren(() -> expander.read(rows.kept(), rows.keptCount(), blockFactory))) {
                releaseHeldRow();
                if (expanded.lastRowGoesOn()) {
                    holdRow(blocks, rows.keptCount() - 1);
                }
                continuedRowIsError = expanded.lastRowGoesOn() && expanded.lastRowLosesElements();
                int[] expandedRows = expanded.rows();
                int boundary = -1;
                int elementErrors = expanded.rowsLosingElements();
                if (outputLimit != FormatReader.NO_LIMIT && expandedRows.length >= outputLimit) {
                    int keptIdx = expandedRows[outputLimit - 1];
                    boundary = rows.kept() == null ? keptIdx : rows.kept()[keptIdx];
                    if (elementErrors > 0) {
                        elementErrors = expanded.rowsLosingElementsUpTo(keptIdx);
                    }
                }
                return new Emitted(expand(blocks, expanded), rows.read(), rows.failed() + elementErrors, boundary);
            }
        }

        /** The page of a batch: each child in its column, and every other column repeated for the elements of its row. */
        private Page expand(Block[] blocks, ListExpander.Expanded expanded) {
            for (int col = 0; col < blocks.length; col++) {
                Block row = blocks[col];
                int child = childOfColumn[col];
                if (child < 0) {
                    blocks[col] = row.filter(true, expanded.rows());
                } else {
                    blocks[col] = expanded.children()[child];
                    blocks[col].incRef();
                }
                row.close();
            }
            return new Page(expanded.rows().length, blocks);
        }

        private ListExpander.Expanded readChildren(Supplier<ListExpander.Expanded> read) {
            try {
                return read.get();
            } catch (RuntimeException e) {
                throw failure(e);
            }
        }

        private void holdRow(Block[] blocks, int position) {
            heldRow = new Block[blocks.length];
            for (int col = 0; col < blocks.length; col++) {
                heldRow[col] = blocks[col].filter(false, position);
            }
        }

        private void releaseHeldRow() {
            Block[] held = heldRow;
            heldRow = null;
            if (held != null) {
                Releasables.close(held);
            }
        }

        private RuntimeException failure(RuntimeException e) {
            return RowExpansion.this.failure(rowGroupOrdinal, e);
        }

        @Override
        public void close() {
            Releasables.close(expander, this::releaseHeldRow);
        }
    }
}
