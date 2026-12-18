/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.io.ParquetDecodingException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.RowRepeater;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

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
        String message = context + ": " + ParquetReadFailures.detailOf(e);
        return switch (e) {
            case IllegalArgumentException damaged -> new ListExpansionException(message, damaged);
            case ParquetDecodingException undecodable -> new ListDecodingException(message, undecodable);
            default -> ParquetReadFailures.wrap(e, context);
        };
    }

    /** The rows of one row group, one per element. */
    private final class ExpandedRows implements Rows {
        private final int rowGroupOrdinal;
        private final ListExpander expander;
        /** The last row of the last batch, one position per column, while its list may go on in the next one and it is kept. */
        @Nullable
        private Block[] heldRow;
        /** Whether the last row of the last batch that started one was dropped for an error. A row that goes on stays as it was. */
        private boolean lastRowFailed;
        /** Whether that row is already an error of the read: it was dropped, or one of its elements was in a batch before. */
        private boolean lastRowIsError;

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
                return emit(blocks, new ReadRows(1, null, 1, lastRowFailed ? 1 : 0, row -> lastRowFailed));
            } catch (RuntimeException | Error e) {
                ParquetReadFailures.closePreservingCause(e, blocks);
                throw e;
            }
        }

        // The read counts rows of the file, as it does without an expansion: a batch that starts rows has read that many, and a
        // row is one error when it is dropped or loses an element, however many elements and whichever batch they are in.
        @Override
        public Emitted emit(Block[] blocks, ReadRows rows) {
            boolean continues = expander.continuesRow();
            if (continues == false) {
                lastRowFailed = rows.failed() > 0 && rows.failedRow().test(rows.read() - 1);
                lastRowIsError = false;
            }
            try (ListExpander.Expanded expanded = readChildren(rows)) {
                releaseHeldRow();
                if (expanded.lastRowGoesOn()) {
                    holdRow(blocks, rows.keptCount() - 1);
                }
                try (RowRepeater repeater = new RowRepeater(blockFactory, expanded.rows(), rows.keptCount())) {
                    for (int col = 0; col < blocks.length; col++) {
                        Block row = blocks[col];
                        int child = childOfColumn[col];
                        if (child < 0) {
                            blocks[col] = repeater.repeat(row);
                        } else {
                            blocks[col] = expanded.children()[child];
                            blocks[col].incRef();
                        }
                        row.close();
                    }
                }
                // A batch that continues a row has that row only, which may be an error already.
                int errors = continues
                    ? (lastRowIsError ? 0 : expanded.rowsLosingElements())
                    : rows.failed() + expanded.rowsLosingElements();
                lastRowIsError = (continues ? lastRowIsError : lastRowFailed) || expanded.lastRowLosesElements();
                return new Emitted(new Page(expanded.rows().length, blocks), continues ? 0 : rows.read(), errors);
            }
        }

        private ListExpander.Expanded readChildren(ReadRows rows) {
            try {
                return expander.read(rows.kept(), rows.keptCount(), blockFactory);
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
