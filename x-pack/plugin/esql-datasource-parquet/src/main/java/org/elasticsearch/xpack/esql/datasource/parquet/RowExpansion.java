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
import org.elasticsearch.xpack.esql.datasources.spi.RowRepeater;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Turns the rows of a read into one row per element of a list. {@link ListExpander} reads the children, one row group at a
 * time; this puts them into their columns and repeats the others, also for a row that is spread over several batches.
 */
final class RowExpansion implements RowEmitter {

    private final ExpansionPlan plan;
    /** For each column, its position among the fields of the plan, or {@code -1} for a column outside the list. */
    private final int[] childOfColumn;
    /** Where each row group starts in the file, to name a row in a failure. */
    private final long[] firstRowOfRowGroup;
    private final String fileLocation;
    private final BlockFactory blockFactory;
    private final boolean dropsFailed;
    @Nullable
    private final SkipWarnings coercionWarnings;
    /** Shared by every row group, so that the list is named once. */
    private final SkipWarnings nullElementWarnings;
    @Nullable
    private final Consumer<String> warningSink;

    private int rowGroupOrdinal;
    /** {@code null} between row groups. */
    @Nullable
    private ListExpander expander;
    /** The last row of the last batch, one position per column, while its list may go on in the next one and it is kept. */
    @Nullable
    private Block[] heldRow;
    /** What became of the entries of the last batch. */
    private int emittedRows;
    private int removedEntries;
    private int failedElements;

    /** @param dropsFailed whether an element with a value that cannot be converted gives no row, rather than a null value */
    RowExpansion(
        ExpansionPlan plan,
        List<DatasetField> columns,
        long[] firstRowOfRowGroup,
        String fileLocation,
        BlockFactory blockFactory,
        boolean dropsFailed,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> warningSink
    ) {
        this.plan = plan;
        this.firstRowOfRowGroup = firstRowOfRowGroup;
        this.fileLocation = fileLocation;
        this.blockFactory = blockFactory;
        this.dropsFailed = dropsFailed;
        this.coercionWarnings = coercionWarnings;
        this.nullElementWarnings = new SkipWarnings(ListExpander.NULL_ELEMENTS_SUMMARY, warningSink);
        this.warningSink = warningSink;
        Map<String, Integer> children = new HashMap<>();
        for (ExpansionPlan.Field field : plan.fields()) {
            children.put(field.name(), children.size());
        }
        this.childOfColumn = columns.stream().mapToInt(column -> children.getOrDefault(column.name(), -1)).toArray();
    }

    @Override
    public void startRowGroup(PageReadStore rowGroup, int ordinal, boolean allPages) {
        assert expander == null : "the last row group is still open";
        rowGroupOrdinal = ordinal;
        expander = new ListExpander(
            plan,
            rowGroup::getPageReader,
            allPages,
            rowGroup.getRowCount(),
            firstRowOfRowGroup[ordinal],
            fileLocation,
            blockFactory.breaker(),
            dropsFailed,
            coercionWarnings,
            nullElementWarnings,
            warningSink
        );
    }

    @Override
    public boolean owesRows() {
        return expander != null && expander.hasMore();
    }

    @Override
    public int nextBatch(int maxRows, long rowsLeft) {
        try {
            boolean more = expander.nextBatch(maxRows);
            assert more : "called only while the row group has rows or entries left";
            return expander.rows();
        } catch (RuntimeException e) {
            throw failure(e);
        }
    }

    /** A dropped row has no elements to give, so its columns are not held. */
    @Override
    public Page restOfLastRow() {
        if (expander.continuesRow() == false) {
            return null;
        }
        Block[] blocks = heldRow == null ? new Block[childOfColumn.length] : heldRow;
        heldRow = null;
        try {
            for (int col = 0; col < blocks.length; col++) {
                if (blocks[col] == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(1);
                }
            }
            return emit(blocks, null, 1);
        } catch (RuntimeException | Error e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw failure(e);
        }
    }

    @Override
    public Page emit(Block[] blocks, @Nullable int[] keptRows, int keptCount) {
        try (ListExpander.Expanded expanded = expander.read(keptRows, keptCount, blockFactory)) {
            emittedRows = expanded.rows().length;
            removedEntries = expanded.removedEntries();
            failedElements = expanded.failedElements();
            releaseHeldRow();
            if (expanded.lastRowGoesOn()) {
                holdRow(blocks, keptCount - 1);
            }
            try (RowRepeater repeater = new RowRepeater(blockFactory, expanded.rows(), keptCount)) {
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
            return new Page(emittedRows, blocks);
        }
    }

    /** The adapter above sees only output rows and shares this budget, so count those, and a dropped row as its entries. */
    @Override
    public void countBatch(ParquetColumnDecoding.ListCorruptionHandler errors, int rowsRead, int droppedRows, boolean filtered) {
        errors.completeBatch(emittedRows + removedEntries + failedElements, failedElements + (filtered ? 0 : removedEntries));
    }

    /** The positions of a child are list entries, which row ranges do not select. */
    @Override
    public boolean needsEveryPage() {
        return true;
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

    private RuntimeException failure(Throwable t) {
        String where = "] at row group [" + (rowGroupOrdinal + 1) + "] in file [" + fileLocation + "]";
        return ParquetReadFailures.wrap(t, "Failed to expand [" + plan.column() + where);
    }

    @Override
    public void close() {
        ListExpander closing = expander;
        expander = null;
        Releasables.close(closing, this::releaseHeldRow);
    }
}
