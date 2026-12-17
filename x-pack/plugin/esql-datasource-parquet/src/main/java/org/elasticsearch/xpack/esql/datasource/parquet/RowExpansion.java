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
    @Nullable
    private final SkipWarnings coercionWarnings;
    @Nullable
    private final Consumer<String> warningSink;

    private int rowGroupOrdinal;
    /** {@code null} between row groups. */
    @Nullable
    private ListExpander expander;
    /** The last row of the last batch, one position per column, while its list may go on in the next batch. */
    @Nullable
    private Block[] heldRow;

    RowExpansion(
        ExpansionPlan plan,
        List<DatasetField> columns,
        long[] firstRowOfRowGroup,
        String fileLocation,
        BlockFactory blockFactory,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> warningSink
    ) {
        this.plan = plan;
        this.firstRowOfRowGroup = firstRowOfRowGroup;
        this.fileLocation = fileLocation;
        this.blockFactory = blockFactory;
        this.coercionWarnings = coercionWarnings;
        this.warningSink = warningSink;
        Map<String, Integer> children = new HashMap<>();
        for (ExpansionPlan.Field field : plan.fields()) {
            children.put(field.name(), children.size());
        }
        this.childOfColumn = columns.stream().mapToInt(column -> children.getOrDefault(column.name(), -1)).toArray();
    }

    @Override
    public void startRowGroup(PageReadStore rowGroup, int ordinal) {
        assert expander == null : "the last row group is still open";
        rowGroupOrdinal = ordinal;
        expander = new ListExpander(
            plan,
            rowGroup::getPageReader,
            rowGroup.getRowCount(),
            firstRowOfRowGroup[ordinal],
            ordinal,
            fileLocation,
            blockFactory.breaker(),
            coercionWarnings,
            warningSink
        );
    }

    @Override
    public boolean owesRows() {
        try {
            return expander != null && expander.hasMore();
        } catch (RuntimeException e) {
            throw failure(e);
        }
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

    @Override
    public Page restOfLastRow() {
        if (expander.continuesRow() == false) {
            return null;
        }
        Block[] blocks = heldRow;
        heldRow = null;
        try {
            return emit(blocks, 1);
        } catch (RuntimeException | Error e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw e;
        }
    }

    @Override
    public Page emit(Block[] blocks, int rows) {
        try (ListExpander.Expanded expanded = readChildren()) {
            releaseHeldRow();
            if (expanded.lastRowGoesOn()) {
                holdRow(blocks, rows - 1);
            }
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
    }

    private ListExpander.Expanded readChildren() {
        try {
            return expander.read(blockFactory);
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
