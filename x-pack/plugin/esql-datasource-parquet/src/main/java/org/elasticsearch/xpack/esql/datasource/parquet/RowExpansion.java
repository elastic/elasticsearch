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
    @Nullable
    private final SkipWarnings coercionWarnings;
    @Nullable
    private final Consumer<String> warningSink;

    RowExpansion(
        ExpansionPlan plan,
        List<DatasetField> columns,
        String fileLocation,
        BlockFactory blockFactory,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> warningSink
    ) {
        this.plan = plan;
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

    /** The first row names a row in a failure. */
    @Override
    public boolean namesFileRows() {
        return true;
    }

    @Override
    public Set<String> leafPaths() {
        return plan.leafPaths();
    }

    @Override
    public Rows startRowGroup(PageReadStore rowGroup, int ordinal, long firstRow) {
        ListExpander expander;
        try {
            expander = new ListExpander(
                plan,
                rowGroup::getPageReader,
                rowGroup.getRowCount(),
                firstRow,
                ordinal,
                fileLocation,
                blockFactory.breaker(),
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
        /** The last row of the last batch, one position per column, while its list may go on in the next batch. */
        @Nullable
        private Block[] heldRow;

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
                boolean more = expander.nextBatch(maxRows);
                assert more : "called only while the row group has rows or entries left";
                return expander.rows();
            } catch (RuntimeException e) {
                throw failure(e);
            }
        }

        @Override
        public boolean continuesLastRow() {
            return expander.continuesRow();
        }

        @Override
        public Page restOfLastRow() {
            assert heldRow != null : "a batch goes on with a row only after one that held it";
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

        private RuntimeException failure(RuntimeException e) {
            return RowExpansion.this.failure(rowGroupOrdinal, e);
        }

        @Override
        public void close() {
            Releasables.close(expander, this::releaseHeldRow);
        }
    }
}
