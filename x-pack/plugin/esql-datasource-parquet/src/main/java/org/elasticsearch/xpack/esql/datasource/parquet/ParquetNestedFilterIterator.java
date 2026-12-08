/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.io.IOException;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * PROTOTYPE, THROWAWAY. Drops the rows of the wrapped iterator that a {@link ParquetNestedFilter} rejects. The survivors of each
 * row group come from a second reader over the same row groups, and the rows of the wrapped iterator are matched to them by
 * their order, so the wrapped iterator must emit every row of every row group. Each computed column of the filter becomes a boolean
 * block of the page, at the place the read projects it, and does not drop rows.
 */
final class ParquetNestedFilterIterator implements CloseableIterator<Page> {
    private final CloseableIterator<Page> inner;
    private final ParquetFileReader maskReader;
    private final ParquetNestedMaskBuilder masks;
    private final String createdBy;
    private final int rowLimit;
    private final BlockFactory blockFactory;
    private final List<String> columnNames;
    private final List<String> outputColumns;
    private ParquetNestedMaskBuilder.Masks group;
    private int groupPosition;
    private long emitted;
    private Page next;
    private boolean finished;

    ParquetNestedFilterIterator(
        CloseableIterator<Page> inner,
        ParquetNestedFilter filter,
        ParquetFileReader maskReader,
        BlockFactory blockFactory,
        int rowLimit,
        List<String> outputColumns
    ) {
        this.inner = inner;
        this.maskReader = maskReader;
        this.rowLimit = rowLimit;
        this.blockFactory = blockFactory;
        this.columnNames = filter.columns();
        if (columnNames.isEmpty() == false && outputColumns == null) {
            throw new IllegalStateException("computed nested columns need the projected columns of the read");
        }
        this.outputColumns = outputColumns;
        this.masks = new ParquetNestedMaskBuilder(filter, blockFactory);
        try {
            maskReader.setRequestedSchema(masks.bind(maskReader.getFileMetaData().getSchema()));
        } catch (RuntimeException e) {
            masks.close();
            throw e;
        }
        this.createdBy = maskReader.getFileMetaData().getCreatedBy();
    }

    @Override
    public boolean hasNext() {
        while (next == null && finished == false) {
            advance();
        }
        return next != null;
    }

    @Override
    public Page next() {
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }
        Page page = next;
        next = null;
        return page;
    }

    private void advance() {
        if (rowLimit != FormatReader.NO_LIMIT && emitted >= rowLimit) {
            finished = true;
            return;
        }
        if (inner.hasNext() == false) {
            finished = true;
            return;
        }
        Page page = inner.next();
        int rows = page.getPositionCount();
        int[] positions = new int[rows];
        boolean[][] columns = new boolean[columnNames.size()][rows];
        int survivors = 0;
        boolean owned = false;
        try {
            for (int position = 0; position < rows; position++) {
                while (group == null || groupPosition >= group.survivors().length) {
                    loadGroup();
                }
                if (group.survivors()[groupPosition]) {
                    positions[survivors++] = position;
                }
                for (int c = 0; c < columns.length; c++) {
                    columns[c][position] = group.columns().get(c)[groupPosition];
                }
                groupPosition++;
            }
            if (rowLimit != FormatReader.NO_LIMIT && emitted + survivors > rowLimit) {
                survivors = (int) (rowLimit - emitted);
            }
            if (survivors == 0) {
                page.releaseBlocks();
                owned = true;
                return;
            }
            Page assembled = assemble(page, columns, rows);
            owned = true;
            if (survivors == rows) {
                next = assembled;
            } else {
                try {
                    next = assembled.filter(false, positions, 0, survivors);
                } finally {
                    assembled.releaseBlocks();
                }
            }
            emitted += survivors;
        } catch (RuntimeException e) {
            if (owned == false) {
                page.releaseBlocks();
            }
            throw e;
        }
    }

    private Page assemble(Page page, boolean[][] columns, int rows) {
        if (columnNames.isEmpty()) {
            return page;
        }
        Block[] output = new Block[outputColumns.size()];
        try {
            for (int i = 0; i < output.length; i++) {
                int column = columnNames.indexOf(outputColumns.get(i));
                if (column >= 0) {
                    output[i] = blockFactory.newBooleanArrayVector(columns[column], rows).asBlock();
                }
            }
            int fromData = output.length - columnNames.size();
            if (fromData == 0) {
                page.releaseBlocks();
            } else {
                if (page.getBlockCount() != fromData) {
                    throw new IllegalStateException(
                        "the data reader emitted [" + page.getBlockCount() + "] blocks, expected [" + fromData + "]"
                    );
                }
                int base = 0;
                for (int i = 0; i < output.length; i++) {
                    if (output[i] == null) {
                        output[i] = page.getBlock(base++);
                    }
                }
            }
        } catch (RuntimeException e) {
            for (int i = 0; i < output.length; i++) {
                if (output[i] != null && columnNames.contains(outputColumns.get(i))) {
                    output[i].close();
                }
            }
            throw e;
        }
        return new Page(rows, output);
    }

    private void loadGroup() {
        try {
            PageReadStore rowGroup = maskReader.readNextRowGroup();
            if (rowGroup == null) {
                throw new IllegalStateException("the data reader emitted more rows than the row groups hold");
            }
            group = masks.mask(rowGroup, createdBy);
            groupPosition = 0;
        } catch (IOException e) {
            throw new IllegalStateException("failed to read the nested columns", e);
        }
    }

    @Override
    public SubscribableListener<Void> waitForReady() {
        return inner.waitForReady();
    }

    @Override
    public void revokeOvershootOnPark() {
        inner.revokeOvershootOnPark();
    }

    @Override
    public void close() throws IOException {
        if (next != null) {
            next.releaseBlocks();
            next = null;
        }
        try {
            Releasables.close(masks);
        } finally {
            try {
                maskReader.close();
            } finally {
                inner.close();
            }
        }
    }
}
