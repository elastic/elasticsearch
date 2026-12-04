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
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.io.IOException;
import java.util.NoSuchElementException;

/**
 * PROTOTYPE, THROWAWAY. Drops the rows of the wrapped iterator that a {@link ParquetNestedFilter} rejects. The survivors of each
 * row group come from a second reader over the same row groups, and the rows of the wrapped iterator are matched to them by
 * their order, so the wrapped iterator must emit every row of every row group.
 */
final class ParquetNestedFilterIterator implements CloseableIterator<Page> {
    private final CloseableIterator<Page> inner;
    private final ParquetFileReader maskReader;
    private final ParquetNestedMaskBuilder masks;
    private final String createdBy;
    private final int rowLimit;
    private boolean[] group;
    private int groupPosition;
    private long emitted;
    private Page next;
    private boolean finished;

    ParquetNestedFilterIterator(
        CloseableIterator<Page> inner,
        ParquetNestedFilter filter,
        ParquetFileReader maskReader,
        BlockFactory blockFactory,
        int rowLimit
    ) {
        this.inner = inner;
        this.maskReader = maskReader;
        this.rowLimit = rowLimit;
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
        int survivors = 0;
        try {
            for (int position = 0; position < rows; position++) {
                while (group == null || groupPosition >= group.length) {
                    loadGroup();
                }
                if (group[groupPosition]) {
                    positions[survivors++] = position;
                }
                groupPosition++;
            }
            if (rowLimit != FormatReader.NO_LIMIT && emitted + survivors > rowLimit) {
                survivors = (int) (rowLimit - emitted);
            }
            if (survivors == 0) {
                page.releaseBlocks();
                return;
            }
            if (survivors == rows) {
                next = page;
            } else {
                next = page.filter(false, positions, 0, survivors);
                page.releaseBlocks();
            }
            emitted += survivors;
        } catch (RuntimeException e) {
            page.releaseBlocks();
            throw e;
        }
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
