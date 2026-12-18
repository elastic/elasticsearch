/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.function.Function;

/** The calls of a row group's expansion that find a damaged list, each on hand-built pages, and what the expansion asks of the read. */
public class RowExpansionTests extends ListReadTestCase {

    private static final String PREFIX = "Failed to expand [items] at row group [1] in file ["
        + FILE
        + "]: Malformed Parquet LIST column [items] in file ["
        + FILE
        + "] row group [1]: ";

    /** Opening the row group: the children say different numbers of entries. */
    public void testStartRowGroupReportsADamagedList() {
        PageReadStore rowGroup = rowGroup(
            1,
            leaf -> leaf.getPath()[leaf.getPath().length - 1].equals("x") ? pagesSaying(2) : pagesSaying(3)
        );
        ListExpansionException e = expectThrows(ListExpansionException.class, () -> expansion().startRowGroup(rowGroup, 0, 100, true));
        assertEquals(PREFIX + "[items.y] has [3] entries in the row group after row [100] where [items.x] has [2]", e.getMessage());
    }

    /** Asking whether rows are left: the pages end before the entries the column says it has. */
    public void testOwesRowsReportsADamagedList() {
        try (RowEmitter.Rows rows = expansion().startRowGroup(rowGroup(1, leaf -> pagesSaying(2)), 0, 100, true)) {
            ListExpansionException e = expectThrows(ListExpansionException.class, rows::owesRows);
            assertEquals(
                PREFIX + "the pages of [items.x] end before the [2] entries it has in the row group after row [100]",
                e.getMessage()
            );
        }
    }

    /** Starting a batch: the list has more rows than the row group. */
    public void testNextBatchReportsADamagedList() {
        Function<ColumnDescriptor, PageReader> pages = leaf -> pages(page(reps(0, 0), defs(VALUE, VALUE), 1));
        try (RowEmitter.Rows rows = expansion().startRowGroup(rowGroup(1, pages), 0, 100, true)) {
            ListExpansionException e = expectThrows(ListExpansionException.class, () -> rows.nextBatch(16, 1));
            assertEquals(PREFIX + "[items.x] has more than the [1] rows of the row group after row [100]", e.getMessage());
        }
    }

    /**
     * Today's behaviour, not the goal. An expansion needs every page of a row group, because row ranges do not select list
     * entries. So an expanding read skips no page by row range, and never takes the two-phase decode that reads the filter's
     * columns first.
     */
    public void testNeedsEveryPage() {
        assertTrue(expansion().needsEveryPage());
    }

    private RowExpansion expansion() {
        List<DatasetField> columns = List.of(
            DatasetField.value("items.x", DataType.LONG, true),
            DatasetField.value("items.y", DataType.LONG, true)
        );
        return new RowExpansion(plan(), columns, FILE, blockFactory, false, null, null);
    }

    private static PageReadStore rowGroup(long rows, Function<ColumnDescriptor, PageReader> pages) {
        return new PageReadStore() {
            @Override
            public PageReader getPageReader(ColumnDescriptor descriptor) {
                return pages.apply(descriptor);
            }

            @Override
            public long getRowCount() {
                return rows;
            }
        };
    }
}
