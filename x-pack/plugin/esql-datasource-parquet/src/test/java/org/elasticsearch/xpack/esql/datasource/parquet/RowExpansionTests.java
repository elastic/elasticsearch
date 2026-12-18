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
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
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

    /**
     * A row that goes on in the next page repeats its own other columns there, not those of another row of its batch. Only
     * V1 pages may start inside a row.
     */
    public void testRowThatGoesOnRepeatsItsOwnColumns() {
        Function<ColumnDescriptor, PageReader> pages = leaf -> leaf.getPath()[leaf.getPath().length - 1].equals("x")
            ? pages(v1(reps(0, 0, 1), defs(VALUE, VALUE, VALUE), 1), v1(reps(1, 0), defs(VALUE, VALUE), 4))
            : pages(v1(reps(0, 0, 1, 1, 0), defs(VALUE, VALUE, VALUE, VALUE, VALUE), 1));
        List<DatasetField> columns = List.of(
            DatasetField.value("id", DataType.LONG, true),
            DatasetField.value("items.x", DataType.LONG, true)
        );
        RowExpansion expansion = new RowExpansion(plan(), columns, FILE, blockFactory, false, null, null);
        List<String> out = new ArrayList<>();
        try (RowEmitter.Rows rows = expansion.startRowGroup(rowGroup(3, pages), 0, 0, true)) {
            long left = 3;
            while (rows.owesRows()) {
                int read = rows.nextBatch(100, left);
                RowEmitter.Emitted emitted;
                if (rows.continuesLastRow()) {
                    emitted = rows.restOfLastRow();
                } else {
                    long[] ids = new long[read];
                    for (int i = 0; i < read; i++) {
                        ids[i] = 13 - left + i;
                    }
                    Block[] blocks = { blockFactory.newLongArrayVector(ids, read).asBlock(), blockFactory.newConstantNullBlock(read) };
                    left -= read;
                    emitted = rows.emit(blocks, new RowEmitter.ReadRows(read, null, read, 0));
                }
                Page page = emitted.page();
                try {
                    LongBlock id = page.getBlock(0);
                    LongBlock x = page.getBlock(1);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        out.add(id.getLong(id.getFirstValueIndex(p)) + ": " + x.getLong(x.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of("10: 1", "11: 2", "11: 3", "11: 4", "12: 5"), out);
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
