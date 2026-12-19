/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;

import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;

public class SourceOperatorContextTests extends ESTestCase {

    private static final Executor DIRECT = Runnable::run;

    public void testPartitionColumnNamesPopulated() {
        Set<String> partitionCols = Set.of("year", "month");
        SourceOperatorContext ctx = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .projectedColumns(List.of("a", "b"))
            .attributes(List.of())
            .batchSize(1000)
            .maxBufferSize(10)
            .executor(DIRECT)
            .config(Map.of())
            .partitionColumnNames(partitionCols)
            .build();

        assertEquals(partitionCols, ctx.partitionColumnNames());
    }

    public void testPartitionColumnNamesDefaultsToEmpty() {
        SourceOperatorContext ctx = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .projectedColumns(List.of("a"))
            .attributes(List.of())
            .batchSize(1000)
            .maxBufferSize(10)
            .executor(DIRECT)
            .config(Map.of())
            .build();

        assertNotNull(ctx.partitionColumnNames());
        assertTrue(ctx.partitionColumnNames().isEmpty());
    }

    public void testPartitionColumnNamesImmutable() {
        Set<String> partitionCols = Set.of("year");
        SourceOperatorContext ctx = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .projectedColumns(List.of("a"))
            .attributes(List.of())
            .batchSize(1000)
            .maxBufferSize(10)
            .executor(DIRECT)
            .config(Map.of())
            .partitionColumnNames(partitionCols)
            .build();

        expectThrows(UnsupportedOperationException.class, () -> ctx.partitionColumnNames().add("extra"));
    }

    /** The reading node's minimum transport version reaches the factory; unset, it is this build's. */
    public void testMinTransportVersionDefaultsToCurrent() {
        SourceOperatorContext.Builder builder = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.csv"))
            .executor(DIRECT);
        assertEquals(TransportVersion.current(), builder.build().minTransportVersion());
        TransportVersion older = TransportVersionUtils.getPreviousVersion(TransportVersion.current());
        assertEquals(older, builder.minTransportVersion(older).build().minTransportVersion());
    }

    /** A context expands nothing by default. When set, it keeps its own immutable copy of the columns. */
    public void testExpandedColumns() {
        SourceOperatorContext.Builder builder = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .executor(DIRECT);
        assertEquals(List.of(), builder.build().expandedColumns());

        DatasetField items = itemsWithQty(DataType.LONG);
        List<DatasetField> columns = new ArrayList<>(List.of(items));
        SourceOperatorContext ctx = builder.expandedColumns(columns).build();
        columns.clear();
        assertEquals(List.of(items), ctx.expandedColumns());
        expectThrows(UnsupportedOperationException.class, () -> ctx.expandedColumns().add(items));
        assertEquals(
            List.of(),
            new SourceOperatorContext("file", StoragePath.of("s3://b/f.csv"), null, null, 1, 1, DIRECT, null).expandedColumns()
        );
    }

    /** A context's rows are elements exactly when it carries a column to expand, as for the scan it came from. */
    public void testRowsAreElementsWhenTheContextExpands() {
        SourceOperatorContext.Builder builder = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .executor(DIRECT);
        assertFalse(builder.build().rowsAreElements());
        assertFalse(builder.expandedColumns(List.of()).build().rowsAreElements());
        assertTrue(builder.expandedColumns(List.of(itemsWithQty(DataType.LONG))).build().rowsAreElements());
        assertFalse(new SourceOperatorContext("file", StoragePath.of("s3://b/f.csv"), null, null, 1, 1, DIRECT, null).rowsAreElements());
    }

    /**
     * A context answers which columns are the expanded column or below it from its own columns to expand and its own declared
     * renames, so a query name renamed onto an element field matches.
     */
    public void testExpandedColumnOrBelowUsesTheContextsRenames() {
        SourceOperatorContext.Builder builder = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/file.parquet"))
            .executor(DIRECT);
        SourceOperatorContext expanding = builder.expandedColumns(List.of(itemsWithQty(DataType.LONG)))
            .declaredReadSpec(DeclaredReadSpec.of(Map.of("code", "items.qty")))
            .build();
        assertTrue(expanding.isExpandedColumnOrBelow("items"));
        assertTrue(expanding.isExpandedColumnOrBelow("items.qty"));
        assertTrue("renamed onto an element field", expanding.isExpandedColumnOrBelow("code"));
        assertFalse(expanding.isExpandedColumnOrBelow("id"));
        assertFalse(expanding.isExpandedColumnOrBelow("items_total"));

        SourceOperatorContext plain = builder.expandedColumns(List.of()).build();
        assertFalse(plain.isExpandedColumnOrBelow("items.qty"));
        assertFalse(plain.isExpandedColumnOrBelow("code"));
    }

    public void testBackwardCompatConstructorHasEmptyPartitionColumns() {
        SourceOperatorContext ctx = new SourceOperatorContext(
            "file",
            StoragePath.of("s3://bucket/file.parquet"),
            List.of("a"),
            List.of(),
            1000,
            10,
            DIRECT,
            Map.of()
        );

        assertNotNull(ctx.partitionColumnNames());
        assertTrue(ctx.partitionColumnNames().isEmpty());
    }
}
