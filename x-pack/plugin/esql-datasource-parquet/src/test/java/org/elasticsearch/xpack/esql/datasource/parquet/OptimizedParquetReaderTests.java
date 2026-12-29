/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;

public class OptimizedParquetReaderTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testFormatUuidValidBytes() {
        byte[] bytes = new byte[16];
        for (int i = 0; i < 16; i++) {
            bytes[i] = (byte) (i * 16 + i);
        }
        String uuid = ParquetColumnDecoding.formatUuid(bytes);
        assertNotNull(uuid);
        assertEquals(36, uuid.length());
        assertEquals('-', uuid.charAt(8));
        assertEquals('-', uuid.charAt(13));
        assertEquals('-', uuid.charAt(18));
        assertEquals('-', uuid.charAt(23));
    }

    public void testFormatUuidNullThrows() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> ParquetColumnDecoding.formatUuid(null));
        assertThat(e.getMessage(), org.hamcrest.Matchers.containsString("null"));
    }

    public void testFormatUuidTooShortThrows() {
        byte[] bytes = new byte[10];
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> ParquetColumnDecoding.formatUuid(bytes));
        assertThat(e.getMessage(), org.hamcrest.Matchers.containsString("10"));
    }

    /** A file value of the wrong width reads as its type's empty value; see the ParquetColumnDecoding class Javadoc. */
    public void testWrongWidthValuesReadAsEmpty() {
        byte[] bytes = randomByteArrayOfLength(between(20, 40));
        int offset = between(0, 3);
        int notUuid = randomValueOtherThan(ParquetColumnDecoding.UUID_BYTES, () -> between(0, 17));
        assertEquals("", ParquetColumnDecoding.uuidText(bytes, offset, notUuid));
        assertEquals(
            ParquetColumnDecoding.formatUuid(Arrays.copyOfRange(bytes, offset, offset + 16)),
            ParquetColumnDecoding.uuidText(bytes, offset, 16)
        );
        int notFloat16 = randomValueOtherThan(ParquetColumnDecoding.FLOAT16_BYTES, () -> between(0, 8));
        assertEquals(0.0, ParquetColumnDecoding.float16ToDouble(bytes, offset, notFloat16), 0.0);
        byte[] half = { 0, 0x3E, 0, 0x3C }; // 1.5 and 1.0, little-endian
        assertEquals(1.5, ParquetColumnDecoding.float16ToDouble(half, 0, 2), 0.0);
        assertEquals(1.0, ParquetColumnDecoding.float16ToDouble(half, 2, 2), 0.0);
    }

    public void testDoesNotSupportWholeFileCompression() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertFalse(
            "Parquet requires random access and cannot be wrapped in a whole-file compressor",
            reader.supportsWholeFileCompression()
        );
    }

    public void testWithConfigDefaults() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertSame(reader, reader.withConfig(null));
        assertSame(reader, reader.withConfig(Map.of()));
    }

    public void testCorrectnessParitySimpleTypes() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .required(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("active")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("name", "user_" + i);
                g.add("age", 20 + (i % 50));
                g.add("active", i % 2 == 0);
                g.add("score", i * 1.5);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> baselinePages = readAllPages(new ParquetFormatReader(blockFactory, false), storageObject);
        List<Page> optimizedPages = readAllPages(new ParquetFormatReader(blockFactory, true), storageObject);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    public void testCorrectnessParityNullableColumns() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if (i % 3 != 0) {
                    g.add("name", "user_" + i);
                }
                if (i % 5 != 0) {
                    g.add("age", 20 + i);
                }
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> baselinePages = readAllPages(new ParquetFormatReader(blockFactory, false), storageObject);
        List<Page> optimizedPages = readAllPages(new ParquetFormatReader(blockFactory, true), storageObject);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    public void testCorrectnessParityWithProjection() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("age")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("name", "user_" + i);
                g.add("age", 20 + i);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        List<String> projection = List.of("id", "name");
        List<Page> baselinePages = readAllPages(new ParquetFormatReader(blockFactory, false), storageObject, projection);
        List<Page> optimizedPages = readAllPages(new ParquetFormatReader(blockFactory, true), storageObject, projection);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    public void testCorrectnessParityWithRowLimit() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("name", "user_" + i);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        int rowLimit = 10;

        List<Page> baselinePages;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory, false).read(
                storageObject,
                FormatReadContext.builder().batchSize(1024).rowLimit(rowLimit).build()
            )
        ) {
            baselinePages = collectPages(iter);
        }

        List<Page> optimizedPages;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory, true).read(
                storageObject,
                FormatReadContext.builder().batchSize(1024).rowLimit(rowLimit).build()
            )
        ) {
            optimizedPages = collectPages(iter);
        }

        assertPagesEqual(baselinePages, optimizedPages);
    }

    // --- Late Materialization Tests ---

    public void testLateMaterializationBasicFilter() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("value")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("value", i * 0.5);
                g.add("label", "item_" + i);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression gtExpr = new GreaterThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 200L, DataType.LONG), null);
        ParquetPushedExpressions pushedExprs = new ParquetPushedExpressions(List.of(gtExpr));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedExprs);

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages = readAllPages(reader, storageObject);

        int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();
        // id > 200 means ids 201..299 => 99 rows
        assertThat("total rows after filter", totalRows, equalTo(99));

        // Verify id values are in range 201..299
        int rowIdx = 0;
        for (Page page : pages) {
            LongBlock idBlock = page.getBlock(0);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                long id = idBlock.getLong(pos);
                assertTrue("id " + id + " should be > 200", id > 200);
                assertTrue("id " + id + " should be < 300", id < 300);
                rowIdx++;
            }
        }
        assertThat("verified row count", rowIdx, equalTo(99));
    }

    public void testLateMaterializationNoFilter() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("value")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("value", i * 1.0);
                g.add("label", "item_" + i);
                groups.add(g);
            }
            return groups;
        });

        StorageObject storageObject = createStorageObject(parquetData);
        // No pushed filter — late materialization should not activate
        List<Page> baselinePages = readAllPages(new ParquetFormatReader(blockFactory, false), storageObject);
        List<Page> optimizedPages = readAllPages(new ParquetFormatReader(blockFactory, true), storageObject);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    public void testLateMaterializationAllRowsEliminated() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("value")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("value", i * 0.5);
                g.add("label", "item_" + i);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression gtExpr = new GreaterThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 99999L, DataType.LONG), null);
        ParquetPushedExpressions pushedExprs = new ParquetPushedExpressions(List.of(gtExpr));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedExprs);

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages = readAllPages(reader, storageObject);

        int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("all rows should be eliminated", totalRows, equalTo(0));
    }

    public void testLateMaterializationPredicateInProjection() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("value")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("big_col1")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("big_col2")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("big_col3")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", i);
                g.add("value", i * 2.0);
                g.add("big_col1", (long) i * 100);
                g.add("big_col2", (long) i * 200);
                g.add("big_col3", (long) i * 300);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.INTEGER);
        Expression ltExpr = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        ParquetPushedExpressions pushedExprs = new ParquetPushedExpressions(List.of(ltExpr));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedExprs);

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages = readAllPages(reader, storageObject);

        int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("should have 10 rows (id < 10)", totalRows, equalTo(10));

        int rowIdx = 0;
        for (Page page : pages) {
            IntBlock idBlock = page.getBlock(0);
            DoubleBlock valueBlock = page.getBlock(1);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                int id = idBlock.getInt(pos);
                double value = valueBlock.getDouble(pos);
                assertThat("id at row " + rowIdx, id, equalTo(rowIdx));
                assertThat("value at row " + rowIdx, value, equalTo(rowIdx * 2.0));
                rowIdx++;
            }
        }
    }

    public void testLateMaterializationNullableColumns() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("filter_col")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("projection_col")
            .named("test_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if (i % 5 != 0) {
                    g.add("filter_col", (long) i);
                }
                if (i % 3 != 0) {
                    g.add("projection_col", i * 1.5);
                }
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute filterAttr = new ReferenceAttribute(Source.EMPTY, "filter_col", DataType.LONG);
        Expression gtExpr = new GreaterThan(Source.EMPTY, filterAttr, new Literal(Source.EMPTY, 150L, DataType.LONG), null);
        ParquetPushedExpressions pushedExprs = new ParquetPushedExpressions(List.of(gtExpr));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedExprs);

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages = readAllPages(reader, storageObject);

        int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();

        // Compute expected: rows where filter_col > 150 AND filter_col is not null
        // filter_col is null when i % 5 == 0, otherwise filter_col == i
        // So we need i > 150 AND i % 5 != 0
        int expectedRows = 0;
        for (int i = 0; i < 200; i++) {
            if (i % 5 != 0 && i > 150) {
                expectedRows++;
            }
        }
        assertThat("survivor count for filter_col > 150 with nulls", totalRows, equalTo(expectedRows));
    }

    public void testLateMaterializationWithRowLimit() throws Exception {
        // 3 columns: predicate (int), projection-only (string), projection-only (double)
        // The int predicate column is narrow; the two projection columns are wider.
        // This guarantees the predicate byte ratio < 0.5, activating late materialization.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("filter_col")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("score")
            .named("test_schema");

        int totalRows = 200;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("filter_col", i);
                // Use a long repeating string to make the string column wide relative to the int column
                g.add("label", "description_for_item_number_" + i + "_with_extra_padding_to_increase_byte_size");
                g.add("score", i * 3.14);
                groups.add(g);
            }
            return groups;
        });

        // Highly selective filter: filter_col > 190 matches rows 191..199 = 9 rows (~4.5%)
        ReferenceAttribute filterAttr = new ReferenceAttribute(Source.EMPTY, "filter_col", DataType.INTEGER);
        Expression gtExpr = new GreaterThan(Source.EMPTY, filterAttr, new Literal(Source.EMPTY, 190, DataType.INTEGER), null);
        ParquetPushedExpressions pushedExprs = new ParquetPushedExpressions(List.of(gtExpr));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedExprs);

        // Set row limit smaller than the 9 matching rows
        int rowLimit = 5;
        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages;
        try (
            CloseableIterator<Page> iter = reader.read(
                storageObject,
                FormatReadContext.builder().batchSize(1024).rowLimit(rowLimit).build()
            )
        ) {
            pages = collectPages(iter);
        }

        int outputRows = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("output row count should equal the row limit", outputRows, equalTo(rowLimit));

        // Verify the output values are correct (not corrupted by the filter/compact cycle)
        int rowIdx = 0;
        for (Page page : pages) {
            IntBlock filterBlock = page.getBlock(0);
            BytesRefBlock labelBlock = page.getBlock(1);
            DoubleBlock scoreBlock = page.getBlock(2);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                int filterVal = filterBlock.getInt(pos);
                assertTrue("filter_col value " + filterVal + " should be > 190", filterVal > 190);
                assertTrue("filter_col value " + filterVal + " should be < 200", filterVal < 200);

                // Verify the label and score correspond to the filter value
                String label = labelBlock.getBytesRef(pos, new org.apache.lucene.util.BytesRef()).utf8ToString();
                String expectedLabel = "description_for_item_number_" + filterVal + "_with_extra_padding_to_increase_byte_size";
                assertThat("label at row " + rowIdx, label, equalTo(expectedLabel));
                assertThat("score at row " + rowIdx, scoreBlock.getDouble(pos), equalTo(filterVal * 3.14));
                rowIdx++;
            }
        }
    }

    /**
     * Late materialization filters rows when the predicate column is a small fraction of the
     * projected bytes (the easy case where the file-level byte-ratio gate, when it still existed,
     * was always permissive).
     */
    public void testLateMaterializationFiltersWhenPredicateColumnIsNarrow() throws Exception {
        // Predicate column is a narrow int; projection columns are wide strings. The projection-only
        // bytes dominate, so deferring their decode for non-matching rows is clearly profitable.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("pred_col")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("wide_col1")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("wide_col2")
            .named("test_schema");

        int totalRows = 100;
        String padding = "x".repeat(200);
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("pred_col", i);
                g.add("wide_col1", padding + "_col1_" + i);
                g.add("wide_col2", padding + "_col2_" + i);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute predAttr = new ReferenceAttribute(Source.EMPTY, "pred_col", DataType.INTEGER);
        Expression filter = new GreaterThan(Source.EMPTY, predAttr, new Literal(Source.EMPTY, 89, DataType.INTEGER), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);

        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pages = readAllPages(reader, storageObject);

        int totalRowsOut = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("late-mat active should retain only matching rows", totalRowsOut, equalTo(10));

        for (Page page : pages) {
            IntBlock predBlock = page.getBlock(0);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                int val = predBlock.getInt(pos);
                assertTrue("pred_col " + val + " should be > 89", val > 89);
            }
        }
    }

    /**
     * Late materialization is no longer file-gated by predicate-byte ratio. Even when the predicate
     * column dominates the projected bytes — the regression shape that motivated removing the gate
     * — late-mat still fires and filters rows. Under the current {@code Pushability.YES} rule for
     * fully-evaluable conjuncts, the upstream {@code FilterExec} is dropped from the plan, so any
     * file-level suppression of late-mat would leak unfiltered rows past the source. The expensive
     * two-phase prefetch path stays gated by its own threshold inside the iterator, which is the
     * correct scope for that decision (verified separately by {@code TwoPhaseReaderTests}).
     */
    public void testLateMaterializationStillFiresWhenPredicateColumnDominates() throws Exception {
        // Predicate column is a wide string (~200+ bytes/row); projection-only column is a narrow
        // int. The byte ratio is well above the old 0.5 file-level threshold; the test pins that
        // late-mat is no longer gated off in this shape.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("wide_pred")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("narrow_proj")
            .named("test_schema");

        int totalRows = 100;
        String padding = "x".repeat(200);
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("wide_pred", padding + "_pred_" + i);
                g.add("narrow_proj", i);
                groups.add(g);
            }
            return groups;
        });

        // Lexicographic > "padding_pred_94" matches values ending in _95, _96, _97, _98, _99 = 5 rows.
        // (e.g. "_pred_8" < "_pred_94" because '8' < '9' at the first differing position.)
        ReferenceAttribute predAttr = new ReferenceAttribute(Source.EMPTY, "wide_pred", DataType.KEYWORD);
        Expression filter = new GreaterThan(
            Source.EMPTY,
            predAttr,
            new Literal(Source.EMPTY, new org.apache.lucene.util.BytesRef(padding + "_pred_94"), DataType.KEYWORD),
            null
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // With late-mat enabled (default), the file-level byte-ratio gate has been removed, so the
        // reader filters rows even though the predicate column dominates the byte footprint.
        ParquetFormatReader readerLateMat = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        StorageObject storageObject = createStorageObject(parquetData);
        List<Page> pagesLateMat = readAllPages(readerLateMat, storageObject);
        int rowsLateMat = pagesLateMat.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("late-mat must filter rows even at high predicate-byte ratio", rowsLateMat, equalTo(5));

        // Sanity-check the surviving values.
        for (Page page : pagesLateMat) {
            BytesRefBlock predBlock = page.getBlock(0);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                String val = predBlock.getBytesRef(pos, new org.apache.lucene.util.BytesRef()).utf8ToString();
                assertTrue("wide_pred [" + val + "] should be > padding_pred_94", val.compareTo(padding + "_pred_94") > 0);
            }
        }
    }

    public void testCorruptDataPageOptimizedReaderIsClient400() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                groups.add(g);
            }
            return groups;
        });

        int footerLenOffset = parquetData.length - 8;
        int footerLen = ((parquetData[footerLenOffset] & 0xFF)) | ((parquetData[footerLenOffset + 1] & 0xFF) << 8)
            | ((parquetData[footerLenOffset + 2] & 0xFF) << 16) | ((parquetData[footerLenOffset + 3] & 0xFF) << 24);
        int footerStart = parquetData.length - 8 - footerLen;
        java.util.Arrays.fill(parquetData, 4, footerStart, (byte) 0xFF);

        StorageObject storageObject = createStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true);
        Exception ex = expectThrows(Exception.class, () -> {
            try (CloseableIterator<Page> iterator = reader.read(storageObject, FormatReadContext.of(null, 100))) {
                while (iterator.hasNext()) {
                    iterator.next().releaseBlocks();
                }
            }
        });
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(ExternalFailures.classify(ex)));
        assertThat(ex.getMessage(), org.hamcrest.Matchers.containsString("id"));
    }

    // --- Helpers ---

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject storageObject) throws IOException {
        return readAllPages(reader, storageObject, null);
    }

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject storageObject, List<String> projection) throws IOException {
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(projection, 1024))) {
            return collectPages(iter);
        }
    }

    private List<Page> collectPages(CloseableIterator<Page> iter) {
        List<Page> pages = new ArrayList<>();
        while (iter.hasNext()) {
            pages.add(iter.next());
        }
        return pages;
    }

    private void assertPagesEqual(List<Page> expected, List<Page> actual) {
        assertThat("page count mismatch", actual.size(), equalTo(expected.size()));
        for (int p = 0; p < expected.size(); p++) {
            Page ep = expected.get(p);
            Page ap = actual.get(p);
            assertThat("block count mismatch in page " + p, ap.getBlockCount(), equalTo(ep.getBlockCount()));
            assertThat("position count mismatch in page " + p, ap.getPositionCount(), equalTo(ep.getPositionCount()));
            for (int b = 0; b < ep.getBlockCount(); b++) {
                assertBlocksEqual(ep.getBlock(b), ap.getBlock(b), p, b);
            }
        }
    }

    private void assertBlocksEqual(
        org.elasticsearch.compute.data.Block expected,
        org.elasticsearch.compute.data.Block actual,
        int page,
        int block
    ) {
        String ctx = "page " + page + " block " + block;
        assertThat(ctx + " position count", actual.getPositionCount(), equalTo(expected.getPositionCount()));
        for (int pos = 0; pos < expected.getPositionCount(); pos++) {
            boolean expNull = expected.isNull(pos);
            boolean actNull = actual.isNull(pos);
            assertThat(ctx + " null at " + pos, actNull, equalTo(expNull));
            if (expNull == false) {
                if (expected instanceof LongBlock lb && actual instanceof LongBlock lab) {
                    assertThat(
                        ctx + " long at " + pos,
                        lab.getLong(lab.getFirstValueIndex(pos)),
                        equalTo(lb.getLong(lb.getFirstValueIndex(pos)))
                    );
                } else if (expected instanceof IntBlock ib && actual instanceof IntBlock iab) {
                    assertThat(
                        ctx + " int at " + pos,
                        iab.getInt(iab.getFirstValueIndex(pos)),
                        equalTo(ib.getInt(ib.getFirstValueIndex(pos)))
                    );
                } else if (expected instanceof DoubleBlock db && actual instanceof DoubleBlock dab) {
                    assertThat(
                        ctx + " double at " + pos,
                        dab.getDouble(dab.getFirstValueIndex(pos)),
                        equalTo(db.getDouble(db.getFirstValueIndex(pos)))
                    );
                } else if (expected instanceof BooleanBlock bb && actual instanceof BooleanBlock bab) {
                    assertThat(
                        ctx + " boolean at " + pos,
                        bab.getBoolean(bab.getFirstValueIndex(pos)),
                        equalTo(bb.getBoolean(bb.getFirstValueIndex(pos)))
                    );
                } else if (expected instanceof BytesRefBlock brb && actual instanceof BytesRefBlock brab) {
                    assertThat(
                        ctx + " bytesref at " + pos,
                        brab.getBytesRef(brab.getFirstValueIndex(pos), new org.apache.lucene.util.BytesRef()),
                        equalTo(brb.getBytesRef(brb.getFirstValueIndex(pos), new org.apache.lucene.util.BytesRef()))
                    );
                }
            }
        }
    }

    @FunctionalInterface
    interface GroupCreator {
        List<Group> create(SimpleGroupFactory factory);
    }

    /**
     * A keyword predicate column whose null runs are aligned to the read batch size, so whole
     * decoded batches are null and the reader hands the pushed-filter evaluator a
     * {@code ConstantNullBlock}. Until this was fixed the read died with a {@code ClassCastException}
     * (elastic/elasticsearch#157313) the moment the first all-null batch was reached; the surviving
     * rows must come from the valued batches only.
     */
    public void testKeywordFilterOverAlternatingAllNullBatches() throws IOException {
        final int batchSize = 64;
        final int batches = 8;
        final int totalRows = batchSize * batches;

        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("code")
            .named("alternating_null_schema");

        // Even-numbered batches are entirely null; odd-numbered batches carry values, half of
        // which match the predicate.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if ((i / batchSize) % 2 == 1) {
                    g.add("code", i % 2 == 0 ? "US" : "CA");
                }
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.KEYWORD);
        Expression eq = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, new BytesRef("US"), DataType.KEYWORD), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eq))
        );

        StorageObject storageObject = createStorageObject(parquetData);
        List<Long> survivingIds = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, batchSize))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = page.getBlock(0);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        survivingIds.add(idBlock.getLong(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }

        List<Long> expected = new ArrayList<>();
        for (int i = 0; i < totalRows; i++) {
            if ((i / batchSize) % 2 == 1 && i % 2 == 0) {
                expected.add((long) i);
            }
        }
        assertThat("rows must come only from the valued batches", survivingIds, equalTo(expected));
        assertFalse("the fixture must actually produce survivors", expected.isEmpty());
    }

    /**
     * Pins what actually happens when the predicate column is absent from the file's schema
     * entirely, as it is for the files of a multi-file glob that lack it.
     *
     * <p>Contrary to what elastic/elasticsearch#157313 assumed, this shape does <b>not</b> reach the
     * all-null crash on this reader path. No block is registered under that name, so
     * {@code evaluateExpression} treats the missing column as null under SQL three-valued logic
     * and returns an empty survivor mask, dropping all rows directly in the reader since scalar
     * equality is {@code Pushability.YES} and {@code FilterExec} is omitted.
     *
     * <p>The crash needs a column that IS in the schema and whose batch decodes entirely null -
     * see {@link #testKeywordFilterOverAlternatingAllNullBatches}.
     */
    public void testKeywordFilterOnColumnMissingFromFileSchema() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .named("missing_predicate_column_schema");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                groups.add(factory.newGroup().append("id", (long) i));
            }
            return groups;
        });

        ReferenceAttribute cityAttr = new ReferenceAttribute(Source.EMPTY, "city", DataType.KEYWORD);
        Expression eq = new Equals(Source.EMPTY, cityAttr, new Literal(Source.EMPTY, new BytesRef("paris"), DataType.KEYWORD), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eq))
        );

        StorageObject storageObject = createStorageObject(parquetData);
        int rows = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(List.of("id", "city"), 64))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    rows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat("missing predicate column evaluates under TVL to 0 survivors at the reader", rows, equalTo(0));
    }

    public void testFilteredRowLimitDecodesFullBatches() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        int totalRows = 50_000;
        long needle = 49_990L;
        int matchCount = 4;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                long id = (i >= needle && i < needle + matchCount) ? needle : i;
                g.add("id", id);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression eqExpr = new Equals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, needle, DataType.LONG), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eqExpr))
        );
        int batchSize = 4096;
        int expectedBatches = (totalRows + batchSize - 1) / batchSize;

        List<Long> values = new ArrayList<>();
        int batches = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(batchSize).rowLimit(10).build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    LongBlock idBlock = page.getBlock(0);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        values.add(idBlock.getLong(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }

        assertThat("matching values", values, equalTo(List.of(needle, needle, needle, needle)));
        // The iterator emits one page per decode batch, including empty pages.
        assertThat("filtered LIMIT must decode full batchSize batches", batches, equalTo(expectedBatches));
    }

    public void testFilteredRowLimitTruncatesSingleBatchAndStops() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        int totalRows = 2_000;
        long needle = 42L;
        int matchesInBatch = 50;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("id", i < matchesInBatch ? needle : i + 100L);
                groups.add(g);
            }
            return groups;
        });

        LimitedBreaker breaker = new LimitedBreaker("filtered-limit-truncate", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression eqExpr = new Equals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, needle, DataType.LONG), null);
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eqExpr))
        );
        int rowLimit = 7;

        List<Long> values = new ArrayList<>();
        int batches = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(1024).rowLimit(rowLimit).build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    LongBlock idBlock = page.getBlock(0);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        values.add(idBlock.getLong(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must terminate once budget reaches 0", iter.hasNext());
        }

        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat("truncated to rowLimit", values.size(), equalTo(rowLimit));
        assertThat("single batch emitted", batches, equalTo(1));
        for (Long v : values) {
            assertThat(v, equalTo(needle));
        }
    }

    public void testFilteredRowLimitAcrossRowGroups() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        int totalRows = 30_000;
        long needle = 7L;
        byte[] parquetData = createParquetFile(schema, 4096, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                // 1 match per 2,500 rows => 12 total matches across multiple row groups.
                long id = (i % 2_500 == 1_000) ? needle : 100_000L + i;
                g.add("id", id);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression eqExpr = new Equals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, needle, DataType.LONG), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eqExpr))
        );
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        int rowLimit = 10;

        List<Long> values = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id"))
                    .batchSize(4096)
                    .rowLimit(rowLimit)
                    .readCounters(counters)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = page.getBlock(0);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        values.add(idBlock.getLong(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }

        assertTrue("expected multiple row groups, got " + counters.snapshot().rowGroupsTotal(), counters.snapshot().rowGroupsTotal() > 1);
        assertThat("exact rowLimit across row groups", values.size(), equalTo(rowLimit));
        for (Long v : values) {
            assertThat(v, equalTo(needle));
        }
    }

    public void testLateMatDenseFilteredLimitCapsProjectionDecode() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");
        int rowLimit = 10;
        int batchSize = 1024;

        // Case 1: all rows in the first batch match (positions == null); final row forces
        // currentRowGroupTriviallyPasses == false so late materialization runs.
        // Without capping projection decode at emitCount (10), Phase 3 decodes row 10 and throws.
        byte[] allMatchData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(batchSize + 1);
            for (int i = 0; i < batchSize; i++) {
                Group g = factory.newGroup();
                g.add("id", 1L);
                g.add("payload", i < rowLimit ? "7" : "not_an_int");
                groups.add(g);
            }
            Group tail = factory.newGroup();
            tail.add("id", 2L);
            tail.add("payload", "7");
            groups.add(tail);
            return groups;
        });

        // Case 2: alternating survivors (positions = {0, 2, ..., 18}, projRows = 19).
        // Without capping projection decode at positions[emitCount - 1] + 1, Phase 3 decodes
        // row 19 ("not_an_int") and throws under ErrorPolicy.STRICT.
        byte[] partialMatchData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(batchSize);
            int cutoff = rowLimit * 2 - 1;
            for (int i = 0; i < batchSize; i++) {
                Group g = factory.newGroup();
                boolean inHead = i < cutoff;
                boolean matches = inHead == false || (i % 2 == 0);
                g.add("id", matches ? 1L : 2L);
                g.add("payload", inHead ? (matches ? "7" : "99") : "not_an_int");
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("payload", DataType.INTEGER, true)
        );
        for (byte[] parquetData : List.of(allMatchData, partialMatchData)) {
            LimitedBreaker breaker = new LimitedBreaker("late-mat-dense-limit", ByteSizeValue.ofMb(64));
            BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
            Expression eqExpr = new Equals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
            ParquetFormatReader baseReader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(
                new ParquetPushedExpressions(List.of(eqExpr))
            );
            ParquetReaderCounters counters = (ParquetReaderCounters) baseReader.newReadCounters();
            FormatReader reader = baseReader.withDeclaredTypeColumns(Set.of("payload"));

            List<Integer> payloads = new ArrayList<>();
            try (
                CloseableIterator<Page> iter = reader.read(
                    createStorageObject(parquetData),
                    FormatReadContext.builder()
                        .projectedColumns(List.of("id", "payload"))
                        .readSchema(declared)
                        .errorPolicy(ErrorPolicy.STRICT)
                        .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "late_mat_limit.parquet"))
                        .batchSize(batchSize)
                        .rowLimit(rowLimit)
                        .readCounters(counters)
                        .build()
                )
            ) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    try {
                        LongBlock idBlock = page.getBlock(0);
                        IntBlock payloadBlock = page.getBlock(1);
                        for (int pos = 0; pos < page.getPositionCount(); pos++) {
                            assertThat(idBlock.getLong(pos), equalTo(1L));
                            payloads.add(payloadBlock.getInt(pos));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
                assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
            }

            assertThat("rowsEmitted counter matches rowLimit", counters.snapshot().rowsEmitted(), equalTo((long) rowLimit));
            assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
            assertThat("exact rowLimit emitted", payloads.size(), equalTo(rowLimit));
            for (Integer p : payloads) {
                assertThat(p, equalTo(7));
            }
        }
    }

    public void testLateMatStagedFilteredLimitCapsProjectionDecode() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");
        int rowLimit = 10;
        int batchSize = 1024;
        int cutoff = rowLimit * 2 - 1;

        // Stage 0 filters id == 1L before stage 1 casts declared-integer column tag == 5.
        // Rows failing stage 0 carry tag="bad_tag", proving staged predicate evaluation ran.
        // Rows at and past cutoff (19) carry payload="not_an_int", proving projection decode
        // stops at positions[emitCount - 1] + 1 under ErrorPolicy.STRICT.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(batchSize);
            for (int i = 0; i < batchSize; i++) {
                Group g = factory.newGroup();
                boolean inHead = i < cutoff;
                boolean matches = inHead == false || (i % 2 == 0);
                g.add("id", matches ? 1L : 2L);
                g.add("tag", matches ? "5" : "bad_tag");
                g.add("payload", inHead ? (matches ? "7" : "99") : "not_an_int");
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("tag", DataType.INTEGER, true),
            DatasetField.value("payload", DataType.INTEGER, true)
        );
        LimitedBreaker breaker = new LimitedBreaker("late-mat-staged-limit", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Expression idEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        Expression tagEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "tag", DataType.INTEGER),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            null
        );
        ParquetFormatReader baseReader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(idEq, tagEq))
        );
        ParquetReaderCounters counters = (ParquetReaderCounters) baseReader.newReadCounters();
        FormatReader reader = baseReader.withDeclaredTypeColumns(Set.of("tag", "payload"));

        List<Integer> payloads = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "tag", "payload"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "late_mat_staged_limit.parquet"))
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .readCounters(counters)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = page.getBlock(0);
                    IntBlock tagBlock = page.getBlock(1);
                    IntBlock payloadBlock = page.getBlock(2);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        assertThat(idBlock.getLong(pos), equalTo(1L));
                        assertThat(tagBlock.getInt(pos), equalTo(5));
                        payloads.add(payloadBlock.getInt(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
        }

        assertThat("rowsEmitted counter matches rowLimit", counters.snapshot().rowsEmitted(), equalTo((long) rowLimit));
        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat("exact rowLimit emitted", payloads.size(), equalTo(rowLimit));
        for (Integer p : payloads) {
            assertThat(p, equalTo(7));
        }
    }

    public void testLateMatStagedPredicateLimitDoesNotCastPastLimit() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        int rowLimit = 10;
        int batchSize = 1024;

        // First 10 rows match id == 1 and tag == "5". Row 11 (index 10) passes id == 1
        // with tag == "bad_tag"; under STRICT, stage 1 must not cast past rowLimit.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(batchSize);
            for (int i = 0; i < batchSize; i++) {
                Group g = factory.newGroup();
                g.add("id", i <= rowLimit ? 1L : 2L);
                g.add("tag", i < rowLimit ? "5" : "bad_tag");
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("tag", DataType.INTEGER, true)
        );
        LimitedBreaker breaker = new LimitedBreaker("staged-limit-strict", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Expression idEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        Expression tagEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "tag", DataType.INTEGER),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            null
        );
        FormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(idEq, tagEq))
        ).withDeclaredTypeColumns(Set.of("tag"));

        List<Integer> tags = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "tag"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "staged_limit_strict.parquet"))
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = page.getBlock(0);
                    IntBlock tagBlock = page.getBlock(1);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        assertThat(idBlock.getLong(pos), equalTo(1L));
                        tags.add(tagBlock.getInt(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
        }

        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat("exact rowLimit emitted", tags.size(), equalTo(rowLimit));
        for (Integer t : tags) {
            assertThat(t, equalTo(5));
        }
    }

    public void testLateMatExactBudgetSurvivorsCapProjectionDecode() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");
        int rowLimit = 10;
        int batchSize = 1024;
        String pad = "x".repeat(200);

        // Exactly the first 10 rows match id == 1; remaining 1014 rows are rejected and carry
        // distinct ~200-byte strings in projection-only payload. Without capping at
        // rowBudget <= survivorCount, Phase 3 decodes all 1024 rows of payload (> 200 KiB)
        // instead of stopping at row 10 (< 1 KiB).
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(batchSize);
            for (int i = 0; i < batchSize; i++) {
                Group g = factory.newGroup();
                g.add("id", i < rowLimit ? 1L : 2L);
                g.add("payload", i < rowLimit ? "ok" : i + "_" + pad);
                groups.add(g);
            }
            return groups;
        });

        AtomicBoolean inNext = new AtomicBoolean(false);
        AtomicLong chargedInNext = new AtomicLong();
        LimitedBreaker breaker = new LimitedBreaker("exact-budget-proj-cap", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (inNext.get() && bytes > 0) {
                    chargedInNext.addAndGet(bytes);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Expression idEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        FormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(new ParquetPushedExpressions(List.of(idEq)));

        List<String> payloads = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(batchSize).rowLimit(rowLimit).build()
            )
        ) {
            while (iter.hasNext()) {
                inNext.set(true);
                Page page;
                try {
                    page = iter.next();
                } finally {
                    inNext.set(false);
                }
                try {
                    LongBlock idBlock = page.getBlock(0);
                    BytesRefBlock payloadBlock = page.getBlock(1);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        assertThat(idBlock.getLong(pos), equalTo(1L));
                        payloadBlock.getBytesRef(pos, scratch);
                        payloads.add(scratch.utf8ToString());
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
        }

        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat("exact rowLimit emitted", payloads.size(), equalTo(rowLimit));
        for (String p : payloads) {
            assertThat(p, equalTo("ok"));
        }
        // 10 matching rows (<< 64 KiB) vs decoding all 1,024 rows (~1,014 * 200 B > 200 KiB).
        assertTrue(
            "expected projection decode capped at 10 rows, but charged " + chargedInNext.get() + " bytes",
            chargedInNext.get() < 64L * 1024L
        );
    }

    public void testBaselineSkipRowRowLimitDoesNotChargePastLimit() throws Exception {
        assertSkipRowLimitDoesNotChargePastLimit(false);
    }

    public void testOptimizedStandardSkipRowRowLimitDoesNotChargePastLimit() throws Exception {
        assertSkipRowLimitDoesNotChargePastLimit(true);
    }

    private void assertSkipRowLimitDoesNotChargePastLimit(boolean optimized) throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("bad_int")
            .named("test_schema");
        // Five clean rows followed by two malformed casts; max_errors=1 must succeed for LIMIT 5.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(7);
            for (int i = 0; i < 7; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("bad_int", i < 5 ? String.valueOf(i + 1) : "bad_" + i);
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("bad_int", DataType.INTEGER, true)
        );
        ErrorPolicy policy = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1L, 0.0, false);
        LimitedBreaker breaker = new LimitedBreaker("skip-row-limit-boundary", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        FormatReader reader = new ParquetFormatReader(trackingFactory, optimized).withDeclaredTypeColumns(Set.of("bad_int"));

        List<Integer> values = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "bad_int"))
                    .readSchema(declared)
                    .errorPolicy(policy)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(policy, "skip_row_max_errors.parquet"))
                    .informationalWarningSink(w -> {})
                    .batchSize(64)
                    .rowLimit(5)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    IntBlock badIntBlock = page.getBlock(1);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        values.add(badIntBlock.getInt(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
        }

        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat(values, equalTo(List.of(1, 2, 3, 4, 5)));
    }

    public void testStagedPredicateRowLimitDecodesFullBatches() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        int totalRows = 20_000;
        int batchSize = 4096;
        int rowLimit = 10;
        int matchStart = 19_980;
        int matchEnd = matchStart + rowLimit;
        long needle = 999L;
        int expectedBatches = (totalRows + batchSize - 1) / batchSize;

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                boolean inWindow = i >= matchStart && i <= matchEnd;
                g.add("id", inWindow ? needle : (long) i);
                g.add("tag", i == matchEnd ? "bad_tag" : "5");
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("tag", DataType.INTEGER, true)
        );
        Expression idEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new Literal(Source.EMPTY, needle, DataType.LONG),
            null
        );
        Expression tagEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "tag", DataType.INTEGER),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            null
        );
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(idEq, tagEq))
        ).withDeclaredTypeColumns(Set.of("tag"));

        int batches = 0;
        int rows = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "tag"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "staged_full_batch.parquet"))
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    rows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat("emitted rowLimit", rows, equalTo(rowLimit));
        assertThat("staged predicate LIMIT must decode full batchSize batches", batches, equalTo(expectedBatches));
    }

    public void testFallibleCastPredicateRowLimitDecodesFullBatches() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        int totalRows = 20_000;
        int batchSize = 4096;
        int rowLimit = 10;
        int matchStart = 19_980;
        int matchEnd = matchStart + rowLimit;
        int expectedBatches = (totalRows + batchSize - 1) / batchSize;

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                String tag = i == matchEnd ? "bad_tag" : (i >= matchStart && i < matchEnd ? "777" : "1");
                g.add("tag", tag);
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(DatasetField.value("tag", DataType.INTEGER, true));
        Expression tagEq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "tag", DataType.INTEGER),
            new Literal(Source.EMPTY, 777, DataType.INTEGER),
            null
        );
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(new ParquetPushedExpressions(List.of(tagEq)))
            .withDeclaredTypeColumns(Set.of("tag"));

        int batches = 0;
        int rows = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("tag"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "fallible_full_batch.parquet"))
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    rows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat("emitted rowLimit", rows, equalTo(rowLimit));
        assertThat("fallible-cast predicate LIMIT must decode full batchSize batches", batches, equalTo(expectedBatches));
    }

    public void testStrictKeywordDatetimePredicateDefersErrorPastLimit() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .named("test_schema");
        int totalRows = 20_000;
        int batchSize = 4096;
        int rowLimit = 10;
        int matchStart = 19_980;
        int matchEnd = matchStart + rowLimit;
        int expectedBatches = (totalRows + batchSize - 1) / batchSize;

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                String ts = i == matchEnd
                    ? "not-a-date"
                    : (i >= matchStart && i < matchEnd ? "2021-01-01T00:00:00Z" : "2019-01-01T00:00:00Z");
                g.add("ts", ts);
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(DatasetField.value("ts", DataType.DATETIME, true));
        long thresholdMillis = Instant.parse("2020-01-01T00:00:00Z").toEpochMilli();
        Expression tsGt = new GreaterThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME),
            new Literal(Source.EMPTY, thresholdMillis, DataType.DATETIME),
            null
        );
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(new ParquetPushedExpressions(List.of(tsGt)))
            .withDeclaredTypeColumns(Set.of("ts"));

        int batches = 0;
        int rows = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("ts"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "strict_datetime_limit.parquet"))
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    rows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat("emitted rowLimit", rows, equalTo(rowLimit));
        assertThat("keyword->datetime predicate LIMIT must decode full batchSize batches", batches, equalTo(expectedBatches));

        // Bad date before the 10th match must still throw under STRICT.
        byte[] badBeforeLimit = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(20);
            for (int i = 0; i < 20; i++) {
                Group g = factory.newGroup();
                String ts = i == 5 ? "not-a-date" : "2021-01-01T00:00:00Z";
                g.add("ts", ts);
                groups.add(g);
            }
            return groups;
        });
        expectThrows(RuntimeException.class, () -> {
            try (
                CloseableIterator<Page> iter = reader.read(
                    createStorageObject(badBeforeLimit),
                    FormatReadContext.builder()
                        .projectedColumns(List.of("ts"))
                        .readSchema(declared)
                        .errorPolicy(ErrorPolicy.STRICT)
                        .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "strict_datetime_fail.parquet"))
                        .batchSize(batchSize)
                        .rowLimit(rowLimit)
                        .build()
                )
            ) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        });
    }

    public void testSkipRowRowLimitDecodesFullBatches() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("bad_int")
            .named("test_schema");
        int totalRows = 20_000;
        int batchSize = 4096;
        int rowLimit = 10;
        int validStart = totalRows - rowLimit;
        int expectedBatches = (totalRows + batchSize - 1) / batchSize;

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("bad_int", i >= validStart ? String.valueOf(i - validStart + 1) : "bad");
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("bad_int", DataType.INTEGER, true)
        );
        ErrorPolicy policy = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, totalRows, 0.0, false);
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("bad_int"));

        int batches = 0;
        List<Integer> values = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "bad_int"))
                    .readSchema(declared)
                    .errorPolicy(policy)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(policy, "skip_row_full_batch.parquet"))
                    .informationalWarningSink(w -> {})
                    .batchSize(batchSize)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    batches++;
                    IntBlock badIntBlock = page.getBlock(1);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        values.add(badIntBlock.getInt(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat(values, equalTo(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)));
        assertThat("skip_row LIMIT must decode full batchSize batches", batches, equalTo(expectedBatches));
    }

    public void testLateMatStrictIsNullDoesNotMatchDeferredCastFailure() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("test_schema");
        int rowLimit = 10;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(12);
            for (int i = 0; i < 12; i++) {
                Group g = factory.newGroup();
                if (i == rowLimit) {
                    g.add("tag", "bad_tag");
                }
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(DatasetField.value("tag", DataType.INTEGER, true));
        Expression tagIsNull = new IsNull(Source.EMPTY, new ReferenceAttribute(Source.EMPTY, "tag", DataType.INTEGER));
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(new ParquetPushedExpressions(List.of(tagIsNull)))
            .withDeclaredTypeColumns(Set.of("tag"));

        int rows = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("tag"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "strict_is_null.parquet"))
                    .batchSize(64)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    rows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat(rows, equalTo(rowLimit));

        // Same query with bad_tag at row 5 (before the 10th survivor) must still throw.
        byte[] badBeforeLimit = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(12);
            for (int i = 0; i < 12; i++) {
                Group g = factory.newGroup();
                if (i == 5) {
                    g.add("tag", "bad_tag");
                }
                groups.add(g);
            }
            return groups;
        });
        expectThrows(RuntimeException.class, () -> {
            try (
                CloseableIterator<Page> iter = reader.read(
                    createStorageObject(badBeforeLimit),
                    FormatReadContext.builder()
                        .projectedColumns(List.of("tag"))
                        .readSchema(declared)
                        .errorPolicy(ErrorPolicy.STRICT)
                        .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "strict_is_null_fail.parquet"))
                        .batchSize(64)
                        .rowLimit(rowLimit)
                        .build()
                )
            ) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        });
    }

    public void testBaselineSkipRowRowLimitTruncatesFullBatch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("bad_int")
            .named("test_schema");
        int totalRows = 100;
        int badPrefix = 3;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("bad_int", i < badPrefix ? "not_a_number" : String.valueOf(i));
                groups.add(g);
            }
            return groups;
        });

        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("bad_int", DataType.INTEGER, true)
        );
        LimitedBreaker breaker = new LimitedBreaker("baseline-skip-row-limit", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        FormatReader reader = new ParquetFormatReader(trackingFactory, false).withDeclaredTypeColumns(Set.of("bad_int"));
        int rowLimit = 5;

        List<Long> ids = new ArrayList<>();
        List<Integer> parsed = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "bad_int"))
                    .readSchema(declared)
                    .errorPolicy(ErrorPolicy.LENIENT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.LENIENT, "skip_row_limit.parquet"))
                    .informationalWarningSink(w -> {})
                    .batchSize(64)
                    .rowLimit(rowLimit)
                    .build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = page.getBlock(0);
                    IntBlock badIntBlock = page.getBlock(1);
                    for (int pos = 0; pos < page.getPositionCount(); pos++) {
                        ids.add(idBlock.getLong(pos));
                        parsed.add(badIntBlock.getInt(pos));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertFalse("iterator must stop once rowLimit is reached", iter.hasNext());
        }

        assertThat("breaker must return to 0 after close", breaker.getUsed(), equalTo(0L));
        assertThat(ids, equalTo(List.of(3L, 4L, 5L, 6L, 7L)));
        assertThat(parsed, equalTo(List.of(3, 4, 5, 6, 7)));
    }

    public void testFilteredRowLimitZeroReturnsEmpty() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Group g = factory.newGroup();
                g.add("id", 42L);
                groups.add(g);
            }
            return groups;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression eqExpr = new Equals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 42L, DataType.LONG), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(eqExpr))
        );

        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(64).rowLimit(0).build()
            )
        ) {
            assertFalse("rowLimit=0 must emit no pages", iter.hasNext());
        }
    }

    private byte[] createParquetFile(MessageType schema, GroupCreator groupCreator) throws IOException {
        return createParquetFile(schema, ParquetWriter.DEFAULT_BLOCK_SIZE, groupCreator);
    }

    private byte[] createParquetFile(MessageType schema, long rowGroupSize, GroupCreator groupCreator) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        List<Group> groups = groupCreator.create(groupFactory);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private static OutputFile createOutputFile(ByteArrayOutputStream outputStream) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return createPositionOutputStream(outputStream);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return createPositionOutputStream(outputStream);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://test.parquet";
            }
        };
    }

    private static PositionOutputStream createPositionOutputStream(ByteArrayOutputStream outputStream) {
        return new PositionOutputStream() {
            @Override
            public long getPos() {
                return outputStream.size();
            }

            @Override
            public void write(int b) {
                outputStream.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                outputStream.write(b, off, len);
            }
        };
    }

    private StorageObject createStorageObject(byte[] data) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://test.parquet");
            }
        };
    }
}
