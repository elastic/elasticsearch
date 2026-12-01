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
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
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
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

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
        List<Page> pages = collectPagesStrict(reader.read(storageObject, FormatReadContext.of(null, 1024)));

        int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("all rows should be eliminated", totalRows, equalTo(0));
        assertThat("fully filtered late-mat must not emit 0-row pages", pages.size(), equalTo(0));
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
        return readAllPages(reader, storageObject, projection, 1024);
    }

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject storageObject, List<String> projection, int batchSize)
        throws IOException {
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(projection, batchSize))) {
            return collectPages(iter);
        }
    }

    private List<Page> collectPages(CloseableIterator<Page> iter) {
        List<Page> pages = new ArrayList<>();
        while (iter.hasNext()) {
            Page page = iter.next();
            if (page.getPositionCount() == 0) {
                page.releaseBlocks();
                continue;
            }
            pages.add(page);
        }
        return pages;
    }

    /** Fail if the iterator emits a 0-row page. Filter skip_row leftovers must not surface as empty pages. */
    private List<Page> collectPagesStrict(CloseableIterator<Page> iter) throws IOException {
        List<Page> pages = new ArrayList<>();
        try (iter) {
            while (iter.hasNext()) {
                Page page = iter.next();
                if (page.getPositionCount() == 0) {
                    page.releaseBlocks();
                    fail("iterator emitted a 0-row page");
                }
                pages.add(page);
            }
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
     * all-null crash on this reader path. The evaluator never receives a null block for the column: no block is
     * registered under that name at all, so {@code evaluateExpression} bails to the conservative
     * "all rows survive" sentinel and the reader emits every row. The predicate is
     * {@code Pushability.RECHECK}, so {@code FilterExec} applies it downstream and the query answer
     * is still correct - just decided above the reader rather than inside it.
     *
     * <p>The crash needs a column that IS in the schema and whose batch decodes entirely null -
     * see {@link #testKeywordFilterOverAlternatingAllNullBatches}. Behaviour here is identical
     * before and after the fix; this test exists so that stays true.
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
        assertThat("the reader defers to FilterExec via the all-survive sentinel", rows, equalTo(200));
    }

    /**
     * Spread ~1% filter ({@code keep == 1} every 100th row) over 100k rows, {@code batchSize=1000}.
     * Each decode keeps 10 rows ({@code < minPage=500}), so fill gathers 50 windows into a
     * 500-row page: the first {@link OptimizedParquetColumnIterator#MAX_UNCOMPACTED_FILL_WINDOWS}
     * windows held at full width, the rest compacted on arrival. Non-tail pages must be
     * {@code >= minPage}; no 0-row filter pages; no page reaches {@code 1.5 * batchSize}.
     */
    public void testLateMaterializationSpreadSelectivityFillsMinPage() throws Exception {
        int totalRows = 100_000;
        int batchSize = 1000;
        int minPage = batchSize / 2;
        byte[] parquetData = createSpreadKeepFile(totalRows);
        int expectedSurvivors = totalRows / 100;

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages = readAllPages(reader, createStorageObject(parquetData), List.of("id", "keep", "label"), batchSize);

        int total = 0;
        for (int i = 0; i < pages.size(); i++) {
            int n = pages.get(i).getPositionCount();
            assertThat("filter pages must not be empty", n, greaterThan(0));
            boolean last = i == pages.size() - 1;
            if (last == false) {
                assertThat("non-tail page must reach minPage", n, greaterThanOrEqualTo(minPage));
            }
            assertThat("whole windows only: page stays under 1.5x batchSize", n, lessThan(batchSize + batchSize / 2));
            total += n;
        }
        assertThat("survivor count", total, equalTo(expectedSurvivors));
        assertThat(
            "fill must pack into more than one-row-per-window pages",
            pages.size(),
            lessThanOrEqualTo(expectedSurvivors / minPage + 1)
        );
    }

    public void testLateMaterializationLimitCountsSurvivorsNotSourceRows() throws Exception {
        byte[] parquetData = createSpreadKeepFile(20_000);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().batchSize(1000).rowLimit(10).build()
            )
        ) {
            pages = collectPages(iter);
        }
        int total = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("LIMIT caps emitted survivors", total, equalTo(10));
        assertThat("selective LIMIT must not emit one page per source window", pages.size(), lessThanOrEqualTo(2));
    }

    /**
     * LIMIT 1 must not decode later matching rows. The first survivor is a valid declared-long;
     * the second is unparseable. fail_fast would abort if projection decoded the whole window.
     */
    public void testLateMaterializationLimitDoesNotFailFastOnUnemittedSurvivors() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("val")
            .named("limit_failfast");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            groups.add(factory.newGroup().append("keep", 1L).append("val", "41"));
            groups.add(factory.newGroup().append("keep", 1L).append("val", "not_a_long"));
            for (int i = 0; i < 50; i++) {
                groups.add(factory.newGroup().append("keep", 0L).append("val", "0"));
            }
            return groups;
        });
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of("val"));
        List<Attribute> readSchema = List.of(
            new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "val", DataType.LONG)
        );
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder()
                    .projectedColumns(List.of("keep", "val"))
                    .batchSize(100)
                    .rowLimit(1)
                    .readSchema(readSchema)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .build()
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            try {
                assertThat(page.getPositionCount(), equalTo(1));
                LongBlock val = (LongBlock) page.getBlock(1);
                assertThat(val.getLong(0), equalTo(41L));
            } finally {
                page.releaseBlocks();
            }
            assertFalse("LIMIT 1 must exhaust after the first valid survivor", iter.hasNext());
        }
    }

    /**
     * A selective filter on a wide plain-string predicate column: one 1000-row window of 2 KiB
     * values is past {@link OptimizedParquetColumnIterator#MAX_UNCOMPACTED_FILL_BYTES}, so every
     * window is compacted on arrival instead of held at full width, which the row cap alone (four
     * windows) would allow. Pages are still gathered from several windows, with the right rows,
     * and the breaker returns to zero.
     */
    public void testLateMaterializationWidePredicateCompactedPastByteBound() throws Exception {
        int rows = 5_000;
        int batchSize = 1000;
        String wide = "w".repeat(2048);
        long windowBytes = (long) batchSize * wide.length();
        assertThat(windowBytes, greaterThan(OptimizedParquetColumnIterator.MAX_UNCOMPACTED_FILL_BYTES));
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("wide_predicate");
        // No dictionary: an ordinal block counts only its ordinals against the bound.
        byte[] parquetData = createParquetFile(schema, false, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("name", i % 50 == 0 ? "match" : wide + i));
            }
            return groups;
        });
        ReferenceAttribute nameAttr = new ReferenceAttribute(Source.EMPTY, "name", DataType.KEYWORD);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, nameAttr, new Literal(Source.EMPTY, new BytesRef("match"), DataType.KEYWORD), null))
        );
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(256));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed);
        CloseableIterator<Page> iter = reader.read(createStorageObject(parquetData), FormatReadContext.of(null, batchSize));
        OptimizedParquetColumnIterator opci = (OptimizedParquetColumnIterator) iter;
        List<Page> pages = collectPagesStrict(iter);
        assertThat("each of the 5 windows is past the byte bound", opci.windowsCompactedForBytes(), equalTo(5L));
        try {
            List<Long> ids = new ArrayList<>();
            int largestPage = 0;
            for (Page page : pages) {
                largestPage = Math.max(largestPage, page.getPositionCount());
                LongBlock idBlock = page.getBlock(0);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    ids.add(idBlock.getLong(p));
                }
            }
            List<Long> expected = new ArrayList<>();
            for (long i = 0; i < rows; i += 50) {
                expected.add(i);
            }
            assertEquals(expected, ids);
            assertThat("pages are still gathered from several 20-survivor windows", largestPage, greaterThan(20));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A hard cancel must be observed between late-materialization decode windows: a fill that finds
     * few survivors would otherwise decode the rest of the row group before returning. The signal
     * turns true on the fourth poll after the first page, so three one-survivor windows are already
     * accumulated (held at full source width) when the fill throws, and must be released.
     */
    public void testLateMaterializationFillObservesCancellationBetweenWindows() throws Exception {
        int batchSize = 100;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("fill_cancel");
        // The first window's 60 survivors make a page on their own; every later window has one
        // survivor, so the next page needs many windows.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(5_000);
            for (int i = 0; i < 5_000; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("keep", i < 60 || i % 100 == 0 ? 1L : 0L));
            }
            return groups;
        });
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed);
        AtomicBoolean armed = new AtomicBoolean();
        AtomicInteger pollsAfterArming = new AtomicInteger();
        StorageRetryCancellation.runWithCancellation(() -> armed.get() && pollsAfterArming.incrementAndGet() > 3, () -> {
            try (
                CloseableIterator<Page> iter = reader.read(
                    createStorageObject(parquetData),
                    FormatReadContext.builder().batchSize(batchSize).build()
                )
            ) {
                Page page = iter.next();
                try {
                    assertThat(page.getPositionCount(), equalTo(60));
                } finally {
                    page.releaseBlocks();
                }
                armed.set(true);
                expectThrows(TaskCancelledException.class, iter::hasNext);
                assertThat("cancelled on the fourth window, after three were accumulated", pollsAfterArming.get(), equalTo(4));
            }
        });
        assertThat("cancelled fill must release what it decoded", breaker.getUsed(), equalTo(0L));
    }

    /**
     * After LIMIT fills from a prefix of a still-open row group, a second {@code next()}
     * without {@code hasNext()} must throw {@link NoSuchElementException} rather than spin:
     * LIMIT caps the window decode to the remaining budget, and the source rows it leaves unread
     * must not look like buffered data.
     */
    public void testLateMaterializationNextAfterLimitThrowsRatherThanHangs() throws Exception {
        int batchSize = 100;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("limit_next_hang");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(500);
            for (int i = 0; i < 500; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("keep", i % 2 == 0 ? 1L : 0L));
            }
            return groups;
        });
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().batchSize(batchSize).rowLimit(1).build()
            )
        ) {
            Page page = iter.next();
            try {
                assertThat(page.getPositionCount(), equalTo(1));
            } finally {
                page.releaseBlocks();
            }
            expectThrows(NoSuchElementException.class, iter::next);
        }
    }

    /**
     * 400 then 700 survivors across two {@code batchSize=1000} windows: the first window is below
     * minPage so fill continues; the second is added whole, so the page overshoots batchSize to
     * 1100 rows rather than splitting the window.
     */
    public void testLateMaterializationDoesNotSplitWindows() throws Exception {
        int batchSize = 1000;
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(keepEqualsOne());
        List<Page> pages = collectPagesStrict(
            reader.read(createStorageObject(clusteredKeepFile()), FormatReadContext.builder().batchSize(batchSize).build())
        );
        try {
            assertThat("whole windows: one page", pages.size(), equalTo(1));
            Page page = pages.get(0);
            assertThat("400 + 700 survivors", page.getPositionCount(), equalTo(1100));
            assertThat(page.getPositionCount(), lessThan(batchSize + batchSize / 2));
            LongBlock ids = page.getBlock(0);
            for (int i = 0; i < page.getPositionCount(); i++) {
                long expected = i < 400 ? i : 1000 + (i - 400);
                assertThat("row " + i, ids.getLong(i), equalTo(expected));
            }
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Same clustered windows as {@link #testLateMaterializationDoesNotSplitWindows} with LIMIT 500:
     * the second window's decode is capped to the remaining 100 rows, so LIMIT is exact without a split.
     */
    public void testLateMaterializationLimitExactAcrossWindows() throws Exception {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(keepEqualsOne());
        List<Page> pages = collectPagesStrict(
            reader.read(createStorageObject(clusteredKeepFile()), FormatReadContext.builder().batchSize(1000).rowLimit(500).build())
        );
        try {
            int total = pages.stream().mapToInt(Page::getPositionCount).sum();
            assertThat(total, equalTo(500));
            assertThat(pages.size(), equalTo(1));
            LongBlock ids = pages.get(0).getBlock(0);
            assertThat("last row is the 100th survivor of the second window", ids.getLong(499), equalTo(1099L));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    private static ParquetPushedExpressions keepEqualsOne() {
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        return new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
    }

    /** 2000 rows; {@code keep == 1} for rows [0, 400) and [1000, 1700). */
    private byte[] clusteredKeepFile() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("clustered_keep");
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(2000);
            for (int i = 0; i < 2000; i++) {
                boolean keep = i < 400 || (i >= 1000 && i < 1700);
                groups.add(factory.newGroup().append("id", (long) i).append("keep", keep ? 1L : 0L));
            }
            return groups;
        });
    }

    /**
     * First {@code batchSize} window is fully filtered; later windows have survivors.
     * Iterator must not emit a 0-row page for the empty window.
     */
    public void testLateMaterializationEmptyFilterWindowsNotEmitted() throws Exception {
        int batchSize = 1000;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("empty_windows");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(3000);
            for (int i = 0; i < 3000; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("keep", i >= 1000 ? 1L : 0L));
            }
            return groups;
        });
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages = collectPagesStrict(
            reader.read(createStorageObject(parquetData), FormatReadContext.builder().batchSize(batchSize).build())
        );
        try {
            int total = pages.stream().mapToInt(Page::getPositionCount).sum();
            assertThat(total, equalTo(2000));
            for (Page page : pages) {
                assertThat(page.getPositionCount(), greaterThan(0));
            }
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    public void testLateMaterializationUnselectivePagesStayNearBatchSize() throws Exception {
        int totalRows = 5_000;
        int batchSize = 1000;
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("unselective_schema");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("label", "item_" + i));
            }
            return groups;
        });
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        // Value in range so stats cannot prove trivial-pass; drops one row.
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new NotEquals(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 2500L, DataType.LONG), null))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages = readAllPages(reader, createStorageObject(parquetData), List.of("id", "label"), batchSize);
        int total = 0;
        for (int i = 0; i < pages.size(); i++) {
            int n = pages.get(i).getPositionCount();
            total += n;
            boolean last = i == pages.size() - 1;
            if (last == false) {
                assertThat("unselective non-tail page stays near batchSize", n, greaterThanOrEqualTo(batchSize - 1));
            }
        }
        assertThat(total, equalTo(totalRows - 1));
    }

    private byte[] createSpreadKeepFile(int totalRows) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("spread_keep_schema");
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(totalRows);
            for (int i = 0; i < totalRows; i++) {
                groups.add(factory.newGroup().append("id", (long) i).append("keep", i % 100 == 0 ? 1L : 0L).append("label", "item_" + i));
            }
            return groups;
        });
    }

    private byte[] createParquetFile(MessageType schema, GroupCreator groupCreator) throws IOException {
        return createParquetFile(schema, true, groupCreator);
    }

    private byte[] createParquetFile(MessageType schema, boolean dictionaryEncoding, GroupCreator groupCreator) throws IOException {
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
                .withDictionaryEncoding(dictionaryEncoding)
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
