/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.lessThan;

/**
 * Struct fields whose own names contain dots, as OTel layouts write attribute keys
 * ({@code attributes: struct<http.request.method: string>}): they are read and pushed down
 * under the dotted name {@code attributes.http.request.method}.
 */
public class ParquetDottedStructLeafTests extends ESTestCase {

    private static final String METHOD = "attributes.http.request.method";
    private static final MessageType SCHEMA = Types.buildMessage()
        .required(INT64)
        .named("id")
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("severity_text")
        .optionalGroup()
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("http.request.method")
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("region")
        .named("attributes")
        .named("otel");
    private static final String[] PREFIXES = { "a", "m", "x" };
    private static final int ROWS_PER_GROUP = 1000;

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /** A sibling column that resolves must not narrow the read schema without the dotted leaf. */
    public void testDottedLeafIsReadNextToOtherColumns() throws IOException {
        byte[] data = write(false);
        for (boolean optimized : new boolean[] { true, false }) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
            for (List<String> projection : List.of(
                List.of("severity_text", METHOD),
                List.of("attributes.region", METHOD),
                List.of(METHOD)
            )) {
                List<String> expected = new ArrayList<>();
                for (String prefix : PREFIXES) {
                    for (int i = 0; i < ROWS_PER_GROUP; i++) {
                        expected.add(method(prefix, i));
                    }
                }
                assertEquals(
                    projection + " optimized=" + optimized,
                    expected,
                    readStrings(reader, data, projection, projection.indexOf(METHOD), null)
                );
            }
        }
    }

    public void testResolveColumnInfoBindsDottedLeaf() {
        ColumnInfo info = ParquetFormatReader.resolveColumnInfo(SCHEMA, METHOD);
        assertNotNull(info);
        assertArrayEquals(new String[] { "attributes", "http.request.method" }, info.descriptor().getPath());
    }

    /** Statistics drop the groups below the bound, the page index the pages of the kept group. */
    public void testStatisticsAndPageIndexPruneOnDottedLeaf() throws IOException {
        byte[] data = write(false);
        ParquetFormatReader reader = pushed(new GreaterThan(Source.EMPTY, method(), keyword("x0994"), null));
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        assertEquals(List.of("x0995", "x0996", "x0997", "x0998", "x0999"), readStrings(reader, data, List.of(METHOD), 0, counters));
        ParquetReaderStatus status = counters.snapshot();
        assertEquals(3L, status.rowGroupsTotal());
        assertEquals(1L, status.rowGroupsKept());
        assertTrue(status.pageIndexUsed());
        assertThat(status.rowsAfterPageIndex(), lessThan(status.rowsInKeptRowGroups()));
    }

    /** {@code m0500x} is inside the middle group's min/max but absent: only the bloom filter can drop that group. */
    public void testBloomFilterPrunesOnDottedLeaf() throws IOException {
        ParquetFormatReader reader = pushed(new Equals(Source.EMPTY, method(), keyword("m0500x"), null));
        ParquetReaderCounters noBloom = (ParquetReaderCounters) reader.newReadCounters();
        assertEquals(List.of(), readStrings(reader, write(false), List.of(METHOD), 0, noBloom));
        assertEquals(1L, noBloom.snapshot().rowGroupsKept());

        ParquetReaderCounters bloom = (ParquetReaderCounters) reader.newReadCounters();
        assertEquals(List.of(), readStrings(reader, write(true), List.of(METHOD), 0, bloom));
        assertEquals(3L, bloom.snapshot().rowGroupsTotal());
        assertEquals(0L, bloom.snapshot().rowGroupsKept());
    }

    /**
     * {@code s} holds both {@code "x.y"} (ascending) and {@code x -> y} (descending), both named {@code s.x.y}. The parquet-mr
     * read filters and reads the literal field; the optimized read, which keys leaves by dotted path, refuses the file.
     */
    public void testAmbiguousDottedNameReadsTheLiteralField() throws IOException {
        MessageType schema = Types.buildMessage()
            .requiredGroup()
            .requiredGroup()
            .required(INT32)
            .named("y")
            .named("x")
            .required(INT32)
            .named("x.y")
            .named("s")
            .named("ambiguous");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(false)
                .withRowGroupRowCountLimit(ROWS_PER_GROUP)
                .withPageRowCountLimit(100)
                .build()
        ) {
            for (int i = 0; i < ROWS_PER_GROUP; i++) {
                Group row = groups.newGroup();
                Group s = row.addGroup("s");
                s.addGroup("x").append("y", ROWS_PER_GROUP - i);
                s.append("x.y", i);
                writer.write(row);
            }
        }
        byte[] data = bytes.toByteArray();
        String name = "s.x.y";
        Expression filter = new GreaterThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, name, DataType.INTEGER),
            new Literal(Source.EMPTY, ROWS_PER_GROUP - 5, DataType.INTEGER),
            null
        );
        // Only the last page (100 rows) of the literal field holds values above 995; rows are rechecked after the read.
        List<Integer> lastPage = new ArrayList<>();
        for (int i = ROWS_PER_GROUP - 100; i < ROWS_PER_GROUP; i++) {
            lastPage.add(i);
        }
        assertEquals(lastPage, readInts(pushed(filter, false), data, name));
        Exception e = expectThrows(IllegalArgumentException.class, () -> readInts(pushed(filter, true), data, name));
        assertThat(e.getMessage(), containsString("Duplicate column [s.x.y]"));
    }

    private List<Integer> readInts(ParquetFormatReader reader, byte[] data, String name) throws IOException {
        List<Integer> values = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.read(
                ExpansionPlanTests.storageObject(data),
                FormatReadContext.builder().projectedColumns(List.of(name)).batchSize(1024).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    IntBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        values.add(block.getInt(p));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return values;
    }

    private ParquetFormatReader pushed(Expression filter) {
        return pushed(filter, true);
    }

    private ParquetFormatReader pushed(Expression filter, boolean optimized) {
        return new ParquetFormatReader(blockFactory, optimized).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
    }

    private static ReferenceAttribute method() {
        return new ReferenceAttribute(Source.EMPTY, METHOD, DataType.KEYWORD);
    }

    private static String method(String prefix, int i) {
        return String.format(Locale.ROOT, "%s%04d", prefix, i);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    /**
     * Three row groups whose methods are {@code a0000..a0999}, {@code m0000..m0999}, {@code x0000..x0999}, in several pages
     * (the writer checks the page size first at row 100). Bloom filters are enabled for every column: parquet-mr names a
     * column for its per-column settings by a dotted string, which cannot spell {@code attributes -> http.request.method}.
     */
    private static byte[] write(boolean bloom) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(new PlainCompressionCodecFactory())
            .withType(SCHEMA)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
            .withDictionaryEncoding(false)
            .withRowGroupSize(16L << 20)
            .withRowGroupRowCountLimit(ROWS_PER_GROUP)
            .withPageRowCountLimit(100)
            .withBloomFilterEnabled(bloom);
        SimpleGroupFactory groups = new SimpleGroupFactory(SCHEMA);
        try (ParquetWriter<Group> writer = builder.build()) {
            long id = 0;
            for (String prefix : PREFIXES) {
                for (int i = 0; i < ROWS_PER_GROUP; i++) {
                    Group row = groups.newGroup().append("id", id++).append("severity_text", "INFO");
                    row.addGroup("attributes").append("http.request.method", method(prefix, i)).append("region", "eu");
                    writer.write(row);
                }
            }
        }
        return bytes.toByteArray();
    }

    private List<String> readStrings(
        ParquetFormatReader reader,
        byte[] data,
        List<String> projection,
        int block,
        ParquetReaderCounters counters
    ) throws IOException {
        FormatReadContext.Builder ctx = FormatReadContext.builder().projectedColumns(projection).batchSize(1024);
        if (counters != null) {
            ctx.readCounters(counters);
        }
        List<String> values = new ArrayList<>();
        try (CloseableIterator<Page> it = reader.read(ExpansionPlanTests.storageObject(data), ctx.build())) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    BytesRefBlock strings = page.getBlock(block);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        values.add(strings.isNull(p) ? null : strings.getBytesRef(p, new BytesRef()).utf8ToString());
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return values;
    }
}
