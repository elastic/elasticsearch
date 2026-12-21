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
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItems;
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
    private static final Type LABEL = Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("label");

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
     * {@code s} holds a literal {@code "x.y"} (0..999) and, but for the first control shape, {@code x -> y} (1000..1999), both
     * named {@code s.x.y}, in either sibling order. Reads, TopN thresholds and stats must all use the literal field: the other
     * one's page index or stats would drop the only row group. The optimized read falls back to the baseline one, which
     * evaluates no pushed expressions and feeds no deferred extraction: reads that need either are refused.
     */
    public void testAmbiguousDottedNameReadsTheLiteralField() throws IOException {
        Type literal = Types.required(INT32).named("x.y");
        Type nested = Types.requiredGroup().required(INT32).named("y").named("x");
        String name = "s.x.y";
        Expression filter = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, name, DataType.INTEGER),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            null
        );
        for (List<Type> fields : List.of(List.of(literal), List.of(literal, nested), List.of(nested, literal))) {
            MessageType schema = new MessageType("m", new GroupType(Type.Repetition.REQUIRED, "s", fields), LABEL);
            byte[] data = writeInts(schema, (row, i) -> {
                row.append("label", "a" + i);
                Group s = row.addGroup("s");
                if (fields.size() > 1) {
                    s.addGroup("x").append("y", ROWS_PER_GROUP + i);
                }
                s.append("x.y", i);
            });
            for (boolean optimized : new boolean[] { true, false }) {
                ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
                String msg = fields + " optimized=" + optimized;
                assertEquals(msg, range(0, ROWS_PER_GROUP), readInts(reader, data, name));
                if (optimized && fields.size() > 1) {
                    // LessThan is pushed as YES (FilterExec no longer evaluates it), so a nested collision is refused.
                    assertRefused(() -> readInts(pushed(filter, true), data, name));
                } else {
                    List<Integer> filtered = readInts(pushed(filter, optimized), data, name);
                    assertEquals(msg, range(0, 5), filtered.stream().filter(v -> v < 5).toList());
                }
                List<Integer> topN;
                try (DynamicThreshold threshold = ascendingThreshold(name, 9)) {
                    topN = readInts((ParquetFormatReader) reader.withDynamicThreshold(threshold), data, name);
                }
                assertThat(msg, topN, hasItems(range(0, 10).toArray(Integer[]::new)));
                if (optimized && fields.size() == 1) {
                    assertThat(msg, topN.size(), lessThan(ROWS_PER_GROUP));
                }
            }
            SourceStatistics.ColumnStatistics stats = new ParquetFormatReader(blockFactory).metadata(ExpansionPlanTests.storageObject(data))
                .statistics()
                .orElseThrow()
                .columnStatistics()
                .orElseThrow()
                .get(name);
            assertEquals(fields.toString(), ROWS_PER_GROUP - 1, ((Number) stats.maxValue().orElseThrow()).intValue());
            for (RangeAwareFormatReader.SplitRange split : new ParquetFormatReader(blockFactory).discoverSplitRanges(
                ExpansionPlanTests.storageObject(data)
            )) {
                Object max = split.statistics().get(SourceStatisticsSerializer.columnMaxKey(name));
                assertEquals(fields.toString(), ROWS_PER_GROUP - 1, ((Number) max).intValue());
            }
            if (fields.size() > 1) {
                List<String> deferred = List.of(name, ColumnExtractor.ROW_POSITION_COLUMN);
                assertRefused(() -> readInts(new ParquetFormatReader(blockFactory, true), data, deferred, 0));
                // LIKE is pushed as YES: FilterExec no longer evaluates it.
                Expression like = new WildcardLike(
                    Source.EMPTY,
                    new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD),
                    new WildcardPattern("a1*")
                );
                assertRefused(() -> readInts(pushed(like, true), data, name));
                // Reading every column would emit both s.x.y; a filtered COUNT(*) would prune on either.
                assertRefused(() -> readInts(new ParquetFormatReader(blockFactory, true), data, null, 0));
                assertRefused(() -> countRows(pushed(filter, true), data));
                // A filtered COUNT(*) reads every column, even when filtering on another one.
                ReferenceAttribute label = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);
                assertRefused(() -> countRows(pushed(new Equals(Source.EMPTY, label, keyword("a1"), null), true), data));
            }
            assertEquals(fields.toString(), ROWS_PER_GROUP, countRows(new ParquetFormatReader(blockFactory, true), data));
        }
    }

    public void testAmbiguousPathWithExpansionIsRefusedAsDuplicatePath() throws IOException {
        Type literal = Types.required(INT32).named("x.y");
        Type nested = Types.requiredGroup().required(INT32).named("y").named("x");
        MessageType schema = new MessageType("m", new GroupType(Type.Repetition.REQUIRED, "s", List.of(literal, nested)));
        byte[] data = writeInts(schema, (row, i) -> {
            Group s = row.addGroup("s");
            s.addGroup("x").append("y", ROWS_PER_GROUP + i);
            s.append("x.y", i);
        });
        DatasetField expansion = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("k", DatasetField.value("k", DataType.INTEGER, true)))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withExpansion(List.of(expansion));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> readInts(reader, data, List.of("s.x.y", "items.k"), 0)
        );
        assertThat(e.getMessage(), containsString("the file has two columns with that path"));
    }

    public void testInferredProjectionUsesWinningPathType() throws IOException {
        Type literal = Types.required(INT64).named("x.y");
        Type nested = Types.requiredGroup().required(INT32).named("y").named("x");
        MessageType schema = new MessageType("m", new GroupType(Type.Repetition.REQUIRED, "s", List.of(literal, nested)));
        long from = 4_000_000_000L;
        byte[] data = writeInts(schema, (row, i) -> {
            Group s = row.addGroup("s");
            s.append("x.y", from + i);
            s.addGroup("x").append("y", i);
        });
        List<Long> expected = LongStream.range(from, from + ROWS_PER_GROUP).boxed().toList();
        for (boolean optimized : new boolean[] { true, false }) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
            assertEquals(expected, readLongs(reader, data, "s.x.y"));
        }
    }

    private static void assertRefused(ThrowingRunnable read) {
        expectThrows(IllegalArgumentException.class, containsString("the file has two columns with that path"), read);
    }

    /** A LIST {@code tags} next to a scalar literally named {@code tags.list.element}: both keep their stats. */
    public void testListNextToScalarNamedLikeItsLeaf() throws IOException {
        Type tags = Types.requiredList().requiredElement(INT32).named("tags");
        Type literal = Types.required(INT32).named("tags.list.element");
        byte[] data = writeInts(new MessageType("m", tags, literal), (row, i) -> {
            row.addGroup("tags").addGroup("list").append("element", i);
            row.append("tags.list.element", -i);
        });
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        Map<String, SourceStatistics.ColumnStatistics> columns = reader.metadata(ExpansionPlanTests.storageObject(data))
            .statistics()
            .orElseThrow()
            .columnStatistics()
            .orElseThrow();
        assertTrue(columns.containsKey("tags"));
        assertTrue("COUNT(tags) must scan", columns.get("tags").nullCount().isEmpty());
        assertEquals(-ROWS_PER_GROUP + 1, ((Number) columns.get("tags.list.element").minValue().orElseThrow()).intValue());
        for (RangeAwareFormatReader.SplitRange split : reader.discoverSplitRanges(ExpansionPlanTests.storageObject(data))) {
            assertTrue(split.statistics().containsKey(SourceStatisticsSerializer.columnSizeBytesKey("tags")));
            assertEquals(
                -ROWS_PER_GROUP + 1,
                ((Number) split.statistics().get(SourceStatisticsSerializer.columnMinKey("tags.list.element"))).intValue()
            );
        }
    }

    /** {@code a -> b} next to a top-level struct {@code "a.b" -> c}, in either order: {@code a.b} and {@code a.b.c} bind their leaves. */
    public void testDottedTopLevelStructNextToItsPrefix() throws IOException {
        Type a = Types.requiredGroup().required(INT32).named("b").named("a");
        Type ab = Types.requiredGroup().required(INT32).named("c").named("a.b");
        List<Integer> negated = range(0, ROWS_PER_GROUP).stream().map(i -> -i).toList();
        for (List<Type> fields : List.of(List.of(a, ab), List.of(ab, a))) {
            byte[] data = writeInts(new MessageType("m", fields), (row, i) -> {
                row.addGroup("a").append("b", i);
                row.addGroup("a.b").append("c", -i);
            });
            for (boolean optimized : new boolean[] { true, false }) {
                ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
                String msg = fields + " optimized=" + optimized;
                List<String> projection = List.of("a.b", "a.b.c");
                assertEquals(msg, range(0, ROWS_PER_GROUP), readInts(reader, data, projection, 0));
                assertEquals(msg, negated, readInts(reader, data, projection, 1));
            }
        }
    }

    /** A TopN ascending on {@code column} that already holds {@code bound}: rows above it are no longer competitive. */
    private static DynamicThreshold ascendingThreshold(String column, long bound) {
        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
        channel.offer(bound);
        return new DynamicThreshold(column, ElementType.INT, true, false, channel);
    }

    private static List<Integer> range(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    /** One row group of {@link #ROWS_PER_GROUP} rows in 100-row pages, no dictionary. */
    private static byte[] writeInts(MessageType schema, BiConsumer<Group, Integer> fill) throws IOException {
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
                fill.accept(row, i);
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    /** A read with no column, as for {@code COUNT(*)}. */
    private static int countRows(ParquetFormatReader reader, byte[] data) throws IOException {
        int rows = 0;
        try (
            CloseableIterator<Page> it = reader.read(
                ExpansionPlanTests.storageObject(data),
                FormatReadContext.builder().projectedColumns(List.of()).batchSize(1024).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return rows;
    }

    private List<Integer> readInts(ParquetFormatReader reader, byte[] data, String name) throws IOException {
        return readInts(reader, data, List.of(name), 0);
    }

    private List<Long> readLongs(ParquetFormatReader reader, byte[] data, String name) throws IOException {
        return readLongs(reader, data, List.of(name), 0);
    }

    private List<Integer> readInts(ParquetFormatReader reader, byte[] data, List<String> projection, int block) throws IOException {
        List<Integer> values = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.read(
                ExpansionPlanTests.storageObject(data),
                FormatReadContext.builder().projectedColumns(projection).batchSize(1024).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    IntBlock ints = page.getBlock(block);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        values.add(ints.getInt(p));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return values;
    }

    private List<Long> readLongs(ParquetFormatReader reader, byte[] data, List<String> projection, int block) throws IOException {
        List<Long> values = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.read(
                ExpansionPlanTests.storageObject(data),
                FormatReadContext.builder().projectedColumns(projection).batchSize(1024).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    LongBlock longs = page.getBlock(block);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        assertFalse(longs.isNull(p));
                        values.add(longs.getLong(p));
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
