/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.stream.LongStream;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.hamcrest.Matchers.containsString;

/**
 * A read that names a column more than once gives every slot a full block. The iterators read a leaf through one stateful page
 * reader per row group, so a second slot reading it again would get nothing.
 */
public class ParquetDuplicateProjectionTests extends ESTestCase {

    private static final int ROWS = 1000;
    private static final MessageType SCHEMA = Types.buildMessage()
        .required(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("c")
        .required(INT64)
        .named("n")
        .required(INT32)
        .named("i")
        .named("m");
    private static final LessThan N_BELOW_500 = new LessThan(
        Source.EMPTY,
        attribute("n", DataType.LONG),
        new Literal(Source.EMPTY, 500L, DataType.LONG),
        null
    );

    private LimitedBreaker breaker;
    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(256));
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    }

    /** Nothing the reads allocated outlives the test, shared blocks included. */
    @After
    public void assertNoLeak() {
        assertEquals(0L, breaker.getUsed());
    }

    public void testDuplicatedColumnsReadFull() throws IOException {
        byte[] data = write(SCHEMA, (row, r) -> row.append("c", "v" + r).append("n", (long) r).append("i", 2 * r));
        LessThan onI = new LessThan(Source.EMPTY, attribute("i", DataType.INTEGER), new Literal(Source.EMPTY, 600, DataType.INTEGER), null);
        for (boolean optimized : new boolean[] { true, false }) {
            for (LessThan filter : new LessThan[] { null, N_BELOW_500, onI }) {
                ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
                if (filter != null) {
                    reader = reader.withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
                }
                for (List<String> projection : List.of(
                    List.of("c", "c"),
                    List.of("n", "n"),
                    List.of("i", "i"),
                    List.of("c", "n", "c"),
                    List.of("n", "c", "n", "n"),
                    List.of("c", ColumnExtractor.ROW_POSITION_COLUMN, "c"),
                    List.of(ColumnExtractor.ROW_POSITION_COLUMN, "n", ColumnExtractor.ROW_POSITION_COLUMN)
                )) {
                    if (optimized == false && filter != null && projection.contains(ColumnExtractor.ROW_POSITION_COLUMN)) {
                        continue; // the baseline read emits no row position under a record filter
                    }
                    String msg = projection + " optimized=" + optimized + " filter=" + filter;
                    List<String> distinct = projection.stream().distinct().toList();
                    List<List<Object>> expected = read(reader, data, distinct);
                    assertFalse(msg, expected.getFirst().isEmpty());
                    List<List<Object>> actual = read(reader, data, projection);
                    assertEquals(msg, projection.size(), actual.size());
                    for (int slot = 0; slot < projection.size(); slot++) {
                        assertEquals(msg + " slot " + slot, expected.get(distinct.indexOf(projection.get(slot))), actual.get(slot));
                    }
                }
            }
        }
    }

    /** Duplicates leave the optimized iterator unwrapped: its row positions extract the duplicated column's values. */
    public void testDuplicatedColumnsFeedDeferredExtraction() throws IOException {
        byte[] data = write(SCHEMA, (row, r) -> row.append("c", "v" + r).append("n", (long) r).append("i", r));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true);
        if (randomBoolean()) {
            reader = reader.withPushedFilter(new ParquetPushedExpressions(List.of(N_BELOW_500)));
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(List.of("c", ColumnExtractor.ROW_POSITION_COLUMN, "c"))
            .batchSize(1024)
            .build();
        List<List<Object>> columns;
        ColumnExtractor extractor;
        try (CloseableIterator<Page> it = reader.read(ExpansionPlanTests.storageObject(data), ctx)) {
            ColumnExtractorProducer producer = asInstanceOf(ColumnExtractorProducer.class, it);
            producer.setExtractorId(0);
            columns = drain(it);
            extractor = producer.createColumnExtractor(null);
        }
        try (extractor) {
            assertEquals(columns.get(0), columns.get(2));
            long[] positions = columns.get(1).stream().mapToLong(Long.class::cast).toArray();
            try (Block block = extractor.extract("c", positions, blockFactory)) {
                assertEquals(columns.get(0), values(block));
            }
        }
    }

    /** An expanded list's child projected twice. */
    public void testDuplicatedExpandedChild() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .named("id")
            .requiredList()
            .requiredGroupElement()
            .required(INT32)
            .named("k")
            .named("items")
            .named("m");
        byte[] data = write(schema, (row, r) -> {
            row.append("id", (long) r);
            Group list = row.addGroup("items");
            for (int e = 0; e < 2; e++) {
                list.addGroup("list").addGroup("element").append("k", 2 * r + e);
            }
        });
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("k", DatasetField.value("k", DataType.INTEGER, true)))
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withExpansion(List.of(items));
        List<List<Object>> expected = read(reader, data, List.of("id", "items.k"));
        assertEquals(2 * ROWS, expected.getFirst().size());
        List<List<Object>> actual = read(reader, data, List.of("items.k", "id", "items.k"));
        assertEquals(List.of(expected.get(1), expected.get(0), expected.get(1)), actual);
    }

    /**
     * {@code s} holds both a field literally named {@code x.y} and {@code x -> y}, of different types: reading every column
     * would give two {@code s.x.y} attributes bound to one leaf, so both reads refuse it. Reading no column still counts.
     */
    public void testSameNamedAttributesRefuseReadingEveryColumn() throws IOException {
        MessageType schema = new MessageType(
            "m",
            new GroupType(
                Type.Repetition.REQUIRED,
                "s",
                List.of(Types.required(INT64).named("x.y"), Types.requiredGroup().required(INT32).named("y").named("x"))
            )
        );
        byte[] data = write(schema, (row, r) -> {
            Group s = row.addGroup("s");
            s.addGroup("x").append("y", r);
            s.append("x.y", (long) r);
        });
        for (boolean optimized : new boolean[] { true, false }) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
            assertRefused(() -> read(reader, data, null));
            assertEquals(ROWS, countRows(reader, data));
            assertEquals(List.of(LongStream.range(0, ROWS).boxed().map(Object.class::cast).toList()), read(reader, data, List.of("s.x.y")));
        }
    }

    /**
     * A list literally named {@code x.y} next to {@code x -> y}: two {@code s.x.y} attributes of different types, no shared leaf.
     * Reading no column still counts.
     */
    public void testListNamedLikeALeafRefusesReadingEveryColumn() throws IOException {
        MessageType schema = new MessageType(
            "m",
            new GroupType(
                Type.Repetition.REQUIRED,
                "s",
                List.of(
                    Types.requiredList().requiredElement(INT64).named("x.y"),
                    Types.requiredGroup().required(INT32).named("y").named("x")
                )
            )
        );
        byte[] data = write(schema, (row, r) -> {
            Group s = row.addGroup("s");
            s.addGroup("x").append("y", r);
            s.addGroup("x.y").addGroup("list").append("element", (long) r);
        });
        for (boolean optimized : new boolean[] { true, false }) {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
            assertRefused(() -> read(reader, data, null));
            assertEquals(ROWS, countRows(reader, data));
        }
    }

    private static void assertRefused(ThrowingRunnable read) {
        expectThrows(IllegalArgumentException.class, containsString("the file has two columns with that path"), read);
    }

    private static ReferenceAttribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    /** One row group of {@link #ROWS} rows in 100-row pages. */
    private static byte[] write(MessageType schema, BiConsumer<Group, Integer> fill) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(false)
                .withRowGroupRowCountLimit(ROWS)
                .withPageRowCountLimit(100)
                .build()
        ) {
            for (int r = 0; r < ROWS; r++) {
                Group row = groups.newGroup();
                fill.accept(row, r);
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    /** The rows of a read of no column. */
    private static long countRows(ParquetFormatReader reader, byte[] data) throws IOException {
        long rows = 0;
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(List.of()).batchSize(1024).build();
        try (CloseableIterator<Page> it = reader.read(ExpansionPlanTests.storageObject(data), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return rows;
    }

    /** The values of every block, by slot. */
    private static List<List<Object>> read(ParquetFormatReader reader, byte[] data, List<String> projection) throws IOException {
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(projection).batchSize(1024).build();
        try (CloseableIterator<Page> it = reader.read(ExpansionPlanTests.storageObject(data), ctx)) {
            if (projection != null
                && projection.contains(ColumnExtractor.ROW_POSITION_COLUMN)
                && it instanceof ColumnExtractorProducer producer) {
                producer.setExtractorId(0);
            }
            return drain(it);
        }
    }

    /** The values of every block, by slot; checks each block stays live until its page is released, and no longer. */
    private static List<List<Object>> drain(CloseableIterator<Page> it) {
        List<List<Object>> columns = new ArrayList<>();
        while (it.hasNext()) {
            Page page = it.next();
            Block[] blocks = new Block[page.getBlockCount()];
            try {
                for (int b = 0; b < blocks.length; b++) {
                    blocks[b] = page.getBlock(b); // refuses a released block
                    if (columns.size() == b) {
                        columns.add(new ArrayList<>());
                    }
                    columns.get(b).addAll(values(blocks[b]));
                }
            } finally {
                page.releaseBlocks();
            }
            for (Block block : blocks) {
                assertTrue(block.isReleased());
            }
        }
        return columns;
    }

    private static List<Object> values(Block block) {
        List<Object> values = new ArrayList<>(block.getPositionCount());
        for (int p = 0; p < block.getPositionCount(); p++) {
            values.add(BlockUtils.toJavaObject(block, p));
        }
        return values;
    }
}
