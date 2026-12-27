/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.junit.After;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Parquet files and hand-built pages of one list of structs, {@code items}, for tests that read below the reader. */
public abstract class ListReadTestCase extends ESTestCase {

    static final String FILE = "memory://items.parquet";
    static final String TAGS = "optional group tags (LIST) { repeated group list { optional binary element (STRING); } }";

    /** Levels of an optional field in an optional element of an optional list. */
    static final int NULL_LIST = 0;
    static final int EMPTY_LIST = 1;
    static final int NULL_ELEMENT = 2;
    static final int NULL_FIELD = 3;
    static final int VALUE = 4;

    final CircuitBreaker breaker = new LimitedBreaker("list-read", ByteSizeValue.ofMb(64));
    final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    final List<String> warnings = new ArrayList<>();

    @After
    public void assertNothingLeaked() {
        assertEquals("everything must be released", 0, breaker.getUsed());
    }

    record File(MessageType schema, byte[] data) {}

    <T> T onRowGroup(byte[] file, CheckedFunction<PageReadStore, T, IOException> use) throws IOException {
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    ExpansionPlanTests.storageObject(file),
                    FooterByteCache.fromSettings(Settings.EMPTY),
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            assertEquals(1, reader.getRowGroups().size());
            return use.apply(reader.readNextRowGroup());
        }
    }

    // ---- Hand-built pages of the children x and y ----

    /** x is the reference: both are longs, and it comes first. */
    static ExpansionPlan plan() {
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x; optional int64 y;"));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request(value("x", DataType.LONG), value("y", DataType.LONG)), FILE).plan();
        assertSame(plan.fields().get(0).info(), plan.reference());
        return plan;
    }

    static int[] reps(int... levels) {
        return levels;
    }

    static int[] defs(int... levels) {
        return levels;
    }

    static PageReader pages(DataPage... pages) {
        return new FakePages(List.of(pages));
    }

    static DataPage page(int[] reps, int[] defs, long firstValue) {
        return randomBoolean() ? v1(reps, defs, firstValue) : v2(reps, defs, firstValue);
    }

    /** A page whose values count up from {@code firstValue}. */
    static DataPageV1 v1(int[] reps, int[] defs, long firstValue) {
        return v1(reps, 1, defs, firstValue);
    }

    static DataPageV1 v1(int[] reps, int repWidth, int[] defs, long firstValue) {
        return v1(reps, repWidth, defs, 3, VALUE, statistics(), firstValue);
    }

    /** A page of {@code leaf}, a column of longs of any schema: levels as wide as it needs, and a value where it has one. */
    static DataPageV1 v1(ColumnDescriptor leaf, int[] reps, int[] defs, long firstValue) {
        return v1(
            reps,
            BytesUtils.getWidthFromMaxInt(leaf.getMaxRepetitionLevel()),
            defs,
            BytesUtils.getWidthFromMaxInt(leaf.getMaxDefinitionLevel()),
            leaf.getMaxDefinitionLevel(),
            Statistics.createStats(leaf.getPrimitiveType()),
            firstValue
        );
    }

    private static DataPageV1 v1(int[] reps, int repWidth, int[] defs, int defWidth, int valueDef, Statistics<?> stats, long firstValue) {
        try {
            BytesInput r = levels(reps, repWidth);
            BytesInput d = levels(defs, defWidth);
            BytesInput bytes = BytesInput.copy(
                BytesInput.concat(
                    BytesInput.fromInt((int) r.size()),
                    r,
                    BytesInput.fromInt((int) d.size()),
                    d,
                    values(defs, valueDef, firstValue)
                )
            );
            int size = (int) bytes.size();
            int rows = (int) Arrays.stream(reps).filter(rep -> rep == 0).count();
            // Says where its first row is, as a file with page indexes does. That is no position among entries.
            return new DataPageV1(bytes, reps.length, size, 50, rows, stats, Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    static DataPage v2(int[] reps, int[] defs, long firstValue) {
        try {
            int rows = (int) Arrays.stream(reps).filter(rep -> rep == 0).count();
            int nulls = (int) Arrays.stream(defs).filter(d -> d < VALUE).count();
            return DataPageV2.uncompressed(
                rows,
                nulls,
                reps.length,
                50,
                levels(reps, 1),
                levels(defs, 3),
                Encoding.PLAIN,
                values(defs, firstValue),
                statistics()
            );
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    static Statistics<?> statistics() {
        return Statistics.createStats(plan().reference().descriptor().getPrimitiveType());
    }

    static BytesInput levels(int[] levels, int bitWidth) throws IOException {
        try (RunLengthBitPackingHybridEncoder encoder = new RunLengthBitPackingHybridEncoder(bitWidth, 64, 1024, allocator())) {
            for (int level : levels) {
                encoder.writeInt(level);
            }
            return BytesInput.copy(encoder.toBytes());
        }
    }

    static BytesInput values(int[] defs, long firstValue) throws IOException {
        return values(defs, VALUE, firstValue);
    }

    /** @param valueDef the definition level of an entry that has a value */
    static BytesInput values(int[] defs, int valueDef, long firstValue) throws IOException {
        try (PlainValuesWriter writer = new PlainValuesWriter(64, 1024, allocator())) {
            for (int def : defs) {
                if (def == valueDef) {
                    writer.writeLong(firstValue++);
                }
            }
            return BytesInput.copy(writer.getBytes());
        }
    }

    static HeapByteBufferAllocator allocator() {
        return HeapByteBufferAllocator.getInstance();
    }

    /** Pages of a column that says it has {@code total} entries in the row group, whatever its pages hold. */
    static PageReader pagesSaying(long total, DataPage... pages) {
        return new FakePages(total, List.of(pages));
    }

    static final class FakePages implements PageReader {
        private final long total;
        private final List<DataPage> pages;

        FakePages(List<DataPage> pages) {
            this(pages.stream().mapToLong(DataPage::getValueCount).sum(), pages);
        }

        FakePages(long total, List<DataPage> pages) {
            this.total = total;
            this.pages = new ArrayList<>(pages);
        }

        @Override
        public DictionaryPage readDictionaryPage() {
            return null;
        }

        @Override
        public long getTotalValueCount() {
            return total;
        }

        @Override
        public DataPage readPage() {
            return pages.isEmpty() ? null : pages.remove(0);
        }
    }

    // ---- Files ----

    /** A message with an optional {@code items} list whose optional elements hold {@code fields}. */
    static String items(String fields) {
        return "message m { optional group items (LIST) { repeated group list { optional group element { " + fields + " } } } }";
    }

    static File file(String fields, Object... rows) throws IOException {
        return file(MessageTypeParser.parseMessageType(items(fields)), rows);
    }

    static File file(MessageType schema, Object... rows) throws IOException {
        WriterVersion version = randomFrom(WriterVersion.values());
        int pageSize = randomFrom(64, 512, 1 << 20);
        return new File(schema, write(schema, version, randomBoolean(), pageSize, randomFrom(128, 1 << 20), groups(schema, rows)));
    }

    /**
     * One row per entry of {@code rows}: {@code null} is a null list, otherwise a list of elements, each {@code null} for a
     * null element or a map of its fields, where a list value is a list of strings and a map value is a struct.
     */
    static List<Group> groups(MessageType schema, Object... rows) {
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        List<Group> written = new ArrayList<>();
        for (Object row : rows) {
            Group group = groups.newGroup();
            if (row != null) {
                Group items = group.addGroup("items");
                for (Object element : (List<?>) row) {
                    Group entry = items.addGroup(0);
                    if (element != null) {
                        // In the two-level layout the repeated group is the element.
                        Group fields = entry.getType().containsField("element") ? entry.addGroup("element") : entry;
                        ((Map<?, ?>) element).forEach((name, value) -> append(fields, (String) name, value));
                    }
                }
            }
            written.add(group);
        }
        return written;
    }

    static byte[] write(MessageType schema, WriterVersion version, boolean dictionary, int pageSize, int dictionarySize, List<Group> rows)
        throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withPageSize(pageSize)
                .withDictionaryPageSize(dictionarySize)
                .withDictionaryEncoding(dictionary)
                .withWriterVersion(version)
                .build()
        ) {
            for (Group row : rows) {
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    static void append(Group group, String name, Object value) {
        switch (value) {
            case Integer i -> group.append(name, i);
            case Long l -> group.append(name, l);
            case Float f -> group.append(name, f);
            case Double d -> group.append(name, d);
            case Boolean b -> group.append(name, b);
            case String s -> group.append(name, s);
            case Binary b -> group.append(name, b);
            case NanoTime t -> group.append(name, t);
            case List<?> list -> {
                Group inner = group.addGroup(name);
                list.forEach(v -> inner.addGroup("list").append("element", (String) v));
            }
            case Map<?, ?> struct -> {
                Group inner = group.addGroup(name);
                struct.forEach((field, v) -> append(inner, (String) field, v));
            }
            default -> throw new AssertionError(value);
        }
    }

    /** The {@code items} list pruned to the given children, each named by its path below the element. */
    static ExpansionRequest request(DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return ExpansionRequest.ofChain(DatasetField.list("items", true, DatasetField.struct("element", true, byName)));
    }

    static DatasetField value(String name, DataType type) {
        return DatasetField.value(name, type, true);
    }

    static List<Object> values(Block block) {
        List<Object> values = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            values.add(value(block, p));
        }
        return values;
    }

    static Object value(Block block, int position) {
        Object value = BlockUtils.toJavaObject(block, position);
        return value instanceof BytesRef bytes ? bytes.utf8ToString() : value;
    }
}
