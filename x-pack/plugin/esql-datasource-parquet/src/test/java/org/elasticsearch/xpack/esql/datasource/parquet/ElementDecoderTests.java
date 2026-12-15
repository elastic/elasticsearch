/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.CompositeBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Plan;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetColumnDecoding.ListColumnReader;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetColumnDecoding.ListCorruptionHandler;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetListCorruptionTests.FakeColumnReader;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;
import org.junit.After;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntFunction;

public class ElementDecoderTests extends ESTestCase {

    private static final String FILE = "memory://elements.parquet";
    private static final String TAGS = "optional group tags (LIST) { repeated group list { optional binary element (STRING); } }";

    private final CircuitBreaker breaker = new LimitedBreaker("element-decoder", ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final List<String> warnings = new ArrayList<>();
    /** Whether every leaf the last {@link #decodeFile} read starts with a dictionary page. */
    private boolean dictionaryLeaves;

    @After
    public void assertNothingLeaked() {
        assertEquals("every block must be released", 0, breaker.getUsed());
    }

    /** One row each of a null list, an empty list, a null entry, {@code {}}, then elements around a null entry. */
    public void testNullListEmptyListNullEntryEmptyStructNullField() {
        int[] reps = { 0, 0, 0, 0, 0, 1, 1, 1 };
        int[] defs = { 0, 1, 2, 3, 4, 2, 3, 4 };
        assertFake("list { optional group element { optional int64 x; } }", reps, defs, "[]", "[]", "[]", "[null]", "[5, null, 7]");
        // A required element, and the two-level form whose repeated group is the element, cannot hold a null entry.
        reps = new int[] { 0, 0, 0, 0, 1 };
        defs = new int[] { 0, 1, 2, 3, 2 };
        assertFake("list { required group element { optional int64 x; } }", reps, defs, "[]", "[]", "[null]", "[5, null]");
        assertFake("array { optional int64 x; }", reps, defs, "[]", "[]", "[null]", "[5, null]");
    }

    private void assertFake(String repeated, int[] reps, int[] defs, String... expected) {
        Plan plan = plan("message m { optional group items (LIST) { repeated group " + repeated + " } }", value("x", DataType.LONG));
        int[] values = new int[reps.length];
        values[0] = 5;
        values[1] = 7;
        try (Block block = decode(plan, expected.length, new FakeColumnReader(reps, defs, values))) {
            assertEquals(repeated, List.of(expected), render(block));
        }
    }

    /** A leaf under a list inside the element continues that element at repetition level 2; it never starts one. */
    public void testInnerListContinuationsAreNotElements() {
        Plan plan = plan(items(TAGS));
        assertEquals(2, plan.countLeaf().maxRepLevel());
        // [{tags: [a, b, c]}, {tags: null}], [{tags: []}], null, [null]
        int[] reps = { 0, 2, 2, 1, 0, 0, 0 };
        int[] defs = { 6, 6, 6, 3, 4, 0, 2 };
        try (Block block = decode(plan, 4, new FakeColumnReader(reps, defs, new int[reps.length]))) {
            assertEquals(List.of(2, 1, 0, 0), counts(block));
        }
    }

    /**
     * The failure names the user's fields and the row in the file, not a row within the batch or a Parquet path. The
     * batch's rows need not be adjacent in the file.
     */
    public void testLeavesDisagreeingOnCountsFail() {
        Plan plan = plan(items("optional int64 x; optional int64 y;"), value("x", DataType.LONG), value("y", DataType.LONG));
        FakeColumnReader x = new FakeColumnReader(new int[] { 0, 0, 1 }, new int[] { 4, 4, 4 }, new int[] { 1, 2, 3 });
        FakeColumnReader y = new FakeColumnReader(new int[] { 0, 0, 0 }, new int[] { 4, 4, 4 }, new int[] { 1, 2, 3 });
        Iterator<FakeColumnReader> leaves = List.of(x, y).iterator();
        ListColumnReader[] readers = bindFields(plan, info -> leaves.next());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ElementDecoder.read(plan, readers, null, 2, row -> row == 0 ? 4 : 100, blockFactory, FILE, warnings::add)
        );
        String expected = "]: field [items.y] has [1] elements in row [101] where [items.x] has [2]";
        assertEquals("Malformed Parquet LIST column [items] in file [" + FILE + expected, e.getMessage());
    }

    /**
     * Two leaves that count the same elements in a row but find them at different list entries would pair values from
     * different elements, so they fail like a count mismatch: swapped null entries, and a leaf with an entry the other
     * does not have.
     */
    public void testLeavesDisagreeingOnElementEntriesFail() {
        // x: [null entry, {x: 1}]; y: [{y: 1}, null entry].
        assertEntriesMismatch(new int[] { 0, 1 }, new int[] { 2, 4 }, new int[] { 0, 1 }, new int[] { 4, 2 });
        // x: [null entry, {x: 1}]; y: [{y: 1}].
        assertEntriesMismatch(new int[] { 0, 1 }, new int[] { 2, 4 }, new int[] { 0 }, new int[] { 4 });
    }

    private void assertEntriesMismatch(int[] xReps, int[] xDefs, int[] yReps, int[] yDefs) {
        Plan plan = plan(items("optional int64 x; optional int64 y;"), value("x", DataType.LONG), value("y", DataType.LONG));
        int[] values = { 1, 1 };
        FakeColumnReader x = new FakeColumnReader(xReps, xDefs, Arrays.copyOf(values, xReps.length));
        FakeColumnReader y = new FakeColumnReader(yReps, yDefs, Arrays.copyOf(values, yReps.length));
        Iterator<FakeColumnReader> leaves = List.of(x, y).iterator();
        ListColumnReader[] readers = bindFields(plan, info -> leaves.next());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ElementDecoder.read(plan, readers, null, 1, row -> 9, blockFactory, FILE, warnings::add)
        );
        String expected = "]: field [items.y] has elements at other entries than [items.x] in row [10]";
        assertEquals("Malformed Parquet LIST column [items] in file [" + FILE + expected, e.getMessage());
    }

    /** Leaves agreeing on which entries are elements may have their null fields in different elements. */
    public void testLeavesWithNullsInDifferentElementsAgree() {
        Plan plan = plan(items("optional int64 x; optional int64 y;"), value("x", DataType.LONG), value("y", DataType.LONG));
        // [{x: 1}, null entry, {y: 1}, {x: 2, y: 2}]
        int[] reps = { 0, 1, 1, 1 };
        FakeColumnReader x = new FakeColumnReader(reps, new int[] { 4, 2, 3, 4 }, new int[] { 1, 2, 0, 0 });
        FakeColumnReader y = new FakeColumnReader(reps, new int[] { 3, 2, 4, 4 }, new int[] { 1, 2, 0, 0 });
        try (Block block = decode(plan, 1, x, y)) {
            assertEquals(List.of("[[1, null], [null, 1], [2, 2]]"), render(block));
        }
    }

    /** Absent and unread fields are null in every element, and any subset of the fields unpacks by its slot. */
    public void testWrittenFileUnpacksBySlot() throws IOException {
        byte[] data = writeRows(
            items("optional binary sku (STRING); optional int64 qty; optional double price; optional binary payload (BSON);"),
            Arrays.asList(Map.of("sku", "a", "qty", 1L, "price", 1.5, "payload", "p"), Map.of("sku", "b", "price", 2.5)),
            null,
            List.of(),
            Arrays.asList(null, Map.of()),
            List.of(Map.of("sku", "c", "qty", 3L))
        );
        List<DatasetField> fields = List.of(
            value("sku", DataType.KEYWORD),
            value("qty", DataType.LONG),
            value("price", DataType.DOUBLE),
            value("missing", DataType.LONG),
            value("payload", DataType.UNSUPPORTED)
        );
        try (Block block = decodeFile(data, request(fields.toArray(DatasetField[]::new)), blockFactory, 0, 5).get(0)) {
            assertEquals(
                List.of(
                    "[[null, null, 1.5, 1, a], [null, null, 2.5, null, b]]",
                    "[]",
                    "[]",
                    "[[null, null, null, null, null]]",
                    "[[null, null, null, 3, c]]"
                ),
                render(block)
            );
            ElementType[] types = { ElementType.DOUBLE, ElementType.BYTES_REF };
            try (NestedElements.Elements subset = NestedElements.unpack(block, types, new int[] { 2, 4 }, blockFactory)) {
                assertEquals(Arrays.asList(1.5, 2.5, null, null), values(subset.fields()[0]));
                assertEquals(Arrays.asList("a", "b", null, "c"), values(subset.fields()[1]));
            }
        }
    }

    /** With no field decoded, counts come from the levels of a leaf that is never decoded, even one under an inner list. */
    public void testCountsWithoutDecodedFields() throws IOException {
        Map<String, Object> element = Map.of("sku", "s", "payload", "p");
        byte[] data = writeRows(
            items("optional binary sku (STRING); optional binary payload (BSON);"),
            List.of(element, element, element),
            List.of(element, element),
            List.of(element),
            List.of(),
            null
        );
        DatasetField payloadOnly = request(value("payload", DataType.UNSUPPORTED));
        try (Block block = decodeFile(data, payloadOnly, blockFactory, 0, 5).get(0)) {
            assertEquals(List.of(3, 2, 1, 0, 0), counts(block));
        }
        data = writeRows(
            items(TAGS),
            List.of(Map.of("tags", List.of("a", "b")), Map.of(), Map.of("tags", List.of())),
            List.of(Map.of("tags", List.of("x", "y", "z"))),
            Arrays.asList((Object) null),
            null
        );
        try (Block block = decodeFile(data, request(), blockFactory, 0, 4).get(0)) {
            assertEquals(List.of(3, 1, 0, 0), counts(block));
        }
    }

    /**
     * An child decodes to exactly what the top-level scalar read of the same column produces, for every type
     * the decoder reads, from plain and from dictionary-encoded pages, whose getters are different classes.
     */
    public void testFieldDecodesAsTheScalarColumn() throws IOException {
        IntFunction<Object> int32 = k -> k * 7919 - 50_000;
        Map<String, IntFunction<Object>> cases = Map.ofEntries(
            Map.entry("int32 v", int32),
            Map.entry("int32 v (INTEGER(8,true))", k -> k - 100),
            Map.entry("int32 v (INTEGER(32,false))", k -> 0xF000_0000 + k),
            Map.entry("int64 v", k -> k * 1_000_000_007L - 5),
            Map.entry("int64 v (INTEGER(64,false))", k -> Long.MIN_VALUE + k),
            Map.entry("float v", k -> k * 1.25f - 3),
            Map.entry("double v", k -> k * 3.5 - 7),
            Map.entry("boolean v", k -> k % 2 == 0),
            Map.entry("binary v (STRING)", k -> "s" + k + "é"),
            Map.entry("fixed_len_byte_array(16) v (UUID)", k -> {
                byte[] bytes = new byte[16];
                Arrays.fill(bytes, (byte) (k * 31 + 1));
                return Binary.fromConstantByteArray(bytes);
            }),
            Map.entry("int32 v (DATE)", k -> k * 3 - 100),
            Map.entry("int32 v (TIME(MILLIS,true))", k -> k * 1000),
            Map.entry("int64 v (TIME(MICROS,true))", k -> k * 7L),
            Map.entry("int64 v (TIME(NANOS,true))", k -> k * 9L),
            Map.entry("int64 v (TIMESTAMP(MILLIS,true))", k -> k * 86_400_123L),
            Map.entry("int64 v (TIMESTAMP(MICROS,true))", k -> k * 86_400_123_457L),
            Map.entry("int64 v (TIMESTAMP(NANOS,true))", k -> k * 86_400_123_456_789L),
            Map.entry("int96 v", k -> new NanoTime(2_451_545 + k, k * 1_000_000_007L))
        );
        for (boolean dictionary : new boolean[] { false, true }) {
            for (Map.Entry<String, IntFunction<Object>> c : cases.entrySet()) {
                assertParity(c.getKey(), null, c.getValue(), dictionary);
            }
            // A field one file holds as int32 is read as the long another file holds it as.
            assertParity("int32 v", DataType.LONG, int32, dictionary);
        }
    }

    private void assertParity(String type, DataType requested, IntFunction<Object> value, boolean dictionary) throws IOException {
        String desc = type + (dictionary ? " (dictionary)" : " (plain)");
        String elementType = items("optional " + type + ";").substring("message m { ".length());
        MessageType schema = MessageTypeParser.parseMessageType("message m { optional " + type + "; " + elementType);
        DataType fileType = ParquetFormatReader.convertParquetTypeToEsql(schema.getType("v"));
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        List<Group> rows = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            Group row = groups.newGroup();
            Group element = row.addGroup("items").addGroup("list").addGroup("element");
            if (i % 5 != 4) {
                Object v = value.apply(dictionary ? i % 3 : i);
                append(row, "v", v);
                append(element, "v", v);
            }
            rows.add(row);
        }
        byte[] data = write(schema, dictionary, rows);
        List<Object> scalars = new ArrayList<>();
        FormatReadContext context = FormatReadContext.builder().projectedColumns(List.of("v")).batchSize(1024).build();
        try (CloseableIterator<Page> pages = new ParquetFormatReader(blockFactory).read(ElementLeavesTests.storageObject(data), context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    scalars.addAll(values(page.getBlock(0)));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        if (requested != null) {
            scalars.replaceAll(s -> s instanceof Integer i ? Long.valueOf(i) : s);
        }
        DatasetField read = request(value("v", requested == null ? fileType : requested));
        try (Block block = decodeFile(data, read, blockFactory, 0, rows.size()).get(0)) {
            assertTrue(desc + ": dictionary pages", dictionaryLeaves == dictionary || fileType == DataType.BOOLEAN);
            ElementType[] types = { ((CompositeBlock) block).getBlock(1).elementType() };
            try (NestedElements.Elements e = NestedElements.unpack(block, types, new int[] { 0 }, blockFactory)) {
                assertEquals(desc, scalars, values(e.fields()[0]));
            }
        }
        assertEquals(desc, 12, scalars.size());
        assertNotNull(desc, scalars.get(0));
    }

    /** A {@code MICROS} value past the {@code date_nanos} range is a null field with its ordinal, warned once per read. */
    public void testMicrosOverflowIsANullFieldWithOneWarning() throws IOException {
        byte[] data = writeRows(
            items("optional int64 ts (TIMESTAMP(MICROS,true));"),
            List.of(Map.of("ts", Long.MAX_VALUE), Map.of("ts", 1_000L)),
            List.of(Map.of("ts", Long.MIN_VALUE))
        );
        DatasetField read = request(value("ts", DataType.DATE_NANOS));
        try (Block block = decodeFile(data, read, blockFactory, 0, 2).get(0)) {
            assertEquals(List.of("[null, 1000000]", "[null]"), render(block));
        }
        String expected = "column [items.ts]: timestamps outside the [date_nanos] range (1677-09-21 to 2262-04-11); returning null";
        assertEquals(List.of(expected), warnings);
    }

    /** Rows read in two calls, or after skipped rows, are the rows one call reads. */
    public void testRowsSpanCallsAndSkip() throws IOException {
        Object[] rows = new Object[6];
        for (int r = 0; r < rows.length; r++) {
            List<Map<String, Object>> elements = new ArrayList<>();
            for (int e = 0; e < r % 3; e++) {
                elements.add((r + e) % 2 == 0 ? Map.of("sku", "s" + r + e, "qty", r * 10L + e) : Map.of("sku", "s" + r + e));
            }
            rows[r] = elements;
        }
        byte[] data = writeRows(items("optional binary sku (STRING); optional int64 qty;"), rows);
        DatasetField read = request(value("qty", DataType.LONG), value("sku", DataType.KEYWORD));
        List<String> whole = renderAll(decodeFile(data, read, blockFactory, 0, 6));
        assertEquals(whole, renderAll(decodeFile(data, read, blockFactory, 0, 2, 4)));
        assertEquals(whole.subList(2, 6), renderAll(decodeFile(data, read, blockFactory, 2, 4)));
        assertEquals("[[null, s10]]", whole.get(1));
    }

    /**
     * With no field decoded, skipped rows are skipped on the count leaf too, including one under a list inside the
     * element, so the counts after a skip are the counts of the rows that follow it.
     */
    public void testSkipThenCountWithoutDecodedFields() throws IOException {
        Map<String, Object> element = Map.of("sku", "s", "payload", "p");
        byte[] data = writeRows(
            items("optional binary sku (STRING); optional binary payload (BSON);"),
            List.of(element, element, element),
            List.of(element, element),
            List.of(element),
            List.of(),
            null
        );
        DatasetField payloadOnly = request(value("payload", DataType.UNSUPPORTED));
        try (Block block = decodeFile(data, payloadOnly, blockFactory, 2, 3).get(0)) {
            assertEquals(List.of(1, 0, 0), counts(block));
        }
        data = writeRows(
            items(TAGS),
            List.of(Map.of("tags", List.of("a", "b")), Map.of(), Map.of("tags", List.of())),
            List.of(Map.of("tags", List.of("x", "y", "z"))),
            Arrays.asList((Object) null),
            null
        );
        try (Block block = decodeFile(data, request(), blockFactory, 1, 3).get(0)) {
            assertEquals(List.of(1, 0, 0), counts(block));
        }
    }

    /**
     * A field under an optional struct inside the element is null both when the struct is null and when the struct is
     * set without the field: only a value defined all the way down to the leaf is read.
     */
    public void testFieldUnderOptionalStructInElement() throws IOException {
        byte[] data = writeRows(
            items("optional group s { optional int64 v; }"),
            List.of(Map.of(), Map.of("s", Map.of()), Map.of("s", Map.of("v", 7L))),
            List.of(Map.of("s", Map.of()), Map.of("s", Map.of("v", 8L)), Map.of())
        );
        DatasetField read = request(value("s.v", DataType.LONG));
        try (Block block = decodeFile(data, read, blockFactory, 0, 2).get(0)) {
            assertEquals(List.of("[null, null, 7]", "[null, 8, null]"), render(block));
        }
    }

    /**
     * A breaker trip at any point releases everything the read built: the limit climbs from far too small until the read
     * first succeeds, and every limit below that trips somewhere and leaves nothing charged.
     */
    public void testBreakerTripReleasesEverything() throws IOException {
        Object[] rows = new Object[2000];
        for (int r = 0; r < rows.length; r++) {
            rows[r] = List.of(Map.of("sku", "sku-" + r, "qty", 1L), Map.of("sku", "a", "qty", 2L), Map.of("sku", "b"));
        }
        byte[] data = writeRows(items("optional binary sku (STRING); optional int64 qty;"), rows);
        DatasetField read = request(value("sku", DataType.KEYWORD), value("qty", DataType.LONG));
        int tripped = 0;
        for (long limit = 64; true; limit += limit / 4) {
            assertTrue("the read must succeed under 64mb", limit < ByteSizeValue.ofMb(64).getBytes());
            CircuitBreaker limited = new LimitedBreaker("limited", ByteSizeValue.ofBytes(limit));
            boolean succeeded = false;
            try {
                BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
                Releasables.close(decodeFile(data, read, factory, 0, rows.length));
                succeeded = true;
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertEquals("limit " + limit, 0, limited.getUsed());
            if (succeeded) {
                break;
            }
        }
        assertTrue("several limits must trip, tripped " + tripped, tripped >= 5);
    }

    /** A message with an optional {@code items} list whose optional elements hold {@code fields}. */
    private static String items(String fields) {
        return "message m { optional group items (LIST) { repeated group list { optional group element { " + fields + " } } } }";
    }

    private Plan plan(String text, DatasetField... fields) {
        return ElementLeaves.resolve(MessageTypeParser.parseMessageType(text), request(fields), FILE);
    }

    /** Decodes {@code rows} rows from fake leaves, bound to the plan's decoded fields in order, or to its count leaf. */
    private Block decode(Plan plan, int rows, FakeColumnReader... leaves) {
        Iterator<FakeColumnReader> next = List.of(leaves).iterator();
        ListColumnReader[] fieldReaders = bindFields(plan, info -> next.next());
        ListColumnReader count = plan.countLeaf() == null ? null : bind(next.next(), plan.countLeaf());
        return ElementDecoder.read(plan, fieldReaders, count, rows, row -> row, blockFactory, FILE, warnings::add);
    }

    private ListColumnReader[] bindFields(Plan plan, Function<ColumnInfo, ColumnReader> leaf) {
        ListColumnReader[] readers = new ListColumnReader[plan.fields().size()];
        for (int i = 0; i < readers.length; i++) {
            ColumnInfo info = plan.fields().get(i).info();
            readers[i] = info == null ? null : bind(leaf.apply(info), info);
        }
        return readers;
    }

    private ListColumnReader bind(ColumnReader reader, ColumnInfo info) {
        ListCorruptionHandler handler = new ListCorruptionHandler(ErrorPolicy.STRICT, FILE, warnings::add);
        return ListColumnReader.bind(reader, info, handler, "items", FILE, 0, 0);
    }

    /** Skips {@code skipFirst} rows of the file's only row group, then decodes one block per batch. */
    private List<Block> decodeFile(byte[] data, DatasetField read, BlockFactory factory, int skipFirst, int... batches) throws IOException {
        List<Block> blocks = new ArrayList<>();
        boolean success = false;
        FooterByteCache footers = FooterByteCache.fromSettings(Settings.EMPTY);
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(ElementLeavesTests.storageObject(data), footers, NoopCircuitBreaker.INSTANCE),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            MessageType schema = reader.getFooter().getFileMetaData().getSchema();
            Plan plan = ElementLeaves.resolve(schema, read, FILE);
            dictionaryLeaves = reader.getRowGroups()
                .get(0)
                .getColumns()
                .stream()
                .filter(chunk -> plan.leafPaths().contains(chunk.getPath().toDotString()))
                .allMatch(ColumnChunkMetaData::hasDictionaryPage);
            String createdBy = reader.getFooter().getFileMetaData().getCreatedBy();
            var groupConverter = new ParquetColumnDecoding.NoOpGroupConverter(schema);
            ColumnReadStoreImpl store = new ColumnReadStoreImpl(reader.readNextRowGroup(), groupConverter, schema, createdBy);
            ListColumnReader[] fieldReaders = bindFields(plan, info -> store.getColumnReader(info.descriptor()));
            ColumnInfo countLeaf = plan.countLeaf();
            ListColumnReader count = countLeaf == null ? null : bind(store.getColumnReader(countLeaf.descriptor()), countLeaf);
            ElementDecoder.skip(plan, fieldReaders, count, skipFirst);
            long firstRow = skipFirst;
            for (int rows : batches) {
                long before = firstRow;
                blocks.add(ElementDecoder.read(plan, fieldReaders, count, rows, row -> before + row, factory, FILE, warnings::add));
                firstRow += rows;
            }
            success = true;
            return blocks;
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * Writes one row per entry of {@code rows}: {@code null} is a null list, otherwise a list of elements, each {@code null}
     * for a null entry or a map of its fields, where a list value is a list of strings and a map value is a struct.
     */
    private static byte[] writeRows(String schemaText, Object... rows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(schemaText);
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        List<Group> written = new ArrayList<>();
        for (Object row : rows) {
            Group group = groups.newGroup();
            if (row != null) {
                Group items = group.addGroup("items");
                for (Object element : (List<?>) row) {
                    Group entry = items.addGroup("list");
                    if (element != null) {
                        Group fields = entry.addGroup("element");
                        ((Map<?, ?>) element).forEach((name, value) -> append(fields, (String) name, value));
                    }
                }
            }
            written.add(group);
        }
        return write(schema, true, written);
    }

    private static byte[] write(MessageType schema, boolean dictionary, List<Group> rows) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ElementLeavesTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(dictionary)
                // The version 2 writer also dictionary-encodes fixed-width values.
                .withWriterVersion(dictionary ? WriterVersion.PARQUET_2_0 : WriterVersion.PARQUET_1_0)
                .build()
        ) {
            for (Group row : rows) {
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    private static void append(Group group, String name, Object value) {
        switch (value) {
            case Integer i -> group.append(name, i);
            case Long l -> group.append(name, l);
            case Float f -> group.append(name, f);
            case Double d -> group.append(name, d);
            case Boolean b -> group.append(name, b);
            case String s -> group.append(name, s);
            case Binary b -> group.append(name, b);
            case NanoTime t -> group.append(name, t);
            case Map<?, ?> struct -> {
                Group inner = group.addGroup(name);
                struct.forEach((field, v) -> append(inner, (String) field, v));
            }
            case List<?> list -> {
                Group inner = group.addGroup(name);
                list.forEach(v -> inner.addGroup("list").append("element", (String) v));
            }
            default -> throw new AssertionError(value);
        }
    }

    /** The {@code items} list pruned to the given children, each named by its path below the element. */
    private static DatasetField request(DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return DatasetField.list("items", true, DatasetField.struct("element", true, byName));
    }

    private static DatasetField value(String name, DataType type) {
        return DatasetField.value(name, type, true);
    }

    private static List<Integer> counts(Block block) {
        List<Integer> counts = new ArrayList<>();
        for (int r = 0; r < block.getPositionCount(); r++) {
            counts.add(NestedElements.count(block, r));
        }
        return counts;
    }

    private List<String> renderAll(List<Block> blocks) {
        List<String> rows = new ArrayList<>();
        try {
            blocks.forEach(block -> rows.addAll(render(block)));
        } finally {
            Releasables.close(blocks);
        }
        return rows;
    }

    /** Each row as its elements, each element as its field values, or as the value alone when there is one field. */
    private List<String> render(Block block) {
        int fieldCount = NestedElements.fieldCount(block);
        ElementType[] types = new ElementType[fieldCount];
        int[] slots = new int[fieldCount];
        for (int f = 0; f < fieldCount; f++) {
            ElementType type = ((CompositeBlock) block).getBlock(1 + 2 * f).elementType();
            types[f] = type == ElementType.NULL ? ElementType.INT : type;
            slots[f] = f;
        }
        List<String> rows = new ArrayList<>();
        try (NestedElements.Elements elements = NestedElements.unpack(block, types, slots, blockFactory)) {
            List<List<Object>> fields = Arrays.stream(elements.fields()).map(ElementDecoderTests::values).toList();
            for (int r = 0; r < block.getPositionCount(); r++) {
                List<Object> row = new ArrayList<>();
                for (int e = elements.firstElement()[r]; e < elements.firstElement()[r + 1]; e++) {
                    int element = e;
                    List<Object> values = fields.stream().map(field -> field.get(element)).toList();
                    row.add(fieldCount == 1 ? values.get(0) : values);
                }
                rows.add(row.toString());
            }
        }
        return rows;
    }

    private static List<Object> values(Block block) {
        List<Object> values = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            Object value = BlockUtils.toJavaObject(block, p);
            values.add(value instanceof BytesRef bytes ? bytes.utf8ToString() : value);
        }
        return values;
    }
}
