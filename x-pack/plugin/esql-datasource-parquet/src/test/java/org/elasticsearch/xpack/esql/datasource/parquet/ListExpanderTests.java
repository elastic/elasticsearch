/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.BytesInput;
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
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Plan;
import org.elasticsearch.xpack.esql.datasource.parquet.ListExpander.Expanded;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.junit.After;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.containsString;

public class ListExpanderTests extends ESTestCase {

    private static final String FILE = "memory://items.parquet";
    private static final String TAGS = "optional group tags (LIST) { repeated group list { optional binary element (STRING); } }";
    private static final String NULL_ELEMENTS = "column [items]: lists with null elements";

    /** Levels of an optional field in an optional element of an optional list. */
    private static final int NULL_LIST = 0;
    private static final int EMPTY_LIST = 1;
    private static final int NULL_ELEMENT = 2;
    private static final int NULL_FIELD = 3;
    private static final int VALUE = 4;

    private final CircuitBreaker breaker = new LimitedBreaker("list-expander", ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final List<String> warnings = new ArrayList<>();

    @After
    public void assertNothingLeaked() {
        assertEquals("everything must be released", 0, breaker.getUsed());
    }

    /** Two elements, an empty list, a null list, an element without a field, and a null element beside a real one. */
    public void testWorkedExample() throws IOException {
        File file = file(
            "optional binary sku (STRING); optional int64 qty;",
            List.of(Map.of("sku", "a", "qty", 1L), Map.of("sku", "b", "qty", 2L)),
            List.of(),
            null,
            List.of(Map.of("sku", "c")),
            Arrays.asList(null, Map.of("sku", "d", "qty", 4L))
        );
        DatasetField[] read = { value("sku", DataType.KEYWORD), value("qty", DataType.LONG), value("absent", DataType.LONG) };
        // Children come in path order: absent, qty, sku.
        assertEquals(
            List.of(
                "0: [null, 1, a]",
                "0: [null, 2, b]",
                "1: [null, null, null]",
                "2: [null, null, null]",
                "3: [null, null, c]",
                "4: [null, 4, d]"
            ),
            expand(file, between(1, 10), row -> true, read)
        );
    }

    /** Random lists, pages, batch sizes and filters give what expanding the same rows in memory gives. */
    public void testMatchesExpandingInMemory() throws IOException {
        Object[] rows = new Object[between(1, 400)];
        int nullElements = randomFrom(0, 0, 2, 5);
        for (int r = 0; r < rows.length; r++) {
            rows[r] = randomRow(rarely() ? 300 : 6, nullElements);
        }
        String fields = "optional binary sku (STRING); optional int64 qty; optional boolean ok; optional double price;";
        File file = file(fields, rows);
        List<DatasetField> all = List.of(
            value("ok", DataType.BOOLEAN),
            value("price", DataType.DOUBLE),
            value("qty", DataType.LONG),
            value("sku", DataType.KEYWORD)
        );
        List<DatasetField> read = randomSubsetOf(all);
        read.sort((a, b) -> a.name().compareTo(b.name()));
        boolean[] keep = new boolean[rows.length];
        int keepOneIn = randomFrom(1, 1, 2, 30);
        for (int r = 0; r < keep.length; r++) {
            keep[r] = random().nextInt(keepOneIn) == 0;
        }
        List<String> expected = new ArrayList<>();
        boolean droppedElement = false;
        for (int r = 0; r < rows.length; r++) {
            if (keep[r] == false) {
                continue;
            }
            List<?> elements = rows[r] == null ? List.of() : (List<?>) rows[r];
            int given = 0;
            for (Object element : elements) {
                if (element == null) {
                    droppedElement = true;
                    continue;
                }
                given++;
                expected.add(r + ": " + read.stream().map(f -> ((Map<?, ?>) element).get(f.name())).toList());
            }
            if (given == 0) {
                expected.add(r + ": " + read.stream().map(f -> null).toList());
            }
        }
        assertEquals(expected, expand(file, randomFrom(1, 7, 64, 100, 5000), r -> keep[r], read.toArray(DatasetField[]::new)));
        assertEquals(droppedElement, warnings.contains(NULL_ELEMENTS));
        assertEquals("one summary and one detail", droppedElement ? 2 : 0, warnings.size());
    }

    private Object randomRow(int maxElements, int nullElementIn10) {
        if (between(0, 9) == 0) {
            return null;
        }
        List<Object> row = new ArrayList<>();
        for (int e = between(0, maxElements); e > 0; e--) {
            if (between(0, 9) < nullElementIn10) {
                row.add(null);
                continue;
            }
            Map<String, Object> element = new HashMap<>();
            if (randomBoolean()) {
                element.put("sku", randomBoolean() ? "s" + between(0, 5) : randomAlphaOfLength(12));
            }
            if (between(0, 9) > 0) {
                element.put("qty", randomLong());
            }
            if (randomBoolean()) {
                element.put("ok", randomBoolean());
            }
            element.put("price", randomDouble());
            row.add(element);
        }
        return row;
    }

    /** Every type reads as a top-level column of the same values does, from each page version and encoding. */
    public void testChildReadsAsTheFlatColumn() throws IOException {
        IntFunction<Object> int32 = k -> k * 7919 - 50_000;
        Map<String, IntFunction<Object>> cases = Map.ofEntries(
            Map.entry("int32 v", int32),
            Map.entry("int32 v (INTEGER(8,true))", k -> k - 100),
            Map.entry("int32 v (INTEGER(32,false))", k -> 0xF000_0000 + k),
            Map.entry("int32 v (DECIMAL(9,2))", k -> k * 101 - 7),
            Map.entry("int64 v", k -> k * 1_000_000_007L - 5),
            Map.entry("int64 v (INTEGER(64,false))", k -> Long.MIN_VALUE + k),
            Map.entry("float v", k -> k * 1.25f - 3),
            Map.entry("double v", k -> k * 3.5 - 7),
            Map.entry("boolean v", k -> k % 2 == 0),
            Map.entry("binary v (STRING)", k -> "s" + k + "é"),
            Map.entry("fixed_len_byte_array(2) v (FLOAT16)", k -> Binary.fromConstantByteArray(new byte[] { (byte) k, 0x3c })),
            Map.entry("fixed_len_byte_array(16) v (UUID)", k -> {
                byte[] bytes = new byte[16];
                Arrays.fill(bytes, (byte) (k * 31 + 1));
                return Binary.fromConstantByteArray(bytes);
            }),
            Map.entry("int32 v (DATE)", k -> k * 3 - 100),
            Map.entry("int32 v (TIME(MILLIS,true))", k -> k * 1000),
            Map.entry("int64 v (TIME(MICROS,true))", k -> k * 7L),
            Map.entry("int64 v (TIMESTAMP(MILLIS,true))", k -> k * 86_400_123L),
            Map.entry("int64 v (TIMESTAMP(MICROS,true))", k -> k * 86_400_123_457L),
            Map.entry("int64 v (TIMESTAMP(NANOS,true))", k -> k * 86_400_123_456_789L),
            Map.entry("int96 v", k -> new NanoTime(2_451_545 + k, k * 1_000_000_007L))
        );
        for (WriterVersion version : WriterVersion.values()) {
            for (boolean dictionary : new boolean[] { false, true }) {
                for (Map.Entry<String, IntFunction<Object>> c : cases.entrySet()) {
                    assertReadsAsFlat(c.getKey(), null, c.getValue(), version, dictionary);
                }
                // A child one file holds as int32 is read as the long another file holds it as.
                assertReadsAsFlat("int32 v", DataType.LONG, int32, version, dictionary);
            }
        }
    }

    private void assertReadsAsFlat(String type, DataType requested, IntFunction<Object> value, WriterVersion version, boolean dictionary)
        throws IOException {
        String desc = type + " " + version + (dictionary ? " dictionary" : " plain");
        String list = items("optional " + type + ";").substring("message m { ".length());
        MessageType schema = MessageTypeParser.parseMessageType("message m { optional " + type + "; " + list);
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
        File file = new File(schema, write(schema, version, dictionary, 1 << 20, 1 << 20, rows));
        List<Object> flat = new ArrayList<>();
        FormatReadContext context = FormatReadContext.builder().projectedColumns(List.of("v")).batchSize(1024).build();
        try (
            CloseableIterator<Page> pages = new ParquetFormatReader(blockFactory).read(ElementLeavesTests.storageObject(file.data), context)
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    flat.addAll(values(page.getBlock(0)));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        if (requested != null) {
            flat.replaceAll(s -> s instanceof Integer i ? Long.valueOf(i) : s);
        }
        assertEquals(desc, 12, flat.size());
        assertNotNull(desc, flat.get(0));
        DataType read = requested == null ? ParquetFormatReader.convertParquetTypeToEsql(schema.getType("v")) : requested;
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < flat.size(); i++) {
            expected.add(i + ": [" + flat.get(i) + "]");
        }
        assertEquals(desc, expected, expand(file, 1024, row -> true, value("v", read)));
    }

    /** A dictionary-encoded child stays a block of ordinals, also when some of its rows are filtered out. */
    public void testDictionaryStringsStayOrdinals() throws IOException {
        Object[] rows = new Object[500];
        for (int r = 0; r < rows.length; r++) {
            rows[r] = List.of(Map.of("sku", "a" + r % 3), Map.of("sku", "b"));
        }
        String fields = "optional binary sku (STRING);";
        MessageType schema = MessageTypeParser.parseMessageType(items(fields));
        File file = new File(schema, write(schema, WriterVersion.PARQUET_1_0, true, 1 << 20, 1 << 20, groups(schema, rows)));
        for (boolean filter : new boolean[] { false, true }) {
            onRowGroup(file, blockFactory, List.of(value("sku", DataType.KEYWORD)), expander -> {
                assertTrue(expander.nextBatch(1000));
                int[] kept = new int[250];
                Arrays.setAll(kept, i -> 2 * i);
                try (
                    Expanded expanded = filter ? expander.read(kept, 250, blockFactory) : expander.read(null, expander.rows(), blockFactory)
                ) {
                    assertEquals(filter ? 500 : 1000, expanded.rows().length);
                    assertNotNull(((BytesRefBlock) expanded.children()[0]).asOrdinals());
                }
                return null;
            });
        }
    }

    /** A column that outgrows its dictionary is plain from some page on, which can be reached inside a batch. */
    public void testDictionaryFallsBackToPlain() throws IOException {
        Object[] rows = new Object[300];
        List<String> expected = new ArrayList<>();
        for (int r = 0; r < rows.length; r++) {
            List<Object> row = new ArrayList<>();
            for (int e = 0; e < 5; e++) {
                row.add(Map.of("sku", "sku-" + r + "-" + e, "qty", (long) e));
                expected.add(r + ": [" + e + ", sku-" + r + "-" + e + "]");
            }
            rows[r] = row;
        }
        MessageType schema = MessageTypeParser.parseMessageType(items("optional binary sku (STRING); optional int64 qty;"));
        for (WriterVersion version : WriterVersion.values()) {
            File file = new File(schema, write(schema, version, true, 512, 2048, groups(schema, rows)));
            assertEquals(expected, expand(file, 333, row -> true, value("sku", DataType.KEYWORD), value("qty", DataType.LONG)));
        }
    }

    /** A row goes on in the next page, at a different place in each child. Only V1 pages may start inside a row. */
    public void testRowContinuesOnTheNextPage() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(v1(reps(0, 1, 1), defs(4, 4, 4), 1), v1(reps(1, 0, 1), defs(4, 4, 4), 4)),
            "y",
            pages(v1(reps(0, 1, 1, 1, 0), defs(4, 4, 4, 4, 4), 10), v1(reps(1), defs(4), 15))
        );
        List<String> rows = expandFake(pages, 2, 1000);
        assertEquals(List.of("0: [1, 10]", "0: [2, 11]", "0: [3, 12]", "0: [4, 13]", "1: [5, 14]", "1: [6, 15]"), rows);
    }

    /** A list longer than a batch is spread over several, and the others are not cut. */
    public void testBatchesEndOnRowStarts() throws IOException {
        Object[] rows = new Object[4];
        int[] lengths = { 3, 25, 4, 4 };
        for (int r = 0; r < rows.length; r++) {
            List<Object> row = new ArrayList<>();
            for (long e = 0; e < lengths[r]; e++) {
                row.add(Map.of("qty", e));
            }
            rows[r] = row;
        }
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 qty;"));
        File file = new File(schema, write(schema, WriterVersion.PARQUET_1_0, false, 1 << 20, 1 << 20, groups(schema, rows)));
        List<String> batches = new ArrayList<>();
        onRowGroup(file, blockFactory, List.of(value("qty", DataType.LONG)), expander -> {
            while (expander.nextBatch(10)) {
                try (Expanded expanded = expander.read(null, expander.rows(), blockFactory)) {
                    batches.add(expander.rows() + " rows, " + expanded.rows().length + " out, again " + expander.needsLastRowAgain());
                }
            }
            return null;
        });
        assertEquals(
            List.of(
                "1 rows, 3 out, again false",
                "1 rows, 10 out, again true",
                "0 rows, 10 out, again true",
                "0 rows, 5 out, again false",
                "2 rows, 8 out, again false"
            ),
            batches
        );
    }

    public void testChildrenDisagreeingOnRowStartsFail() {
        // The second row of x starts at its third entry, that of y at its second.
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 1, 0), defs(4, 4, 4), 1)),
            "y",
            pages(page(reps(0, 0, 1), defs(4, 4, 4), 1))
        );
        assertMalformed("[items.y] and [items.x] have different numbers of elements in row [101]", pages, 2);
        // As above, but only after rows that agree, and in another batch.
        int agreed = between(1, 200);
        int[] x = new int[agreed + 3];
        int[] y = new int[agreed + 3];
        x[agreed + 1] = 1;
        y[agreed + 2] = 1;
        int[] defs = new int[agreed + 3];
        Arrays.fill(defs, VALUE);
        pages = Map.of("x", pages(page(x, defs, 1)), "y", pages(page(y, defs, 1)));
        assertMalformed("different numbers of elements in row [" + (101 + agreed) + "]", pages, agreed + 2);
    }

    public void testChildrenDisagreeingOnEntryCountsFail() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 1, 1), defs(4, 4, 4), 1)),
            "y",
            pages(page(reps(0, 1), defs(4, 4), 1))
        );
        assertMalformed("[items.y] has [2] entries in the row group after row [100] where [items.x] has [3]", pages, 1);
        // The same when the column declares the entries and its pages do not have them.
        PageReader lying = new FakePages(3, List.of(page(reps(0, 1), defs(4, 4), 1)));
        pages = Map.of("x", pages(page(reps(0, 1, 1), defs(4, 4, 4), 1)), "y", lying);
        assertMalformed("[items.y] and [items.x] have different numbers of elements in row [101]", pages, 1);
    }

    public void testValueWhereTheReferenceHasNoElementFails() {
        for (int def : new int[] { NULL_LIST, EMPTY_LIST, NULL_ELEMENT }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                pages(page(reps(0, 0), defs(VALUE, def), 1)),
                "y",
                pages(page(reps(0, 0), defs(VALUE, VALUE), 1))
            );
            assertMalformed("[items.y] has a value in row [102] where [items.x] has no element", pages, 2);
        }
    }

    /** The same in a batch that keeps some rows only, where a value is not at the position of its entry. */
    public void testValueWithoutAnElementInAFilteredBatchFails() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0, 0), defs(VALUE, VALUE, EMPTY_LIST), 1)),
            "y",
            pages(page(reps(0, 0, 0), defs(VALUE, VALUE, VALUE), 1))
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan(), pages::get, 3, 100, 64, row -> row > 0, blockFactory)
        );
        assertThat(e.getMessage(), containsString("[items.y] has a value in row [103] where [items.x] has no element"));
    }

    public void testRowGroupStartingInsideARowFails() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(1, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        assertMalformed("[items.x] starts the row group after row [100] inside a row", pages, 2);
        pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(1, 0), defs(4, 4), 1)));
        assertMalformed("[items.y] starts the row group after row [100] inside a row", pages, 2);
    }

    public void testRowCountDifferentFromMetadataFails() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        assertMalformed("[items.x] has [2] rows in the row group after row [100], which has [3]", pages, 3);
    }

    public void testNullElementsAreDroppedWithOneWarning() {
        int[] reps = reps(0, 1, 1, 0, 1, 0);
        int[] defs = defs(NULL_ELEMENT, VALUE, NULL_ELEMENT, VALUE, NULL_FIELD, NULL_ELEMENT);
        // The last row has only a null element, and still gives a row.
        List<String> expected = List.of("0: [1, 10]", "1: [2, 11]", "1: [null, null]", "2: [null, null]");
        for (int batch = 1; batch < 8; batch++) {
            warnings.clear();
            Map<String, PageReader> pages = Map.of("x", pages(page(reps, defs, 1)), "y", pages(page(reps, defs, 10)));
            assertEquals("batch " + batch, expected, expandFake(pages, 3, batch));
            assertEquals(List.of(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, NULL_ELEMENTS), warnings);
        }
    }

    /** Whether a row of null elements gives a row of its own is only known once the next page shows where it ends. */
    public void testNullElementAtAPageEnd() {
        for (int batch = 1; batch < 6; batch++) {
            PageReader x = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1), v1(reps(1, 1), defs(2, 4), 2), v1(reps(0), defs(4), 3));
            PageReader y = pages(v1(reps(0, 0, 1, 1, 1, 0), defs(4, 2, 2, 2, 4, 4), 1));
            List<String> rows = expandFake(Map.of("x", x, "y", y), 3, batch);
            assertEquals("the row has an element after all", List.of("0: [1, 1]", "1: [2, 2]", "2: [3, 3]"), rows);
            x = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1), v1(reps(1), defs(2), 2), v1(reps(0), defs(4), 2));
            y = pages(v1(reps(0, 0, 1, 1, 0), defs(4, 2, 2, 2, 4), 1));
            rows = expandFake(Map.of("x", x, "y", y), 3, batch);
            assertEquals("the row has none", List.of("0: [1, 1]", "1: [null, null]", "2: [2, 2]"), rows);
            // A page without entries after it, as the row's end.
            x = new FakePages(3, List.of(v1(reps(0, 0), defs(4, 2), 1), v1(reps(1), defs(2), 2), v1(reps(), defs(), 2)));
            y = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1));
            rows = expandFake(Map.of("x", x, "y", y), 2, batch);
            assertEquals("the last row has none", List.of("0: [1, 1]", "1: [null, null]"), rows);
        }
    }

    /** A dropped row takes its elements on the next page with it. */
    public void testDroppedRowThatContinues() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(v1(reps(0, 0, 1), defs(4, 4, 4), 1), v1(reps(1, 0), defs(4, 4), 4)),
            "y",
            pages(v1(reps(0, 0, 1, 1, 0), defs(4, 4, 4, 4, 4), 1))
        );
        assertEquals(List.of("0: [1, 1]", "2: [5, 5]"), expand(plan(), pages::get, 3, 0, 100, row -> row != 1, blockFactory));
    }

    /** With no child to read, only levels are: the values are not even valid. */
    public void testCountWithoutChildren() {
        Plan plan = ElementLeaves.resolve(
            MessageTypeParser.parseMessageType(items("optional binary sku (STRING);")),
            request(),
            FILE,
            null
        );
        assertEquals(List.of(), plan.fields());
        PageReader sku = pages(page(reps(0, 1, 0, 0, 0, 1), defs(4, 3, 0, 1, 2, 4), 1));
        assertEquals(List.of("0: []", "0: []", "1: []", "2: []", "3: []"), expand(plan, name -> sku, 4, 0, 3, row -> true, blockFactory));
    }

    /** An element of nothing but lists is counted from a leaf in one of them, whose further entries are no elements. */
    public void testCountWhenAnElementHoldsOnlyLists() throws IOException {
        File file = file(
            TAGS,
            List.of(Map.of("tags", List.of("a", "b")), Map.of(), Map.of("tags", List.of())),
            List.of(Map.of("tags", List.of("x", "y", "z"))),
            Arrays.asList((Object) null),
            null
        );
        assertEquals(List.of("0: []", "0: []", "0: []", "1: []", "2: []", "3: []"), expand(file, between(1, 8), row -> true));
    }

    public void testWarningsNameTheChildAsTheQueryDoes() throws IOException {
        File file = file(
            "optional int64 ts (TIMESTAMP(MICROS,true));",
            List.of(Map.of("ts", Long.MAX_VALUE), Map.of("ts", 1_000L)),
            List.of(Map.of("ts", Long.MIN_VALUE))
        );
        List<String> rows = expand(file, 10, row -> true, value("ts", DataType.DATE_NANOS));
        assertEquals(List.of("0: [null]", "0: [1000000]", "1: [null]"), rows);
        assertFalse(warnings.isEmpty());
        for (String warning : warnings) {
            assertThat(warning, containsString("column [items.ts]: timestamps outside the [date_nanos] range"));
        }
    }

    public void testBitPackedRepetitionLevelsAreRefused() {
        DataPageV1 page = v1(reps(0), defs(4), 1);
        DataPage bitPacked = new DataPageV1(
            page.getBytes(),
            1,
            page.getUncompressedSize(),
            statistics(),
            Encoding.BIT_PACKED,
            Encoding.RLE,
            Encoding.PLAIN
        );
        PageReader x = pages(bitPacked);
        PageReader y = pages(v1(reps(0), defs(4), 1));
        String message = expectThrows(IllegalArgumentException.class, () -> expandFake(Map.of("x", x, "y", y), 1, 10)).getMessage();
        assertEquals(
            "Cannot read [items.x] in file [" + FILE + "]: its repetition levels use the unsupported encoding [BIT_PACKED]",
            message
        );
    }

    /** The limit climbs from far too small until the read succeeds; every limit below that trips and leaves nothing charged. */
    public void testBreakerTripReleasesEverything() throws IOException {
        Object[] rows = new Object[2000];
        for (int r = 0; r < rows.length; r++) {
            rows[r] = Arrays.asList(Map.of("sku", "sku-" + r, "qty", 1L), null, Map.of("sku", "b"));
        }
        File file = file("optional binary sku (STRING); optional int64 qty;", rows);
        int tripped = 0;
        for (long limit = 64; true; limit += limit / 4) {
            assertTrue("the read must succeed under 64mb", limit < ByteSizeValue.ofMb(64).getBytes());
            CircuitBreaker limited = new LimitedBreaker("limited", ByteSizeValue.ofBytes(limit));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
            boolean succeeded = false;
            try {
                List<DatasetField> read = List.of(value("sku", DataType.KEYWORD), value("qty", DataType.LONG));
                assertEquals(4000, onRowGroup(file, factory, read, e -> drain(e, 500, r -> true, factory)).size());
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

    // ---- Reading, as the iterator does ----

    /** Reads every batch, following the columns outside the list by their file row: {@code "row: [children]"}. */
    private static List<String> drain(ListExpander expander, int maxEntries, IntPredicate keep, BlockFactory factory) {
        List<String> out = new ArrayList<>();
        int nextRow = 0;
        int lastRow = -1;
        while (expander.nextBatch(maxEntries)) {
            int[] kept = new int[expander.rows()];
            int count = 0;
            for (int r = 0; r < expander.rows(); r++) {
                if (keep.test(nextRow + r)) {
                    kept[count++] = r;
                }
            }
            boolean keepsAll = count == expander.rows() && randomBoolean();
            try (Expanded expanded = expander.read(keepsAll ? null : kept, count, factory)) {
                assertTrue(expanded.rows().length <= maxEntries);
                for (int i = 0; i < expanded.rows().length; i++) {
                    int row = expander.continuesRow() ? lastRow : nextRow + kept[expanded.rows()[i]];
                    List<Object> children = new ArrayList<>();
                    for (Block child : expanded.children()) {
                        assertEquals(expanded.rows().length, child.getPositionCount());
                        children.add(value(child, i));
                    }
                    out.add(row + ": " + children);
                }
            }
            if (expander.continuesRow() == false) {
                nextRow += expander.rows();
                lastRow = count == 0 ? -1 : nextRow - expander.rows() + kept[count - 1];
            }
            assertTrue("a row that is needed again was kept", expander.needsLastRowAgain() == false || keep.test(nextRow - 1));
        }
        return out;
    }

    private record File(MessageType schema, byte[] data) {}

    @FunctionalInterface
    private interface Use<T> {
        T on(ListExpander expander) throws IOException;
    }

    private <T> T onRowGroup(File file, BlockFactory factory, List<DatasetField> read, Use<T> use) throws IOException {
        Plan plan = ElementLeaves.resolve(file.schema, request(read.toArray(DatasetField[]::new)), FILE, warnings::add);
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    ElementLeavesTests.storageObject(file.data),
                    FooterByteCache.fromSettings(Settings.EMPTY),
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            assertEquals(1, reader.getRowGroups().size());
            PageReadStore rowGroup = reader.readNextRowGroup();
            try (ListExpander expander = expander(plan, rowGroup::getPageReader, rowGroup.getRowCount(), 0, factory)) {
                return use.on(expander);
            }
        }
    }

    private List<String> expand(File file, int maxEntries, IntPredicate keep, DatasetField... read) throws IOException {
        return onRowGroup(file, blockFactory, List.of(read), expander -> drain(expander, maxEntries, keep, blockFactory));
    }

    private ListExpander expander(
        Plan plan,
        Function<ColumnDescriptor, PageReader> pages,
        long rows,
        long rowsBefore,
        BlockFactory factory
    ) {
        SkipWarnings nullElements = new SkipWarnings(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, warnings::add);
        return new ListExpander(plan, pages, true, rows, rowsBefore, FILE, factory.breaker(), null, nullElements, warnings::add);
    }

    private List<String> expand(
        Plan plan,
        Function<String, PageReader> pages,
        long rows,
        long rowsBefore,
        int maxEntries,
        IntPredicate keep,
        BlockFactory factory
    ) {
        Function<ColumnDescriptor, PageReader> byName = leaf -> pages.apply(leaf.getPath()[leaf.getPath().length - 1]);
        try (ListExpander expander = expander(plan, byName, rows, rowsBefore, factory)) {
            return drain(expander, maxEntries, keep, factory);
        }
    }

    // ---- Hand-built pages of the children x and y ----

    /** x is the reference: both are longs, and it comes first. */
    private static Plan plan() {
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x; optional int64 y;"));
        Plan plan = ElementLeaves.resolve(schema, request(value("x", DataType.LONG), value("y", DataType.LONG)), FILE, null);
        assertSame(plan.fields().get(0).info(), plan.reference());
        return plan;
    }

    private List<String> expandFake(Map<String, PageReader> pages, int rows, int maxEntries) {
        return expand(plan(), pages::get, rows, 0, maxEntries, row -> true, blockFactory);
    }

    private void assertMalformed(String expected, Map<String, PageReader> pages, int rows) {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan(), pages::get, rows, 100, 64, row -> true, blockFactory)
        );
        assertThat(e.getMessage(), containsString("Malformed Parquet LIST column [items] in file [" + FILE + "]: "));
        assertThat(e.getMessage(), containsString(expected));
    }

    private static int[] reps(int... levels) {
        return levels;
    }

    private static int[] defs(int... levels) {
        return levels;
    }

    private static PageReader pages(DataPage... pages) {
        return new FakePages(Arrays.stream(pages).mapToInt(DataPage::getValueCount).sum(), List.of(pages));
    }

    private static DataPage page(int[] reps, int[] defs, long firstValue) {
        return randomBoolean() ? v1(reps, defs, firstValue) : v2(reps, defs, firstValue);
    }

    /** A page whose values count up from {@code firstValue}. */
    private static DataPageV1 v1(int[] reps, int[] defs, long firstValue) {
        try {
            BytesInput r = levels(reps, 1);
            BytesInput d = levels(defs, 3);
            BytesInput bytes = BytesInput.copy(
                BytesInput.concat(BytesInput.fromInt((int) r.size()), r, BytesInput.fromInt((int) d.size()), d, values(defs, firstValue))
            );
            int size = (int) bytes.size();
            return new DataPageV1(bytes, reps.length, size, statistics(), Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static DataPage v2(int[] reps, int[] defs, long firstValue) {
        try {
            int rows = (int) Arrays.stream(reps).filter(r -> r == 0).count();
            int nulls = (int) Arrays.stream(defs).filter(d -> d < VALUE).count();
            // Says where its first row is, as a file with page indexes does. That is no position among entries.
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

    private static Statistics<?> statistics() {
        return Statistics.createStats(plan().reference().descriptor().getPrimitiveType());
    }

    private static BytesInput levels(int[] levels, int bitWidth) throws IOException {
        try (RunLengthBitPackingHybridEncoder encoder = new RunLengthBitPackingHybridEncoder(bitWidth, 64, 1024, allocator())) {
            for (int level : levels) {
                encoder.writeInt(level);
            }
            return BytesInput.copy(encoder.toBytes());
        }
    }

    private static BytesInput values(int[] defs, long firstValue) throws IOException {
        try (PlainValuesWriter writer = new PlainValuesWriter(64, 1024, allocator())) {
            for (int def : defs) {
                if (def == VALUE) {
                    writer.writeLong(firstValue++);
                }
            }
            return BytesInput.copy(writer.getBytes());
        }
    }

    private static HeapByteBufferAllocator allocator() {
        return HeapByteBufferAllocator.getInstance();
    }

    private static final class FakePages implements PageReader {
        private final long declared;
        private final List<DataPage> pages;

        FakePages(long declared, List<DataPage> pages) {
            this.declared = declared;
            this.pages = new ArrayList<>(pages);
        }

        @Override
        public DictionaryPage readDictionaryPage() {
            return null;
        }

        @Override
        public long getTotalValueCount() {
            return declared;
        }

        @Override
        public DataPage readPage() {
            return pages.isEmpty() ? null : pages.remove(0);
        }
    }

    // ---- Files ----

    /** A message with an optional {@code items} list whose optional elements hold {@code fields}. */
    private static String items(String fields) {
        return "message m { optional group items (LIST) { repeated group list { optional group element { " + fields + " } } } }";
    }

    private static File file(String fields, Object... rows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(items(fields));
        WriterVersion version = randomFrom(WriterVersion.values());
        int pageSize = randomFrom(64, 512, 1 << 20);
        return new File(schema, write(schema, version, randomBoolean(), pageSize, randomFrom(128, 1 << 20), groups(schema, rows)));
    }

    /**
     * One row per entry of {@code rows}: {@code null} is a null list, otherwise a list of elements, each {@code null} for a
     * null element or a map of its fields, where a list value is a list of strings.
     */
    private static List<Group> groups(MessageType schema, Object... rows) {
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
        return written;
    }

    private static byte[] write(
        MessageType schema,
        WriterVersion version,
        boolean dictionary,
        int pageSize,
        int dictionarySize,
        List<Group> rows
    ) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ElementLeavesTests.outputFile(bytes))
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

    private static List<Object> values(Block block) {
        List<Object> values = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            values.add(value(block, p));
        }
        return values;
    }

    private static Object value(Block block, int position) {
        Object value = BlockUtils.toJavaObject(block, position);
        return value instanceof BytesRef bytes ? bytes.utf8ToString() : value;
    }
}
