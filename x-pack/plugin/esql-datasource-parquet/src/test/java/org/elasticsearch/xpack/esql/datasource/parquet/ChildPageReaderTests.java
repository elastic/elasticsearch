/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Type;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.function.IntFunction;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/** One child of a list, read by itself: a value per list entry, and which entries start a row or hold no element. */
public class ChildPageReaderTests extends ListReadTestCase {

    /** The file of the worked example: the entries of {@code qty}, and what each of them is. */
    public void testOneEntryPerElementAndPerEmptyList() throws IOException {
        File file = file(
            "optional int64 qty;",
            List.of(Map.of("qty", 1L), Map.of("qty", 2L)),
            List.of(),
            null,
            List.of(Map.of()),
            Arrays.asList(null, Map.of("qty", 4L))
        );
        assertEquals(Arrays.asList(1L, 2L, null, null, null, null, 4L), readChild(file, value("qty", DataType.LONG)));
        assertEquals(
            List.of("row", "", "row none", "row none", "row", "row none", ""),
            entries(file, plan(file, value("qty", DataType.LONG)))
        );
    }

    /** Every layout of the list, in pages larger than the chunks and words levels are decoded in, and in small ones. */
    public void testEveryLayoutInLongPages() throws IOException {
        for (String list : new String[] { "optional", "required" }) {
            for (String field : new String[] { "optional", "required" }) {
                String qty = field + " int64 qty;";
                for (String element : new String[] { "optional", "required" }) {
                    String layout = "repeated group list { " + element + " group element { " + qty + " } }";
                    assertLongPages(list + " group items (LIST) { " + layout + " }", list.equals("optional"), element.equals("optional"));
                }
                String twoLevels = "repeated group entry { " + qty + " optional int64 other; }";
                assertLongPages(list + " group items (LIST) { " + twoLevels + " }", list.equals("optional"), false);
            }
        }
    }

    private void assertLongPages(String items, boolean nullLists, boolean nullElements) throws IOException {
        Object[] rows = new Object[between(2000, 3000)];
        List<String> marks = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        for (int r = 0; r < rows.length; r++) {
            if (between(0, 9) == 0) {
                rows[r] = nullLists && randomBoolean() ? null : List.of();
                marks.add("row none");
                values.add(null);
                continue;
            }
            List<Object> row = new ArrayList<>();
            for (int e = between(1, 6); e > 0; e--) {
                boolean nullElement = nullElements && between(0, 9) == 0;
                marks.add((row.isEmpty() ? "row" : "") + (nullElement ? (row.isEmpty() ? " " : "") + "none" : ""));
                Long value = nullElement ? null : (long) values.size();
                values.add(value);
                row.add(nullElement ? null : Map.of("qty", value));
            }
            rows[r] = row;
        }
        assertTrue("longer than a chunk", marks.size() > 4096);
        MessageType schema = MessageTypeParser.parseMessageType("message m { " + items + " }");
        for (WriterVersion version : WriterVersion.values()) {
            for (int pageSize : new int[] { 512, 1 << 20 }) {
                // A dictionary this small is given up on after the first pages.
                File file = new File(schema, write(schema, version, randomBoolean(), pageSize, 1024, groups(schema, rows)));
                DatasetField qty = value("qty", DataType.LONG);
                assertEquals(items, marks, entries(file, plan(file, qty)));
                assertEquals(items, values, readChild(file, qty));
            }
        }
    }

    /** In a list inside the element, only the first entry of each element is one of the outer list. */
    public void testEntriesOfAnInnerListAreNotElements() throws IOException {
        File file = file(
            TAGS,
            List.of(Map.of("tags", List.of("a", "b")), Map.of(), Map.of("tags", List.of())),
            List.of(Map.of("tags", List.of("x", "y", "z"))),
            Arrays.asList((Object) null),
            null
        );
        assertEquals(List.of("row", "", "", "row", "row none", "row none"), entries(file, plan(file)));
    }

    public void testEntriesOfAnInnerListInLongPages() throws IOException {
        Object[] rows = new Object[between(2000, 3000)];
        List<String> expected = new ArrayList<>();
        int levels = 0;
        for (int r = 0; r < rows.length; r++) {
            List<Object> row = new ArrayList<>();
            for (int e = between(0, 3); e > 0; e--) {
                List<String> tags = randomList(0, 6, () -> "t");
                levels += Math.max(1, tags.size());
                expected.add(row.isEmpty() ? "row" : "");
                row.add(Map.of("tags", tags));
            }
            if (row.isEmpty()) {
                levels++;
                expected.add("row none");
            }
            rows[r] = row;
        }
        assertTrue("longer than a chunk", levels > 4096);
        MessageType schema = MessageTypeParser.parseMessageType(items(TAGS));
        for (WriterVersion version : WriterVersion.values()) {
            for (int pageSize : new int[] { 512, 1 << 20 }) {
                File file = new File(schema, write(schema, version, false, pageSize, 1 << 20, groups(schema, rows)));
                assertEquals(expected, entries(file, plan(file)));
            }
        }
    }

    /** The same column read for the entries of its own list: every level is a position, and still only some start a row. */
    public void testPositionsAreTheEntriesOfTheListAtTheGivenDepth() throws IOException {
        File file = file(
            TAGS,
            List.of(Map.of("tags", List.of("a", "b")), Map.of(), Map.of("tags", List.of())),
            List.of(Map.of("tags", List.of("x", "y", "z"))),
            Arrays.asList((Object) null),
            null
        );
        ColumnDescriptor tags = plan(file).reference().descriptor();
        assertEquals(2, tags.getMaxRepetitionLevel());
        List<Boolean> rowStarts = onRowGroup(file.data(), rowGroup -> {
            ChildPageReader pages = new ChildPageReader(
                rowGroup.getPageReader(tags),
                tags,
                "items.tags",
                FILE,
                2,
                breaker,
                // The outer list's levels, without its inner list: this reads only the row starts, at the inner list's depth.
                MissingElements.of(plan(file).innermost(), plan(file).elementDefLevel(), breaker)
            );
            try (pages) {
                while (pages.allPagesRead() == false) {
                    pages.readPage();
                }
                List<Boolean> starts = new ArrayList<>();
                for (int i = 0; i < pages.rowStarts().size(); i++) {
                    starts.add(pages.rowStarts().get(i));
                }
                return starts;
            }
        });
        assertEquals(List.of(true, false, false, false, true, false, false, true, true), rowStarts);
    }

    /**
     * A list of structs inside the element, in each way to write it, read for its own entries: which start a row, and which
     * have no element because the inner list is empty or null, an outer list has no element, or the inner element is null.
     */
    public void testEntriesOfAListInsideTheElementForEachEncoding() throws IOException {
        for (String encoding : new String[] { "standard", "required-element", "wrapper", "array", "tuple", "two-level" }) {
            String inner = ExpansionPlanTests.list(
                randomFrom("optional", "required"),
                "parts",
                encoding,
                "optional int64 n; optional int64 m;"
            );
            MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x; " + inner));
            DatasetField parts = DatasetField.list(
                "parts",
                true,
                DatasetField.struct("element", true, Map.of("n", value("n", DataType.LONG)))
            );
            ExpansionPlan plan = ExpansionPlan.resolve(schema, request(parts), FILE).plan();
            boolean optionalList = schema.getType("items", "list", "element", "parts").isRepetition(Type.Repetition.OPTIONAL);
            boolean nullElements = plan.steps().get(1).elementOptional();

            SimpleGroupFactory groups = new SimpleGroupFactory(schema);
            List<Group> rows = new ArrayList<>();
            List<String> expected = new ArrayList<>();
            // Two parts, then an element with no parts, and one without the list where it can be null.
            Group first = groups.newGroup();
            Group items = first.addGroup("items");
            Group twoParts = items.addGroup(0).addGroup("element").addGroup("parts");
            part(twoParts.addGroup(0)).append("n", 1L);
            part(twoParts.addGroup(0)).append("n", 2L);
            expected.addAll(List.of("row", ""));
            items.addGroup(0).addGroup("element").addGroup("parts");
            expected.add("none");
            if (optionalList) {
                items.addGroup(0).addGroup("element");
                expected.add("none");
            }
            rows.add(first);
            // An empty outer list, a null one, and one with a null element.
            Group empty = groups.newGroup();
            empty.addGroup("items");
            rows.add(empty);
            rows.add(groups.newGroup());
            Group nullOuter = groups.newGroup();
            nullOuter.addGroup("items").addGroup(0);
            rows.add(nullOuter);
            expected.addAll(List.of("row none", "row none", "row none"));
            if (nullElements) {
                Group nullPart = groups.newGroup();
                Group twoEntries = nullPart.addGroup("items").addGroup(0).addGroup("element").addGroup("parts");
                twoEntries.addGroup(0);
                part(twoEntries.addGroup(0)).append("n", 5L);
                rows.add(nullPart);
                expected.addAll(List.of("row none", ""));
            }
            File file = new File(schema, write(schema, randomFrom(WriterVersion.values()), randomBoolean(), 64, 1 << 20, rows));
            assertEquals(encoding, expected, entries(file, plan, 2));
        }
    }

    /** The element of an entry of a list: a group of its own in the three-level layouts, else the entry. */
    private static Group part(Group entry) {
        GroupType type = entry.getType();
        return type.getFieldCount() == 1 && type.getType(0).isPrimitive() == false ? entry.addGroup(0) : entry;
    }

    /** Below three lists, read for the second: a level below 3 starts an entry of it, which has an element from level 2. */
    public void testEntriesOfTheSecondListAroundAThird() {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { required group a (LIST) { repeated group list { required group element { "
                + "required group b (LIST) { repeated group list { required group element { "
                + "required group c (LIST) { repeated group list { required int64 element; } } } } } } } } }"
        );
        DatasetField b = DatasetField.list("b", true, DatasetField.struct("element", true, Map.of()));
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("element", true, Map.of("b", b)));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, ExpansionRequest.ofChain(a), FILE).plan();
        // No child of b is asked for, so the plan counts its entries on the one column of its element.
        ColumnDescriptor leaf = plan.reference().descriptor();
        assertEquals(schema.getColumns().get(0), leaf);
        assertEquals(3, leaf.getMaxRepetitionLevel());
        assertEquals(3, leaf.getMaxDefinitionLevel());
        ExpansionPlan.Step list = plan.innermost();
        assertEquals("a.b", list.column());
        assertEquals(2, list.depth());
        // Two elements of b and then one, an element of a with an empty b, an element of b with an empty c, and an empty a.
        int[] reps = reps(0, 3, 2, 1, 3, 0, 1, 0);
        int[] defs = defs(3, 3, 3, 3, 3, 1, 2, 0);
        DataPage page = v1(leaf, reps, defs, 0);
        MissingElements missing = MissingElements.of(plan, breaker);
        try (ChildPageReader pages = new ChildPageReader(pages(page), leaf, list.column(), FILE, list.depth(), breaker, missing)) {
            pages.readPage();
            assertEquals(6, pages.rowStarts().size());
            List<Boolean> starts = new ArrayList<>();
            List<Boolean> none = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                starts.add(pages.rowStarts().get(i));
                none.add(missing.isMissing(i));
            }
            assertEquals(List.of(true, false, false, true, false, true), starts);
            assertEquals(List.of(false, false, false, true, false, true), none);
        }
    }

    /** The second page starts in the middle of a row, so only its third entry starts one. */
    public void testRowGoesOnInTheNextPage() {
        int nullElement = VALUE - 2;
        ColumnInfo info = plan().reference();
        for (boolean v2 : new boolean[] { false, true }) {
            int[] firstReps = reps(0, 1);
            int[] firstDefs = defs(VALUE, VALUE);
            int[] nextReps = reps(1, 1, 0);
            int[] nextDefs = defs(VALUE, nullElement, VALUE);
            DataPage first = v2 ? v2(firstReps, firstDefs, 1) : v1(firstReps, firstDefs, 1);
            DataPage next = v2 ? v2(nextReps, nextDefs, 3) : v1(nextReps, nextDefs, 3);
            try (
                MissingElements missing = MissingElements.of(plan(), breaker);
                ChildPageReader pages = childPages(pages(first, next), info.descriptor(), "items.x", missing);
                PageColumnReader values = PageColumnReader.ofListChild(pages, info.descriptor(), info, "items.x", null, warnings::add);
                Block block = values.readBatch(5, blockFactory)
            ) {
                assertEquals(Arrays.asList(1L, 2L, 3L, null, 4L), values(block));
                List<Boolean> starts = new ArrayList<>();
                List<Boolean> none = new ArrayList<>();
                for (int i = 0; i < 5; i++) {
                    starts.add(pages.rowStarts().get(i));
                    none.add(missing.isMissing(i));
                }
                assertEquals(List.of(true, false, false, false, true), starts);
                assertEquals(List.of(false, false, false, true, false), none);
            }
        }
    }

    /** A page of a file with page indexes says which row it starts at, which is no position among its entries. */
    public void testFirstRowOfAPageIsNotAPosition() {
        ColumnInfo info = plan().reference();
        int[] reps = reps(0, 1, 0, 0, 1);
        int[] defs = defs(VALUE, VALUE, VALUE, VALUE, VALUE);
        for (DataPage page : List.of(v1(reps, defs, 1), v2(reps, defs, 1))) {
            assertTrue(page.getFirstRowIndex().isPresent());
            try (
                ChildPageReader pages = childPages(pages(page), info.descriptor(), "items.x", MissingElements.of(plan(), breaker));
                PageColumnReader values = PageColumnReader.ofListChild(pages, info.descriptor(), info, "items.x", null, warnings::add)
            ) {
                values.skipRows(3);
                try (Block block = values.readBatch(2, blockFactory)) {
                    assertEquals(List.of(4L, 5L), values(block));
                }
            }
        }
    }

    /** A child of every type reads as a top-level column of the same values does, from each page version and encoding. */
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
            CloseableIterator<Page> pages = new ParquetFormatReader(blockFactory).read(
                ExpansionPlanTests.storageObject(file.data()),
                context
            )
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
        assertEquals(desc, flat, readChild(file, value("v", read)));
    }

    public void testWarningsNameTheChildAsTheQueryDoes() throws IOException {
        File file = file(
            "optional int64 ts (TIMESTAMP(MICROS,true));",
            List.of(Map.of("ts", Long.MAX_VALUE), Map.of("ts", 1_000L)),
            List.of(Map.of("ts", Long.MIN_VALUE))
        );
        assertEquals(Arrays.asList(null, 1_000_000L, null), readChild(file, value("ts", DataType.DATE_NANOS)));
        assertFalse(warnings.isEmpty());
        for (String warning : warnings) {
            assertThat(warning, containsString("column [items.ts]: timestamps outside the [date_nanos] range"));
        }
    }

    public void testConversionFailureNamesTheChildAsTheQueryDoes() throws IOException {
        File file = file("optional int64 qty;", List.of(Map.of("qty", -1L)));
        Exception e = expectThrows(Exception.class, () -> readChild(file, value("qty", DataType.UNSIGNED_LONG)));
        assertThat(e.getMessage(), containsString("column [items.qty]: cannot read [long] as [unsigned_long]"));
    }

    public void testBitPackedLevelsAreRefused() {
        assertLevelsRefused("repetition", Encoding.BIT_PACKED, Encoding.RLE);
        assertLevelsRefused("definition", Encoding.RLE, Encoding.BIT_PACKED);
    }

    private void assertLevelsRefused(String levels, Encoding repetition, Encoding definition) {
        DataPageV1 page = v1(reps(0), defs(4), 1);
        int size = page.getUncompressedSize();
        DataPage bitPacked = new DataPageV1(page.getBytes(), 1, size, statistics(), repetition, definition, Encoding.PLAIN);
        try (
            ChildPageReader x = childPages(
                pages(bitPacked),
                plan().reference().descriptor(),
                "items.x",
                MissingElements.of(plan(), breaker)
            )
        ) {
            assertEquals(
                "Failed to read Parquet column [items.x] in file ["
                    + FILE
                    + "]: the "
                    + levels
                    + " levels use the unsupported encoding [BIT_PACKED]",
                expectThrows(IllegalArgumentException.class, x::readPage).getMessage()
            );
        }
    }

    /** A level the schema has no place for must not pass for one that continues a row. */
    public void testLevelAboveTheMaximumIsRefused() {
        int[] reps = new int[16];
        Arrays.fill(reps, 8, 16, 2);
        int[] defs = new int[16];
        Arrays.fill(defs, VALUE);
        for (DataPage page : List.of(v1(reps, defs, 1), v2(reps, defs, 1))) {
            try (
                ChildPageReader x = childPages(pages(page), plan().reference().descriptor(), "items.x", MissingElements.of(plan(), breaker))
            ) {
                assertEquals(
                    "Failed to read Parquet column [items.x] in file [" + FILE + "]: repetition levels: level [2] is outside [0, 1]",
                    expectThrows(IllegalArgumentException.class, x::readPage).getMessage()
                );
            }
        }
    }

    /** A column inside a list of the element starts the row group with a row too: a first level that continues that list is refused. */
    public void testInnerListThatStartsInsideAnElementIsRefused() {
        ExpansionPlan plan = ExpansionPlan.resolve(MessageTypeParser.parseMessageType(items(TAGS)), request(), FILE).plan();
        int value = plan.reference().descriptor().getMaxDefinitionLevel();
        DataPage page = v1(reps(2, 0), 2, defs(value, value), 1);
        try (ChildPageReader tags = childPages(pages(page), plan.reference().descriptor(), "items", MissingElements.of(plan, breaker))) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, tags::readPage);
            assertThat(e.getMessage(), containsString("the row group starts inside a list of an element"));
        }
    }

    /**
     * A level that goes on in a list inside the element needs that list to have an entry, there and at the level before:
     * after an empty list, where the list inside is itself null, and when the level before is in another page.
     */
    public void testInnerListThatGoesOnWithoutAnEntryIsRefused() {
        ExpansionPlan plan = ExpansionPlan.resolve(MessageTypeParser.parseMessageType(items(TAGS)), request(), FILE).plan();
        int value = plan.reference().descriptor().getMaxDefinitionLevel();
        List<List<DataPage>> damaged = List.of(
            List.of(v1(reps(0, 2), 2, defs(1, value), 1)),
            List.of(v1(reps(0, 2), 2, defs(value, value - 3), 1)),
            List.of(v1(reps(0), 2, defs(1), 1), v1(reps(2), 2, defs(value), 1))
        );
        for (List<DataPage> pages : damaged) {
            try (
                ChildPageReader tags = childPages(
                    pages(pages.toArray(DataPage[]::new)),
                    plan.reference().descriptor(),
                    "items",
                    MissingElements.of(plan, breaker)
                )
            ) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> {
                    while (tags.readPage() != null) {
                    }
                });
                assertThat(e.getMessage(), containsString("a list inside an element goes on where it has no entry"));
            }
        }
        // Two tags of one element, an element whose tags are null, and an empty list of elements: nothing is refused.
        DataPage valid = v1(reps(0, 2, 1, 0), 2, defs(value, value, value - 3, 1), 1);
        try (ChildPageReader tags = childPages(pages(valid), plan.reference().descriptor(), "items", MissingElements.of(plan, breaker))) {
            assertNotNull(tags.readPage());
            assertEquals(3, tags.rowStarts().size());
        }
    }

    /** The same for the levels that say which elements are missing. */
    public void testDefinitionLevelAboveTheMaximumIsRefused() {
        int[] reps = new int[16];
        int[] defs = new int[16];
        Arrays.fill(defs, VALUE);
        defs[9] = VALUE + 1;
        for (DataPage page : List.of(v1(reps, defs, 1), v2(reps, defs, 1))) {
            try (
                MissingElements missing = MissingElements.of(plan(), breaker);
                ChildPageReader x = childPages(pages(page), plan().reference().descriptor(), "items.x", missing)
            ) {
                assertEquals(
                    "Failed to read Parquet column [items.x] in file [" + FILE + "]: definition levels: level [5] is outside [0, 4]",
                    expectThrows(IllegalArgumentException.class, x::readPage).getMessage()
                );
            }
        }
    }

    /** A page that says it has more entries than can be counted is refused before any of them is read. */
    public void testPageWithMoreEntriesThanCanBeKeptIsRefused() {
        DataPageV2 first = levelsPage(64);
        DataPageV2 small = levelsPage(8);
        DataPageV2 huge = DataPageV2.uncompressed(
            small.getRowCount(),
            small.getNullCount(),
            Integer.MAX_VALUE - 10,
            small.getRepetitionLevels(),
            small.getDefinitionLevels(),
            small.getDataEncoding(),
            small.getData(),
            small.getStatistics()
        );
        try (
            ChildPageReader x = childPages(
                pages(first, huge),
                plan().reference().descriptor(),
                "items.x",
                MissingElements.of(plan(), breaker)
            )
        ) {
            assertNotNull(x.readPage());
            assertEquals(
                "Failed to read Parquet column [items.x] in file ["
                    + FILE
                    + "]: the page has ["
                    + (Integer.MAX_VALUE - 10)
                    + "] entries after [64] that are not read yet",
                expectThrows(IllegalArgumentException.class, x::readPage).getMessage()
            );
        }
    }

    /** The decoder of the levels keeps a copy of a packed run, so the longest levels of a page so far are charged until it closes. */
    public void testLevelsAreCharged() {
        DataPageV2 first = levelsPage(64);
        DataPageV2 longer = levelsPage(512);
        DataPageV2 shorter = levelsPage(8);
        long most = longer.getRepetitionLevels().size() + longer.getDefinitionLevels().size();
        assertThat(most, greaterThan(first.getRepetitionLevels().size()));
        assertThat(shorter.getRepetitionLevels().size(), lessThan(first.getRepetitionLevels().size()));
        long[] charged = new long[1];
        CircuitBreaker counting = new LimitedBreaker("levels", ByteSizeValue.ofMb(1)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                if (label.equals("parquet list levels")) {
                    charged[0] += bytes;
                }
            }
        };
        ColumnDescriptor x = plan().reference().descriptor();
        PageReader pages = pages(first, longer, shorter);
        try (ChildPageReader reader = new ChildPageReader(pages, x, "items.x", FILE, 1, counting, MissingElements.of(plan(), counting))) {
            assertNotNull(reader.readPage());
            long firstLevels = first.getRepetitionLevels().size() + first.getDefinitionLevels().size();
            assertEquals(firstLevels, charged[0]);
            long base = counting.getUsed() - firstLevels;
            assertNotNull(reader.readPage());
            assertEquals(most, charged[0]);
            assertNotNull(reader.readPage());
            assertEquals(most, charged[0]);
            // The copy only grows, so a shorter page gives nothing back.
            assertEquals(base + most, counting.getUsed());
        }
        assertEquals(0, counting.getUsed());
    }

    /** Rows of three entries, so that the repetition levels are packed and grow with the page. */
    private static DataPageV2 levelsPage(int entries) {
        int[] reps = new int[entries];
        int[] defs = new int[entries];
        for (int i = 0; i < entries; i++) {
            reps[i] = i % 3 == 0 ? 0 : 1;
            defs[i] = VALUE;
        }
        return (DataPageV2) v2(reps, defs, 1);
    }

    /** A page that is cut off, or whose levels are said to be longer than it is. */
    public void testTruncatedPageIsRefused() {
        byte[] tooLong = new byte[8];
        tooLong[0] = 100;
        Map<byte[], String> pages = Map.of(
            new byte[2],
            "the page ends before the length of its repetition levels",
            tooLong,
            "the repetition levels are longer than the page",
            new byte[] { -1, -1, -1, -1, 0, 0 },
            "the repetition levels are longer than the page",
            // A run of repetition levels without its value, before definition levels of no length.
            new byte[] { 1, 0, 0, 0, 2, 0, 0, 0, 0 },
            "repetition levels: Truncated padded level value",
            // Nothing after the repetition levels.
            new byte[4],
            "definition levels: Truncated level payload",
            new byte[] { 0, 0, 0, 0, -1, -1, -1, -1 },
            "definition levels: Truncated level payload"
        );
        pages.forEach((bytes, expected) -> {
            DataPage page = new DataPageV1(
                BytesInput.from(bytes),
                1,
                bytes.length,
                statistics(),
                Encoding.RLE,
                Encoding.RLE,
                Encoding.PLAIN
            );
            try (
                MissingElements missing = MissingElements.of(plan(), breaker);
                ChildPageReader x = childPages(pages(page), plan().reference().descriptor(), "items.x", missing)
            ) {
                assertEquals(
                    "Failed to read Parquet column [items.x] in file [" + FILE + "]: " + expected,
                    expectThrows(IllegalArgumentException.class, x::readPage).getMessage()
                );
            }
        });
    }

    public void testReadFailureNamesTheChildAndTheFile() {
        InputStream broken = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("broken");
            }
        };
        DataPage page = new DataPageV1(BytesInput.from(broken, 8), 1, 8, statistics(), Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
        try (ChildPageReader x = childPages(pages(page), plan().reference().descriptor(), "items.x", MissingElements.of(plan(), breaker))) {
            Exception e = expectThrows(Exception.class, x::readPage);
            assertThat(e.getMessage(), containsString("Failed to read Parquet column [items.x] in file [" + FILE + "]"));
        }
    }

    private ExpansionPlan plan(File file, DatasetField... read) {
        return ExpansionPlan.resolve(file.schema(), request(read), FILE).plan();
    }

    /** The dictionary page is read through this as well, by the decoder of the values. */
    public void testDictionaryReadFailureNamesTheChildAndTheFile() {
        PageReader broken = new PageReader() {
            @Override
            public DictionaryPage readDictionaryPage() {
                throw new ParquetDecodingException("could not decompress");
            }

            @Override
            public long getTotalValueCount() {
                return 1;
            }

            @Override
            public DataPage readPage() {
                return null;
            }
        };
        try (ChildPageReader x = childPages(broken, plan().reference().descriptor(), "items.x", MissingElements.of(plan(), breaker))) {
            Exception e = expectThrows(ParquetDecodingException.class, x::readDictionaryPage);
            assertEquals("Failed to read Parquet column [items.x] in file [" + FILE + "]: could not decompress", e.getMessage());
        }
    }

    /** A page source that fails inside a join: the failure is named once, as one thrown directly. */
    public void testFailureInsideAJoinIsNamedOnce() {
        PageReader broken = new PageReader() {
            @Override
            public DictionaryPage readDictionaryPage() {
                throw new CompletionException(new ParquetDecodingException("could not decompress"));
            }

            @Override
            public long getTotalValueCount() {
                return 1;
            }

            @Override
            public DataPage readPage() {
                return null;
            }
        };
        try (ChildPageReader x = childPages(broken, plan().reference().descriptor(), "items.x", MissingElements.of(plan(), breaker))) {
            ParquetReadFailures.Placed e = (ParquetReadFailures.Placed) expectThrows(ParquetDecodingException.class, x::readDictionaryPage);
            assertEquals(
                "Failed to read Parquet column [items.x] in file [" + FILE + "]: could not decompress",
                ((Exception) e).getMessage()
            );
        }
    }

    private ChildPageReader childPages(PageReader pages, ColumnDescriptor leaf, String name, MissingElements levels) {
        return new ChildPageReader(pages, leaf, name, FILE, 1, breaker, levels);
    }

    /** Every value of one child, decoded by the reader of flat columns. */
    private List<Object> readChild(File file, DatasetField child) throws IOException {
        ColumnInfo info = plan(file, child).fields().get(0).info();
        ColumnDescriptor leaf = info.descriptor();
        String name = "items." + child.name();
        return onRowGroup(file.data(), rowGroup -> {
            List<Object> out = new ArrayList<>();
            ChildPageReader pages = childPages(rowGroup.getPageReader(leaf), leaf, name, MissingElements.of(plan(file, child), breaker));
            try (pages; PageColumnReader values = PageColumnReader.ofListChild(pages, leaf, info, name, null, warnings::add)) {
                for (int count = values.positionsLeftInPage(); count > 0; count = values.positionsLeftInPage()) {
                    try (Block block = values.readBatch(count, blockFactory)) {
                        out.addAll(values(block));
                    }
                }
            }
            return out;
        });
    }

    /** What each entry of the reference is: {@code row} starts a row, {@code none} has no element. */
    private List<String> entries(File file, ExpansionPlan plan) throws IOException {
        return entries(file, plan, 1);
    }

    /** @param listDepth of the list whose entries they are */
    private List<String> entries(File file, ExpansionPlan plan, int listDepth) throws IOException {
        ColumnDescriptor leaf = plan.reference().descriptor();
        return onRowGroup(file.data(), rowGroup -> {
            try (
                MissingElements missing = MissingElements.of(plan, breaker);
                ChildPageReader pages = new ChildPageReader(rowGroup.getPageReader(leaf), leaf, "items", FILE, listDepth, breaker, missing)
            ) {
                List<String> out = new ArrayList<>();
                while (pages.allPagesRead() == false) {
                    pages.readPage();
                    int taken = pages.allPagesRead() ? pages.rowStarts().size() : between(0, pages.rowStarts().size());
                    for (int i = 0; i < taken; i++) {
                        List<String> marks = new ArrayList<>();
                        if (pages.rowStarts().get(i)) {
                            marks.add("row");
                        }
                        if (missing.isMissing(i)) {
                            marks.add("none");
                        }
                        out.add(String.join(" ", marks));
                    }
                    pages.drop(taken);
                }
                return out;
            }
        });
    }
}
