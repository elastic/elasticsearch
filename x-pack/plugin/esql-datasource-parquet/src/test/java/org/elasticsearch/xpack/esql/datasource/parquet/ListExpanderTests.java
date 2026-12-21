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
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.compression.CompressionCodecFactory.BytesInputCompressor;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.datasource.parquet.ListExpander.Expanded;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class ListExpanderTests extends ListReadTestCase {

    /** The row group the expander is told it reads, from 0. */
    private static final int ROW_GROUP = 2;

    /** Where values that cannot be converted are reported, as null; {@code null} fails the read instead. */
    private SkipWarnings coercionWarnings;
    private boolean dropsFailed;

    /** Two elements, an empty list, a null list, an element without a field, and a null element beside a real one: a row each. */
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
                "4: [null, null, null]",
                "4: [null, 4, d]"
            ),
            expand(file, between(1, 10), row -> true, read)
        );
    }

    /** Random lists, pages, batch sizes and filters give what expanding the same rows in memory gives. */
    public void testMatchesExpandingInMemory() throws IOException {
        String fields = "optional binary sku (STRING); optional int64 qty; optional boolean ok; optional double price;";
        String standard = items(fields);
        assertMatchesExpandingInMemory(standard, randomFrom(0, 2, 5));
        assertMatchesExpandingInMemory(standard.replace("optional group element", "required group element"), 0);
        // Two levels: the repeated group is the element.
        assertMatchesExpandingInMemory("message m { optional group items (LIST) { repeated group entry { " + fields + " } } }", 0);
    }

    private void assertMatchesExpandingInMemory(String schema, int nullElements) throws IOException {
        warnings.clear();
        Object[] rows = new Object[between(1, 400)];
        for (int r = 0; r < rows.length; r++) {
            rows[r] = randomRow(rarely() ? 300 : 6, nullElements);
        }
        File file = file(MessageTypeParser.parseMessageType(schema), rows);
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
        for (int r = 0; r < rows.length; r++) {
            if (keep[r] == false) {
                continue;
            }
            List<?> elements = rows[r] == null ? List.of() : (List<?>) rows[r];
            // A null or empty list is one entry without an element.
            for (Object element : elements.isEmpty() ? Arrays.asList((Object) null) : elements) {
                expected.add(r + ": " + read.stream().map(f -> element == null ? null : ((Map<?, ?>) element).get(f.name())).toList());
            }
        }
        List<String> actual = expand(file, randomFrom(1, 7, 64, 100, 5000), r -> keep[r], read.toArray(DatasetField[]::new));
        assertEquals(schema, expected, actual);
        assertEquals("nothing is left out, so nothing warns", List.of(), warnings);
    }

    /**
     * Children whose levels do not end at the same depth agree on which entries are elements: a required one, an optional
     * one, and one inside an optional struct. Each is the reference of some subset.
     */
    public void testChildrenOfDifferentDepthsAgreeOnElements() throws IOException {
        String fields = "optional int64 x; required int64 y; optional group g { optional int64 z; }";
        String optionalElement = items(fields);
        assertChildrenOfDifferentDepths(optionalElement, true);
        assertChildrenOfDifferentDepths(optionalElement.replace("optional group element", "required group element"), false);
    }

    private void assertChildrenOfDifferentDepths(String schema, boolean nullElements) throws IOException {
        List<Object> rows = new ArrayList<>();
        long y = 0;
        for (int i = between(1, 300); i > 0; i--) {
            List<Object> elements = new ArrayList<>();
            if (nullElements) {
                elements.add(null);
            }
            elements.add(Map.of("x", y, "y", y, "g", Map.of("z", y++)));
            elements.add(Map.of("y", y, "g", Map.of("z", y++)));
            elements.add(Map.of("x", y, "y", y++));
            elements.add(Map.of("x", y, "y", y++, "g", Map.of()));
            rows.add(elements);
            rows.add(List.of());
            rows.add(null);
            rows.add(List.of(Map.of("x", y, "y", y, "g", Map.of("z", y++))));
        }
        File file = file(MessageTypeParser.parseMessageType(schema), rows.toArray());
        List<DatasetField> all = List.of(value("g.z", DataType.LONG), value("x", DataType.LONG), value("y", DataType.LONG));
        for (int subset = 1; subset < 1 << all.size(); subset++) {
            int chosen = subset;
            List<DatasetField> read = IntStream.range(0, all.size()).filter(i -> (chosen & 1 << i) != 0).mapToObj(all::get).toList();
            List<String> expected = new ArrayList<>();
            for (int r = 0; r < rows.size(); r++) {
                List<?> elements = rows.get(r) == null ? List.of() : (List<?>) rows.get(r);
                for (Object element : elements.isEmpty() ? Arrays.asList((Object) null) : elements) {
                    expected.add(r + ": " + read.stream().map(f -> childOf((Map<?, ?>) element, f.name())).toList());
                }
            }
            warnings.clear();
            String reading = schema + " reading " + read.stream().map(DatasetField::name).toList();
            DatasetField[] children = read.toArray(DatasetField[]::new);
            assertEquals(reading, expected, expand(file, randomFrom(1, 7, 64, 5000), row -> true, children));
            assertEquals(reading, List.of(), warnings);
        }
    }

    /** The value at a dotted path below an element, or null where the element or a struct on the way is missing. */
    private static Object childOf(Map<?, ?> element, String path) {
        Object value = element;
        for (String name : path.split("\\.")) {
            value = value == null ? null : ((Map<?, ?>) value).get(name);
        }
        return value;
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
                    Expanded expanded = filter
                        ? readBatch(expander, kept, 250, blockFactory)
                        : readBatch(expander, null, expander.rows(), blockFactory)
                ) {
                    assertEquals(filter ? 500 : 1000, expanded.rows().length);
                    assertNotNull(((BytesRefBlock) expanded.children()[0]).asOrdinals());
                    List<String> first = filter ? List.of("a0", "b", "a2", "b", "a1") : List.of("a0", "b", "a1", "b", "a2");
                    assertEquals(first, values(expanded.children()[0]).subList(0, 5));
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
                try (Expanded expanded = readBatch(expander, null, expander.rows(), blockFactory)) {
                    batches.add(expander.rows() + " rows, " + expanded.rows().length + " out, again " + expanded.lastRowGoesOn());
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

    /** After a read that failed, the children no longer stand at the same entry, so nothing more is read. */
    public void testNothingIsReadAfterAFailedRead() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0, 1), defs(VALUE, VALUE, VALUE), 1)),
            "y",
            pages(page(reps(0, 1, 0), defs(VALUE, VALUE, VALUE), 1))
        );
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]),
                true,
                2,
                100,
                blockFactory
            )
        ) {
            assertTrue(expander.nextBatch(64));
            expectThrows(IllegalArgumentException.class, () -> readBatch(expander, null, 2, blockFactory));
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> expander.nextBatch(64));
            assertEquals("a read of [items] failed, so no more of it can be read", e.getMessage());
            expectThrows(IllegalStateException.class, () -> readBatch(expander, null, 2, blockFactory));
        }
    }

    /** The same when it is the next page that cannot be read: its levels are taken when a batch asks for them. */
    public void testNothingIsReadAfterAFailedBatch() {
        DataPage good = v1(reps(0), defs(VALUE), 1);
        DataPage damaged = v1(reps(0), defs(VALUE + 1), 2);
        Map<String, PageReader> pages = Map.of("x", pages(good, damaged), "y", pages(good, damaged));
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]),
                true,
                2,
                100,
                blockFactory
            )
        ) {
            assertTrue(expander.nextBatch(64));
            readBatch(expander, null, expander.rows(), blockFactory).close();
            expectThrows(IllegalArgumentException.class, () -> expander.nextBatch(64));
            expectThrows(IllegalStateException.class, () -> expander.nextBatch(64));
            expectThrows(IllegalStateException.class, expander::hasMore);
        }
        // A failure found at the end of the row group: a child with a page after the entries it says it has.
        Map<String, PageReader> tooLong = Map.of(
            "x",
            pages(v1(reps(0, 0), defs(VALUE, VALUE), 1)),
            "y",
            pagesSaying(2, v1(reps(0, 0), defs(VALUE, VALUE), 1), v1(reps(0), defs(VALUE), 3))
        );
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> tooLong.get(leaf.getPath()[leaf.getPath().length - 1]),
                true,
                2,
                100,
                blockFactory
            )
        ) {
            assertTrue(expander.nextBatch(64));
            readBatch(expander, null, expander.rows(), blockFactory).close();
            expectThrows(IllegalArgumentException.class, expander::hasMore);
            expectThrows(IllegalStateException.class, expander::hasMore);
        }
        // A refusal of nextBatch itself: the row group says it has one row, and its page starts two.
        Map<String, PageReader> twoRows = Map.of(
            "x",
            pages(v1(reps(0, 0), defs(VALUE, VALUE), 1)),
            "y",
            pages(v1(reps(0, 0), defs(VALUE, VALUE), 1))
        );
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> twoRows.get(leaf.getPath()[leaf.getPath().length - 1]),
                true,
                1,
                100,
                blockFactory
            )
        ) {
            expectThrows(IllegalArgumentException.class, () -> expander.nextBatch(64));
            expectThrows(IllegalStateException.class, () -> expander.read(null, 0, blockFactory));
            expectThrows(IllegalStateException.class, expander::hasMore);
        }
    }

    /** A plan for a list and the list inside its element is refused: this reads the entries of one list. */
    public void testPlanOfAChainIsRefused() {
        MessageType schema = MessageTypeParser.parseMessageType(
            items("optional int64 x; optional group parts (LIST) { repeated group list { optional group element { optional int64 n; } } }")
        );
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("n", value("n", DataType.LONG))));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request(value("x", DataType.LONG), parts), FILE).plan();
        assertEquals(2, plan.steps().size());
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> new RowExpansion(plan, List.of(), FILE, blockFactory, false, null, null)
        );
        assertEquals("cannot expand [items.parts]: a list inside an element of [items] is not expanded", e.getMessage());
    }

    public void testChildrenDisagreeingOnEntryCountsFail() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 1, 1), defs(4, 4, 4), 1)),
            "y",
            pages(page(reps(0, 1), defs(4, 4), 1))
        );
        assertMalformed("[items.y] has [2] entries in the row group after row [100] where [items.x] has [3]", pages, 1);
    }

    /**
     * With only the first pages of each column, as a limit fetches them, a column's count says nothing of its pages. A child
     * whose pages end before the reference's still fails: the batch that would need its next entry.
     */
    public void testChildWithFewerEntriesAmongTheFirstPagesFails() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pagesSaying(400, page(reps(0, 1, 1, 1), defs(4, 4, 4, 4), 1)),
            "y",
            pagesSaying(400, page(reps(0, 1), defs(4, 4), 1))
        );
        Function<ColumnDescriptor, PageReader> byName = leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]);
        try (ListExpander expander = expander(plan(), byName, false, 100, 100, blockFactory)) {
            // A batch ends where a page of any child does, so the first has the two entries both have.
            assertTrue(expander.nextBatch(64));
            readBatch(expander, null, expander.rows(), blockFactory).close();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> expander.nextBatch(64));
            assertThat(e.getMessage(), containsString("[items.y] has [0] entries where [items.x] has more, after row [101]"));
        }
    }

    /** A column whose pages hold fewer entries than it says it has: the count agrees with the other child, the pages do not. */
    public void testPagesThatEndBeforeTheEntriesOfTheColumnFail() {
        for (int maxEntries : new int[] { 1, 2, 3, 64 }) {
            Map<String, PageReader> shortChild = Map.of(
                "x",
                pages(page(reps(0, 1, 1, 1), defs(4, 4, 4, 4), 1)),
                "y",
                pagesSaying(4, page(reps(0, 1), defs(4, 4), 1))
            );
            assertMalformed(
                "the pages of [items.y] end before the [4] entries it has in the row group after row [100]",
                shortChild,
                1,
                maxEntries
            );
            Map<String, PageReader> shortReference = Map.of(
                "x",
                pagesSaying(4, page(reps(0, 1), defs(4, 4), 1)),
                "y",
                pages(page(reps(0, 1, 1, 1), defs(4, 4, 4, 4), 1))
            );
            assertMalformed(
                "the pages of [items.x] end before the [4] entries it has in the row group after row [100]",
                shortReference,
                1,
                maxEntries
            );
        }
        // Also when the reference has no pages at all, and when the caller only asks whether there is more.
        Map<String, PageReader> none = Map.of("x", pagesSaying(2), "y", pagesSaying(2));
        assertMalformed("the pages of [items.x] end before the [2] entries it has in the row group after row [100]", none, 1);
        try (ListExpander expander = expander(plan(), leaf -> pagesSaying(2), true, 1, 100, blockFactory)) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, expander::hasMore);
            assertThat(e.getMessage(), containsString("the pages of [items.x] end before the [2] entries"));
        }
    }

    /** A column whose pages hold more entries than it says it has: the page after its last one by the count is not data. */
    public void testPagesThatGoOnAfterTheEntriesOfTheColumnFail() {
        String tooMany = "Failed to read Parquet column [items.x] in file ["
            + FILE
            + "]: the pages hold more than the [2] entries of the column";
        for (boolean v2 : new boolean[] { false, true }) {
            for (int maxEntries : new int[] { 1, 64 }) {
                // Both children go on with the last row in a page after their count, and then only the reference does.
                for (boolean both : new boolean[] { true, false }) {
                    Map<String, PageReader> pages = Map.of("x", pastTheCount(v2, true), "y", pastTheCount(v2, both));
                    IllegalArgumentException e = expectThrows(
                        IllegalArgumentException.class,
                        () -> expand(plan(), pages::get, 1, 100, maxEntries, row -> true, blockFactory)
                    );
                    assertEquals(tooMany, e.getMessage());
                }
            }
        }
        // A child that is not the reference, with a page of its own after its count.
        Map<String, PageReader> child = Map.of("x", pastTheCount(false, false), "y", pastTheCount(false, true));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan(), child::get, 1, 100, 64, row -> true, blockFactory)
        );
        assertThat(e.getMessage(), containsString(tooMany.replace("items.x", "items.y")));
    }

    /** Two entries of one row, by the count and in the first page; {@code more} adds a page that goes on with the row. */
    private static PageReader pastTheCount(boolean v2, boolean more) {
        DataPage first = v2 ? v2(reps(0, 1), defs(4, 4), 1) : v1(reps(0, 1), defs(4, 4), 1);
        DataPage extra = v2 ? v2(reps(1), defs(4), 1) : v1(reps(1), defs(4), 1);
        return more ? pagesSaying(2, first, extra) : pages(first);
    }

    public void testValueWhereTheReferenceHasNoElementFails() {
        for (int def : new int[] { NULL_LIST, EMPTY_LIST, NULL_ELEMENT }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                pages(page(reps(0, 0), defs(VALUE, def), 1)),
                "y",
                pages(page(reps(0, 0), defs(VALUE, VALUE), 1))
            );
            assertMalformed("[items.x] has no element in row [102] where [items.y] has one", pages, 2);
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
        assertThat(e.getMessage(), containsString("[items.x] has no element in row [103] where [items.y] has one"));
    }

    /** A child with a null where the reference has an element says whether it has the element too. */
    public void testChildWithoutAnElementWhereTheReferenceHasOneFails() {
        for (int def : new int[] { NULL_LIST, EMPTY_LIST, NULL_ELEMENT }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                pages(page(reps(0, 0), defs(VALUE, randomFrom(VALUE, NULL_FIELD)), 1)),
                "y",
                pages(page(reps(0, 0), defs(VALUE, def), 1))
            );
            assertMalformed("[items.y] has no element in row [102] where [items.x] has one", pages, 2);
        }
        // The other way round, where the child has no value to give it away.
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0), defs(VALUE, NULL_ELEMENT), 1)),
            "y",
            pages(page(reps(0, 0), defs(VALUE, NULL_FIELD), 1))
        );
        assertMalformed("[items.x] has no element in row [102] where [items.y] has one", pages, 2);
        // After entries that agree, in another word of bits and, with 64 entries to a batch, another batch.
        int agreed = between(64, 200);
        int[] reps = new int[agreed + 1];
        int[] x = new int[agreed + 1];
        Arrays.fill(x, VALUE);
        int[] y = x.clone();
        y[agreed] = NULL_ELEMENT;
        pages = Map.of("x", pages(page(reps, x, 1)), "y", pages(page(reps, y, 1)));
        assertMalformed("[items.y] has no element in row [" + (101 + agreed) + "] where [items.x] has one", pages, agreed + 1);
    }

    /** A level no element can have, in a child that is not the reference, would bind the next value to the wrong element. */
    public void testLevelAboveTheMaximumInAChildFails() {
        PageReader x = pages(page(reps(0, 1, 0), defs(VALUE, VALUE, VALUE), 1));
        PageReader y = pages(page(reps(0, 1, 0), defs(VALUE, VALUE + 1, VALUE), 1));
        Exception e = expectThrows(IllegalArgumentException.class, () -> expandFake(Map.of("x", x, "y", y), 2, 64));
        assertThat(e.getMessage(), containsString("Failed to read Parquet column [items.y] in file [" + FILE + "]: definition levels"));
        assertThat(e.getMessage(), containsString("definition levels: level [5] is outside [0, 4]"));
    }

    /** The same when the value cannot be converted, in a read that fails on such a value: the file is malformed first. */
    public void testUnconvertibleValueWhereTheReferenceHasNoElementFails() {
        // A strict read with nothing to drop: converting first would fail on the value, not on the damage.
        dropsFailed = false;
        coercionWarnings = null;
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x; optional int64 y;"));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request(value("x", DataType.LONG), value("y", DataType.UNSIGNED_LONG)), FILE)
            .plan();
        assertSame(plan.fields().get(0).info(), plan.reference());
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0), defs(VALUE, EMPTY_LIST), 1)),
            "y",
            pages(page(reps(0, 0), defs(VALUE, VALUE), -5))
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan, pages::get, 2, 100, 64, row -> true, blockFactory)
        );
        assertThat(e.getMessage(), containsString("[items.x] has no element in row [102] where [items.y] has one"));
    }

    /**
     * The reference's own value cannot be converted and another child is damaged: the file is malformed, in every error mode,
     * and nothing is said about the value.
     */
    public void testUnconvertibleValueInTheReferenceBesideADamagedChildFails() {
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x; optional int64 y;"));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request(value("x", DataType.UNSIGNED_LONG), value("y", DataType.LONG)), FILE)
            .plan();
        assertSame(plan.fields().get(0).info(), plan.reference());
        for (boolean strict : new boolean[] { true, false }) {
            dropsFailed = strict == false && randomBoolean();
            coercionWarnings = strict ? null : new SkipWarnings("conversion", warnings::add);
            warnings.clear();
            Map<String, PageReader> pages = Map.of(
                "x",
                pages(page(reps(0, 0), defs(VALUE, VALUE), -5)),
                "y",
                pages(page(reps(0, 0), defs(VALUE, EMPTY_LIST), 1))
            );
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> expand(plan, pages::get, 2, 100, 64, row -> true, blockFactory)
            );
            assertThat(e.getMessage(), containsString("[items.y] has no element in row [102] where [items.x] has one"));
            assertEquals(List.of(), warnings);
        }
    }

    /**
     * Two children that have no element at an entry, each for another reason: no list, an empty list or a null element. The
     * rows would be the same, but the file says two things of one list.
     */
    public void testChildrenWithoutAnElementForDifferentReasonsFail() {
        int[] kinds = { NULL_LIST, EMPTY_LIST, NULL_ELEMENT };
        for (int x : kinds) {
            for (int y : kinds) {
                for (boolean v2 : new boolean[] { false, true }) {
                    int[] reps = reps(0, 0, 0);
                    int[] xs = defs(VALUE, x, VALUE);
                    int[] ys = defs(VALUE, y, VALUE);
                    Map<String, PageReader> pages = Map.of(
                        "x",
                        pages(v2 ? v2(reps, xs, 1) : v1(reps, xs, 1)),
                        "y",
                        pages(v2 ? v2(reps, ys, 1) : v1(reps, ys, 1))
                    );
                    if (x == y) {
                        assertEquals(List.of("0: [1, 1]", "1: [null, null]", "2: [2, 2]"), expandFake(pages, 3, 64));
                    } else {
                        assertMalformed("[items.y] and [items.x] have no element in row [102] for different reasons", pages, 3);
                    }
                }
            }
        }
        // After a word of bits, and found whatever the batch is.
        int agreed = between(64, 200);
        int[] reps = new int[agreed + 1];
        int[] xs = new int[agreed + 1];
        Arrays.fill(xs, VALUE);
        int[] ys = xs.clone();
        xs[agreed] = EMPTY_LIST;
        ys[agreed] = NULL_LIST;
        for (int batch : new int[] { 1, 64, 1000 }) {
            Map<String, PageReader> pages = Map.of("x", pages(page(reps, xs, 1)), "y", pages(page(reps, ys, 1)));
            assertMalformed("have no element in row [" + (101 + agreed) + "] for different reasons", pages, agreed + 1, batch);
        }
    }

    /** Levels of an optional field in an optional struct {@code a} of the element. */
    private static final int NULL_STRUCT = 3;
    private static final int NULL_IN_STRUCT = 4;
    private static final int VALUE_IN_STRUCT = 5;

    private static ExpansionPlan planOf(String fields, String... children) {
        MessageType schema = MessageTypeParser.parseMessageType(items(fields));
        DatasetField[] read = Arrays.stream(children).map(name -> value(name, DataType.LONG)).toArray(DatasetField[]::new);
        return ExpansionPlan.resolve(schema, request(read), FILE).plan();
    }

    /** A page of one entry per row, with a value counting up from 1 wherever the level is {@code valueLevel}. */
    private static PageReader structPages(boolean v2, int valueLevel, int... defs) {
        int[] reps = new int[defs.length];
        try {
            BytesInput r = levels(reps, 1);
            BytesInput d = levels(defs, 3);
            BytesInput values;
            try (PlainValuesWriter writer = new PlainValuesWriter(64, 1024, allocator())) {
                long next = 1;
                for (int def : defs) {
                    if (def == valueLevel) {
                        writer.writeLong(next++);
                    }
                }
                values = BytesInput.copy(writer.getBytes());
            }
            if (v2) {
                int nulls = (int) Arrays.stream(defs).filter(def -> def < valueLevel).count();
                return pages(DataPageV2.uncompressed(defs.length, nulls, defs.length, 50, r, d, Encoding.PLAIN, values, statistics()));
            }
            BytesInput bytes = BytesInput.copy(
                BytesInput.concat(BytesInput.fromInt((int) r.size()), r, BytesInput.fromInt((int) d.size()), d, values)
            );
            int size = (int) bytes.size();
            return pages(
                new DataPageV1(bytes, defs.length, size, 50, defs.length, statistics(), Encoding.RLE, Encoding.RLE, Encoding.PLAIN)
            );
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private void assertMalformed(String expected, ExpansionPlan plan, Map<String, PageReader> pages, int rows, int maxEntries) {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan, pages::get, rows, 100, maxEntries, row -> true, blockFactory)
        );
        assertThat(e.getMessage(), containsString("Malformed Parquet LIST column [items] in file [" + FILE + "]"));
        assertThat(e.getMessage(), containsString(expected));
    }

    /**
     * Two children in one struct of the element say the same of it: where one says the struct is null, the other has no
     * value. Both have the element, so comparing them at the list and the element finds nothing.
     */
    public void testChildrenDisagreeingOnASharedStructFail() {
        ExpansionPlan plan = planOf("optional group a { optional int64 x; optional int64 y; }", "a.x", "a.y");
        String different = "[items.a.x] and [items.a.y] say different things of the struct [items.a] they are both in, in row [102]";
        for (boolean v2 : new boolean[] { false, true }) {
            for (int inStruct : new int[] { NULL_IN_STRUCT, VALUE_IN_STRUCT }) {
                for (boolean xHasNoStruct : new boolean[] { false, true }) {
                    int[] without = defs(VALUE_IN_STRUCT, NULL_STRUCT, VALUE_IN_STRUCT);
                    int[] with = defs(VALUE_IN_STRUCT, inStruct, VALUE_IN_STRUCT);
                    Map<String, PageReader> pages = Map.of(
                        "x",
                        structPages(v2, VALUE_IN_STRUCT, xHasNoStruct ? without : with),
                        "y",
                        structPages(v2, VALUE_IN_STRUCT, xHasNoStruct ? with : without)
                    );
                    assertMalformed(different, plan, pages, 3, 64);
                }
            }
            // A struct that both say is null, and one in which only one of them is null.
            Map<String, PageReader> pages = Map.of(
                "x",
                structPages(v2, VALUE_IN_STRUCT, VALUE_IN_STRUCT, NULL_STRUCT, NULL_IN_STRUCT, NULL_ELEMENT, VALUE_IN_STRUCT),
                "y",
                structPages(v2, VALUE_IN_STRUCT, VALUE_IN_STRUCT, NULL_STRUCT, VALUE_IN_STRUCT, NULL_ELEMENT, NULL_IN_STRUCT)
            );
            assertEquals(
                List.of("0: [1, 1]", "1: [null, null]", "2: [null, 2]", "3: [null, null]", "4: [2, null]"),
                expand(plan, pages::get, 5, 0, 64, row -> true, blockFactory)
            );
        }
        // After a word of bits, and found whatever the batch is.
        int agreed = between(64, 200);
        int[] xs = new int[agreed + 1];
        Arrays.fill(xs, VALUE_IN_STRUCT);
        int[] ys = xs.clone();
        ys[agreed] = NULL_STRUCT;
        for (int batch : new int[] { 1, 64, 1000 }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                structPages(randomBoolean(), VALUE_IN_STRUCT, xs),
                "y",
                structPages(randomBoolean(), VALUE_IN_STRUCT, ys)
            );
            assertMalformed("of the struct [items.a] they are both in, in row [" + (101 + agreed) + "]", plan, pages, agreed + 1, batch);
        }
    }

    /** A struct in a struct: children are compared at each struct they are both in, and at no other. */
    public void testChildrenDisagreeingOnAStructInAStructFail() {
        ExpansionPlan plan = planOf(
            "optional group a { optional group b { optional int64 x; optional int64 y; } optional int64 z; }",
            "a.b.x",
            "a.b.y",
            "a.z"
        );
        // Below b the levels are: no a 3, no b 4, null 5, a value 6. For z: no a 3, null 4, a value 5.
        for (boolean v2 : new boolean[] { false, true }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                structPages(v2, 6, 6, 4),
                "y",
                structPages(v2, 6, 6, randomFrom(5, 6)),
                "z",
                structPages(v2, 5, 5, 5)
            );
            assertMalformed(
                "[items.a.b.x] and [items.a.b.y] say different things of the struct [items.a.b] they are both in, in row [102]",
                plan,
                pages,
                2,
                64
            );
            // x and y agree that there is no a, where z has a value in it.
            pages = Map.of("x", structPages(v2, 6, 6, 3), "y", structPages(v2, 6, 6, 3), "z", structPages(v2, 5, 5, randomFrom(4, 5)));
            assertMalformed(
                "[items.a.b.y] and [items.a.z] say different things of the struct [items.a] they are both in, in row [102]",
                plan,
                pages,
                2,
                64
            );
            // No b, in an a that z has a value in: z is not in b.
            pages = Map.of("x", structPages(v2, 6, 6, 4, 3), "y", structPages(v2, 6, 6, 4, 3), "z", structPages(v2, 5, 5, 5, 3));
            assertEquals(
                List.of("0: [1, 1, 1]", "1: [null, null, 2]", "2: [null, null, null]"),
                expand(plan, pages::get, 3, 0, 64, row -> true, blockFactory)
            );
        }
    }

    /** Children in two structs share neither, so one struct can be null where the other has a value. */
    public void testChildrenInDifferentStructsAreNotComparedThere() {
        ExpansionPlan plan = planOf("optional group a { optional int64 x; } optional group b { optional int64 y; }", "a.x", "b.y");
        assertEquals(List.of(), plan.sharedStructs());
        for (boolean v2 : new boolean[] { false, true }) {
            Map<String, PageReader> pages = Map.of(
                "x",
                structPages(v2, VALUE_IN_STRUCT, VALUE_IN_STRUCT, NULL_STRUCT, VALUE_IN_STRUCT),
                "y",
                structPages(v2, VALUE_IN_STRUCT, VALUE_IN_STRUCT, VALUE_IN_STRUCT, NULL_STRUCT)
            );
            assertEquals(
                List.of("0: [1, 1]", "1: [null, 2]", "2: [2, null]"),
                expand(plan, pages::get, 3, 0, 64, row -> true, blockFactory)
            );
        }
    }

    /** A null or empty list is the one entry of its row. An entry that goes on in that row is no list any writer makes. */
    public void testListWithoutElementsThatGoesOnFails() {
        for (int def : new int[] { NULL_LIST, EMPTY_LIST }) {
            String expected = "[items.x] has no list in row [102] and goes on in it";
            // In one page, of either version.
            for (boolean first : new boolean[] { true, false }) {
                int[] reps = reps(0, 0, 1, 0);
                int[] defs = defs(VALUE, def, VALUE, VALUE);
                Map<String, PageReader> pages = Map.of(
                    "x",
                    pages(first ? v1(reps, defs, 1) : v2(reps, defs, 1)),
                    "y",
                    pages(first ? v1(reps, defs, 1) : v2(reps, defs, 1))
                );
                assertMalformed(expected, pages, 3, 64);
                // The same entries, a batch each.
                pages = Map.of("x", pages(v1(reps, defs, 1)), "y", pages(v1(reps, defs, 1)));
                assertMalformed(expected, pages, 3, 1);
            }
            // The row goes on in the next page.
            for (int batch : new int[] { 1, 64 }) {
                Map<String, PageReader> pages = Map.of(
                    "x",
                    pages(v1(reps(0, 0), defs(VALUE, def), 1), v1(reps(1, 0), defs(VALUE, VALUE), 2)),
                    "y",
                    pages(v1(reps(0, 0), defs(VALUE, def), 1), v1(reps(1, 0), defs(VALUE, VALUE), 2))
                );
                assertMalformed(expected, pages, 3, batch);
            }
        }
        // A list of only the reference's entries, after a word of bits.
        int agreed = between(64, 200);
        int[] reps = new int[agreed + 2];
        int[] defs = new int[agreed + 2];
        Arrays.fill(defs, VALUE);
        defs[agreed] = EMPTY_LIST;
        reps[agreed + 1] = 1;
        Map<String, PageReader> pages = Map.of("x", pages(page(reps, defs, 1)), "y", pages(page(reps, defs, 1)));
        assertMalformed("[items.x] has no list in row [" + (101 + agreed) + "] and goes on in it", pages, agreed + 1, 64);
    }

    /** A reader that asks whether there is more, and stops when there is not, still learns of a row group that is short. */
    public void testRowCountIsCheckedWithoutAnotherBatch() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        Function<ColumnDescriptor, PageReader> byName = leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]);
        try (ListExpander expander = expander(plan(), byName, true, 3, 100, blockFactory)) {
            assertTrue(expander.hasMore());
            assertTrue(expander.nextBatch(64));
            readBatch(expander, null, expander.rows(), blockFactory).close();
            Exception e = expectThrows(IllegalArgumentException.class, expander::hasMore);
            assertThat(e.getMessage(), containsString("[items.x] has [2] rows in the row group after row [100], which has [3]"));
        }
    }

    public void testRowGroupStartingInsideARowFails() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(1, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        assertMalformed("[items.x] starts the row group after row [100] inside a row", pages, 2);
        pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(1, 0), defs(4, 4), 1)));
        assertMalformed("[items.y] starts the row group after row [100] inside a row", pages, 2);
    }

    /** A row group with no rows has no batch, and that is not a damaged file. */
    public void testRowGroupWithoutRows() {
        Map<String, PageReader> pages = Map.of("x", pages(), "y", pages());
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]),
                true,
                0,
                100,
                blockFactory
            )
        ) {
            if (randomBoolean()) {
                assertFalse(expander.hasMore());
            }
            assertFalse(expander.nextBatch(64));
        }
        assertMalformed("[items.x] has [0] rows in the row group after row [100], which has [1]", pages, 1);
    }

    public void testRowCountDifferentFromMetadataFails() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        assertMalformed("[items.x] has [2] rows in the row group after row [100], which has [3]", pages, 3);
    }

    public void testMoreRowsThanTheMetadataSaysFails() {
        Map<String, PageReader> pages = Map.of("x", pages(page(reps(0, 0), defs(4, 4), 1)), "y", pages(page(reps(0, 0), defs(4, 4), 1)));
        assertMalformed("[items.x] has more than the [1] rows of the row group after row [100]", pages, 1);
    }

    /** The entries of rows that are not kept give no rows: whole rows and a row that goes on. */
    public void testEntriesOfRowsThatAreNotKept() {
        int[] reps = reps(0, 1, 1, 0, 0);
        int[] defs = defs(VALUE, NULL_ELEMENT, VALUE, VALUE, NULL_ELEMENT);
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(v1(reps, defs, 1), v1(reps(0), defs(VALUE), 9)),
            "y",
            pages(v1(reps, defs, 1), v1(reps(0), defs(VALUE), 9))
        );
        List<String> batches = new ArrayList<>();
        try (
            ListExpander expander = expander(plan(), leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]), true, 4, 0, blockFactory)
        ) {
            int firstRow = 0;
            while (expander.nextBatch(2)) {
                // Only the third row, which is a null element, and the last are kept.
                int from = firstRow;
                int[] kept = IntStream.range(0, expander.rows()).filter(r -> from + r >= 2).toArray();
                try (Expanded expanded = readBatch(expander, kept, kept.length, blockFactory)) {
                    batches.add(expanded.rows().length + " out");
                }
                firstRow += expander.rows();
            }
        }
        assertEquals(List.of("0 out", "0 out", "1 out", "1 out"), batches);
    }

    /** A null element is a row of nulls, wherever it is in its list, and nothing warns. */
    public void testNullElementsGiveRows() {
        int[] reps = reps(0, 1, 1, 0, 1, 0);
        int[] defs = defs(NULL_ELEMENT, VALUE, NULL_ELEMENT, VALUE, NULL_FIELD, NULL_ELEMENT);
        List<String> expected = List.of(
            "0: [null, null]",
            "0: [1, 10]",
            "0: [null, null]",
            "1: [2, 11]",
            "1: [null, null]",
            "2: [null, null]"
        );
        for (int batch = 1; batch < 8; batch++) {
            warnings.clear();
            Map<String, PageReader> pages = Map.of("x", pages(page(reps, defs, 1)), "y", pages(page(reps, defs, 10)));
            assertEquals("batch " + batch, expected, expandFake(pages, 3, batch));
            assertEquals(List.of(), warnings);
        }
    }

    /** Null elements at a page end and at a batch end are rows like any other. */
    public void testNullElementsAcrossPages() {
        for (int batch = 1; batch < 6; batch++) {
            PageReader x = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1), v1(reps(1, 1), defs(2, 4), 2), v1(reps(0), defs(4), 3));
            PageReader y = pages(v1(reps(0, 0, 1, 1, 1, 0), defs(4, 2, 2, 2, 4, 4), 1));
            List<String> nulls = Collections.nCopies(3, "1: [null, null]");
            List<String> rows = expandFake(Map.of("x", x, "y", y), 3, batch);
            assertEquals(concat(List.of("0: [1, 1]"), nulls, List.of("1: [2, 2]", "2: [3, 3]")), rows);
            x = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1), v1(reps(1), defs(2), 2), v1(reps(0), defs(4), 2));
            y = pages(v1(reps(0, 0, 1, 1, 0), defs(4, 2, 2, 2, 4), 1));
            rows = expandFake(Map.of("x", x, "y", y), 3, batch);
            assertEquals("a row of only null elements", concat(List.of("0: [1, 1]"), nulls, List.of("2: [2, 2]")), rows);
            // A page without entries after it, as the row's end.
            x = pages(v1(reps(0, 0), defs(4, 2), 1), v1(reps(1), defs(2), 2), v1(reps(), defs(), 2));
            y = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1));
            rows = expandFake(Map.of("x", x, "y", y), 2, batch);
            assertEquals("the last row", List.of("0: [1, 1]", "1: [null, null]", "1: [null, null]"), rows);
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

    /** A kept row that continues keeps its elements on the next page, also when a row before it in the batch is dropped. */
    public void testKeptRowThatContinuesAfterADroppedRow() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(v1(reps(0, 0, 1), defs(4, 4, 4), 1), v1(reps(1, 0), defs(4, 4), 4)),
            "y",
            pages(v1(reps(0, 0, 1, 1, 0), defs(4, 4, 4, 4, 4), 1))
        );
        assertEquals(
            List.of("1: [2, 2]", "1: [3, 3]", "1: [4, 4]", "2: [5, 5]"),
            expand(plan(), pages::get, 3, 0, 100, row -> row != 0, blockFactory)
        );
    }

    private static List<String> concat(List<String> first, List<String> middle, List<String> last) {
        return Stream.of(first, middle, last).flatMap(List::stream).toList();
    }

    /** With no child to read, only levels are: the values are not even valid. */
    public void testCountWithoutChildren() {
        ExpansionPlan plan = ExpansionPlan.resolve(
            MessageTypeParser.parseMessageType(items("optional binary sku (STRING);")),
            request(),
            FILE
        ).plan();
        assertEquals(List.of(), plan.fields());
        PageReader sku = pages(page(reps(0, 1, 0, 0, 0, 1), defs(4, 3, 0, 1, 2, 4), 1));
        // The last row has a null element and an element: two rows.
        assertEquals(
            List.of("0: []", "0: []", "1: []", "2: []", "3: []", "3: []"),
            expand(plan, name -> sku, 4, 0, 3, row -> true, blockFactory)
        );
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

    /** The last page can hold only more of an inner list, so it is no batch though pages were left. */
    public void testLastPageWithoutEntries() {
        MessageType schema = MessageTypeParser.parseMessageType(items(TAGS));
        ExpansionPlan count = ExpansionPlan.resolve(schema, request(), FILE).plan();
        int def = count.reference().maxDefLevel();
        PageReader pages = pages(v1(reps(0, 1), 2, defs(def, def), 1), v1(reps(2, 2), 2, defs(def, def), 1));
        assertEquals(List.of("0: []", "0: []"), expand(count, x -> pages, 1, 0, 64, row -> true, blockFactory));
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
                assertEquals(6000, onRowGroup(file, factory, read, e -> drain(e, 500, r -> true, factory)).size());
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

    /** The same while elements are dropped for a value that cannot be converted, which copies the kept ones. */
    public void testBreakerTripWhileDroppingElements() throws IOException {
        dropsFailed = true;
        Object[] rows = new Object[2000];
        for (int r = 0; r < rows.length; r++) {
            rows[r] = List.of(Map.of("qty", 5L), Map.of("qty", -1L), Map.of("qty", 7L));
        }
        File file = file("optional int64 qty;", rows);
        int tripped = 0;
        for (long limit = 64; true; limit += limit / 4) {
            assertTrue("the read must succeed under 64mb", limit < ByteSizeValue.ofMb(64).getBytes());
            CircuitBreaker limited = new LimitedBreaker("limited", ByteSizeValue.ofBytes(limit));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
            coercionWarnings = new SkipWarnings("conversion", warnings::add);
            boolean succeeded = false;
            try {
                List<DatasetField> read = List.of(value("qty", DataType.UNSIGNED_LONG));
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

    /** Pages of the two children end at any entry, also inside a row, and at different ones. */
    public void testPagesThatEndAnywhere() {
        int rows = between(1, 60);
        List<Integer> reps = new ArrayList<>();
        List<Integer> defs = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        long value = 1;
        for (int r = 0; r < rows; r++) {
            int elements = rarely() ? 0 : between(1, 8);
            for (int e = 0; e < Math.max(1, elements); e++) {
                reps.add(e == 0 ? 0 : 1);
                defs.add(elements == 0 ? randomFrom(NULL_LIST, EMPTY_LIST) : randomIntBetween(0, 3) == 0 ? NULL_ELEMENT : VALUE);
                if (defs.getLast() == VALUE) {
                    expected.add(r + ": [" + value + ", " + value + "]");
                    value++;
                } else {
                    expected.add(r + ": [null, null]");
                }
            }
        }
        for (int batch : new int[] { 1, between(2, 9), 1000 }) {
            assertEquals(expected, expandFake(Map.of("x", cutAnywhere(reps, defs), "y", cutAnywhere(reps, defs)), rows, batch));
        }
    }

    /**
     * A batch ends where a page of the column that drives the batches does, so that no page is read before the values of the
     * one before are decoded. Rows of four entries in pages of ten: the last row of a page goes on in the next one.
     */
    public void testBatchEndsWhereAPageDoes() {
        int[] reps = new int[30];
        int[] defs = new int[30];
        for (int e = 0; e < 30; e++) {
            reps[e] = e % 4 == 0 ? 0 : 1;
            defs[e] = VALUE;
        }
        DataPage[] x = new DataPage[3];
        DataPage[] y = new DataPage[3];
        for (int p = 0; p < 3; p++) {
            int[] pageReps = Arrays.copyOfRange(reps, p * 10, p * 10 + 10);
            int[] pageDefs = Arrays.copyOfRange(defs, p * 10, p * 10 + 10);
            x[p] = page(pageReps, pageDefs, 1 + p * 10);
            y[p] = page(pageReps, pageDefs, 101 + p * 10);
        }
        Map<String, PageReader> inPages = Map.of("x", pages(x), "y", pages(y));
        Function<ColumnDescriptor, PageReader> byName = leaf -> inPages.get(leaf.getPath()[leaf.getPath().length - 1]);
        List<String> batches = new ArrayList<>();
        try (ListExpander expander = expander(plan(), byName, true, 8, 0, blockFactory)) {
            while (expander.nextBatch(25)) {
                try (Expanded expanded = readBatch(expander, null, expander.rows(), blockFactory)) {
                    batches.add(
                        expanded.rows().length + (expander.continuesRow() ? " more" : "") + (expanded.lastRowGoesOn() ? " open" : "")
                    );
                }
            }
        }
        // The first page ends inside the third row, and the two entries left of that row come alone. The second page ends
        // where a row does, which only the third page can say, so its last row is kept open too.
        assertEquals(List.of("10 open", "2 more", "8 open", "10"), batches);
        Map<String, PageReader> whole = Map.of("x", pages(page(reps, defs, 1)), "y", pages(page(reps, defs, 101)));
        Map<String, PageReader> again = Map.of("x", pages(x), "y", pages(y));
        assertEquals(expandFake(whole, 8, 25), expandFake(again, 8, 25));
    }

    /**
     * Pages from the reader of a real file, which decompresses each page into the buffer of the one before. Each child
     * holds one page at a time, as any column does, however many pages the batches that are asked for would cover.
     */
    public void testChildrenHoldOnePageAtATime() throws IOException {
        int pageCount = between(30, 40);
        int perPage = 512;
        List<DataPageV1> x = new ArrayList<>();
        List<DataPageV1> y = new ArrayList<>();
        int[] reps = new int[perPage];
        int[] defs = new int[perPage];
        for (int e = 0; e < perPage; e++) {
            reps[e] = e % 4 == 0 ? 0 : 1;
            defs[e] = VALUE;
        }
        for (int p = 0; p < pageCount; p++) {
            x.add(v1(reps, defs, (long) p * perPage));
            y.add(v1(reps, defs, 1_000_000L + (long) p * perPage));
        }
        int rows = pageCount * perPage / 4;
        int maxEntries = between(2, 4) * perPage + between(0, 100);
        List<String> expected = expandFake(
            Map.of("x", new FakePages(List.copyOf(x)), "y", new FakePages(List.copyOf(y))),
            rows,
            maxEntries
        );
        assertEquals(pageCount * perPage, expected.size());
        long pageBytes = x.get(0).getBytes().size();

        PlainCompressionCodecFactory codecs = new PlainCompressionCodecFactory();
        try {
            // To the end: the values, and what stays charged while the pages go by.
            try (PrefetchedPageReader px = gzipped(codecs, x); PrefetchedPageReader py = gzipped(codecs, y)) {
                Map<String, PageReader> pages = Map.of("x", px, "y", py);
                Function<ColumnDescriptor, PageReader> byName = leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]);
                List<String> out = new ArrayList<>();
                try (ListExpander expander = expander(plan(), byName, true, rows, 0, blockFactory)) {
                    int row = 0;
                    while (expander.nextBatch(maxEntries)) {
                        try (Expanded expanded = readBatch(expander, null, expander.rows(), blockFactory)) {
                            for (int i = 0; i < expanded.rows().length; i++) {
                                out.add(
                                    (row + expanded.rows()[i])
                                        + ": "
                                        + List.of(value(expanded.children()[0], i), value(expanded.children()[1], i))
                                );
                            }
                        }
                        row += expander.rows();
                        // One page for each of the two children, and what their levels take.
                        assertThat(breaker.getUsed(), lessThan(3 * pageBytes));
                    }
                }
                assertEquals(expected, out);
            }
            assertEquals(0, breaker.getUsed());
            // Closed in the middle: what the children hold is released then.
            try (PrefetchedPageReader px = gzipped(codecs, x); PrefetchedPageReader py = gzipped(codecs, y)) {
                Map<String, PageReader> pages = Map.of("x", px, "y", py);
                Function<ColumnDescriptor, PageReader> byName = leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]);
                try (ListExpander expander = expander(plan(), byName, true, rows, 0, blockFactory)) {
                    assertTrue(expander.nextBatch(maxEntries));
                    readBatch(expander, null, expander.rows(), blockFactory).close();
                    assertTrue(expander.nextBatch(maxEntries));
                    assertThat(breaker.getUsed(), greaterThan(0L));
                }
            }
            assertEquals(0, breaker.getUsed());
        } finally {
            codecs.release();
        }
    }

    private PrefetchedPageReader gzipped(PlainCompressionCodecFactory codecs, List<DataPageV1> pages) throws IOException {
        BytesInputCompressor compressor = codecs.getCompressor(CompressionCodecName.GZIP);
        List<PrefetchedPageReader.CompressedPage> compressed = new ArrayList<>();
        long total = 0;
        for (DataPageV1 page : pages) {
            total += page.getValueCount();
            compressed.add(
                new PrefetchedPageReader.CompressedPage(
                    new DataPageV1(
                        BytesInput.copy(compressor.compress(page.getBytes())),
                        page.getValueCount(),
                        page.getUncompressedSize(),
                        page.getStatistics(),
                        page.getRlEncoding(),
                        page.getDlEncoding(),
                        page.getValueEncoding()
                    ),
                    -1L
                )
            );
        }
        return new PrefetchedPageReader(codecs.getDecompressor(CompressionCodecName.GZIP), breaker, compressed, null, total);
    }

    /** The file row of each output row is an array as long as the batch, and charged like the blocks beside it. */
    public void testRowsOfABatchAreCharged() {
        int count = 20_000;
        int[] reps = new int[count];
        int[] defs = new int[count];
        Arrays.fill(defs, VALUE);
        Arrays.fill(reps, 1);
        reps[0] = 0;
        ExpansionPlan plan = ExpansionPlan.resolve(MessageTypeParser.parseMessageType(items("optional int64 x;")), request(), FILE).plan();
        long before;
        try (ListExpander expander = expander(plan, leaf -> pages(v1(reps, defs, 0)), true, 1, 0, blockFactory)) {
            assertTrue(expander.nextBatch(count));
            before = breaker.getUsed();
            try (Expanded expanded = readBatch(expander, null, expander.rows(), blockFactory)) {
                assertEquals(count, expanded.rows().length);
                assertThat(breaker.getUsed() - before, greaterThanOrEqualTo((long) count * Integer.BYTES));
            }
            assertThat(breaker.getUsed(), lessThanOrEqualTo(before));
        }
        // A breaker with room for the levels and not for the rows trips, and keeps nothing.
        CircuitBreaker limited = new LimitedBreaker("limited", ByteSizeValue.ofBytes(before + (long) count * Integer.BYTES - 1));
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
        try (ListExpander expander = expander(plan, leaf -> pages(v1(reps, defs, 0)), true, 1, 0, factory)) {
            assertTrue(expander.nextBatch(count));
            long held = limited.getUsed();
            expectThrows(CircuitBreakingException.class, () -> readBatch(expander, null, expander.rows(), factory));
            assertEquals(held, limited.getUsed());
        }
        assertEquals(0, limited.getUsed());
    }

    /** An {@code Error} while a batch reads the pages it needs leaves nothing more charged, and closing a batch twice releases once. */
    public void testRowsChargeIsReleasedOnceOnEveryExit() {
        ExpansionPlan plan = plan();
        int[] reps = reps(0, 1, 1, 1);
        int[] defs = defs(VALUE, VALUE, VALUE, VALUE);
        boolean[] noRoom = { false };
        Function<ColumnDescriptor, PageReader> failing = leaf -> {
            PageReader pages = pages(v1(reps, defs, 0));
            return new PageReader() {
                @Override
                public DictionaryPage readDictionaryPage() {
                    return pages.readDictionaryPage();
                }

                @Override
                public long getTotalValueCount() {
                    return pages.getTotalValueCount();
                }

                @Override
                public DataPage readPage() {
                    if (noRoom[0]) {
                        throw new OutOfMemoryError("no room for the page");
                    }
                    return pages.readPage();
                }
            };
        };
        try (ListExpander expander = expander(plan, failing, true, 1, 0, blockFactory)) {
            long held = breaker.getUsed();
            // Every child reads its first page for the first batch.
            noRoom[0] = true;
            expectThrows(OutOfMemoryError.class, () -> expander.nextBatch(4));
            assertEquals(held, breaker.getUsed());
        }
        long before = breaker.getUsed();
        try (ListExpander expander = expander(plan, leaf -> pages(v1(reps, defs, 0)), true, 1, 0, blockFactory)) {
            assertTrue(expander.nextBatch(4));
            Expanded expanded = readBatch(expander, null, expander.rows(), blockFactory);
            expanded.rowsCharge().close();
            expanded.close();
        }
        assertEquals(before, breaker.getUsed());
    }

    /** Damage in a later page of a batch is found as in its first: one child has no element where the other has one. */
    public void testDamageInALaterPageOfABatchFails() {
        List<Integer> reps = new ArrayList<>();
        List<Integer> defs = new ArrayList<>();
        for (int r = 0; r < 30; r++) {
            reps.addAll(List.of(0, 1));
            defs.addAll(List.of(VALUE, VALUE));
        }
        List<Integer> damaged = new ArrayList<>(defs);
        // Pages have 7 entries at most, so this one is not in the first page of either child.
        damaged.set(between(20, 59), NULL_ELEMENT);
        assertMalformed("has no element in row [", Map.of("x", cutAnywhere(reps, defs), "y", cutAnywhere(reps, damaged)), 30, 64);
    }

    private static PageReader cutAnywhere(List<Integer> reps, List<Integer> defs) {
        List<DataPage> pages = new ArrayList<>();
        long firstValue = 1;
        for (int from = 0; from < reps.size();) {
            int to = Math.min(reps.size(), from + between(1, 7));
            List<Integer> pageDefs = defs.subList(from, to);
            pages.add(page(toArray(reps.subList(from, to)), toArray(pageDefs), firstValue));
            firstValue += pageDefs.stream().filter(def -> def == VALUE).count();
            from = to;
        }
        return pages(pages.toArray(DataPage[]::new));
    }

    private static int[] toArray(List<Integer> levels) {
        return levels.stream().mapToInt(Integer::intValue).toArray();
    }

    /** A row of only null elements that ends a page; every charge of the read trips once. */
    public void testBreakerTripWithNullElementsAtAPageEnd() {
        int trips = 0;
        for (boolean tripped = true; tripped; trips += tripped ? 1 : 0) {
            AtomicInteger untilTrip = new AtomicInteger(trips);
            CircuitBreaker breaker = new LimitedBreaker("nth", ByteSizeValue.ofMb(64)) {
                @Override
                public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                    boolean trip = untilTrip.getAndDecrement() == 0;
                    super.addEstimateBytesAndMaybeBreak(trip ? ByteSizeValue.ofGb(1).getBytes() : bytes, label);
                }
            };
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            PageReader x = pages(v1(reps(0, 0, 1), defs(4, 2, 2), 1), v1(reps(1), defs(2), 2), v1(reps(0), defs(4), 2));
            PageReader y = pages(v1(reps(0, 0, 1, 1, 0), defs(4, 2, 2, 2, 4), 1));
            try {
                List<String> rows = expand(plan(), Map.of("x", x, "y", y)::get, 3, 0, 64, row -> true, factory);
                assertEquals(List.of("0: [1, 1]", "1: [null, null]", "1: [null, null]", "1: [null, null]", "2: [2, 2]"), rows);
                tripped = false;
            } catch (CircuitBreakingException e) {
                tripped = true;
            }
            assertEquals("trip " + trips, 0, breaker.getUsed());
        }
        assertTrue("several charges must trip, tripped " + trips, trips >= 5);
    }

    /** Under a limit only the first pages are there, and they end at different entries of each child. */
    public void testFirstPagesOnly() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0, 0), defs(VALUE, VALUE, VALUE), 1)),
            "y",
            pages(page(reps(0, 0, 0, 0, 0), defs(VALUE, VALUE, VALUE, VALUE, VALUE), 1))
        );
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]),
                false,
                10,
                0,
                blockFactory
            )
        ) {
            assertTrue(expander.nextBatch(3));
            try (Expanded expanded = readBatch(expander, null, 3, blockFactory)) {
                for (Block child : expanded.children()) {
                    assertEquals(List.of(1L, 2L, 3L), values(child));
                }
            }
        }
    }

    /** The first pages were fetched for a number of rows. When they hold fewer, the read fails; it does not repeat a batch. */
    public void testFirstPagesWithFewerRowsThanAreReadFail() {
        Map<String, PageReader> pages = Map.of(
            "x",
            pages(page(reps(0, 0), defs(VALUE, VALUE), 1)),
            "y",
            pages(page(reps(0, 0), defs(VALUE, VALUE), 1))
        );
        try (
            ListExpander expander = expander(
                plan(),
                leaf -> pages.get(leaf.getPath()[leaf.getPath().length - 1]),
                false,
                10,
                0,
                blockFactory
            )
        ) {
            assertTrue(expander.nextBatch(3));
            readBatch(expander, null, 2, blockFactory).close();
            assertFalse(expander.nextBatch(3));
            assertThat(
                expander.endsBefore(1).getMessage(),
                containsString("[items.x] has no entries left after row [2] of the row group, where [1] more rows are read")
            );
        }
    }

    public void testValuesThatCannotBeConverted() throws IOException {
        File file = file(
            "optional int64 qty; optional int64 ts (TIMESTAMP(MICROS,true));",
            List.of(Map.of("qty", -1L, "ts", 1L), Map.of("qty", 5L, "ts", Long.MAX_VALUE)),
            List.of(Map.of("qty", -2L, "ts", 2L)),
            List.of(Map.of("qty", 6L, "ts", 3L))
        );
        DatasetField[] read = { value("qty", DataType.UNSIGNED_LONG), value("ts", DataType.DATE_NANOS) };
        Exception e = expectThrows(Exception.class, () -> expand(file, 64, row -> true, read));
        assertThat(e.getMessage(), containsString("column [items.qty]: cannot read [long] as [unsigned_long]"));

        long five = NumericUtils.asLongUnsigned(5);
        long six = NumericUtils.asLongUnsigned(6);
        for (boolean filter : new boolean[] { false, true }) {
            warnings.clear();
            coercionWarnings = new SkipWarnings("conversion", warnings::add);
            List<String> expected = new ArrayList<>(List.of("0: [null, 1000]", "0: [" + five + ", null]"));
            if (filter == false) {
                expected.add("1: [null, 2000]");
            }
            expected.add("2: [" + six + ", 3000]");
            assertEquals(expected, expand(file, 64, row -> filter == false || row != 1, read));
            assertThat(warnings, hasItem(containsString("column [items.qty]: cannot read [long] as [unsigned_long]")));
            assertThat(warnings, hasItem(containsString("column [items.ts]: timestamps outside the [date_nanos] range")));
        }
    }

    /**
     * An element with a value that cannot be converted gives no row, and takes no other element with it: a null element beside
     * it keeps its row, and a row whose every element fails gives none.
     */
    public void testElementsThatCannotBeConvertedAreDropped() throws IOException {
        dropsFailed = true;
        coercionWarnings = new SkipWarnings("conversion", warnings::add);
        Map<String, Object> bad = Map.of("qty", -1L, "s", "bad");
        Map<String, Object> good = Map.of("qty", 5L, "s", "good");
        String qty = Long.toString(NumericUtils.asLongUnsigned(5));
        File file = file(
            "optional int64 qty; optional binary s (STRING);",
            List.of(good, bad, good),
            List.of(bad),
            Arrays.asList(null, bad, null),
            List.of(),
            List.of(bad, good),
            // In batches of two the first holds no element that is kept, and the row still goes on in the next.
            List.of(bad, bad, good)
        );
        DatasetField[] read = { value("qty", DataType.UNSIGNED_LONG), value("s", DataType.KEYWORD) };
        String row = ": [" + qty + ", good]";
        for (int maxEntries : new int[] { 1, 2, 64 }) {
            for (int without : new int[] { -1, 0, 2 }) {
                List<String> expected = new ArrayList<>(
                    List.of("0" + row, "0" + row, "2: [null, null]", "2: [null, null]", "3: [null, null]", "4" + row, "5" + row)
                );
                expected.removeIf(r -> r.startsWith(without + ":"));
                int[] failed = new int[1];
                boolean[] lastRowCounted = new boolean[1];
                // A row that loses elements in more than one batch is one row, as the caller of the expander counts it.
                List<String> actual = onRowGroup(
                    file,
                    blockFactory,
                    List.of(read),
                    expander -> drain(expander, maxEntries, r -> r != without, blockFactory, batch -> {
                        boolean goesOn = expander.continuesRow();
                        if (goesOn == false || lastRowCounted[0] == false) {
                            failed[0] += batch.rowsLosingElements();
                        }
                        lastRowCounted[0] = (goesOn && lastRowCounted[0]) || batch.lastRowLosesElements();
                    })
                );
                assertEquals("batches of " + maxEntries + " without " + without, expected, actual);
                assertEquals(without == -1 ? 5 : 4, failed[0]);
            }
        }
        assertThat(warnings, hasItem(containsString("column [items.qty]: cannot read [long] as [unsigned_long]")));
    }

    public void testReadFailureNamesTheChildAndTheFile() {
        DataPageV1 page = v1(reps(0), defs(4), 1);
        int size = page.getUncompressedSize();
        DataPage unreadable = new DataPageV1(page.getBytes(), 1, size, statistics(), Encoding.BIT_PACKED, Encoding.RLE, Encoding.PLAIN);
        for (String bad : List.of("x", "y")) {
            PageReader good = pages(page(reps(0), defs(4), 1));
            Map<String, PageReader> pages = Map.of(bad, pages(unreadable), bad.equals("x") ? "y" : "x", good);
            Exception e = expectThrows(Exception.class, () -> expandFake(pages, 1, 64));
            assertThat(e.getMessage(), containsString("Failed to read Parquet column [items." + bad + "] in file [" + FILE + "]"));
        }
        // A count reads no child, so the failure names the list.
        MessageType schema = MessageTypeParser.parseMessageType(items("optional int64 x;"));
        ExpansionPlan count = ExpansionPlan.resolve(schema, request(), FILE).plan();
        Exception e = expectThrows(Exception.class, () -> expand(count, x -> pages(unreadable), 1, 0, 64, row -> true, blockFactory));
        assertThat(e.getMessage(), containsString("Failed to read Parquet column [items] in file [" + FILE + "]"));
    }

    /** A page that says it has two values and holds the bytes of one: the failure still names the child and the file. */
    public void testTruncatedValuesNameTheChildAndTheFile() throws IOException {
        BytesInput reps = levels(reps(0, 0), 1);
        BytesInput defs = levels(defs(VALUE, VALUE), 3);
        BytesInput bytes = BytesInput.copy(
            BytesInput.concat(
                BytesInput.fromInt((int) reps.size()),
                reps,
                BytesInput.fromInt((int) defs.size()),
                defs,
                values(defs(VALUE), 1)
            )
        );
        for (String bad : List.of("x", "y")) {
            DataPage cut = new DataPageV1(bytes, 2, (int) bytes.size(), statistics(), Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
            PageReader good = pages(page(reps(0, 0), defs(VALUE, VALUE), 1));
            Map<String, PageReader> pages = Map.of(bad, pages(cut), bad.equals("x") ? "y" : "x", good);
            Exception e = expectThrows(IllegalArgumentException.class, () -> expandFake(pages, 2, 64));
            assertThat(e.getMessage(), containsString("Failed to read Parquet column [items." + bad + "] in file [" + FILE + "]"));
        }
    }

    /** A boolean page without the bytes of its values runs off the buffer by position, not by a read. */
    public void testTruncatedBooleansNameTheChildAndTheFile() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(items("optional boolean ok;"));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request(value("ok", DataType.BOOLEAN)), FILE).plan();
        BytesInput reps = levels(reps(0), 1);
        BytesInput defs = levels(defs(VALUE), 3);
        BytesInput bytes = BytesInput.copy(
            BytesInput.concat(BytesInput.fromInt((int) reps.size()), reps, BytesInput.fromInt((int) defs.size()), defs)
        );
        DataPage cut = new DataPageV1(bytes, 1, (int) bytes.size(), statistics(), Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan, name -> pages(cut), 1, 0, 64, row -> true, blockFactory)
        );
        assertThat(e.getMessage(), containsString("Failed to read Parquet column [items.ok] in file [" + FILE + "]"));
    }

    // ---- Reading, as the iterator does ----

    /** Reads every batch, following the columns outside the list by their file row: {@code "row: [children]"}. */
    private static List<String> drain(ListExpander expander, int maxEntries, IntPredicate keep, BlockFactory factory) {
        return drain(expander, maxEntries, keep, factory, batch -> {});
    }

    private static List<String> drain(
        ListExpander expander,
        int maxEntries,
        IntPredicate keep,
        BlockFactory factory,
        Consumer<Expanded> onBatch
    ) {
        List<String> out = new ArrayList<>();
        int nextRow = 0;
        int lastRow = -1;
        while (true) {
            boolean hasMore = expander.hasMore();
            if (expander.nextBatch(maxEntries) == false) {
                assertFalse("there was another batch", hasMore);
                return out;
            }
            assertTrue(hasMore);
            int[] kept = new int[expander.rows()];
            int count = 0;
            for (int r = 0; r < expander.rows(); r++) {
                if (keep.test(nextRow + r)) {
                    kept[count++] = r;
                }
            }
            boolean keepsAll = count == expander.rows() && randomBoolean();
            boolean goesOn;
            try (Expanded expanded = readBatch(expander, keepsAll ? null : kept, count, factory)) {
                onBatch.accept(expanded);
                goesOn = expanded.lastRowGoesOn();
                assertTrue(expanded.rows().length <= maxEntries);
                for (int i = 0; i < expanded.rows().length; i++) {
                    if (expander.continuesRow()) {
                        assertEquals("a continuing batch numbers every row 0", 0, expanded.rows()[i]);
                    }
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
            assertTrue("a row that is needed again was kept", goesOn == false || keep.test(nextRow - 1));
        }
    }

    private <T> T onRowGroup(File file, BlockFactory factory, List<DatasetField> read, CheckedFunction<ListExpander, T, IOException> use)
        throws IOException {
        ExpansionPlan plan = ExpansionPlan.resolve(file.schema(), request(read.toArray(DatasetField[]::new)), FILE).plan();
        return onRowGroup(file.data(), rowGroup -> {
            try (ListExpander expander = expander(plan, rowGroup::getPageReader, true, rowGroup.getRowCount(), 0, factory)) {
                return use.apply(expander);
            }
        });
    }

    private List<String> expand(File file, int maxEntries, IntPredicate keep, DatasetField... read) throws IOException {
        return onRowGroup(file, blockFactory, List.of(read), expander -> drain(expander, maxEntries, keep, blockFactory));
    }

    private ListExpander expander(
        ExpansionPlan plan,
        Function<ColumnDescriptor, PageReader> pages,
        boolean allPages,
        long rows,
        long rowsBefore,
        BlockFactory factory
    ) {
        return new ListExpander(
            plan,
            pages,
            allPages,
            rows,
            rowsBefore,
            ROW_GROUP,
            FILE,
            factory.breaker(),
            dropsFailed,
            coercionWarnings,
            warnings::add
        );
    }

    private List<String> expand(
        ExpansionPlan plan,
        Function<String, PageReader> pages,
        long rows,
        long rowsBefore,
        int maxEntries,
        IntPredicate keep,
        BlockFactory factory
    ) {
        Function<ColumnDescriptor, PageReader> byName = leaf -> pages.apply(leaf.getPath()[leaf.getPath().length - 1]);
        try (ListExpander expander = expander(plan, byName, true, rows, rowsBefore, factory)) {
            return drain(expander, maxEntries, keep, factory);
        }
    }

    private List<String> expandFake(Map<String, PageReader> pages, int rows, int maxEntries) {
        return expand(plan(), pages::get, rows, 0, maxEntries, row -> true, blockFactory);
    }

    private void assertMalformed(String expected, Map<String, PageReader> pages, int rows) {
        assertMalformed(expected, pages, rows, 64);
    }

    private void assertMalformed(String expected, Map<String, PageReader> pages, int rows, int maxEntries) {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> expand(plan(), pages::get, rows, 100, maxEntries, row -> true, blockFactory)
        );
        assertThat(
            e.getMessage(),
            containsString("Malformed Parquet LIST column [items] in file [" + FILE + "] row group [" + (ROW_GROUP + 1) + "]: ")
        );
        assertThat(e.getMessage(), containsString(expected));
    }

    /** Reads the batch the expander is at, keeping {@code keptRows} when it starts rows. */
    private static Expanded readBatch(ListExpander expander, @Nullable int[] keptRows, int keptCount, BlockFactory factory) {
        return expander.continuesRow() ? expander.readRestOfRow(factory) : expander.read(keptRows, keptCount, factory);
    }

}
