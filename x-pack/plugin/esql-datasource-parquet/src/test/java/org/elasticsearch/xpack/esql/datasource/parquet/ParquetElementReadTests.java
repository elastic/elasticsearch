/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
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
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements.Elements;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.After;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntUnaryOperator;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Element reads end to end through {@link ParquetFormatReader#read}: files written here, every page's collection channel
 * unpacked with {@link NestedElements#unpack} and compared with the rows written, on every path that drops, skips or
 * selects rows, so an element reader left out of step with the other columns shows as another row's elements.
 */
public class ParquetElementReadTests extends ESTestCase {

    private static final String[] ENCODINGS = { "standard", "required-element", "wrapper", "array", "tuple", "two-level" };
    private static final DatasetField X = DatasetField.value("x", DataType.LONG, true);
    private static final DatasetField S = DatasetField.value("s", DataType.KEYWORD, true);

    private final CircuitBreaker breaker = new LimitedBreaker("element-read", ByteSizeValue.ofMb(256));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final List<String> warnings = new ArrayList<>();
    /** Whether files are written dictionary-encoded; off where a dictionary would prune the row group a test needs read. */
    private boolean dictionary = randomBoolean();

    @After
    public void assertNothingLeaked() {
        assertEquals("every block and buffer must be released", 0, breaker.getUsed());
    }

    /** One element: {@code null} fields are null; a {@code null} element in a row's list is a null entry. */
    private record Elem(Long x, String s) {}

    /** Every encoding, mixed null and empty lists, null entries and null fields, small pages, several row groups. */
    public void testEveryEncodingAcrossPagesAndRowGroups() throws IOException {
        for (String encoding : ENCODINGS) {
            List<List<Elem>> rows = randomRows(between(150, 300), encoding.equals("standard") || encoding.equals("wrapper"));
            byte[] file = write(encoding, rows, between(2, 6), between(30, 70), i -> "c" + i);
            // The fields read below are the ones inference describes in the element.
            assertEquals(encoding, Map.of("x", X, "s", S), inferredItems(storage(file)).element().children());
            List<DatasetField> fields = randomFrom(List.of(X, S), List.of(S, X), List.of(S), List.<DatasetField>of());
            List<String> actual = read(reader(fields), storage(file), List.of("id", "items"), between(3, 40), fields, 0);
            assertEquals(encoding + " " + fields, expected(rows, fields, i -> true), actual);
        }
    }

    public void testFileWithoutTheColumnReadsAnAllNullBlock() throws IOException {
        byte[] file = writeSchema("message m { optional int32 id; }", 20, 20, (g, i) -> g.add("id", i));
        try (CloseableIterator<Page> it = reader(List.of(X)).read(storage(file), context(List.of("id", "items"), 7))) {
            int rows = 0;
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                assertFalse(NestedElements.hasElements("items", page.getBlock(1)));
                page.releaseBlocks();
            }
            assertEquals(20, rows);
        }
        assertEquals(List.of(), warnings);
    }

    /** A field the file's element lacks is null in every element and warned about as a missing column is; an extra one is unread. */
    public void testElementFieldMissingFromTheFile() throws IOException {
        String schema = "message m { optional int32 id; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; optional int32 extra; } } } }";
        byte[] file = writeSchema(schema, 30, 10, (g, i) -> {
            g.add("id", i);
            Group element = g.addGroup("items").addGroup("list").addGroup("element");
            element.add("x", (long) i);
            element.add("extra", i);
        });
        List<String> actual = read(reader(List.of(S, X)), storage(file), List.of("id", "items"), 8, List.of(S, X), 0);
        assertEquals(30, actual.size());
        assertEquals("7=[{null,7}]", actual.get(7));
        assertEquals(List.of("column [items.s] is not present in some source files and reads null there"), warnings);
    }

    /**
     * A pushed filter goes through late materialization: whole batches with no survivor skip the elements, partial ones
     * filter them, a row group the statistics exclude is never read, and one they prove matches reads every row.
     */
    public void testLateMaterializedFilterKeepsElementsWithTheirRows() throws IOException {
        List<List<Elem>> rows = randomRows(400, true);
        byte[] file = write("standard", rows, 3, 100, i -> "c" + i);
        Expression filter = new Or(Source.EMPTY, idIn(13, 37), new Or(Source.EMPTY, idIn(150, 151), idIn(300, 400)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        for (List<DatasetField> fields : List.of(List.of(X, S), List.<DatasetField>of())) {
            ParquetReaderCounters counters = new ParquetReaderCounters();
            ParquetFormatReader reader = reader(fields).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(List.of("id", "items"))
                .batchSize(8)
                .readCounters(counters)
                .build();
            List<String> expected = expected(rows, fields, i -> (i >= 13 && i < 37) || i == 150 || i >= 300);
            assertEquals(expected, read(reader, storage(file), ctx, fields, 0));
            assertThat("a row group is pruned", counters.snapshot().rowGroupsKept(), lessThan(counters.snapshot().rowGroupsTotal()));
            // The collection alone: the filter column is appended after it.
            assertEquals(expected, read(reader, storage(file), List.of("items"), 8, fields, 1));
        }
    }

    /**
     * Three collections in one projection beside a scalar, each with its own children and its own list lengths per
     * row, one of them inside a struct, read through a late-materialized filter: each channel holds its own column's
     * elements for its own row.
     */
    public void testSeveralCollectionsInOneProjection() throws IOException {
        List<DatasetField> itemFields = List.of(X, S);
        List<DatasetField> tagFields = List.of(
            DatasetField.value("k", DataType.KEYWORD, true),
            DatasetField.value("n", DataType.LONG, true)
        );
        List<DatasetField> labelFields = List.of(DatasetField.value("w", DataType.LONG, true));
        int count = 300;
        List<List<List<Object>>> items = collectionRows(count, itemFields, 5);
        List<List<List<Object>>> tags = collectionRows(count, tagFields, 2);
        List<List<List<Object>>> labels = collectionRows(count, labelFields, 4);
        String schema = "message m { optional int32 id; "
            + listOf("items", itemFields)
            + listOf("tags", tagFields)
            + "optional group outer { "
            + listOf("labels", labelFields)
            + " } }";
        byte[] file = writeSchema(schema, count, between(3, 20), 100, (g, i) -> {
            g.add("id", i);
            addList(g, "items", items.get(i), itemFields);
            addList(g, "tags", tags.get(i), tagFields);
            if (labels.get(i) != null) {
                addList(g.addGroup("outer"), "labels", labels.get(i), labelFields);
            }
        });
        Expression filter = new Or(Source.EMPTY, idIn(5, 60), idIn(230, 300));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withElementReads(
            List.of(elements("items", itemFields), elements("tags", tagFields), elements("outer.labels", labelFields))
        ).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));

        List<String> expected = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            if ((i >= 5 && i < 60) || i >= 230) {
                expected.add(i + "=" + render(items.get(i)) + render(tags.get(i)) + render(labels.get(i)));
            }
        }
        List<String> actual = new ArrayList<>();
        FormatReadContext ctx = context(List.of("items", "id", "outer.labels", "tags"), between(3, 40));
        try (CloseableIterator<Page> it = reader.read(storage(file), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    List<String> itemRows = render(page, 0, 1, itemFields);
                    List<String> tagRows = render(page, 3, -1, tagFields);
                    List<String> labelRows = render(page, 2, -1, labelFields);
                    for (int r = 0; r < page.getPositionCount(); r++) {
                        actual.add(itemRows.get(r) + tagRows.get(r) + labelRows.get(r));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(expected, actual);
    }

    /** Per row a list of elements, {@code null} for a null list, each element its field values in field order. */
    private static List<List<List<Object>>> collectionRows(int count, List<DatasetField> fields, int maxLength) {
        List<List<List<Object>>> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            if (rarely()) {
                rows.add(null);
                continue;
            }
            List<List<Object>> row = new ArrayList<>();
            int length = between(0, maxLength);
            for (int e = 0; e < length; e++) {
                List<Object> values = new ArrayList<>();
                for (DatasetField field : fields) {
                    Object value = field.dataType() == DataType.LONG ? (Object) (i * 100L + e) : field.name() + i + "_" + e;
                    values.add(rarely() ? null : value);
                }
                row.add(values);
            }
            rows.add(row);
        }
        return rows;
    }

    /** A three-level list of structs named {@code name} whose element has {@code fields}, as LONG or string leaves. */
    private static String listOf(String name, List<DatasetField> fields) {
        StringBuilder leaves = new StringBuilder();
        for (DatasetField field : fields) {
            leaves.append(
                field.dataType() == DataType.LONG
                    ? "optional int64 " + field.name() + "; "
                    : "optional binary " + field.name() + " (STRING); "
            );
        }
        return "optional group " + name + " (LIST) { repeated group list { optional group element { " + leaves + "} } } ";
    }

    private static void addList(Group parent, String name, List<List<Object>> row, List<DatasetField> fields) {
        if (row == null) {
            return;
        }
        Group list = parent.addGroup(name);
        for (List<Object> values : row) {
            Group element = list.addGroup("list").addGroup("element");
            for (int f = 0; f < fields.size(); f++) {
                if (values.get(f) instanceof Long l) {
                    element.add(fields.get(f).name(), l);
                } else if (values.get(f) instanceof String s) {
                    element.add(fields.get(f).name(), s);
                }
            }
        }
    }

    private static String render(List<List<Object>> row) {
        StringBuilder out = new StringBuilder("[");
        for (List<Object> values : row == null ? List.<List<Object>>of() : row) {
            out.append('{').append(String.join(",", values.stream().map(String::valueOf).toList())).append('}');
        }
        return out.append(']').toString();
    }

    /**
     * A Parquet filter without pushed expressions reads only the pages its column index selects, so the element leaves
     * skip rows inside a row group at other page boundaries than the filter column's.
     */
    public void testPageRangesKeepElementsWithTheirRows() throws IOException {
        List<List<Elem>> rows = randomRows(400, true);
        byte[] file = write("standard", rows, 20_000, 200, i -> "c" + i);
        // Neither selected page starts its row group, so every leaf must skip rows before it.
        FilterCompat.Filter filter = FilterCompat.get(
            FilterApi.or(FilterApi.eq(FilterApi.intColumn("id"), 100), FilterApi.eq(FilterApi.intColumn("id"), 330))
        );
        List<String> actual = read(
            reader(List.of(X, S)).withPushedFilter(filter),
            storage(file),
            List.of("id", "items"),
            7,
            List.of(X, S),
            0
        );
        List<String> all = expected(rows, List.of(X, S), i -> true);
        assertThat("pages were skipped", actual.size(), lessThan(rows.size() / 2));
        assertTrue("the element leaves' pages start at different rows", elementLeafPagesDiffer(file));
        for (String id : List.of("100=", "330=")) {
            assertTrue(id, actual.stream().anyMatch(r -> r.startsWith(id)));
        }
        for (String id : List.of("0=", "200=")) {
            assertFalse("first rows of each group are skipped", actual.stream().anyMatch(r -> r.startsWith(id)));
        }
        for (String row : actual) {
            assertEquals(all.get(Integer.parseInt(row.substring(0, row.indexOf('=')))), row);
        }
        List<String> alone = read(reader(List.of(X, S)).withPushedFilter(filter), storage(file), List.of("items"), 7, List.of(X, S), -1);
        assertEquals(actual.stream().map(r -> r.substring(r.indexOf('=') + 1)).toList(), alone);
        List<String> counts = read(reader(List.of()).withPushedFilter(filter), storage(file), List.of("items"), 7, List.of(), -1);
        assertEquals(actual.stream().map(r -> r.substring(r.indexOf('=') + 1).replaceAll("\\{[^}]*}", "{}")).toList(), counts);
    }

    /** Whether, in some row group, the pages of {@code items.x} and {@code items.s} start at different rows. */
    private static boolean elementLeafPagesDiffer(byte[] file) throws IOException {
        try (ParquetFileReader fileReader = openFile(file)) {
            for (BlockMetaData block : fileReader.getRowGroups()) {
                List<List<Long>> firstRows = new ArrayList<>();
                for (ColumnChunkMetaData chunk : block.getColumns()) {
                    if (chunk.getPath().toDotString().startsWith("items.")) {
                        OffsetIndex index = fileReader.readOffsetIndex(chunk);
                        List<Long> starts = new ArrayList<>();
                        for (int p = 0; p < index.getPageCount(); p++) {
                            starts.add(index.getFirstRowIndex(p));
                        }
                        firstRows.add(starts);
                    }
                }
                assertEquals("two element leaves", 2, firstRows.size());
                if (firstRows.get(0).equals(firstRows.get(1)) == false) {
                    return true;
                }
            }
        }
        return false;
    }

    /** {@code skip_row} drops a row whose other column fails its declared type, with its elements, even a whole batch. */
    public void testSkippedRowsDropTheirElements() throws IOException {
        List<List<Elem>> rows = randomRows(120, true);
        byte[] file = write("standard", rows, 3, 50, i -> i % 5 == 2 || (i >= 60 && i < 70) ? "bad" : Integer.toString(i));
        StorageObject storage = storage(file);
        DatasetField items = inferredItems(storage);
        List<DatasetField> planner = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("code", DataType.LONG, true),
            items
        );
        FormatReader reader = reader(List.of(X, S)).withDeclaredTypeColumns(Set.of("code"));
        RangeReadContext ctx = new RangeReadContext(
            List.of("id", "code", "items"),
            10,
            0,
            file.length,
            planner,
            ErrorPolicy.LENIENT,
            warnings::add
        );
        List<String> actual = new ArrayList<>();
        try (CloseableIterator<Page> it = ((ParquetFormatReader) reader).readRange(storage, ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    actual.addAll(render(page, 2, 0, List.of(X, S)));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(expected(rows, List.of(X, S), i -> i % 5 != 2 && (i < 60 || i >= 70)), actual);
    }

    /** An unfiltered limit returns only the first rows, each with its own elements; the I/O clip itself is not observed here. */
    public void testRowLimitCutsElementsWithTheRows() throws IOException {
        List<List<Elem>> rows = randomRows(200, true);
        byte[] file = write("standard", rows, 3, 80, i -> "c" + i);
        int limit = between(1, 150);
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(List.of("id", "items")).batchSize(9).rowLimit(limit).build();
        assertEquals(expected(rows, List.of(X, S), i -> i < limit), read(reader(List.of(X, S)), storage(file), ctx, List.of(X, S), 0));
    }

    /**
     * Two leaves of one element that disagree fail the read in every error mode, naming the row in the file: here row 77,
     * in the third batch of the second row group.
     */
    public void testMalformedListFailsTheReadNamingTheFileRow() throws IOException {
        List<List<Elem>> rows = randomRows(120, false);
        List<List<Elem>> other = new ArrayList<>(rows);
        rows.set(77, List.of(new Elem(1L, "a"), new Elem(2L, "b")));
        other.set(77, List.of(new Elem(1L, "a"), new Elem(2L, "b"), new Elem(3L, "c")));
        byte[] file = spliceLeaf(write("standard", rows, 4, 40, i -> "c"), write("standard", other, 4, 40, i -> "c"), "s");
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            List<Page> pages = new ArrayList<>();
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(List.of("id", "items"))
                .batchSize(16)
                .errorPolicy(policy)
                .build();
            Exception e = expectThrows(Exception.class, () -> {
                try (CloseableIterator<Page> it = reader(List.of(X, S)).read(storage(file), ctx)) {
                    while (it.hasNext()) {
                        pages.add(it.next());
                    }
                }
            });
            assertEquals("pages before the failing batch were emitted", 5, pages.size());
            pages.forEach(Page::releaseBlocks);
            String expected = "field [items.x] has [2] elements in row [78] where [items.s] has [3]";
            assertThat(policy.toString(), causes(e), containsString(expected));
        }
    }

    /** A batch can span selected pages with skipped rows between them; the failure still names the row in the file. */
    public void testMalformedListAfterSkippedPagesNamesTheFileRow() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            rows.add(List.of(new Elem((long) i, "s" + i)));
        }
        List<List<Elem>> other = new ArrayList<>(rows);
        other.set(330, List.of(new Elem(1L, "a"), new Elem(2L, "b")));
        byte[] file = spliceLeaf(write("standard", rows, 20_000, 400, i -> "c"), write("standard", other, 20_000, 400, i -> "c"), "s");
        FilterCompat.Filter filter = FilterCompat.get(
            FilterApi.or(FilterApi.eq(FilterApi.intColumn("id"), 100), FilterApi.eq(FilterApi.intColumn("id"), 330))
        );
        Exception e = expectThrows(
            Exception.class,
            () -> read(reader(List.of(X, S)).withPushedFilter(filter), storage(file), List.of("id", "items"), 400, List.of(X, S), 0)
        );
        assertThat(causes(e), containsString("elements in row [331] where"));
    }

    /**
     * A leaf whose first row starts inside a list fails the read under every policy. Recovering, as a list column does
     * under a lenient one, would move that leaf alone to the next row and pair its values with another row's.
     */
    public void testLeafStartingInsideAListFailsTheRead() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            rows.add(List.of(new Elem(i * 10L, "a" + i), new Elem(i * 10L + 1, "b" + i)));
        }
        byte[] file = write("standard", rows, 20_000, 100, i -> "c");
        startInsideAList(file, "x");
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(List.of("id", "items"))
                .batchSize(2)
                .rowLimit(2)
                .errorPolicy(policy)
                .build();
            Exception e = expectThrows(Exception.class, () -> {
                try (CloseableIterator<Page> it = reader(List.of(X, S)).read(storage(file), ctx)) {
                    while (it.hasNext()) {
                        it.next().releaseBlocks();
                    }
                }
            });
            assertThat(policy.toString(), causes(e), containsString("starts at repetition level [1] instead of [0]"));
        }
    }

    /** Sets the first repetition level of {@code leaf}, in a file of one row group of four rows of two elements, to 1. */
    private static void startInsideAList(byte[] file, String leaf) throws IOException {
        // Length, then one bit-packed group of eight levels, lowest bit first: 0, 1, 0, 1, 0, 1, 0, 1.
        byte[] levels = { 2, 0, 0, 0, 3, (byte) 0xAA };
        try (ParquetFileReader fileReader = openFile(file)) {
            for (ColumnChunkMetaData chunk : fileReader.getRowGroups().get(0).getColumns()) {
                if (chunk.getPath().toDotString().endsWith("." + leaf)) {
                    int end = Math.toIntExact(chunk.getStartingPos() + chunk.getTotalSize());
                    for (int i = Math.toIntExact(chunk.getFirstDataPageOffset()); i + levels.length <= end; i++) {
                        if (Arrays.equals(file, i, i + levels.length, levels, 0, levels.length)) {
                            file[i + levels.length - 1] |= 1;
                            return;
                        }
                    }
                }
            }
        }
        throw new AssertionError("no repetition levels of [" + leaf + "] found");
    }

    /**
     * A breaker trip at any allocation of an element read surfaces as itself and leaves nothing charged. The rising limits
     * trip where the read's peak charge is, in the footer parse or the column chunk fetch rather than the element decode,
     * so each charge the element decode makes is then tripped in turn.
     */
    public void testBreakerTripReleasesEverything() throws IOException {
        List<List<Elem>> rows = randomRows(200, true);
        byte[] file = write("standard", rows, 3, 60, i -> "c" + i);
        int tripped = 0;
        for (long limit = 16 * 1024; limit < 4 * 1024 * 1024; limit += limit / 2) {
            CircuitBreaker limited = new LimitedBreaker("element-trip", ByteSizeValue.ofBytes(limit));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
            FormatReader reader = new ParquetFormatReader(factory).withElementReads(List.of(elements("items", List.of(X, S))));
            try (CloseableIterator<Page> it = reader.read(storage(file), context(List.of("id", "items"), 50))) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertEquals("limit " + limit, 0, limited.getUsed());
        }
        assertThat(tripped, greaterThan(0));

        int trippedInElements = 0;
        for (int charge = 0;; charge++) {
            ElementDecodeTrip limited = new ElementDecodeTrip(charge);
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build();
            FormatReader reader = new ParquetFormatReader(factory).withElementReads(List.of(elements("items", List.of(X, S))));
            boolean completed = false;
            try (CloseableIterator<Page> it = reader.read(storage(file), context(List.of("id", "items"), 50))) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
                completed = true;
            } catch (CircuitBreakingException e) {
                assertTrue(Arrays.stream(e.getStackTrace()).anyMatch(ParquetElementReadTests::isElementDecodeFrame));
                trippedInElements++;
            }
            assertEquals("charge " + charge, 0, limited.getUsed());
            if (completed) {
                break;
            }
        }
        assertThat("trips inside the element decode", trippedInElements, greaterThan(0));
    }

    /** Trips at the {@code n}th charge made from inside the element decode, so a trip there does not depend on a limit. */
    private static final class ElementDecodeTrip extends LimitedBreaker {
        private int remaining;

        ElementDecodeTrip(int n) {
            super("element-decode-trip", ByteSizeValue.ofMb(256));
            this.remaining = n;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes > 0
                && Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(ParquetElementReadTests::isElementDecodeFrame)
                && remaining-- == 0) {
                throw new CircuitBreakingException("tripped inside the element decode", bytes, 0, Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    private static boolean isElementDecodeFrame(StackTraceElement frame) {
        return frame.getClassName().startsWith(ElementDecoder.class.getName())
            || (frame.getClassName().equals(NestedElements.class.getName()) && frame.getMethodName().equals("pack"));
    }

    /** Every copy of the reader carries the request; the baseline copy carries it and refuses it. */
    public void testRequestSurvivesEveryCopy() throws IOException {
        List<List<Elem>> rows = randomRows(40, true);
        byte[] file = write("standard", rows, 3, 15, i -> "c" + i);
        List<String> expected = expected(rows, List.of(X, S), i -> true);
        ParquetFormatReader base = reader(List.of(X, S));
        Expression all = new GreaterThanOrEqual(Source.EMPTY, id(), new Literal(Source.EMPTY, 0, DataType.INTEGER), null);
        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(false, false).get();
        try (DynamicThreshold threshold = new DynamicThreshold("id", ElementType.INT, false, false, channel)) {
            Map<String, FormatReader> copies = Map.ofEntries(
                Map.entry("schemaMaxFields", base.withSchemaMaxFields(500)),
                Map.entry("config", base.withConfigTrackingConsumedKeys(Map.of("schema_max_fields", 400)).value()),
                Map.entry("declaredProvenance", base.withDeclaredProvenanceBinding(true)),
                Map.entry("copySharingCaches", base.copySharingCachesForTests()),
                Map.entry("skipFilterLevelUsefulness", base.withSkipFilterLevelUsefulness()),
                Map.entry("parquetFilter", base.withPushedFilter(FilterCompat.get(FilterApi.gtEq(FilterApi.intColumn("id"), 0)))),
                Map.entry("pushedExpressions", base.withPushedFilter(new ParquetPushedExpressions(List.of(all)))),
                Map.entry("pruningConditions", base.withPruningConditions(List.of(all))),
                Map.entry("filterCleared", base.withPushedFilter(new ParquetPushedExpressions(List.of(all))).withPushedFilter(null)),
                Map.entry("dynamicThreshold", base.withDynamicThreshold(threshold)),
                Map.entry("dateFormats", base.withDeclaredDateFormats(Map.of("code", "yyyy"))),
                Map.entry("declaredTypes", base.withDeclaredTypeColumns(Set.of("code"))),
                Map.entry(
                    "blockFactory",
                    base.withBlockFactory(BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build())
                ),
                Map.entry("ioWatermark", base.withIoWatermark(ParquetIoWatermark.forHeap())),
                Map.entry("heapBufferPool", base.withHeapBufferPool(PoolingHeapByteBufferAllocator.forHeap()))
            );
            for (Map.Entry<String, FormatReader> copy : copies.entrySet()) {
                assertEquals(copy.getKey(), expected, read(copy.getValue(), storage(file), List.of("id", "items"), 6, List.of(X, S), 0));
            }
        }
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> base.withBaselinePath().read(storage(file), context(List.of("id", "items"), 6))
        );
        assertEquals("the baseline Parquet iterator cannot read the elements of [items]", e.getMessage());
    }

    /** Two-phase I/O would fill the collection's channel with nulls, so a read with elements stays single-phase. */
    public void testTwoPhaseIsOffWithElements() throws IOException {
        List<List<Elem>> rows = randomRows(2000, true);
        dictionary = false;
        // No row holds 1500, but its row group's statistics cannot tell, so two-phase reads and drops the whole group.
        byte[] file = write("standard", rows, 20_000, 1000, i -> "x".repeat(256) + i, i -> i == 1500 ? 1501 : i);
        Expression filter = new Or(Source.EMPTY, equalsId(3), equalsId(1500));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        FormatReadContext ctx = context(List.of("id", "code", "items"), 1000);
        try (CloseableIterator<Page> it = new ParquetFormatReader(blockFactory).withPushedFilter(pushed).read(asyncStorage(file), ctx)) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
            assertThat(
                "two-phase runs without elements",
                ((OptimizedParquetColumnIterator) it).twoPhaseRowGroupsAllFiltered(),
                greaterThan(0L)
            );
        }
        List<String> actual = new ArrayList<>();
        try (CloseableIterator<Page> it = reader(List.of(X, S)).withPushedFilter(pushed).read(asyncStorage(file), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                actual.addAll(render(page, 2, 0, List.of(X, S)));
                page.releaseBlocks();
            }
            assertEquals(0L, ((OptimizedParquetColumnIterator) it).twoPhaseRowGroupsAllFiltered());
        }
        assertEquals(expected(rows, List.of(X, S), i -> i == 3), actual);
    }

    public void testRefusals() throws IOException {
        List<List<Elem>> rows = randomRows(10, true);
        byte[] file = write("standard", rows, 3, 10, i -> "c" + i);
        IllegalStateException baseline = expectThrows(
            IllegalStateException.class,
            () -> new ParquetFormatReader(blockFactory, false).withElementReads(List.of(elements("items", List.of(X))))
                .read(storage(file), context(List.of("id", "items"), 4))
        );
        assertThat(baseline.getMessage(), containsString("baseline"));

        Expression onItems = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD),
            new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD),
            null
        );
        FormatReader filtered = reader(List.of(X)).withPushedFilter(new ParquetPushedExpressions(List.of(onItems)));
        IllegalStateException predicate = expectThrows(
            IllegalStateException.class,
            () -> filtered.read(storage(file), context(List.of("id", "items"), 4))
        );
        assertEquals("a filter on [items] cannot be pushed to a read of its elements", predicate.getMessage());

        // A planner typing the collection as a value gives its slot a ColumnInfo, which would read it a second time.
        RangeReadContext typedAsValues = new RangeReadContext(
            List.of("id", "items"),
            4,
            0,
            file.length,
            List.of(DatasetField.value("id", DataType.INTEGER, true), DatasetField.value("items", DataType.KEYWORD, true)),
            ErrorPolicy.STRICT,
            warnings::add
        );
        Exception values = expectThrows(Exception.class, () -> {
            try (CloseableIterator<Page> it = reader(List.of(X)).readRange(storage(file), typedAsValues)) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(causes(values), containsString("column [items] is read for its elements but typed as values"));

        IllegalArgumentException twice = expectThrows(
            IllegalArgumentException.class,
            () -> new ParquetFormatReader(blockFactory).withElementReads(
                List.of(elements("items", List.of()), elements("items", List.of(X)))
            )
        );
        assertEquals("the elements of [items] are requested twice", twice.getMessage());

        byte[] scalars = writeSchema(
            "message m { optional int32 id; optional group items (LIST) { repeated group list { optional int64 element; } } }",
            5,
            5,
            (g, i) -> g.add("id", i)
        );
        Exception shape = expectThrows(
            Exception.class,
            () -> read(reader(List.of(X)), storage(scalars), List.of("id", "items"), 4, List.of(X), 0)
        );
        assertThat(causes(shape), containsString("Cannot read the elements of [items] in ["));
        assertThat(causes(shape), containsString("]: the file holds it as [long], not a list of structs"));

        // Extraction refuses an element column even for no rows, so the answer does not depend on how many rows ask.
        ParquetMetadata footer;
        try (ParquetFileReader fileReader = openFile(file)) {
            footer = fileReader.getFooter();
        }
        ParquetColumnExtractor extractor = new ParquetColumnExtractor(storage(file), reader(List.of(X)), footer, ErrorPolicy.STRICT);
        IllegalStateException extract = expectThrows(
            IllegalStateException.class,
            () -> extractor.extract(new String[] { "items" }, null, new long[0], blockFactory)
        );
        assertEquals("cannot extract the elements of [items]", extract.getMessage());
    }

    private DatasetField inferredItems(StorageObject storage) throws IOException {
        return new ParquetFormatReader(blockFactory).metadata(storage)
            .schema()
            .stream()
            .filter(f -> f.name().equals("items"))
            .findFirst()
            .orElseThrow();
    }

    private ParquetFormatReader reader(List<DatasetField> fields) {
        return new ParquetFormatReader(blockFactory).withElementReads(List.of(elements("items", fields)));
    }

    private FormatReadContext context(List<String> columns, int batchSize) {
        return FormatReadContext.builder().projectedColumns(columns).batchSize(batchSize).informationalWarningSink(warnings::add).build();
    }

    private List<String> read(
        FormatReader reader,
        StorageObject storage,
        List<String> columns,
        int batch,
        List<DatasetField> fields,
        int idChannel
    ) throws IOException {
        return read(reader, storage, context(columns, batch), fields, idChannel);
    }

    /** Renders every row read, prefixed with its id from {@code idChannel} unless that is negative. */
    private List<String> read(FormatReader reader, StorageObject storage, FormatReadContext ctx, List<DatasetField> fields, int idChannel)
        throws IOException {
        List<String> out = new ArrayList<>();
        int itemsChannel = ctx.projectedColumns().indexOf("items");
        try (CloseableIterator<Page> it = reader.read(storage, ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                try {
                    out.addAll(render(page, itemsChannel, idChannel, fields));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return out;
    }

    private List<String> render(Page page, int itemsChannel, int idChannel, List<DatasetField> fields) {
        ElementType[] types = new ElementType[fields.size()];
        int[] slots = new int[fields.size()];
        for (int f = 0; f < fields.size(); f++) {
            types[f] = fields.get(f).dataType() == DataType.LONG ? ElementType.LONG : ElementType.BYTES_REF;
            slots[f] = slotOf(fields, fields.get(f));
        }
        List<String> out = new ArrayList<>();
        try (Elements elements = NestedElements.unpack(page.getBlock(itemsChannel), types, slots, blockFactory)) {
            for (int r = 0; r < page.getPositionCount(); r++) {
                StringBuilder row = new StringBuilder();
                if (idChannel >= 0) {
                    IntBlock ids = page.getBlock(idChannel);
                    row.append(ids.getInt(ids.getFirstValueIndex(r))).append('=');
                }
                row.append('[');
                for (int e = elements.firstElement()[r]; e < elements.firstElement()[r + 1]; e++) {
                    List<String> values = new ArrayList<>();
                    for (Block field : elements.fields()) {
                        values.add(value(field, e));
                    }
                    row.append('{').append(String.join(",", values)).append('}');
                }
                out.add(row.append(']').toString());
            }
        }
        return out;
    }

    private static String value(Block field, int position) {
        if (field.isNull(position)) {
            return "null";
        }
        return field instanceof LongBlock longs
            ? Long.toString(longs.getLong(position))
            : ((BytesRefBlock) field).getBytesRef(position, new BytesRef()).utf8ToString();
    }

    private static List<String> expected(List<List<Elem>> rows, List<DatasetField> fields, IntPredicate keep) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            if (keep.test(i) == false) {
                continue;
            }
            StringBuilder row = new StringBuilder().append(i).append("=[");
            for (Elem elem : rows.get(i) == null ? List.<Elem>of() : rows.get(i)) {
                if (elem != null) {
                    List<String> values = new ArrayList<>();
                    for (DatasetField field : fields) {
                        Object v = field == X ? elem.x() : elem.s();
                        values.add(String.valueOf(v));
                    }
                    row.append('{').append(String.join(",", values)).append('}');
                }
            }
            out.add(row.append(']').toString());
        }
        return out;
    }

    /** Rows of null lists, empty lists, null entries (when {@code nullEntries}), empty elements and null fields. */
    private static List<List<Elem>> randomRows(int count, boolean nullEntries) {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int kind = between(0, 9);
            if (kind == 0) {
                rows.add(null);
                continue;
            }
            List<Elem> row = new ArrayList<>();
            int length = kind == 1 ? 0 : between(1, 5);
            for (int e = 0; e < length; e++) {
                row.add(nullEntries && rarely() ? null : new Elem(rarely() ? null : i * 10L + e, rarely() ? null : "s" + i + "_" + e));
            }
            rows.add(row);
        }
        return rows;
    }

    private byte[] write(String encoding, List<List<Elem>> rows, int pageRows, int groupRows, IntFunction<String> code) throws IOException {
        return write(encoding, rows, pageRows, groupRows, code, i -> i);
    }

    /** Writes {@code rows} as column {@code items} in {@code encoding}, beside {@code id} and a string {@code code}. */
    private byte[] write(String encoding, List<List<Elem>> rows, int pageRows, int groupRows, IntFunction<String> code, IntUnaryOperator id)
        throws IOException {
        String fields = "optional int64 x; optional binary s (STRING);";
        String[] shape = switch (encoding) {
            case "standard" -> new String[] { "list", "element", "repeated group list { optional group element { " + fields + " } }" };
            case "required-element" -> new String[] {
                "list",
                "element",
                "repeated group list { required group element { " + fields + " } }" };
            case "wrapper" -> new String[] {
                "bag",
                "array_element",
                "repeated group bag { optional group array_element { " + fields + " } }" };
            case "array" -> new String[] { "array", null, "repeated group array { " + fields + " }" };
            case "tuple" -> new String[] { "items_tuple", null, "repeated group items_tuple { " + fields + " }" };
            case "two-level" -> new String[] { "entry", null, "repeated group entry { " + fields + " }" };
            default -> throw new AssertionError(encoding);
        };
        String schema = "message m { optional int32 id; optional binary code (STRING); optional group items (LIST) { " + shape[2] + " } }";
        return writeSchema(schema, rows.size(), pageRows, groupRows, (g, i) -> {
            g.add("id", id.applyAsInt(i));
            g.add("code", code.apply(i));
            if (rows.get(i) == null) {
                return;
            }
            Group items = g.addGroup("items");
            for (Elem elem : rows.get(i)) {
                Group entry = items.addGroup(shape[0]);
                if (elem == null) {
                    continue;
                }
                Group element = shape[1] == null ? entry : entry.addGroup(shape[1]);
                if (elem.x() != null) {
                    element.add("x", elem.x());
                }
                if (elem.s() != null) {
                    element.add("s", elem.s());
                }
            }
        });
    }

    private interface RowWriter {
        void write(Group group, int row);
    }

    private byte[] writeSchema(String schemaText, int rows, int groupRows, RowWriter rowWriter) throws IOException {
        return writeSchema(schemaText, rows, 20_000, groupRows, rowWriter);
    }

    private byte[] writeSchema(String schemaText, int rows, int pageRows, int groupRows, RowWriter rowWriter) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(schemaText);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ElementLeavesTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(dictionary)
                // Pages close at a few hundred bytes as well as at pageRows, so each leaf has its own page boundaries.
                .withPageSize(256)
                .withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1)
                .withPageRowCountLimit(pageRows)
                .withRowGroupRowCountLimit(groupRows)
                .withRowGroupSize(64L * 1024 * 1024)
                .build()
        ) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int i = 0; i < rows; i++) {
                Group group = factory.newGroup();
                rowWriter.write(group, i);
                writer.write(group);
            }
        }
        return bytes.toByteArray();
    }

    /** {@code base} with the chunks of the element leaf {@code leaf} taken from {@code donor}, which has the same row groups. */
    private static byte[] spliceLeaf(byte[] base, byte[] donor, String leaf) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ParquetFileReader baseReader = openFile(base); ParquetFileReader donorReader = openFile(donor)) {
            MessageType schema = baseReader.getFooter().getFileMetaData().getSchema();
            ParquetFileWriter writer = new ParquetFileWriter(
                ElementLeavesTests.outputFile(bytes),
                schema,
                ParquetFileWriter.Mode.CREATE,
                1 << 26,
                0
            );
            writer.start();
            List<BlockMetaData> donorBlocks = donorReader.getRowGroups();
            try (SeekableInputStream baseIn = streamOf(base); SeekableInputStream donorIn = streamOf(donor)) {
                for (int g = 0; g < baseReader.getRowGroups().size(); g++) {
                    BlockMetaData block = baseReader.getRowGroups().get(g);
                    writer.startBlock(block.getRowCount());
                    for (int c = 0; c < block.getColumns().size(); c++) {
                        ColumnChunkMetaData chunk = block.getColumns().get(c);
                        ColumnDescriptor desc = schema.getColumnDescription(chunk.getPath().toArray());
                        boolean donated = chunk.getPath().toDotString().endsWith("." + leaf);
                        ColumnChunkMetaData from = donated ? donorBlocks.get(g).getColumns().get(c) : chunk;
                        ParquetFileReader source = donated ? donorReader : baseReader;
                        writer.appendColumnChunk(
                            desc,
                            donated ? donorIn : baseIn,
                            from,
                            null,
                            source.readColumnIndex(from),
                            source.readOffsetIndex(from)
                        );
                    }
                    writer.endBlock();
                }
            }
            writer.end(Map.of());
        }
        return bytes.toByteArray();
    }

    private static SeekableInputStream streamOf(byte[] data) throws IOException {
        return new ParquetStorageObjectAdapter(storage(data), FooterByteCache.fromSettings(Settings.EMPTY), NoopCircuitBreaker.INSTANCE)
            .newStream();
    }

    private static ParquetFileReader openFile(byte[] data) throws IOException {
        return ParquetFileReader.open(
            new ParquetStorageObjectAdapter(storage(data), FooterByteCache.fromSettings(Settings.EMPTY), NoopCircuitBreaker.INSTANCE),
            PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
        );
    }

    private static StorageObject storage(byte[] data) {
        return ElementLeavesTests.storageObject(data);
    }

    /** Storage that reports native async reads, the condition for two-phase I/O, and serves them inline. */
    private static StorageObject asyncStorage(byte[] data) {
        StorageObject delegate = storage(data);
        return new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                return delegate.newStream(position, length);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> l
            ) {
                try (InputStream stream = newStream(position, length)) {
                    l.onResponse(new DirectReadBuffer(ByteBuffer.wrap(stream.readAllBytes()), () -> {}));
                } catch (Exception e) {
                    l.onFailure(e);
                }
            }
        };
    }

    private static ReferenceAttribute id() {
        return new ReferenceAttribute(Source.EMPTY, "id", DataType.INTEGER);
    }

    private static Expression idIn(int from, int to) {
        return new And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, id(), new Literal(Source.EMPTY, from, DataType.INTEGER), null),
            new LessThan(Source.EMPTY, id(), new Literal(Source.EMPTY, to, DataType.INTEGER), null)
        );
    }

    private static Expression equalsId(int value) {
        return new Equals(Source.EMPTY, id(), new Literal(Source.EMPTY, value, DataType.INTEGER), null);
    }

    /** Every message in the cause chain, so a check does not depend on which layer wrapped the failure. */
    private static String causes(Throwable t) {
        StringBuilder out = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            out.append(c.getMessage()).append('\n');
        }
        return out.toString();
    }

    /** Children are packed in path order, whatever order a test lists them in. */
    private static int slotOf(List<DatasetField> children, DatasetField child) {
        return (int) children.stream().filter(other -> other.name().compareTo(child.name()) < 0).count();
    }

    /** The list column pruned to the given children, each named by its path below the element. */
    private static DatasetField elements(String column, List<DatasetField> children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return DatasetField.list(column, true, DatasetField.struct("element", true, byName));
    }
}
