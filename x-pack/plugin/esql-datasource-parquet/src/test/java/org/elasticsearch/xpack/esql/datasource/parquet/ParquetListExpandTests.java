/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter.UnboundRecordFilter;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.CheckedBiFunction;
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
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntToLongFunction;
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.startsWith;

/**
 * Expanding a list through {@link ParquetFormatReader#read}: files written here, and every output row compared with expanding
 * the same rows in memory, on every path that drops, skips or repeats rows. Each value says which row and element it is from,
 * so a child out of step with the other columns shows.
 */
public class ParquetListExpandTests extends ESTestCase {

    private static final String[] ENCODINGS = { "standard", "required-element", "wrapper", "array", "tuple", "two-level" };
    private static final DatasetField X = DatasetField.value("x", DataType.LONG, true);
    private static final DatasetField S = DatasetField.value("s", DataType.KEYWORD, true);

    private final CircuitBreaker breaker = new LimitedBreaker("element-read", ByteSizeValue.ofMb(256));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final List<String> warnings = new ArrayList<>();
    /** Whether files are written dictionary-encoded; off where a dictionary would prune the row group a test needs read. */
    private boolean dictionary = randomBoolean();
    private CompressionCodecName codec = randomFrom(
        CompressionCodecName.UNCOMPRESSED,
        CompressionCodecName.SNAPPY,
        CompressionCodecName.ZSTD
    );
    private final WriterVersion version = randomFrom(WriterVersion.values());

    @After
    public void assertNothingLeaked() {
        assertEquals("every block and buffer must be released", 0, breaker.getUsed());
    }

    /** One element: {@code null} fields are null; a {@code null} element in a row's list is a null entry. */
    private record Elem(Long x, String s) {}

    /** Random rows, shapes, pages, batches, projections, filters and limits. */
    public void testMatchesExpandingInMemory() throws IOException {
        for (String encoding : ENCODINGS) {
            List<List<Elem>> rows = randomRows(between(1, 300), encoding.equals("standard") || encoding.equals("wrapper"));
            byte[] file = write(encoding, rows, randomFrom(2, 6, 20_000), between(30, 200), i -> "c" + i);
            // The children read are the ones inference describes.
            assertEquals(
                encoding,
                Map.of("x", X, "s", S),
                inferredItems(storage(file)).children().get(DatasetField.ELEMENT_NAME).children()
            );
            List<String> columns = new ArrayList<>(randomSubsetOf(List.of("id", "code", "items.x", "items.s")));
            Collections.shuffle(columns, random());
            int from = between(0, rows.size());
            int to = between(from, rows.size());
            FormatReader reader = reader(X, S);
            IntPredicate keep = i -> true;
            if (randomBoolean()) {
                reader = reader.withPushedFilter(new ParquetPushedExpressions(List.of(idIn(from, to))));
                keep = i -> i >= from && i < to;
                if (columns.contains("id") == false) {
                    columns.add("id");
                }
            }
            List<String> expected = expected(rows, columns, keep);
            int limit = randomBoolean() ? FormatReader.NO_LIMIT : between(0, expected.size() + 5);
            if (limit != FormatReader.NO_LIMIT) {
                expected = expected.subList(0, Math.min(limit, expected.size()));
            }
            FormatReadContext ctx = contextBuilder(columns, randomFrom(1, 7, 40, 1000)).rowLimit(limit).build();
            StorageObject storage = randomBoolean() ? storage(file) : asyncStorage(file, new AtomicLong());
            assertEquals(encoding + " " + columns + " limit " + limit, expected, read(reader, storage, ctx));
        }
    }

    public void testFileWithoutTheColumnGivesOneRowPerFileRow() throws IOException {
        byte[] file = writeSchema("message m { optional int32 id; }", 20, 20, (g, i) -> g.add("id", i));
        List<String> expected = IntStream.range(0, 20).mapToObj(i -> i + ",null").toList();
        assertEquals(expected, read(reader(X), storage(file), context(List.of("id", "items.x"), 7)));
        assertEquals(List.of("column [items.x] is not present in some source files and reads null there"), warnings);
        assertEquals(Collections.nCopies(20, ""), read(reader(), storage(file), context(List.of(), 7)));
    }

    /**
     * A file where the column is a struct has no list to expand, and the read gives one row per file row. A filter in Parquet's
     * own form on a name below the column is refused all the same, as the same condition is when it is an expression: what
     * the name means does not change from file to file.
     */
    public void testRawFilterWhereTheFileHasNoListOfStructsIsRefused() throws IOException {
        String schema = "message m { optional int32 id; optional group items { optional int64 x; optional int64 y; } }";
        byte[] file = writeSchema(schema, 20, 20, (g, i) -> {
            g.add("id", i);
            g.addGroup("items").append("x", (long) i).append("y", 3L);
        });
        List<String> expected = IntStream.range(0, 20).mapToObj(i -> i + ",null").toList();
        assertEquals(expected, read(reader(X), storage(file), context(List.of("id", "items.x"), 7)));
        for (String field : List.of("items.x", "items.y")) {
            FilterCompat.Filter filter = FilterCompat.get(FilterApi.eq(FilterApi.longColumn(field), 3L));
            IllegalStateException refused = expectThrows(
                IllegalStateException.class,
                () -> reader(X).withPushedFilter(filter).read(storage(file), context(List.of("id", "items.x"), 7))
            );
            assertEquals("a filter on [" + field + "] cannot be pushed to a read that expands [items]", refused.getMessage());
        }
    }

    /** One file of a dataset can hold the column as something else; its rows stay, as they do when a column's type differs. */
    public void testFileWithAnotherShapeGivesOneRowPerFileRow() throws IOException {
        String schema = "message m { optional int32 id; optional group items (LIST) { repeated group list { optional int64 element; } } }";
        byte[] file = writeSchema(schema, 20, 20, (g, i) -> {
            g.add("id", i);
            g.addGroup("items").addGroup("list").add("element", (long) i);
            g.getGroup("items", 0).addGroup("list").add("element", 5L);
        });
        List<String> expected = IntStream.range(0, 20).mapToObj(i -> i + ",null").toList();
        assertEquals(expected, read(reader(X), storage(file), context(List.of("id", "items.x"), 7)));
        String reason = "column [items]: [long] in the file, [a list of structs] in the query";
        assertEquals(2, warnings.size());
        assertThat(warnings.get(0), containsString("returning null"));
        assertEquals(reason, warnings.get(1));

        warnings.clear();
        assertEquals(Collections.nCopies(20, ""), read(reader(), storage(file), context(List.of(), 7)));
        assertEquals(2, warnings.size());
        assertEquals(reason, warnings.get(1));

        // Where a condition rules out every row group, no row reads null, so nothing warns.
        warnings.clear();
        FormatReader pruned = reader().withPruningConditions(List.of(equalsId(1000)));
        assertEquals(List.of(), read(pruned, storage(file), context(List.of(), 7)));
        assertEquals(List.of(), warnings);
        // The same when the read has columns to decode.
        FormatReader prunedChild = reader(X).withPruningConditions(List.of(equalsId(1000)));
        assertEquals(List.of(), read(prunedChild, storage(file), context(List.of("id", "items.x"), 7)));
        assertEquals(List.of(), warnings);
    }

    /** A declared column the file cannot give drops its rows under {@code skip_row}, so nothing is said to read null. */
    public void testNoNullWarningForDroppedRows() throws IOException {
        String schema = "message m { optional int64 id; optional group items (LIST) { repeated int64 element; } }";
        byte[] file = writeSchema(schema, 5, 5, (g, i) -> g.add("id", (long) i));
        ParquetFormatReader reader = (ParquetFormatReader) reader(X).withDeclaredTypeColumns(Set.of("id"));
        List<DatasetField> query = List.of(
            DatasetField.value("id", DataType.BOOLEAN, true),
            DatasetField.value("items.x", DataType.LONG, true)
        );
        List<String> columns = List.of("id", "items.x");
        RangeReadContext ctx = new RangeReadContext(columns, 7, 0, file.length, query, ErrorPolicy.LENIENT, warnings::add);
        assertEquals(List.of(), drain(reader.readRange(storage(file), ctx)));
        assertThat(String.join(";", warnings), containsString("[id]"));
        assertThat(String.join(";", warnings), not(containsString("items")));
    }

    /** A null element is a row with null children, in every row group, and nothing warns. */
    public void testNullElementsGiveRows() throws IOException {
        List<List<Elem>> rows = Collections.nCopies(20, Arrays.asList(new Elem(1L, "a"), null, new Elem(2L, "b")));
        byte[] file = write("standard", rows, 5, 5, i -> "c");
        List<String> perRow = List.of("c,1", "c,null", "c,2");
        List<String> expected = Collections.nCopies(20, perRow).stream().flatMap(List::stream).toList();
        assertEquals(expected, read(reader(X), storage(file), context(List.of("code", "items.x"), 7)));
        assertEquals(List.of(), warnings);
    }

    /** A child the file's element lacks is null and warned about as a missing column is; a field nobody asked for is unread. */
    public void testChildMissingFromTheFile() throws IOException {
        String schema = "message m { optional int32 id; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; optional int32 extra; } } } }";
        byte[] file = writeSchema(schema, 30, 10, (g, i) -> {
            g.add("id", i);
            Group element = g.addGroup("items").addGroup("list").addGroup("element");
            element.add("x", (long) i);
            element.add("extra", i);
        });
        List<String> actual = read(reader(X, S), storage(file), context(List.of("id", "items.s", "items.x"), 8));
        assertEquals(IntStream.range(0, 30).mapToObj(i -> i + ",null," + i).toList(), actual);
        assertEquals(List.of("column [items.s] is not present in some source files and reads null there"), warnings);
    }

    /** A child without a type reads as null without being called missing; one of another type gets that warning and no other. */
    public void testUntypedAndMistypedChildren() throws IOException {
        byte[] file = write("standard", List.of(List.of(new Elem(1L, "a"))), 5, 5, i -> "c");
        DatasetField nothing = DatasetField.value("nothing", DataType.NULL, true);
        DatasetField unsupported = DatasetField.value("odd", DataType.UNSUPPORTED, true);
        List<String> columns = List.of("items.nothing", "items.odd", "items.x");
        assertEquals(List.of("null,null,1"), read(reader(nothing, unsupported, X), storage(file), context(columns, 5)));
        assertEquals(List.of(), warnings);

        DatasetField mistyped = DatasetField.value("s", DataType.LONG, true);
        assertEquals(List.of("null,1"), read(reader(mistyped, X), storage(file), context(List.of("items.s", "items.x"), 5)));
        assertThat(String.join(";", warnings), containsString("[items.s]"));
        assertThat(String.join(";", warnings), not(containsString("is not present")));
    }

    /** A value that fails conversion follows the error mode: it is null, its element gives no row, or the read fails. */
    public void testChildThatFailsConversionFollowsTheErrorMode() throws IOException {
        List<List<Elem>> rows = List.of(List.of(new Elem(1L, "a"), new Elem(-5L, "b"), new Elem(3L, "c")), List.of(new Elem(-6L, "d")));
        byte[] file = write("standard", rows, 5, 5, i -> "c");
        FormatReader reader = reader(DatasetField.value("x", DataType.UNSIGNED_LONG, true), S);
        List<String> columns = List.of("items.s", "items.x");
        String one = "a," + NumericUtils.asLongUnsigned(1);
        String three = "c," + NumericUtils.asLongUnsigned(3);
        for (int batchSize : new int[] { 1, 2, 5 }) {
            warnings.clear();
            FormatReadContext nulls = contextBuilder(columns, batchSize).errorPolicy(ErrorPolicy.PERMISSIVE).build();
            assertEquals(List.of(one, "b,null", three, "d,null"), read(reader, storage(file), nulls));
            assertThat(String.join(";", warnings), containsString("returning null"));
            assertThat(String.join(";", warnings), containsString("[items.x]"));

            warnings.clear();
            FormatReadContext skips = contextBuilder(columns, batchSize).errorPolicy(ErrorPolicy.LENIENT).build();
            assertEquals(List.of(one, three), read(reader, storage(file), skips));
            assertThat(String.join(";", warnings), containsString("skipping their rows"));
            assertThat(String.join(";", warnings), containsString("[items.x]"));
        }
        FormatReadContext strict = contextBuilder(columns, 5).errorPolicy(ErrorPolicy.STRICT).build();
        Exception e = expectThrows(Exception.class, () -> read(reader, storage(file), strict));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("[items.x]"));
        // A child that is asked for and not projected is not read, so its values cannot fail the read.
        FormatReadContext count = contextBuilder(List.of(), 5).errorPolicy(ErrorPolicy.STRICT).build();
        assertEquals(Collections.nCopies(4, ""), read(reader, storage(file), count));
        FormatReadContext other = contextBuilder(List.of("items.s"), 5).errorPolicy(ErrorPolicy.STRICT).build();
        assertEquals(List.of("a", "b", "c", "d"), read(reader, storage(file), other));
    }

    /**
     * A child is converted as a top-level column of its types is: timestamps described as dates read as the same values in
     * both, in milliseconds as they are, and in microseconds as whatever a column that the file stores so reads as.
     */
    public void testChildConvertsAsATopLevelColumnOfTheSameTypes() throws IOException {
        long[] stored = { 0L, 1_700_000_000_123L, -1_234L, 999L, 4_102_444_800_000L };
        for (String unit : new String[] { "MILLIS", "MICROS" }) {
            String time = "(TIMESTAMP(" + unit + ",true))";
            String schema = "message m { optional int64 ts "
                + time
                + "; optional group items (LIST) { repeated group list {"
                + " optional group element { optional int64 t "
                + time
                + "; } } } }";
            byte[] file = writeSchema(schema, stored.length, 100, (g, i) -> {
                g.add("ts", stored[i]);
                g.addGroup("items").addGroup("list").addGroup("element").add("t", stored[i]);
            });
            DatasetField date = DatasetField.value("ts", DataType.DATETIME, true);
            ParquetFormatReader reader = reader(DatasetField.value("t", DataType.DATETIME, true));
            List<String> columns = List.of("ts", "items.t");
            RangeReadContext ctx = new RangeReadContext(columns, 3, 0, file.length, List.of(date), ErrorPolicy.STRICT, warnings::add);
            List<String> rows = drain(reader.readRange(storage(file), ctx));
            assertEquals(stored.length, rows.size());
            for (int i = 0; i < stored.length; i++) {
                String[] values = rows.get(i).split(",");
                assertEquals(unit + " row " + i, values[0], values[1]);
                if (unit.equals("MILLIS")) {
                    assertEquals(Long.toString(stored[i]), values[1]);
                }
            }
        }
    }

    /** A value that cannot be converted, in a row that the filter drops, is not converted and gives no warning. */
    public void testNoWarningForAFilteredRow() throws IOException {
        List<List<Elem>> rows = List.of(List.of(new Elem(-5L, "a"), new Elem(1L, "b")), List.of(new Elem(2L, "c"), new Elem(-6L, "d")));
        byte[] file = write("standard", rows, 5, 5, i -> "c");
        List<String> columns = List.of("items.s", "items.x", "id");
        ParquetFormatReader reader = reader(DatasetField.value("x", DataType.UNSIGNED_LONG, true), S);
        for (int id = 0; id < 2; id++) {
            warnings.clear();
            FormatReader filtered = reader.withPushedFilter(new ParquetPushedExpressions(List.of(equalsId(id))));
            FormatReadContext skips = contextBuilder(columns, 5).errorPolicy(ErrorPolicy.LENIENT).build();
            String kept = id == 0 ? "b," + NumericUtils.asLongUnsigned(1) + ",0" : "c," + NumericUtils.asLongUnsigned(2) + ",1";
            assertEquals(List.of(kept), read(filtered, storage(file), skips));
            String given = String.join(";", warnings);
            assertThat(given, containsString(id == 0 ? "[-5]" : "[-6]"));
            assertThat(given, not(containsString(id == 0 ? "[-6]" : "[-5]")));
        }
    }

    private static final String TIMES = "message m { optional int32 id; optional group items (LIST) { repeated group list {"
        + " optional group element { optional int64 t (TIMESTAMP(MICROS,true)); optional int64 u (TIMESTAMP(MICROS,true)); } } } }";
    private static final DatasetField T = DatasetField.value("t", DataType.DATE_NANOS, true);
    private static final DatasetField U = DatasetField.value("u", DataType.DATE_NANOS, true);
    /** Microseconds that do not fit in nanoseconds, which the read gives as null with a warning. */
    private static final long OUT_OF_RANGE = Long.MAX_VALUE / 2;

    /** A file of {@link #TIMES} whose row {@code i} has {@code lengths[i]} elements, with the times {@code time} gives a row. */
    private byte[] writeTimes(int[] lengths, IntToLongFunction time) throws IOException {
        return writeSchema(TIMES, lengths.length, 100, (g, i) -> {
            g.add("id", i);
            Group items = g.addGroup("items");
            for (int e = 0; e < lengths[i]; e++) {
                Group element = items.addGroup("list").addGroup("element");
                element.add("t", time.applyAsLong(i));
                element.add("u", time.applyAsLong(i));
            }
        });
    }

    /** A value that the read warns about while it decodes it, in a row that the filter drops, gives no warning. */
    public void testNoWarningForAValueOutOfRangeInAFilteredRow() throws IOException {
        int[] lengths = new int[20];
        Arrays.fill(lengths, 1);
        byte[] file = writeTimes(lengths, i -> i == 5 ? OUT_OF_RANGE : 1_000L * i);
        FormatReadContext ctx = contextBuilder(List.of("id", "items.t", "items.u"), 100).build();
        assertEquals(20, read(reader(T, U), storage(file), ctx).size());
        assertThat(String.join(";", warnings), containsString("column [items.t]: timestamps outside"));
        // Rows 0 to 2 and 10 to 12: enough of the batch, in two runs, for a child to be decoded whole and then filtered.
        Expression kept = new Or(Source.EMPTY, idIn(0, 3), idIn(10, 13));
        warnings.clear();
        assertEquals(6, read(reader(T, U).withPushedFilter(new ParquetPushedExpressions(List.of(kept))), storage(file), ctx).size());
        assertEquals(List.of(), warnings);
    }

    /** A damaged list fails the read before a value is decoded, so the read does not warn about a value of such a file. */
    public void testDamagedListFailsBeforeAValueWarns() throws IOException {
        byte[] base = writeTimes(new int[] { 1, 2, 3 }, i -> i == 0 ? OUT_OF_RANGE : 1_000L);
        byte[] donor = writeTimes(new int[] { 1, 3, 2 }, i -> i == 0 ? OUT_OF_RANGE : 1_000L);
        byte[] file = spliceLeaf(base, donor, "u");
        FormatReadContext ctx = contextBuilder(List.of("id", "items.t", "items.u"), 100).build();
        Exception e = expectThrows(ListExpansionException.class, () -> read(reader(T, U), storage(file), ctx));
        assertThat(e.getMessage(), containsString("have different numbers of elements in row [2]"));
        assertEquals(List.of(), warnings);
        // The values are read where the list is whole.
        assertEquals(6, read(reader(T, U), storage(base), ctx).size());
        assertThat(String.join(";", warnings), containsString("column [items.t]: timestamps outside"));
    }

    /** Rows that a filter rejects are no errors, however few errors are allowed. */
    public void testFilteredRowsAreNoErrors() throws IOException {
        List<List<Elem>> rows = Collections.nCopies(10, Collections.nCopies(10, new Elem(1L, "s")));
        byte[] file = write("standard", rows, 20_000, 10, i -> "c");
        FormatReader reader = reader(X).withPushedFilter(new ParquetPushedExpressions(List.of(equalsId(0))));
        for (int batchSize : new int[] { 3, 100 }) {
            FormatReadContext context = contextBuilder(List.of("id", "items.x"), batchSize).errorPolicy(new ErrorPolicy(5, false)).build();
            assertEquals(Collections.nCopies(10, "0,1"), read(reader, storage(file), context));
        }
    }

    /**
     * A row of the file that loses an element is one error among the rows of the file, however many elements it loses and
     * however many batches they are in, and a limit is met by rows that were not dropped.
     */
    public void testDroppedElementsAndTheErrorBudgetAndLimit() throws IOException {
        Elem bad = new Elem(-1L, "bad");
        Elem good = new Elem(2L, "good");
        // Every other row loses three of its four elements, which a batch of three does not hold together, and a batch of one
        // reads as a loss, none, and two more. The ratio is checked after each batch, so a row that loses none comes first.
        List<List<Elem>> rows = IntStream.range(0, 10)
            .mapToObj(i -> i % 2 == 1 ? List.of(bad, good, bad, bad) : List.of(good, good))
            .toList();
        byte[] file = write("standard", rows, 2, 10, i -> "c");
        FormatReader reader = reader(DatasetField.value("x", DataType.UNSIGNED_LONG, true), S);
        List<String> columns = List.of("items.s", "items.x");
        for (int batchSize : new int[] { 1, 3, 1000 }) {
            for (ErrorPolicy enough : List.of(new ErrorPolicy(5, false), new ErrorPolicy(Long.MAX_VALUE, 0.5, false))) {
                assertEquals(15, read(reader, storage(file), contextBuilder(columns, batchSize).errorPolicy(enough).build()).size());
            }
            for (ErrorPolicy tooFew : List.of(new ErrorPolicy(4, false), new ErrorPolicy(Long.MAX_VALUE, 0.49, false))) {
                FormatReadContext context = contextBuilder(columns, batchSize).errorPolicy(tooFew).build();
                Exception e = expectThrows(Exception.class, () -> read(reader, storage(file), context));
                assertThat(ExceptionsHelper.stackTrace(e), containsString("dropped rows in ["));
            }
        }
        FormatReadContext limited = contextBuilder(columns, 100).errorPolicy(ErrorPolicy.LENIENT).rowLimit(7).build();
        List<String> seven = read(reader, storage(file), limited);
        assertEquals(Collections.nCopies(7, "good," + NumericUtils.asLongUnsigned(2)), seven);
    }

    /**
     * With a pushed filter and a LIMIT, expansion must not decode or cast scalar columns on
     * source rows past the LIMIT under STRICT.
     */
    public void testLimitWithFilterDoesNotCastScalarPastLimit() throws IOException {
        List<List<Elem>> rows = IntStream.range(0, 20).mapToObj(i -> List.of(new Elem((long) i, "ok"))).toList();
        int rowLimit = 5;
        byte[] file = write("standard", rows, 20, 100, i -> i < rowLimit ? "7" : "bad_code");
        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("code", DataType.INTEGER, true),
            DatasetField.value("items.x", DataType.LONG, true)
        );
        FormatReader reader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(idIn(0, 15))))
            .withDeclaredTypeColumns(Set.of("code"));
        FormatReadContext ctx = contextBuilder(List.of("id", "code", "items.x"), 100).readSchema(declared)
            .errorPolicy(ErrorPolicy.STRICT)
            .rowLimit(rowLimit)
            .build();
        List<String> out = read(reader, storage(file), ctx);
        assertEquals(List.of("0,7,0", "1,7,1", "2,7,2", "3,7,3", "4,7,4"), out);
    }

    /**
     * List expansion with LIMIT 10 must decode full batchSize batches and still enforce the
     * STRICT error boundary by source row position.
     */
    public void testListExpandRowLimitDecodesFullBatches() throws IOException {
        int totalRows = 20_000;
        int rowLimit = 10;
        int batchSize = 4096;
        int matchStart = 19_980;
        int matchEnd = matchStart + rowLimit;
        List<List<Elem>> rows = IntStream.range(0, totalRows).mapToObj(i -> List.of(new Elem((long) i, "ok"))).toList();
        byte[] file = write("standard", rows, totalRows, totalRows, i -> i == matchEnd ? "bad_code" : "7");
        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.LONG, false),
            DatasetField.value("code", DataType.INTEGER, true),
            DatasetField.value("items.x", DataType.LONG, true)
        );
        FormatReader reader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(idIn(matchStart, matchEnd + 1))))
            .withDeclaredTypeColumns(Set.of("code"));
        FormatReadContext ctx = contextBuilder(List.of("id", "code", "items.x"), batchSize).readSchema(declared)
            .errorPolicy(ErrorPolicy.STRICT)
            .rowLimit(rowLimit)
            .build();
        int batches = 0;
        List<String> out = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(storage(file), ctx)) {
            while (iter.hasNext()) {
                batches++;
                out.addAll(rowsOf(iter.next()));
            }
        }
        assertEquals(rowLimit, out.size());
        assertEquals(matchStart + ",7," + matchStart, out.getFirst());
        assertEquals((matchEnd - 1) + ",7," + (matchEnd - 1), out.getLast());
        // ListExpander also stops at the list column's Parquet page boundaries, so compare against
        // the same scan without a row limit: LIMIT 10 must not shrink batches below page boundaries.
        FormatReader noLimitReader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(idIn(matchStart, matchEnd))))
            .withDeclaredTypeColumns(Set.of("code"));
        FormatReadContext noLimitCtx = contextBuilder(List.of("id", "code", "items.x"), batchSize).readSchema(declared)
            .errorPolicy(ErrorPolicy.STRICT)
            .build();
        int noLimitBatches = 0;
        try (CloseableIterator<Page> iter = noLimitReader.read(storage(file), noLimitCtx)) {
            while (iter.hasNext()) {
                noLimitBatches++;
                iter.next().releaseBlocks();
            }
        }
        assertEquals("list-expansion LIMIT must match un-limited batch count", noLimitBatches, batches);
    }

    /**
     * Expansion with a STRICT declared-type list child must not fail on malformed elements past
     * {@code rowLimit} (statically capped input batch).
     */
    public void testLimitWithDeclaredIntListChildDoesNotCastPastLimit() throws IOException {
        int rowLimit = 5;
        List<List<Elem>> rows = IntStream.range(0, 20).mapToObj(i -> List.of(new Elem((long) i, i < rowLimit ? "7" : "bad_elem"))).toList();
        byte[] file = write("standard", rows, 20, 100, i -> "c");
        FormatReader reader = reader(X, DatasetField.value("s", DataType.INTEGER, true)).withDeclaredTypeColumns(Set.of("items.s"));
        FormatReadContext ctx = contextBuilder(List.of("items.x", "items.s"), 100).errorPolicy(ErrorPolicy.STRICT)
            .rowLimit(rowLimit)
            .build();
        assertEquals(List.of("0,7", "1,7", "2,7", "3,7", "4,7"), read(reader, storage(file), ctx));
    }

    /**
     * Under {@code skip_row}, list element losses on source rows past the {@code rowLimit}-th
     * expanded output row must not be charged to {@code max_errors}.
     */
    public void testSkipRowExpansionDoesNotChargeElementLossPastLimit() throws IOException {
        int rowLimit = 5;
        List<List<Elem>> rows = List.of(
            List.of(new Elem(0L, "1"), new Elem(1L, "2"), new Elem(2L, "3"), new Elem(3L, "4"), new Elem(4L, "5")),
            List.of(new Elem(5L, "bad_elem"))
        );
        byte[] file = write("standard", rows, 20, 100, i -> "c");
        FormatReader reader = reader(X, DatasetField.value("s", DataType.INTEGER, true)).withDeclaredTypeColumns(Set.of("items.s"));
        ErrorPolicy policy = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0L, 0.0, false);
        FormatReadContext ctx = contextBuilder(List.of("items.x", "items.s"), 100).errorPolicy(policy)
            .sharedErrorBudget(SharedErrorBudget.forPolicy(policy, "skip_row_expand_limit.parquet"))
            .rowLimit(rowLimit)
            .build();
        assertEquals(List.of("0,1", "1,2", "2,3", "3,4", "4,5"), read(reader, storage(file), ctx));
    }

    /**
     * A pushed filter runs on file rows: batches without a survivor skip their elements, others filter them, a row group the
     * statistics exclude is never read, and one they prove matches keeps every row.
     */
    public void testLateMaterializedFilterKeepsElementsWithTheirRows() throws IOException {
        List<List<Elem>> rows = randomRows(400, true);
        byte[] file = write("standard", rows, 3, 100, i -> "c" + i);
        Expression filter = new Or(Source.EMPTY, idIn(13, 37), new Or(Source.EMPTY, idIn(150, 151), idIn(300, 400)));
        FormatReader reader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
        ParquetReaderCounters counters = new ParquetReaderCounters();
        List<String> columns = List.of("id", "items.x", "items.s", "code");
        List<String> expected = expected(rows, columns, i -> (i >= 13 && i < 37) || i == 150 || i >= 300);
        assertEquals(expected, read(reader, storage(file), contextBuilder(columns, 8).readCounters(counters).build()));
        assertThat("a row group is pruned", counters.snapshot().rowGroupsKept(), lessThan(counters.snapshot().rowGroupsTotal()));
        assertEquals("rows are counted after expanding", expected.size(), counters.snapshot().rowsEmitted());
    }

    /** Filters that decide in stages leave no positions when no row is kept, which is not the same as keeping all. */
    public void testStagedFilterThatDropsEveryRowOfABatch() throws IOException {
        List<List<Elem>> rows = randomRows(60, true);
        byte[] file = write("standard", rows, 20_000, 60, i -> Integer.toString(i % 2 == 0 ? 1000 : i));
        Expression code = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "code", DataType.LONG),
            new Literal(Source.EMPTY, 20L, DataType.LONG),
            null
        );
        FormatReader reader = reader(X, S).withDeclaredTypeColumns(Set.of("code"))
            .withPushedFilter(new ParquetPushedExpressions(List.of(idIn(1, 59), code)));
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("code", DataType.LONG, true)
        );
        List<String> columns = List.of("id", "items.x", "code");
        RangeReadContext ctx = new RangeReadContext(columns, 7, 0, file.length, schema, ErrorPolicy.STRICT, warnings::add);
        List<String> actual = drain(((ParquetFormatReader) reader).readRange(storage(file), ctx));
        List<String> expected = expected(rows, List.of("id", "items.x"), i -> i % 2 == 1 && i < 20);
        assertEquals(expected, actual.stream().map(r -> r.substring(0, r.lastIndexOf(','))).toList());
    }

    /** A dropped row's elements are dropped from the next batch and the next page too. */
    public void testFilterDropsARowSpreadOverManyBatches() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            List<Elem> row = new ArrayList<>();
            for (int e = 0; e < 50; e++) {
                row.add(new Elem(i * 100L + e, "s" + i + "_" + e));
            }
            rows.add(row);
        }
        byte[] file = write("standard", rows, 20_000, 20, i -> "c" + i);
        Expression filter = new Or(Source.EMPTY, equalsId(2), new Or(Source.EMPTY, equalsId(4), equalsId(8)));
        FormatReader reader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
        List<String> columns = List.of("id", "code", "items.x", "items.s");
        List<String> expected = expected(rows, columns, i -> i == 2 || i == 4 || i == 8);
        assertEquals(expected, read(reader, storage(file), context(columns, between(3, 120))));
    }

    /** A column outside the list that is itself multivalued, and one inside the struct that holds the list. */
    public void testOtherColumnsKeepTheirShape() throws IOException {
        String schema = "message m { optional group tags (LIST) { repeated group list { optional binary element (STRING); } } "
            + "optional group outer { optional int32 n; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; } } } } }";
        byte[] file = writeSchema(schema, 90, 4, 40, (g, i) -> {
            Group tags = g.addGroup("tags");
            tags.addGroup("list").add("element", "a" + i);
            tags.addGroup("list").add("element", "b" + i);
            Group outer = g.addGroup("outer");
            outer.add("n", i);
            Group items = outer.addGroup("items");
            for (int e = 0; e < i % 4; e++) {
                items.addGroup("list").addGroup("element").add("x", i * 10L + e);
            }
        });
        FormatReader reader = new ParquetFormatReader(blockFactory).withExpansion(List.of(elements("outer.items", List.of(X))));
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 90; i++) {
            for (int e = 0; e < Math.max(1, i % 4); e++) {
                expected.add((i % 4 == 0 ? "null" : i * 10L + e) + ",[a" + i + " b" + i + "]," + i);
            }
        }
        assertEquals(expected, read(reader, storage(file), context(List.of("outer.items.x", "tags", "outer.n"), between(2, 30))));
    }

    /**
     * A condition on a string beside the list, on a value inside every row group's range and in one group's dictionary.
     * Whatever drops the other groups drops them whole.
     */
    public void testFilterOnADictionaryColumnBesideTheList() throws IOException {
        List<List<Elem>> rows = randomRows(400, true);
        IntPredicate keep = i -> i / 100 == 2 && i % 7 == 0;
        byte[] file = write("standard", rows, 3, 100, i -> keep.test(i) ? "a5" : i % 2 == 0 ? "a0" : "a9");
        Expression filter = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "code", DataType.KEYWORD),
            new Literal(Source.EMPTY, new BytesRef("a5"), DataType.KEYWORD),
            null
        );
        List<String> expected = expected(rows, List.of("id", "items.x", "items.s"), keep).stream().map(r -> r + ",a5").toList();
        List<String> columns = List.of("id", "items.x", "items.s", "code");
        FormatReader reader = reader(X, S).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
        assertEquals(expected, read(reader, storage(file), context(columns, 8)));
        assertEquals(expected, read(reader, asyncStorage(file, new AtomicLong()), context(columns, 8)));
    }

    /** A row group whose statistics rule a condition out is not read, and rows are counted after expanding. */
    public void testSkipsRowGroups() throws IOException {
        List<List<Elem>> rows = randomRows(300, true);
        byte[] file = write("standard", rows, 3, 100, i -> "c" + i);
        List<String> columns = List.of("id", "items.x", "items.s", "code");
        ParquetReaderCounters counters = new ParquetReaderCounters();
        FormatReader reader = reader(X, S).withPruningConditions(List.of(equalsId(130)));
        List<String> expected = expected(rows, columns, i -> i >= 100 && i < 200);
        assertEquals(expected, read(reader, storage(file), contextBuilder(columns, 8).readCounters(counters).build()));
        assertEquals(1, counters.snapshot().rowGroupsKept());
        assertEquals(expected.size(), counters.snapshot().rowsEmitted());
    }

    /**
     * Pages are skipped by file row and a child's positions are elements, so an expanding read skips whole row groups only,
     * whether the pages come from a Parquet filter or from a sort's threshold.
     */
    public void testSkipsRowGroupsButNotPages() throws IOException {
        List<List<Elem>> rows = randomRows(600, true);
        byte[] file = write("standard", rows, 20_000, 200, i -> "c" + i);
        List<String> columns = List.of("id", "items.x", "items.s");
        FilterCompat.Filter filter = FilterCompat.get(FilterApi.eq(FilterApi.intColumn("id"), 330));
        List<String> secondGroup = expected(rows, columns, i -> i >= 200 && i < 400);
        assertEquals(secondGroup, read(reader(X, S).withPushedFilter(filter), storage(file), context(columns, 7)));
        StorageObject async = asyncStorage(file, new AtomicLong());
        assertEquals(secondGroup, read(reader(X, S).withPushedFilter(filter), async, context(columns, 7)));

        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
        channel.offer(250L);
        try (DynamicThreshold threshold = new DynamicThreshold("id", ElementType.INT, true, false, channel)) {
            List<String> firstTwo = expected(rows, columns, i -> i < 400);
            FormatReader reader = reader(X, S).withDynamicThreshold(threshold);
            assertEquals(firstTwo, read(reader, storage(file), context(columns, 7)));
            assertEquals(firstTwo, read(reader, async, context(columns, 7)));
        }
    }

    /** Page statistics that rule out a whole row group save its reads, also when a child has no page index. */
    public void testSkipsARowGroupWithoutThePageIndexOfAChild() throws IOException {
        dictionary = false;
        codec = CompressionCodecName.UNCOMPRESSED;
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 4000; i++) {
            rows.add(IntStream.range(0, 10).mapToObj(e -> new Elem((long) e, randomAlphaOfLength(8))).toList());
        }
        // The value is between the ids of the first pages and of the others, in each row group.
        byte[] written = write("standard", rows, 50, 1000, i -> "c", i -> i % 1000 < 500 ? i % 1000 : i % 1000 + 5000);
        byte[] file = spliceLeaf(written, written, "x", false);
        FilterCompat.Filter filter = FilterCompat.get(FilterApi.eq(FilterApi.intColumn("id"), 3000));
        AtomicLong bytes = new AtomicLong();
        FormatReader reader = reader(X, S).withPushedFilter(filter);
        assertEquals(List.of(), read(reader, asyncStorage(file, bytes), context(List.of("id", "items.x", "items.s"), 100)));
        assertThat(bytes.get(), lessThan(file.length / 8L));
    }

    /** {@code skip_row} drops a row whose other column fails its declared type, with its elements, even a whole batch. */
    public void testSkippedRowsDropTheirElements() throws IOException {
        List<List<Elem>> rows = randomRows(120, true);
        byte[] file = write("standard", rows, 3, 50, i -> i % 5 == 2 || (i >= 60 && i < 70) ? "bad" : Integer.toString(i));
        List<String> actual = readWithDeclaredCode(file, between(1, 60), ErrorPolicy.LENIENT);
        assertEquals(expected(rows, List.of("id", "items.x"), i -> i % 5 != 2 && (i < 60 || i >= 70)), actual);
    }

    /** Errors and rows are both rows of the file, as without an expansion: one bad row of ten is 1 in 10, whatever it holds. */
    public void testErrorBudgetCountsRowsOfTheFile() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            rows.add(IntStream.range(0, 10).mapToObj(e -> new Elem((long) e, "s")).toList());
        }
        byte[] file = write("standard", rows, 20_000, 50, i -> i == 9 ? "bad" : "1");
        // With 3, the bad row goes over four batches.
        for (int batchSize : new int[] { 3, 1000 }) {
            assertErrorBudgetCountsRowsOfTheFile(file, batchSize);
        }
    }

    private void assertErrorBudgetCountsRowsOfTheFile(byte[] file, int batchSize) throws IOException {
        for (ErrorPolicy enough : List.of(new ErrorPolicy(1, false), new ErrorPolicy(Long.MAX_VALUE, 0.1, false))) {
            assertEquals(90, readWithDeclaredCode(file, batchSize, enough).size());
        }
        for (ErrorPolicy tooFew : List.of(new ErrorPolicy(0, false), new ErrorPolicy(Long.MAX_VALUE, 0.09, false))) {
            Exception e = expectThrows(Exception.class, () -> readWithDeclaredCode(file, batchSize, tooFew));
            assertThat(ExceptionsHelper.stackTrace(e), containsString("dropped rows in ["));
        }
    }

    /**
     * One batch that drops rows for a filter and rows for a value that cannot be converted, and elements for theirs. A row
     * counts as an error where it does in a read without the expansion, and once, and so does a row that loses an element. That read
     * converts {@code code} for every row of a batch, so a row whose {@code code} cannot be converted is an error there
     * whether or not the filter rejects it, and whether or not the filter reads {@code code}.
     */
    public void testErrorsOfABatchThatAlsoFilters() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            int row = i;
            // One element of a kept row has a value that cannot be converted.
            rows.add(IntStream.range(0, 10).mapToObj(e -> new Elem(row == 2 && e == 3 ? -1L : (long) e, "s")).toList());
        }
        byte[] file = write("standard", rows, 20_000, 50, i -> i == 1 || i == 4 || i == 7 ? "bad" : "1");
        Expression code = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "code", DataType.LONG),
            new Literal(Source.EMPTY, 100L, DataType.LONG),
            null
        );
        // Rows 0, 2, 3 and 5 are kept. Rows 1, 4 and 7 have a code that cannot be converted; the filter on id rejects row 7.
        List<Expression> onId = List.of(idIn(0, 6));
        List<Expression> onIdAndCode = List.of(idIn(0, 6), code);
        assertErrorsExactly(
            3,
            4,
            policy -> readWithDeclaredCode(new ParquetFormatReader(blockFactory), List.of("id", "code"), file, 1000, onId, policy)
        );
        assertErrorsExactly(
            3,
            4,
            policy -> readWithDeclaredCode(new ParquetFormatReader(blockFactory), List.of("id", "code"), file, 1000, onIdAndCode, policy)
        );
        FormatReader expanding = reader(DatasetField.value("x", DataType.UNSIGNED_LONG, true), S);
        List<String> columns = List.of("id", "items.x", "code");
        // With 3, a row goes over four batches, and is one error all the same: the three rows and the one that loses an element.
        for (int batchSize : new int[] { 3, 1000 }) {
            assertErrorsExactly(4, 39, policy -> readWithDeclaredCode(expanding, columns, file, batchSize, onId, policy));
            assertErrorsExactly(4, 39, policy -> readWithDeclaredCode(expanding, columns, file, batchSize, onIdAndCode, policy));
        }
    }

    /** A dropped row is one error whatever its list holds: nothing, no element, or a null element and another. */
    public void testErrorsOfDroppedRowsWithoutElements() throws IOException {
        Elem elem = new Elem(1L, "s");
        List<List<Elem>> rows = Arrays.asList(
            List.of(elem, elem),
            null,
            List.of(),
            Arrays.asList(null, elem),
            List.of(elem, elem, elem),
            List.of(elem)
        );
        byte[] file = write("standard", rows, 20_000, 50, i -> i >= 1 && i <= 3 ? "bad" : "1");
        List<String> columns = List.of("id", "items.x", "code");
        // With 1, the row of two entries goes over two batches.
        for (int batchSize : new int[] { 1, 1000 }) {
            assertErrorsExactly(3, 6, policy -> readWithDeclaredCode(reader(X, S), columns, file, batchSize, List.of(idIn(0, 6)), policy));
        }
    }

    /** A value outside the list that cannot be converted is handled as in a read that expands nothing, in the other two modes. */
    public void testBadValueInAnotherColumnIsHandledAsWithoutAnExpansion() throws IOException {
        List<List<Elem>> rows = Collections.nCopies(10, Collections.nCopies(10, new Elem(1L, "s")));
        byte[] file = write("standard", rows, 20_000, 50, i -> i == 1 || i == 4 || i == 7 ? "bad" : "1");
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("code", DataType.LONG, true)
        );
        CheckedBiFunction<FormatReader, List<String>, List<String>, IOException> nulling = (reader, columns) -> drain(
            ((ParquetFormatReader) reader.withDeclaredTypeColumns(Set.of("code"))).readRange(
                storage(file),
                new RangeReadContext(columns, between(3, 40), 0, file.length, schema, ErrorPolicy.PERMISSIVE, warnings::add)
            )
        );
        List<String> plain = nulling.apply(new ParquetFormatReader(blockFactory), List.of("id", "code"));
        assertEquals(IntStream.range(0, 10).mapToObj(i -> i + "," + (i == 1 || i == 4 || i == 7 ? "null" : "1")).toList(), plain);
        // Every element is there, and the cell is null on each row of its file row.
        List<String> repeated = plain.stream().flatMap(row -> Collections.nCopies(10, row).stream()).toList();
        assertEquals(repeated, nulling.apply(reader(X), List.of("id", "code")));
        for (FormatReader reader : List.of(new ParquetFormatReader(blockFactory), reader(X))) {
            Exception e = expectThrows(
                Exception.class,
                () -> drain(
                    ((ParquetFormatReader) reader.withDeclaredTypeColumns(Set.of("code"))).readRange(
                        storage(file),
                        new RangeReadContext(List.of("id", "code"), 16, 0, file.length, schema, ErrorPolicy.STRICT, warnings::add)
                    )
                )
            );
            assertThat(ExceptionsHelper.stackTrace(e), containsString("[code]"));
        }
    }

    /** The read gives {@code rows} rows when {@code errors} errors are allowed, and fails when one fewer is. */
    private void assertErrorsExactly(int errors, int rows, CheckedFunction<ErrorPolicy, List<String>, IOException> read)
        throws IOException {
        assertEquals(rows, read.apply(new ErrorPolicy(errors, false)).size());
        Exception e = expectThrows(Exception.class, () -> read.apply(new ErrorPolicy(errors - 1, false)));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("dropped rows in ["));
    }

    /** Reads {@code id}, {@code code} declared as a long, and the children {@code reader} expands, under {@code filters}. */
    private List<String> readWithDeclaredCode(
        FormatReader reader,
        List<String> columns,
        byte[] file,
        int batchSize,
        List<Expression> filters,
        ErrorPolicy policy
    ) throws IOException {
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("code", DataType.LONG, true)
        );
        ParquetFormatReader filtered = (ParquetFormatReader) reader.withDeclaredTypeColumns(Set.of("code"))
            .withPushedFilter(new ParquetPushedExpressions(filters));
        RangeReadContext ctx = new RangeReadContext(columns, batchSize, 0, file.length, schema, policy, warnings::add);
        return drain(filtered.readRange(storage(file), ctx));
    }

    /** The same when the whole file is dropped, because its {@code id} cannot be read as declared: its ten rows. */
    public void testErrorBudgetOfADroppedFileCountsItsRows() throws IOException {
        List<List<Elem>> rows = Collections.nCopies(10, Collections.nCopies(10, new Elem(1L, "s")));
        byte[] file = write("standard", rows, 20_000, 4, i -> "c");
        ParquetFormatReader reader = (ParquetFormatReader) reader(X).withDeclaredTypeColumns(Set.of("id"));
        List<DatasetField> query = List.of(DatasetField.value("id", DataType.IP, true), DatasetField.value("items.x", DataType.LONG, true));
        for (List<String> columns : List.of(List.of("id", "items.x"), List.of("id"))) {
            for (int maxErrors : new int[] { 9, 10 }) {
                ErrorPolicy policy = new ErrorPolicy(maxErrors, false);
                RangeReadContext ctx = new RangeReadContext(columns, 7, 0, file.length, query, policy, warnings::add);
                if (maxErrors == 10) {
                    assertEquals(List.of(), drain(reader.readRange(storage(file), ctx)));
                } else {
                    Exception e = expectThrows(Exception.class, () -> drain(reader.readRange(storage(file), ctx)));
                    assertThat(ExceptionsHelper.stackTrace(e), containsString("[10]"));
                }
            }
        }
    }

    /** Where the element holds only lists, which no column counts the elements of, the file is still its ten rows. */
    public void testDroppedFileWhoseElementsHoldOnlyListsCountsItsRows() throws IOException {
        String schema = "message m { optional int32 id; optional group items (LIST) { repeated group list { optional group element { "
            + "optional group tags (LIST) { repeated group list { optional binary element (STRING); } } } } } }";
        byte[] file = writeSchema(schema, 10, 10, (g, i) -> {
            g.add("id", i);
            Group items = g.addGroup("items");
            for (int e = 0; e < 10; e++) {
                Group tags = items.addGroup("list").addGroup("element").addGroup("tags");
                tags.addGroup("list").add("element", "a");
                tags.addGroup("list").add("element", "b");
            }
        });
        ParquetFormatReader reader = (ParquetFormatReader) reader().withDeclaredTypeColumns(Set.of("id"));
        List<DatasetField> query = List.of(DatasetField.value("id", DataType.IP, true));
        RangeReadContext ctx = new RangeReadContext(List.of("id"), 7, 0, file.length, query, new ErrorPolicy(9, false), warnings::add);
        Exception e = expectThrows(Exception.class, () -> drain(reader.readRange(storage(file), ctx)));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("[10] dropped rows"));
        RangeReadContext enough = new RangeReadContext(List.of("id"), 7, 0, file.length, query, new ErrorPolicy(10, false), warnings::add);
        assertEquals(List.of(), drain(reader.readRange(storage(file), enough)));
    }

    /** A row group that a condition rules out is never read, so its rows are no errors. */
    public void testErrorBudgetOfADroppedFileSkipsPrunedRowGroups() throws IOException {
        String schema = "message m { optional int32 id; optional int32 flag; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; } } } }";
        byte[] file = writeSchema(schema, 10, 4, (g, i) -> {
            g.add("id", i);
            g.add("flag", 1);
            Group items = g.addGroup("items");
            for (long e = 0; e < 10; e++) {
                items.addGroup("list").addGroup("element").add("x", e);
            }
        });
        ParquetFormatReader reader = (ParquetFormatReader) reader(X).withDeclaredTypeColumns(Set.of("flag"))
            .withPruningConditions(List.of(equalsId(2)));
        List<DatasetField> query = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("flag", DataType.IP, true),
            DatasetField.value("items.x", DataType.LONG, true)
        );
        for (int maxErrors : new int[] { 3, 4 }) {
            ErrorPolicy policy = new ErrorPolicy(maxErrors, false);
            RangeReadContext ctx = new RangeReadContext(List.of("id", "flag", "items.x"), 7, 0, file.length, query, policy, warnings::add);
            if (maxErrors == 4) {
                assertEquals(List.of(), drain(reader.readRange(storage(file), ctx)));
            } else {
                Exception e = expectThrows(Exception.class, () -> drain(reader.readRange(storage(file), ctx)));
                assertThat(ExceptionsHelper.stackTrace(e), containsString("[4] dropped rows"));
            }
        }
    }

    /** Reads {@code id} and {@code items.x} beside a string {@code code} declared as a long. */
    private List<String> readWithDeclaredCode(byte[] file, int batchSize, ErrorPolicy policy) throws IOException {
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("code", DataType.LONG, true)
        );
        ParquetFormatReader reader = (ParquetFormatReader) reader(X, S).withDeclaredTypeColumns(Set.of("code"));
        List<String> columns = List.of("id", "items.x", "code");
        RangeReadContext ctx = new RangeReadContext(columns, batchSize, 0, file.length, schema, policy, warnings::add);
        return drain(reader.readRange(storage(file), ctx)).stream().map(r -> r.substring(0, r.lastIndexOf(','))).toList();
    }

    /** A limit counts output rows, stops inside a row, and reads only the pages it needs, whichever child has more of them. */
    public void testLimitReadsOnlyTheFirstPages() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 3000; i++) {
            List<Elem> row = new ArrayList<>();
            for (int e = 0; e < 10; e++) {
                row.add(new Elem(i * 10L + e, "s" + i + "_" + e));
            }
            rows.add(row);
        }
        dictionary = false;
        codec = CompressionCodecName.UNCOMPRESSED;
        byte[] file = write("standard", rows, 20_000, 3000, i -> "c" + i);
        for (List<String> columns : List.of(List.of("id", "items.x"), List.of("id", "items.x", "items.s"), List.of("items.s"))) {
            AtomicLong all = new AtomicLong();
            List<String> expected = read(reader(X, S), asyncStorage(file, all), context(columns, 100));
            assertEquals(30_000, expected.size());
            for (int limit : new int[] { 1, 95, 1234 }) {
                AtomicLong some = new AtomicLong();
                FormatReadContext ctx = contextBuilder(columns, 100).rowLimit(limit).build();
                assertEquals(expected.subList(0, limit), read(reader(X, S), asyncStorage(file, some), ctx));
                if (limit < 100) {
                    assertThat(columns + " limit " + limit, some.get(), lessThan(all.get() / 4));
                }
                assertEquals(expected.subList(0, limit), read(reader(X, S), storage(file), ctx));
            }
        }
    }

    /** Rows of only null elements, split over batches or ending at a page end: a row for each element, with its other columns. */
    public void testRowOfNullElementsOverSeveralBatches() throws IOException {
        List<List<Elem>> rows = List.of(
            Arrays.asList(null, null),
            List.of(new Elem(1L, "a")),
            Arrays.asList((Elem) null),
            Arrays.asList(new Elem(2L, "b"), null, null)
        );
        List<String> columns = List.of("id", "items.x");
        assertEquals(List.of("0,null", "0,null", "1,1", "2,null", "3,2", "3,null", "3,null"), expected(rows, columns, i -> true));
        for (int pageRows : new int[] { 1, 20_000 }) {
            byte[] file = write("standard", rows, pageRows, 4, i -> "c" + i);
            for (int batchSize : new int[] { 1, 2 }) {
                warnings.clear();
                assertEquals(expected(rows, columns, i -> true), read(reader(X), storage(file), context(columns, batchSize)));
                assertEquals(List.of(), warnings);
            }
        }
    }

    /** A limit that ends inside a row of null elements: each of them is a row. */
    public void testLimitEndsOnARowOfNullElements() throws IOException {
        List<List<Elem>> rows = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            rows.add(Arrays.asList(null, null));
        }
        byte[] file = write("standard", rows, 5, 500, i -> "c" + i);
        for (int limit = 1; limit < 30; limit++) {
            FormatReadContext ctx = contextBuilder(List.of("id", "items.x"), between(1, 12)).rowLimit(limit).build();
            assertEquals(expected(rows, List.of("id", "items.x"), i -> true).subList(0, limit), read(reader(X, S), storage(file), ctx));
        }
    }

    /** A failed read of a row group is tried again, and the rows come out the same. */
    public void testReadOfARowGroupIsTriedAgain() throws IOException {
        List<List<Elem>> rows = randomRows(90, true);
        // Large, as a small file is read whole at the start.
        byte[] file = write("standard", rows, 20_000, 30, i -> randomAlphaOfLength(60_000));
        for (List<String> columns : List.of(List.of("id"), List.of("id", "items.x"))) {
            ParquetFormatReader reader = columns.contains("items.x") ? reader(X) : reader();
            Set<Long> failed = new HashSet<>();
            StorageObject storage = asyncStorage(file, new AtomicLong(), position -> {
                if (failed.add(position)) {
                    throw new IOException("first read at [" + position + "]");
                }
            });
            assertEquals(expected(rows, columns, i -> true), read(reader, storage, context(columns, 7)));
            assertThat(failed.size(), greaterThan(1));
        }
    }

    /** {@code COUNT(*)} over the expansion projects nothing, and must not be answered with the footer's row count. */
    public void testExpandWithNoColumnsCountsElements() throws IOException {
        List<List<Elem>> rows = randomRows(200, true);
        byte[] file = write("standard", rows, 3, 70, i -> "c" + i);
        // Empty strings: the pages hold no column either.
        List<String> expected = Collections.nCopies(expected(rows, List.of(), i -> true).size(), "");
        assertEquals(expected, read(reader(), storage(file), context(List.of(), 9)));
        assertSame(AggregatePushdownSupport.UNSUPPORTED, reader().aggregatePushdownSupport());
        AggregatePushdownSupport whole = new ParquetFormatReader(blockFactory).aggregatePushdownSupport();
        assertNotSame(AggregatePushdownSupport.UNSUPPORTED, whole);
        assertEquals(expected, read(reader(X, S), storage(file), context(List.of(), 9)));
    }

    /** Each output row carries its file row's position, also in a split that starts later in the file, and with a limit. */
    public void testRowPositionRepeats() throws IOException {
        List<List<Elem>> rows = randomRows(300, true);
        byte[] file = write("standard", rows, 4, 100, i -> "c" + i);
        long secondGroup;
        try (ParquetFileReader fileReader = openFile(file)) {
            secondGroup = fileReader.getRowGroups().get(1).getStartingPos();
        }
        List<String> columns = List.of(ColumnExtractor.ROW_POSITION_COLUMN, "items.x", "id");
        List<DatasetField> schema = List.of(DatasetField.value("id", DataType.INTEGER, true));
        // The position of a row is its id.
        List<String> all = expected(rows, List.of("id", "items.x", "id"), i -> i >= 100);
        for (int limit : new int[] { FormatReader.NO_LIMIT, 1, 120 }) {
            RangeReadContext ctx = new RangeReadContext(
                columns,
                between(3, 40),
                secondGroup,
                file.length,
                schema,
                ErrorPolicy.STRICT,
                warnings::add,
                limit
            );
            CloseableIterator<Page> it = reader(X, S).readRange(storage(file), ctx);
            ((ColumnExtractorProducer) it).setExtractorId(0);
            assertEquals(limit == FormatReader.NO_LIMIT ? all : all.subList(0, limit), drain(it));
        }
    }

    /** Children that disagree on a row's length fail the read in every error mode, naming the row in the file, also in a split. */
    public void testMalformedListNamesTheFileRow() throws IOException {
        List<List<Elem>> rows = randomRows(120, false);
        List<List<Elem>> other = new ArrayList<>(rows);
        rows.set(77, List.of(new Elem(1L, "a"), new Elem(2L, "b")));
        rows.set(78, List.of(new Elem(1L, "a"), new Elem(2L, "b"), new Elem(3L, "c")));
        other.set(77, rows.get(78));
        other.set(78, rows.get(77));
        byte[] file = spliceLeaf(write("standard", rows, 4, 40, i -> "c"), write("standard", other, 4, 40, i -> "c"), "s");
        long secondGroup;
        try (ParquetFileReader fileReader = openFile(file)) {
            secondGroup = fileReader.getRowGroups().get(1).getStartingPos();
        }
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            for (long start : new long[] { 0, secondGroup }) {
                RangeReadContext ctx = new RangeReadContext(
                    List.of("id", "items.x", "items.s"),
                    16,
                    start,
                    file.length,
                    List.of(DatasetField.value("id", DataType.INTEGER, true)),
                    policy,
                    warnings::add
                );
                Exception e = expectThrows(Exception.class, () -> drain(reader(X, S).readRange(storage(file), ctx)));
                assertThat(ExceptionsHelper.stackTrace(e), containsString("have different numbers of elements in row [78]"));
                assertThat(
                    e.getMessage(),
                    containsString("Failed to expand [items] at row group [" + (start == 0 ? 2 : 1) + "] in file [")
                );
                // The row is counted in the file; the row group among those this read covers, as for a list column.
                assertThat(ExceptionsHelper.stackTrace(e), containsString("row group [" + (start == 0 ? 2 : 1) + "]: "));
            }
        }
    }

    /**
     * A damaged list fails the same way wherever the read finds it: when the row group is opened, when a batch is cut, when
     * its children are read, and when a row goes on in the next batch.
     */
    public void testMalformedListFailsTheSameFromEveryCall() throws IOException {
        String counts = "[items.s] has [2] entries in the row group after row [0] where [items.x] has [3]";
        assertMalformedFrom("startRowGroup", counts, "s", 2, 2, 1, 1, 1);
        assertMalformedFrom("nextBatch", "[items.x] has more than the [2] rows of the row group after row [0]", "x", 2, 2, 1, 1, 1, 1);
        String lengths = "[items.s] and [items.x] have different numbers of elements in row [1]";
        assertMalformedFrom("emit", lengths, "s", 3, 2, 3, 1, 3, 2, 1);
        assertMalformedFrom("restOfLastRow", lengths, "s", 2, 40, 20, 20, 40);
    }

    /**
     * @param site    the method of the read that finds the damage
     * @param lengths the lengths of the lists of the file's {@code baseRows} rows, then of the rows the {@code leaf} is from
     */
    private void assertMalformedFrom(String site, String what, String leaf, int baseRows, int... lengths) throws IOException {
        Elem elem = new Elem(1L, "a");
        List<List<Elem>> base = new ArrayList<>();
        List<List<Elem>> donor = new ArrayList<>();
        for (int i = 0; i < lengths.length; i++) {
            (i < baseRows ? base : donor).add(Collections.nCopies(lengths[i], elem));
        }
        byte[] file = spliceLeaf(write("standard", base, 20_000, 100, i -> "c"), write("standard", donor, 20_000, 100, i -> "c"), leaf);
        StorageObject storage = storage(file);
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
            FormatReadContext ctx = contextBuilder(List.of("id", "items.x", "items.s"), 16).errorPolicy(policy).build();
            Exception e = expectThrows(Exception.class, () -> read(reader(X, S), storage, ctx));
            String where = "in file [" + storage.path().objectName() + "]";
            assertEquals(
                site,
                "Failed to expand [items] at row group [1] "
                    + where
                    + ": Malformed Parquet LIST column [items] "
                    + where
                    + " row group [1]: "
                    + what,
                e.getMessage()
            );
            assertEquals(site, ListExpansionException.class, e.getClass());
            assertThat(site, Arrays.stream(e.getCause().getStackTrace()).map(StackTraceElement::getMethodName).toList(), hasItem(site));
        }
    }

    /** A child with a null element where another has an element fails the read in every error mode. */
    public void testChildrenDisagreeingOnAnElementFail() throws IOException {
        Elem elem = new Elem(1L, "a");
        byte[] elements = write("standard", List.of(List.of(elem, elem), List.of(elem)), 20_000, 10, i -> "c");
        byte[] nullElement = write("standard", List.of(Arrays.asList(elem, null), List.of(elem)), 20_000, 10, i -> "c");
        byte[] file = spliceLeaf(elements, nullElement, "s");
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            FormatReadContext ctx = contextBuilder(List.of("id", "items.x", "items.s"), 16).errorPolicy(policy).build();
            Exception e = expectThrows(Exception.class, () -> read(reader(X, S), storage(file), ctx));
            assertThat(ExceptionsHelper.stackTrace(e), containsString("[items.s] has no element in row [1] where [items.x] has one"));
        }
    }

    /** Two children in one struct of the element, one saying the struct is null where the other has it: every error mode fails. */
    public void testChildrenDisagreeingOnAStructTheyShareFail() throws IOException {
        String schema = "message m { optional int32 id; optional group items (LIST) { repeated group list { optional group element { "
            + "optional group a { optional int64 x; optional int64 y; } } } } }";
        byte[] structs = writeSchema(schema, 4, 100, (g, i) -> {
            g.add("id", i);
            Group a = g.addGroup("items").addGroup("list").addGroup("element").addGroup("a");
            a.add("x", (long) i);
            a.add("y", (long) i);
        });
        byte[] nullStruct = writeSchema(schema, 4, 100, (g, i) -> {
            g.add("id", i);
            Group element = g.addGroup("items").addGroup("list").addGroup("element");
            if (i != 2) {
                Group a = element.addGroup("a");
                a.add("x", (long) i);
                a.add("y", (long) i);
            }
        });
        byte[] file = spliceLeaf(structs, nullStruct, "y");
        DatasetField a = DatasetField.struct(
            "a",
            true,
            Map.of("x", DatasetField.value("x", DataType.LONG, true), "y", DatasetField.value("y", DataType.LONG, true))
        );
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            FormatReadContext ctx = contextBuilder(List.of("id", "items.a.x", "items.a.y"), 16).errorPolicy(policy).build();
            Exception e = expectThrows(ListExpansionException.class, () -> read(reader(a), storage(file), ctx));
            assertThat(e.getMessage(), containsString("[items.a.x] and [items.a.y] say different things of the struct ["));
            assertThat(e.getMessage(), containsString("they are both in, in row [3]"));
        }
        // Read alone, either child is a file of its own that nothing contradicts.
        assertEquals(4, read(reader(a), storage(file), context(List.of("items.a.y"), 16)).size());
    }

    /**
     * With a limit only the first pages of a row group are fetched, so the rows of the list are not counted against the row
     * group's. A list that has fewer rows than the limit reads still fails, when the read asks for a batch it does not have.
     */
    public void testListThatEndsBeforeTheRowsALimitReads() throws IOException {
        Elem elem = new Elem(1L, "a");
        dictionary = false;
        codec = CompressionCodecName.UNCOMPRESSED;
        byte[] base = write("standard", Collections.nCopies(3000, List.of(elem)), 20_000, 3000, i -> "c");
        byte[] donor = write("standard", Collections.nCopies(50, List.of(elem)), 20_000, 3000, i -> "c");
        byte[] file = spliceLeaf(base, donor, "x");
        FormatReadContext ctx = contextBuilder(List.of("id", "items.x"), 20).rowLimit(95).build();
        Exception e = expectThrows(ListExpansionException.class, () -> read(reader(X), asyncStorage(file, new AtomicLong()), ctx));
        assertThat(e.getMessage(), containsString("[items.x] has no entries left after row [50] of the row group, where ["));
        // The whole row group counts the rows instead.
        Exception all = expectThrows(Exception.class, () -> read(reader(X), storage(file), context(List.of("id", "items.x"), 20)));
        assertThat(all.getMessage(), containsString("[items.x] has [50] rows in the row group after row [0], which has [3000]"));
    }

    /** A list with other rows than the row group fails when the batch is cut, and says where. */
    public void testListWithMoreRowsThanTheRowGroupFails() throws IOException {
        Elem elem = new Elem(1L, "a");
        byte[] twoRows = write("standard", List.of(List.of(elem, elem), List.of(elem)), 20_000, 10, i -> "c");
        byte[] threeRows = write("standard", List.of(List.of(elem), List.of(elem), List.of(elem)), 20_000, 10, i -> "c");
        byte[] file = spliceLeaf(twoRows, threeRows, "x");
        Exception e = expectThrows(Exception.class, () -> read(reader(X), storage(file), context(List.of("items.x"), 16)));
        assertThat(e.getMessage(), containsString("Failed to expand [items] at row group [1] in file ["));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("[items.x] has more than the [2] rows"));
    }

    /** A breaker trip at each charge an expanding read makes surfaces as itself and leaves nothing charged, also while a row is split. */
    public void testBreakerTripReleasesEverything() throws IOException {
        byte[] file = write("standard", randomRows(60, true), 20_000, 30, i -> Integer.toString(i));
        assertBreakerTripsReleaseEverything(reader(X, S), file, 11, false);
        assertBreakerTripsReleaseEverything(reader(X, S), file, 2, false);
        ParquetPushedExpressions filter = new ParquetPushedExpressions(List.of(idIn(3, 55)));
        assertBreakerTripsReleaseEverything(reader(X, S).withPushedFilter(filter), file, 11, false);
    }

    /** As a breaker trip, but an Error, as when the heap is full. */
    public void testErrorReleasesEverything() throws IOException {
        byte[] file = write("standard", randomRows(60, true), 20_000, 30, i -> Integer.toString(i));
        assertBreakerTripsReleaseEverything(reader(X, S), file, 2, true);
        ParquetPushedExpressions filter = new ParquetPushedExpressions(List.of(idIn(3, 55)));
        assertBreakerTripsReleaseEverything(reader(X, S).withPushedFilter(filter), file, 11, true);
    }

    private void assertBreakerTripsReleaseEverything(ParquetFormatReader reader, byte[] file, int batchSize, boolean error)
        throws IOException {
        FormatReadContext ctx = context(List.of("id", "code", "items.x", "items.s"), batchSize);
        int tripped = 0;
        for (int charge = 0;; charge++) {
            TrippingBreaker tripping = new TrippingBreaker(charge, error);
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(tripping).build();
            boolean completed = false;
            try (CloseableIterator<Page> it = reader.withBlockFactory(factory).read(storage(file), ctx)) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
                completed = true;
            } catch (CircuitBreakingException | OutOfMemoryError e) {
                assertEquals("batch size " + batchSize + ", charge " + charge, error, e instanceof OutOfMemoryError);
                tripped++;
            }
            assertEquals("batch size " + batchSize + ", charge " + charge, 0, tripping.getUsed());
            if (completed && tripping.remaining >= 0) {
                break;
            }
        }
        assertThat(tripped, greaterThan(50));
    }

    /** Trips once, at the {@code n}th charge, or throws an Error there. */
    private static final class TrippingBreaker extends LimitedBreaker {
        private int remaining;
        private final boolean error;

        TrippingBreaker(int n, boolean error) {
            super("tripping", ByteSizeValue.ofMb(256));
            this.remaining = n;
            this.error = error;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes > 0 && remaining-- == 0) {
                if (error) {
                    throw new OutOfMemoryError("test");
                }
                throw new CircuitBreakingException("tripped", bytes, 0, Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    /** Every copy of the reader carries the request; the baseline copy carries it and refuses it. */
    public void testRequestSurvivesEveryCopy() throws IOException {
        List<List<Elem>> rows = randomRows(40, true);
        byte[] file = write("standard", rows, 3, 15, i -> "c" + i);
        List<String> columns = List.of("id", "items.x", "items.s");
        List<String> expected = expected(rows, columns, i -> true);
        ParquetFormatReader base = reader(X, S);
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
                Map.entry("heapBufferPool", base.withHeapBufferPool(PoolingHeapByteBufferAllocator.forHeap())),
                // What the file source sets on each file's reader after the expansion, one on top of the other.
                Map.entry(
                    "inTheFileSourcesOrder",
                    base.withPruningConditions(List.of(all))
                        .withDeclaredTypeColumns(Set.of("code"))
                        .withReadConfig("config")
                        .withBlockFactory(BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build())
                )
            );
            for (Map.Entry<String, FormatReader> copy : copies.entrySet()) {
                assertEquals(copy.getKey(), expected, read(copy.getValue(), storage(file), context(columns, 6)));
            }
        }
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> base.withBaselinePath().read(storage(file), context(columns, 6))
        );
        assertEquals("the baseline Parquet iterator cannot expand [items]", e.getMessage());
    }

    /** Two-phase I/O reads the other columns only for the rows a filter keeps, which an expansion cannot follow. */
    public void testTwoPhaseIsOffWhenExpanding() throws IOException {
        List<List<Elem>> rows = randomRows(2000, true);
        dictionary = false;
        codec = CompressionCodecName.UNCOMPRESSED;
        // No row holds 1500, but its row group's statistics cannot tell, so two-phase reads and drops the whole group.
        byte[] file = write("standard", rows, 20_000, 1000, i -> "x".repeat(256) + i, i -> i == 1500 ? 1501 : i);
        Expression filter = new Or(Source.EMPTY, equalsId(3), equalsId(1500));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        FormatReader flat = new ParquetFormatReader(blockFactory).withPushedFilter(pushed);
        try (CloseableIterator<Page> it = flat.read(asyncStorage(file, new AtomicLong()), context(List.of("id", "code"), 1000))) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
            assertThat(((OptimizedParquetColumnIterator) it).twoPhaseRowGroupsAllFiltered(), greaterThan(0L));
        }
        List<String> columns = List.of("id", "items.x", "items.s", "code");
        CloseableIterator<Page> it = reader(X, S).withPushedFilter(pushed)
            .read(asyncStorage(file, new AtomicLong()), context(columns, 1000));
        List<String> expected = expected(rows, List.of("id", "items.x", "items.s"), i -> i == 3);
        assertEquals(expected.stream().map(r -> r + "," + "x".repeat(256) + 3).toList(), drain(it));
        assertEquals(0L, ((OptimizedParquetColumnIterator) it).twoPhaseRowGroupsAllFiltered());
    }

    /** A list of values is refused when the expansion is asked for, by the request's own exception. */
    public void testListOfValuesIsRefusedAsTheRequestRefusesIt() {
        DatasetField list = DatasetField.list("items", true, DatasetField.value("element", DataType.LONG, true));
        IllegalArgumentException own = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(list));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ParquetFormatReader(blockFactory).withExpansion(List.of(list))
        );
        assertEquals("cannot expand [items]: only a list of structs can be expanded", e.getMessage());
        assertEquals(own.getMessage(), e.getMessage());
        assertEquals(IllegalArgumentException.class, e.getClass());
        assertNull(e.getCause());
        assertEquals(ExpansionRequest.class.getName(), e.getStackTrace()[0].getClassName());
    }

    /** A declared date format parses a string child as it does a string column, and a bad value follows the error mode. */
    public void testDeclaredDateFormatOfAChild() throws IOException {
        List<List<Elem>> rows = List.of(
            List.of(new Elem(1L, "2026-01-02"), new Elem(2L, "2026-01-03")),
            List.of(new Elem(3L, "not a date"), new Elem(4L, "2026-01-03")),
            List.of(new Elem(5L, "2026-01-02"))
        );
        byte[] file = write("standard", rows, 2, 10, i -> "c");
        FormatReader reader = reader(X, DatasetField.value("s", DataType.DATETIME, true)).withDeclaredTypeColumns(Set.of("items.s"))
            .withDeclaredDateFormats(Map.of("items.s", "yyyy-MM-dd"));
        long second = Instant.parse("2026-01-02T00:00:00Z").toEpochMilli();
        long third = Instant.parse("2026-01-03T00:00:00Z").toEpochMilli();
        List<String> columns = List.of("items.x", "items.s");
        for (int batchSize : new int[] { 1, 1000 }) {
            assertEquals(
                List.of("1," + second, "2," + third, "3,null", "4," + third, "5," + second),
                read(reader, storage(file), contextBuilder(columns, batchSize).errorPolicy(ErrorPolicy.PERMISSIVE).build())
            );
            assertEquals(
                List.of("1," + second, "2," + third, "4," + third, "5," + second),
                read(reader, storage(file), contextBuilder(columns, batchSize).errorPolicy(ErrorPolicy.LENIENT).build())
            );
            FormatReadContext strict = contextBuilder(columns, batchSize).errorPolicy(ErrorPolicy.STRICT).build();
            Exception e = expectThrows(Exception.class, () -> read(reader, storage(file), strict));
            assertThat(ExceptionsHelper.stackTrace(e), containsString("not a date"));
        }
        // The value of a child that is not read is not parsed.
        assertEquals(List.of("1", "2", "3", "4", "5"), read(reader, storage(file), context(List.of("items.x"), 4)));
    }

    /** A declared type lets a child be narrowed, which an inferred one is not. */
    public void testDeclaredTypeOfAChildNarrows() throws IOException {
        List<List<Elem>> rows = List.of(List.of(new Elem(1L, "a"), new Elem(1L << 40, "b")), List.of(new Elem(3L, "c")));
        byte[] file = write("standard", rows, 2, 10, i -> "c");
        DatasetField narrow = DatasetField.value("x", DataType.INTEGER, true);
        FormatReadContext permissive = contextBuilder(List.of("items.x"), 4).errorPolicy(ErrorPolicy.PERMISSIVE).build();
        assertEquals(List.of("null", "null", "null"), read(reader(narrow), storage(file), permissive));
        FormatReader declared = reader(narrow).withDeclaredTypeColumns(Set.of("items.x"));
        assertEquals(List.of("1", "null", "3"), read(declared, storage(file), permissive));
        FormatReadContext skipping = contextBuilder(List.of("items.x"), 4).errorPolicy(new ErrorPolicy(1, false)).build();
        assertEquals(List.of("1", "3"), read(declared, storage(file), skipping));
        // A whole number declared a date is milliseconds, read as they are, and null where nothing declares it.
        DatasetField date = DatasetField.value("x", DataType.DATETIME, true);
        assertEquals(List.of("null", "null", "null"), read(reader(date), storage(file), permissive));
        FormatReader declaredDate = reader(date).withDeclaredTypeColumns(Set.of("items.x"));
        assertEquals(List.of("1", Long.toString(1L << 40), "3"), read(declaredDate, storage(file), permissive));
    }

    /** A declared type that the file's type cannot be converted to at all follows the error mode, as for a column. */
    public void testDeclaredTypeOfAChildThatCannotBeConverted() throws IOException {
        List<List<Elem>> rows = Collections.nCopies(10, List.of(new Elem(1L, "a"), new Elem(2L, "b")));
        byte[] file = write("standard", rows, 2, 10, i -> "c");
        FormatReader reader = reader(DatasetField.value("x", DataType.BOOLEAN, true), S).withDeclaredTypeColumns(Set.of("items.x"));
        List<String> columns = List.of("items.x", "items.s");
        FormatReadContext strict = contextBuilder(columns, 4).errorPolicy(ErrorPolicy.STRICT).build();
        Exception e = expectThrows(Exception.class, () -> read(reader, storage(file), strict));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("[items.x]"));
        FormatReadContext permissive = contextBuilder(columns, 4).errorPolicy(ErrorPolicy.PERMISSIVE).build();
        // The child that cannot be converted reads null, and the other keeps its values.
        List<String> nulls = IntStream.range(0, 20).mapToObj(i -> i % 2 == 0 ? "null,a" : "null,b").toList();
        assertEquals(nulls, read(reader, storage(file), permissive));
        assertThat(warnings, hasItem(containsString("items.x")));
        // The file is dropped, and is its ten rows in the budget.
        assertEquals(List.of(), read(reader, storage(file), contextBuilder(columns, 4).errorPolicy(new ErrorPolicy(10, false)).build()));
        FormatReadContext tooFew = contextBuilder(columns, 4).errorPolicy(new ErrorPolicy(9, false)).build();
        Exception dropped = expectThrows(Exception.class, () -> read(reader, storage(file), tooFew));
        assertThat(ExceptionsHelper.stackTrace(dropped), containsString("[10] dropped rows"));
        // Not read, it decides nothing.
        assertEquals(20, read(reader, storage(file), contextBuilder(List.of("items.s"), 4).errorPolicy(ErrorPolicy.STRICT).build()).size());
    }

    public void testRefusals() throws IOException {
        byte[] file = write("standard", randomRows(10, true), 3, 10, i -> "c" + i);
        // A filter whose columns cannot be listed cannot be shown to leave the list alone.
        FilterCompat.Filter unbound = FilterCompat.get((UnboundRecordFilter) readers -> null);
        IllegalStateException notAPredicate = expectThrows(
            IllegalStateException.class,
            () -> reader(X).withPushedFilter(unbound).read(storage(file), context(List.of("id", "items.x"), 4))
        );
        assertEquals("a filter that is not a predicate cannot be pushed to a read that expands [items]", notAPredicate.getMessage());
        IllegalStateException asColumn = expectThrows(
            IllegalStateException.class,
            () -> reader(X).read(storage(file), context(List.of("id", "items"), 4))
        );
        assertEquals("[items] is expanded, so it cannot be read as a column", asColumn.getMessage());
        IllegalStateException allColumns = expectThrows(IllegalStateException.class, () -> reader(X).read(storage(file), context(null, 4)));
        assertEquals("[items] is expanded, so it cannot be read as a column", allColumns.getMessage());

        for (String name : List.of("items", "items.s")) {
            Expression onList = new Equals(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD),
                null
            );
            // The second does not ask for the child the filter is on.
            for (ParquetFormatReader expanding : List.of(reader(X, S), reader(X))) {
                FormatReader filtered = expanding.withPushedFilter(new ParquetPushedExpressions(List.of(onList)));
                IllegalStateException predicate = expectThrows(
                    IllegalStateException.class,
                    () -> filtered.read(storage(file), context(List.of("id", "items.x"), 4))
                );
                assertEquals("a filter on [" + name + "] cannot be pushed to a read that expands [items]", predicate.getMessage());
            }
        }

        // A filter in Parquet's own form names the child by its path in the file.
        FilterCompat.Filter raw = FilterCompat.get(FilterApi.eq(FilterApi.longColumn("items.list.element.x"), 3L));
        IllegalStateException onChild = expectThrows(
            IllegalStateException.class,
            () -> reader(X).withPushedFilter(raw).read(storage(file), context(List.of("id", "items.x"), 4))
        );
        assertEquals("a filter on [items.list.element.x] cannot be pushed to a read that expands [items]", onChild.getMessage());

        // Wherever the child stands in the filter, and by the name a query uses for it too.
        var child = FilterApi.longColumn("items.list.element.x");
        var id = FilterApi.intColumn("id");
        Map<FilterPredicate, String> onTheChild = Map.of(
            FilterApi.and(FilterApi.eq(child, 3L), FilterApi.eq(id, 1)),
            "items.list.element.x",
            FilterApi.and(FilterApi.eq(id, 1), FilterApi.eq(child, 3L)),
            "items.list.element.x",
            FilterApi.or(FilterApi.eq(id, 1), FilterApi.lt(child, 3L)),
            "items.list.element.x",
            FilterApi.not(FilterApi.gtEq(child, 3L)),
            "items.list.element.x",
            FilterApi.in(child, Set.of(1L, 2L)),
            "items.list.element.x",
            FilterApi.eq(FilterApi.longColumn("items.x"), 3L),
            "items.x"
        );
        for (Map.Entry<FilterPredicate, String> filter : onTheChild.entrySet()) {
            FormatReader filtered = reader(X).withPushedFilter(FilterCompat.get(filter.getKey()));
            IllegalStateException refused = expectThrows(
                IllegalStateException.class,
                () -> filtered.read(storage(file), context(List.of("id", "items.x"), 4))
            );
            assertEquals("a filter on [" + filter.getValue() + "] cannot be pushed to a read that expands [items]", refused.getMessage());
        }

        // The second child is not asked for.
        for (String name : List.of("items", "items.x", "items.s")) {
            SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
            try (DynamicThreshold threshold = new DynamicThreshold(name, ElementType.LONG, true, false, channel)) {
                FormatReader sorted = reader(X).withDynamicThreshold(threshold);
                IllegalStateException refused = expectThrows(
                    IllegalStateException.class,
                    () -> sorted.read(storage(file), context(List.of("id", "items.x"), 4))
                );
                assertEquals("a sort's threshold on [" + name + "] cannot be pushed to a read that expands [items]", refused.getMessage());
            }
        }

        ParquetMetadata footer;
        try (ParquetFileReader fileReader = openFile(file)) {
            footer = fileReader.getFooter();
        }
        ParquetColumnExtractor extractor = new ParquetColumnExtractor(storage(file), reader(X), footer, ErrorPolicy.STRICT);
        // items.s is a field of the element that this read does not ask for.
        for (String name : List.of("items", "items.x", "items.s")) {
            IllegalStateException extract = expectThrows(
                IllegalStateException.class,
                () -> extractor.extract(new String[] { name }, null, new long[0], blockFactory)
            );
            assertEquals("cannot extract [" + name + "]: it is read when its list is expanded", extract.getMessage());
        }
    }

    /**
     * The name of a column outside the list can begin as the names of its children do. Under an expanding read every name
     * below the list means a field of an element, so a condition on it is refused, and so is reading it.
     */
    public void testFilterOnAColumnNamedLikeAChildIsRefused() throws IOException {
        String schema = "message m { optional group items.meta { optional int32 flag; } optional group items (LIST) { "
            + "repeated group list { optional group element { optional int64 x; } } } }";
        byte[] file = writeSchema(schema, 10, 10, (g, i) -> {
            g.addGroup("items.meta").add("flag", i);
            g.addGroup("items").addGroup("list").addGroup("element").add("x", (long) i);
        });
        // A file without that column: by its name it is still a field of an element.
        String without =
            "message m { optional group items (LIST) { repeated group list { optional group element { optional int64 x; } } } }";
        byte[] lacking = writeSchema(
            without,
            10,
            10,
            (g, i) -> g.addGroup("items").addGroup("list").addGroup("element").add("x", (long) i)
        );
        Expression condition = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "items.meta.flag", DataType.INTEGER),
            new Literal(Source.EMPTY, 3, DataType.INTEGER),
            null
        );
        FormatReader reader = reader(X).withPushedFilter(new ParquetPushedExpressions(List.of(condition)));
        for (byte[] bytes : List.of(file, lacking)) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> reader.read(storage(bytes), context(List.of("items.x"), 4))
            );
            assertEquals("a filter on [items.meta.flag] cannot be pushed to a read that expands [items]", e.getMessage());
        }
        // A column that no level of the filter evaluates is still one the filter is on.
        Expression notInRange = new Not(
            Source.EMPTY,
            new CIDRMatch(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "items.ip", DataType.IP),
                List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
            )
        );
        FormatReader nested = reader(X).withPushedFilter(
            new ParquetPushedExpressions(List.of(new And(Source.EMPTY, notInRange, notInRange)))
        );
        assertEquals(
            "a filter on [items.ip] cannot be pushed to a read that expands [items]",
            expectThrows(IllegalStateException.class, () -> nested.read(storage(file), context(List.of("items.x"), 4))).getMessage()
        );
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> reader(X).read(storage(file), context(List.of("items.x", "items.meta.flag"), 4))
        );
        assertEquals("[items.meta.flag] is a field of [items], which is expanded, and is not one of the fields to read", e.getMessage());
    }

    /**
     * A projected field of the element that the request leaves out is refused: it is not read as null, and not as a column of
     * the file that happens to have its name.
     */
    public void testFieldOfTheElementThatIsNotRequestedIsRefused() throws IOException {
        String message = "[items.s] is a field of [items], which is expanded, and is not one of the fields to read";
        byte[] standard = write("standard", randomRows(10, true), 3, 10, i -> "c" + i);
        String schema = "message m { optional int64 items.s; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; optional int64 s; } } } }";
        byte[] twin = writeSchema(schema, 10, 10, (g, i) -> {
            g.add("items.s", 1000L);
            g.addGroup("items").addGroup("list").addGroup("element").append("x", (long) i).append("s", 1L);
        });
        for (byte[] file : List.of(standard, twin)) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> reader(X).read(storage(file), context(List.of("items.x", "items.s"), 4))
            );
            assertEquals(message, e.getMessage());
        }
    }

    /** A condition on a child must not be decided by the statistics of a top-level column that has the child's name. */
    public void testPruningConditionOnAChildIsDeclined() throws IOException {
        String schema = "message m { optional int64 items.x; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; } } } }";
        byte[] file = writeSchema(schema, 10, 10, (g, i) -> {
            g.add("items.x", 1000L);
            g.addGroup("items").addGroup("list").addGroup("element").add("x", (long) i);
        });
        Expression condition = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "items.x", DataType.LONG),
            new Literal(Source.EMPTY, 100L, DataType.LONG),
            null
        );
        List<String> all = IntStream.range(0, 10).mapToObj(Integer::toString).toList();
        FormatReader reader = reader(X).withPruningConditions(List.of(condition));
        assertEquals(all, read(reader, storage(file), context(List.of("items.x"), 4)));
        assertEquals(10, read(reader, storage(file), context(List.of(), 4)).size());
    }

    /** The same for a field of the element that the read does not ask for: it is a name below the list all the same. */
    public void testPruningConditionOnAChildThatIsNotReadIsDeclined() throws IOException {
        String schema = "message m { optional int64 items.s; optional group items (LIST) { repeated group list { "
            + "optional group element { optional int64 x; optional int64 s; } } } }";
        byte[] file = writeSchema(schema, 10, 10, (g, i) -> {
            g.add("items.s", 1000L);
            g.addGroup("items").addGroup("list").addGroup("element").append("x", (long) i).append("s", 1L);
        });
        Expression condition = new LessThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "items.s", DataType.LONG),
            new Literal(Source.EMPTY, 100L, DataType.LONG),
            null
        );
        List<String> all = IntStream.range(0, 10).mapToObj(Integer::toString).toList();
        FormatReader reader = reader(X).withPruningConditions(List.of(condition));
        assertEquals(all, read(reader, storage(file), context(List.of("items.x"), 4)));
    }

    private DatasetField inferredItems(StorageObject storage) throws IOException {
        return new ParquetFormatReader(blockFactory).metadata(storage)
            .schema()
            .stream()
            .filter(f -> f.name().equals("items"))
            .findFirst()
            .orElseThrow();
    }

    /**
     * A page of the list in the file ends a page of rows: no page of a child is read before the values of the one before are
     * decoded. So pages of a few rows in the file give pages of a few rows, whatever the batch size, and the rows are the
     * same. Compressed, as only then do the pages of a column share one buffer.
     */
    public void testPagesOfTheFileEndAPageOfRows() throws IOException {
        codec = randomFrom(CompressionCodecName.SNAPPY, CompressionCodecName.ZSTD);
        List<List<Elem>> rows = randomRows(between(400, 600), true);
        // One row group, and pages of a few rows in every leaf.
        byte[] file = write("standard", rows, between(2, 6), rows.size(), i -> "c" + i);
        List<String> columns = List.of("id", "items.x", "items.s");
        int batchSize = 100;
        List<Integer> sizes = new ArrayList<>();
        List<String> values = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader(X, S).read(storage(file), context(columns, batchSize))) {
            while (pages.hasNext()) {
                Page page = pages.next();
                sizes.add(page.getPositionCount());
                values.addAll(rowsOf(page));
            }
        }
        assertEquals(expected(rows, columns, i -> true), values);
        for (int size : sizes) {
            // A page of the file has six rows at most, of five elements at most.
            assertThat(size, lessThanOrEqualTo(30));
        }
    }

    /** A child has the type the expansion was asked with, also when the read schema lists its name with another. */
    public void testChildKeepsItsTypeWhenTheReadSchemaListsAnother() throws IOException {
        List<List<Elem>> rows = randomRows(50, true);
        byte[] file = write("standard", rows, 4, 100, i -> "c" + i);
        List<String> columns = List.of("id", "items.x");
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.INTEGER, true),
            DatasetField.value("items.x", DataType.KEYWORD, true)
        );
        RangeReadContext ctx = new RangeReadContext(columns, 16, 0, file.length, schema, ErrorPolicy.STRICT, warnings::add);
        List<String> values = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader(X).readRange(storage(file), ctx)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                ElementType type = page.getBlock(1).elementType();
                values.addAll(rowsOf(page));
                // A Page whose elements are all null has a block of nulls.
                assertThat(type, oneOf(ElementType.LONG, ElementType.NULL));
            }
        }
        assertEquals(expected(rows, columns, i -> true), values);
    }

    /** A second call names the fields to read anew: what only the first call named is refused. */
    public void testASecondExpansionReplacesTheFirst() throws IOException {
        List<List<Elem>> rows = randomRows(50, true);
        byte[] file = write("standard", rows, 4, 100, i -> "c" + i);
        FormatReader second = reader(X).withExpansion(List.of(elements("items", List.of(S))));
        assertEquals(expected(rows, List.of("items.s"), i -> true), read(second, storage(file), context(List.of("items.s"), 16)));
        Exception e = expectThrows(Exception.class, () -> read(second, storage(file), context(List.of("items.x"), 16)));
        assertThat(
            ExceptionsHelper.stackTrace(e),
            containsString("[items.x] is a field of [items], which is expanded, and is not one of the fields to read")
        );
    }

    /** A page that does not decompress fails the same way whichever child it is in, and so whichever call first needs it. */
    public void testPageThatDoesNotDecompressFailsTheSameInEveryChild() throws IOException {
        codec = CompressionCodecName.GZIP;
        List<List<Elem>> rows = randomRows(200, false);
        byte[] file = write("standard", rows, 4, rows.size(), i -> "c" + i);
        for (String leaf : List.of("x", "s")) {
            byte[] damaged = file.clone();
            try (ParquetFileReader reader = openFile(file)) {
                ColumnChunkMetaData chunk = reader.getRowGroups()
                    .get(0)
                    .getColumns()
                    .stream()
                    .filter(c -> c.getPath().toDotString().endsWith("." + leaf))
                    .findFirst()
                    .orElseThrow();
                OffsetIndex pages = reader.readOffsetIndex(chunk);
                int page = pages.getPageCount() / 2;
                int end = (int) pages.getOffset(page) + pages.getCompressedPageSize(page);
                // The checksum that ends a gzip stream.
                for (int i = end - 8; i < end - 4; i++) {
                    damaged[i] ^= (byte) 0xFF;
                }
            }
            StorageObject storage = storage(damaged);
            Exception e = expectThrows(
                Exception.class,
                () -> read(reader(X, S), storage, context(List.of("id", "items.x", "items.s"), 16))
            );
            String where = "in file [" + storage.path().objectName() + "]";
            assertEquals(leaf, ListDecodingException.class, e.getClass());
            assertThat(
                leaf,
                e.getMessage(),
                startsWith(
                    "Failed to expand [items] at row group [1] "
                        + where
                        + ": Failed to read Parquet column [items."
                        + leaf
                        + "] "
                        + where
                        + ": Could not decompress"
                )
            );
        }
    }

    private ParquetFormatReader reader(DatasetField... children) {
        return new ParquetFormatReader(blockFactory).withExpansion(List.of(elements("items", List.of(children))));
    }

    private FormatReadContext context(List<String> columns, int batchSize) {
        return contextBuilder(columns, batchSize).build();
    }

    private FormatReadContext.Builder contextBuilder(List<String> columns, int batchSize) {
        return FormatReadContext.builder().projectedColumns(columns).batchSize(batchSize).informationalWarningSink(warnings::add);
    }

    private List<String> read(FormatReader reader, StorageObject storage, FormatReadContext ctx) throws IOException {
        return drain(reader.read(storage, ctx));
    }

    /** Every row read, its values in projection order. */
    private List<String> drain(CloseableIterator<Page> pages) throws IOException {
        List<String> out = new ArrayList<>();
        try (pages) {
            while (pages.hasNext()) {
                out.addAll(rowsOf(pages.next()));
            }
        }
        return out;
    }

    /** The rows of {@code page}, which is released. */
    private static List<String> rowsOf(Page page) {
        List<String> out = new ArrayList<>();
        try {
            for (int b = 0; b < page.getBlockCount(); b++) {
                assertEquals(page.getPositionCount(), page.getBlock(b).getPositionCount());
            }
            for (int r = 0; r < page.getPositionCount(); r++) {
                List<String> values = new ArrayList<>();
                for (int b = 0; b < page.getBlockCount(); b++) {
                    values.add(value(page.getBlock(b), r));
                }
                out.add(String.join(",", values));
            }
        } finally {
            page.releaseBlocks();
        }
        return out;
    }

    private static String value(Block block, int position) {
        Object value = BlockUtils.toJavaObject(block, position);
        if (value instanceof List<?> values) {
            return values.stream().map(v -> ((BytesRef) v).utf8ToString()).collect(Collectors.joining(" ", "[", "]"));
        }
        return value instanceof BytesRef bytes ? bytes.utf8ToString() : String.valueOf(value);
    }

    /** {@link #drain} of {@code rows} as {@link #write} stores them, expanded here. */
    private static List<String> expected(List<List<Elem>> rows, List<String> columns, IntPredicate keep) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            if (keep.test(i) == false) {
                continue;
            }
            // A null or empty list is one entry without an element, and reads like a null element.
            List<Elem> entries = rows.get(i) == null || rows.get(i).isEmpty() ? Arrays.asList((Elem) null) : rows.get(i);
            for (Elem entry : entries) {
                Elem element = entry == null ? new Elem(null, null) : entry;
                List<String> values = new ArrayList<>();
                for (String column : columns) {
                    values.add(switch (column) {
                        case "id" -> Integer.toString(i);
                        case "code" -> "c" + i;
                        case "items.x" -> String.valueOf(element.x());
                        case "items.s" -> String.valueOf(element.s());
                        default -> throw new AssertionError(column);
                    });
                }
                out.add(String.join(",", values));
            }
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
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(codec)
                .withWriterVersion(version)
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
        return spliceLeaf(base, donor, leaf, true);
    }

    private static byte[] spliceLeaf(byte[] base, byte[] donor, String leaf, boolean pageIndex) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ParquetFileReader baseReader = openFile(base); ParquetFileReader donorReader = openFile(donor)) {
            MessageType schema = baseReader.getFooter().getFileMetaData().getSchema();
            ParquetFileWriter writer = new ParquetFileWriter(
                ExpansionPlanTests.outputFile(bytes),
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
                            donated && pageIndex == false ? null : source.readColumnIndex(from),
                            donated && pageIndex == false ? null : source.readOffsetIndex(from)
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
        return ExpansionPlanTests.storageObject(data);
    }

    /** Storage that reports native async reads, the condition for prefetching and two-phase I/O, and serves them inline. */
    private static StorageObject asyncStorage(byte[] data, AtomicLong bytesRead) {
        return asyncStorage(data, bytesRead, position -> {});
    }

    private static StorageObject asyncStorage(byte[] data, AtomicLong bytesRead, CheckedConsumer<Long, IOException> beforeRead) {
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
                bytesRead.addAndGet(length);
                try (InputStream stream = newStream(position, length)) {
                    beforeRead.accept(position);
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

    /** The list column pruned to the given children, each named by its path below the element. */
    private static DatasetField elements(String column, List<DatasetField> children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return DatasetField.list(column, true, DatasetField.struct("element", true, byName));
    }
}
