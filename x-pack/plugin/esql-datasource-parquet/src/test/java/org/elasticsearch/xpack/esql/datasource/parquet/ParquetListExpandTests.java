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
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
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
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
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
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.startsWith;

/**
 * Expanding a list through {@link ParquetFormatReader#read}: files written here, and every output row compared with expanding
 * the same rows in memory. Each value says which row and element it is from,
 * so a child out of step with the other columns shows.
 */
public class ParquetListExpandTests extends ESTestCase {

    private static final String[] ENCODINGS = { "standard", "required-element", "wrapper", "array", "tuple", "two-level" };
    private static final DatasetField X = DatasetField.value("x", DataType.LONG, true);
    private static final DatasetField S = DatasetField.value("s", DataType.KEYWORD, true);

    private final CircuitBreaker breaker = new LimitedBreaker("element-read", ByteSizeValue.ofMb(256));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final List<String> warnings = new ArrayList<>();
    private final boolean dictionary = randomBoolean();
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

    /** Random rows, shapes, pages, batches and projections. */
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
            FormatReadContext ctx = contextBuilder(columns, randomFrom(1, 7, 40, 1000)).build();
            StorageObject storage = randomBoolean() ? storage(file) : asyncStorage(file);
            assertEquals(encoding + " " + columns, expected(rows, columns), read(reader(X, S), storage, ctx));
        }
    }

    public void testFileWithoutTheColumnGivesOneRowPerFileRow() throws IOException {
        byte[] file = writeSchema("message m { optional int32 id; }", 20, 20, (g, i) -> g.add("id", i));
        List<String> expected = IntStream.range(0, 20).mapToObj(i -> i + ",null").toList();
        assertEquals(expected, read(reader(X), storage(file), context(List.of("id", "items.x"), 7)));
        assertEquals(List.of("column [items.x] is not present in some source files and reads null there"), warnings);
        assertEquals(Collections.nCopies(20, ""), read(reader(), storage(file), context(List.of(), 7)));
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

    /** A value that fails conversion follows the error mode: it is null, or the read fails. */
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

    /** Rows of only null elements, split over batches or ending at a page end: a row for each element, with its other columns. */
    public void testRowOfNullElementsOverSeveralBatches() throws IOException {
        List<List<Elem>> rows = List.of(
            Arrays.asList(null, null),
            List.of(new Elem(1L, "a")),
            Arrays.asList((Elem) null),
            Arrays.asList(new Elem(2L, "b"), null, null)
        );
        List<String> columns = List.of("id", "items.x");
        assertEquals(List.of("0,null", "0,null", "1,1", "2,null", "3,2", "3,null", "3,null"), expected(rows, columns));
        for (int pageRows : new int[] { 1, 20_000 }) {
            byte[] file = write("standard", rows, pageRows, 4, i -> "c" + i);
            for (int batchSize : new int[] { 1, 2 }) {
                warnings.clear();
                assertEquals(expected(rows, columns), read(reader(X), storage(file), context(columns, batchSize)));
                assertEquals(List.of(), warnings);
            }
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
            StorageObject storage = asyncStorage(file, position -> {
                if (failed.add(position)) {
                    throw new IOException("first read at [" + position + "]");
                }
            });
            assertEquals(expected(rows, columns), read(reader, storage, context(columns, 7)));
            assertThat(failed.size(), greaterThan(1));
        }
    }

    /** {@code COUNT(*)} over the expansion projects nothing, and must not be answered with the footer's row count. */
    public void testExpandWithNoColumnsCountsElements() throws IOException {
        List<List<Elem>> rows = randomRows(200, true);
        byte[] file = write("standard", rows, 3, 70, i -> "c" + i);
        // Empty strings: the pages hold no column either.
        List<String> expected = Collections.nCopies(expected(rows, List.of()).size(), "");
        assertEquals(expected, read(reader(), storage(file), context(List.of(), 9)));
        assertSame(AggregatePushdownSupport.UNSUPPORTED, reader().aggregatePushdownSupport());
        AggregatePushdownSupport whole = new ParquetFormatReader(blockFactory).aggregatePushdownSupport();
        assertNotSame(AggregatePushdownSupport.UNSUPPORTED, whole);
        assertEquals(expected, read(reader(X, S), storage(file), context(List.of(), 9)));
    }

    /** Each output row carries its file row's position, also in a split that starts later in the file. */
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
        List<String> all = expected(rows.subList(100, 300), 100, List.of("id", "items.x", "id"));
        RangeReadContext ctx = new RangeReadContext(
            columns,
            between(3, 40),
            secondGroup,
            file.length,
            schema,
            ErrorPolicy.STRICT,
            warnings::add
        );
        CloseableIterator<Page> it = reader(X, S).readRange(storage(file), ctx);
        ((ColumnExtractorProducer) it).setExtractorId(0);
        assertEquals(all, drain(it));
    }

    /** Children that disagree on a row's length fail the read in either error mode, naming the row in the file, also in a split. */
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
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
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
        assertBreakerTripsReleaseEverything(file, 11, false);
        assertBreakerTripsReleaseEverything(file, 2, false);
    }

    /** As a breaker trip, but an Error, as when the heap is full. */
    public void testErrorReleasesEverything() throws IOException {
        byte[] file = write("standard", randomRows(60, true), 20_000, 30, i -> Integer.toString(i));
        assertBreakerTripsReleaseEverything(file, 2, true);
    }

    private void assertBreakerTripsReleaseEverything(byte[] file, int batchSize, boolean error) throws IOException {
        FormatReadContext ctx = context(List.of("id", "code", "items.x", "items.s"), batchSize);
        int tripped = 0;
        for (int charge = 0;; charge++) {
            TrippingBreaker tripping = new TrippingBreaker(charge, error);
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(tripping).build();
            boolean completed = false;
            try (CloseableIterator<Page> it = reader(X, S).withBlockFactory(factory).read(storage(file), ctx)) {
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
        List<String> expected = expected(rows, columns);
        ParquetFormatReader base = reader(X, S);
        Expression all = new GreaterThanOrEqual(Source.EMPTY, id(), new Literal(Source.EMPTY, 0, DataType.INTEGER), null);
        Map<String, FormatReader> copies = Map.ofEntries(
            Map.entry("schemaMaxFields", base.withSchemaMaxFields(500)),
            Map.entry("config", base.withConfigTrackingConsumedKeys(Map.of("schema_max_fields", 400)).value()),
            Map.entry("declaredProvenance", base.withDeclaredProvenanceBinding(true)),
            Map.entry("copySharingCaches", base.copySharingCachesForTests()),
            Map.entry("skipFilterLevelUsefulness", base.withSkipFilterLevelUsefulness()),
            Map.entry("pruningConditions", base.withPruningConditions(List.of(all))),
            Map.entry("filterCleared", base.withPushedFilter(new ParquetPushedExpressions(List.of(all))).withPushedFilter(null)),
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
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> base.withBaselinePath().read(storage(file), context(columns, 6))
        );
        assertEquals("the baseline Parquet iterator cannot expand [items]", e.getMessage());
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

    public void testRefusals() throws IOException {
        byte[] file = write("standard", randomRows(10, true), 3, 10, i -> "c" + i);
        IllegalStateException asColumn = expectThrows(
            IllegalStateException.class,
            () -> reader(X).read(storage(file), context(List.of("id", "items"), 4))
        );
        assertEquals("[items] is expanded, so it cannot be read as a column", asColumn.getMessage());
        IllegalStateException allColumns = expectThrows(IllegalStateException.class, () -> reader(X).read(storage(file), context(null, 4)));
        assertEquals("[items] is expanded, so it cannot be read as a column", allColumns.getMessage());

        FormatReadContext plain = context(List.of("id", "items.x"), 4);
        FilterCompat.Filter parquetFilter = FilterCompat.get(FilterApi.eq(FilterApi.intColumn("id"), 3));
        ParquetPushedExpressions expressions = new ParquetPushedExpressions(List.of(equalsId(3)));
        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
        try (DynamicThreshold threshold = new DynamicThreshold("id", ElementType.INT, true, false, channel)) {
            for (FormatReader filtered : List.of(
                reader(X).withPushedFilter(parquetFilter),
                reader(X).withPushedFilter(expressions),
                reader(X).withDynamicThreshold(threshold)
            )) {
                IllegalStateException filter = expectThrows(IllegalStateException.class, () -> filtered.read(storage(file), plain));
                assertEquals("a filter cannot be pushed to a read that expands [items]", filter.getMessage());
            }
        }
        FormatReadContext limited = contextBuilder(List.of("id", "items.x"), 4).rowLimit(5).build();
        IllegalStateException limit = expectThrows(IllegalStateException.class, () -> reader(X).read(storage(file), limited));
        assertEquals("a row limit cannot be pushed to a read that expands [items]", limit.getMessage());
        FormatReadContext skips = contextBuilder(List.of("id", "items.x"), 4).errorPolicy(ErrorPolicy.LENIENT).build();
        IllegalStateException skip = expectThrows(IllegalStateException.class, () -> reader(X).read(storage(file), skips));
        assertEquals("a read that expands [items] cannot skip rows", skip.getMessage());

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

    /** A row group whose statistics rule a condition out is not read, and rows are counted after expanding. */
    public void testSkipsRowGroups() throws IOException {
        List<List<Elem>> rows = randomRows(300, true);
        byte[] file = write("standard", rows, 3, 100, i -> "c" + i);
        List<String> columns = List.of("id", "items.x", "items.s", "code");
        ParquetReaderCounters counters = new ParquetReaderCounters();
        FormatReader reader = reader(X, S).withPruningConditions(List.of(equalsId(130)));
        List<String> expected = expected(rows.subList(100, 200), 100, columns);
        assertEquals(expected, read(reader, storage(file), contextBuilder(columns, 8).readCounters(counters).build()));
        assertEquals(1, counters.snapshot().rowGroupsKept());
        assertEquals(expected.size(), counters.snapshot().rowsEmitted());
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
        assertEquals(expected(rows, columns), values);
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
        assertEquals(expected(rows, columns), values);
    }

    /** A second call names the fields to read anew: what only the first call named is refused. */
    public void testASecondExpansionReplacesTheFirst() throws IOException {
        List<List<Elem>> rows = randomRows(50, true);
        byte[] file = write("standard", rows, 4, 100, i -> "c" + i);
        FormatReader second = reader(X).withExpansion(List.of(elements("items", List.of(S))));
        assertEquals(expected(rows, List.of("items.s")), read(second, storage(file), context(List.of("items.s"), 16)));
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
    private static List<String> expected(List<List<Elem>> rows, List<String> columns) {
        return expected(rows, 0, columns);
    }

    private static List<String> expected(List<List<Elem>> rows, int firstId, List<String> columns) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            // A null or empty list is one entry without an element, and reads like a null element.
            List<Elem> entries = rows.get(i) == null || rows.get(i).isEmpty() ? Arrays.asList((Elem) null) : rows.get(i);
            for (Elem entry : entries) {
                Elem element = entry == null ? new Elem(null, null) : entry;
                List<String> values = new ArrayList<>();
                for (String column : columns) {
                    values.add(switch (column) {
                        case "id" -> Integer.toString(firstId + i);
                        case "code" -> "c" + (firstId + i);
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

    /** Writes {@code rows} as column {@code items} in {@code encoding}, beside {@code id} and a string {@code code}. */
    private byte[] write(String encoding, List<List<Elem>> rows, int pageRows, int groupRows, IntFunction<String> code) throws IOException {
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
            g.add("id", i);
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
        return ExpansionPlanTests.storageObject(data);
    }

    /** Storage that reports native async reads, the condition for prefetching and two-phase I/O, and serves them inline. */
    private static StorageObject asyncStorage(byte[] data) {
        return asyncStorage(data, position -> {});
    }

    private static StorageObject asyncStorage(byte[] data, CheckedConsumer<Long, IOException> beforeRead) {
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
