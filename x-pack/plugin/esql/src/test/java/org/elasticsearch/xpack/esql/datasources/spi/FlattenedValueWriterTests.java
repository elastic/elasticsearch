/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.PositionToXContent;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.formatter.arrow.ArrowResponse;
import org.junit.After;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Pins the bytes {@link FlattenedValueWriter} produces and that every reader of a {@code flattened}
 * value reads them back: {@code FIELD_EXTRACT}, the JSON response, the values API and the Arrow
 * response. Parity with the index is in {@link FlattenedValueWriterIndexParityTests}.
 */
public class FlattenedValueWriterTests extends ESTestCase {

    private final CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();

    @After
    public void assertBreakerReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    // a. key order

    public void testSamePairsInAnyOrderGiveSameBytes() {
        List<Consumer<FlattenedValueWriter>> pairs = new ArrayList<>(
            List.of(w -> w.addString("c", "x"), w -> w.addLong("a", 1), w -> w.addBoolean("b", true), w -> w.addNull("d"))
        );
        String first = write(w -> pairs.forEach(p -> p.accept(w)));
        Collections.reverse(pairs);
        String reversed = write(w -> pairs.forEach(p -> p.accept(w)));
        Collections.shuffle(pairs, random());
        String shuffled = write(w -> pairs.forEach(p -> p.accept(w)));
        assertThat(first, equalTo("{\"a\":1,\"b\":true,\"c\":\"x\",\"d\":null}"));
        assertThat(reversed, equalTo(first));
        assertThat(shuffled, equalTo(first));
    }

    public void testRandomKeyOrderGivesSameBytes() {
        Map<String, List<Object>> map = randomMap(2);
        List<String> keys = new ArrayList<>(map.keySet());
        String inOrder = write(w -> addAll(w, map, keys));
        String interleaved = write(w -> addInterleaved(w, map));
        assertThat(interleaved, equalTo(inOrder));
    }

    // b. several values under one key

    public void testSeveralValuesKeepOrderDuplicatesAndNulls() {
        String json = write(w -> {
            w.addString("k", "z");
            w.addString("k", "a");
            w.addString("k", "z");
            w.addNull("k");
            w.addString("k", "a");
            w.addNull("k");
        });
        assertThat(json, equalTo("{\"k\":[\"z\",\"a\",\"z\",null,\"a\",null]}"));
    }

    public void testValuesOfOneKeyKeepOrderWhenInterleavedWithOtherKeys() {
        String json = write(w -> {
            w.addLong("b", 3);
            w.addLong("a", 9);
            w.addLong("b", 1);
            w.addLong("a", 9);
            w.addLong("b", 2);
        });
        assertThat(json, equalTo("{\"a\":[9,9],\"b\":[3,1,2]}"));
    }

    public void testOneValueIsWrittenBare() {
        assertThat(write(w -> w.addString("k", "z")), equalTo("{\"k\":\"z\"}"));
        assertThat(write(w -> w.addNull("k")), equalTo("{\"k\":null}"));
    }

    // c. empty rows and reset

    public void testEmptyRowAppendsNullAndNextRowStartsFresh() {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        List<String> rows = writeRows(writer, w -> {}, w -> w.addLong("a", 1), w -> w.addLong("b", 2), w -> {}, w -> w.addLong("a", 3));
        assertThat(rows, equalTo(Arrays.asList(null, "{\"a\":1}", "{\"b\":2}", null, "{\"a\":3}")));
    }

    public void testDiscardRowDropsPendingPairs() {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        writer.addLong("a", 1);
        writer.discardRow();
        List<String> rows = writeRows(writer, w -> w.addLong("b", 2));
        assertThat(rows, equalTo(List.of("{\"b\":2}")));
    }

    public void testManyPairsInOneRowThenFewerInTheNext() {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        int n = between(20, 100);
        List<String> rows = writeRows(writer, w -> {
            for (int i = 0; i < n; i++) {
                w.addLong("k" + i, i);
            }
        }, w -> w.addLong("k0", -1));
        Map<String, Integer> sorted = new TreeMap<>();
        for (int i = 0; i < n; i++) {
            sorted.put("k" + i, i);
        }
        StringBuilder expected = new StringBuilder("{");
        sorted.forEach((k, v) -> expected.append(expected.length() > 1 ? "," : "").append('"').append(k).append("\":").append(v));
        assertThat(rows.get(0), equalTo(expected.append('}').toString()));
        assertThat(rows.get(1), equalTo("{\"k0\":-1}"));
    }

    public void testRowHoldingOnlyAClearAppendsNull() {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        List<String> rows = writeRows(writer, w -> w.clearValues("k"), w -> w.clearValues(new BytesRef("k")), w -> w.addLong("k", 1));
        assertThat(rows, equalTo(Arrays.asList(null, null, "{\"k\":1}")));
    }

    public void testStringAndBytesRefOverloadsShareOneKey() {
        String json = write(w -> {
            w.addString("k", "a");
            w.addLong(new BytesRef("k"), 1);
            w.addString(new BytesRef("k"), new BytesRef("b"));
            w.addNull("k");
            w.clearValues(new BytesRef("j"));
            w.addBoolean("j", true);
            w.addDouble(new BytesRef("j"), 2.5);
        });
        assertThat(json, equalTo("{\"j\":[true,2.5],\"k\":[\"a\",1,\"b\",null]}"));
    }

    public void testEmptyKeyIsWritten() {
        assertThat(write(w -> {
            w.addLong("a", 1);
            w.addString(new BytesRef(), new BytesRef("x"));
            w.addLong("", 2);
        }), equalTo("{\"\":[\"x\",2],\"a\":1}"));
    }

    public void testValuesOfOneKeyKeepOrderAcrossManyInterleavedKeys() {
        // Well past the 20 entries below which the sorter only runs its small-run path, so its merge path runs.
        int others = 40;
        String json = write(w -> {
            for (int i = 0; i < others; i++) {
                w.addLong("m", others - i);
                w.addLong(String.format(Locale.ROOT, "k%02d", i), i);
            }
            w.addLong("m", 0);
            w.addLong("a", -1);
        });
        StringBuilder expected = new StringBuilder("{\"a\":-1");
        for (int i = 0; i < others; i++) {
            expected.append(String.format(Locale.ROOT, ",\"k%02d\":%d", i, i));
        }
        expected.append(",\"m\":[");
        for (int i = 0; i < others; i++) {
            expected.append(others - i).append(',');
        }
        assertThat(json, equalTo(expected.append("0]}").toString()));
    }

    // d. value kinds

    public void testStringNeedingEscapes() {
        String value = "q\"b\\c\u0001\n\té€😀/";
        assertThat(write(w -> w.addString("s", value)), equalTo("{\"s\":\"q\\\"b\\\\c\\u0001\\n\\té€😀/\"}"));
        assertThat(write(w -> w.addString(new BytesRef("s"), new BytesRef(value))), equalTo(write(w -> w.addString("s", value))));
    }

    public void testBytesRefWithOffsetIsCopiedFromItsSlice() {
        byte[] bytes = "xxkeyvalueyy".getBytes(StandardCharsets.UTF_8);
        String json = write(w -> w.addString(new BytesRef(bytes, 2, 3), new BytesRef(bytes, 5, 5)));
        assertThat(json, equalTo("{\"key\":\"value\"}"));
    }

    public void testCallerMayReuseItsBuffersAfterAdding() {
        BytesRef key = new BytesRef("a");
        BytesRef value = new BytesRef("x");
        String json = write(w -> {
            w.addString(key, value);
            key.bytes[key.offset] = 'b';
            value.bytes[value.offset] = 'y';
            w.addString(key, value);
        });
        assertThat(json, equalTo("{\"a\":\"x\",\"b\":\"y\"}"));
    }

    public void testLongs() {
        String json = write(w -> {
            w.addLong("a", Long.MIN_VALUE);
            w.addLong("b", Long.MAX_VALUE);
            w.addLong("c", 0);
            w.addLong("d", -7);
        });
        assertThat(json, equalTo("{\"a\":-9223372036854775808,\"b\":9223372036854775807,\"c\":0,\"d\":-7}"));
    }

    public void testDoubles() {
        String json = write(w -> {
            w.addDouble("a", 1.5);
            w.addDouble("b", -0.0);
            w.addDouble("c", 1e300);
            w.addDouble("d", 2.0);
        });
        assertThat(json, equalTo("{\"a\":1.5,\"b\":-0.0,\"c\":1.0E300,\"d\":2.0}"));
    }

    public void testNonFiniteDoublesAreWrittenAsStrings() {
        String json = write(w -> {
            w.addDouble("a", Double.NaN);
            w.addDouble("b", Double.POSITIVE_INFINITY);
            w.addDouble("c", Double.NEGATIVE_INFINITY);
        });
        assertThat(json, equalTo("{\"a\":\"NaN\",\"b\":\"Infinity\",\"c\":\"-Infinity\"}"));
    }

    public void testNonFiniteDoubleGivesSameBytesAsItsText() {
        for (double d : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }) {
            assertThat(write(w -> w.addDouble("k", d)), equalTo(write(w -> w.addString("k", Double.toString(d)))));
        }
    }

    public void testNegativeAndPositiveZeroGiveDifferentBytes() {
        assertThat(write(w -> w.addDouble("k", -0.0)), equalTo("{\"k\":-0.0}"));
        assertThat(write(w -> w.addDouble("k", 0.0)), equalTo("{\"k\":0.0}"));
    }

    public void testBooleansAndNull() {
        String json = write(w -> {
            w.addBoolean("a", true);
            w.addBoolean(new BytesRef("b"), false);
            w.addNull(new BytesRef("c"));
        });
        assertThat(json, equalTo("{\"a\":true,\"b\":false,\"c\":null}"));
    }

    // e. dotted keys and byte order

    public void testDottedKeysAndAKeyThatIsAPrefixOfAnother() {
        String json = write(w -> {
            w.addString("a.b", "1");
            w.addString("a0", "2");
            w.addString("a", "3");
            w.addString("a-b", "4");
            w.addString("a.b.c", "5");
        });
        assertThat(json, equalTo("{\"a\":\"3\",\"a-b\":\"4\",\"a.b\":\"1\",\"a.b.c\":\"5\",\"a0\":\"2\"}"));
    }

    public void testKeysSortByUtf8BytesNotByUtf16Chars() {
        // U+FF61 sorts after U+1F600 in UTF-16 (its surrogate pair starts 0xD83D) but before it in UTF-8.
        String json = write(w -> {
            w.addLong("😀", 1);
            w.addLong("｡", 2);
        });
        assertThat(json, equalTo("{\"｡\":2,\"😀\":1}"));
    }

    // f. replacing a key's values

    public void testClearValuesThenAddReplacesEarlierValues() {
        String json = write(w -> {
            w.addLong("k", 1);
            w.addLong("other", 7);
            w.addLong("k", 2);
            w.clearValues("k");
            w.addLong("k", 3);
        });
        assertThat(json, equalTo("{\"k\":3,\"other\":7}"));
    }

    public void testClearValuesForEveryAddGivesLastValueWins() {
        String json = write(w -> {
            for (long v : new long[] { 4, 5, 6 }) {
                w.clearValues(new BytesRef("k"));
                w.addLong(new BytesRef("k"), v);
            }
        });
        assertThat(json, equalTo("{\"k\":6}"));
    }

    public void testValuesAddedAfterClearKeepTheirOrder() {
        String json = write(w -> {
            w.addLong("k", 1);
            w.clearValues("k");
            w.addLong("k", 3);
            w.addNull("k");
            w.addLong("k", 3);
        });
        assertThat(json, equalTo("{\"k\":[3,null,3]}"));
    }

    public void testClearedKeyWithNoLaterValueIsNotWritten() {
        assertThat(write(w -> {
            w.addLong("k", 1);
            w.addLong("j", 2);
            w.clearValues("k");
        }), equalTo("{\"j\":2}"));
        assertThat(write(w -> {
            w.addLong("k", 1);
            w.clearValues("k");
        }), nullValue());
    }

    // g. round trip through FIELD_EXTRACT

    public void testFieldExtractReadsBackEveryKey() {
        Map<String, List<Object>> map = randomMap(1);
        String json = write(w -> addAll(w, map, new ArrayList<>(map.keySet())));
        for (Map.Entry<String, List<Object>> e : map.entrySet()) {
            assertThat(e.getKey(), fieldExtract(json, e.getKey()), equalTo(expectedFieldExtract(e.getValue())));
        }
    }

    public void testFieldExtractReturnsNumbersAndBooleansAsText() {
        String json = write(w -> {
            w.addLong("l", Long.MIN_VALUE);
            w.addDouble("d", 1e300);
            w.addBoolean("b", false);
            w.addDouble("n", Double.NaN);
        });
        assertThat(fieldExtract(json, "l"), equalTo(List.of("-9223372036854775808")));
        assertThat(fieldExtract(json, "d"), equalTo(List.of("1.0E300")));
        assertThat(fieldExtract(json, "b"), equalTo(List.of("false")));
        assertThat(fieldExtract(json, "n"), equalTo(List.of("NaN")));
    }

    public void testFieldExtractReturnsNullForABareNullValue() {
        assertThat(fieldExtract(write(w -> w.addNull("k")), "k"), nullValue());
    }

    public void testFieldExtractDropsNullsInsideAnArray() {
        String json = write(w -> {
            w.addNull("one");
            w.addString("one", "x");
            w.addNull("one");
            w.addNull("none");
            w.addNull("none");
            w.addString("two", "x");
            w.addNull("two");
            w.addString("two", "x");
        });
        assertThat(fieldExtract(json, "one"), equalTo(List.of("x")));
        assertThat(fieldExtract(json, "none"), nullValue());
        assertThat(fieldExtract(json, "two"), equalTo(List.of("x", "x")));
    }

    public void testFieldExtractThrowsForAKeyTheWriterDidNotWrite() {
        String json = write(w -> w.addString("a.b", "x"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> fieldExtract(json, "a"));
        assertThat(e.getMessage(), equalTo("path [a] does not exist"));
    }

    // i. bytes that are not well-formed UTF-8

    public void testIllFormedKeyIsRepairedAndStaysApartFromTheCharItLooksLike() throws IOException {
        BytesRef json = writeBytes(w -> {
            w.addString(bytes(0x80), new BytesRef("v"));
            w.addString("\u0080", "v");
        });
        assertThat(json.utf8ToString(), equalTo("{\"\u0080\":\"v\",\"�\":\"v\"}"));
        assertStrictJsonObject(json);
    }

    public void testIllFormedValueIsRepaired() throws IOException {
        BytesRef json = writeBytes(w -> w.addString(new BytesRef("k"), bytes('a', 0xFF, 'b')));
        assertThat(json, equalTo(new BytesRef("{\"k\":\"a�b\"}")));
        assertStrictJsonObject(json);
    }

    public void testTruncatedLeadByteKeyDoesNotDependOnThePreviousRow() throws IOException {
        Consumer<FlattenedValueWriter> truncated = w -> w.addLong(bytes(0xE0), 1);
        FlattenedValueWriter writer = new FlattenedValueWriter();
        List<BytesRef> rows = writeRowBytes(writer, w -> w.addLong(bytes(0xE0, 0xA0, 0x80, 'x'), 0), truncated);
        assertThat(rows.get(1), equalTo(new BytesRef("{\"�\":1}")));
        assertThat(rows.get(1), equalTo(writeBytes(truncated)));
        assertStrictJsonObject(rows.get(1));
    }

    public void testKeysThatAreEqualAfterRepairAreOneKey() {
        String json = write(w -> {
            w.addLong(bytes(0x80), 1);
            w.addLong("other", 9);
            w.addLong(bytes(0xFF), 2);
            w.addLong("�", 3);
            w.addLong(bytes(0xC0), 4);
        });
        assertThat(json, equalTo("{\"other\":9,\"�\":[1,2,3,4]}"));
    }

    public void testUnpairedSurrogateInAStringIsWrittenAsReplacement() {
        assertThat(write(w -> w.addString("\uD800", "x\uDC00")), equalTo("{\"�\":\"x�\"}"));
    }

    /**
     * An encoded surrogate is replaced byte by byte: {@code ED} only starts a sequence when the next byte is
     * {@code 80..9F}. The JDK's decoder replaces {@code ED A0} as one unit, so this is where the two differ.
     */
    public void testEncodedSurrogateIsReplacedPerMaximalSubpart() {
        assertThat(write(w -> w.addString(new BytesRef("k"), bytes(0xED, 0xA0, 0x80))), equalTo("{\"k\":\"\uFFFD\uFFFD\uFFFD\"}"));
    }

    /**
     * Random bytes as keys and values always give one JSON object that the response's strict parser
     * accepts, give the same bytes whatever row came before, and outside encoded surrogates repair the
     * bytes the way the JDK's lenient UTF-8 decoder does.
     */
    public void testRandomBytesGiveValidJsonIndependentOfThePreviousRow() throws IOException {
        List<Op> row = randomBytesRow(between(1, 30));
        BytesRef fresh = writeBytes(w -> apply(w, row));
        FlattenedValueWriter first = new FlattenedValueWriter();
        FlattenedValueWriter second = new FlattenedValueWriter();
        List<Op> previousA = randomBytesRow(between(1, 40));
        List<Op> previousB = randomBytesRow(between(1, 40));
        BytesRef afterA = writeRowBytes(first, w -> apply(w, previousA), w -> apply(w, row)).get(1);
        BytesRef afterB = writeRowBytes(second, w -> apply(w, previousB), w -> apply(w, row)).get(1);
        assertThat(afterA, equalTo(fresh));
        assertThat(afterB, equalTo(fresh));
        assertStrictJsonObject(fresh);
        assertThat(renderedInResponse(fresh), equalTo(fresh.utf8ToString()));
        if (row.stream().anyMatch(op -> hasEncodedSurrogate(op.key) || hasEncodedSurrogate(op.value))) {
            // See testEncodedSurrogateIsReplacedPerMaximalSubpart.
            return;
        }
        BytesRef decodedByJdk = writeBytes(w -> {
            for (Op op : row) {
                String key = new String(op.key, StandardCharsets.UTF_8);
                if (op.value == null) {
                    w.addLong(key, op.number);
                } else {
                    w.addString(key, new String(op.value, StandardCharsets.UTF_8));
                }
            }
        });
        assertThat(fresh, equalTo(decodedByJdk));
    }

    // j. retained scratch

    public void testRamBytesUsedCoversKeysValuesAndOutput() {
        int n = 10_000;
        FlattenedValueWriter keys = new FlattenedValueWriter();
        long empty = keys.ramBytesUsed();
        assertThat(empty, greaterThan(0L));
        // The key and the output each hold n bytes, so both must be counted to reach the bound.
        Consumer<FlattenedValueWriter> bigKey = w -> w.addNull("a".repeat(n));
        writeRows(keys, bigKey);
        long afterBigKey = keys.ramBytesUsed();
        assertThat(afterBigKey, greaterThanOrEqualTo(empty + 2L * n));
        writeRows(keys, bigKey);
        assertThat(keys.ramBytesUsed(), equalTo(afterBigKey));

        FlattenedValueWriter values = new FlattenedValueWriter();
        // Each \u0001 is one byte in the value and six in the output, so both must be counted to reach the bound.
        Consumer<FlattenedValueWriter> bigValue = w -> w.addString("a", "\u0001".repeat(n));
        writeRows(values, bigValue);
        long afterBigValue = values.ramBytesUsed();
        assertThat(afterBigValue, greaterThanOrEqualTo(empty + 7L * n));
        writeRows(values, bigValue);
        assertThat(values.ramBytesUsed(), equalTo(afterBigValue));
        writeRows(values, w -> w.addLong("k", 1));
        assertThat(values.ramBytesUsed(), equalTo(afterBigValue));
    }

    public void testRamBytesUsedCoversEveryEntry() {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        // A first row whose output buffer is larger than anything the many-key row below writes.
        writeRows(writer, w -> w.addString("k", "x".repeat(100_000)));
        long oneEntry = writer.ramBytesUsed();
        Consumer<FlattenedValueWriter> many = w -> {
            for (int i = 0; i < 1000; i++) {
                w.addString("key" + i, "v".repeat(50));
            }
        };
        writeRows(writer, many);
        long manyEntries = writer.ramBytesUsed();
        // At least the value bytes of the 999 new entries, well above what the two arrays indexing them grow by.
        assertThat(manyEntries - oneEntry, greaterThanOrEqualTo(999L * 50));
        writeRows(writer, many);
        assertThat(writer.ramBytesUsed(), equalTo(manyEntries));
    }

    // k. the other readers of a flattened value

    public void testJsonResponseRendersTheValue() throws IOException {
        List<Op> row = randomBytesRow(between(1, 20));
        BytesRef json = writeBytes(w -> {
            apply(w, row);
            w.addDouble("d", 1e300);
            w.addBoolean("b", true);
            w.addNull("n");
            w.addLong("l", Long.MIN_VALUE);
        });
        assertThat(renderedInResponse(json), equalTo(json.utf8ToString()));
    }

    public void testValuesApiReturnsTheValueAsText() {
        List<Op> row = randomBytesRow(between(1, 20));
        BytesRef json = writeBytes(w -> apply(w, row));
        try (BytesRefBlock block = blockFactory.newConstantBytesRefBlockWith(json, 1)) {
            Object value = ResponseValueUtils.valueExtractorFor(DataType.FLATTENED, ZoneOffset.UTC).extract(block, 0, new BytesRef());
            assertThat(new BytesRef((String) value), equalTo(json));
        }
    }

    public void testArrowResponseCarriesTheValueAsJson() throws IOException {
        List<Op> row = randomBytesRow(between(1, 20));
        BytesRef json = writeBytes(w -> apply(w, row));
        byte[] stream;
        try (
            BytesRefBlock block = blockFactory.newConstantBytesRefBlockWith(json, 1);
            ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(DataType.FLATTENED, "f")), List.of(new Page(block)))
        ) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            while (response.isPartComplete() == false) {
                try (ReleasableBytesReference chunk = response.encodeChunk(1500, BigArrays.NON_RECYCLING_INSTANCE.bytesRefRecycler())) {
                    chunk.writeTo(bytes);
                }
            }
            stream = bytes.toByteArray();
        }
        try (
            RootAllocator allocator = new RootAllocator();
            ArrowStreamReader reader = new ArrowStreamReader(new ByteArrayInputStream(stream), allocator)
        ) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            assertTrue(reader.loadNextBatch());
            VarCharVector vector = (VarCharVector) root.getVector("f");
            assertThat(vector.getField().getMetadata().get("ARROW:extension:name"), equalTo("arrow.json"));
            BytesRef carried = new BytesRef(vector.get(0));
            assertThat(carried, equalTo(json));
            assertStrictJsonObject(carried);
        }
    }

    // helpers

    private String write(Consumer<FlattenedValueWriter> row) {
        return writeRows(new FlattenedValueWriter(), row).getFirst();
    }

    private BytesRef writeBytes(Consumer<FlattenedValueWriter> row) {
        return writeRowBytes(new FlattenedValueWriter(), row).getFirst();
    }

    @SafeVarargs
    private List<String> writeRows(FlattenedValueWriter writer, Consumer<FlattenedValueWriter>... rows) {
        List<String> result = new ArrayList<>(rows.length);
        for (BytesRef row : writeRowBytes(writer, rows)) {
            result.add(row == null ? null : row.utf8ToString());
        }
        return result;
    }

    @SafeVarargs
    private List<BytesRef> writeRowBytes(FlattenedValueWriter writer, Consumer<FlattenedValueWriter>... rows) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(rows.length)) {
            for (Consumer<FlattenedValueWriter> row : rows) {
                row.accept(writer);
                writer.finishRow(builder);
            }
            try (BytesRefBlock block = builder.build()) {
                assertThat(block.getPositionCount(), equalTo(rows.length));
                List<BytesRef> result = new ArrayList<>(rows.length);
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < rows.length; p++) {
                    if (block.isNull(p)) {
                        result.add(null);
                    } else {
                        assertThat(block.getValueCount(p), equalTo(1));
                        result.add(BytesRef.deepCopyOf(block.getBytesRef(block.getFirstValueIndex(p), scratch)));
                    }
                }
                return result;
            }
        }
    }

    private static BytesRef bytes(int... values) {
        byte[] b = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            b[i] = (byte) values[i];
        }
        return new BytesRef(b);
    }

    /** Parses {@code json} the way the response does, failing on anything but exactly one object. */
    private static void assertStrictJsonObject(BytesRef json) throws IOException {
        try (XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, new BytesArray(json))) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            parser.map();
            assertThat(parser.nextToken(), nullValue());
        }
    }

    /** Renders one flattened value through the JSON response's {@link PositionToXContent}. */
    private String renderedInResponse(BytesRef json) throws IOException {
        try (BytesRefBlock block = blockFactory.newConstantBytesRefBlockWith(json, 1)) {
            PositionToXContent position = PositionToXContent.positionToXContent(
                new ColumnInfoImpl("f", DataType.FLATTENED, null),
                block,
                ZoneOffset.UTC,
                new BytesRef()
            );
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
                builder.startArray();
                position.positionToXContent(builder, ToXContent.EMPTY_PARAMS, 0);
                builder.endArray();
                String rendered = BytesReference.bytes(builder).utf8ToString();
                assertThat(rendered, not(equalTo("[]")));
                return rendered.substring(1, rendered.length() - 1);
            }
        }
    }

    /** One add: a string value when {@code value} is set, otherwise a long. */
    private record Op(byte[] key, byte[] value, long number) {}

    private static List<Op> randomBytesRow(int size) {
        List<Op> row = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            row.add(new Op(randomIllFormedBytes(), randomBoolean() ? randomIllFormedBytes() : null, randomLong()));
        }
        return row;
    }

    /** Random bytes biased towards UTF-8 lead and continuation bytes, so most are ill-formed in some way. */
    private static byte[] randomIllFormedBytes() {
        byte[] b = new byte[between(0, 12)];
        for (int i = 0; i < b.length; i++) {
            b[i] = (byte) switch (between(0, 3)) {
                case 0 -> between(0x20, 0x7E);
                case 1 -> between(0x80, 0xBF);
                case 2 -> between(0xC0, 0xF7);
                default -> between(0, 0xFF);
            };
        }
        return b;
    }

    private static boolean hasEncodedSurrogate(byte[] b) {
        if (b == null) {
            return false;
        }
        for (int i = 0; i + 1 < b.length; i++) {
            if ((b[i] & 0xFF) == 0xED && (b[i + 1] & 0xFF) >= 0xA0 && (b[i + 1] & 0xFF) <= 0xBF) {
                return true;
            }
        }
        return false;
    }

    private static void apply(FlattenedValueWriter w, List<Op> row) {
        for (Op op : row) {
            if (op.value == null) {
                w.addLong(new BytesRef(op.key), op.number);
            } else {
                w.addString(new BytesRef(op.key), new BytesRef(op.value));
            }
        }
    }

    /** Runs the {@code FIELD_EXTRACT} evaluator body; returns null for a null position. */
    private List<String> fieldExtract(String json, String path) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(1)) {
            FieldExtract.process(builder, new BytesRef(json), new BytesRef(path));
            try (BytesRefBlock block = builder.build()) {
                if (block.isNull(0)) {
                    return null;
                }
                List<String> values = new ArrayList<>();
                BytesRef scratch = new BytesRef();
                int first = block.getFirstValueIndex(0);
                for (int i = 0; i < block.getValueCount(0); i++) {
                    values.add(block.getBytesRef(first + i, scratch).utf8ToString());
                }
                return values;
            }
        }
    }

    private static List<String> expectedFieldExtract(List<Object> values) {
        List<String> text = new ArrayList<>();
        for (Object v : values) {
            if (v != null) {
                text.add(String.valueOf(v));
            }
        }
        return text.isEmpty() ? null : text;
    }

    private static Map<String, List<Object>> randomMap(int minKeys) {
        Map<String, List<Object>> map = new HashMap<>();
        Set<String> keys = new LinkedHashSet<>();
        int keyCount = between(minKeys, 20);
        while (keys.size() < keyCount) {
            keys.add(randomFrom("", "a.", "a.b.", "x") + randomAlphaOfLengthBetween(1, 5));
        }
        for (String key : keys) {
            List<Object> values = new ArrayList<>();
            int valueCount = between(1, 5);
            for (int i = 0; i < valueCount; i++) {
                values.add(switch (between(0, 4)) {
                    case 0 -> randomUnicodeOfLengthBetween(0, 10);
                    case 1 -> randomLong();
                    case 2 -> randomDoubleBetween(-1e10, 1e10, true);
                    case 3 -> randomBoolean();
                    default -> null;
                });
            }
            map.put(key, values);
        }
        return map;
    }

    private static void addAll(FlattenedValueWriter w, Map<String, List<Object>> map, List<String> keyOrder) {
        for (String key : keyOrder) {
            for (Object v : map.get(key)) {
                switch (v) {
                    case null -> w.addNull(key);
                    case String s -> w.addString(key, s);
                    case Long l -> w.addLong(key, l);
                    case Double d -> w.addDouble(key, d);
                    case Boolean b -> w.addBoolean(key, b);
                    default -> throw new AssertionError("unexpected value " + v);
                }
            }
        }
    }

    /** Adds every value in a random interleaving of the keys, keeping each key's values in order. */
    private static void addInterleaved(FlattenedValueWriter w, Map<String, List<Object>> map) {
        List<String> slots = new ArrayList<>();
        Map<String, Deque<Object>> pending = new LinkedHashMap<>();
        for (Map.Entry<String, List<Object>> e : map.entrySet()) {
            pending.put(e.getKey(), new ArrayDeque<>(e.getValue().size()));
            for (Object v : e.getValue()) {
                pending.get(e.getKey()).add(v == null ? NULL_MARKER : v);
                slots.add(e.getKey());
            }
        }
        Collections.shuffle(slots, random());
        for (String key : slots) {
            Object v = pending.get(key).removeFirst();
            addAll(w, Map.of(key, Collections.singletonList(v == NULL_MARKER ? null : v)), List.of(key));
        }
    }

    // ArrayDeque does not hold nulls.
    private static final Object NULL_MARKER = new Object();
}
