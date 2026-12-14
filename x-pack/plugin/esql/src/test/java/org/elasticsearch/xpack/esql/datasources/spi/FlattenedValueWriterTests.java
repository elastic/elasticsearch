/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.BlockLoaderTestCase;
import org.elasticsearch.index.mapper.BlockLoaderTestRunner;
import org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.junit.After;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Pins the bytes {@link FlattenedValueWriter} produces, that {@code FIELD_EXTRACT} reads them
 * back, and where they match what the index produces for a {@code flattened} field with
 * {@code preserve_leaf_arrays: exact} loaded from {@code _source}.
 * Extends {@link MapperServiceTestCase} only for the index comparison.
 */
public class FlattenedValueWriterTests extends MapperServiceTestCase {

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
        Map<String, List<Object>> map = randomMap();
        List<String> keys = new ArrayList<>(map.keySet());
        String inOrder = write(w -> addAll(w, map, keys));
        Collections.shuffle(keys, random());
        String shuffled = write(w -> addAll(w, map, keys));
        assertThat(shuffled, equalTo(inOrder));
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
        assertThat(rows.get(1), equalTo("{\"k0\":-1}"));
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
        Map<String, List<Object>> map = randomMap();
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

    // h. parity with the index

    public void testMatchesIndexExactSourceForStringValues() throws IOException {
        Map<String, Object> inner = new LinkedHashMap<>();
        inner.put("z", "deep");
        inner.put("b", Arrays.asList("y", "x", "y", null));
        inner.put("e", List.of());
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("n", null);
        source.put("a", inner);
        source.put("s", "q\"b\\c\u0001é😀");
        source.put("one", List.of("solo"));
        source.put("a.c", "dotted");

        String writer = write(w -> {
            w.addNull("n");
            w.addString("a.z", "deep");
            w.addString("a.b", "y");
            w.addString("a.b", "x");
            w.addString("a.b", "y");
            w.addNull("a.b");
            w.addString("s", "q\"b\\c\u0001é😀");
            w.addString("one", "solo");
            w.addString("a.c", "dotted");
        });
        assertThat(
            writer,
            equalTo(
                "{\"a.b\":[\"y\",\"x\",\"y\",null],\"a.c\":\"dotted\",\"a.z\":\"deep\",\"n\":null,\"one\":\"solo\",\"s\":\"q\\\"b\\\\c\\u0001é😀\"}"
            )
        );
        assertThat(writer, equalTo(indexExactSource(source)));
    }

    public void testMatchesIndexExactSourceForRandomStringValues() throws IOException {
        Map<String, Object> source = randomStringSource(0);
        String writer = write(w -> walk(w, "", source));
        assertThat(writer, equalTo(indexExactSource(source)));
    }

    public void testIndexStringifiesNumbersAndBooleansWhereWriterKeepsThem() throws IOException {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("l", 5);
        source.put("b", true);
        source.put("d", 1.5);
        assertThat(indexExactSource(source), equalTo("{\"b\":\"true\",\"d\":\"1.5\",\"l\":\"5\"}"));
        assertThat(write(w -> {
            w.addLong("l", 5);
            w.addBoolean("b", true);
            w.addDouble("d", 1.5);
        }), equalTo("{\"b\":true,\"d\":1.5,\"l\":5}"));
    }

    // helpers

    private String write(Consumer<FlattenedValueWriter> row) {
        return writeRows(new FlattenedValueWriter(), row).getFirst();
    }

    @SafeVarargs
    private List<String> writeRows(FlattenedValueWriter writer, Consumer<FlattenedValueWriter>... rows) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(rows.length)) {
            for (Consumer<FlattenedValueWriter> row : rows) {
                row.accept(writer);
                writer.finishRow(builder);
            }
            try (BytesRefBlock block = builder.build()) {
                assertThat(block.getPositionCount(), equalTo(rows.length));
                List<String> result = new ArrayList<>(rows.length);
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < rows.length; p++) {
                    if (block.isNull(p)) {
                        result.add(null);
                    } else {
                        assertThat(block.getValueCount(p), equalTo(1));
                        result.add(block.getBytesRef(block.getFirstValueIndex(p), scratch).utf8ToString());
                    }
                }
                return result;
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

    private static Map<String, List<Object>> randomMap() {
        Map<String, List<Object>> map = new HashMap<>();
        Set<String> keys = new LinkedHashSet<>();
        int keyCount = between(1, 20);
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

    /** A random nested source object of strings, nulls and arrays of those, as an index document would hold. */
    private static Map<String, Object> randomStringSource(int depth) {
        Map<String, Object> map = new LinkedHashMap<>();
        Set<String> keys = new LinkedHashSet<>();
        int keyCount = between(1, 6);
        while (keys.size() < keyCount) {
            keys.add(randomAlphaOfLengthBetween(1, 4));
        }
        for (String key : keys) {
            map.put(key, switch (between(0, depth < 2 ? 3 : 2)) {
                case 0 -> randomUnicodeOfLengthBetween(0, 8);
                case 1 -> null;
                case 2 -> {
                    List<Object> list = new ArrayList<>();
                    int n = between(0, 4);
                    for (int i = 0; i < n; i++) {
                        list.add(randomBoolean() ? null : randomUnicodeOfLengthBetween(0, 8));
                    }
                    yield list;
                }
                default -> randomStringSource(depth + 1);
            });
        }
        return map;
    }

    /** Feeds a nested source object to the writer the way a reader walking nested JSON would. */
    @SuppressWarnings("unchecked")
    private static void walk(FlattenedValueWriter w, String prefix, Map<String, Object> map) {
        for (Map.Entry<String, Object> e : map.entrySet()) {
            String key = prefix + e.getKey();
            switch (e.getValue()) {
                case null -> w.addNull(key);
                case String s -> w.addString(key, s);
                case Map<?, ?> m -> walk(w, key + ".", (Map<String, Object>) m);
                case List<?> list -> {
                    for (Object item : list) {
                        if (item == null) {
                            w.addNull(key);
                        } else {
                            w.addString(key, (String) item);
                        }
                    }
                }
                default -> throw new AssertionError("unexpected value " + e.getValue());
            }
        }
    }

    /** The value the index loads from {@code _source} for a {@code flattened} field with {@code preserve_leaf_arrays: exact}. */
    private String indexExactSource(Map<String, Object> fieldValue) throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", "flattened").field("preserve_leaf_arrays", "exact"))
        );
        BlockLoaderTestRunner runner = new BlockLoaderTestRunner(
            new BlockLoaderTestCase.Params(IndexMode.STANDARD, SourceFieldMapper.Mode.STORED, FieldExtractPreference.STORED)
        );
        Object[] loaded = new Object[1];
        runner.mapperService(mapperService).breaker(breaker).fieldName("field").matcher((expected, actual) -> loaded[0] = actual);
        Map<String, Object> doc = new HashMap<>();
        doc.put("field", fieldValue);
        runner.document(doc);
        runner.run(null);
        return switch (loaded[0]) {
            case null -> null;
            case BytesRef bytes -> bytes.utf8ToString();
            default -> throw new AssertionError("unexpected loaded value " + loaded[0]);
        };
    }
}
