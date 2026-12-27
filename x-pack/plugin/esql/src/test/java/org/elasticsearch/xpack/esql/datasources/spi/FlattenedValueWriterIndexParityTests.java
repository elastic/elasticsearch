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
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;

/**
 * Pins where {@link FlattenedValueWriter} matches what the index produces for a {@code flattened}
 * field with {@code preserve_leaf_arrays: exact} loaded from {@code _source}, and where it does not.
 */
public class FlattenedValueWriterIndexParityTests extends MapperServiceTestCase {

    private final CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();

    @After
    public void assertBreakerReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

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
                "{\"a.b\":[\"y\",\"x\",\"y\",null],\"a.c\":\"dotted\",\"a.z\":\"deep\",\"n\":null,"
                    + "\"one\":\"solo\",\"s\":\"q\\\"b\\\\c\\u0001é😀\"}"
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

    private String write(Consumer<FlattenedValueWriter> row) {
        FlattenedValueWriter writer = new FlattenedValueWriter();
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(1)) {
            row.accept(writer);
            writer.finishRow(builder);
            try (BytesRefBlock block = builder.build()) {
                return block.isNull(0) ? null : block.getBytesRef(0, new BytesRef()).utf8ToString();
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
