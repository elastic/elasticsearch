/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonParseException;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.hamcrest.Matchers;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Pins {@link NdJsonPageDecoder}'s identity-keyed field-name cache: a probe on
 * {@code children.get(fieldName)} (HashMap fallback) must happen at most once per unique field
 * name, regardless of how many records carry it. Jackson's {@link
 * com.fasterxml.jackson.core.sym.ByteQuadsCanonicalizer} returns stable {@code String} instances
 * for repeat names (within one parser's lifetime — which spans every page this decoder emits),
 * so the cache makes the unprojected-field tax flat-per-name rather than per-record.
 * <p>
 * This is the residual the original 105-column ClickBench profile attributed to {@code
 * HashMap.getNode} on the decoder's side; the Jackson-side name tokenisation cost
 * ({@code parseMediumName2}/{@code findName}) is irreducible at the public API surface and is
 * not what this change targets.
 */
public class NdJsonPageDecoderFieldNameCacheTests extends ESTestCase {

    private static final int COLUMNS = 4;
    private static final int ROWS = 32;

    private static final List<DatasetField> SCHEMA = List.of(
        NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false),
        NdJsonSchemaInferrer.attribute("name", DataType.KEYWORD, false),
        NdJsonSchemaInferrer.attribute("age", DataType.INTEGER, false),
        NdJsonSchemaInferrer.attribute("active", DataType.BOOLEAN, false)
    );

    /** Narrow projection: 1 of 4 fields. The other 3 must be probed at most once. */
    private static final List<String> NARROW_PROJECTION = List.of("id");

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * After the decoder has seen a name once, every subsequent record paying that same name must
     * be served from the identity cache. With {@value #COLUMNS} columns the HashMap-fallback
     * counter must equal exactly {@value #COLUMNS} after all {@value #ROWS} rows decode (one
     * probe per unique name on the first record, zero on every record after).
     */
    public void testNarrowProjectionCachesFieldNamesAcrossRecords() throws IOException {
        byte[] ndjson = fixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null, // DateFormatter
                SCHEMA,
                NARROW_PROJECTION,
                ROWS + 1,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(ROWS, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            // Exactly one HashMap fallback per unique field name. The other (ROWS-1) * COLUMNS
            // field-name probes must all be served from the identity cache.
            assertEquals(
                "every unique field name should be probed against the slow HashMap at most once",
                COLUMNS,
                decoder.hashMapFallbacks()
            );
        }
    }

    /**
     * Same invariant under {@link ErrorPolicy#LENIENT}: lenient decode uses the same field-name
     * loop, so the cache must do the same work. The page-build path differs (scratch row
     * builders) but {@code decodeObject} does not.
     */
    public void testLenientCachesFieldNamesAcrossRecords() throws IOException {
        byte[] ndjson = fixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null, // DateFormatter
                SCHEMA,
                NARROW_PROJECTION,
                ROWS + 1,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(ROWS, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(COLUMNS, decoder.hashMapFallbacks());
        }
    }

    /**
     * The cache must survive page boundaries: each {@code decodePage()} call shares the same
     * underlying {@link com.fasterxml.jackson.core.JsonParser} (and therefore the same
     * canonicaliser child), so the {@code String} identities seen on page 1 must match those on
     * page 2. A regression that, for example, allocates a fresh identity cache per page would
     * make the fallback counter grow linearly in the number of pages.
     */
    public void testCacheSurvivesPageBoundaries() throws IOException {
        byte[] ndjson = fixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null, // DateFormatter
                SCHEMA,
                NARROW_PROJECTION,
                4,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            int totalRows = 0;
            Page page;
            while ((page = decoder.decodePage()) != null) {
                try {
                    totalRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
            assertEquals(ROWS, totalRows);
            assertEquals(
                "the identity cache spans every page the decoder produces, so fallback count must stay at COLUMNS",
                COLUMNS,
                decoder.hashMapFallbacks()
            );
        }
    }

    /**
     * The byte-array constructor takes the same {@code decodeObject} loop as the
     * {@link java.io.InputStream}-based one, so the cache must behave identically. Pinned
     * because the streaming-parallel hot path (every chunk handed to the decoder as a bounded
     * {@code byte[]}) goes through that constructor and is the workload the optimisation
     * actually matters for.
     */
    public void testByteArrayConstructorCachesFieldNamesAcrossRecords() throws IOException {
        byte[] ndjson = fixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                ndjson,
                0,
                ndjson.length,
                null, // DateFormatter
                SCHEMA,
                NARROW_PROJECTION,
                ROWS + 1,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(ROWS, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(COLUMNS, decoder.hashMapFallbacks());
        }
    }

    /**
     * Each level of the decoder tree owns its own identity cache. With nested projection
     * {@code user.id} against records shaped {@code {"user":{"id":..,"name":..},"other":..}}
     * the root decoder probes 2 unique names ({@code user}, {@code other}) and the inner
     * {@code user} decoder probes 2 ({@code id}, {@code name}) — 4 fallbacks total, again
     * regardless of record count.
     */
    public void testNestedProjectionCachesPerSubtree() throws IOException {
        List<DatasetField> nestedSchema = List.of(
            NdJsonSchemaInferrer.attribute("user.id", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("user.name", DataType.KEYWORD, false),
            NdJsonSchemaInferrer.attribute("other", DataType.KEYWORD, false)
        );
        List<String> nestedProjection = List.of("user.id");
        byte[] ndjson = nestedFixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null, // DateFormatter
                nestedSchema,
                nestedProjection,
                ROWS + 1,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(ROWS, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            // Root: {user, other} = 2 unique. Inner "user" decoder: {id, name} = 2 unique. Total = 4.
            assertEquals(
                "each BlockDecoder level owns an independent identity cache; total fallbacks = unique names per level summed",
                4,
                decoder.hashMapFallbacks()
            );
        }
    }

    /**
     * Dynamic-key NDJSON (per-row varying field names: tenant-keyed columns, embedded event
     * ids, sparse extensions) must not grow the identity cache without bound. The cache caps at
     * {@code max(IDENTITY_CACHE_MIN_CAP, children.size() * IDENTITY_CACHE_FANOUT_MULT)} entries
     * per decoder; past the bound, new names fall through to the {@code HashMap} every
     * occurrence. Correctness must hold (the projected {@code id} column is decoded for every
     * row) and the root cache size must stay within the bound regardless of how many unique
     * unprojected names the input carries.
     */
    public void testDynamicKeyInputCapsIdentityCacheSize() throws IOException {
        int uniquePerRecordExtras = 512;
        int rows = 4;
        List<DatasetField> schema = List.of(NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false));
        List<String> projection = List.of("id");
        byte[] ndjson = dynamicKeyFixture(rows, uniquePerRecordExtras);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null, // DateFormatter
                schema,
                projection,
                rows + 1,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(rows, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            // Root schema fanout is 1 ({@code id}), so the cache bound is the floor (256). Without
            // a bound the cache would hold 1 + uniquePerRecordExtras * rows entries (~2049). The
            // cap must keep it well under that.
            int bound = Math.max(256, /* children.size() = */ 1 * 4);
            assertThat(
                "identity cache must be capped on dynamic-key inputs",
                decoder.rootIdentityCacheSize(),
                Matchers.lessThanOrEqualTo(bound)
            );
            // And the cap must actually have engaged here (more unique names than the bound).
            assertThat(
                "test fixture must produce more unique names than the cap so the bound is exercised",
                1 + uniquePerRecordExtras * rows,
                Matchers.greaterThan(bound)
            );
        }
    }

    /**
     * A projected flat dotted key that first appears after the identity cache is already full
     * must still decode: the cache is an optimisation over the {@code children} probe and the
     * segment walk, so a name it has no room for resolves the same way, just more slowly.
     */
    public void testFlatDottedKeyDecodesAfterIdentityCacheIsFull() throws IOException {
        int extras = NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP + 16;
        List<DatasetField> schema = List.of(
            NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("a.b", DataType.INTEGER, false)
        );
        var sw = new StringWriter();
        try (PrintWriter w = new PrintWriter(sw)) {
            var first = new StringBuilder().append("{\"id\":0");
            for (int e = 0; e < extras; e++) {
                first.append(",\"dyn_").append(e).append("\":").append(e);
            }
            first.append('}');
            w.println(first);
            for (int r = 1; r <= 3; r++) {
                w.format(Locale.ROOT, "{\"id\":%d,\"a.b\":%d}%n", r, r * 10);
            }
        }
        byte[] ndjson = sw.toString().getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson),
                null,
                schema,
                List.of("id", "a.b"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(4, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                IntBlock ab = page.getBlock(1);
                assertTrue(ab.isNull(0));
                for (int r = 1; r <= 3; r++) {
                    assertEquals(r, id.getInt(id.getFirstValueIndex(r)));
                    assertEquals(r * 10, ab.getInt(ab.getFirstValueIndex(r)));
                }
            } finally {
                page.releaseBlocks();
            }
            int bound = Math.max(NdJsonPageDecoder.IDENTITY_CACHE_MIN_CAP, 2 * NdJsonPageDecoder.IDENTITY_CACHE_FANOUT_MULT);
            assertThat(decoder.rootIdentityCacheSize(), Matchers.lessThanOrEqualTo(bound));
        }
    }

    public void testOrderedSlotsConsistentOrderFastPath() throws IOException {
        byte[] ndjson = fixture();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                ndjson,
                0,
                ndjson.length,
                null,
                SCHEMA,
                List.of("id", "name", "age", "active"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            int row = 0;
            BytesRef scratch = new BytesRef();
            Page page;
            while ((page = decoder.decodePage()) != null) {
                try {
                    IntBlock id = page.getBlock(0);
                    BytesRefBlock name = page.getBlock(1);
                    IntBlock age = page.getBlock(2);
                    BooleanBlock active = page.getBlock(3);
                    for (int p = 0; p < page.getPositionCount(); p++, row++) {
                        assertEquals(row, id.getInt(id.getFirstValueIndex(p)));
                        assertEquals("name-" + row, name.getBytesRef(name.getFirstValueIndex(p), scratch).utf8ToString());
                        assertEquals(20 + row, age.getInt(age.getFirstValueIndex(p)));
                        assertEquals(row % 2 == 0, active.getBoolean(active.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertEquals(ROWS, row);
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(COLUMNS, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertEquals(COLUMNS, decoder.hashMapFallbacks());
        }
    }

    public void testOrderedSlotsShuffledAndMidStreamOrderChange() throws IOException {
        String ndjson = """
            {"id":0,"name":"a","age":20,"active":true}
            {"id":1,"name":"b","age":21,"active":false}
            {"active":true,"age":22,"name":"c","id":2}
            {"name":"d","id":3,"active":false,"age":23}
            {"id":4,"name":"e","age":24,"active":true}
            """;
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                SCHEMA,
                List.of("id", "name", "age", "active"),
                16,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(5, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                IntBlock age = page.getBlock(2);
                BooleanBlock active = page.getBlock(3);
                BytesRef scratch = new BytesRef();
                String[] names = { "a", "b", "c", "d", "e" };
                for (int r = 0; r < 5; r++) {
                    assertEquals(r, id.getInt(id.getFirstValueIndex(r)));
                    assertEquals(names[r], name.getBytesRef(name.getFirstValueIndex(r), scratch).utf8ToString());
                    assertEquals(20 + r, age.getInt(age.getFirstValueIndex(r)));
                    assertEquals(r % 2 == 0, active.getBoolean(active.getFirstValueIndex(r)));
                }
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2L, decoder.orderedSlotFallbacks());
        }
    }

    public void testOrderedSlotsMissingAndExtraFields() throws IOException {
        String ndjson = """
            {"id":0,"name":"a","age":20,"active":true}
            {"id":1,"name":"b"}
            {"id":2,"age":22,"active":true}
            {"name":"d","age":23,"active":false}
            {"id":4,"name":"e","age":24,"active":true,"extra":"ignored","nested_extra":{"x":1}}
            {}
            """;
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                SCHEMA,
                List.of("id", "name", "age", "active"),
                16,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(6, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                IntBlock age = page.getBlock(2);
                BooleanBlock active = page.getBlock(3);
                BytesRef scratch = new BytesRef();

                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertEquals(1, id.getInt(id.getFirstValueIndex(1)));
                assertEquals("b", name.getBytesRef(name.getFirstValueIndex(1), scratch).utf8ToString());
                assertTrue(age.isNull(1));
                assertTrue(active.isNull(1));

                assertEquals(2, id.getInt(id.getFirstValueIndex(2)));
                assertTrue(name.isNull(2));
                assertEquals(22, age.getInt(age.getFirstValueIndex(2)));

                assertTrue(id.isNull(3));
                assertEquals("d", name.getBytesRef(name.getFirstValueIndex(3), scratch).utf8ToString());
                assertEquals(23, age.getInt(age.getFirstValueIndex(3)));

                assertEquals(4, id.getInt(id.getFirstValueIndex(4)));
                assertEquals("e", name.getBytesRef(name.getFirstValueIndex(4), scratch).utf8ToString());
                assertEquals(24, age.getInt(age.getFirstValueIndex(4)));
                assertTrue(active.getBoolean(active.getFirstValueIndex(4)));

                assertTrue(id.isNull(5));
                assertTrue(name.isNull(5));
                assertTrue(age.isNull(5));
                assertTrue(active.isNull(5));
            } finally {
                page.releaseBlocks();
            }
            // Row 1 (missing trailing) and row 5 (empty object) end at END_OBJECT without fallback;
            // rows 2, 3, and 4 hit fallback cleanly.
            assertEquals(3L, decoder.orderedSlotFallbacks());
        }
    }

    public void testOrderedSlotsEscapedFieldNames() throws IOException {
        List<DatasetField> schema = List.of(
            NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("a", DataType.KEYWORD, false),
            NdJsonSchemaInferrer.attribute("q\"k", DataType.INTEGER, false)
        );
        String ndjson = """
            {"id":0,"a":"zero","q\\"k":10}
            {"id":1,"\\u0061":"one","q\\"k":11}
            {"\\u0069d":2,"a":"two","q\\"k":12}
            {"id":3,"q\\"k":13,"\\u0061":"three"}
            """;
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                schema,
                List.of("id", "a", "q\"k"),
                16,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(4, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock a = page.getBlock(1);
                IntBlock qk = page.getBlock(2);
                BytesRef scratch = new BytesRef();
                String[] expectedA = { "zero", "one", "two", "three" };
                for (int r = 0; r < 4; r++) {
                    assertEquals(r, id.getInt(id.getFirstValueIndex(r)));
                    assertEquals(expectedA[r], a.getBytesRef(a.getFirstValueIndex(r), scratch).utf8ToString());
                    assertEquals(10 + r, qk.getInt(qk.getFirstValueIndex(r)));
                }
            } finally {
                page.releaseBlocks();
            }
            // Jackson's nextFieldName(SerializableString) matches unescaped names via its slow path when
            // they sit in the predicted slot (rows 1 and 2); only row 3 (reordered) triggers fallback.
            assertEquals(1L, decoder.orderedSlotFallbacks());
        }
    }

    public void testOrderedSlotsDuplicateKeysRejectedAfterFastPrefix() throws IOException {
        List<String> inputs = List.of(
            "{\"id\":0,\"name\":\"a\",\"age\":20,\"active\":true}\n{\"id\":1,\"name\":\"b\",\"id\":2}\n",
            "{\"id\":0,\"extra\":1,\"age\":20}\n{\"id\":1,\"extra\":2,\"extra\":3}\n",
            "{\"id\":0,\"age\":20,\"extra\":{\"x\":1}}\n{\"id\":1,\"age\":21,\"extra\":{\"x\":1,\"x\":2}}\n",
            "{\"id\":0,\"name\":\"a\",\"id\":1}\n"
        );
        for (String ndjson : inputs) {
            byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    bytes,
                    0,
                    bytes.length,
                    null,
                    SCHEMA,
                    List.of("id", "name", "age", "active"),
                    16,
                    blockFactory,
                    ErrorPolicy.STRICT,
                    "test",
                    new NdJsonReaderCounters()
                )
            ) {
                ParsingException ex = expectThrows(ParsingException.class, decoder::decodePage);
                assertThat(ex.getCause(), Matchers.instanceOf(JsonParseException.class));
                assertThat(ex.getCause().getMessage(), Matchers.containsString("Duplicate field"));
            }
        }
    }

    public void testOrderedSlotsNestedObjectsAndDottedKeys() throws IOException {
        List<DatasetField> schema = List.of(
            NdJsonSchemaInferrer.attribute("user.id", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("user.name", DataType.KEYWORD, false),
            NdJsonSchemaInferrer.attribute("other", DataType.KEYWORD, false)
        );
        String ndjson = """
            {"user":{"id":0,"name":"u0"},"other":"o0"}
            {"user":{"id":1,"name":"u1"},"other":"o1"}
            {"user":{"name":"u2","id":2},"other":"o2"}
            {"user.id":3,"user.name":"u3","other":"o3"}
            """;
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                schema,
                List.of("user.id", "user.name", "other"),
                16,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(4, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                BytesRefBlock other = page.getBlock(2);
                BytesRef scratch = new BytesRef();
                for (int r = 0; r < 4; r++) {
                    assertEquals(r, id.getInt(id.getFirstValueIndex(r)));
                    assertEquals("u" + r, name.getBytesRef(name.getFirstValueIndex(r), scratch).utf8ToString());
                    assertEquals("o" + r, other.getBytesRef(other.getFirstValueIndex(r), scratch).utf8ToString());
                }
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2L, decoder.orderedSlotFallbacks());
        }
    }

    public void testOrderedSlotsMalformedAndLenientRows() throws IOException {
        String ndjson = """
            {"id":0,"name":"a","age":20,"active":true}
            {"id":"not-an-int","name":"bad","age":21,"active":false}
            {"id":2,"name":"c","age":22,"active":true}
            {not json
            {"id":4,"name":"e","age":24,"active":true}
            """;
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                SCHEMA,
                List.of("id", "name", "age", "active"),
                16,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                counters
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(3, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertEquals(2, id.getInt(id.getFirstValueIndex(1)));
                assertEquals(4, id.getInt(id.getFirstValueIndex(2)));
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings(
                "Some rows in [test] cannot be read; skipping them",
                "row [2], column [id]: cannot read [not-an-int] as [integer]",
                "row [4]: malformed JSON"
            );
        }

        try (
            NdJsonPageDecoder strict = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                SCHEMA,
                List.of("id", "name", "age", "active"),
                16,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            expectThrows(ParsingException.class, strict::decodePage);
        }
    }

    public void testOrderedSlotsDisabledPastMaxSlots() throws IOException {
        byte[] ndjson = dynamicKeyFixture(2, NdJsonPageDecoder.MAX_ORDERED_SLOTS + 1);
        List<DatasetField> schema = List.of(NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false));
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                ndjson,
                0,
                ndjson.length,
                null,
                schema,
                List.of("id"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertEquals(1, id.getInt(id.getFirstValueIndex(1)));
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_DISABLED, decoder.rootOrderedState());
            assertEquals(0, decoder.rootOrderedSlotCount());
        }
    }

    public void testOrderedSlotsInvalidUtf8FieldNameDoesNotPublishTemplate() throws IOException {
        byte[] prefix = "{\"id\":0,\"".getBytes(StandardCharsets.UTF_8);
        byte[] invalidKey = new byte[] { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 };
        byte[] suffix = "\":1}\n{\"id\":1,\"name\":\"ok\"}\n".getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[prefix.length + invalidKey.length + suffix.length];
        System.arraycopy(prefix, 0, bytes, 0, prefix.length);
        System.arraycopy(invalidKey, 0, bytes, prefix.length, invalidKey.length);
        System.arraycopy(suffix, 0, bytes, prefix.length + invalidKey.length, suffix.length);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                SCHEMA,
                List.of("id", "name"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                BytesRef scratch = new BytesRef();
                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertTrue(name.isNull(0));
                assertEquals(1, id.getInt(id.getFirstValueIndex(1)));
                assertEquals("ok", name.getBytesRef(name.getFirstValueIndex(1), scratch).utf8ToString());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_DISABLED, decoder.rootOrderedState());
            assertEquals(0, decoder.rootOrderedSlotCount());
        }
    }

    /** Long quoted field names (both raw ASCII and escaped UTF-8) disable ordered prediction and fall back cleanly. */
    public void testOrderedTemplateCapLongQuotedFieldNameFallsBack() throws IOException {
        // (a) Long ASCII key exceeds MAX_ORDERED_TEMPLATE_BYTES during learning.
        String longKey = "k".repeat(25_000);
        String asciiNdjson = "{\"id\":0,\"" + longKey + "\":1,\"name\":\"a\"}\n{\"id\":1,\"name\":\"b\"}\n";
        byte[] asciiBytes = asciiNdjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                asciiBytes,
                0,
                asciiBytes.length,
                null,
                SCHEMA,
                List.of("id", "name"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                BytesRef scratch = new BytesRef();
                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertEquals("a", name.getBytesRef(name.getFirstValueIndex(0), scratch).utf8ToString());
                assertEquals(1, id.getInt(id.getFirstValueIndex(1)));
                assertEquals("b", name.getBytesRef(name.getFirstValueIndex(1), scratch).utf8ToString());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_DISABLED, decoder.rootOrderedState());
            assertEquals(0, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedTemplateBytes());
        }

        // (b) Control-character key passes pre-commit lower bound (12k chars), then exceeds cap once JSON-quoted (72k UTF-8 bytes).
        String escapedKey = "\\u0001".repeat(12_000);
        String escapedNdjson = "{\"id\":0,\"" + escapedKey + "\":1,\"name\":\"x\"}\n{\"id\":1,\"name\":\"y\"}\n";
        byte[] escapedBytes = escapedNdjson.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                escapedBytes,
                0,
                escapedBytes.length,
                null,
                SCHEMA,
                List.of("id", "name"),
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                BytesRefBlock name = page.getBlock(1);
                BytesRef scratch = new BytesRef();
                assertEquals(0, id.getInt(id.getFirstValueIndex(0)));
                assertEquals("x", name.getBytesRef(name.getFirstValueIndex(0), scratch).utf8ToString());
                assertEquals(1, id.getInt(id.getFirstValueIndex(1)));
                assertEquals("y", name.getBytesRef(name.getFirstValueIndex(1), scratch).utf8ToString());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_DISABLED, decoder.rootOrderedState());
            assertEquals(0, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedTemplateBytes());
        }
    }

    /** Nested branches sharing a decoder stay bounded by {@link NdJsonPageDecoder#MAX_ORDERED_TEMPLATE_BYTES}. */
    public void testOrderedTemplateCapBoundsNestedBranches() throws IOException {
        int branches = 5;
        List<DatasetField> schema = new ArrayList<>();
        List<String> projected = new ArrayList<>();
        schema.add(NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false));
        projected.add("id");
        for (int b = 0; b < branches; b++) {
            String col = "b" + b + ".v";
            schema.add(NdJsonSchemaInferrer.attribute(col, DataType.INTEGER, false));
            projected.add(col);
        }

        // Each branch has a distinct 6,000-char unprojected key (~18 KiB template each), so 5 branches exceed 64 KiB total.
        String[] branchKeys = new String[branches];
        for (int b = 0; b < branches; b++) {
            branchKeys[b] = "p" + b + "_" + "x".repeat(6_000);
        }
        StringBuilder sb = new StringBuilder();
        for (int r = 0; r < 3; r++) {
            sb.append("{\"id\":").append(r);
            for (int b = 0; b < branches; b++) {
                sb.append(",\"b").append(b).append("\":{\"v\":").append(r * 10 + b).append(",\"").append(branchKeys[b]).append("\":1}");
            }
            sb.append("}\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                schema,
                projected,
                8,
                blockFactory,
                ErrorPolicy.STRICT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(3, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                for (int r = 0; r < 3; r++) {
                    assertEquals(r, id.getInt(id.getFirstValueIndex(r)));
                    for (int b = 0; b < branches; b++) {
                        IntBlock col = page.getBlock(1 + b);
                        assertEquals(r * 10 + b, col.getInt(col.getFirstValueIndex(r)));
                    }
                }
            } finally {
                page.releaseBlocks();
            }
            long used = decoder.orderedTemplateBytes();
            assertTrue("expected used > 0, got " + used, used > 0L);
            assertTrue(
                "expected used <= " + NdJsonPageDecoder.MAX_ORDERED_TEMPLATE_BYTES + ", got " + used,
                used <= NdJsonPageDecoder.MAX_ORDERED_TEMPLATE_BYTES
            );
            int learned = 0;
            int disabled = 0;
            for (int b = 0; b < branches; b++) {
                byte state = decoder.orderedStateForPath("b" + b);
                if (state == NdJsonPageDecoder.ORDERED_LEARNED) {
                    learned++;
                } else if (state == NdJsonPageDecoder.ORDERED_DISABLED) {
                    disabled++;
                }
            }
            assertTrue("expected at least one nested branch learned, got " + learned, learned > 0);
            assertTrue("expected at least one nested branch disabled past budget, got " + disabled, disabled > 0);
        }
    }

    public void testOrderedSlotsStagingDiscardsRejectedFirstRows() throws IOException {
        // (a) Malformed tail on row 1 (framing error) discards staged template; row 2 teaches [id, age].
        byte[] malformedTail = """
            {"id":0,"name":"a"} garbage
            {"id":1,"age":21}
            {"id":2,"age":22}
            """.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                malformedTail,
                0,
                malformedTail.length,
                null,
                SCHEMA,
                List.of("id", "name", "age"),
                8,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock id = page.getBlock(0);
                assertEquals(1, id.getInt(id.getFirstValueIndex(0)));
                assertEquals(2, id.getInt(id.getFirstValueIndex(1)));
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings("Some rows in [test] cannot be read; skipping them", "row [1]: mis-framed record");
        }

        // (b) SKIP_ROW scalar coercion failure on row 1 discards staged template; row 2 teaches [id, age].
        byte[] skipRow = """
            {"id":"bad","name":"a","age":20}
            {"id":1,"age":21}
            {"id":2,"age":22}
            """.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                skipRow,
                0,
                skipRow.length,
                null,
                SCHEMA,
                List.of("id", "name", "age"),
                8,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings("Some rows in [test] cannot be read; skipping them", "row [1], column [id]: cannot read [bad] as [integer]");
        }

        // (c) Oversized row 1 discards staged template; row 2 teaches [id, age].
        int cap = 24;
        byte[] oversized = ("{\"id\":0,\"name\":\"" + "x".repeat(cap) + "\"}\n" + "{\"id\":1,\"age\":21}\n" + "{\"id\":2,\"age\":22}\n")
            .getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                oversized,
                0,
                oversized.length,
                null,
                SCHEMA,
                List.of("id", "name", "age"),
                8,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            decoder.setMaxRecordBytes(cap);
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings(
                "Some rows in [test] cannot be read; skipping them",
                "record exceeds [" + ByteSizeValue.ofBytes(cap) + "]; skipped"
            );
        }

        // (d) Wide (>256 keys) rejected row 1 with duplicate tail must NOT disable prediction.
        StringBuilder wideDup = new StringBuilder("{\"id\":0");
        for (int i = 0; i <= NdJsonPageDecoder.MAX_ORDERED_SLOTS; i++) {
            wideDup.append(",\"dyn_").append(i).append("\":").append(i);
        }
        wideDup.append(",\"dyn_0\":999}\n{\"id\":1,\"age\":21}\n{\"id\":2,\"age\":22}\n");
        byte[] wideDupBytes = wideDup.toString().getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                wideDupBytes,
                0,
                wideDupBytes.length,
                null,
                SCHEMA,
                List.of("id", "age"),
                8,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(2, decoder.rootOrderedSlotCount());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings("Some rows in [test] cannot be read; skipping them", "row [1]: duplicate field name");
        }

        // (e) Nested array of objects: element 1 succeeds, element 2 fails SKIP_ROW -> staged template discarded.
        List<DatasetField> nestedSchema = List.of(
            NdJsonSchemaInferrer.attribute("items.a", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("items.b", DataType.INTEGER, false),
            NdJsonSchemaInferrer.attribute("id", DataType.INTEGER, false)
        );
        byte[] nestedSkip = """
            {"items":[{"a":1,"b":2},{"a":"bad","b":4}],"id":0}
            {"items":[{"b":10,"a":20}],"id":1}
            {"items":[{"b":30,"a":40}],"id":2}
            """.getBytes(StandardCharsets.UTF_8);
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                nestedSkip,
                0,
                nestedSkip.length,
                null,
                nestedSchema,
                List.of("items.a", "items.b", "id"),
                8,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test",
                new NdJsonReaderCounters()
            )
        ) {
            Page page = decoder.decodePage();
            assertNotNull(page);
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock a = page.getBlock(0);
                IntBlock b = page.getBlock(1);
                IntBlock id = page.getBlock(2);
                assertEquals(20, a.getInt(a.getFirstValueIndex(0)));
                assertEquals(10, b.getInt(b.getFirstValueIndex(0)));
                assertEquals(1, id.getInt(id.getFirstValueIndex(0)));
                assertEquals(40, a.getInt(a.getFirstValueIndex(1)));
                assertEquals(30, b.getInt(b.getFirstValueIndex(1)));
                assertEquals(2, id.getInt(id.getFirstValueIndex(1)));
            } finally {
                page.releaseBlocks();
            }
            assertEquals(NdJsonPageDecoder.ORDERED_LEARNED, decoder.rootOrderedState());
            assertEquals(0L, decoder.orderedSlotFallbacks());
            assertWarnings(
                "Some rows in [test] cannot be read; skipping them",
                "row [1], column [items.a]: cannot read [bad] as [integer]"
            );
        }
    }

    // -----------------------------------------------------------------------------------------

    /** Generates {@value #ROWS} NDJSON lines with {@value #COLUMNS} fields each. */
    private static byte[] fixture() throws IOException {
        var sw = new StringWriter();
        try (PrintWriter w = new PrintWriter(sw)) {
            for (int i = 0; i < ROWS; i++) {
                w.format(
                    Locale.ROOT,
                    "{\"id\":%d,\"name\":\"name-%d\",\"age\":%d,\"active\":%s}%n",
                    i,
                    i,
                    20 + i,
                    i % 2 == 0 ? "true" : "false"
                );
            }
        }
        return sw.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Generates {@value #ROWS} NDJSON lines shaped {@code {"user":{"id":i,"name":"x-i"},"other":"y-i"}}. */
    private static byte[] nestedFixture() throws IOException {
        var sw = new StringWriter();
        try (PrintWriter w = new PrintWriter(sw)) {
            for (int i = 0; i < ROWS; i++) {
                w.format(Locale.ROOT, "{\"user\":{\"id\":%d,\"name\":\"u-%d\"},\"other\":\"o-%d\"}%n", i, i, i);
            }
        }
        return sw.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Generates {@code rows} NDJSON lines each shaped
     * {@code {"id":i,"dyn_<r>_0":...,"dyn_<r>_<extras-1>":...}}, so every record carries the
     * projected {@code id} plus a fresh batch of unique unprojected field names (no name
     * repeats across records). Exercises the identity-cache bound.
     */
    private static byte[] dynamicKeyFixture(int rows, int extrasPerRow) throws IOException {
        var sw = new StringWriter();
        try (PrintWriter w = new PrintWriter(sw)) {
            for (int r = 0; r < rows; r++) {
                var sb = new StringBuilder().append("{\"id\":").append(r);
                for (int e = 0; e < extrasPerRow; e++) {
                    sb.append(",\"dyn_").append(r).append('_').append(e).append("\":").append(e);
                }
                sb.append('}');
                w.println(sb);
            }
        }
        return sw.toString().getBytes(StandardCharsets.UTF_8);
    }
}
