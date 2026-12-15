/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.geo.GeoPoint;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests for the Map-based {@link EscfEncoder#encodeToScratch(Map)} and
 * {@link EscfEncoder#encodeToScratch(Map, LeafSink)} paths.
 *
 * <p>Differential tests parse a JSON string into a {@link Map} (via {@link XContentHelper#convertToMap}),
 * encode the map via the Map path and the JSON via the bytes path, and assert that the decoded row maps are identical.
 * Supplementary tests verify {@link LeafSink} callback dispatch.
 *
 * <p>A second set of differential tests covers maps with values that parsing JSON does not yield, such as {@link Float},
 * {@link BigDecimal} and {@link Date}, which a script processor of an ingest pipeline can leave in a document. Those
 * compare the Map path with serializing the map and encoding the bytes, which is what it replaces.
 *
 * <p>The tests are in two parts. The first is what the Map path is for and is to keep doing. The second is where the row
 * of a value is what the bytes path happens to build today, which open issues are to change, and where the walk of a map
 * has to change with it.
 *
 * <p>The bytes are encoded by the direct walk of JSON where that is available, which reports to the handler that the walk
 * of a map reports to. There the two batches have to be the same bytes, not only decode to the same rows.
 */
public class EscfEncoderMapTests extends ESTestCase {

    // =======================================================================
    // Part 1: the contract. The row of a map is the row of its serialized form, for what a document is made of and for
    // the values whose serialized form is settled. A failure here means that the walk of a map is wrong.
    // =======================================================================

    // -----------------------------------------------------------------------
    // Differential: Map path ≡ bytes path for standard JSON shapes
    // -----------------------------------------------------------------------

    public void testFlatScalars() throws IOException {
        assertSameAsParsed("""
            {"i":42,"l":10000000000,"d":1.5,"s":"hello","b":true,"f":false,"n":null}""");
    }

    public void testNestedObjects() throws IOException {
        assertSameAsParsed("""
            {"user":{"name":"alice","age":30},"status":"active"}""");
    }

    public void testEmptyObject() throws IOException {
        assertSameAsParsed("""
            {"empty":{},"x":1}""");
    }

    public void testEmptyObjectDistinctFromAbsent() throws IOException {
        assertSameAsParsed("""
            {"obj":{}}""", """
            {"other":1}""");
    }

    public void testEmptyObjectAndNestedObjectAcrossDocs() throws IOException {
        assertSameAsParsed("""
            {"obj":{}}""", """
            {"obj":{"k":1}}""");
    }

    public void testFixedLongArray() throws IOException {
        assertSameAsParsed("""
            {"vals":[1,2,3,4]}""");
    }

    public void testFixedDoubleArray() throws IOException {
        assertSameAsParsed("""
            {"vals":[1.5,2.5,-3.25]}""");
    }

    public void testFixedStringArray() throws IOException {
        assertSameAsParsed("""
            {"tags":["a","bb","ccc"]}""");
    }

    public void testArrayOfObjectsGoesToUnion() throws IOException {
        assertSameAsParsed("""
            {"items":[{"x":1},{"y":"two"}]}""");
    }

    public void testHeterogeneousArrayGoesToUnion() throws IOException {
        assertSameAsParsed("""
            {"mixed":[1,"two",3.5,true]}""");
    }

    public void testExplicitNull() throws IOException {
        assertSameAsParsed("""
            {"a":null,"b":5}""");
    }

    public void testEmptyArray() throws IOException {
        assertSameAsParsed("""
            {"empty":[],"x":1}""");
    }

    public void testHeterogeneousColumnAcrossDocs() throws IOException {
        assertSameAsParsed("""
            {"a":1,"keep":true}""", """
            {"a":"text","keep":false}""", """
            {"keep":true}""");
    }

    public void testDeepNesting() throws IOException {
        assertSameAsParsed("""
            {"a":{"b":{"c":{"d":1}}}}""");
    }

    public void testEmptyDocument() throws IOException {
        assertSameAsParsed("{}");
    }

    // -----------------------------------------------------------------------
    // No-sink convenience overload
    // -----------------------------------------------------------------------

    public void testNoSinkOverload() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("k", "v");
        map.put("n", 42);
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), false)) {
            encoder.encodeToScratch(map);
            encoder.commitScratchTo(0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
                Map<String, Object> result = reconstruct(batch, 0);
                assertEquals("v", result.get("k"));
                assertEquals(42, result.get("n"));
            }
        }
    }

    // -----------------------------------------------------------------------
    // Typed LeafSink: callback dispatch per primitive type
    // -----------------------------------------------------------------------

    /**
     * Verifies that {@link EscfEncoder#encodeToScratch(Map, LeafSink)} fires the correct typed
     * callback for each primitive value type. Integer in the map yields INT, Long yields LONG,
     * an exact-float Double yields FLOAT, a non-exact-float Double yields DOUBLE.
     */
    public void testTypedSinkReceivesCallbacksForAllPrimitives() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("i", 42);                  // Integer -> INT
        map.put("l", 10_000_000_000L);     // Long -> LONG
        map.put("fval", 1.5);              // Double, exact float -> FLOAT
        map.put("dval", 1.23456789012345); // Double, not exact float -> DOUBLE
        map.put("b", true);
        map.put("s", "hello");

        Map<String, Byte> observedTypes = new LinkedHashMap<>();
        Map<String, Long> observedLongs = new LinkedHashMap<>();
        Map<String, Double> observedDoubles = new LinkedHashMap<>();

        LeafSink sink = new LeafSink() {
            @Override
            public boolean passRawText() {
                return false;
            }

            @Override
            public void onLongPrimitive(int col, String path, byte type, long val) {
                observedTypes.put(path, type);
                observedLongs.put(path, val);
            }

            @Override
            public void onDoublePrimitive(int col, String path, byte type, double val) {
                observedTypes.put(path, type);
                observedDoubles.put(path, val);
            }

            @Override
            public void onBooleanPrimitive(int col, String path, boolean val) {
                observedTypes.put(path, val ? SourceValueType.TRUE : SourceValueType.FALSE);
            }

            @Override
            public void onTextPrimitive(int col, String path, byte type, XContentString.UTF8Bytes bytes) {
                observedTypes.put(path, type);
            }
        };

        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), false)) {
            encoder.encodeToScratch(map, sink);
            encoder.commitScratchTo(0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
            }
        }

        assertEquals(SourceValueType.INT, (byte) observedTypes.get("i"));
        assertEquals(42L, (long) observedLongs.get("i"));
        assertEquals(SourceValueType.LONG, (byte) observedTypes.get("l"));
        assertEquals(10_000_000_000L, (long) observedLongs.get("l"));
        assertEquals(SourceValueType.FLOAT, (byte) observedTypes.get("fval"));
        assertEquals(1.5, observedDoubles.get("fval"), 0.0);
        assertEquals(SourceValueType.DOUBLE, (byte) observedTypes.get("dval"));
        assertEquals(1.23456789012345, observedDoubles.get("dval"), 0.0);
        assertEquals(SourceValueType.TRUE, (byte) observedTypes.get("b"));
        assertEquals(SourceValueType.STRING, (byte) observedTypes.get("s"));
    }

    // -----------------------------------------------------------------------
    // rawTextMode: values arrive as Java toString() representations
    // -----------------------------------------------------------------------

    /**
     * In rawTextMode, a map has no source bytes to supply, so
     * numeric and boolean leaves arrive as {@link Object#toString()} representations. This test
     * verifies the expected strings for common primitive types.
     */
    public void testRawTextSinkReceivesStringRepresentations() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("n", 42);      // Integer -> "42"
        map.put("d", 1.5);     // Double -> "1.5"
        map.put("b", true);    // Boolean -> "true"
        map.put("s", "hello"); // String -> "hello"

        List<String> capturedPaths = new ArrayList<>();
        List<String> capturedTexts = new ArrayList<>();

        LeafSink rawSink = new LeafSink() {
            @Override
            public boolean passRawText() {
                return true;
            }

            @Override
            public void onTextPrimitive(int col, String path, byte type, XContentString.UTF8Bytes bytes) {
                capturedPaths.add(path);
                capturedTexts.add(new String(bytes.bytes(), bytes.offset(), bytes.length(), StandardCharsets.UTF_8));
            }
        };

        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), false)) {
            encoder.encodeToScratch(map, rawSink);
            encoder.commitScratchTo(0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
            }
        }

        assertEquals(4, capturedPaths.size());
        assertEquals("42", capturedTexts.get(capturedPaths.indexOf("n")));
        assertEquals("1.5", capturedTexts.get(capturedPaths.indexOf("d")));
        assertEquals("true", capturedTexts.get(capturedPaths.indexOf("b")));
        assertEquals("hello", capturedTexts.get(capturedPaths.indexOf("s")));
    }

    // -----------------------------------------------------------------------
    // Differential: Map path ≡ serializing the map and encoding the bytes, for the values of an ingest document
    // whose serialized form is settled
    // -----------------------------------------------------------------------

    public void testShortAndByte() throws IOException {
        assertSameAsSerialized(Map.of("s", (short) 7, "b", (byte) 7));
        assertSameAsSerialized(Map.of("l", List.of((short) 7, (short) 8)));
    }

    public void testBytes() throws IOException {
        assertSameAsSerialized(Map.of("bytes", new byte[] { 1, 2, 3, 4, 5 }));
        assertSameAsSerialized(Map.of("l", List.of(new byte[] { 1, 2, 3 })));
    }

    public void testDates() throws IOException {
        assertSameAsSerialized(Map.of("d", new Date(1765000000000L)));
        assertSameAsSerialized(Map.of("d", ZonedDateTime.of(2026, 12, 3, 1, 2, 3, 4000000, ZoneOffset.UTC)));
        assertSameAsSerialized(Map.of("d", Instant.ofEpochMilli(1765000000000L)));
        assertSameAsSerialized(Map.of("l", List.of(new Date(1765000000000L))));
    }

    /**
     * A value of a type that the walk of the map does not know used to be read with the token of the value before it,
     * here as the string that {@code toString} renders for the date, without anything failing.
     */
    public void testDateAfterString() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("a", "x");
        map.put("d", new Date(1765000000000L));
        assertSameAsSerialized(map);
    }

    public void testZonedDateTimeOfAZone() throws IOException {
        assertSameAsSerialized(Map.of("d", ZonedDateTime.of(2026, 12, 3, 1, 2, 3, 4, ZoneId.of("Europe/Zurich"))));
        assertSameAsSerialized(Map.of("d", ZonedDateTime.of(2026, 12, 3, 1, 2, 3, 0, ZoneOffset.ofHours(-7))));
    }

    /** A parser of bytes reports a whole number that fits an int as one, which the elements of a list record. */
    public void testLongThatFitsAnInt() throws IOException {
        assertSameAsSerialized(Map.of("l", 1L));
        assertSameAsSerialized(Map.of("l", List.of(1L, 10000000000L)));
        assertSameAsSerialized(Map.of("l", List.of(Map.of("k", 1L))));
        assertSameAsSerialized(Map.of("l", List.of(List.of(1L))));
    }

    public void testPrimitiveArrays() throws IOException {
        assertSameAsSerialized(Map.of("l", new long[] { 1, 10000000000L }));
        assertSameAsSerialized(Map.of("s", new short[] { 1, 2 }));
        assertSameAsSerialized(Map.of("b", new boolean[] { true, false }));
    }

    public void testSet() throws IOException {
        assertSameAsSerialized(Map.of("s", new LinkedHashSet<>(List.of("a", "b"))));
    }

    public void testJavaArrays() throws IOException {
        assertSameAsSerialized(Map.of("s", new String[] { "a", "b" }));
        assertSameAsSerialized(Map.of("s", new int[] { 1, 2 }));
        assertSameAsSerialized(Map.of("s", new double[] { 1.5, 2.25 }));
        assertSameAsSerialized(Map.of("s", new Object[] { 1, "b" }));
    }

    public void testDoubles() throws IOException {
        assertSameAsSerialized(Map.of("a", 1.0, "b", 1e30, "c", 1.0E-5, "d", 100.0, "e", 123456789.125));
        assertSameAsSerialized(Map.of("l", List.of(1.0, 1e30, 1.0E-5, 100.0)));
    }

    public void testLoneSurrogate() throws IOException {
        assertSameAsSerialized(Map.of("s", "a\uD800b", "l", List.of("\uDC00")));
    }

    public void testRandomMaps() throws IOException {
        assertSameAsSerialized(randomList(1, 20, () -> randomMap(0)));
    }

    // -----------------------------------------------------------------------
    // Which maps are walked and which are serialized
    // -----------------------------------------------------------------------

    /**
     * The values that a document of an ingest pipeline can hold are walked, so that the tests of this class that compare
     * the Map path with the serialized map do not pass because the map was serialized on both sides.
     */
    public void testIngestValuesAreWalked() {
        for (Object value : new Object[] {
            "a",
            1,
            10000000000L,
            1.5,
            Double.NaN,
            true,
            1.5f,
            Float.NaN,
            (short) 7,
            (byte) 7,
            BigInteger.valueOf(42),
            new BigInteger("99999999999999999999999999999"),
            new BigDecimal("42"),
            new BigDecimal("3.141592653589793238"),
            new Date(0),
            ZonedDateTime.of(2026, 12, 3, 1, 2, 3, 4000000, ZoneId.of("Europe/Zurich")),
            new byte[] { 1, 2 },
            new LinkedHashSet<>(List.of("a")),
            new String[] { "a" },
            new Object[] { 1, 1.5f },
            new int[] { 1 },
            new long[] { 1 },
            new double[] { 1.5 },
            new float[] { 1.5f },
            new short[] { 1 },
            new boolean[] { true } }) {
            walk(Map.of("v", value));
            walk(Map.of("o", Map.of("l", List.of(1, value, Map.of("v", value)))));
        }
        Map<String, Object> withNull = new LinkedHashMap<>();
        withNull.put("n", null);
        withNull.put("l", Arrays.asList(1, null));
        walk(withNull);
    }

    /** Values of other types, which a script can still put in a document, send the map to be serialized. */
    public void testOtherValuesAreNotWalked() {
        for (Object value : new Object[] {
            Instant.ofEpochMilli(0),
            'c',
            XContentType.JSON,
            new GeoPoint(1.5, 2.5),
            new java.sql.Timestamp(0),
            new BigDecimal("1E+400"),
            new char[] { 'a' },
            PathUtils.get("a", "b"),
            Map.of(1, "a key that is not a string") }) {
            expectThrows(EscfMapWalker.UnsupportedValueException.class, () -> walk(Map.of("v", value)));
            expectThrows(
                EscfMapWalker.UnsupportedValueException.class,
                () -> walk(Map.of("o", Map.of("l", List.of(1, value, Map.of("v", value)))))
            );
        }
    }

    /** A map that is not walked leaves nothing behind of the row that the walk had begun, nor of its arrays. */
    public void testNotWalkedAfterValuesWereWritten() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("a", "x");
        map.put("l", List.of(1, List.of("s", Map.of("k", List.of(2, Instant.ofEpochMilli(0))))));
        map.put("z", 1.5f);
        assertSameAsSerialized(List.of(Map.of("a", 1), map, Map.of("l", List.of("s", 2)), map));
    }

    /**
     * The leaves that a sink was told of before the walk met a value that it does not know are taken back, and the parse
     * of the serialized map tells it of each once.
     */
    public void testNotWalkedAfterLeavesWereReported() throws IOException {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("s", "x");
        map.put("n", 42);
        map.put("d", 1.5);
        map.put("b", true);
        map.put("o", Map.of("k", "v"));
        map.put("l", List.of(1, 2, 3));
        map.put("last", Instant.ofEpochMilli(0));
        BytesReference bytes = serialized(map);
        for (boolean allowSimd : new boolean[] { true, false }) {
            for (boolean rawText : new boolean[] { false, true }) {
                RecordingSink mapSink = new RecordingSink(rawText);
                RecordingSink bytesSink = new RecordingSink(rawText);
                Recycler<BytesRef> recycler = newRecycler();
                try (
                    EscfEncoder mapEncoder = new EscfEncoder(recycler, allowSimd);
                    EscfEncoder bytesEncoder = new EscfEncoder(recycler, allowSimd)
                ) {
                    mapEncoder.encodeToScratch(map, mapSink);
                    mapEncoder.commitScratchTo(0);
                    bytesEncoder.parseToScratch(bytes, XContentType.JSON, bytesSink);
                    bytesEncoder.commitScratchTo(0);
                    // the map is serialized, so the two rows are of the same parser, whichever it is
                    assertSameBatches(mapEncoder, bytesEncoder, true);
                }
                assertEquals(1, mapSink.resets);
                assertEquals(0, bytesSink.resets);
                assertEquals(bytesSink.leaves, mapSink.leaves);
                List<String> paths = mapSink.leaves.stream().map(leaf -> leaf.substring(0, leaf.indexOf('='))).toList();
                assertEquals("each leaf once: " + mapSink.leaves, Set.copyOf(paths).size(), paths.size());
                assertTrue(mapSink.leaves.toString(), paths.containsAll(List.of("s", "n", "d", "b", "o.k", "l", "last")));
            }
        }
    }

    /**
     * A sink may throw to abandon a document, which the walk lets through as the parse of the bytes does. The walk leaves
     * the sink reset, where the parse of the bytes leaves it with what it was told of again before it threw again. The
     * encoder holds nothing of the row of that document: the documents after it are encoded as they are by an encoder of
     * bytes that met the same. No sink is told of what is inside an array, so the one here cannot throw from inside one.
     */
    public void testSinkThatThrows() throws IOException {
        Map<String, Object> bad = new LinkedHashMap<>();
        bad.put("s", "x");
        bad.put("o", Map.of("k", 1));
        bad.put("l", List.of(1, List.of("a", Map.of("boom", 2, "after", 3))));
        bad.put("boom", "top");
        bad.put("z", 1.5);
        Map<String, Object> good = new LinkedHashMap<>();
        good.put("s", "y");
        good.put("l", List.of(4, 5));
        good.put("z", 2.5);
        for (boolean allowSimd : new boolean[] { true, false }) {
            for (boolean rawText : new boolean[] { false, true }) {
                Recycler<BytesRef> recycler = newRecycler();
                try (
                    EscfEncoder mapEncoder = new EscfEncoder(recycler, allowSimd);
                    EscfEncoder bytesEncoder = new EscfEncoder(recycler, allowSimd)
                ) {
                    for (Map<String, Object> map : List.of(good, bad, good, bad)) {
                        RecordingSink mapSink = new RecordingSink(rawText, "boom");
                        RecordingSink bytesSink = new RecordingSink(rawText, "boom");
                        BytesReference bytes = serialized(map);
                        if (map == bad) {
                            Exception e = expectThrows(IllegalStateException.class, () -> mapEncoder.encodeToScratch(map, mapSink));
                            assertEquals("sink abandons the document", e.getMessage());
                            assertEquals(1, mapSink.resets);
                            assertEquals(List.of(), mapSink.leaves);
                            expectThrows(
                                IllegalStateException.class,
                                () -> bytesEncoder.parseToScratch(bytes, XContentType.JSON, bytesSink)
                            );
                        } else {
                            mapEncoder.encodeToScratch(map, mapSink);
                            mapEncoder.commitScratchTo(0);
                            bytesEncoder.parseToScratch(bytes, XContentType.JSON, bytesSink);
                            bytesEncoder.commitScratchTo(0);
                            assertEquals(bytesSink.leaves, mapSink.leaves);
                        }
                    }
                    assertSameBatches(mapEncoder, bytesEncoder, allowSimd);
                }
            }
        }
    }

    /** A name with an unpaired surrogate is serialized as an escape that no parser takes, so such a document is not encoded. */
    public void testFieldNameWithUnpairedSurrogate() throws IOException {
        List<Map<String, Object>> maps = List.of(
            Map.of("\uD800", 1),
            Map.of("a\uDC00b", "v"),
            Map.of("\uDBFFx", 1),
            Map.of("\uDC00\uD800", 1),
            Map.of("o", Map.of("\uD800", 1)),
            Map.of("l", List.of(Map.of("\uD83D\uDE00\uD800", 1))),
            Map.of("\uD800", Map.of()),
            Map.of("\uD800", List.of()),
            Map.of("set", Set.of(Map.of("\uD800", 1))),
            Map.of("array", new Object[] { Map.of("\uD800", 1) })
        );
        for (Map<String, Object> map : maps) {
            expectThrows(EscfMapWalker.UnsupportedValueException.class, () -> walk(map));
            BytesReference bytes = serialized(map);
            for (boolean allowSimd : new boolean[] { true, false }) {
                try (EscfEncoder encoder = new EscfEncoder(newRecycler(), allowSimd)) {
                    expectThrows(XContentParseException.class, () -> encoder.parseToScratch(bytes, XContentType.JSON));
                    expectThrows(XContentParseException.class, () -> encoder.encodeToScratch(map));
                }
            }
        }
        // a pair is a character like any other
        walk(Map.of("\uD83D\uDE00", 1));
        assertSameAsSerialized(Map.of("\uD83D\uDE00", 1, "o", Map.of("a\uD83D\uDE00b", List.of(Map.of("\uD83D\uDE00", "v")))));
    }

    /**
     * The builder fails to write a document that is nested too deep, so the walk stops where it does. Finds that depth by
     * serializing, for objects, for arrays and for the two mixed, with something empty or not at the bottom.
     */
    public void testNestedTooDeep() throws IOException {
        for (int shape = 0; shape < 6; shape++) {
            boolean walkedAtSomeDepth = false;
            boolean notWalkedAtSomeDepth = false;
            for (int levels = 990; levels <= 1010; levels++) {
                Map<String, Object> map = nested(shape, levels);
                boolean serializes;
                try {
                    serialized(map);
                    serializes = true;
                } catch (IOException | RuntimeException e) {
                    serializes = false;
                }
                if (serializes) {
                    walk(map);
                    assertSameAsSerialized(map);
                    walkedAtSomeDepth = true;
                } else {
                    expectThrows(EscfMapWalker.UnsupportedValueException.class, () -> walk(map));
                    assertFailsAsSerializing(map);
                    notWalkedAtSomeDepth = true;
                }
            }
            assertTrue("shape " + shape, walkedAtSomeDepth && notWalkedAtSomeDepth);
        }
    }

    /** A map that contains itself is one that is nested too deep, and fails as serializing it does, not with a stack that is spent. */
    public void testMapThatContainsItself() {
        Map<String, Object> inMap = new LinkedHashMap<>();
        inMap.put("a", 1);
        inMap.put("self", inMap);
        List<Object> list = new ArrayList<>();
        list.add(list);
        Map<String, Object> inListOfMap = new LinkedHashMap<>();
        inListOfMap.put("l", List.of(1, inListOfMap));
        for (Map<String, Object> map : List.of(inMap, Map.<String, Object>of("l", list), inListOfMap)) {
            expectThrows(EscfMapWalker.UnsupportedValueException.class, () -> walk(map));
            assertFailsAsSerializing(map);
        }
    }

    /** The builder does not write a {@code Character}, so a document with one cannot be serialized, and is not encoded either. */
    public void testCharacterIsRejected() throws IOException {
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), false)) {
            Exception e = expectThrows(IllegalArgumentException.class, () -> encoder.encodeToScratch(Map.of("c", 'x')));
            assertEquals("cannot write xcontent for unknown value of type class java.lang.Character", e.getMessage());
        }
    }

    public void testEnum() throws IOException {
        assertSameAsSerialized(Map.of("e", XContentType.JSON));
    }

    public void testToXContentValue() throws IOException {
        assertSameAsSerialized(Map.of("g", new GeoPoint(1.5, 2.5)));
    }

    // =======================================================================
    // Part 2: inherited behavior. These are differential tests too, and some also state the row that the bytes path
    // builds today, which is not settled: the issues named below are about changing it. A test that fails here once the
    // bytes path has changed means that EscfMapWalker, which has its own copy of what that path does with these values,
    // is to follow; a row that is stated in the test is then to be changed with it.
    // =======================================================================

    /**
     * A whole number past a long is kept as a string, so the source of the document reads it back in quotes, which is a
     * known difference from indexing without a batch. One that fits a long is a number, whatever its Java type.
     */
    public void testBigInteger() throws IOException {
        assertSameAsSerialized(Map.of("bi", new BigInteger("99999999999999999999999999999")));
        assertSameAsSerialized(Map.of("bi", BigInteger.valueOf(42)));
        assertSameAsSerialized(Map.of("l", List.of(new BigInteger("99999999999999999999999999999"))));

        assertEquals("""
            {"bi":"99999999999999999999999999999"}""", rendered(Map.of("bi", new BigInteger("99999999999999999999999999999"))));
        assertEquals("""
            {"bi":42}""", rendered(Map.of("bi", BigInteger.valueOf(42))));
        assertEquals("""
            {"l":["99999999999999999999999999999"]}""", rendered(Map.of("l", List.of(new BigInteger("99999999999999999999999999999")))));
    }

    /**
     * A number with a fraction is the double nearest to it. On its own, and as the element of an array of a field, it
     * also keeps how it was spelled, so that the source of the document reads back with the digits that were sent. As the
     * element of an array in an array it does not yet, nor in an object in an array.
     */
    public void testBigDecimal() throws IOException {
        assertSameAsSerialized(Map.of("bd", new BigDecimal("3.141592653589793238")));
        assertSameAsSerialized(Map.of("bd", new BigDecimal("1.5")));
        assertSameAsSerialized(Map.of("l", List.of(new BigDecimal("3.141592653589793238"))));

        assertEquals("""
            {"bd":3.141592653589793238}""", rendered(Map.of("bd", new BigDecimal("3.141592653589793238"))));
        assertEquals("""
            {"l":[3.141592653589793238]}""", rendered(Map.of("l", List.of(new BigDecimal("3.141592653589793238")))));
        assertEquals("""
            {"l":[[3.141592653589793]]}""", rendered(Map.of("l", List.of(List.of(new BigDecimal("3.141592653589793238"))))));
        assertEquals("""
            {"l":[{"bd":3.141592653589793}]}""", rendered(Map.of("l", List.of(Map.of("bd", new BigDecimal("3.141592653589793238"))))));
    }

    /** As {@link #testBigDecimal}, for the spellings that a {@code BigDecimal} renders, on its own and in arrays. */
    public void testBigDecimalSpellings() throws IOException {
        for (String digits : new String[] { "1E+3", "1.50", "0.000001", "1E-7", "-0.0", "123456789012345678901234567890.5", "100" }) {
            assertSameAsSerialized(Map.of("bd", new BigDecimal(digits), "l", List.of(new BigDecimal(digits))));
        }
        assertSameAsSerialized(Map.of("l", List.of(Map.of("bd", new BigDecimal("3.141592653589793238")))));
        assertSameAsSerialized(Map.of("l", List.of(List.of(new BigDecimal("3.141592653589793238"), new BigDecimal("1.50")))));
    }

    /**
     * A float is the double that its text is parsed as, not the double that it widens to, which is what a request in JSON
     * gets. Whether a value that is mapped as a float should go through a double at all is
     * https://github.com/elastic/elasticsearch/issues/165790.
     */
    public void testFloat() throws IOException {
        assertSameAsSerialized(Map.of("f", 0.1f));
        assertSameAsSerialized(Map.of("l", List.of(0.1f, 0.2f)));
        assertEquals("""
            {"f":0.1}""", rendered(Map.of("f", 0.1f)));
        assertEquals("""
            {"l":[0.1,0.2]}""", rendered(Map.of("l", List.of(0.1f, 0.2f))));
        assertSameAsSerialized(Map.of("a", new float[] { 0.1f, 1.5f }));
    }

    /** As {@link #testFloat}, for the spellings that a {@code Float} renders, on its own and in arrays. */
    public void testFloatSpellings() throws IOException {
        for (float f : new float[] { 1.0E10f, 1.0E-5f, 16777216f, 3.4028235E38f, 1.4E-45f, -0.0f, 100f, 0.3f }) {
            assertSameAsSerialized(Map.of("f", f, "l", List.of(f), "o", List.of(Map.of("f", f))));
        }
    }

    /**
     * JSON cannot carry a non-finite double, which is serialized as a string; the row of the map holds that string too. A
     * request in CBOR or SMILE can carry one, and its row holds the double, so this is what a request in JSON gets only.
     */
    public void testNonFiniteDouble() throws IOException {
        assertSameAsSerialized(Map.of("nan", Double.NaN, "inf", Double.POSITIVE_INFINITY, "ninf", Double.NEGATIVE_INFINITY));
        assertSameAsSerialized(Map.of("l", List.of(1.5, Double.NaN)));
        assertEquals("""
            {"nan":"NaN"}""", rendered(Map.of("nan", Double.NaN)));
        assertEquals("""
            {"f":"-Infinity"}""", rendered(Map.of("f", Float.NEGATIVE_INFINITY)));
    }

    /**
     * The elements of the arrays that are parsed as floats, also the one double that only its text rounds to the right
     * float, for which the map is serialized. Which elements are parsed as floats, and how, is
     * https://github.com/elastic/elasticsearch/issues/165790.
     */
    public void testFloatElementPaths() throws IOException {
        // halfway between two floats, so that rounding it to float is not what rounding its text is
        double midpoint = ((double) 1.0f + (double) Math.nextUp(1.0f)) / 2;
        List<Map<String, Object>> maps = List.of(
            Map.of("v", List.of(0.1, 1, 2.5f, 10000000000L), "o", Map.of("v", List.of(0.1, 0.2))),
            Map.of("v", List.of(0.1, midpoint)),
            Map.of("v", new float[] { 0.1f, 0.2f }, "w", List.of(0.1))
        );
        Recycler<BytesRef> recycler = newRecycler();
        try (
            EscfEncoder mapEncoder = new EscfEncoder(recycler, true, Set.of("v", "o.v"));
            EscfEncoder bytesEncoder = new EscfEncoder(recycler, true, Set.of("v", "o.v"))
        ) {
            for (Map<String, Object> map : maps) {
                try (XContentBuilder builder = JsonXContent.contentBuilder()) {
                    builder.map(map, false);
                    bytesEncoder.addDocument(BytesReference.bytes(builder), XContentType.JSON, 0);
                }
                mapEncoder.encodeToScratch(map);
                mapEncoder.commitScratchTo(0);
            }
            try (EscfBatch mapBatch = mapEncoder.buildPartition(0); EscfBatch bytesBatch = bytesEncoder.buildPartition(0)) {
                for (int i = 0; i < maps.size(); i++) {
                    assertEquals("row " + i, reconstruct(bytesBatch, i), reconstruct(mapBatch, i));
                }
            }
        }
    }

    /** Walks {@code map} on its own, without the fallback of the encoder. */
    private static void walk(Map<String, Object> map) {
        try (EscfBatchBuilder backend = new EscfBatchBuilder(newRecycler())) {
            EscfRowBuffer row = backend.beginRow();
            EscfMapWalker.walk(map, new EscfDocumentHandler(row, backend, LeafSink.NO_OP, false, new StringBuilder()), false);
            row.finishRow();
        }
    }

    private static Map<String, Object> randomMap(int depth) {
        Map<String, Object> map = new LinkedHashMap<>();
        int fields = between(0, 6);
        for (int i = 0; i < fields; i++) {
            // few names, so that the documents of a batch share columns and disagree on their types
            map.put("f" + between(0, 8), randomValue(depth));
        }
        return map;
    }

    private static Object randomValue(int depth) {
        return switch (between(0, depth < 3 ? 20 : 17)) {
            case 0 -> randomAlphaOfLengthBetween(0, 10);
            case 1 -> randomInt();
            case 2 -> randomLong();
            case 3 -> randomDouble();
            case 4 -> randomBoolean();
            case 5 -> null;
            case 6 -> randomFloat();
            case 8 -> randomByte();
            case 9 -> new BigDecimal(randomLong() + "." + between(0, 999999));
            case 10 -> new BigInteger(Long.toString(randomLong())).multiply(BigInteger.valueOf(between(1, 1000)));
            case 11 -> randomByteArrayOfLength(between(0, 8));
            case 12 -> new Date(randomLongBetween(0, 4102444800000L));
            case 13 -> Instant.ofEpochMilli(randomLongBetween(0, 4102444800000L));
            case 14 -> randomFrom(XContentType.values());
            case 15 -> ZonedDateTime.ofInstant(Instant.ofEpochMilli(randomLongBetween(0, 4102444800000L)), randomZone());
            case 7 -> randomBoolean() ? randomShort() : (Object) (long) between(-100, 100);
            case 16 -> new float[] { randomFloat(), between(-100, 100) / 4f };
            case 17 -> new BigDecimal(BigInteger.valueOf(randomLong()), between(-20, 20));
            case 18 -> randomMap(depth + 1);
            case 19 -> randomList(0, 4, () -> randomValue(depth + 1));
            case 20 -> new LinkedHashSet<>(randomList(0, 4, () -> randomAlphaOfLength(3)));
            default -> throw new AssertionError();
        };
    }

    /**
     * Serializes each map as the ingest service does once the pipelines of a document are done, encodes the maps via the Map
     * path and the bytes via the bytes path, and asserts that every row's decoded source map is identical.
     */
    private static void assertSameAsSerialized(Map<String, Object> map) throws IOException {
        assertSameAsSerialized(List.of(map));
    }

    /** As {@link #assertSameAsSerialized(Map)}, with the maps as the documents of one batch. */
    private static void assertSameAsSerialized(List<Map<String, Object>> maps) throws IOException {
        List<BytesReference> sources = new ArrayList<>(maps.size());
        for (Map<String, Object> map : maps) {
            sources.add(serialized(map));
        }
        assertSameBatch(maps, sources);
    }

    /**
     * A document of {@code levels} objects or arrays, one in the other, below the document itself. By {@code shape}: all
     * objects, all arrays, or the two in turn, each with a number or with something empty at the bottom.
     */
    private static Map<String, Object> nested(int shape, int levels) {
        final boolean emptyAtTheBottom = shape % 2 == 1;
        Object value = emptyAtTheBottom ? null : (Object) 1;
        for (int level = levels; level >= 1; level--) {
            final boolean object = switch (shape / 2) {
                case 0 -> true;
                case 1 -> false;
                case 2 -> level % 2 == 0;
                default -> throw new AssertionError(shape);
            };
            if (value == null) {
                value = object ? Map.of() : List.of();
            } else {
                value = object ? Map.of("k", value) : List.of(value);
            }
        }
        return Map.of("top", value);
    }

    /** Asserts that encoding {@code map} fails with what serializing it fails with, and that the encoder is of use after it. */
    private static void assertFailsAsSerializing(Map<String, Object> map) {
        Exception expected = expectThrows(Exception.class, () -> serialized(map));
        for (boolean allowSimd : new boolean[] { true, false }) {
            try (EscfEncoder encoder = new EscfEncoder(newRecycler(), allowSimd)) {
                Exception e = expectThrows(expected.getClass(), () -> encoder.encodeToScratch(map));
                assertEquals(expected.getMessage(), e.getMessage());
                encoder.encodeToScratch(Map.of("a", 1));
                encoder.commitScratchTo(0);
                try (EscfBatch batch = encoder.buildPartition(0)) {
                    assertEquals(Map.of("a", 1), reconstruct(batch, 0));
                }
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }
    }

    private static BytesReference serialized(Map<String, Object> map) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.map(map, false);
            return BytesReference.bytes(builder);
        }
    }

    /** A sink that keeps what it is told of a document and, as a sink has to, forgets it when it is reset. */
    private static final class RecordingSink implements LeafSink {
        private final boolean rawText;
        /** The last part of the path of the leaves to throw at, or null to throw at none. */
        private final String throwAt;
        final List<String> leaves = new ArrayList<>();
        int resets;

        RecordingSink(boolean rawText) {
            this(rawText, null);
        }

        RecordingSink(boolean rawText, String throwAt) {
            this.rawText = rawText;
            this.throwAt = throwAt;
        }

        private void leaf(String path, String value) {
            if (throwAt != null && (path.equals(throwAt) || path.endsWith("." + throwAt))) {
                throw new IllegalStateException("sink abandons the document");
            }
            leaves.add(path + "=" + value);
        }

        @Override
        public boolean passRawText() {
            return rawText;
        }

        @Override
        public void onTextPrimitive(int col, String path, byte type, XContentString.UTF8Bytes bytes) {
            leaf(path, type + ":" + new String(bytes.bytes(), bytes.offset(), bytes.length(), StandardCharsets.UTF_8));
        }

        @Override
        public void onLongPrimitive(int col, String path, byte type, long value) {
            leaf(path, type + ":" + value);
        }

        @Override
        public void onDoublePrimitive(int col, String path, byte type, double value) {
            leaf(path, type + ":" + value);
        }

        @Override
        public void onBooleanPrimitive(int col, String path, boolean value) {
            leaf(path, Boolean.toString(value));
        }

        @Override
        public void onArrayLeaf(int col, String path) {
            leaf(path, "array");
        }

        @Override
        public void reset() {
            leaves.clear();
            resets++;
        }
    }

    /**
     * Builds what each encoder holds and asserts that the batches are the same, as {@link #assertSameBatch} does.
     *
     * @param sameParser whether the rows of the two are reported by the same code, so that the batches are the same bytes
     */
    private static void assertSameBatches(EscfEncoder mapEncoder, EscfEncoder bytesEncoder, boolean sameParser) throws IOException {
        try (EscfBatch mapBatch = mapEncoder.buildPartition(0); EscfBatch bytesBatch = bytesEncoder.buildPartition(0)) {
            assertEquals(bytesBatch.docCount(), mapBatch.docCount());
            for (int i = 0; i < bytesBatch.docCount(); i++) {
                assertEquals("row " + i, reconstruct(bytesBatch, i), reconstruct(mapBatch, i));
            }
            if (sameParser && EscfEncoder.isSimdEnabled()) {
                assertEquals(bytesBatch.data(), mapBatch.data());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /**
     * Parses each JSON string into a {@link Map}, encodes the maps via the Map path and the strings via the bytes path,
     * and asserts that every row's decoded source map is identical.
     */
    private static void assertSameAsParsed(String... jsonDocs) throws IOException {
        List<Map<String, Object>> maps = new ArrayList<>(jsonDocs.length);
        List<BytesReference> sources = new ArrayList<>(jsonDocs.length);
        for (String json : jsonDocs) {
            maps.add(asMap(json));
            sources.add(new BytesArray(json));
        }
        assertSameBatch(maps, sources);
    }

    private static void assertSameBatch(List<Map<String, Object>> maps, List<BytesReference> sources) throws IOException {
        Recycler<BytesRef> recycler = newRecycler();
        // Both take the direct walk of JSON where there is one: the map encoder for the maps that it has to serialize.
        try (EscfEncoder mapEncoder = new EscfEncoder(recycler, true); EscfEncoder bytesEncoder = new EscfEncoder(recycler, true)) {
            for (int i = 0; i < maps.size(); i++) {
                bytesEncoder.addDocument(sources.get(i), XContentType.JSON, 0);
                mapEncoder.encodeToScratch(maps.get(i));
                mapEncoder.commitScratchTo(0);
            }
            try (EscfBatch mapBatch = mapEncoder.buildPartition(0); EscfBatch bytesBatch = bytesEncoder.buildPartition(0)) {
                assertEquals(bytesBatch.docCount(), mapBatch.docCount());
                for (int i = 0; i < bytesBatch.docCount(); i++) {
                    assertEquals("row " + i, reconstruct(bytesBatch, i), reconstruct(mapBatch, i));
                }
                if (EscfEncoder.isSimdEnabled()) {
                    // The decoded rows could agree while the columns do not, as a double and the text of it do. Without the
                    // direct walk the bytes go through another parser, which lays some arrays out in another way.
                    assertEquals(bytesBatch.data(), mapBatch.data());
                }
            }
        }
    }

    private static Map<String, Object> reconstruct(EscfBatch batch, int row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(batch.rowCursor().advanceTo(row), batch.schema(), builder);
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        }
    }

    /** The source that the row of {@code map} is rendered as, which is what a document that is indexed from it stores. */
    private static String rendered(Map<String, Object> map) throws IOException {
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), false)) {
            encoder.encodeToScratch(map);
            encoder.commitScratchTo(0);
            try (EscfBatch batch = encoder.buildPartition(0); XContentBuilder builder = JsonXContent.contentBuilder()) {
                SourceRowToXContent.writeRow(batch.rowCursor().advanceTo(0), batch.schema(), builder);
                return BytesReference.bytes(builder).utf8ToString();
            }
        }
    }

    private static Map<String, Object> asMap(String json) {
        // ordered, so that the columns of the map are met in the order of the JSON and the batches are the same bytes
        return XContentHelper.convertToMap(new BytesArray(json), true, XContentType.JSON).v2();
    }

    private static Recycler<BytesRef> newRecycler() {
        return new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
    }
}
