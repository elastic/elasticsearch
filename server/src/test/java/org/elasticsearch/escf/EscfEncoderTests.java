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
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Round-trip tests for {@link EscfEncoder}: encode JSON documents into an {@link EscfBatch}, then
 * reconstruct each row's source via {@link SourceRowToXContent} and assert it matches the original
 * (compared as parsed maps, so key order and numeric width are irrelevant). Covers scalars, nested
 * objects, fixed arrays, arrays of objects (union/inline), explicit null, absent fields, booleans, and
 * heterogeneous columns that promote to a union.
 */
public class EscfEncoderTests extends ESTestCase {

    public void testScalars() throws IOException {
        assertRoundTrip("""
            {"i":42,"l":10000000000,"d":1.5,"s":"hello","b":true,"f":false}""");
    }

    public void testNestedObjects() throws IOException {
        assertRoundTrip("""
            {"user":{"name":"alice","age":30},"status":"active"}""");
    }

    public void testEmptyObject() throws IOException {
        assertRoundTrip("""
            {"empty":{},"x":1}""");
    }

    public void testEmptyObjectDistinctFromAbsent() throws IOException {
        // doc 0 has "obj" as an empty object; doc 1 doesn't have "obj" at all. These must not collapse
        // into the same (absent) representation.
        assertRoundTrip("""
            {"obj":{}}""", """
            {"other":1}""");
    }

    public void testEmptyObjectAndNestedObjectAcrossDocs() throws IOException {
        // "obj" is an empty object in doc 0 and a real nested object (with its own subfield leaf) in doc 1.
        assertRoundTrip("""
            {"obj":{}}""", """
            {"obj":{"k":1}}""");
    }

    public void testFixedLongArray() throws IOException {
        assertRoundTrip("""
            {"vals":[1,2,3,4]}""");
    }

    public void testFixedDoubleArray() throws IOException {
        assertRoundTrip("""
            {"vals":[1.5,2.5,-3.25]}""");
    }

    public void testFixedStringArray() throws IOException {
        assertRoundTrip("""
            {"tags":["a","bb","ccc"]}""");
    }

    public void testArrayOfObjectsGoesToUnion() throws IOException {
        assertRoundTrip("""
            {"items":[{"x":1},{"y":"two"}]}""");
    }

    /** An array mixing values exact as a float with other doubles is an array of doubles on both walks, also when nested. */
    public void testMixedWidthFloatingPointArrayIsAnArrayOfDoubles() throws IOException {
        for (boolean allowSimd : simdModes()) {
            try (EscfBatch batch = encode(List.of(new BytesArray("{\"a\":[1.5,0.1],\"n\":[[1.5,0.1]]}")), allowSimd)) {
                assertEquals(EscfColumnKind.ARRAY, columnKind(batch, "a"));
                assertEquals(EscfColumnKind.DOUBLE, column(batch, "a").leafValueKind());
                ArrayReader outer = column(batch, "n").getArrayValue(0);
                assertTrue(outer.next());
                assertEquals(SourceValueType.FIXED_ARRAY, outer.type());
                ArrayReader inner = outer.nestedArray();
                assertTrue(inner.next());
                assertEquals(SourceValueType.DOUBLE, inner.type());
                assertEquals(1.5, inner.doubleValue(), 0.0);
                assertTrue(inner.next());
                assertEquals(0.1, inner.doubleValue(), 0.0);
                assertFalse(inner.next());
            }
        }
    }

    public void testHeterogeneousArrayGoesToUnion() throws IOException {
        assertRoundTrip("""
            {"mixed":[1,"two",3.5,true]}""");
    }

    public void testExplicitNull() throws IOException {
        assertRoundTrip("""
            {"a":null,"b":5}""");
    }

    public void testEmptyArray() throws IOException {
        assertRoundTrip("""
            {"empty":[],"x":1}""");
    }

    public void testHeterogeneousColumnAcrossDocs() throws IOException {
        // "a" is a long in doc 0, a string in doc 1, absent in doc 2 -> promotes to a union column.
        assertRoundTrip("""
            {"a":1,"keep":true}""", """
            {"a":"text","keep":false}""", """
            {"keep":true}""");
    }

    public void testAbsentAndMixedArrayKinds() throws IOException {
        // "vals" is a long array in doc 0, a string array in doc 1 (different child kind -> union),
        // and absent in doc 2.
        assertRoundTrip("""
            {"vals":[1,2,3]}""", """
            {"vals":["x","y"]}""", """
            {"other":9}""");
    }

    /**
     * The column payloads are held as their native, possibly-paged {@link BytesReference}; when a column's
     * data exceeds one recycler page (16 KiB) it is a multi-page {@code CompositeBytesReference}. These
     * cases force that layout so the column views' page-straddling reads ({@code getLongLE} over a slot
     * that crosses a page boundary, and a single value's {@code slice(..).toBytesRef()}) are exercised.
     */
    public void testMultiPageNumericColumn() throws IOException {
        // 8 bytes/doc; 3000 docs -> 24 KiB long column -> multiple pages, with 8-byte slots straddling a boundary.
        List<String> docs = new ArrayList<>();
        for (int i = 0; i < 3000; i++) {
            docs.add("{\"n\":" + (1_000_000_000L + i) + "}");
        }
        assertRoundTrip(docs.toArray(new String[0]));
    }

    public void testMultiPageStringValueStraddlesPage() throws IOException {
        // A single string value larger than one page, so its bytes span multiple pages and the value slice straddles.
        String big = "x".repeat(40_000);
        assertRoundTrip("{\"s\":\"" + big + "\"}");
    }

    public void testMultiPageFixedArrayColumn() throws IOException {
        // A fixed long array whose child data (8 bytes/element) exceeds one page, straddling the array child column.
        StringBuilder sb = new StringBuilder("{\"vals\":[");
        for (int i = 0; i < 5000; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(i);
        }
        sb.append("]}");
        assertRoundTrip(sb.toString());
    }

    public void testManyRandomDocs() throws IOException {
        List<String> docs = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            docs.add(switch (i % 5) {
                case 0 -> "{\"n\":" + i + ",\"t\":\"d" + i + "\"}";
                case 1 -> "{\"n\":" + i + ",\"arr\":[" + i + "," + (i + 1) + "]}";
                case 2 -> "{\"t\":\"only\",\"nested\":{\"k\":" + i + "}}";
                case 3 -> "{\"flag\":" + (i % 2 == 0) + "}";
                default -> "{\"n\":" + i + ".5}";
            });
        }
        assertRoundTrip(docs.toArray(new String[0]));
    }

    public void testEmptyArrayMixedWithNonEmpty() throws IOException {
        try (EscfBatch batch = encode(List.of(new BytesArray("""
            {"f":["a","b"]}"""), new BytesArray("""
            {"f":[]}"""), new BytesArray("""
            {"f":["c"]}""")))) {
            assertRoundTripBatch(batch, """
                {"f":["a","b"]}""", """
                {"f":[]}""", """
                {"f":["c"]}""");
            assertEquals(EscfColumnKind.ARRAY, columnKind(batch, "f"));
        }
    }

    public void testEmptyAndAbsentBeforeNonEmpty() throws IOException {
        try (EscfBatch batch = encode(List.of(new BytesArray("""
            {"f":[]}"""), new BytesArray("""
            {"other":1}"""), new BytesArray("""
            {"f":[]}"""), new BytesArray("""
            {"f":[1,2,3]}""")))) {
            assertRoundTripBatch(batch, """
                {"f":[]}""", """
                {"other":1}""", """
                {"f":[]}""", """
                {"f":[1,2,3]}""");
            assertEquals(EscfColumnKind.ARRAY, columnKind(batch, "f"));
        }
    }

    public void testAllEmptyArraysProducesUnion() throws IOException {
        try (EscfBatch batch = encode(List.of(new BytesArray("""
            {"f":[]}"""), new BytesArray("""
            {"f":[]}""")))) {
            assertRoundTripBatch(batch, """
                {"f":[]}""", """
                {"f":[]}""");
            assertEquals(EscfColumnKind.UNION, columnKind(batch, "f"));
        }
    }

    public void testEmptyArrayMixedWithNonEmptyNumeric() throws IOException {
        try (EscfBatch batch = encode(List.of(new BytesArray("""
            {"n":[]}"""), new BytesArray("""
            {"n":[10,20]}"""), new BytesArray("""
            {"n":[]}""")))) {
            assertRoundTripBatch(batch, """
                {"n":[]}""", """
                {"n":[10,20]}""", """
                {"n":[]}""");
            assertEquals(EscfColumnKind.ARRAY, columnKind(batch, "n"));
        }
    }

    public void testAbsentBitsetNarrowerThanDocCount() throws IOException {
        // Regression: a column absent only in an early doc but present in every trailing doc has an absent
        // bitset sized to that early doc (one word), which is narrower than docCount. Reading a high-index
        // present doc must not index past the bitset. Use > 64 docs so the single-word bitset is exceeded.
        List<String> docs = new ArrayList<>();
        docs.add("{\"other\":0}"); // doc 0: "v" absent -> "v" absent bitset stays 64 bits wide
        for (int i = 1; i < 70; i++) {
            docs.add("{\"v\":" + i + "}"); // docs 1..69: "v" present, well past bit 64
        }
        assertRoundTrip(docs.toArray(new String[0]));
    }

    /**
     * A floating-point value whose spelling is not the canonical {@code Double.toString} rendering keeps that
     * spelling next to the double without changing the column kind (#163555). The source still round-trips: the
     * reconstructed map carries the double.
     */
    public void testFloatingPointSpellingsRideAlongWithTheDouble() throws IOException {
        String doc0 = "{\"d\":-1.90,\"arr\":[12.40,1.90]}";
        String doc1 = "{\"d\":3.14,\"arr\":[2.5]}";
        try (EscfBatch batch = encode(List.of(new BytesArray(doc0), new BytesArray(doc1)))) {
            assertRoundTripBatch(batch, doc0, doc1);

            EscfColumn d = column(batch, "d");
            assertEquals(EscfColumnKind.DOUBLE, d.kind());
            assertEquals(SourceValueType.DOUBLE, d.getTypeByte(0));
            assertEquals(-1.9, d.getDoubleValue(0), 0.0);
            assertEquals("-1.90", d.getStringValue(0).string());
            assertEquals(SourceValueType.DOUBLE, d.getTypeByte(1));
            assertEquals(3.14, d.getDoubleValue(1), 0.0);
            assertEquals("3.14", d.getStringValue(1).string());

            EscfColumn arr = column(batch, "arr");
            assertEquals(EscfColumnKind.ARRAY, arr.kind());
            ArrayReader row0 = arr.getArrayValue(0);
            assertTrue(row0.next());
            assertEquals(SourceValueType.DOUBLE, row0.type());
            assertEquals(12.4, row0.doubleValue(), 0.0);
            assertEquals("12.40", row0.textValue().string());
            assertTrue(row0.next());
            assertEquals("1.90", row0.textValue().string());
            assertFalse(row0.next());
            ArrayReader row1 = arr.getArrayValue(1);
            assertTrue(row1.next());
            assertEquals(SourceValueType.DOUBLE, row1.type());
            assertEquals(2.5, row1.doubleValue(), 0.0);
            assertFalse(row1.next());
        }
    }

    /**
     * The longest rendering that {@code Double.toString} produces, 24 characters: a sign, 17 digits and a three-digit
     * negative exponent. It fills the encoder's buffer exactly.
     */
    static final String LONGEST_RENDERING = "-2.2250738585072014E-308";

    /**
     * The same value with one more digit, 25 characters. No rendering is this long, so it is a spelling to store,
     * and it must not make the encoder's buffer grow: the buffer holds the rendering of the value, never its token.
     */
    static final String LONGEST_RENDERING_PLUS_1 = "-2.22507385850720141E-308";

    /**
     * Whether a spelling is stored is decided against a buffer that the encoder reuses from one value to the next, for
     * scalars and array elements alike. A run of values whose renderings have every length, spelled canonically or
     * not, must store exactly the spellings that are not canonical and rebuild every document as it was written, on
     * both walks. Closing the encoder checks that the buffer never grew.
     */
    public void testSpellingIsStoredOnlyWhenNotCanonical() throws IOException {
        int docs = between(50, 200);
        String[] tokens = floatingPointTokens(docs);
        List<BytesReference> sources = new ArrayList<>(docs);
        for (String token : tokens) {
            String array = "[" + randomFloatingPointToken() + "," + randomFloatingPointToken() + "]";
            String objects = "[{\"k\":" + randomFloatingPointToken() + "}]";
            String mixed = "[" + randomFloatingPointToken() + ",\"x\"]";
            sources.add(new BytesArray("{\"d\":" + token + ",\"a\":" + array + ",\"o\":" + objects + ",\"m\":" + mixed + "}"));
        }
        for (boolean allowSimd : new boolean[] { true, false }) {
            try (EscfBatch batch = encode(sources, allowSimd)) {
                EscfDoubleColumn d = (EscfDoubleColumn) column(batch, "d");
                EscfDoubleColumn.DoubleCursor spellings = new EscfDoubleColumn.DoubleCursor(d);
                for (int i = 0; i < docs; i++) {
                    boolean canonical = tokens[i].equals(Double.toString(Double.parseDouble(tokens[i])));
                    assertTrue(spellings.next());
                    assertEquals(tokens[i], canonical ? null : new BytesRef(tokens[i]), spellings.lexicalFormBytes(new BytesRef()));
                    assertEquals(tokens[i], d.getStringValue(i).string());
                    assertEquals(sources.get(i).utf8ToString(), rebuildJson(batch, i));
                }
            }
        }
    }

    /**
     * The number elements of an array at a float element path are parsed straight to float, on either encode path: the column
     * holds the float the text rounds to, widened exactly, where parsing to double and narrowing would round the midpoint text of
     * https://github.com/elastic/elasticsearch/issues/165790 to the other float. Other paths keep their doubles.
     */
    public void testFloatElementPaths() throws IOException {
        String midpointText = "1.0000001788139343261718749";
        String doc = "{\"obj\":{\"vec\":[0.1," + midpointText + ",3,-2.5e-3]},\"vec\":[0.1],\"other\":[0.1," + midpointText + "]}";
        for (boolean allowSimd : simdModes()) {
            try (EscfBatch batch = encode(List.of(new BytesArray(doc)), allowSimd, Set.of("obj.vec"))) {
                EscfColumn vec = column(batch, "obj.vec");
                assertEquals(EscfColumnKind.ARRAY, vec.kind());
                assertArrayEquals(new float[] { 0.1f, Float.parseFloat(midpointText), 3f, -2.5e-3f }, vec.numericArrayAsFloats(0, 4), 0f);
                // an array of another length is left to the element by element path, which stops at the first extra element
                assertNull(vec.numericArrayAsFloats(0, 3));
                assertNull(vec.numericArrayAsFloats(0, 5));
                ArrayReader elements = vec.getArrayValue(0);
                assertTrue(elements.next());
                assertEquals((double) 0.1f, elements.doubleValue(), 0d);
                assertTrue(elements.next());
                assertEquals((double) Math.nextUp(1f), elements.doubleValue(), 0d);

                // same leaf name at another path, and another field: parsed as doubles
                ArrayReader rootVec = column(batch, "vec").getArrayValue(0);
                assertTrue(rootVec.next());
                assertEquals(0.1d, rootVec.doubleValue(), 0d);
                ArrayReader other = column(batch, "other").getArrayValue(0);
                assertTrue(other.next());
                assertEquals(0.1d, other.doubleValue(), 0d);
                assertTrue(other.next());
                assertEquals(Double.parseDouble(midpointText), other.doubleValue(), 0d);
            }
        }
    }

    /**
     * With float array columns, the arrays at a float element path keep their elements in a 4-byte FLOAT child, on either encode
     * path, and read exactly as they do from the 8-byte DOUBLE child they get without: the same floats, the same widened doubles,
     * the same text and the same rebuilt source. Other paths keep their DOUBLE children, and the serialized batch is 4 bytes
     * shorter per vector element.
     */
    public void testFloatArrayColumns() throws IOException {
        String midpointText = "1.0000001788139343261718749";
        List<BytesReference> docs = List.of(
            new BytesArray("{\"vec\":[0.1," + midpointText + ",3,-2.5e-3],\"other\":[0.1,0.2]}"),
            new BytesArray("{\"other\":[0.5]}"),
            new BytesArray("{\"vec\":[],\"other\":[]}"),
            new BytesArray("{\"vec\":[1e-45,3.4028235e38,-0.0,0],\"other\":[1.5]}")
        );
        int vectorElements = 8;
        for (boolean allowSimd : simdModes()) {
            try (
                EscfBatch floats = encode(docs, allowSimd, Set.of("vec"), true);
                EscfBatch doubles = encode(docs, allowSimd, Set.of("vec"), false)
            ) {
                EscfColumn vec = column(floats, "vec");
                EscfColumn doubleVec = column(doubles, "vec");
                assertEquals(EscfColumnKind.ARRAY, vec.kind());
                assertEquals(EscfColumnKind.FLOAT, vec.leafValueKind());
                assertEquals(EscfColumnKind.DOUBLE, doubleVec.leafValueKind());
                assertEquals(EscfColumnKind.DOUBLE, column(floats, "other").leafValueKind());

                float[] first = vec.numericArrayAsFloats(0, 4);
                assertArrayEquals(new float[] { 0.1f, Float.parseFloat(midpointText), 3f, -2.5e-3f }, first, 0f);
                float[] last = vec.numericArrayAsFloats(3, 4);
                assertEquals(Float.floatToRawIntBits(-0f), Float.floatToRawIntBits(last[2]));
                for (int row = 0; row < docs.size(); row++) {
                    assertEquals("row " + row, doubleVec.getTypeByte(row), vec.getTypeByte(row));
                    if (vec.isPresent(row)) {
                        ArrayReader expected = doubleVec.getArrayValue(row);
                        ArrayReader actual = vec.getArrayValue(row);
                        while (expected.next()) {
                            assertTrue(actual.next());
                            assertEquals(SourceValueType.FLOAT, actual.type());
                            assertEquals(
                                Double.doubleToRawLongBits(expected.doubleValue()),
                                Double.doubleToRawLongBits(actual.doubleValue())
                            );
                            assertEquals(Float.floatToRawIntBits(expected.floatValue()), Float.floatToRawIntBits(actual.floatValue()));
                            assertEquals(expected.textValue().string(), actual.textValue().string());
                        }
                        assertFalse(actual.next());
                    }
                    assertEquals("row " + row, reconstruct(doubles, row), reconstruct(floats, row));
                }
                assertEquals(vectorElements * Float.BYTES, doubles.data().length() - floats.data().length());
            }
        }
    }

    /**
     * Floating-point tokens for {@code count} documents: the longest rendering, the token that is one character
     * longer, and random ones for the rest.
     */
    static String[] floatingPointTokens(int count) {
        String[] tokens = new String[count];
        tokens[0] = LONGEST_RENDERING;
        tokens[1] = LONGEST_RENDERING_PLUS_1;
        for (int i = 2; i < count; i++) {
            tokens[i] = randomFloatingPointToken();
        }
        return tokens;
    }

    /** A floating-point token that is spelled as {@code Double.toString} spells its value, or not. */
    private static String randomFloatingPointToken() {
        // Half of the values render in a few characters (12.5), half in up to 24 (-1.2345678901234567E8).
        double value = randomBoolean() ? between(-100_000, 100_000) / 100.0 : randomDoubleBetween(-1e9, 1e9, true);
        String canonical = Double.toString(value);
        return switch (between(0, 5)) {
            case 0, 1 -> canonical;
            // The same value, just add a 0 or replace E with e to make it non canonical.
            case 2 -> canonical.indexOf('E') < 0 ? canonical + "0" : canonical.replace('E', 'e');
            // A sign or a leading zero in the exponent, or a plain rendering of what renders with one.
            case 3 -> canonical.indexOf('E') < 0 ? canonical + "0" : canonical.replace("E", "E+");
            // Up to 17 digits, as a client that does not round sends them, in either notation.
            case 4 -> {
                BigDecimal decimal = new BigDecimal(new BigInteger(randomLongBetween(1, Long.MAX_VALUE) + ""), between(1, 25));
                yield randomBoolean() ? decimal.toPlainString() : decimal.toString();
            }
            default -> BigDecimal.valueOf(between(-10_000_000, 10_000_000), between(1, 4)).toPlainString();
        };
    }

    /** Elements that are not numbers keep their types at a float element path, so the shard can reject them as before. */
    public void testFloatElementPathKeepsNonNumbers() throws IOException {
        String doc = "{\"vec\":[0.5,\"x\",null,[1]]}";
        for (boolean allowSimd : simdModes()) {
            try (EscfBatch batch = encode(List.of(new BytesArray(doc)), allowSimd, Set.of("vec"))) {
                EscfColumn vec = column(batch, "vec");
                assertNull(vec.numericArrayAsFloats(0, 4));
                ArrayReader elements = vec.getArrayValue(0);
                assertTrue(elements.next());
                assertEquals(SourceValueType.FLOAT, elements.type());
                assertEquals(0.5f, elements.floatValue(), 0f);
                assertTrue(elements.next());
                assertEquals(SourceValueType.STRING, elements.type());
                assertTrue(elements.next());
                assertEquals(SourceValueType.NULL, elements.type());
                assertTrue(elements.next());
                assertEquals(SourceValueType.FIXED_ARRAY, elements.type());
                assertFalse(elements.next());
            }
        }
    }

    /** Reusing the encoder's array buffers across documents and arrays of different lengths keeps every array intact. */
    public void testArrayScratchReuse() throws IOException {
        List<String> docs = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            StringBuilder json = new StringBuilder("{\"a\":[");
            int length = randomIntBetween(0, 100);
            for (int e = 0; e < length; e++) {
                json.append(e > 0 ? "," : "").append(randomBoolean() ? "\"s" + e + "\"" : Integer.toString(e));
            }
            docs.add(json.append("],\"b\":[1,2]}").toString());
        }
        assertRoundTrip(docs.toArray(String[]::new));
    }

    private static List<Boolean> simdModes() {
        return EscfEncoder.isSimdEnabled() ? List.of(false, true) : List.of(false);
    }

    private static void assertRoundTrip(String... jsonDocs) throws IOException {
        List<BytesReference> sources = new ArrayList<>(jsonDocs.length);
        for (String doc : jsonDocs) {
            sources.add(new BytesArray(doc));
        }
        try (EscfBatch batch = encode(sources)) {
            assertRoundTripBatch(batch, jsonDocs);
        }
    }

    private static void assertRoundTripBatch(EscfBatch batch, String... jsonDocs) throws IOException {
        assertEquals(jsonDocs.length, batch.docCount());
        for (int i = 0; i < jsonDocs.length; i++) {
            Map<String, Object> expected = asMap(jsonDocs[i]);
            Map<String, Object> actual = reconstruct(batch, i);
            assertEquals("row " + i, expected, actual);
        }
    }

    /** Returns the column kind for the leaf at {@code path} (e.g. {@code "f"} or {@code "a.b"}). */
    private static byte columnKind(EscfBatch batch, String path) {
        return column(batch, path).kind();
    }

    private static EscfColumn column(EscfBatch batch, String path) {
        for (int i = 0; i < batch.schema().leafCount(); i++) {
            if (path.equals(batch.schema().getFullPath(i))) {
                return batch.column(i);
            }
        }
        throw new AssertionError("Column '" + path + "' not found in batch schema");
    }

    /**
     * Encodes {@code sources} into a single-partition batch via a {@link MockPageCacheRecycler}-backed
     * encoder so the batch's column buffers are leak-tracked. Mirrors {@link EscfEncoder#encode} but with
     * a recycling encoder; the encoder is closed here (its builders were already consumed by
     * {@link EscfEncoder#buildPartition}), and the returned batch owns and releases the pages when closed.
     */
    private static EscfBatch encode(List<BytesReference> sources) throws IOException {
        return encode(sources, true);
    }

    private static EscfBatch encode(List<BytesReference> sources, boolean allowSimd) throws IOException {
        return encode(sources, allowSimd, Set.of());
    }

    private static EscfBatch encode(List<BytesReference> sources, boolean allowSimd, Set<String> floatElementPaths) throws IOException {
        // the arrays at float element paths read the same whether they are kept in 4-byte or 8-byte children
        return encode(sources, allowSimd, floatElementPaths, randomBoolean());
    }

    private static EscfBatch encode(
        List<BytesReference> sources,
        boolean allowSimd,
        Set<String> floatElementPaths,
        boolean floatArrayColumns
    ) throws IOException {
        Recycler<BytesRef> recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfEncoder encoder = new EscfEncoder(recycler, allowSimd, floatElementPaths, floatArrayColumns)) {
            for (BytesReference source : sources) {
                encoder.addDocument(source, XContentType.JSON, 0);
            }
            return encoder.buildPartition(0);
        }
    }

    private static Map<String, Object> reconstruct(EscfBatch batch, int row) throws IOException {
        return XContentHelper.convertToMap(new BytesArray(rebuildJson(batch, row)), false, XContentType.JSON).v2();
    }

    /** The JSON source that {@code row} is rebuilt as, which keeps the spellings the batch stored. */
    private static String rebuildJson(EscfBatch batch, int row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(batch.rowCursor().advanceTo(row), batch.schema(), builder);
            return BytesReference.bytes(builder).utf8ToString();
        }
    }

    private static Map<String, Object> asMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }
}
