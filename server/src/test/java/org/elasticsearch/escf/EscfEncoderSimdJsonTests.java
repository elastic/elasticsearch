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
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.simdjson.JsonDocumentParser;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.simdjson.SimdJsonDirectWalker;
import org.elasticsearch.simdjson.SimdJsonParserPool;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceRowXContentParser;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Differential tests for the SIMD JSON parser path in {@link EscfEncoder}.
 *
 * <p>Each test encodes the same document(s) through both the SIMD-enabled encoder and a
 * Jackson-only baseline (constructed via the package-private {@code allowSimd=false} constructor)
 * and asserts that the decoded row maps are identical. This validates that the SIMD path produces
 * equivalent results to the established Jackson path for the common scenarios relevant to the
 * macro benchmark — it is not expected to match Jackson for every JSON edge case (e.g. exotic
 * number formats or unicode escape sequences).
 *
 * <p>Ineligibility cases (doc size, {@code passRawText} sinks) assert that the SIMD encoder
 * falls back correctly and still produces the right output. Differential tests exercise zero-offset,
 * non-zero-offset, and composite {@link BytesReference} shapes via {@link #assertSameOutputAllSourceShapes}.
 */
public class EscfEncoderSimdJsonTests extends ESTestCase {

    /** Largest document the encoder's leased parser accepts; above this it falls back to Jackson. */
    private static final int MAX_DOC_BYTES = SimdJsonParserPool.getDefault().maxDocumentBytes();

    // -----------------------------------------------------------------------
    // Differential equality: SIMD vs Jackson for common scenarios
    // -----------------------------------------------------------------------

    public void testFlatScalars() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"i":42,"l":10000000000,"d":1.5,"s":"hello","b":true,"f":false,"n":null}""");
    }

    public void testNestedObjects() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"user":{"name":"alice","age":30},"status":"active"}""");
    }

    public void testDeepNesting() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":1}}}}}}}}""");
    }

    public void testEmptyObject() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"empty":{},"x":1}""");
    }

    public void testFixedLongArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[1,2,3,4]}""");
    }

    public void testFixedDoubleArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[1.5,2.5,-3.25]}""");
    }

    public void testFixedStringArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"tags":["alpha","beta","gamma"]}""");
    }

    public void testArrayOfObjects() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"x":1},{"y":"two"}]}""");
    }

    public void testHeterogeneousArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"mixed":[1,"two",true]}""");
    }

    public void testExplicitNull() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":null,"b":5}""");
    }

    public void testEmptyArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"empty":[],"x":1}""");
    }

    public void testBooleans() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"t":true,"f":false}""");
    }

    /**
     * Multi-row batch: exercises the SIMD string buffer lifetime constraint — each document's
     * {@code reset()} overwrites the buffer, so strings must be copied into the column builder
     * (via {@code commitScratchTo}) before the next {@code reset()}. The caller does parse +
     * commit per document, so this is safe, but a regression would corrupt later rows.
     */
    public void testMultiRowBatchStringLifetime() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"host":"server-alpha","service":"api","env":"prod"}""", """
            {"host":"server-beta","service":"worker","env":"staging"}""", """
            {"host":"server-gamma","service":"api","env":"prod"}""", """
            {"host":"server-delta","service":"db","env":"prod"}""");
    }

    /**
     * Diverse multi-row batch with absent fields, nested objects, arrays, and cross-row type
     * variation that promotes a column to UNION. Representative of real OTEL-shaped docs.
     */
    public void testOtelLogShapedDocs() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"@timestamp":"2025-09-23T02:00:00Z","TraceId":"abc123","SpanId":"def456",\
            "TraceFlags":1,"SeverityText":"error","SeverityNumber":0,\
            "ServiceName":"frontend","Body":"Failed to place order",\
            "ResourceSchemaUrl":"","ScopeName":"node-logger","ScopeVersion":""}""", """
            {"@timestamp":"2025-09-23T02:01:00Z","TraceId":"aaa111","SpanId":"bbb222",\
            "TraceFlags":0,"SeverityText":"info","SeverityNumber":1,\
            "ServiceName":"backend","Body":"Request processed",\
            "ResourceSchemaUrl":"","ScopeName":"go-logger","ScopeVersion":"1.0"}""", """
            {"@timestamp":"2025-09-23T02:02:00Z","TraceId":"ccc333","SpanId":"ddd444",\
            "TraceFlags":1,"SeverityText":"warn","SeverityNumber":2,\
            "ServiceName":"frontend","Body":"Slow query"}""");
    }

    /**
     * Fields with varying types across rows (long in one doc, absent in another) — exercises
     * the union-promotion path in the column builder.
     */
    public void testHeterogeneousColumnsAcrossDocs() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":1,"keep":true}""", """
            {"a":"text","keep":false}""", """
            {"keep":true}""");
    }

    /**
     * Same leaf name at the same traversal position but under different parent objects — the
     * positional prediction must check both name identity AND parent index, so "x" nested inside
     * "a" and "x" at the root are treated as distinct columns.
     */
    public void testSameNameDifferentParent() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":{"x":1},"y":2}""", """
            {"x":10,"y":20}""", """
            {"a":{"x":3},"y":4}""");
    }

    /**
     * Field order permuted between documents — the positional prediction repairs on every
     * permuted row and must remain correct rather than assigning the wrong column index.
     */
    public void testFieldOrderPermuted() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":1,"b":2,"c":3}""", """
            {"c":30,"a":10,"b":20}""", """
            {"b":200,"c":300,"a":100}""");
    }

    /**
     * A field absent in one document but present in the next — the prediction array grows
     * on the longer document and shrinks gracefully on the shorter one (fieldPos stops early).
     */
    public void testAbsentFieldBetweenDocs() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":1,"b":2,"c":3}""", """
            {"a":10}""", """
            {"a":100,"b":200,"c":300}""");
    }

    /**
     * Rotating field sets across many rows — exercises repeated prediction repair and confirms
     * the prediction degrades gracefully (correct output on every permutation, not just the
     * first two documents).
     */
    public void testRotatingFieldSets() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"x":1,"y":2}""", """
            {"y":20,"z":30}""", """
            {"z":300,"x":100}""", """
            {"x":1000,"y":2000}""", """
            {"y":20000,"z":30000}""", """
            {"z":300000,"x":100000}""");
    }

    /**
     * Empty object vs absent field across documents — must not collapse into the same representation.
     */
    public void testEmptyObjectDistinctFromAbsent() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"obj":{}}""", """
            {"other":1}""");
    }

    /**
     * Empty object in one document and a nested object with a leaf field in the next.
     */
    public void testEmptyObjectAndNestedObjectAcrossDocs() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"obj":{}}""", """
            {"obj":{"k":1}}""");
    }

    /**
     * Array column kind changes across rows (long[] vs string[]) and is absent in a third row.
     */
    public void testAbsentAndMixedArrayKinds() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[1,2,3]}""", """
            {"vals":["x","y"]}""", """
            {"other":9}""");
    }

    /**
     * Cross-row numeric type variation (long vs double) promotes columns to UNION.
     */
    public void testHeterogeneousNumericColumnsAcrossDocs() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":1,"b":2.5}""", """
            {"a":1.5,"b":2}""");
    }

    // -----------------------------------------------------------------------
    // True fallback cases: SIMD is skipped, Jackson handles the document
    // -----------------------------------------------------------------------

    /**
     * Document just over the 16 KiB threshold: SIMD path is skipped (size check), falls back to
     * Jackson.
     */
    public void testLargeDocFallsBackToJackson() throws IOException {
        StringBuilder sb = new StringBuilder("{\"data\":\"");
        sb.repeat("x", MAX_DOC_BYTES + 10);
        sb.append("\"}");
        String largeJson = sb.toString();
        assertSameOutput(largeJson);
    }

    /**
     * {@link LeafSink} with {@code passRawText() == true}: the direct walker passes raw JSON text
     * for numbers and booleans to the sink. Output must still match Jackson.
     */
    public void testPassRawTextSinkHandledByDirectWalker() throws IOException {
        String json = "{\"k\":\"v\",\"n\":99}";

        for (SourceShape shape : SourceShape.values()) {
            BytesReference source = wrapSource(json, shape);
            Recycler<BytesRef> recycler = newRecycler();
            try (EscfEncoder simdEncoder = new EscfEncoder(recycler, true)) {
                simdEncoder.parseToScratch(source, XContentType.JSON, () -> true);
                simdEncoder.commitScratchTo(0);
                try (EscfBatch batch = simdEncoder.buildPartition(0)) {
                    Map<String, Object> actual = reconstruct(batch, 0);
                    assertEquals("source shape " + shape, asMap(json), actual);
                }
            }
        }
    }

    public void testSinkReceivesStringValuesThroughTheUnreadOverload() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        TestRecordingSink sink = new TestRecordingSink("k", "u", "o.e", "o.f");
        try (TestWalker walker = new TestWalker()) {
            walker.add("""
                {"k":"v","u":"w","o":{"e":"a\\nb","f":"c"},"n":1}""", sink);
            walker.assertMatchesJackson();
        }
        assertEquals(List.of("k=v", "u=w", "o.e=a\nb", "o.f=c"), sink.received);
    }

    public void testMalformedStringTheSinkDoesNotReadIsFoundOnCommit() throws IOException {
        assumeTrue("only the simdjson path stages strings unread", EscfEncoder.isSimdEnabled());
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), true)) {
            encoder.parseToScratch(new BytesArray("""
                {"u":"bad\\qescape","k":"v"}"""), XContentType.JSON, new TestRecordingSink("k"));
            expectThrows(JsonParsingException.class, () -> encoder.commitScratchTo(0));
        }
    }

    public void testMalformedStringTheSinkReadsFailsTheParse() {
        assertRejectedAsByJackson("""
            {"k":"bad\\qescape"}""", new TestRecordingSink("k"));
    }

    public void testDefaultUnreadOverloadPassesTheReadValue() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        List<String> received = new ArrayList<>();
        LeafSink sink = new LeafSink() {
            @Override
            public boolean passRawText() {
                return false;
            }

            @Override
            public void onTextPrimitive(int columnIndex, String dottedPath, byte type, XContentString.UTF8Bytes textBytes) {
                received.add(dottedPath + "=" + utf8(textBytes.bytes(), textBytes.offset(), textBytes.length()));
            }
        };
        try (TestWalker walker = new TestWalker()) {
            walker.add("""
                {"k":"v","o":{"e":"a\\nb"}}""", sink);
        }
        assertEquals(List.of("k=v", "o.e=a\nb"), received);
    }

    /** A sink that reads only the string leaves at the given paths, and records them. */
    private static final class TestRecordingSink implements LeafSink {
        private final Set<String> wanted;
        private final List<String> received = new ArrayList<>();

        TestRecordingSink(String... wanted) {
            this.wanted = Set.of(wanted);
        }

        @Override
        public boolean passRawText() {
            return false;
        }

        @Override
        public void onTextPrimitive(int columnIndex, String dottedPath, byte type, Utf8Value value) {
            if (wanted.contains(dottedPath)) {
                byte[] bytes = new byte[value.maxLength() + SimdJsonSupport.DESTINATION_PADDING];
                received.add(dottedPath + "=" + utf8(bytes, 0, value.copyTo(bytes, 0)));
            }
        }
    }

    private static String utf8(byte[] bytes, int offset, int length) {
        return new String(bytes, offset, length, StandardCharsets.UTF_8);
    }

    /**
     * SIMD explicitly disabled via {@code allowSimd=false} — the encoder uses Jackson only.
     * Verifies the allowSimd flag is respected and output is still correct.
     */
    public void testAllowSimdFalseUsesJackson() throws IOException {
        String json = "{\"k\":\"v\",\"n\":42,\"arr\":[1,2]}";
        BytesReference source = new BytesArray(json);
        Recycler<BytesRef> recycler = newRecycler();

        try (EscfEncoder jacksonOnly = new EscfEncoder(recycler, false)) {
            jacksonOnly.addDocument(source, XContentType.JSON, 0);
            try (EscfBatch batch = jacksonOnly.buildPartition(0)) {
                assertEquals(asMap(json), reconstruct(batch, 0));
            }
        }
    }

    /**
     * When {@link EscfEncoder#SIMDJSON_ESCF_FEATURE_FLAG} is disabled, the default encoder
     * uses Jackson even though {@code allowSimd} is true.
     */
    public void testFeatureFlagDisabledUsesJackson() throws IOException {
        assumeFalse("simdjson ESCF feature flag must be disabled", EscfEncoder.SIMDJSON_ESCF_FEATURE_FLAG.isEnabled());
        String json = "{\"k\":\"v\",\"n\":42,\"arr\":[1,2]}";
        BytesReference source = new BytesArray(json);
        Recycler<BytesRef> recycler = newRecycler();

        try (EscfEncoder encoder = new EscfEncoder(recycler, true)) {
            encoder.addDocument(source, XContentType.JSON, 0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(asMap(json), reconstruct(batch, 0));
            }
        }
    }

    /**
     * Top-level array: the direct walker requires a root object, so SIMD falls back to Jackson.
     * {@link EscfEncoder} also requires an object root on the Jackson path — both encoders reject
     * the document the same way.
     */
    public void testTopLevelArrayFallsBackToJackson() {
        BytesReference source = new BytesArray("[1,2]");
        Recycler<BytesRef> recycler = newRecycler();

        expectThrows(Exception.class, () -> {
            try (EscfEncoder simdEncoder = new EscfEncoder(recycler, true)) {
                simdEncoder.addDocument(source, XContentType.JSON, 0);
            }
        });
        expectThrows(Exception.class, () -> {
            try (EscfEncoder jacksonEncoder = new EscfEncoder(recycler, false)) {
                jacksonEncoder.addDocument(source, XContentType.JSON, 0);
            }
        });
    }

    /**
     * Direct walker fails when nesting exceeds {@code maxDepth} (64); {@link EscfEncoder} falls back
     * to Jackson, which must still produce output identical to a Jackson-only encoder.
     */
    public void testDepthFallbackChainProducesCorrectOutput() throws IOException {
        StringBuilder sb = new StringBuilder();
        int depth = 70; // exceeds direct walker's maxDepth (64)
        for (int i = 0; i < depth; i++) {
            sb.append("{\"l").append(i).append("\":");
        }
        sb.append("1");
        sb.repeat("}", depth);
        String json = sb.toString();

        Recycler<BytesRef> recycler = newRecycler();
        try (EscfEncoder simdEncoder = new EscfEncoder(recycler, true); EscfEncoder jacksonEncoder = new EscfEncoder(recycler, false)) {
            simdEncoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
            jacksonEncoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
            try (EscfBatch simdBatch = simdEncoder.buildPartition(0); EscfBatch jacksonBatch = jacksonEncoder.buildPartition(0)) {
                assertEquals("depth fallback row mismatch", reconstruct(jacksonBatch, 0), reconstruct(simdBatch, 0));
            }
        }
    }

    /**
     * When the direct walker calls {@code beginRow()} and throws mid-document (before
     * {@code finishRow()}), {@link EscfEncoder#parseToScratch} falls back to Jackson, which
     * calls {@code beginRow()} again to discard the partial scratch row. Only the completed
     * Jackson row is committed — not the abandoned SIMD staging.
     */
    public void testSimdFailureAfterBeginRowResetsRowBeforeJacksonFallback() throws IOException {
        // Root scalars are written by SIMD before maxDepth is exceeded inside "deep".
        String json = "{\"a\":1,\"b\":2,\"deep\":" + nestedObjectJson(65, 99) + "}";

        Recycler<BytesRef> recycler = newRecycler();
        try (EscfEncoder encoder = new EscfEncoder(recycler, true)) {
            encoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
            assertEquals(1, encoder.docCount(0));
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
                assertEquals(asMap(json), reconstruct(batch, 0));
            }
        }
    }

    /**
     * Multiple documents in a batch where one is oversized (> MAX_DOC_BYTES) and falls back,
     * while the others use the SIMD path. All rows must match Jackson.
     */
    public void testMixedSizeDocsBatchFallback() throws IOException {
        String smallDoc = "{\"small\":true}";
        StringBuilder sb = new StringBuilder("{\"data\":\"");
        sb.repeat("x", MAX_DOC_BYTES + 10);
        sb.append("\"}");
        String largeDoc = sb.toString();

        List<BytesReference> sources = List.of(new BytesArray(smallDoc), new BytesArray(largeDoc), new BytesArray(smallDoc));

        Recycler<BytesRef> recycler = newRecycler();
        try (EscfEncoder simdEncoder = new EscfEncoder(recycler, true); EscfEncoder jacksonEncoder = new EscfEncoder(recycler, false)) {
            for (BytesReference source : sources) {
                simdEncoder.addDocument(source, XContentType.JSON, 0);
                jacksonEncoder.addDocument(source, XContentType.JSON, 0);
            }
            try (EscfBatch simdBatch = simdEncoder.buildPartition(0); EscfBatch jacksonBatch = jacksonEncoder.buildPartition(0)) {
                assertEquals(jacksonBatch.docCount(), simdBatch.docCount());
                for (int i = 0; i < jacksonBatch.docCount(); i++) {
                    assertEquals("row " + i + " mismatch", reconstruct(jacksonBatch, i), reconstruct(simdBatch, i));
                }
            }
        }
    }

    /**
     * SIMD enabled but doc is just under the size limit — should be handled by the SIMD path
     * (no fallback). Verifies the boundary condition.
     */
    public void testJustUnderSizeLimit() throws IOException {
        StringBuilder sb = new StringBuilder("{\"data\":\"");
        int padding = MAX_DOC_BYTES - 15; // account for {"data":"..."}
        sb.repeat("x", padding);
        sb.append("\"}");
        String json = sb.toString();
        assertTrue("doc should be under limit", json.length() <= MAX_DOC_BYTES);
        assertSameOutputAllSourceShapes(json);
    }

    /**
     * SIMD enabled at exactly the size limit — should be handled by the SIMD path (no fallback).
     */
    public void testExactlyAtSizeLimit() throws IOException {
        String json = jsonOfLength(MAX_DOC_BYTES);
        assertSameOutputAllSourceShapes(json);
    }

    /**
     * Document containing a valid JSON unicode escape sequence: SIMD handles {@code \\uXXXX}
     * where all four hex digits are valid, producing the same output as Jackson.
     */
    public void testValidUnicodeEscape() throws IOException {
        // A = 'A'; all four hex digits are valid, so SIMD processes this directly.
        assertSameOutputAllSourceShapes("""
            {"name":"\\u0041lice","age":30}""");
    }

    // -----------------------------------------------------------------------
    // Escaped field names
    // -----------------------------------------------------------------------

    /** Field name with a backslash escape — the direct walker's resolveFieldName must fall back to StringParser. */
    public void testEscapedFieldName() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"line\\none":1,"normal":2}""");
    }

    public void testFieldNameWithQuoteEscape() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"say\\"hello\\"":true,"b":2}""");
    }

    public void testFieldNameWithUnicodeEscape() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"\\u0041lpha":1,"beta":2}""");
    }

    /** Unpaired surrogate escapes in string values: the direct walker must produce the Jackson output itself. */
    public void testUnpairedSurrogatesHandledByDirectWalker() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        try (TestWalker walker = new TestWalker()) {
            walker.add("""
                {"v":"\\uD800","w":"a\\uDC00b","x":"\\uD800\\uD83D\\uDE00","arr":["\\uDFFF","ok"]}""");
            walker.add("""
                {"o":{"v":"\\uDBFF\\u0041"},"objs":[{"v":"\\uD800"}]}""");
            walker.assertMatchesJackson();
        }
    }

    // -----------------------------------------------------------------------
    // Strings staged unread, copied on commit
    // -----------------------------------------------------------------------

    public void testMalformedStringAfterAnotherStringColumnIsDiscardedOnCommit() throws IOException {
        assertMalformedStringIsDiscardedOnCommit("""
            {"s":"c","u":"bad\\qescape"}""");
    }

    public void testMalformedStringAfterABooleanAndASpelledDoubleIsDiscardedOnCommit() throws IOException {
        // 1.50 is not how the double renders, so its spelling is kept
        assertMalformedStringIsDiscardedOnCommit("""
            {"b":false,"d":1.50,"u":"bad\\qescape"}""");
    }

    public void testMalformedStringAfterASpelledDoubleArrayIsDiscardedOnCommit() throws IOException {
        // 12.40 and 1.90 are not how the doubles render, so the array keeps their spellings
        assertMalformedStringIsDiscardedOnCommit("""
            {"a":[12.40,1.90],"u":"bad\\qescape"}""");
    }

    public void testMalformedStringArrayElementIsDiscardedOnCommit() throws IOException {
        assertMalformedStringIsDiscardedOnCommit("""
            {"t":["ok","bad\\u12G4"]}""");
    }

    public void testMalformedStringPromotingALongColumnIsDiscardedOnCommit() throws IOException {
        assertMalformedStringIsDiscardedOnCommit("""
            {"n":"bad\\qescape"}""");
    }

    public void testMalformedStringInANewColumnIsDiscardedOnCommit() throws IOException {
        assertMalformedStringIsDiscardedOnCommit("""
            {"fresh":"bad\\qescape"}""");
    }

    public void testMalformedStringAfterAValuePastThePageIsDiscardedOnCommit() throws IOException {
        // the long value does not fit in the rest of its column's page
        assertMalformedStringIsDiscardedOnCommit("{\"s\":\"" + LONG_VALUE + "\",\"o\":{\"v\":\"bad\\qescape\"}}");
    }

    private static final String LONG_VALUE = "x".repeat(12_000);

    /**
     * A malformed escape in a string value or string array element is only found when commit copies it. Commit then throws
     * and leaves the partition as it was: the rows around the malformed document match Jackson's encoding of those rows alone.
     */
    private void assertMalformedStringIsDiscardedOnCommit(String malformed) throws IOException {
        assumeTrue("strings are staged unread only on the simdjson path", EscfEncoder.isSimdEnabled());
        String before = "{\"s\":\"" + LONG_VALUE + "\"," + """
            "n":1,"b":true,"d":1.25,"a":[0.5,7.25],"t":["x","y\\n"],"u":"plain","o":{"v":"w"}}""";
        String after = """
            {"s":"b","n":2,"b":false,"d":2.5,"a":[2.5,3.5],"t":["z"],"u":"more","o":{"v":"x"}}""";

        Recycler<BytesRef> recycler = newRecycler();
        try (EscfEncoder simdEncoder = new EscfEncoder(recycler, true); EscfEncoder jacksonEncoder = new EscfEncoder(recycler, false)) {
            simdEncoder.addDocument(new BytesArray(before), XContentType.JSON, 0);
            simdEncoder.parseToScratch(new BytesArray(malformed), XContentType.JSON, LeafSink.NO_OP);
            expectThrows(JsonParsingException.class, () -> simdEncoder.commitScratchTo(0));
            assertEquals(1, simdEncoder.docCount(0));
            simdEncoder.addDocument(new BytesArray(after), XContentType.JSON, 0);

            jacksonEncoder.addDocument(new BytesArray(before), XContentType.JSON, 0);
            jacksonEncoder.addDocument(new BytesArray(after), XContentType.JSON, 0);
            try (EscfBatch simdBatch = simdEncoder.buildPartition(0); EscfBatch jacksonBatch = jacksonEncoder.buildPartition(0)) {
                assertEquals(2, simdBatch.docCount());
                for (int i = 0; i < 2; i++) {
                    assertEquals("row " + i, reconstruct(jacksonBatch, i), reconstruct(simdBatch, i));
                }
            }
        }
    }

    /**
     * A string promotes a double column to a union, which loses the spellings of the rows before it. A malformed string is
     * rejected before that happens, so the committed row keeps its spelling.
     */
    public void testMalformedStringDoesNotPromoteTheColumn() throws IOException {
        assertMalformedDoesNotPromote("""
            {"d":"bad\\qescape"}""");
    }

    public void testMalformedStringArrayDoesNotPromoteTheColumn() throws IOException {
        assertMalformedDoesNotPromote("""
            {"d":["ok","bad\\qescape"]}""");
    }

    private void assertMalformedDoesNotPromote(String malformed) throws IOException {
        assumeTrue("strings are staged unread only on the simdjson path", EscfEncoder.isSimdEnabled());
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), true)) {
            encoder.addDocument(new BytesArray("{\"d\":1.50}"), XContentType.JSON, 0);
            encoder.parseToScratch(new BytesArray(malformed), XContentType.JSON, LeafSink.NO_OP);
            expectThrows(JsonParsingException.class, () -> encoder.commitScratchTo(0));
            encoder.addDocument(new BytesArray("{\"d\":2.25}"), XContentType.JSON, 0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals("1.50", spelling(batch, "d"));
            }
        }
    }

    /** A partition that only a malformed document would have created does not exist afterwards. */
    public void testMalformedStringFoundOnCommitLeavesNoPartition() throws IOException {
        assumeTrue("strings are staged unread only on the simdjson path", EscfEncoder.isSimdEnabled());
        try (EscfEncoder encoder = new EscfEncoder(newRecycler(), true)) {
            encoder.addDocument(new BytesArray("{\"s\":\"a\"}"), XContentType.JSON, 0);
            encoder.parseToScratch(new BytesArray("{\"s\":\"bad\\qescape\"}"), XContentType.JSON, LeafSink.NO_OP);
            expectThrows(JsonParsingException.class, () -> encoder.commitScratchTo(1));
            assertFalse(encoder.hasPartition(1));
            assertEquals(0, encoder.docCount(1));
            assertEquals(1, encoder.docCount(0));
        }
    }

    public void testMalformedStringInAMixedArray() {
        assertMalformedStringFailsTheParse("""
            {"m":[1,"bad\\qescape"]}""");
    }

    public void testMalformedStringInANestedArray() {
        assertMalformedStringFailsTheParse("""
            {"n":[["ok"],["bad\\qescape"]]}""");
    }

    public void testMalformedStringInAnArrayInAnObjectInAnArray() {
        assertMalformedStringFailsTheParse("""
            {"k":[{"a":["bad\\qescape"]}]}""");
    }

    public void testMalformedStringInAnObjectInAnArray() {
        assertMalformedStringFailsTheParse("""
            {"k":[{"s":"bad\\qescape"}]}""");
    }

    public void testMalformedStringInANestedObjectInAnArray() {
        assertMalformedStringFailsTheParse("""
            {"k":[{"o":{"s":"bad\\qescape"}}]}""");
    }

    /**
     * Arrays that are packed, and objects in arrays that are serialized, while the document is walked copy their strings there,
     * so a malformed one makes the walker throw, and the encoder falls back to Jackson, which rejects the document too.
     */
    private void assertMalformedStringFailsTheParse(String json) {
        assertRejectedAsByJackson(json, LeafSink.NO_OP);
    }

    /** The encoder rejects {@code json} with the exception the Jackson-only encoder rejects it with. */
    private static void assertRejectedAsByJackson(String json, LeafSink sink) {
        try (
            EscfEncoder simdEncoder = new EscfEncoder(newRecycler(), true);
            EscfEncoder jacksonEncoder = new EscfEncoder(newRecycler(), false)
        ) {
            Exception expected = expectThrows(
                Exception.class,
                () -> jacksonEncoder.parseToScratch(new BytesArray(json), XContentType.JSON, sink)
            );
            Exception actual = expectThrows(
                Exception.class,
                () -> simdEncoder.parseToScratch(new BytesArray(json), XContentType.JSON, sink)
            );
            assertEquals(actual.toString(), expected.getClass(), actual.getClass());
        }
    }

    /** Top-level string arrays are staged as their elements; whitespace around elements only loosens the bound on each. */
    public void testStringArraysStagedAsElements() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"t":[ "a" , "b\\n" ,"\\u00e9" , ""  ],"u":["x"]}""", """
            {"t":["c"],"u":["y","z"]}""");
    }

    /** A string array column that later gets a scalar, or an array of another kind, becomes a union. */
    public void testStringArraysInUnionColumns() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"t":["a","b"],"u":"scalar","v":[1,2]}""", """
            {"t":"scalar","u":["c","d\\t"],"v":["e","f"]}""", """
            {"t":["g"],"u":["h"],"v":["i"]}""");
    }

    /** Raw string elements of arrays that are packed during the walk: mixed, nested, and in objects in arrays. */
    public void testRawStringElementsOfPackedArrays() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"m":["a\\n",1,"b",true,null],"n":[["c","d\\""],["e"]],"k":[{"a":["f","g\\/"],"s":"h"}]}""");
    }

    /**
     * Enough long string array elements, some escaped, that the elements of later rows do not fit in the page they start in.
     * Each document stays below the size above which the encoder falls back to Jackson.
     */
    /** An escaped string array element is copied at every offset near the end of its column's page, fitting it or not. */
    public void testEscapedStringArrayElementAtEveryOffsetBeforeAPageEnd() throws IOException {
        String escaped = "{\"t\":[\"" + "y".repeat(100) + "\\n\"]}";
        for (int left = 0; left <= 256; left++) {
            int filled = PageCacheRecycler.BYTE_PAGE_SIZE - left;
            assertSameOutput(stringArrayDocument(filled / 2), stringArrayDocument(filled - filled / 2), escaped);
        }
    }

    private static String stringArrayDocument(int elementLength) {
        return "{\"t\":[\"" + "x".repeat(elementLength) + "\"]}";
    }

    public void testStringArrayElementsAcrossPages() throws IOException {
        List<String> docs = new ArrayList<>();
        int totalBytes = 0;
        while (totalBytes < 3 * PageCacheRecycler.BYTE_PAGE_SIZE) {
            StringBuilder doc = new StringBuilder("{\"t\":[");
            for (int i = between(1, 4); i > 0; i--) {
                String element = randomAlphaOfLength(between(0, 2500)) + (randomBoolean() ? "\\n" : "");
                totalBytes += element.length();
                doc.append('"').append(element).append('"').append(i > 1 ? "," : "");
            }
            docs.add(doc.append("],\"s\":\"").append(randomAlphaOfLength(between(0, 2500))).append("\\t\"}").toString());
        }
        assertTrue(docs.stream().allMatch(doc -> doc.length() < MAX_DOC_BYTES));
        assertSameOutput(docs.toArray(String[]::new));
    }

    // -----------------------------------------------------------------------
    // Escaped strings in arrays
    // -----------------------------------------------------------------------

    public void testEscapedStringsInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"tags":["normal","with\\nnewline","also\\ttab"]}""");
    }

    public void testUnicodeEscapedStringsInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":["\\u0041","\\u0042","plain"]}""");
    }

    // -----------------------------------------------------------------------
    // Nested arrays
    // -----------------------------------------------------------------------

    public void testNestedArrays() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"matrix":[[1,2],[3,4]]}""");
    }

    public void testDeeplyNestedArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"deep":[[[1]]]}""");
    }

    public void testMixedNestedArrays() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"data":[[1,"two"],[true,null]]}""");
    }

    public void testReusedBuffersDoNotLeakIntoShorterArraysOfOtherTypes() throws IOException {
        assumeTrue("arrays are accumulated by the walker only on the simdjson path", EscfEncoder.isSimdEnabled());
        String longArray = IntStream.range(0, 40).mapToObj(Integer::toString).collect(Collectors.joining(",", "[", "]"));
        try (TestWalker walker = new TestWalker()) {
            walker.add("{\"a\":" + longArray + ",\"m\":[[1,2,3],[\"x\",{\"k\":[4,5]}]],\"b\":[\"p\",\"q\"]}");
            walker.add("""
                {"a":["s","t"],"m":[[true]],"b":[1.5]}""");
            walker.add("""
                {"a":[2.5],"m":[],"b":["r"]}""");
            walker.assertMatchesJackson();
        }
    }

    public void testReplacingBuffersPastTheCapDoesNotAffectLaterArrays() throws IOException {
        assumeTrue("arrays are accumulated by the walker only on the simdjson path", EscfEncoder.isSimdEnabled());
        String longArray = "[" + "1,".repeat(EscfArrayAccumulators.MAX_RETAINED_CAPACITY) + "1]";
        try (TestWalker walker = new TestWalker()) {
            walker.add("{\"a\":" + longArray + ",\"m\":[[\"x\"]," + longArray + "]}");
            walker.add("""
                {"a":["s",1],"m":[[true],["t"]]}""");
            walker.assertMatchesJackson();
        }
    }

    public void testFailedWalkMidArrayDoesNotLeakIntoLaterArrays() throws IOException {
        assumeTrue("arrays are accumulated by the walker only on the simdjson path", EscfEncoder.isSimdEnabled());
        try (TestWalker walker = new TestWalker()) {
            expectThrows(JsonParsingException.class, () -> walker.add("""
                {"a":["x",["y","bad\\qescape"]]}"""));
            walker.add("""
                {"a":["z"],"m":[["w"]]}""");
            walker.assertMatchesJackson();
        }
    }

    // -----------------------------------------------------------------------
    // Nested objects inside arrays
    // -----------------------------------------------------------------------

    public void testNestedObjectsInArrays() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"a":1,"b":"x"},{"a":2,"b":"y"}]}""");
    }

    public void testDeepNestedObjectInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"outer":{"inner":42}}]}""");
    }

    public void testEmptyObjectInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{},{"k":1}]}""");
    }

    public void testArrayInNestedObjectInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"tags":["a","b"]},{"tags":["c"]}]}""");
    }

    // -----------------------------------------------------------------------
    // Number edge cases
    // -----------------------------------------------------------------------

    public void testNegativeNumbers() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"neg":-42,"negzero":-0,"neglarge":-9999999999}""");
    }

    public void testLongBoundaries() throws IOException {
        assertSameOutputAllSourceShapes("{\"min\":" + Long.MIN_VALUE + ",\"max\":" + Long.MAX_VALUE + "}");
    }

    public void testIntBoundaries() throws IOException {
        assertSameOutputAllSourceShapes("{\"imin\":" + Integer.MIN_VALUE + ",\"imax\":" + Integer.MAX_VALUE + "}");
    }

    public void testJustBeyondIntRange() throws IOException {
        long aboveIntMax = (long) Integer.MAX_VALUE + 1;
        long belowIntMin = (long) Integer.MIN_VALUE - 1;
        assertSameOutputAllSourceShapes("{\"above\":" + aboveIntMax + ",\"below\":" + belowIntMin + "}");
    }

    public void testScientificNotation() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"big":1.5e10,"small":2.5e-3,"cap":1E2}""");
    }

    public void testNegativeFloat() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"nf":-3.14,"ne":-1.5e10}""");
    }

    public void testZeroVariants() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"z":0,"zd":0.0,"ze":0e0}""");
    }

    /**
     * Both encoders keep the same spellings for floating-point numbers that are not spelled canonically: as scalars, as
     * array elements, in an array of mixed types, in a nested array, and as the values of an object in an array. The row
     * parser renders every number the way a text consumer sees it, so its token texts are compared. A value exact as a
     * float next to a spelled one is still an array of doubles on both walks.
     */
    public void testFloatingPointSpellingsMatchJackson() throws IOException {
        String doc = """
            {"d":-1.90,"c":3.14,"e":1e3,"f":123.41999816894531,"arr":[12.40,1.90],"mixed":[12.4,14.25],"widths":[1.5,12.40],\
            "items":[{"v":7.50,"w":[0.5,1.0e2]}],"u":[1.20,"x"],"n":[[1.20,1.5]]}""";
        Recycler<BytesRef> recycler = newRecycler();
        try (var simdEncoder = new EscfEncoder(recycler, true); var jacksonEncoder = new EscfEncoder(recycler, false)) {
            simdEncoder.addDocument(new BytesArray(doc), XContentType.JSON, 0);
            jacksonEncoder.addDocument(new BytesArray(doc), XContentType.JSON, 0);
            try (EscfBatch simdBatch = simdEncoder.buildPartition(0); EscfBatch jacksonBatch = jacksonEncoder.buildPartition(0)) {
                List<String> expected = List.of(
                    "-1.90",
                    "3.14",
                    "1e3",
                    "123.41999816894531",
                    "12.40",
                    "1.90",
                    "12.4",
                    "14.25",
                    "1.5",
                    "12.40",
                    "7.50",
                    "0.5",
                    "1.0e2",
                    "1.20",
                    "1.20",
                    "1.5"
                );
                assertEquals(expected, numberTexts(jacksonBatch));
                assertEquals(expected, numberTexts(simdBatch));
                assertEquals(reconstruct(jacksonBatch, 0), reconstruct(simdBatch, 0));
            }
        }
    }

    private static List<String> numberTexts(EscfBatch batch) throws IOException {
        List<String> texts = new ArrayList<>();
        SourceRowXContentParser.SchemaNode tree = SourceRowXContentParser.buildSchemaTree(batch.schema());
        try (SourceRowXContentParser parser = new SourceRowXContentParser(tree, batch.rowCursor().advanceTo(0))) {
            XContentParser.Token token;
            while ((token = parser.nextToken()) != null) {
                if (token == XContentParser.Token.VALUE_NUMBER) {
                    texts.add(parser.text());
                }
            }
        }
        return texts;
    }

    /** The utf8 rendering of row 0 of the column at {@code path}. */
    private static String spelling(EscfBatch batch, String path) {
        for (int i = 0; i < batch.schema().leafCount(); i++) {
            if (path.equals(batch.schema().getFullPath(i))) {
                var cursor = EscfColumnTransforms.utf8Cursor(batch.column(i), true);
                assertEquals(0, cursor.nextDoc());
                return cursor.value().utf8ToString();
            }
        }
        throw new AssertionError("Column '" + path + "' not found in batch schema");
    }

    public void testFloatVsDoubleClassification() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"exact_float":1.5,"needs_double":1.23456789012345}""");
    }

    /** Integer values beyond {@code long} range are stored as strings (BigInteger path). */
    public void testBigIntegerBeyondLongMax() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":9223372036854775808}");
    }

    public void testVeryLargeBigInteger() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":99999999999999999999999999999}");
    }

    public void testBigIntegerInArray() throws IOException {
        assertSameOutputAllSourceShapes("{\"arr\":[1,9223372036854775808,-9223372036854775809]}");
    }

    public void testBigIntegerInObjectInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"n":9223372036854775808}]}""");
    }

    public void testDoubleMaxValue() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":" + Double.MAX_VALUE + "}");
    }

    public void testDoubleMinPositiveValue() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":" + Double.MIN_VALUE + "}");
    }

    public void testDoubleNearUnderflow() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":5e-324}");
    }

    public void testScientificNotationExplicitPositiveSign() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":1.5e+10}");
    }

    public void testDoublePrecisionClassic() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":0.1}");
    }

    public void testDoubleDoesNotFitFloat() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":1.1}");
    }

    public void testLargeIntegerAsDouble() throws IOException {
        assertSameOutputAllSourceShapes("{\"n\":1e19}");
    }

    /**
     * Duplicate field names are rejected by {@link EscfRowBuffer} regardless of parser; SIMD must
     * fail the same way as Jackson (including after SIMD fallback).
     */
    public void testDuplicateKeysRejected() {
        String json = "{\"a\":1,\"a\":2}";
        for (SourceShape shape : SourceShape.values()) {
            BytesReference source = wrapSource(json, shape);
            Recycler<BytesRef> recycler = newRecycler();

            IllegalArgumentException simdEx = expectThrows(IllegalArgumentException.class, () -> {
                try (EscfEncoder encoder = new EscfEncoder(recycler, true)) {
                    encoder.addDocument(source, XContentType.JSON, 0);
                }
            });
            assertEquals("source shape " + shape, "Duplicate field [a]", simdEx.getMessage());

            IllegalArgumentException jacksonEx = expectThrows(IllegalArgumentException.class, () -> {
                try (EscfEncoder encoder = new EscfEncoder(recycler, false)) {
                    encoder.addDocument(source, XContentType.JSON, 0);
                }
            });
            assertEquals("source shape " + shape, "Duplicate field [a]", jacksonEx.getMessage());
        }
    }

    /**
     * Duplicate keys inside an object nested in an array are written into the KEY_VALUE blob,
     * bypassing {@link EscfRowBuffer}'s duplicate-leaf rejection at the root. Both parser paths
     * retain multiple entries for the same key.
     */
    public void testDuplicateKeysInsideArrayObjectKvBlobAreRetained() throws IOException {
        String json = "{\"items\":[{\"a\":1,\"a\":2}]}";
        List<String> simdKeys = readItemsObjectKeys(json, true);
        List<String> jacksonKeys = readItemsObjectKeys(json, false);

        assertEquals(List.of("a", "a"), simdKeys);
        assertEquals(simdKeys, jacksonKeys);
    }

    /**
     * Root-level array leaves must fire onArrayLeaf once on both parser paths.
     */
    public void testArrayLeafSinkFiresOnce() throws IOException {
        String json = "{\"tags\":[\"a\",\"b\"]}";
        for (boolean allowSimd : new boolean[] { true, false }) {
            for (SourceShape shape : SourceShape.values()) {
                BytesReference source = wrapSource(json, shape);
                Recycler<BytesRef> recycler = newRecycler();
                java.util.concurrent.atomic.AtomicInteger arrayEvents = new java.util.concurrent.atomic.AtomicInteger();

                LeafSink sink = new LeafSink() {
                    @Override
                    public boolean passRawText() {
                        return false;
                    }

                    @Override
                    public void onArrayLeaf(int columnIndex, String dottedPath) {
                        assertEquals("tags", dottedPath);
                        arrayEvents.incrementAndGet();
                    }
                };

                try (EscfEncoder encoder = new EscfEncoder(recycler, allowSimd)) {
                    encoder.parseToScratch(source, XContentType.JSON, sink);
                    encoder.commitScratchTo(0);
                    try (EscfBatch batch = encoder.buildPartition(0)) {
                        assertEquals(1, batch.docCount());
                    }
                }
                assertEquals("allowSimd=" + allowSimd + " shape=" + shape, 1, arrayEvents.get());
            }
        }
    }

    // -----------------------------------------------------------------------
    // rawTextMode: sink receives raw text for primitive values
    // -----------------------------------------------------------------------

    /**
     * With rawTextMode enabled, the direct walker should pass raw JSON text bytes
     * to the sink for numbers and booleans, and the round-trip output should still match.
     */
    public void testRawTextModeCaptures() throws IOException {
        String json = "{\"n\":42,\"d\":3.14,\"t\":true,\"f\":false,\"s\":\"hello\"}";

        for (SourceShape shape : SourceShape.values()) {
            BytesReference source = wrapSource(json, shape);
            Recycler<BytesRef> recycler = newRecycler();

            List<String> capturedPaths = new ArrayList<>();
            List<String> capturedTexts = new ArrayList<>();

            LeafSink captureSink = new LeafSink() {
                @Override
                public boolean passRawText() {
                    return true;
                }

                @Override
                public void onTextPrimitive(int columnIndex, String dottedPath, byte type, XContentString.UTF8Bytes textBytes) {
                    capturedPaths.add(dottedPath);
                    capturedTexts.add(new String(textBytes.bytes(), textBytes.offset(), textBytes.length(), StandardCharsets.UTF_8));
                }
            };

            try (EscfEncoder encoder = new EscfEncoder(recycler, true)) {
                encoder.parseToScratch(source, XContentType.JSON, captureSink);
                encoder.commitScratchTo(0);
                try (EscfBatch batch = encoder.buildPartition(0)) {
                    Map<String, Object> actual = reconstruct(batch, 0);
                    assertEquals("source shape " + shape, asMap(json), actual);
                }
            }

            assertTrue("source shape " + shape + " sink should have received callbacks", capturedPaths.size() >= 5);
            assertTrue("source shape " + shape + " sink should capture 'n'", capturedPaths.contains("n"));
            assertTrue("source shape " + shape + " sink should capture 't'", capturedPaths.contains("t"));
            int nIdx = capturedPaths.indexOf("n");
            assertEquals("source shape " + shape, "42", capturedTexts.get(nIdx));
            int tIdx = capturedPaths.indexOf("t");
            assertEquals("source shape " + shape, "true", capturedTexts.get(tIdx));
        }
    }

    // -----------------------------------------------------------------------
    // Depth limit
    // -----------------------------------------------------------------------

    /** Nesting depth exactly at the direct walker's limit (64) — SIMD path succeeds. */
    public void testDepthAtLimit() throws IOException {
        assertSameOutputAllSourceShapes(nestedObjectJson(64, 1));
    }

    /**
     * Nesting depth one past the limit (65) — direct walker throws, fallback to Jackson succeeds.
     */
    public void testDepthJustOverLimit() throws IOException {
        assertSameOutputAllSourceShapes(nestedObjectJson(65, 1));
    }

    /**
     * A document exceeding the maximum nesting depth (64) should cause the direct walker to throw,
     * triggering a fallback to Jackson which still produces correct output.
     */
    public void testExcessiveDepthFallsBack() throws IOException {
        StringBuilder sb = new StringBuilder();
        int depth = 70;
        for (int i = 0; i < depth; i++) {
            sb.append("{\"l").append(i).append("\":");
        }
        sb.append("1");
        for (int i = 0; i < depth; i++) {
            sb.append("}");
        }
        assertSameOutputAllSourceShapes(sb.toString());
    }

    public void testArraysPastMaxDepthFallBackToJackson() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        String json = "{\"a\":" + "[".repeat(70) + "1" + "]".repeat(70) + "}";
        try (TestWalker walker = new TestWalker()) {
            JsonParsingException e = expectThrows(JsonParsingException.class, () -> walker.add(json));
            assertTrue(e.getMessage(), e.getMessage().contains("maximum nesting depth"));
        }
        assertSameOutputAllSourceShapes(json);
    }

    // -----------------------------------------------------------------------
    // Whitespace handling
    // -----------------------------------------------------------------------

    public void testWhitespaceInDocument() throws IOException {
        assertSameOutputAllSourceShapes("""
            { "a" : 1 , "b" : "two" , "c" : [ 1 , 2 ] }""");
    }

    // -----------------------------------------------------------------------
    // Multiple fields with same prefix (hash-table stress)
    // -----------------------------------------------------------------------

    public void testManyFieldsStressNameCache() throws IOException {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < 100; i++) {
            if (i > 0) sb.append(",");
            sb.append("\"field_").append(i).append("\":").append(i);
        }
        sb.append("}");
        assertSameOutputAllSourceShapes(sb.toString());
    }

    // -----------------------------------------------------------------------
    // Escaped string values (not just field names)
    // -----------------------------------------------------------------------

    public void testEscapedStringValues() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"msg":"line1\\nline2","path":"C:\\\\Users\\\\file"}""");
    }

    public void testEscapedQuoteInValue() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"q":"say \\"hello\\""}""");
    }

    // -----------------------------------------------------------------------
    // Boolean and null arrays
    // -----------------------------------------------------------------------

    public void testBooleanArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"flags":[true,false,true]}""");
    }

    public void testNullArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"nils":[null,null]}""");
    }

    public void testMixedNullsInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"mix":[1,null,"x",true]}""");
    }

    // -----------------------------------------------------------------------
    // Nested arrays: deeper recursion and mixed shapes
    // -----------------------------------------------------------------------

    public void testTriplyNestedArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"deep":[[[1,2],[3,4]],[[5,6]]]}""");
    }

    public void testArrayOfArraysOfObjects() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"data":[[{"x":1},{"x":2}],[{"x":3}]]}""");
    }

    public void testNestedArraysWithStrings() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"m":[["a","b"],["c","d","e"]]}""");
    }

    public void testEmptyNestedArrays() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"e":[[],[]]}""");
    }

    public void testMixedNestedArrayDepths() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"mix":[1,[2,3],[[4]]]}""");
    }

    // -----------------------------------------------------------------------
    // Objects inside arrays: key-value serialization edge cases
    // -----------------------------------------------------------------------

    public void testObjectInArrayWithEscapedStringValue() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"msg":"hello\\nworld"}]}""");
    }

    public void testObjectInArrayWithLongEscapedStringValue() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        try (TestWalker walker = new TestWalker()) {
            walker.add("{\"items\":[{\"msg\":\"" + "line\\n".repeat(64) + "\"}]}");
            walker.assertMatchesJackson();
        }
    }

    public void testObjectInArrayWithEscapedKey() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"line\\none":42}]}""");
    }

    public void testObjectsInArrayInsideObjectInArray() throws IOException {
        assumeTrue("only the simdjson path walks documents directly", EscfEncoder.isSimdEnabled());
        try (TestWalker walker = new TestWalker()) {
            walker.add("""
                {"a":[{"b":[{"c":"one"},{"d":2}],"e":"after"},{"b":[{"c":"three"}]}]}""");
            walker.assertMatchesJackson();
        }
    }

    public void testObjectInArrayWithArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"tags":["a","b"],"n":1}]}""");
    }

    public void testObjectInArrayWithNestedObject() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"inner":{"deep":true}}]}""");
    }

    public void testObjectInArrayWithAllTypes() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"s":"hi","n":42,"d":1.5,"t":true,"f":false,"nl":null}]}""");
    }

    public void testObjectInArrayWithFloat() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"pi":3.14},{"e":2.718}]}""");
    }

    public void testObjectInArrayWithScientificNotation() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"items":[{"big":1.5e10},{"small":2.5e-3}]}""");
    }

    // -----------------------------------------------------------------------
    // Large arrays (trigger dynamic resizing past ARRAY_INIT_CAP of 16)
    // -----------------------------------------------------------------------

    public void testLargeIntArray() throws IOException {
        StringBuilder sb = new StringBuilder("{\"vals\":[");
        for (int i = 0; i < 50; i++) {
            if (i > 0) sb.append(",");
            sb.append(i);
        }
        sb.append("]}");
        assertSameOutputAllSourceShapes(sb.toString());
    }

    public void testLargeStringArray() throws IOException {
        StringBuilder sb = new StringBuilder("{\"tags\":[");
        for (int i = 0; i < 30; i++) {
            if (i > 0) sb.append(",");
            sb.append("\"item").append(i).append("\"");
        }
        sb.append("]}");
        assertSameOutputAllSourceShapes(sb.toString());
    }

    public void testLargeObjectArray() throws IOException {
        StringBuilder sb = new StringBuilder("{\"items\":[");
        for (int i = 0; i < 20; i++) {
            if (i > 0) sb.append(",");
            sb.append("{\"i\":").append(i).append(",\"s\":\"v").append(i).append("\"}");
        }
        sb.append("]}");
        assertSameOutputAllSourceShapes(sb.toString());
    }

    // -----------------------------------------------------------------------
    // Number edge cases in arrays
    // -----------------------------------------------------------------------

    public void testNegativeNumbersInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[-1,-42,-999999999999]}""");
    }

    public void testMixedIntLongArray() throws IOException {
        long bigLong = (long) Integer.MAX_VALUE + 100;
        assertSameOutputAllSourceShapes("{\"vals\":[1," + bigLong + ",2]}");
    }

    public void testScientificNotationInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[1.5e10,2.5e-3,1E2]}""");
    }

    public void testNegativeFloatInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[-3.14,-1.5e10]}""");
    }

    public void testZeroVariantsInArray() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"vals":[0,0.0]}""");
    }

    public void testLongBoundariesInArray() throws IOException {
        assertSameOutputAllSourceShapes("{\"vals\":[" + Long.MIN_VALUE + "," + Long.MAX_VALUE + "]}");
    }

    // -----------------------------------------------------------------------
    // Multiple escaped fields in a single document
    // -----------------------------------------------------------------------

    public void testMultipleEscapedFieldNames() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"line\\none":1,"tab\\there":2,"quote\\"s":3}""");
    }

    public void testMultipleEscapedStringValues() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":"x\\ny","b":"p\\tq","c":"m\\"n"}""");
    }

    // -----------------------------------------------------------------------
    // Multi-doc with escaped strings across documents
    // -----------------------------------------------------------------------

    public void testMultiDocEscapedStrings() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"msg":"hello\\nworld"}""", """
            {"path":"C:\\\\Users\\\\file"}""", """
            {"q":"say \\"hi\\""}""");
    }

    // -----------------------------------------------------------------------
    // Edge case: single-field documents
    // -----------------------------------------------------------------------

    public void testSingleStringField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"k":"v"}""");
    }

    public void testSingleIntField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"n":0}""");
    }

    public void testSingleBoolField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"b":true}""");
    }

    public void testSingleNullField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"n":null}""");
    }

    public void testSingleArrayField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"a":[1]}""");
    }

    public void testSingleNestedObjectField() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"o":{"k":"v"}}""");
    }

    // -----------------------------------------------------------------------
    // Edge case: empty document
    // -----------------------------------------------------------------------

    public void testEmptyDocument() throws IOException {
        assertSameOutputAllSourceShapes("""
            {}""");
    }

    // -----------------------------------------------------------------------
    // Complex real-world-like documents
    // -----------------------------------------------------------------------

    public void testClickBenchLikeDocument() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"WatchID":6655575552203051000,"JavaEnable":1,"Title":"Candidate for \\"best\\" role",\
            "GoodEvent":1,"EventTime":"2013-07-15T00:00:00","CounterID":57,\
            "ClientIP":1111111111,"RegionID":229,"UserID":-5765445394498964000,\
            "URL":"http://example.com/path?q=hello\\u0026world",\
            "Referer":"","IsRefresh":0,"Hits":[1,2,3],\
            "Extra":{"nested":true,"tags":["a","b"]}}""");
    }

    public void testDocumentWithAllValueTypes() throws IOException {
        assertSameOutputAllSourceShapes("""
            {"str":"hello","escaped_str":"line\\none","int":42,"neg_int":-7,\
            "long":9999999999999,"float":1.5,"double":1.23456789012345,\
            "sci":1.5e10,"neg_sci":-2.5e-3,"true":true,"false":false,"null":null,\
            "empty_obj":{},"nested":{"a":1},"empty_arr":[],"int_arr":[1,2,3],\
            "str_arr":["x","y"],"mixed_arr":[1,"two",true,null],\
            "nested_arr":[[1],[2,3]],"obj_arr":[{"k":"v"},{"k2":42}]}""");
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private enum SourceShape {
        ZERO_OFFSET,
        NON_ZERO_OFFSET,
        COMPOSITE
    }

    /**
     * Encodes each JSON document under zero-offset, non-zero-offset, and composite
     * {@link BytesReference} shapes and asserts SIMD ≡ Jackson for each.
     */
    private static void assertSameOutputAllSourceShapes(String... jsonDocs) throws IOException {
        for (SourceShape shape : SourceShape.values()) {
            List<BytesReference> sources = new ArrayList<>(jsonDocs.length);
            for (String doc : jsonDocs) {
                sources.add(wrapSource(doc, shape));
            }
            try {
                compareSimdAndJackson(sources);
            } catch (AssertionError e) {
                throw new AssertionError("source shape " + shape + ": " + e.getMessage(), e);
            }
        }
    }

    /** Encodes each JSON string as a zero-offset {@link BytesArray} and asserts SIMD ≡ Jackson. */
    private static void assertSameOutput(String... jsonDocs) throws IOException {
        List<BytesReference> sources = new ArrayList<>(jsonDocs.length);
        for (String doc : jsonDocs) {
            sources.add(new BytesArray(doc));
        }
        compareSimdAndJackson(sources);
    }

    private static BytesReference wrapSource(String json, SourceShape shape) {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        return switch (shape) {
            case ZERO_OFFSET -> new BytesArray(bytes);
            case NON_ZERO_OFFSET -> {
                byte[] padding = new byte[32];
                byte[] combined = Arrays.copyOf(padding, padding.length + bytes.length);
                System.arraycopy(bytes, 0, combined, padding.length, bytes.length);
                yield new BytesArray(combined, padding.length, bytes.length);
            }
            case COMPOSITE -> {
                int mid = Math.max(1, bytes.length / 2);
                yield CompositeBytesReference.of(new BytesArray(bytes, 0, mid), new BytesArray(bytes, mid, bytes.length - mid));
            }
        };
    }

    /**
     * Encodes documents with {@link SimdJsonDirectWalker} alone, sharing buffers across documents as {@link EscfEncoder} does. A
     * document the walker cannot handle throws, where the encoder would fall back to Jackson.
     */
    private static final class TestWalker implements Releasable {
        private final JsonDocumentParser docParser = SimdJsonParserPool.getDefault().forCurrentThread();
        private final EscfBatchBuilder backend = new EscfBatchBuilder(newRecycler());
        private final EscfArrayAccumulators arrayAccumulators = new EscfArrayAccumulators();
        private final StringBuilder doubleBuffer = new StringBuilder(SourceBatchEncodeHelper.MAX_DOUBLE_RENDERING_LENGTH);
        private final List<String> committed = new ArrayList<>();

        void add(String json) {
            add(json, LeafSink.NO_OP);
        }

        void add(String json, LeafSink sink) {
            byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
            EscfRowBuffer row = backend.beginRow();
            boolean rawTextMode = sink != LeafSink.NO_OP && sink.passRawText();
            EscfDocumentHandler handler = new EscfDocumentHandler(
                row,
                backend,
                sink,
                rawTextMode,
                Set.of(),
                false,
                doubleBuffer,
                arrayAccumulators
            );
            docParser.parseDocument(bytes, 0, bytes.length, handler);
            row.finishRow();
            backend.commit(0);
            committed.add(json);
        }

        /** Asserts that every committed document reads back as the Jackson-only encoder encodes it. */
        void assertMatchesJackson() throws IOException {
            try (EscfEncoder jacksonEncoder = new EscfEncoder(newRecycler(), false)) {
                for (String json : committed) {
                    jacksonEncoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
                }
                try (EscfBatch walked = backend.buildPartition(0); EscfBatch expected = jacksonEncoder.buildPartition(0)) {
                    assertEquals("doc count mismatch", expected.docCount(), walked.docCount());
                    for (int i = 0; i < expected.docCount(); i++) {
                        assertEquals("row " + i + " mismatch", reconstruct(expected, i), reconstruct(walked, i));
                    }
                }
            }
        }

        @Override
        public void close() {
            backend.close();
        }
    }

    /**
     * Encodes {@code sources} through both the SIMD-enabled and the Jackson-only encoder and
     * asserts that every row's decoded source map is identical.
     */
    private static void compareSimdAndJackson(List<BytesReference> sources) throws IOException {
        Recycler<BytesRef> recycler = newRecycler();

        try (var simdEncoder = new EscfEncoder(recycler, true); var jacksonEncoder = new EscfEncoder(recycler, false)) {
            for (BytesReference source : sources) {
                simdEncoder.addDocument(source, XContentType.JSON, 0);
                jacksonEncoder.addDocument(source, XContentType.JSON, 0);
            }

            try (EscfBatch simdBatch = simdEncoder.buildPartition(0); EscfBatch jacksonBatch = jacksonEncoder.buildPartition(0)) {
                assertEquals("doc count mismatch", jacksonBatch.docCount(), simdBatch.docCount());
                for (int i = 0; i < jacksonBatch.docCount(); i++) {
                    Map<String, Object> simdRow = reconstruct(simdBatch, i);
                    Map<String, Object> jacksonRow = reconstruct(jacksonBatch, i);
                    assertEquals("row " + i + " mismatch", jacksonRow, simdRow);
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

    private static Map<String, Object> asMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    private static Recycler<BytesRef> newRecycler() {
        return new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
    }

    private static List<String> readItemsObjectKeys(String json, boolean allowSimd) throws IOException {
        Recycler<BytesRef> recycler = newRecycler();
        try (EscfEncoder encoder = new EscfEncoder(recycler, allowSimd)) {
            encoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
            try (EscfBatch batch = encoder.buildPartition(0)) {
                int itemsCol = findColumn(batch, "items");
                ArrayReader array = batch.rowCursor().advanceTo(0).getArrayValue(itemsCol);
                assertTrue(array.next());
                KeyValueReader kv = array.nestedKeyValue();
                List<String> keys = new ArrayList<>();
                while (kv.next()) {
                    keys.add(kv.key());
                }
                return keys;
            }
        }
    }

    private static int findColumn(EscfBatch batch, String path) {
        for (int col = 0; col < batch.columnCount(); col++) {
            if (path.equals(batch.schema().getFullPath(col))) {
                return col;
            }
        }
        fail("column not found: " + path);
        return -1;
    }

    /** Builds {@code {"l0":{"l1":...:leaf}}} with {@code depth} nested object wrappers. */
    private static String nestedObjectJson(int depth, int leafValue) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            sb.append("{\"l").append(i).append("\":");
        }
        sb.append(leafValue);
        sb.repeat("}", Math.max(0, depth));
        return sb.toString();
    }

    /** Builds a JSON object whose UTF-8 encoding length is exactly {@code targetLen}. */
    private static String jsonOfLength(int targetLen) {
        String prefix = "{\"d\":\"";
        String suffix = "\"}";
        int padding = targetLen - prefix.length() - suffix.length();
        assert padding >= 0 : "targetLen too small: " + targetLen;
        return prefix + "x".repeat(padding) + suffix;
    }
}
