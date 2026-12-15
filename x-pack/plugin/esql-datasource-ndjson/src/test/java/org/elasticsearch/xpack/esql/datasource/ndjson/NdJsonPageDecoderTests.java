/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.util.JsonParserDelegate;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.datasources.CountingBreaker;
import org.elasticsearch.xpack.esql.datasources.DeclaredSchemaValidator;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorExcerpts;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.hamcrest.Matchers;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongPredicate;

/**
 * Targeted unit tests for {@link NdJsonPageDecoder}: keyword-scratch reuse, how a record's shape maps onto the
 * schema's columns, declared formats, and block-builder allocation sizing. Sibling
 * {@link NdJsonPageIteratorTests} covers end-to-end correctness across types.
 */
public class NdJsonPageDecoderTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * The non-strict {@link ErrorPolicy} tests below emit response-header warnings via
     * {@code HeaderWarning.addWarning(...)}; drop them so the parent {@code ensureNoWarnings} post-check passes.
     */
    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    /**
     * The decoded bytes must match the previous {@code new BytesRef(str)} encoding for every
     * Unicode shape that NDJSON exposes: ASCII, multi-byte UTF-8 (Latin/CJK), surrogate pairs
     * (emoji), embedded controls, and the empty string.
     */
    public void testKeywordEncodingMatchesNewBytesRef() throws IOException {
        List<String> values = List.of(
            "",
            "ascii",
            "café",                 // 2-byte UTF-8
            "汉字",                  // 3-byte UTF-8
            "🚀rocket",              // surrogate pair (4-byte UTF-8) at start
            "tail🚀",                // surrogate pair at end
            "mix-ascii-汉字-🚀-end",   // mixed
            "with\ttab and\nnewline" // control chars
        );

        List<BytesRef> decoded = decodeKeywords(values);
        assertEquals(values.size(), decoded.size());
        for (int i = 0; i < values.size(); i++) {
            BytesRef expected = new BytesRef(values.get(i));
            assertEquals("row " + i + " bytes mismatch", expected, decoded.get(i));
            // Cross-check via UTF-8 String round-trip in case BytesRef.equals had a bug; cheap belt-and-braces.
            assertEquals("row " + i + " string round-trip", values.get(i), decoded.get(i).utf8ToString());
        }
    }

    /**
     * Multi-value (JSON array) keywords share one scratch within a position entry. Each element
     * must be copied into the {@link org.elasticsearch.common.util.BytesRefArray} before the
     * scratch is overwritten by the next element, so the resulting MV block must contain all
     * values intact.
     */
    public void testKeywordMvArrayRoundTrips() throws IOException {
        String ndjson = "{\"k\":[\"a\",\"b\",\"c\"]}\n"
            + "{\"k\":[\"long-string-one\",\"long-string-two\"]}\n"
            + "{\"k\":[\"汉字\",\"🚀\",\"x\"]}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("k", DataType.KEYWORD)))) {
            assertNotNull("page expected", page);
            assertEquals(3, page.getPositionCount());
            BytesRefBlock block = page.getBlock(0);
            BytesRef scratch = new BytesRef();

            assertMvAt(block, 0, scratch, List.of("a", "b", "c"));
            assertMvAt(block, 1, scratch, List.of("long-string-one", "long-string-two"));
            assertMvAt(block, 2, scratch, List.of("汉字", "🚀", "x"));
        }
    }

    /**
     * The buffer is grown only when a value exceeds the largest UTF-8 length seen so far. After
     * decoding a long row, subsequent shorter rows must reuse the same backing array, and the
     * long row itself must still decode to the exact bytes of the source value (catching any bug
     * in offset/length bookkeeping when the buffer is grown in the same call that fills it).
     */
    public void testScratchBufferGrowsOnDemandAndStaysGrown() throws Exception {
        String longValue = "x".repeat(2048);
        String shortValue = "y";
        String ndjson = "{\"k\":\"" + longValue + "\"}\n" + "{\"k\":\"" + shortValue + "\"}\n" + "{\"k\":\"" + shortValue + "\"}\n";

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null, // DateFormatter
                List.of(attribute("k", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://growth",
                new NdJsonReaderCounters()
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(3, page.getPositionCount());
                BytesRefBlock block = page.getBlock(0);
                BytesRef scratch = new BytesRef();
                assertEquals(new BytesRef(longValue), BytesRef.deepCopyOf(block.getBytesRef(0, scratch)));
                assertEquals(new BytesRef(shortValue), BytesRef.deepCopyOf(block.getBytesRef(1, scratch)));
                assertEquals(new BytesRef(shortValue), BytesRef.deepCopyOf(block.getBytesRef(2, scratch)));
            }
            // Capacity is rounded up via UnicodeUtil.maxUTF8Length(charLen) = 3 * charLen; bind the
            // assertion to that formula so a future change that sizes to exact UTF-8 length (which
            // would silently force a re-grow on any non-ASCII follow-up) trips the test.
            int capacityAfter = scratchCapacity(decoder);
            assertTrue(
                "scratch must have grown to fit the long value (3 * charLen), got capacity " + capacityAfter,
                capacityAfter >= 3 * longValue.length()
            );
        }
    }

    /**
     * Interior streaming chunks must not warn for a declared column that is merely absent from this
     * chunk. Gzip/zstd clamp-to-compressed-size fills often decode only the first record of a sparse
     * overlay; the column appears later.
     */
    public void testAbsentDeclaredColumnWarningSkippedWhenNotFileFinal() throws IOException {
        String ndjson = "{\"id\":1}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("id", DataType.LONG), attribute("spin_id", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://overlay-chunk",
                new NdJsonReaderCounters(),
                warnings::add
            )
        ) {
            decoder.setReportAbsentDeclaredColumns(false);
            try (Page page = decoder.decodePage()) {
                assertEquals(1, page.getPositionCount());
            }
        }
        assertTrue(warnings.isEmpty());
    }

    /**
     * File-final (and whole-file) decoders still warn when a declared column never appears.
     */
    public void testAbsentDeclaredColumnWarningFiresWhenFileFinal() throws IOException {
        String ndjson = "{\"id\":1}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("id", DataType.LONG), attribute("spin_id", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://overlay-file",
                new NdJsonReaderCounters(),
                warnings::add
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertEquals(1, page.getPositionCount());
            }
        }
        assertEquals(List.of(SkipWarnings.absentColumnMessage("spin_id")), warnings);
    }

    /**
     * Two keyword columns on the same row share one scratch. A missing copy in
     * {@link org.elasticsearch.common.util.BytesRefArray#append(BytesRef)} would surface here as
     * the first column adopting the second column's value (or vice versa). Complements the
     * MV-within-one-column scenario.
     */
    public void testScratchReuseAcrossMultipleKeywordColumns() throws IOException {
        String ndjson = "{\"k1\":\"alpha\",\"k2\":\"beta\"}\n"
            + "{\"k1\":\"gamma\",\"k2\":\"delta-longer-than-gamma\"}\n"
            + "{\"k1\":\"epsilon-longer-than-zeta\",\"k2\":\"zeta\"}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("k1", DataType.KEYWORD), attribute("k2", DataType.KEYWORD)))) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            BytesRefBlock k1 = page.getBlock(0);
            BytesRefBlock k2 = page.getBlock(1);
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("alpha"), BytesRef.deepCopyOf(k1.getBytesRef(0, scratch)));
            assertEquals(new BytesRef("beta"), BytesRef.deepCopyOf(k2.getBytesRef(0, scratch)));
            assertEquals(new BytesRef("gamma"), BytesRef.deepCopyOf(k1.getBytesRef(1, scratch)));
            assertEquals(new BytesRef("delta-longer-than-gamma"), BytesRef.deepCopyOf(k2.getBytesRef(1, scratch)));
            assertEquals(new BytesRef("epsilon-longer-than-zeta"), BytesRef.deepCopyOf(k1.getBytesRef(2, scratch)));
            assertEquals(new BytesRef("zeta"), BytesRef.deepCopyOf(k2.getBytesRef(2, scratch)));
        }
    }

    /**
     * Decoding only non-keyword fields must not allocate the scratch backing array — it should
     * stay at {@link BytesRef#EMPTY_BYTES} (length 0). Confirms the scratch is allocated lazily
     * via the keyword path, not in the decoder constructor.
     */
    public void testScratchNotGrownWhenNoKeywordFields() throws Exception {
        String ndjson = "{\"i\":1}\n{\"i\":2}\n{\"i\":3}\n";

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null, // DateFormatter
                List.of(attribute("i", DataType.INTEGER)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://no-keyword",
                new NdJsonReaderCounters()
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(3, page.getPositionCount());
            }
            assertEquals("scratch must remain empty when no keyword fields are decoded", 0, scratchCapacity(decoder));
        }
    }

    // -----------------------------------------------------------------------------------------

    private List<BytesRef> decodeKeywords(List<String> values) throws IOException {
        StringBuilder sb = new StringBuilder();
        for (String v : values) {
            // Manual JSON-encode of the value: escape backslash and quote and a few controls.
            sb.append("{\"k\":\"");
            for (int i = 0; i < v.length(); i++) {
                char c = v.charAt(i);
                switch (c) {
                    case '\\' -> sb.append("\\\\");
                    case '"' -> sb.append("\\\"");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> sb.append(c);
                }
            }
            sb.append("\"}\n");
        }

        try (Page page = decodePage(sb.toString(), List.of(attribute("k", DataType.KEYWORD)))) {
            assertNotNull(page);
            assertEquals(values.size(), page.getPositionCount());
            BytesRefBlock block = page.getBlock(0);
            BytesRef scratch = new BytesRef();
            List<BytesRef> out = new ArrayList<>(values.size());
            for (int i = 0; i < block.getPositionCount(); i++) {
                BytesRef ref = block.getBytesRef(block.getFirstValueIndex(i), scratch);
                out.add(BytesRef.deepCopyOf(ref));
            }
            return out;
        }
    }

    /**
     * A dotted-prefix column such as {@code address.city} builds a structural (intermediate) decoder node with no
     * scalar block builder of its own. When a row provides a JSON {@code null} where an object was expected, the
     * leaf columns must be filled with null for that row instead of throwing a {@link NullPointerException}.
     * Regression test for https://github.com/elastic/elasticsearch/issues/152574. A JSON {@code null} is a common,
     * legitimate shape (e.g. an intermittently-null nested object) and stays silent under every {@link ErrorPolicy}
     * Unlike an actual scalar value where an object was expected, that is skipped and null-filled under every
     * {@link ErrorPolicy}, including STRICT.
     * <p>
     * This drives the decoder with an explicit dotted schema, i.e., the planner-resolved (bound) read-schema path
     * where {@code address} exists only as a nested-object prefix. It deliberately does not go through per-file
     * schema inference. A sampled file that mixes a scalar and an object at the same name infers both the
     * scalar column and the dotted children (see {@link NdJsonSchemaInferrerTests#testScalarAndObjectCoexist});
     * that interaction is exercised end-to-end in the iterator tests.
     */
    public void testNullWhereNestedObjectExpected() throws IOException {
        String ndjson = "{\"address\": {\"city\": \"NYC\", \"zip\": \"10001\"}}\n"
            + "{\"address\": null}\n"
            + "{\"address\": {\"city\": \"London\", \"zip\": \"SW1A\"}}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("address.city", DataType.KEYWORD), attribute("address.zip", DataType.KEYWORD)),
                ErrorPolicy.STRICT
            )
        ) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            BytesRefBlock city = page.getBlock(0);
            BytesRefBlock zip = page.getBlock(1);
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("NYC"), BytesRef.deepCopyOf(city.getBytesRef(0, scratch)));
            assertEquals(new BytesRef("10001"), BytesRef.deepCopyOf(zip.getBytesRef(0, scratch)));
            assertTrue("null object row -> city null", city.isNull(1));
            assertTrue("null object row -> zip null", zip.isNull(1));
            assertEquals(new BytesRef("London"), BytesRef.deepCopyOf(city.getBytesRef(2, scratch)));
            assertEquals(new BytesRef("SW1A"), BytesRef.deepCopyOf(zip.getBytesRef(2, scratch)));
        }
    }

    /**
     * A column whose schema name is dotted ({@code a.b}) must be reachable when a record spells it as a single flat
     * JSON key ({@code {"a.b":1}}), not only as the nested object ({@code {"a":{"b":1}}}). Indexing the same bytes
     * dot-expands the flat spelling into the nested field, so a schema-on-read of the file must agree: the value is
     * decoded into the same output column, never silently null.
     */
    public void testFlatDottedFieldSpellingDecodesIntoDottedColumn() throws IOException {
        String ndjson = "{\"a.b\":1}\n{\"a.b\":2}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            assertFalse("flat a.b present at row 0", ab.isNull(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertFalse("flat a.b present at row 1", ab.isNull(1));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(1)));
        }
    }

    /**
     * A file mixing both spellings across records ({@code {"a":{"b":1}}} then {@code {"a.b":2}}) must decode every
     * record into the one output column, regardless of which spelling each record used.
     */
    public void testMixedDottedAndNestedSpellingsAcrossRecords() throws IOException {
        String ndjson = "{\"a\":{\"b\":1}}\n{\"a.b\":2}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            assertFalse("nested a.b present at row 0", ab.isNull(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertFalse("flat a.b present at row 1", ab.isNull(1));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(1)));
        }
    }

    /**
     * A deeper dotted column ({@code a.b.c}) must resolve from a flat spelling of any depth: fully flat
     * ({@code {"a.b.c":1}}), fully nested ({@code {"a":{"b":{"c":2}}}}), and a mixed flat-prefix-plus-nested-
     * remainder ({@code {"a.b":{"c":3}}}). All reach the one output column.
     */
    public void testDeepDottedColumnResolvesFromEverySpelling() throws IOException {
        String ndjson = "{\"a.b.c\":1}\n{\"a\":{\"b\":{\"c\":2}}}\n{\"a.b\":{\"c\":3}}\n{\"a\":{\"b.c\":4}}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b.c", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            LongBlock abc = page.getBlock(0);
            for (int p = 0; p < 4; p++) {
                assertFalse("a.b.c present at row " + p, abc.isNull(p));
                assertEquals(p + 1L, abc.getLong(abc.getFirstValueIndex(p)));
            }
        }
    }

    /**
     * A scalar {@code languages} beside {@code languages.long} shares one node that is both a leaf and a prefix.
     * The flat key {@code "languages.long"} reaches {@code languages → long} via {@code resolveDottedPath}. Both
     * columns decode from a single record.
     */
    public void testScalarSiblingAndDottedColumnBothDecode() throws IOException {
        String ndjson = "{\"languages\":5,\"languages.long\":42}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("languages", DataType.LONG), attribute("languages.long", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock languages = page.getBlock(0);
            LongBlock languagesLong = page.getBlock(1);
            assertEquals(5L, languages.getLong(languages.getFirstValueIndex(0)));
            assertEquals(42L, languagesLong.getLong(languagesLong.getFirstValueIndex(0)));
        }
    }

    /**
     * A flat dotted key nested deeper than the schema's leaf ({@code a.b.c} against a scalar schema leaf
     * {@code a.b}) is unreachable: the path walk cannot continue past the leaf (a leaf has no children), so the
     * key is treated as unprojected and the cell is null, exactly as an unknown field null-fills.
     */
    public void testFlatKeyDeeperThanSchemaLeafIsNull() throws IOException {
        String ndjson = "{\"a.b.c\":1}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            assertTrue("a.b unreachable from deeper flat key -> null", ab.isNull(0));
        }
    }

    /**
     * An array of objects at an ancestor of a leaf-and-prefix node ({@code x.a} beside {@code x.a.b}) opens a
     * multivalue entry on both columns. An element that fills only one of them leaves the other entry empty; that
     * empty entry is cancelled without claiming, and the end-of-record fill supplies the null so the row stays
     * one position per column. A sibling {@code id} pins alignment.
     */
    public void testSparseObjectArrayOnLeafAndPrefixNullFillsTheUnfilledColumn() throws IOException {
        String ndjson = "{\"x\":[{\"a\":1}],\"id\":10}\n" + "{\"x\":[{\"a\":{\"b\":2}}],\"id\":20}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("x.a", DataType.LONG), attribute("x.a.b", DataType.LONG), attribute("id", DataType.LONG))
            )
        ) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock xa = page.getBlock(0);
            LongBlock xab = page.getBlock(1);
            LongBlock id = page.getBlock(2);
            assertEquals(1L, xa.getLong(xa.getFirstValueIndex(0)));
            assertTrue("object-array element with only x.a leaves x.a.b null", xab.isNull(0));
            assertTrue("object-array element with only x.a.b leaves x.a null", xa.isNull(1));
            assertEquals(2L, xab.getLong(xab.getFirstValueIndex(1)));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * A later object at a leaf-and-prefix node whose scalar is already claimed still populates dotted children.
     * {@code {"a.b":1,"a":{"b":{"c":2}}}} with columns {@code a.b} and {@code a.b.c} fills both; a sibling
     * {@code id} pins alignment.
     * <p>
     * The second record reaches the plain node {@code a} twice, which needs a heterogeneous array rather than the
     * key {@code a} twice: a node is reachable from one object by exactly one spelling, so two occurrences of a
     * plain node within a record are either two array elements or a repeated literal key, and the repeated key is
     * rejected (see {@link #testRepeatedLiteralKeyIsRejected}). A dotted node has both spellings and so takes the
     * first record's form.
     */
    public void testLaterObjectAtClaimedDualNodeStillDecodesDescendants() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":{\"b\":{\"c\":2}},\"id\":10}\n" + "{\"a\":[1,{\"b\":2}],\"id\":20}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(
                    attribute("a.b", DataType.LONG),
                    attribute("a.b.c", DataType.LONG),
                    attribute("a", DataType.LONG),
                    attribute("id", DataType.LONG)
                )
            )
        ) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock abc = page.getBlock(1);
            LongBlock a = page.getBlock(2);
            LongBlock id = page.getBlock(3);
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(2L, abc.getLong(abc.getFirstValueIndex(0)));
            assertTrue(a.isNull(0));
            assertTrue(abc.isNull(1));
            assertEquals(1L, a.getLong(a.getFirstValueIndex(1)));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(1)));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * A later empty array on a prefix must not append a second position on a descendant a flat spelling already
     * filled. {@code {"a.b":1,"a":[]}} keeps {@code a.b=1} aligned with {@code id}.
     */
    public void testLaterEmptyArrayOnPrefixDoesNotAddPosition() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":[],\"id\":10}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(1, ab.getValueCount(0));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * A later array of objects at a leaf-and-prefix node whose scalar is already claimed still populates
     * dotted children, the same as a later object does: {@code {"a.b":1,"a":{"b":[{"c":2}]}}} fills {@code a.b}
     * from the flat spelling and {@code a.b.c} from the array element. A sibling {@code id} pins alignment.
     */
    public void testLaterObjectArrayAtClaimedDualNodeStillDecodesDescendants() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":{\"b\":[{\"c\":2}]},\"id\":10}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(
                    attribute("a", DataType.LONG),
                    attribute("a.b", DataType.LONG),
                    attribute("a.b.c", DataType.LONG),
                    attribute("id", DataType.LONG)
                )
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock a = page.getBlock(0);
            LongBlock ab = page.getBlock(1);
            LongBlock abc = page.getBlock(2);
            LongBlock id = page.getBlock(3);
            assertTrue(a.isNull(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(2L, abc.getLong(abc.getFirstValueIndex(0)));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * A later array of objects on a prefix merges into a descendant a flat spelling already filled:
     * {@code {"a.b":1,"a":[{"b":2}]}} yields {@code [1, 2]} on {@code a.b}, one position, aligned with {@code id}.
     */
    public void testLaterObjectArrayOnPrefixMergesIntoClaimedDescendant() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":[{\"b\":2}],\"id\":10}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(2, ab.getValueCount(0));
            int first = ab.getFirstValueIndex(0);
            assertEquals(1L, ab.getLong(first));
            assertEquals(2L, ab.getLong(first + 1));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * An empty array contributes nothing and does not claim the leaf's cell, so a later spelling in the same
     * record still fills it: ingest with {@code subobjects: false} indexes {@code {"a.b":[],"a":[{"b":1}]}} as
     * {@code a.b=[1]}, not as a null (see {@code NdJsonIngestParityTests}). Claiming the cell eagerly would both
     * pin the column to null against that value and, since a null cannot be reopened to gain values, leave the
     * following array with no open entry to append into, which starts a SECOND position for the column and
     * leaves it one longer than its siblings.
     * <p>
     * Both spellings of the empty array reach the same leaf ({@code "a.b":[]} flat, {@code "a":[]} on the
     * prefix), and the deeper {@code a.b.c} case pins the behavior below the array's own node. A sibling
     * {@code id} column pins the alignment.
     */
    public void testEmptyArrayDoesNotClaimTheCellAgainstALaterValue() throws IOException {
        String ndjson = "{\"a.b\":[],\"a\":[{\"b\":1}],\"id\":10}\n" + "{\"a\":[],\"a.b\":2,\"id\":20}\n" + "{\"a.b\":[],\"id\":30}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals("[] must not add a position of its own", 3, ab.getPositionCount());
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(1, ab.getValueCount(0));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(1)));
            assertTrue("[] alone leaves the cell to the end-of-record fill", ab.isNull(2));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
            assertEquals(30L, id.getLong(id.getFirstValueIndex(2)));
        }

        String deeper = "{\"a.b.c\":[],\"a\":[{\"b\":{\"c\":1}}],\"id\":10}\n";
        try (Page page = decodePage(deeper, List.of(attribute("a.b.c", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock abc = page.getBlock(0);
            assertEquals(1L, abc.getLong(abc.getFirstValueIndex(0)));
            assertEquals(10L, ((LongBlock) page.getBlock(1)).getLong(0));
        }
    }

    /**
     * An array of empty objects contributes no leaf values and does not claim the cell, so a later spelling
     * in the same record still fills it. Claiming the empty child entry as null would pin the cell: a null
     * cannot be reopened, so the later value would be dropped. A JSON null inside an object-array element
     * and a sibling field that fills a different child are the same empty-entry shape. A sibling {@code id}
     * column pins the alignment.
     */
    public void testEmptyObjectArrayDoesNotClaimTheCellAgainstALaterValue() throws IOException {
        String ndjson = "{\"a\":[{}],\"a.b\":1,\"id\":10}\n"
            + "{\"a.b\":2,\"a\":[{}],\"id\":20}\n"
            + "{\"a\":[{\"b\":null}],\"a.b\":3,\"id\":30}\n"
            + "{\"a\":[{\"c\":1}],\"a.b\":4,\"id\":40}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("a.b", DataType.LONG), attribute("a.c", DataType.LONG), attribute("id", DataType.LONG))
            )
        ) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock ac = page.getBlock(1);
            LongBlock id = page.getBlock(2);
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertTrue(ac.isNull(0));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(1)));
            assertTrue(ac.isNull(1));
            assertEquals(3L, ab.getLong(ab.getFirstValueIndex(2)));
            assertTrue(ac.isNull(2));
            assertEquals(4L, ab.getLong(ab.getFirstValueIndex(3)));
            assertEquals(1L, ac.getLong(ac.getFirstValueIndex(3)));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
            assertEquals(30L, id.getLong(id.getFirstValueIndex(2)));
            assertEquals(40L, id.getLong(id.getFirstValueIndex(3)));
        }
    }

    /**
     * A cell nulled by an error policy cannot be widened, so an array of objects on an ancestor finds no open
     * entry on that leaf. Its values must be dropped rather than appended: appending with no entry open starts a
     * SECOND position for the column, and {@code Page} only asserts equal position counts, so the record would
     * otherwise ship crooked in production. The leaf's sibling {@code a.c} in the same array is unaffected.
     */
    public void testArrayOnPrefixCannotWidenAPolicyNulledCell() throws IOException {
        String ndjson = "{\"a.b\":\"notanumber\",\"a\":[{\"b\":1,\"c\":7},{\"b\":2,\"c\":8}],\"id\":10}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("a.b", DataType.LONG), attribute("a.c", DataType.LONG), attribute("id", DataType.LONG)),
                // Ratio 0.0 disables the ratio check: this record carries more than one bad value and the test is
                // about the rollback, not about the error budget.
                new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false)
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock ac = page.getBlock(1);
            LongBlock id = page.getBlock(2);
            assertEquals("the nulled leaf must not gain a position of its own", 1, ab.getPositionCount());
            assertTrue("null_field nulled this cell; the later array cannot widen it", ab.isNull(0));
            assertEquals(2, ac.getValueCount(0));
            int first = ac.getFirstValueIndex(0);
            assertEquals(7L, ac.getLong(first));
            assertEquals(8L, ac.getLong(first + 1));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * Under {@code skip_row} a second bad value in an already-doomed record must still leave its column with a
     * committed position, because a later spelling of that column reopens the position the column's tracker bit
     * promises. Reopening one that was never committed drives the builder's position count negative, which trips
     * an assertion in development and silently corrupts the block in production.
     * <p>
     * Both later spellings are covered: the nested object reaches the leaf through the merge path, and the array
     * reaches it through the append site's reopen. The record itself is dropped, so the surviving row is the
     * clean one, and what this pins is that decoding the doomed record does not throw.
     */
    public void testSkipRowSecondBadValueThenAnotherSpellingDoesNotCorruptTheBuilder() throws IOException {
        for (String doomed : List.of(
            "{\"x\":\"bad\",\"a.b\":\"bad\",\"a\":{\"b\":5}}",
            "{\"x\":\"bad\",\"a.b\":\"bad\",\"a\":[{\"b\":5}]}"
        )) {
            String ndjson = doomed + "\n{\"x\":1,\"a.b\":2}\n";
            try (
                Page page = decodePage(
                    ndjson,
                    List.of(attribute("x", DataType.LONG), attribute("a.b", DataType.LONG)),
                    // Ratio 0.0 disables the ratio check: the doomed record carries two bad values and this is
                    // about the builder state, not the error budget.
                    new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 100, 0.0, false)
                )
            ) {
                assertNotNull(page);
                assertEquals("the doomed record is dropped whole", 1, page.getPositionCount());
                LongBlock x = page.getBlock(0);
                LongBlock ab = page.getBlock(1);
                assertEquals(1L, x.getLong(x.getFirstValueIndex(0)));
                assertEquals(2L, ab.getLong(ab.getFirstValueIndex(0)));
            }
            assertFalse("skip_row must warn about the dropped record", drainWarnings().isEmpty());
        }
    }

    /** A line that fails before Jackson reads its first token is charged once, so one bad line fits {@code max_errors: 1}. */
    public void testStreamingSkipRowChargesAFirstTokenFailureOnce() throws IOException {
        for (String bad : List.of("/", "@", "\\")) {
            String ndjson = "{\"v\":1}\n" + bad + "\n{\"v\":3}\n";
            try (
                Page page = decodePage(
                    ndjson,
                    List.of(attribute("v", DataType.LONG)),
                    new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1, 0.0, false)
                )
            ) {
                assertNotNull(bad, page);
                assertEquals(bad, 2, page.getPositionCount());
                LongBlock v = page.getBlock(0);
                assertEquals(1L, v.getLong(v.getFirstValueIndex(0)));
                assertEquals(3L, v.getLong(v.getFirstValueIndex(1)));
            }
            drainWarnings();
        }
    }

    /**
     * A heterogeneous array on a node that is both a leaf and a prefix fills both columns, from whichever
     * elements address them, and the element order does not change the answer. Both entries are opened, so
     * neither element kind is dropped for want of somewhere to land; the entry an array turns out not to fill is
     * cancelled without claiming its cell.
     */
    public void testHeterogeneousArrayOnLeafAndPrefixFillsBothColumns() throws IOException {
        for (String ndjson : List.of("{\"a\":[1,{\"b\":2}],\"id\":10}\n", "{\"a\":[{\"b\":2},1],\"id\":10}\n")) {
            try (
                Page page = decodePage(
                    ndjson,
                    List.of(attribute("a", DataType.LONG), attribute("a.b", DataType.LONG), attribute("id", DataType.LONG))
                )
            ) {
                assertNotNull(page);
                assertEquals(1, page.getPositionCount());
                LongBlock a = page.getBlock(0);
                LongBlock ab = page.getBlock(1);
                LongBlock id = page.getBlock(2);
                assertEquals("the scalar element belongs to the column [a]", 1L, a.getLong(a.getFirstValueIndex(0)));
                assertEquals("the object element belongs to the column [a.b]", 2L, ab.getLong(ab.getFirstValueIndex(0)));
                assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            }
        }
    }

    /**
     * The same shape where one kind never appears: the entry opened for the absent kind is empty and must be
     * cancelled without claiming, leaving the cell to the end-of-record fill rather than committing a second
     * position for the column.
     */
    public void testHomogeneousArrayOnLeafAndPrefixLeavesTheOtherColumnNull() throws IOException {
        try (
            Page page = decodePage(
                "{\"a\":[1,2],\"id\":10}\n",
                List.of(attribute("a", DataType.LONG), attribute("a.b", DataType.LONG), attribute("id", DataType.LONG))
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock a = page.getBlock(0);
            LongBlock ab = page.getBlock(1);
            assertEquals(2, a.getValueCount(0));
            assertEquals(1, ab.getPositionCount());
            assertTrue(ab.isNull(0));
        }
    }

    /**
     * Under {@code skip_row} a coercion failure inside an array poisons the position, and
     * {@code cancelAndNullPositionEntry} rolls every column under that array back. A column whose reopen was refused
     * (see {@link #testArrayOnPrefixCannotWidenAPolicyNulledCell}) has no entry to roll back and already holds its
     * null, so it must be left alone: {@code cancelPositionEntry} asserts when no entry is open. The record is
     * dropped and the clean one after it survives. Under {@code null_field} nothing is poisoned: the failing
     * {@code a.c} value is dropped from its entry, which is left empty and gives up the cell, so the record survives
     * with both {@code a.*} cells null and {@code id} intact.
     */
    public void testPoisonedArrayWithRefusedReopenRollsBackCleanly() throws IOException {
        String ndjson = "{\"a.b\":\"notanumber\",\"a\":[{\"b\":1,\"c\":\"alsobad\"}],\"id\":10}\n"
            + "{\"a.b\":2,\"a\":[{\"c\":3}],\"id\":20}\n";
        List<DatasetField> attributes = List.of(
            attribute("a.b", DataType.LONG),
            attribute("a.c", DataType.LONG),
            attribute("id", DataType.LONG)
        );

        try (Page page = decodePage(ndjson, attributes, new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 100, 0.0, false))) {
            assertNotNull(page);
            assertEquals("the poisoned record is dropped", 1, page.getPositionCount());
            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(3L, ((LongBlock) page.getBlock(1)).getLong(0));
            assertEquals(20L, ((LongBlock) page.getBlock(2)).getLong(0));
        }

        // Ratio 0.0 disables the ratio check: this record carries more than one bad value and the test is about the
        // cell outcomes, not about the error budget.
        try (Page page = decodePage(ndjson, attributes, new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            assertTrue(((LongBlock) page.getBlock(0)).isNull(0));
            assertTrue("every value the array gave a.c failed, so the cell is null", ((LongBlock) page.getBlock(1)).isNull(0));
            assertEquals(10L, ((LongBlock) page.getBlock(2)).getLong(0));
            LongBlock ac = page.getBlock(1);
            assertEquals(3L, ac.getLong(ac.getFirstValueIndex(1)));
        }
    }

    /**
     * The same record as {@link #testObjectArrayPoisonDoesNotNullAnUntouchedClaimedSibling} with the two keys
     * swapped, which must give the same columns. Here the array comes first, so it opens an entry for {@code a.b}
     * speculatively and no element ever writes it; that empty entry is cancelled without claiming the cell, which
     * is what leaves the later flat {@code "a.b":1} free to fill it. Claiming it would pin the cell to null and
     * make the answer depend on key order.
     */
    public void testObjectArrayPoisonBeforeTheFlatSpellingLeavesItFillable() throws IOException {
        String ndjson = "{\"a\":[{\"c\":\"notanumber\"}],\"a.b\":1,\"id\":10}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("a.b", DataType.LONG), attribute("a.c", DataType.LONG), attribute("id", DataType.LONG)),
                new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false)
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock ac = page.getBlock(1);
            LongBlock id = page.getBlock(2);
            assertEquals("the poisoned array never wrote a.b, so the flat spelling still fills it", 1L, ab.getLong(0));
            assertTrue("null_field nulls the leaf the array actually wrote", ac.isNull(0));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * A coercion failure inside an object array nulls only the leaf whose values all failed. A sibling a
     * flat spelling already committed, and that this array never mentioned, keeps its value: the array is not a
     * spelling of that sibling, so rolling it back would throw away a value ingest would keep.
     * {@code {"a.b":1,"a":[{"c":"notanumber"}]}} therefore leaves {@code a.b=1} and nulls {@code a.c}. A sibling
     * {@code id} column pins the alignment.
     */
    public void testObjectArrayPoisonDoesNotNullAnUntouchedClaimedSibling() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":[{\"c\":\"notanumber\"}],\"id\":10}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("a.b", DataType.LONG), attribute("a.c", DataType.LONG), attribute("id", DataType.LONG)),
                new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false)
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock ac = page.getBlock(1);
            LongBlock id = page.getBlock(2);
            assertEquals("the array never wrote a.b; the committed flat value must survive the sibling poison", 1L, ab.getLong(0));
            assertTrue("null_field nulls the leaf the array actually wrote", ac.isNull(0));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * Under {@code null_field} a failing leaf of an object array is dropped from its own column only, even when the
     * same array also wrote a claimed sibling: {@code {"a.b":1,"a":[{"b":2,"c":"notanumber"}]}} merges {@code a.b}
     * into {@code [1, 2]} and nulls {@code a.c}. Distinct from
     * {@link #testObjectArrayPoisonDoesNotNullAnUntouchedClaimedSibling}, where the array never mentioned
     * {@code a.b}.
     */
    public void testObjectArrayFailureKeepsASiblingThisArrayWrote() throws IOException {
        String ndjson = "{\"a.b\":1,\"a\":[{\"b\":2,\"c\":\"notanumber\"}],\"id\":10}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("a.b", DataType.LONG), attribute("a.c", DataType.LONG), attribute("id", DataType.LONG)),
                new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false)
            )
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            assertEquals("a.b keeps the flat value and the one the array wrote", 2, ab.getValueCount(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(0) + 1));
            assertTrue(((LongBlock) page.getBlock(1)).isNull(0));
            assertEquals(10L, ((LongBlock) page.getBlock(2)).getLong(0));
        }
    }

    /**
     * A declared column that appears only as JSON null is present in the file. The cell is still null, but
     * {@code close()} must not emit an absent-declared-column warning.
     */
    public void testJsonNullMarksDeclaredColumnPresent() throws IOException {
        String ndjson = "{\"a.b\":null}\n{\"a\":{\"b\":null}}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a.b", DataType.LONG)),
                null,
                1024,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://decode",
                new NdJsonReaderCounters(),
                warnings::add
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(2, page.getPositionCount());
                LongBlock ab = page.getBlock(0);
                assertTrue(ab.isNull(0));
                assertTrue(ab.isNull(1));
            }
        }
        assertTrue("JSON null is a present key, not an absent column: " + warnings, warnings.isEmpty());
    }

    /**
     * A record spelling one dotted column more than once ({@code {"a":{"b":1},"a.b":2}}, either order) contributes
     * every occurrence to one cell as a multivalue, which is the value list indexing that same document produces.
     * The column still occupies exactly one position, so it stays aligned with its siblings; a sibling {@code id}
     * column pins that.
     * <p>
     * Two DIFFERENT names addressing one column is the whole of what merges here. Naming one field twice is a
     * repeat rather than a second spelling, has no single interpretation, and is rejected: see
     * {@link #testRepeatedLiteralKeyIsRejected}.
     */
    public void testSameRecordDuplicateSpellingsMergeIntoMultivalue() throws IOException {
        String ndjson = "{\"a\":{\"b\":1},\"a.b\":2,\"id\":10}\n" + "{\"a.b\":3,\"a\":{\"b\":4},\"id\":20}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            long[][] expected = { { 1L, 2L }, { 3L, 4L } };
            for (int p = 0; p < 2; p++) {
                assertEquals("value count at row " + p, 2, ab.getValueCount(p));
                int first = ab.getFirstValueIndex(p);
                assertEquals("first value at row " + p, expected[p][0], ab.getLong(first));
                assertEquals("second value at row " + p, expected[p][1], ab.getLong(first + 1));
            }
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * An array occurrence contributes each of its elements to the merged cell rather than one nested value, so a
     * scalar spelling beside an array spelling flattens exactly as two arrays would.
     */
    public void testSameRecordDuplicateSpellingsFlattenArrayOccurrence() throws IOException {
        String ndjson = "{\"a\":{\"b\":1},\"a.b\":[2,3],\"id\":10}\n" + "{\"a.b\":[4,5],\"a\":{\"b\":6},\"id\":20}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(3, ab.getValueCount(0));
            int first = ab.getFirstValueIndex(0);
            assertEquals(1L, ab.getLong(first));
            assertEquals(2L, ab.getLong(first + 1));
            assertEquals(3L, ab.getLong(first + 2));
            assertEquals(3, ab.getValueCount(1));
            int second = ab.getFirstValueIndex(1);
            assertEquals(4L, ab.getLong(second));
            assertEquals(5L, ab.getLong(second + 1));
            assertEquals(6L, ab.getLong(second + 2));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * A JSON null for one spelling must not block a real value from the other spelling of the same dotted column
     * in one record ({@code {"a":{"b":null},"a.b":2}} and the reverse both yield the value). A record providing
     * only a null still nulls the cell, and the value/null cases stay aligned with a sibling column.
     */
    public void testSameRecordDuplicateNullDoesNotBlockValue() throws IOException {
        String ndjson = "{\"a\":{\"b\":null},\"a.b\":2,\"id\":10}\n"
            + "{\"a.b\":3,\"a\":{\"b\":null},\"id\":20}\n"
            + "{\"a\":{\"b\":null},\"id\":30}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals("null-then-value -> value", 2L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals("value-then-null -> value", 3L, ab.getLong(ab.getFirstValueIndex(1)));
            assertTrue("only-null -> null", ab.isNull(2));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
            assertEquals(30L, id.getLong(id.getFirstValueIndex(2)));
        }
    }

    /**
     * The same-record duplicate resolves silently under {@link ErrorPolicy#STRICT}: two spellings of one dotted
     * column are legitimate names for the same field (the shape indexes cleanly), so the query must not fail. A
     * sibling {@code id} column pins that the merge did not skew the row under fail-fast.
     */
    public void testSameRecordDuplicateSpellingsDoesNotFailStrict() throws IOException {
        String ndjson = "{\"a\":{\"b\":1},\"a.b\":2,\"id\":10}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)), ErrorPolicy.STRICT)) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(2, ab.getValueCount(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(0) + 1));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
        }
    }

    /**
     * An empty array {@code []} contributes no value and does not claim the row, exactly like a plain JSON null:
     * the other spelling of the column in the same record supplies the value, in either order. This matches
     * ingest with {@code subobjects: false}, which indexes {@code {"a.b":[],"a":{"b":2}}} as {@code a.b=[2]}
     * (see {@code NdJsonIngestParityTests}). A sibling {@code id} column pins alignment.
     */
    public void testSameRecordDuplicateEmptyArrayDoesNotClaimRow() throws IOException {
        String ndjson = "{\"a.b\":[],\"a\":{\"b\":2},\"id\":10}\n" + "{\"a\":{\"b\":3},\"a.b\":[],\"id\":20}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals("[] first, value second", 2L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(1, ab.getValueCount(0));
            assertEquals("value first, [] second", 3L, ab.getLong(ab.getFirstValueIndex(1)));
            assertEquals(1, ab.getValueCount(1));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * A bad scalar in any occurrence nulls the whole merged cell under a lenient policy, in either order: a cell the
     * policy already nulled cannot be widened by a later good spelling, and a later bad spelling poisons the
     * position the good one had opened. Unlike a failing value of a genuine array, which is dropped and its
     * siblings kept, a scalar spelling stays all-or-nothing, so the outcome does not depend on which spelling the
     * record writes first. A sibling {@code id} column pins that neither direction skewed the row.
     */
    public void testSameRecordDuplicateCoercionFailureNullsWholeCell() throws IOException {
        String ndjson = "{\"a.b\":\"bad\",\"a\":{\"b\":2},\"id\":10}\n" + "{\"a\":{\"b\":3},\"a.b\":\"bad\",\"id\":20}\n";

        try (
            Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)), ErrorPolicy.PERMISSIVE)
        ) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertTrue("bad value first -> null", ab.isNull(0));
            assertTrue("bad value second -> null", ab.isNull(1));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
        }
    }

    /**
     * A failing value of an array spelling is dropped from the merged cell under {@code null_field} whichever
     * spelling comes first, so the surviving values do not depend on the key order, only their order does. An array
     * none of whose values can be read leaves the cell to the scalar spelling, in either order.
     */
    public void testSameRecordArraySpellingFailureDropsTheValueInEitherOrder() throws IOException {
        String ndjson = "{\"a.b\":2,\"a\":{\"b\":[1,\"bad\"]},\"id\":10}\n"
            + "{\"a\":{\"b\":[1,\"bad\"]},\"a.b\":2,\"id\":20}\n"
            + "{\"a.b\":3,\"a\":{\"b\":[\"bad\"]},\"id\":30}\n"
            + "{\"a\":{\"b\":[\"bad\"]},\"a.b\":3,\"id\":40}\n";

        try (
            Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)), ErrorPolicy.PERMISSIVE)
        ) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(List.of(2L, 1L), longValues(ab, 0));
            assertEquals(List.of(1L, 2L), longValues(ab, 1));
            assertEquals(List.of(3L), longValues(ab, 2));
            assertEquals(List.of(3L), longValues(ab, 3));
            for (int p = 0; p < 4; p++) {
                assertEquals(10L * (p + 1), id.getLong(id.getFirstValueIndex(p)));
            }
        }
    }

    private static List<Long> longValues(LongBlock block, int position) {
        List<Long> values = new ArrayList<>();
        int first = block.getFirstValueIndex(position);
        for (int i = 0; i < block.getValueCount(position); i++) {
            values.add(block.getLong(first + i));
        }
        return values;
    }

    /**
     * The same-record duplicate must keep the dotted column aligned with its siblings on the lenient (per-record
     * scratch) decode path too, not just fail-fast. The lenient path builds each row in scratch builders and
     * copies one position per record, so a per-column position skew from a duplicate would corrupt the copy;
     * asserting a sibling {@code id} column at every row detects that skew. A lenient policy must not error on the
     * duplicate either.
     */
    public void testSameRecordDuplicateSpellingsAlignsOnLenientPath() throws IOException {
        String ndjson = "{\"a\":{\"b\":1},\"a.b\":2,\"id\":10}\n" + "{\"id\":20}\n" + "{\"a.b\":3,\"a\":{\"b\":4},\"id\":30}\n";

        try (
            Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG), attribute("id", DataType.LONG)), ErrorPolicy.PERMISSIVE)
        ) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertTrue("no a.b in row 1 -> null", ab.isNull(1));
            assertEquals(3L, ab.getLong(ab.getFirstValueIndex(2)));
            assertEquals(10L, id.getLong(id.getFirstValueIndex(0)));
            assertEquals(20L, id.getLong(id.getFirstValueIndex(1)));
            assertEquals(30L, id.getLong(id.getFirstValueIndex(2)));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Repeated literal field names. A record that names one field twice within an object has no single
    // interpretation, so it is rejected rather than merged, which is what indexing it would do.
    // NdJsonPageDecoder enforces this via ObjectSeenSet (with NdJsonUtils.DECODER_JSON_FACTORY and
    // skipValueCheckingDuplicates across unprojected subtrees; NdJsonUtils.JSON_FACTORY keeps
    // Jackson's detection for schema inference) and routes rejections into the whole-line failure
    // class in onNdjsonLineParseError. Repeats that are NOT this — two different spellings of one
    // column, or one name across array elements or records — still merge; see
    // testSameRecordDuplicateSpellingsMergeIntoMultivalue.
    // ---------------------------------------------------------------------------------------------

    /**
     * Under STRICT, every shape of the repeat fails the query: a plain name, a dotted name spelled flat, and a
     * name repeated inside a nested object. The message names the row and the kind, "duplicate field name" rather
     * than "malformed JSON" because the JSON parses; Jackson's own "Duplicate field" text stays on the cause only.
     */
    public void testRepeatedLiteralKeyIsRejected() {
        assertRepeatedKeyRejectedUnderStrict("{\"b\":1,\"b\":2,\"id\":10}\n", "b", List.of(attribute("b", DataType.LONG)));
        assertRepeatedKeyRejectedUnderStrict("{\"a.b\":1,\"a.b\":2,\"id\":10}\n", "a.b", List.of(attribute("a.b", DataType.LONG)));
        assertRepeatedKeyRejectedUnderStrict("{\"a\":{\"b\":1,\"b\":2}}\n", "b", List.of(attribute("a.b", DataType.LONG)));
    }

    private void assertRepeatedKeyRejectedUnderStrict(String ndjson, String repeatedName, List<DatasetField> projection) {
        assertRepeatedKeyRejectedUnderStrict(ndjson, 1, repeatedName, projection);
    }

    private void assertRepeatedKeyRejectedUnderStrict(String ndjson, int expectedRow, String repeatedName, List<DatasetField> projection) {
        ParsingException e = expectThrows(ParsingException.class, () -> {
            try (Page page = decodePage(ndjson, projection)) {
                assertNull("unreachable: the repeat must fail before a page is returned", page);
            }
        });
        assertThat(
            e.getMessage(),
            Matchers.containsString(
                "row [" + expectedRow + "]: duplicate field name; set [error_mode] to [skip_row] to skip the row instead"
            )
        );
        assertThat(e.getMessage(), Matchers.not(Matchers.containsString("Duplicate field")));
        assertThat(e.getCause().getMessage(), Matchers.containsString("Duplicate field '" + repeatedName + "'"));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    /**
     * When a duplicated field's own value is a malformed number or exceeds a parser limit,
     * {@code UTF8StreamJsonParser.nextFieldName()} eagerly parses that value before returning the field name
     * to {@code ObjectSeenSet}, so the row still drops/fails with the value's error label rather than
     * {@code "duplicate field name"}.
     */
    public void testDuplicateFieldMalformedOrOverLimitValueLabelDrift() throws IOException {
        ParsingException malformed = expectThrows(
            ParsingException.class,
            () -> decodeOneColumn("{\"a\":1,\"a\":01}\n", DataType.LONG, ErrorPolicy.STRICT)
        );
        assertThat(malformed.getMessage(), Matchers.containsString("row [1]: malformed JSON"));

        String overLimitNumber = "1".repeat(5000);
        ParsingException overLimit = expectThrows(
            ParsingException.class,
            () -> decodeOneColumn("{\"a\":1,\"a\":" + overLimitNumber + "}\n", DataType.LONG, ErrorPolicy.STRICT)
        );
        assertThat(overLimit.getMessage(), Matchers.containsString("row [1]: JSON over a parser limit"));

        // Drop policy under non-strict modes is identical: both lines drop cleanly.
        for (ErrorPolicy policy : List.of(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            String ndjson = "{\"a\":10}\n{\"a\":1,\"a\":01}\n{\"a\":1,\"a\":" + overLimitNumber + "}\n{\"a\":20}\n";
            List<String> warnings = new ArrayList<>();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("a", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://label-drift",
                    new NdJsonReaderCounters(),
                    warnings::add
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
                assertEquals(2, page.getPositionCount());
                LongBlock a = page.getBlock(0);
                assertEquals(10L, a.getLong(0));
                assertEquals(20L, a.getLong(1));
                assertThat(warnings, Matchers.hasItems("row [2]: malformed JSON", "row [3]: JSON over a parser limit"));
            }
        }
    }

    /**
     * Duplicate-free over-limit numbers set {@code projectionDependentDrop} identically to {@code main}
     * ({@code true}, suppressing stats publication), while normal duplicates and malformed rows leave it
     * {@code false}.
     */
    public void testOverLimitNumberAndDuplicateProjectionDependentDropParity() throws IOException {
        String overLimitNumber = "1".repeat(5000);
        try (
            NdJsonPageDecoder overLimitDecoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(("{\"a\":" + overLimitNumber + "}\n{\"a\":1}\n").getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://over-limit-dup-free",
                new NdJsonReaderCounters()
            );
            Page page = overLimitDecoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            assertTrue(overLimitDecoder.projectionDependentDrop());
        }

        for (String badRow : List.of("{\"a\":1,\"a\":2}\n", "{\"a\":01}\n")) {
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream((badRow + "{\"a\":1}\n").getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("a", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    ErrorPolicy.LENIENT,
                    "test://proj-independent",
                    new NdJsonReaderCounters()
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
                assertEquals(1, page.getPositionCount());
                assertFalse(decoder.projectionDependentDrop());
            }
        }

        // Combined duplicate + over-limit number on the duplicate field: documented safe-miss parity exception
        // (nextFieldName parses the number before returning the name, tripping StreamConstraintsException).
        for (ErrorPolicy policy : List.of(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            List<String> warnings = new ArrayList<>();
            try (
                NdJsonPageDecoder combinedDecoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(("{\"a\":1,\"a\":" + overLimitNumber + "}\n{\"a\":20}\n").getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("a", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://combined-over-limit",
                    new NdJsonReaderCounters(),
                    warnings::add
                );
                Page page = combinedDecoder.decodePage()
            ) {
                assertNotNull(page);
                assertEquals(1, page.getPositionCount());
                assertEquals(20L, ((LongBlock) page.getBlock(0)).getLong(0));
                assertThat(warnings, Matchers.hasItem("row [1]: JSON over a parser limit"));
                assertTrue(combinedDecoder.projectionDependentDrop());
            }
        }
    }

    /** Skip site 1 (unprojected branch in decodeObject): duplicate inside an unprojected nested object/array. */
    public void testDuplicateInUnprojectedNestedObject() {
        assertRepeatedKeyRejectedUnderStrict("{\"v\":1,\"unproj\":{\"x\":1,\"x\":2}}\n", "x", List.of(attribute("v", DataType.LONG)));
        assertRepeatedKeyRejectedUnderStrict(
            "{\"v\":1,\"unproj\":{\"arr\":[{\"x\":1,\"x\":2}]}}\n",
            "x",
            List.of(attribute("v", DataType.LONG))
        );
    }

    /**
     * Poisoned-position drain in {@code decodeObject}: after a failed element poisons the array position,
     * the sibling field's object is drained through the {@code poisoned} branch of {@code decodeObject}
     * (the {@code PoisonedPositionException} catch itself sees only the failed scalar / {@code END_*} token).
     */
    public void testDuplicateInPoisonedPositionDrain() throws IOException {
        String ndjson = "{\"arr\":[{\"a\":\"bad\",\"b\":{\"x\":1,\"x\":2}}],\"id\":1}\n{\"arr\":[{\"a\":2}],\"id\":3}\n";
        List<String> warnings = new ArrayList<>();
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("arr.a", DataType.LONG), attribute("id", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://poisoned-drain",
                counters,
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock arrA = page.getBlock(0);
            LongBlock id = page.getBlock(1);
            assertEquals(2L, arrA.getLong(arrA.getFirstValueIndex(0)));
            assertEquals(3L, id.getLong(id.getFirstValueIndex(0)));
        }
        assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
        assertEquals(1L, counters.snapshot().parseErrors());
    }

    /** Skip site 3 (:2185): duplicate inside an object received by a {@code DataType.NULL}-typed projected column. */
    public void testDuplicateInNullTypedColumnObject() {
        assertRepeatedKeyRejectedUnderStrict(
            "{\"v\":1,\"missing\":{\"x\":1,\"x\":2}}\n",
            "x",
            List.of(attribute("v", DataType.LONG), attribute("missing", DataType.NULL))
        );
    }

    /** Skip site 4 (:2258): duplicate inside a leading stray object skipped by a scalar array column. */
    public void testDuplicateInArrayElementTypeMismatch() {
        assertRepeatedKeyRejectedUnderStrict("{\"k\":[{\"x\":1,\"x\":2},\"ok\"]}\n", "x", List.of(attribute("k", DataType.KEYWORD)));
    }

    /** Skip sites 5a and 5b (:2288, :2303): duplicate inside remaining elements drained after an array poison. */
    public void testDuplicateInPoisonedAndNestedArrayDrain() throws IOException {
        for (String ndjson : List.of(
            "{\"a\":[{\"b\":\"bad\"},{\"x\":1,\"x\":2}]}\n{\"a\":[{\"b\":7}]}\n",
            "{\"a\":[[{\"b\":\"bad\"},{\"x\":1,\"x\":2}]]}\n{\"a\":[[{\"b\":7}]]}\n"
        )) {
            List<String> warnings = new ArrayList<>();
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("a.b", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    ErrorPolicy.LENIENT,
                    "test://array-poison-drain",
                    counters,
                    warnings::add
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
                assertEquals(1, page.getPositionCount());
                LongBlock b = page.getBlock(0);
                assertEquals(7L, b.getLong(b.getFirstValueIndex(0)));
            }
            assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
            assertEquals(1L, counters.snapshot().parseErrors());
        }
    }

    /** Skip site 6 (:2336): duplicate inside a stray object after a scalar element in a scalar array. */
    public void testDuplicateInScalarArrayStrayObject() {
        assertRepeatedKeyRejectedUnderStrict("{\"k\":[\"ok\",{\"x\":1,\"x\":2}]}\n", "x", List.of(attribute("k", DataType.KEYWORD)));
    }

    /** Skip site 7 (:2343): duplicate inside an object at a scalar leaf whose children are unprojected. */
    public void testDuplicateInFlattenedLeafUnusedObject() {
        assertRepeatedKeyRejectedUnderStrict("{\"k\":{\"x\":1,\"x\":2}}\n", "x", List.of(attribute("k", DataType.LONG)));
    }

    /**
     * Structural scalar mismatch followed by an unprojected sibling object (drained by {@code decodeObject});
     * the scalar mismatch itself handles only non-composite tokens.
     */
    public void testDuplicateWithFurtherMismatchSkip() {
        assertRepeatedKeyRejectedUnderStrict(
            "{\"a\":\"str\",\"other\":{\"x\":1,\"x\":2}}\n",
            "x",
            List.of(attribute("a.b", DataType.LONG))
        );
        assertRepeatedKeyRejectedUnderStrict("{\"a\":[\"str\",{\"c\":1,\"c\":2}]}\n", "c", List.of(attribute("a.b", DataType.LONG)));
    }

    /**
     * Duplicate in an unprojected sibling object on a record already doomed by an earlier {@code skip_row}
     * coercion failure ({@code coercionFailure} only receives scalar tokens).
     */
    public void testDuplicateInSkipRowDoomedRecord() throws IOException {
        String ndjson = "{\"a\":\"bad1\",\"b\":\"bad2\",\"extra\":{\"x\":1,\"x\":2}}\n{\"a\":1,\"b\":2}\n";
        List<String> warnings = new ArrayList<>();
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a", DataType.LONG), attribute("b", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://skip-row-doomed",
                counters,
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock a = page.getBlock(0);
            LongBlock b = page.getBlock(1);
            assertEquals(1L, a.getLong(0));
            assertEquals(2L, b.getLong(0));
        }
        assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
        assertEquals(1L, counters.snapshot().parseErrors());
    }

    /**
     * Duplicate in an unprojected sibling object after a {@code null_field} coercion failure
     * ({@code coercionFailure} only receives scalar tokens).
     */
    public void testDuplicateAfterCoercionFailure() throws IOException {
        String ndjson = "{\"a\":\"bad\",\"extra\":{\"x\":1,\"x\":2}}\n{\"a\":2}\n";
        List<String> warnings = new ArrayList<>();
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://after-coercion",
                counters,
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock a = page.getBlock(0);
            assertEquals(2L, a.getLong(0));
        }
        assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
        assertEquals(1L, counters.snapshot().parseErrors());
    }

    public void testObjectSeenSetHandlesReorderedMissingAndExtraFields() throws IOException {
        String ndjson = "{\"a\":1,\"b\":2,\"extra\":10}\n" + "{\"b\":4,\"other\":20,\"a\":3}\n" + "{\"a\":5}\n";
        try (Page page = decodePage(ndjson, List.of(attribute("a", DataType.LONG), attribute("b", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            LongBlock a = page.getBlock(0);
            LongBlock b = page.getBlock(1);
            assertEquals(1L, a.getLong(0));
            assertEquals(2L, b.getLong(0));
            assertEquals(3L, a.getLong(1));
            assertEquals(4L, b.getLong(1));
            assertEquals(5L, a.getLong(2));
            assertTrue(b.isNull(2));
        }
        assertRepeatedKeyRejectedUnderStrict(
            "{\"a\":1,\"b\":2,\"extra\":10}\n{\"b\":4,\"other\":20,\"a\":3,\"b\":5}\n",
            2,
            "b",
            List.of(attribute("a", DataType.LONG), attribute("b", DataType.LONG))
        );
    }

    public void testDuplicateAcrossArrayElementsAllowed() throws IOException {
        String ndjson = "{\"a\":[{\"x\":1,\"y\":2},{\"x\":3,\"y\":4}]}\n";
        try (Page page = decodePage(ndjson, List.of(attribute("a.x", DataType.LONG), attribute("a.y", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock x = page.getBlock(0);
            LongBlock y = page.getBlock(1);
            assertEquals(2, x.getValueCount(0));
            int ix = x.getFirstValueIndex(0);
            assertEquals(1L, x.getLong(ix));
            assertEquals(3L, x.getLong(ix + 1));
            int iy = y.getFirstValueIndex(0);
            assertEquals(2L, y.getLong(iy));
            assertEquals(4L, y.getLong(iy + 1));
        }
    }

    public void testFlatDottedAndNestedSpellingsAllowed() throws IOException {
        String ndjson = "{\"a\":{\"b\":1},\"a.b\":2}\n";
        try (Page page = decodePage(ndjson, List.of(attribute("a.b", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            assertEquals(2, ab.getValueCount(0));
            int first = ab.getFirstValueIndex(0);
            assertEquals(1L, ab.getLong(first));
            assertEquals(2L, ab.getLong(first + 1));
        }
    }

    public void testEmptyFieldNameDuplicateRejected() {
        assertRepeatedKeyRejectedUnderStrict("{\"\":1,\"\":2}\n", "", List.of(attribute("", DataType.LONG)));
    }

    public void testWideObjectReuseAndDuplicateInLastField() throws IOException {
        int width = 105;
        StringBuilder validRow = new StringBuilder("{");
        for (int f = 0; f < width; f++) {
            if (f > 0) {
                validRow.append(',');
            }
            validRow.append("\"f").append(f).append("\":").append(f);
        }
        validRow.append("}\n");
        String single = validRow.toString();
        String fiftyRows = single.repeat(50);

        List<DatasetField> cols = List.of(attribute("f0", DataType.LONG), attribute("f104", DataType.LONG));
        try (Page page = decodePage(fiftyRows, cols)) {
            assertNotNull(page);
            assertEquals(50, page.getPositionCount());
            LongBlock f0 = page.getBlock(0);
            LongBlock f104 = page.getBlock(1);
            for (int r = 0; r < 50; r++) {
                assertEquals(0L, f0.getLong(r));
                assertEquals(104L, f104.getLong(r));
            }
        }

        String dupLast = single.substring(0, single.length() - 2) + ",\"f104\":999}\n";
        assertRepeatedKeyRejectedUnderStrict(fiftyRows + dupLast, 51, "f104", cols);
    }

    public void testDeepAndWideSeenStackTrimmedAtPageEnd() throws IOException {
        // Depth 15 nested object + 5000 unique unprojected fields on row 2 (ending page 1).
        StringBuilder deep = new StringBuilder();
        for (int d = 0; d < 15; d++) {
            deep.append("{\"n\":");
        }
        deep.append("1");
        for (int d = 0; d < 15; d++) {
            deep.append("}");
        }
        StringBuilder wide = new StringBuilder("{");
        for (int f = 0; f < 5000; f++) {
            if (f > 0) {
                wide.append(',');
            }
            wide.append("\"k").append(f).append("\":").append(f);
        }
        wide.append(",\"v\":42}\n");
        String ndjson = deep + "\n" + wide + "{\"v\":43}\n";

        // batchSize=2 ensures page 1 ends with the wide row so trimSeenStack() is exercised before page 2's reset().
        NdJsonPageDecoder decoder = new NdJsonPageDecoder(
            new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
            null,
            List.of(attribute("v", DataType.LONG)),
            null,
            2,
            blockFactory,
            ErrorPolicy.STRICT,
            "test://trim",
            new NdJsonReaderCounters()
        );
        try {
            try (Page page1 = decoder.decodePage()) {
                assertNotNull(page1);
                assertEquals(2, page1.getPositionCount());
                LongBlock v = page1.getBlock(0);
                assertTrue(v.isNull(0));
                assertEquals(42L, v.getLong(1));
                // Page-end trim caps retained stack depth at 8, discards >4096 sets without allocating, and clears keys.
                assertFalse(
                    "wide sequential keys must exercise oversized open-table trim, not fallback",
                    decoder.seenSetFallbackTriggeredForTesting(0)
                );
                assertTrue("expected stack depth <= 8, got " + decoder.seenStackSizeForTesting(), decoder.seenStackSizeForTesting() <= 8);
                assertEquals(0, decoder.seenSetCapacityForTesting(0));
                for (int level = 0; level < decoder.seenStackSizeForTesting(); level++) {
                    assertEquals("level " + level + " must retain no key references", 0, decoder.seenSetNonNullKeyCountForTesting(level));
                }
            }
            try (Page page2 = decoder.decodePage()) {
                assertNotNull(page2);
                assertEquals(1, page2.getPositionCount());
                LongBlock v = page2.getBlock(0);
                assertEquals(43L, v.getLong(0));
                assertEquals(0, decoder.seenSetNonNullKeyCountForTesting(0));
            }
        } finally {
            decoder.close();
        }
        assertEquals(0, decoder.seenStackSizeForTesting());
    }

    public void testSeenSetClearsKeyReferencesAtPageEnd() throws IOException {
        StringBuilder row = new StringBuilder("{\"nested\":{\"inner_a\":1,\"inner_b\":2}");
        for (int f = 0; f < 50; f++) {
            row.append(",\"f_").append(f).append("\":").append(f);
        }
        row.append("}\n");
        String ndjson = row.toString() + "{\"f_0\":99}\n";

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("f_0", DataType.LONG)),
                null,
                1,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://clear-keys",
                new NdJsonReaderCounters()
            )
        ) {
            try (Page page1 = decoder.decodePage()) {
                assertNotNull(page1);
                assertEquals(1, page1.getPositionCount());
                assertTrue("expected retained stack depth >= 2", decoder.seenStackSizeForTesting() >= 2);
                assertTrue("expected retained table capacity > 0 for <=4096 keys", decoder.seenSetCapacityForTesting(0) > 0);
                for (int level = 0; level < decoder.seenStackSizeForTesting(); level++) {
                    assertEquals(
                        "level " + level + " must have all key slots nulled after page end",
                        0,
                        decoder.seenSetNonNullKeyCountForTesting(level)
                    );
                }
            }
            try (Page page2 = decoder.decodePage()) {
                assertNotNull(page2);
                assertEquals(1, page2.getPositionCount());
                LongBlock f0 = page2.getBlock(0);
                assertEquals(99L, f0.getLong(0));
                assertEquals(0, decoder.seenSetNonNullKeyCountForTesting(0));
            }
        }
    }

    public void testSameHashCodeFieldNamesBounded() throws IOException {
        // Every combination of "Aa" and "BB" has the exact same String.hashCode().
        int pairs = 12;
        int totalKeys = 1 << pairs; // 4096 colliding keys
        List<String> collidingKeys = new ArrayList<>(totalKeys);
        StringBuilder wide = new StringBuilder("{\"v\":7");
        for (int i = 0; i < totalKeys; i++) {
            StringBuilder key = new StringBuilder(pairs * 2);
            for (int bit = 0; bit < pairs; bit++) {
                key.append(((i >> bit) & 1) == 0 ? "Aa" : "BB");
            }
            String k = key.toString();
            collidingKeys.add(k);
            wide.append(",\"").append(k).append("\":").append(i);
        }
        wide.append("}\n");
        int expectedHash = collidingKeys.get(0).hashCode();
        assertEquals(expectedHash, collidingKeys.get(totalKeys - 1).hashCode());

        String validAndFollowup = wide + "{\"v\":8}\n";
        PeakTrackingTestBreaker collisionBreaker = new PeakTrackingTestBreaker(Long.MAX_VALUE);
        BlockFactory collisionFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(collisionBreaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(validAndFollowup.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                collisionFactory,
                ErrorPolicy.STRICT,
                "test://same-hash",
                new NdJsonReaderCounters()
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            LongBlock v = page.getBlock(0);
            assertEquals(7L, v.getLong(0));
            assertEquals(8L, v.getLong(1));
            assertTrue("probe bound fallback must engage for colliding keys", decoder.seenSetFallbackTriggeredForTesting(0));
            assertThat(collisionBreaker.seenSetChargedTotal, Matchers.greaterThanOrEqualTo(totalKeys * 128L));
            assertThat(collisionBreaker.seenSetMaxCharge, Matchers.greaterThan(4096L));
        }
        assertEquals("collision fallback charges must be released on close", 0L, collisionBreaker.used);

        // Duplicates of first, middle, and last colliding keys must all be rejected.
        String basePrefix = wide.substring(0, wide.length() - 2);
        for (int idx : new int[] { 0, totalKeys / 2, totalKeys - 1 }) {
            String dupKey = collidingKeys.get(idx);
            assertRepeatedKeyRejectedUnderStrict(basePrefix + ",\"" + dupKey + "\":1}\n", dupKey, List.of(attribute("v", DataType.LONG)));
        }

        // Same-hash collision inside an unprojected skipped nested object must also trigger and detect duplicates.
        String unprojDup = "{\"v\":1,\"unproj\":" + basePrefix + ",\"" + collidingKeys.get(totalKeys - 1) + "\":1}}\n";
        assertRepeatedKeyRejectedUnderStrict(unprojDup, collidingKeys.get(totalKeys - 1), List.of(attribute("v", DataType.LONG)));
    }

    public void testWideObjectsAtSuccessivelyShallowerDepthsStayBoundedInStreamingPage() throws IOException {
        StringBuilder ndjson = new StringBuilder();
        int[] depths = { 12, 10, 8, 6, 4, 2, 0 };
        for (int idx = 0; idx < depths.length; idx++) {
            int depth = depths[idx];
            ndjson.append("{\"v\":").append(idx);
            if (depth > 0) {
                ndjson.append(",\"u\":");
                for (int d = 1; d < depth; d++) {
                    ndjson.append("{\"n\":");
                }
                ndjson.append('{');
                for (int f = 0; f < 2050; f++) {
                    if (f > 0) {
                        ndjson.append(',');
                    }
                    ndjson.append('"').append(Integer.toString(1296 + f, 36)).append("\":1");
                }
                ndjson.append('}');
                for (int d = 1; d < depth; d++) {
                    ndjson.append('}');
                }
            } else {
                for (int f = 0; f < 2050; f++) {
                    ndjson.append(",\"").append(Integer.toString(1296 + f, 36)).append("\":1");
                }
            }
            ndjson.append("}\n");
        }
        // Also include a medium-wide object (<=4096 capacity) at depth 5.
        ndjson.append("{\"v\":99,\"u\":{\"a\":{\"b\":{\"c\":{\"d\":{");
        for (int f = 0; f < 500; f++) {
            if (f > 0) {
                ndjson.append(',');
            }
            ndjson.append("\"m").append(f).append("\":").append(f);
        }
        ndjson.append("}}}}}}\n");

        PeakTrackingTestBreaker breaker = new PeakTrackingTestBreaker(Long.MAX_VALUE);
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.toString().getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                20,
                trackingFactory,
                ErrorPolicy.STRICT,
                "test://shallower-wide",
                new NdJsonReaderCounters()
            )
        ) {
            // Force multiple advanceChunk() parser refills within this single decodePage().
            decoder.setChunkSizeForTesting(1024);
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(depths.length + 1, page.getPositionCount());
                // Oversized (>4096) tables are dropped at object exit and deep (>8) levels are removed immediately;
                // peak breaker usage reflects at most one active wide object + overlap rather than all 7 levels.
                assertThat(breaker.peakUsed, Matchers.lessThan(300_000L));
                assertTrue(
                    "expected retained depth <= 8, got " + decoder.seenStackSizeForTesting(),
                    decoder.seenStackSizeForTesting() <= 8
                );
                int totalRetainedCapacity = 0;
                for (int level = 0; level < decoder.seenStackSizeForTesting(); level++) {
                    int cap = decoder.seenSetCapacityForTesting(level);
                    assertTrue("level " + level + " retained oversized capacity " + cap, cap <= 4096);
                    assertEquals(0, decoder.seenSetNonNullKeyCountForTesting(level));
                    totalRetainedCapacity += cap;
                }
                assertTrue("retained capacity across stack must stay bounded", totalRetainedCapacity <= 8 * 4096);
            }
        }
        assertEquals("all breaker charges must be released on close", 0L, breaker.used);
    }

    public void testSeenSetObjectExitRefundsBeforeTrim() throws IOException {
        // Fit all 4 wide objects (>4096 table slots each) into a single 64 KiB streaming chunk and a single page
        // so neither advanceChunk() nor decodePage() trimSeenStack() runs between objects.
        StringBuilder ndjson = new StringBuilder();
        int[] depths = { 12, 10, 4, 0 };
        for (int idx = 0; idx < depths.length; idx++) {
            int depth = depths[idx];
            ndjson.append("{\"v\":").append(idx);
            if (depth > 0) {
                ndjson.append(",\"u\":");
                for (int d = 1; d < depth; d++) {
                    ndjson.append("{\"n\":");
                }
                ndjson.append('{');
                for (int f = 0; f < 2050; f++) {
                    if (f > 0) {
                        ndjson.append(',');
                    }
                    ndjson.append('"').append(Integer.toString(1296 + f, 36)).append("\":1");
                }
                ndjson.append('}');
                for (int d = 1; d < depth; d++) {
                    ndjson.append('}');
                }
            } else {
                for (int f = 0; f < 2050; f++) {
                    ndjson.append(",\"").append(Integer.toString(1296 + f, 36)).append("\":1");
                }
            }
            ndjson.append("}\n");
        }
        byte[] bytes = ndjson.toString().getBytes(StandardCharsets.UTF_8);
        int singleChunkSize = 128 * 1024;
        assertThat("fixture must fit in a single chunk", bytes.length, Matchers.lessThan(singleChunkSize));

        AtomicReference<NdJsonPageDecoder> decoderRef = new AtomicReference<>();
        AtomicInteger rootObjectsStarted = new AtomicInteger();
        AtomicInteger boundaryChecks = new AtomicInteger();
        List<Long> liveSeenBytesAtBoundaries = new ArrayList<>();
        List<Integer> stackSizesAtBoundaries = new ArrayList<>();
        AtomicInteger rootCapAfterDepth0Wide = new AtomicInteger(-1);

        JsonFactory observingFactory = new JsonFactoryBuilder().disable(StreamReadFeature.AUTO_CLOSE_SOURCE)
            .disable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();
        JsonFactory delegateFactory = new JsonFactory() {
            @Override
            public JsonParser createParser(byte[] data, int offset, int len) throws IOException {
                return new JsonParserDelegate(observingFactory.createParser(data, offset, len)) {
                    @Override
                    public JsonToken nextToken() throws IOException {
                        boolean wasInRoot = getParsingContext().inRoot();
                        if (wasInRoot && rootObjectsStarted.get() > 0 && decoderRef.get() != null) {
                            NdJsonPageDecoder dec = decoderRef.get();
                            boundaryChecks.incrementAndGet();
                            liveSeenBytesAtBoundaries.add(dec.seenSetBytesChargedForTesting());
                            stackSizesAtBoundaries.add(dec.seenStackSizeForTesting());
                            if (rootObjectsStarted.get() == depths.length) {
                                rootCapAfterDepth0Wide.set(dec.seenSetCapacityForTesting(0));
                            }
                        }
                        JsonToken tok = super.nextToken();
                        if (tok == JsonToken.START_OBJECT && wasInRoot) {
                            rootObjectsStarted.incrementAndGet();
                        }
                        return tok;
                    }
                };
            }
        };

        PeakTrackingTestBreaker breaker = new PeakTrackingTestBreaker(Long.MAX_VALUE);
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(bytes),
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                trackingFactory,
                ErrorPolicy.STRICT,
                "test://object-exit-refund",
                delegateFactory
            )
        ) {
            decoder.setChunkSizeForTesting(singleChunkSize);
            decoderRef.set(decoder);
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(depths.length, page.getPositionCount());
            }
        }
        assertEquals("all 4 rows must fit in one chunk without advanceChunk()", 1, breaker.chunkChargeCount);
        assertEquals(depths.length, rootObjectsStarted.get());
        assertEquals(depths.length, boundaryChecks.get());
        for (int i = 0; i < boundaryChecks.get(); i++) {
            assertThat(
                "row " + i + " oversized seen-set must refund at popSeen() before chunk/page trim",
                liveSeenBytesAtBoundaries.get(i),
                Matchers.lessThanOrEqualTo(8 * 16 * 12L)
            );
            assertThat(
                "row " + i + " deep stack must shrink at popSeen() before trim",
                stackSizesAtBoundaries.get(i),
                Matchers.lessThanOrEqualTo(8)
            );
        }
        assertEquals("depth-0 >4096 table must be discarded at popSeen() before trim", 0, rootCapAfterDepth0Wide.get());
        assertEquals("all breaker charges must be released on close", 0L, breaker.used);
    }

    public void testSeenSetBreakerTripReleasesAllCharges() throws IOException {
        StringBuilder wide = new StringBuilder("{\"v\":1");
        for (int f = 0; f < 2500; f++) {
            wide.append(",\"k").append(f).append("\":").append(f);
        }
        wide.append("}\n");

        PeakTrackingTestBreaker breaker = new PeakTrackingTestBreaker(80_000L);
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(wide.toString().getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                trackingFactory,
                ErrorPolicy.STRICT,
                "test://seen-breaker-trip",
                new NdJsonReaderCounters()
            )
        ) {
            expectThrows(CircuitBreakingException.class, decoder::decodePage);
        }
        assertEquals("all breaker charges must be released after breaker trip and close", 0L, breaker.used);
    }

    public void testSeenSetFallbackInitAndGrowthTripsReleaseAllCharges() throws IOException {
        // 128 same-hash ("Aa"/"BB") keys trigger MAX_PROBE_LENGTH=32 spill (~32 keys) and 64->128 HashSet resize (entry 49).
        int pairs = 7;
        int totalKeys = 1 << pairs; // 128 colliding keys
        StringBuilder wide = new StringBuilder("{\"v\":1");
        for (int i = 0; i < totalKeys; i++) {
            StringBuilder key = new StringBuilder(pairs * 2);
            for (int bit = 0; bit < pairs; bit++) {
                key.append(((i >> bit) & 1) == 0 ? "Aa" : "BB");
            }
            wide.append(",\"").append(key).append("\":").append(i);
        }
        wide.append("}\n");
        byte[] payload = wide.toString().getBytes(StandardCharsets.UTF_8);

        // Phase A: force fallback initialization (spillToFallback) to trip the breaker (>= 4096B charge).
        PeakTrackingTestBreaker initTripBreaker = new PeakTrackingTestBreaker(Long.MAX_VALUE, bytes -> bytes >= 4096L);
        BlockFactory initFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(initTripBreaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(payload),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                initFactory,
                ErrorPolicy.STRICT,
                "test://fallback-init-trip",
                new NdJsonReaderCounters()
            )
        ) {
            expectThrows(CircuitBreakingException.class, decoder::decodePage);
            assertEquals("esql_ndjson_seen_set", initTripBreaker.trippedLabel);
            assertFalse("fallback must not be active after init trip", decoder.seenSetFallbackTriggeredForTesting(0));
            long liveAfterTrip = decoder.seenSetBytesChargedForTesting();
            assertThat("only the intact open table stays charged before close", liveAfterTrip, Matchers.greaterThan(0L));
            assertThat(liveAfterTrip, Matchers.lessThan(4096L));
            assertEquals(initTripBreaker.chunkUsed + liveAfterTrip, initTripBreaker.used);
        }
        assertEquals("all charges must be released after fallback init trip and close", 0L, initTripBreaker.used);

        // Phase B: allow fallback initialization, then force fallback bucket resize (64 -> 128) to trip.
        AtomicBoolean spillSeen = new AtomicBoolean();
        PeakTrackingTestBreaker growthTripBreaker = new PeakTrackingTestBreaker(Long.MAX_VALUE, bytes -> {
            if (spillSeen.get() == false) {
                if (bytes >= 4096L) {
                    spillSeen.set(true);
                }
                return false;
            }
            return bytes > 128L;
        });
        BlockFactory growthFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(growthTripBreaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(payload),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                growthFactory,
                ErrorPolicy.STRICT,
                "test://fallback-growth-trip",
                new NdJsonReaderCounters()
            )
        ) {
            expectThrows(CircuitBreakingException.class, decoder::decodePage);
            assertTrue("spill must have completed before growth trip", spillSeen.get());
            assertEquals("esql_ndjson_seen_set", growthTripBreaker.trippedLabel);
            assertTrue("fallback must have engaged before growth trip", decoder.seenSetFallbackTriggeredForTesting(0));
            assertEquals("popSeen() must refund fallback immediately on trip", 0L, decoder.seenSetBytesChargedForTesting());
            assertThat(growthTripBreaker.chunkUsed, Matchers.greaterThan(0L));
            assertEquals(
                "only chunk charge may remain live after fallback growth trip",
                growthTripBreaker.chunkUsed,
                growthTripBreaker.used
            );
        }
        assertEquals("all charges must be released after fallback growth trip and close", 0L, growthTripBreaker.used);
    }

    public void testDuplicateAtHalfCapacityDoesNotTripBreaker() throws IOException {
        // 8 distinct keys fill half of the 16-slot initial table; a repeat of "k0" must be classified as a
        // duplicate without requesting the 32-slot grow reservation.
        String ndjson = "{\"k0\":1,\"k1\":2,\"k2\":3,\"k3\":4,\"k4\":5,\"k5\":6,\"k6\":7,\"k7\":8,\"k0\":9}\n{\"k0\":42}\n";

        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            AtomicInteger seenCharges = new AtomicInteger();
            PeakTrackingTestBreaker breaker = new PeakTrackingTestBreaker(Long.MAX_VALUE, bytes -> seenCharges.incrementAndGet() > 1);
            BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            List<String> warnings = new ArrayList<>();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("k0", DataType.LONG)),
                    null,
                    10,
                    trackingFactory,
                    policy,
                    "test://dup-half-cap",
                    new NdJsonReaderCounters(),
                    warnings::add
                )
            ) {
                if (policy.isStrict()) {
                    ParsingException ex = expectThrows(ParsingException.class, decoder::decodePage);
                    assertThat(ex.getMessage(), Matchers.containsString("duplicate field name"));
                } else {
                    try (Page page = decoder.decodePage()) {
                        assertNotNull(page);
                        assertEquals(1, page.getPositionCount());
                        LongBlock k0 = page.getBlock(0);
                        assertEquals(42L, k0.getLong(0));
                    }
                    assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
                }
            }
            assertNull("duplicate at half capacity must not trip breaker under " + policy, breaker.trippedLabel);
            assertEquals(0L, breaker.used);
        }
    }

    public void testThrowingAbsentColumnWarningSinkReleasesBreakerCharges() throws IOException {
        StringBuilder row = new StringBuilder("{\"present\":1");
        for (int i = 0; i < 30; i++) {
            row.append(",\"extra_").append(i).append("\":").append(i);
        }
        row.append("}\n");

        AtomicBoolean inputClosed = new AtomicBoolean();
        InputStream trackedInput = new FilterInputStream(new ByteArrayInputStream(row.toString().getBytes(StandardCharsets.UTF_8))) {
            @Override
            public void close() throws IOException {
                inputClosed.set(true);
                super.close();
            }
        };

        PeakTrackingTestBreaker breaker = new PeakTrackingTestBreaker(Long.MAX_VALUE);
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Consumer<String> throwingSink = msg -> { throw new IllegalStateException("warning sink failure"); };

        NdJsonPageDecoder decoder = new NdJsonPageDecoder(
            trackedInput,
            null,
            List.of(attribute("present", DataType.LONG), attribute("absent", DataType.LONG)),
            null,
            10,
            trackingFactory,
            ErrorPolicy.STRICT,
            "test://throwing-warning-sink",
            new NdJsonReaderCounters(),
            throwingSink
        );
        try (Page page = decoder.decodePage()) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
        }
        assertThat("chunk and retained seen-set must be charged before close()", breaker.used, Matchers.greaterThan(0L));
        assertThat(decoder.seenSetBytesChargedForTesting(), Matchers.greaterThan(0L));

        IllegalStateException ex = expectThrows(IllegalStateException.class, decoder::close);
        assertEquals("warning sink failure", ex.getMessage());
        assertTrue("input stream must still close when warning sink throws", inputClosed.get());
        assertEquals("seen-set stack must be cleared even when warning sink throws", 0, decoder.seenStackSizeForTesting());
        assertEquals("seen-set charges must be refunded even when warning sink throws", 0L, decoder.seenSetBytesChargedForTesting());
        assertEquals("all breaker charges must be released when warning sink throws", 0L, breaker.used);
    }

    private static final class PeakTrackingTestBreaker implements CircuitBreaker {
        private final long limit;
        private final LongPredicate rejectSeenSetCharge;
        long used;
        long peakUsed;
        long seenSetChargedTotal;
        long seenSetMaxCharge;
        long chunkUsed;
        int chunkChargeCount;
        String trippedLabel;

        PeakTrackingTestBreaker(long limit) {
            this(limit, null);
        }

        PeakTrackingTestBreaker(long limit, LongPredicate rejectSeenSetCharge) {
            this.limit = limit;
            this.rejectSeenSetCharge = rejectSeenSetCharge;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            trippedLabel = fieldName;
            throw new CircuitBreakingException(
                "test limit exceeded on [" + fieldName + "]",
                used + bytesNeeded,
                limit,
                Durability.PERMANENT
            );
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes > 0) {
                if ("esql_ndjson_seen_set".equals(label) && rejectSeenSetCharge != null && rejectSeenSetCharge.test(bytes)) {
                    circuitBreak(label, bytes);
                }
                if (used + bytes > limit) {
                    circuitBreak(label, bytes);
                }
                if ("esql_ndjson_seen_set".equals(label)) {
                    seenSetChargedTotal += bytes;
                    if (bytes > seenSetMaxCharge) {
                        seenSetMaxCharge = bytes;
                    }
                } else if ("esql_ndjson_chunk".equals(label)) {
                    chunkUsed += bytes;
                    chunkChargeCount++;
                }
            }
            used += bytes;
            if (used > peakUsed) {
                peakUsed = used;
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {}

        @Override
        public long getUsed() {
            return used;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return 1.0;
        }

        @Override
        public long getTrippedCount() {
            return 0;
        }

        @Override
        public String getName() {
            return "test";
        }

        @Override
        public Durability getDurability() {
            return Durability.PERMANENT;
        }
    }

    public void testNearLimitSkippedCompositeDepth() throws IOException {
        int depth = 900;
        StringBuilder ok = new StringBuilder("{\"v\":5,\"unproj\":");
        for (int d = 0; d < depth; d++) {
            ok.append("{\"n\":");
        }
        ok.append("1");
        for (int d = 0; d < depth; d++) {
            ok.append("}");
        }
        ok.append("}\n");
        try (Page page = decodePage(ok.toString(), List.of(attribute("v", DataType.LONG)))) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock v = page.getBlock(0);
            assertEquals(5L, v.getLong(0));
        }

        StringBuilder dup = new StringBuilder("{\"v\":5,\"unproj\":");
        for (int d = 0; d < depth; d++) {
            dup.append("{\"n\":");
        }
        dup.append("1");
        for (int d = 0; d < depth - 1; d++) {
            dup.append("}");
        }
        dup.append(",\"n\":2}}\n");
        assertRepeatedKeyRejectedUnderStrict(dup.toString(), "n", List.of(attribute("v", DataType.LONG)));
    }

    public void testNonCanonicalizedDistinctStringKeysDetected() {
        JsonFactory nonCanonicalFactory = new JsonFactoryBuilder().disable(StreamReadFeature.AUTO_CLOSE_SOURCE)
            .disable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
            .build();
        String ndjson = "{\"alpha\":1,\"alpha\":2}\n";
        ParsingException e = expectThrows(ParsingException.class, () -> {
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    List.of(attribute("alpha", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    ErrorPolicy.STRICT,
                    "test://non-canonical",
                    nonCanonicalFactory
                );
                Page page = decoder.decodePage()
            ) {
                assertNull(page);
            }
        });
        assertThat(e.getMessage(), Matchers.containsString("row [1]: duplicate field name"));
        assertThat(e.getCause().getMessage(), Matchers.containsString("Duplicate field 'alpha'"));
    }

    public void testSeenDepthResetsAfterMidObjectExceptionInLenientMode() throws IOException {
        String ndjson = "{\"a\":{\"b\":{\"c\":1,\"c\":2}}}\n{\"a\":{\"b\":{\"c\":42}}}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a.b.c", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://depth-reset",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(1, page.getPositionCount());
            LongBlock c = page.getBlock(0);
            assertEquals(42L, c.getLong(0));
        }
        assertThat(warnings, Matchers.hasItem("row [1]: duplicate field name"));
    }

    /**
     * Both non-strict modes drop the line, {@code null_field} included. That mode's contract is per value, and a
     * repeat has no one cell to null: each value is fine on its own and it is the record's shape that is
     * ambiguous, which is the same "structural row error" case a wrong-width CSV row is. Dropping also agrees
     * with indexing the record, which rejects the whole document.
     */
    public void testRepeatedLiteralKeyDropsLineUnderNonStrictModes() throws IOException {
        for (ErrorPolicy policy : List.of(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            String ndjson = "{\"v\":1}\n{\"v\":2,\"v\":3}\n{\"v\":4}\n";
            List<String> warnings = new ArrayList<>();
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://duplicate",
                    counters,
                    warnings::add
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
                LongBlock v = page.getBlock(0);
                assertEquals(policy + ": the repeat is dropped, not null-filled", 2, v.getPositionCount());
                assertFalse("a dropped line must not leave a null position behind", v.isNull(0));
                assertFalse("a dropped line must not leave a null position behind", v.isNull(1));
                assertEquals(1L, v.getLong(0));
                assertEquals(4L, v.getLong(1));
            }
            // SkipWarnings.add() emits a one-time summary header on the first call, then the detail.
            assertEquals(policy + ": one summary + one detail warning", 2, warnings.size());
            assertEquals("row [2]: duplicate field name", warnings.get(1));
            assertEquals(policy + ": the dropped line is charged exactly once", 1L, counters.snapshot().parseErrors());
        }
    }

    /**
     * The repeat is caught on a field no column projects, which is what makes the drop projection-INDEPENDENT:
     * Jackson checks every name the tokeniser reads, and skipping an unprojected value advances through
     * {@code nextToken}. A detector that only watched projected columns would answer this query and drop the
     * record for a query that happened to project {@code x}, and the row count would then depend on the
     * projection.
     */
    public void testRepeatedLiteralKeyIsRejectedOnAnUnprojectedField() throws IOException {
        String ndjson = "{\"v\":1}\n{\"v\":2,\"x\":3,\"x\":4}\n{\"v\":5}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock v = page.getBlock(0);
            assertEquals("the line drops even though nothing projects [x]", 2, v.getPositionCount());
            assertEquals(1L, v.getLong(0));
            assertEquals(5L, v.getLong(1));
        }
        drainWarnings();
    }

    /**
     * A scalar where the schema only knows dotted leaf columns for this field (e.g. {@code address.city}/
     * {@code address.zip}) is not a conflict: the schema knows no column named {@code address}, so the scalar names
     * nothing projected and null-fills the row's dotted columns exactly as an unknown field does. Not even STRICT fails.
     */
    public void testScalarWhereNestedObjectExpectedIsNotAConflict() throws IOException {
        String ndjson = "{\"address\": {\"city\": \"NYC\", \"zip\": \"10001\"}, \"id\": 1}\n"
            + "{\"address\": \"unstructured\", \"id\": 2}\n";

        try (
            Page page = decodePage(
                ndjson,
                List.of(
                    attribute("address.city", DataType.KEYWORD),
                    attribute("address.zip", DataType.KEYWORD),
                    attribute("id", DataType.INTEGER)
                ),
                ErrorPolicy.STRICT
            )
        ) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            BytesRefBlock city = page.getBlock(0);
            BytesRefBlock zip = page.getBlock(1);
            IntBlock id = page.getBlock(2);
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("NYC"), BytesRef.deepCopyOf(city.getBytesRef(0, scratch)));
            assertTrue(city.isNull(1));
            assertTrue(zip.isNull(1));
            assertEquals(1, id.getInt(id.getFirstValueIndex(0)));
            assertEquals(2, id.getInt(id.getFirstValueIndex(1)));
        }
        assertTrue("no shape conflict, so no warning", drainWarnings().isEmpty());
    }

    /**
     * A {@code null} element inside a JSON array of objects (e.g. {@code "events": [{"type":"a"}, null]}) reaches a
     * structural decoder node with {@code inArray == true}. The null element must be ignored (nulls in arrays are not
     * supported) without throwing on the null {@code blockBuilder}, leaving the surrounding multi-value entry intact.
     * Companion to {@link #testNullWhereNestedObjectExpected} for the in-array path (#152574).
     */
    public void testNullElementInArrayOfObjects() throws IOException {
        String ndjson = "{\"events\": [{\"type\": \"click\"}, {\"type\": \"view\"}]}\n" + "{\"events\": [{\"type\": \"scroll\"}, null]}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("events.type", DataType.KEYWORD)))) {
            assertNotNull(page);
            assertEquals(2, page.getPositionCount());
            BytesRefBlock type = page.getBlock(0);
            BytesRef scratch = new BytesRef();
            assertMvAt(type, 0, scratch, List.of("click", "view"));
            assertMvAt(type, 1, scratch, List.of("scroll"));
        }
    }

    /**
     * An array of objects with a leading (or all-)null element must still align with sibling columns. The MV shape is
     * decided from the first non-null element; a leading null previously left the child columns without an open
     * multi-value entry while later objects appended values, misaligning rows across columns (#152574). Covers
     * leading-null, mid-null, and all-null arrays against a scalar {@code id} column that pins the expected row count.
     */
    public void testArrayOfObjectsWithNullElements() throws IOException {
        String ndjson = "{\"events\": [{\"type\": \"a\"}, {\"type\": \"b\"}], \"id\": 1}\n"
            + "{\"events\": [null, {\"type\": \"c\"}, {\"type\": \"d\"}], \"id\": 2}\n"
            + "{\"events\": [{\"type\": \"e\"}, null, {\"type\": \"f\"}], \"id\": 3}\n"
            + "{\"events\": [null, null], \"id\": 4}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("events.type", DataType.KEYWORD), attribute("id", DataType.INTEGER)))) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            BytesRefBlock type = page.getBlock(0);
            IntBlock id = page.getBlock(1);
            assertEquals(type.getPositionCount(), id.getPositionCount());
            BytesRef scratch = new BytesRef();
            assertMvAt(type, 0, scratch, List.of("a", "b"));
            assertMvAt(type, 1, scratch, List.of("c", "d"));
            assertMvAt(type, 2, scratch, List.of("e", "f"));
            assertTrue("all-null array -> type null", type.isNull(3));
            for (int p = 0; p < 4; p++) {
                assertFalse("id must be present for row " + p, id.isNull(p));
                assertEquals(p + 1, id.getInt(id.getFirstValueIndex(p)));
            }
        }
    }

    /**
     * An array of objects on a structural node whose leading element(s) are stray scalars (e.g.
     * {@code ["x", {"type":"a"}, {"type":"b"}]}) must still align with sibling columns. A structural prefix carries
     * no scalar values of its own, so leading scalars are skipped when deciding the multi-value shape; otherwise
     * {@code includeChildren} stayed false and the later objects appended into never-opened child builders,
     * reproducing the same cross-column misalignment as the leading-null case (#152574). Covers leading-scalar,
     * mid-scalar, and all-scalar arrays against a scalar {@code id} column that pins the expected row count.
     */
    public void testArrayOfObjectsWithScalarElements() throws IOException {
        String ndjson = "{\"events\": [\"x\", {\"type\": \"a\"}, {\"type\": \"b\"}], \"id\": 1}\n"
            + "{\"events\": [{\"type\": \"c\"}, \"y\", {\"type\": \"d\"}], \"id\": 2}\n"
            + "{\"events\": [null, \"z\", {\"type\": \"e\"}], \"id\": 3}\n"
            + "{\"events\": [\"only-scalars\", \"more\"], \"id\": 4}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("events.type", DataType.KEYWORD), attribute("id", DataType.INTEGER)))) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            BytesRefBlock type = page.getBlock(0);
            IntBlock id = page.getBlock(1);
            assertEquals(type.getPositionCount(), id.getPositionCount());
            BytesRef scratch = new BytesRef();
            assertMvAt(type, 0, scratch, List.of("a", "b"));
            assertMvAt(type, 1, scratch, List.of("c", "d"));
            assertMvAt(type, 2, scratch, List.of("e"));
            assertTrue("all-scalar array -> type null", type.isNull(3));
            for (int p = 0; p < 4; p++) {
                assertFalse("id must be present for row " + p, id.isNull(p));
                assertEquals(p + 1, id.getInt(id.getFirstValueIndex(p)));
            }
        }
    }

    /**
     * Mirror of {@link #testArrayOfObjectsWithScalarElements}: an array of scalars on a leaf column whose
     * elements are occasionally objects (e.g. {@code ["a", {"x":1}, "b"]}). A stray object among array
     * scalars is omitted from the multi-value entry under every {@link ErrorPolicy}, including {@code STRICT}.
     * Covers leading-object, mid-object, and all-object arrays against a scalar {@code id} column that pins
     * the expected row count.
     */
    public void testArrayOfScalarsWithObjectElements() throws IOException {
        String ndjson = "{\"tags\": [\"a\", {\"x\": 1}, \"b\"], \"id\": 1}\n"
            + "{\"tags\": [{\"x\": 1}, \"c\", \"d\"], \"id\": 2}\n"
            + "{\"tags\": [null, {\"x\": 1}, \"e\"], \"id\": 3}\n"
            + "{\"tags\": [{\"x\": 1}, {\"y\": 2}], \"id\": 4}\n";

        try (Page page = decodePage(ndjson, List.of(attribute("tags", DataType.KEYWORD), attribute("id", DataType.INTEGER)))) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            BytesRefBlock tags = page.getBlock(0);
            IntBlock id = page.getBlock(1);
            assertEquals(tags.getPositionCount(), id.getPositionCount());
            BytesRef scratch = new BytesRef();
            assertMvAt(tags, 0, scratch, List.of("a", "b"));
            assertMvAt(tags, 1, scratch, List.of("c", "d"));
            assertMvAt(tags, 2, scratch, List.of("e"));
            assertTrue("all-object array -> tags null", tags.isNull(3));
            for (int p = 0; p < 4; p++) {
                assertFalse("id must be present for row " + p, id.isNull(p));
                assertEquals(p + 1, id.getInt(id.getFirstValueIndex(p)));
            }
        }
    }

    private Page decodePage(String ndjson, List<DatasetField> attributes) throws IOException {
        return decodePage(ndjson, attributes, ErrorPolicy.STRICT);
    }

    private Page decodePage(String ndjson, List<DatasetField> attributes, ErrorPolicy errorPolicy) throws IOException {
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null, // DateFormatter
                attributes,
                null,
                1024,
                blockFactory,
                errorPolicy,
                "test://decode",
                new NdJsonReaderCounters()
            )
        ) {
            return decoder.decodePage();
        }
    }

    public void testDeclaredDateFormatZoneAware() throws Exception {
        // A per-column declared format parses this column with its own ES DateFormatter (zone-aware): the -0700 offset
        // is honored, landing 10/Oct/2000:13:55:36 -0700 at 2000-10-10T20:55:36Z (971211336000), not 13:55:36Z.
        String ndjson = "{\"ts\":\"10/Oct/2000:13:55:36 -0700\"}\n";
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null, // file-level formatter unused; the column carries its own declared format
                List.of(attribute("ts", DataType.DATETIME)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://declared-date",
                new NdJsonReaderCounters(),
                Map.of("ts", "dd/MMM/yyyy:HH:mm:ss Z")
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(1, page.getPositionCount());
                assertEquals(971211336000L, ((LongBlock) page.getBlock(0)).getLong(0));
            }
        }
    }

    public void testDeclaredEpochSecondFormatParsesNumericTokens() throws Exception {
        // A declared epoch_second format parses a JSON INT token as whole seconds and a JSON FLOAT token as fractional
        // seconds, overriding the numeric-epoch-millis shortcut — the parse-dialect / epoch-unit semantic.
        String ndjson = "{\"ts\":1704067200}\n{\"ts\":1704067200.5}\n";
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("ts", DataType.DATETIME)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://declared-epoch-second",
                new NdJsonReaderCounters(),
                Map.of("ts", "epoch_second")
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(2, page.getPositionCount());
                LongBlock ts = (LongBlock) page.getBlock(0);
                assertEquals("epoch_second on an int token reads whole seconds", 1704067200000L, ts.getLong(0));
                assertEquals("epoch_second on a float token reads fractional seconds", 1704067200500L, ts.getLong(1));
            }
        }
    }

    public void testNoFormatFloatDatetimeRoundsToEpochMillis() throws Exception {
        // With no declared format a fractional JSON number in a datetime column is epoch millis and rounds to the
        // nearest milli — the ::datetime / safeDoubleToLong semantic, matching the columnar double->datetime coercion.
        try (Page page = decodePage("{\"ts\":1704067200000.6}\n", List.of(attribute("ts", DataType.DATETIME)))) {
            assertEquals(1704067200001L, ((LongBlock) page.getBlock(0)).getLong(0));
        }
    }

    // --- declared date_nanos reads ---

    /**
     * An ISO string in a declared date_nanos column parses through the file-level formatter rail
     * (strict_date_optional_time by default) into dateNanosToLong — and sub-millisecond digits SURVIVE:
     * strict_date_optional_time parses fractions to nanosecond resolution, so the default rail does not
     * truncate the very precision the type exists for.
     */
    public void testDeclaredDateNanosIsoStringKeepsNanoPrecision() throws IOException {
        String ndjson = "{\"v\":\"2024-01-15T12:34:56.123456789Z\"}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.DATE_NANOS, ErrorPolicy.STRICT)) {
            LongBlock block = page.getBlock(0);
            assertEquals(EsqlDataTypeConverter.dateNanosToLong("2024-01-15T12:34:56.123456789Z"), block.getLong(0));
        }
    }

    /**
     * A numeric token in a declared date_nanos column with NO declared format is epoch MILLISECONDS widened to nanos,
     * exactly as in a datetime column — matching the CSV numeric rail and the columnar whole-number coercion.
     */
    public void testDeclaredDateNanosNumericTokenIsEpochMillis() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":1719828000000}\n", DataType.DATE_NANOS, ErrorPolicy.STRICT)) {
            LongBlock block = page.getBlock(0);
            assertEquals(EsqlDataTypeConverter.dateNanosToLong("2024-07-01T10:00:00.000000000Z"), block.getLong(0));
        }
    }

    /** The seconds half of the unit pair: a declared {@code epoch_second} reads the same instant from seconds. */
    public void testDeclaredDateNanosEpochSecondFormatReadsSeconds() throws IOException {
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream("{\"ts\":1719828000}\n".getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("ts", DataType.DATE_NANOS)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://declared-date-nanos-epoch-second",
                new NdJsonReaderCounters(),
                Map.of("ts", "epoch_second")
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(
                    EsqlDataTypeConverter.dateNanosToLong("2024-07-01T10:00:00.000000000Z"),
                    ((LongBlock) page.getBlock(0)).getLong(0)
                );
            }
        }
    }

    /**
     * A bare nanosecond count is out of range read as epoch millis (far past 2262): the cell nulls under null_field
     * and fails the read under fail_fast — it never reads as an instant.
     */
    public void testDeclaredDateNanosNanosecondCountIsOutOfRange() throws IOException {
        String ndjson = "{\"v\":1719828000000000000}\n{\"v\":1719828000000}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.DATE_NANOS, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertTrue("a nanosecond count nulls the cell", block.isNull(0));
            assertEquals(
                EsqlDataTypeConverter.dateNanosToLong("2024-07-01T10:00:00.000000000Z"),
                block.getLong(block.getFirstValueIndex(1))
            );
        }
        drainWarnings();
        expectThrows(
            ParsingException.class,
            () -> decodeOneColumn("{\"v\":1719828000000000000}\n", DataType.DATE_NANOS, ErrorPolicy.STRICT)
        );
    }

    /**
     * A declared `format` is authoritative and OVERRIDES the numeric-epoch shortcut, exactly as the datetime
     * arm does: a column declared {date_nanos, format:"yyyyMMdd"} reads the token 20260101 as 2026-01-01, NOT
     * as an epoch-millis number. This is the unit rule — the format names the unit, else the number is epoch millis.
     */
    public void testDeclaredDateNanosFormatOverridesNumericShortcut() throws IOException {
        String ndjson = "{\"ts\":20260101}\n";
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null, // file-level formatter unused; the column carries its own declared format
                List.of(attribute("ts", DataType.DATE_NANOS)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://declared-date-nanos",
                new NdJsonReaderCounters(),
                Map.of("ts", "yyyyMMdd")
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(EsqlDataTypeConverter.dateNanosToLong("2026-01-01T00:00:00Z"), ((LongBlock) page.getBlock(0)).getLong(0));
            }
        }
    }

    /**
     * A negative epoch has no date_nanos representation: never a negative nanos long — the cell fails through
     * the error policy (null_field nulls + warns; fail_fast fails the read).
     */
    public void testDeclaredDateNanosNegativeEpochIsPerCellFailure() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":-1}\n{\"v\":5}\n", DataType.DATE_NANOS, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertTrue("negative epoch nulls the cell", block.isNull(0));
            assertEquals("the good cell still decodes", 5_000_000L, block.getLong(block.getFirstValueIndex(1)));
        }
        drainWarnings();
        expectThrows(ParsingException.class, () -> decodeOneColumn("{\"v\":-1}\n", DataType.DATE_NANOS, ErrorPolicy.STRICT));
    }

    /**
     * With NO declared format, a boolean or a fractional number in a date_nanos column is an unsupported cross-kind
     * drift. The fractional case differs from the datetime arm on purpose, matching CSV and the columnar rails, where
     * a double source does not coerce into date_nanos. With a declared format a fractional token parses — pinned by
     * {@link #testDeclaredDateNanosFractionalTokenParsesThroughFormat}.
     */
    public void testDeclaredDateNanosCrossKindDrift() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":true}\n{\"v\":1.5}\n{\"v\":7}\n", DataType.DATE_NANOS, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertTrue("boolean in a date_nanos column nulls the cell", block.isNull(0));
            assertTrue("fractional number with no format nulls the cell", block.isNull(1));
            assertEquals(7_000_000L, block.getLong(block.getFirstValueIndex(2)));
        }
        drainWarnings();
    }

    /**
     * A fractional token under a declared format parses through it: {@code epoch_second} on {@code 1704067200.5} is
     * sub-second precision that date_nanos can represent exactly. The unit rule again — the format names the unit, so
     * the token is a fractional SECOND.
     */
    public void testDeclaredDateNanosFractionalTokenParsesThroughFormat() throws IOException {
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream("{\"ts\":1704067200.5}\n".getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("ts", DataType.DATE_NANOS)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://declared-date-nanos-fraction",
                new NdJsonReaderCounters(),
                Map.of("ts", "epoch_second")
            )
        ) {
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(EsqlDataTypeConverter.dateNanosToLong("2024-01-01T00:00:00.5Z"), ((LongBlock) page.getBlock(0)).getLong(0));
            }
        }
    }

    /**
     * Reads the response-header warnings emitted on the test thread and clears them so the parent
     * {@code ensureNoWarnings} post-check passes. Returns the unwrapped warning messages.
     */
    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    private static DatasetField attribute(String name, DataType type) {
        return NdJsonSchemaInferrer.attribute(name, type, true);
    }

    private static void assertMvAt(BytesRefBlock block, int position, BytesRef scratch, List<String> expected) {
        int count = block.getValueCount(position);
        assertEquals("value count at position " + position, expected.size(), count);
        int first = block.getFirstValueIndex(position);
        for (int v = 0; v < count; v++) {
            BytesRef ref = block.getBytesRef(first + v, scratch);
            // Pin both byte-level identity (to catch offset/length bookkeeping bugs) and string
            // round-trip (to catch any UTF-8 encoding bug that still happens to produce a
            // BytesRef::equals match against a corrupted reference).
            assertEquals("position " + position + " value " + v + " bytes", new BytesRef(expected.get(v)), ref);
            assertEquals("position " + position + " value " + v + " string", expected.get(v), ref.utf8ToString());
        }
    }

    /**
     * Read the {@code keywordScratch.bytes.length} via reflection. Used to assert allocation
     * behavior (growth, lack of growth) without exposing the field outside the package.
     */
    @SuppressForbidden(reason = "test-only reflection over the private keywordScratch to assert allocation behavior")
    private static int scratchCapacity(NdJsonPageDecoder decoder) throws Exception {
        Field f = NdJsonPageDecoder.class.getDeclaredField("keywordScratch");
        f.setAccessible(true);
        BytesRef ref = (BytesRef) f.get(decoder);
        return ref.bytes.length;
    }

    // --- declared unsigned_long reads ---

    private static long encoded(String magnitude) {
        return NumericUtils.asLongUnsigned(new BigInteger(magnitude));
    }

    private Page decodeOneColumn(String ndjson, DataType type, ErrorPolicy policy) throws IOException {
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", type)),
                null,
                10,
                blockFactory,
                policy,
                "test://ul",
                new NdJsonReaderCounters()
            )
        ) {
            return decoder.decodePage();
        }
    }

    /**
     * Before this change setupBuilders threw for a declared unsigned_long at block-builder construction — up
     * front, per page — so the read failed regardless of error_mode. The full [0, 2^64-1] domain must now decode,
     * from JSON integer tokens that overflow a signed long and from string tokens alike.
     */
    public void testDeclaredUnsignedLongDecodesFullDomain() throws IOException {
        String ndjson =
            "{\"v\":0}\n{\"v\":12345}\n{\"v\":9223372036854775808}\n{\"v\":18446744073709551615}\n{\"v\":\"18446744073709551614\"}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.UNSIGNED_LONG, ErrorPolicy.STRICT)) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals(5, block.getPositionCount());
            assertEquals(encoded("0"), block.getLong(0));
            assertEquals(encoded("12345"), block.getLong(1));
            assertEquals(encoded("9223372036854775808"), block.getLong(2));   // 2^63 — getLongValue would overflow
            assertEquals(encoded("18446744073709551615"), block.getLong(3));  // 2^64-1
            assertEquals(encoded("18446744073709551614"), block.getLong(4));  // string token
        }
    }

    /**
     * Exact wholes (including scientific) succeed; a non-whole fraction is refused under STRICT and nulls under
     * PERMISSIVE — deliberately unlike {@code ::unsigned_long}, which truncates toward zero.
     */
    public void testDeclaredUnsignedLongRequiresExactWholeNumber() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":42.0}\n{\"v\":\"1e3\"}\n", DataType.UNSIGNED_LONG, ErrorPolicy.STRICT)) {
            LongBlock block = page.getBlock(0);
            assertEquals(encoded("42"), block.getLong(0));
            assertEquals(encoded("1000"), block.getLong(1));
        }
        expectThrows(Exception.class, () -> decodeOneColumn("{\"v\":42.9}\n", DataType.UNSIGNED_LONG, ErrorPolicy.STRICT).close());
        try (Page page = decodeOneColumn("{\"v\":42.9}\n{\"v\":5}\n", DataType.UNSIGNED_LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertTrue("non-whole fraction must null the cell", block.isNull(0));
            assertEquals(encoded("5"), block.getLong(1));
        }
    }

    /** A missing field nulls the cell, exactly as for a declared long. */
    public void testDeclaredUnsignedLongNullsMissingField() throws IOException {
        try (Page page = decodeOneColumn("{\"other\":1}\n{\"v\":7}\n", DataType.UNSIGNED_LONG, ErrorPolicy.STRICT)) {
            LongBlock block = page.getBlock(0);
            assertTrue("absent field must null the cell", block.isNull(0));
            assertEquals(encoded("7"), block.getLong(1));
        }
    }

    /**
     * A bad VALUE is a per-cell data failure the error policy governs — never the blanket
     * unsupportedTypeForNdjson throw that used to fire before any cell was even looked at.
     */
    public void testDeclaredUnsignedLongBadValueIsPerCellUnderNullField() throws IOException {
        String ndjson = "{\"v\":-1}\n{\"v\":18446744073709551616}\n{\"v\":\"abc\"}\n{\"v\":5}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.UNSIGNED_LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertEquals(4, block.getPositionCount());
            assertTrue("negative nulls the cell", block.isNull(0));
            assertTrue("2^64 nulls the cell", block.isNull(1));
            assertTrue("garbage nulls the cell", block.isNull(2));
            assertEquals("the good cell still decodes", encoded("5"), block.getLong(3));
        }
    }

    /**
     * Exotic exponents must stay ordinary per-cell failures. {@code 1e999999999} is out of range (unmaterializable
     * whole); never an escaped {@link ArithmeticException}.
     */
    public void testDeclaredUnsignedLongExoticExponentIsAPerCellFailure() throws IOException {
        String ndjson = "{\"v\":\"1e999999999\"}\n{\"v\":1e999999999}\n{\"v\":5}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.UNSIGNED_LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertTrue("string exotic exponent nulls the cell", block.isNull(0));
            assertTrue("numeric exotic exponent nulls the cell", block.isNull(1));
            assertEquals("the good cell still decodes", encoded("5"), block.getLong(2));
        }
    }

    /** Multivalue unsigned_long arrays decode element-by-element through the same coercer. */
    public void testDeclaredUnsignedLongMultivalue() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":[1,18446744073709551615]}\n", DataType.UNSIGNED_LONG, ErrorPolicy.STRICT)) {
            LongBlock block = page.getBlock(0);
            assertEquals(2, block.getValueCount(0));
            int first = block.getFirstValueIndex(0);
            assertEquals(encoded("1"), block.getLong(first));
            assertEquals(encoded("18446744073709551615"), block.getLong(first + 1));
        }
    }

    /**
     * Under {@code null_field} a coercion failure on an element of an array removes that element and keeps the
     * readable ones, matching the columnar reader contract (see
     * {@code DeclaredTypeCoercionsTests.testMultiValuePositionKeepsReadableValuesOnFailure}); a position none of
     * whose elements can be read is null.
     * <p>
     * Input: four rows — a clean multivalue, a multivalue with one bad element, a second clean multivalue, and one
     * whose every element is bad. One summary for values removed from multi-valued cells, one detail per bad element.
     */
    public void testArrayCoercionFailureRemovesElementUnderNullField() throws IOException {
        String ndjson = "{\"v\":[10,20]}\n{\"v\":[10,\"notanumber\",30]}\n{\"v\":[40,50]}\n{\"v\":[\"x\",\"y\"]}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://array-poison",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals(4, block.getPositionCount());

            // first position: [10, 20]
            assertFalse("first row is not null", block.isNull(0));
            assertEquals(2, block.getValueCount(0));
            int i0 = block.getFirstValueIndex(0);
            assertEquals(10L, block.getLong(i0));
            assertEquals(20L, block.getLong(i0 + 1));

            // second position: "notanumber" removed, [10, 30] kept
            assertFalse("the bad element is removed, not the position", block.isNull(1));
            assertEquals(2, block.getValueCount(1));
            int i1 = block.getFirstValueIndex(1);
            assertEquals(10L, block.getLong(i1));
            assertEquals(30L, block.getLong(i1 + 1));

            // third position: [40, 50]
            assertFalse("third row is not null", block.isNull(2));
            assertEquals(2, block.getValueCount(2));
            int i2 = block.getFirstValueIndex(2);
            assertEquals(40L, block.getLong(i2));
            assertEquals(50L, block.getLong(i2 + 1));

            // fourth position: nothing readable survives
            assertTrue("a position none of whose elements can be read is null", block.isNull(3));
        }
        assertEquals(
            List.of(
                "Some values in [test://array-poison] cannot be read; " + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME,
                "row [2], column [v]: cannot read [notanumber] as [long]",
                "row [4], column [v]: cannot read [x] as [long]",
                "row [4], column [v]: cannot read [y] as [long]"
            ),
            warnings
        );
    }

    /**
     * A cell costs the error budget once however many of its elements fail, as a nulled cell does: with
     * {@code max_errors: 1} a record whose array has two bad elements stays within the budget.
     */
    public void testArrayCoercionFailuresChargeTheBudgetOncePerCell() throws IOException {
        String ndjson = "{\"v\":[1,\"x\",\"y\",4]}\n{\"v\":[5]}\n";
        try (
            Page page = decodePage(
                ndjson,
                List.of(attribute("v", DataType.LONG)),
                new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 1, 0.0, false)
            )
        ) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals(2, block.getPositionCount());
            assertEquals(2, block.getValueCount(0));
            assertEquals(1L, block.getLong(block.getFirstValueIndex(0)));
            assertEquals(4L, block.getLong(block.getFirstValueIndex(0) + 1));
        }
    }

    /**
     * Inside an array of objects a failing sub-field value is dropped from its own column only: the sibling
     * sub-field of the same element keeps its value. An element-free cell after the drop (here {@code a.c} in the
     * second record) yields to a later spelling of the column in the same record, in either key order.
     */
    public void testArrayOfObjectsFailureDropsOnlyTheFailingSubField() throws IOException {
        String ndjson = "{\"a\":[{\"b\":1,\"c\":\"bad\"},{\"b\":2,\"c\":3}],\"id\":10}\n"
            + "{\"a\":[{\"b\":4,\"c\":\"bad\"}],\"a.c\":5,\"id\":20}\n"
            + "{\"a.c\":6,\"a\":[{\"b\":7,\"c\":\"bad\"}],\"id\":30}\n";
        List<DatasetField> attributes = List.of(
            attribute("a.b", DataType.LONG),
            attribute("a.c", DataType.LONG),
            attribute("id", DataType.LONG)
        );
        try (Page page = decodePage(ndjson, attributes, new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, false))) {
            assertNotNull(page);
            assertEquals(3, page.getPositionCount());
            LongBlock ab = page.getBlock(0);
            LongBlock ac = page.getBlock(1);
            assertEquals(2, ab.getValueCount(0));
            assertEquals(1L, ab.getLong(ab.getFirstValueIndex(0)));
            assertEquals(2L, ab.getLong(ab.getFirstValueIndex(0) + 1));
            assertEquals("only the readable c survives", 1, ac.getValueCount(0));
            assertEquals(3L, ac.getLong(ac.getFirstValueIndex(0)));
            assertEquals(4L, ab.getLong(ab.getFirstValueIndex(1)));
            assertEquals("the empty entry yields the cell to the later flat spelling", 5L, ac.getLong(ac.getFirstValueIndex(1)));
            assertEquals(7L, ab.getLong(ab.getFirstValueIndex(2)));
            assertEquals("the earlier flat spelling survives the dropped value", 6L, ac.getLong(ac.getFirstValueIndex(2)));
            assertEquals(1, ac.getValueCount(2));
        }
    }

    /**
     * Under {@code skip_row}, a coercion failure inside an array drops the entire record — matching
     * the scalar coercion skip_row contract, and NOT just the poisoned position.
     */
    public void testArrayCoercionFailureSkipsRowUnderSkipRow() throws IOException {
        String ndjson = "{\"v\":[10,20]}\n{\"v\":[10,\"notanumber\",30]}\n{\"v\":[40,50]}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://array-skip",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals("poisoned row is dropped, two remain", 2, block.getPositionCount());

            // first surviving row: [10, 20]
            assertFalse(block.isNull(0));
            assertEquals(2, block.getValueCount(0));
            int i0 = block.getFirstValueIndex(0);
            assertEquals(10L, block.getLong(i0));
            assertEquals(20L, block.getLong(i0 + 1));

            // second surviving row: [40, 50]
            assertFalse(block.isNull(1));
            assertEquals(2, block.getValueCount(1));
            int i1 = block.getFirstValueIndex(1);
            assertEquals(40L, block.getLong(i1));
            assertEquals(50L, block.getLong(i1 + 1));
        }
        // SkipWarnings.add() emits a one-time summary header on the first call, then the detail — 2 messages total.
        assertEquals("one summary + one detail warning for the dropped row", 2, warnings.size());
        assertThat(warnings.get(1), Matchers.containsString("notanumber"));
    }

    /**
     * Under {@code skip_row}, a scalar coercion failure (a non-numeric string where a LONG is expected) drops the
     * entire record — the same contract the array coercion skip_row test asserts for multi-value positions.
     * Input: two records; the second has an uncoercible value in column {@code n}. Only the first record survives.
     */
    public void testScalarCoercionFailureDropsRowUnderSkipRow() throws IOException {
        String ndjson = "{\"n\": 42, \"k\": \"good\"}\n{\"n\": \"not_a_number\", \"k\": \"bad\"}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("n", DataType.LONG), attribute("k", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://scalar-skip",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock nBlock = page.getBlock(0);
            BytesRefBlock kBlock = page.getBlock(1);
            assertEquals("poisoned row is dropped, one remains", 1, page.getPositionCount());
            assertFalse(nBlock.isNull(0));
            assertEquals(42L, nBlock.getLong(nBlock.getFirstValueIndex(0)));
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("good"), BytesRef.deepCopyOf(kBlock.getBytesRef(0, scratch)));
        }
        // SkipWarnings.add() emits a one-time summary header on the first call, then the detail — 2 messages total.
        assertEquals("one summary + one detail warning for the dropped row", 2, warnings.size());
        assertThat(warnings.get(1), Matchers.containsString("not_a_number"));
    }

    /**
     * Under {@code null_field}, a scalar coercion failure nulls only the cell where coercion failed; the rest of the
     * record survives. Companion to {@link #testScalarCoercionFailureDropsRowUnderSkipRow} for the permissive path.
     * Input: two records; the second has an uncoercible value in column {@code n}. Both rows survive; the bad cell is null.
     */
    public void testScalarCoercionFailureNullsFieldUnderNullField() throws IOException {
        String ndjson = "{\"n\": 42, \"k\": \"good\"}\n{\"n\": \"not_a_number\", \"k\": \"bad\"}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("n", DataType.LONG), attribute("k", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://scalar-null-field",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock nBlock = page.getBlock(0);
            BytesRefBlock kBlock = page.getBlock(1);
            assertEquals("both rows survive under null_field", 2, page.getPositionCount());
            assertFalse("row 0 n is not null", nBlock.isNull(0));
            assertEquals(42L, nBlock.getLong(nBlock.getFirstValueIndex(0)));
            assertTrue("row 1 n is null (coercion failed)", nBlock.isNull(1));
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("good"), BytesRef.deepCopyOf(kBlock.getBytesRef(0, scratch)));
            assertEquals(new BytesRef("bad"), BytesRef.deepCopyOf(kBlock.getBytesRef(1, scratch)));
        }
        // SkipWarnings.add() emits a one-time summary header on the first call, then the detail — 2 messages total.
        assertEquals("one summary + one detail warning for the nulled cell", 2, warnings.size());
        assertThat(warnings.get(1), Matchers.containsString("not_a_number"));
    }

    /**
     * A multi-megabyte value that does not coerce to its column's type must not reach the client whole: the same
     * message is the {@code Warning} detail under the lenient modes and the error under {@code fail_fast}. The value
     * is cut to {@link ErrorExcerpts#MAX_EXCERPT_CHARS}; the frame -- column and target type -- stays.
     */
    public void testLongUnparseableValueIsTruncatedInWarningAndException() throws IOException {
        int length = 2_000_000;
        String big = "Z".repeat(length);
        // The frame around the value is well under 64 chars; the fail-fast hint and ParsingException's
        // position prefix add under 96 more. A value embedded twice, or whole, overshoots either bound.
        int warningBound = ErrorExcerpts.MAX_EXCERPT_CHARS + 64;
        int exceptionBound = warningBound + 96;
        for (String bad : List.of("\"" + big + "\"", "[1,\"" + big + "\"]")) {
            String ndjson = "{\"id\":1,\"v\":\"a\"}\n{\"id\":" + bad + ",\"v\":\"b\"}\n";
            for (ErrorPolicy lenient : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                List<String> warnings = new ArrayList<>();
                try (Page page = decodeIdAndV(ndjson, lenient, warnings)) {
                    assertNotNull(page);
                }
                String detail = warnings.stream().filter(w -> w.contains("cannot read [")).findFirst().orElseThrow();
                assertThat("warning carried the whole value", detail.length(), Matchers.lessThan(warningBound));
                assertThat(detail, Matchers.containsString("column [id]"));
                assertThat(detail, Matchers.containsString("] as [long]"));
                assertThat(detail, Matchers.containsString("(truncated, " + length + " chars total)"));
            }

            ParsingException e = expectThrows(ParsingException.class, () -> decodeIdAndV(ndjson, ErrorPolicy.STRICT, new ArrayList<>()));
            String message = e.getMessage();
            assertThat("exception carried the whole value", message.length(), Matchers.lessThan(exceptionBound));
            assertThat(message, Matchers.containsString("column [id]: cannot read ["));
            assertThat(message, Matchers.containsString("] as [long]"));
            assertThat(message, Matchers.containsString("(truncated, " + length + " chars total)"));
            assertThat(message, Matchers.containsString("set [error_mode] to [null_field]"));
        }
    }

    private Page decodeIdAndV(String ndjson, ErrorPolicy policy, List<String> warnings) throws IOException {
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("id", DataType.LONG), attribute("v", DataType.KEYWORD)),
                null,
                10,
                blockFactory,
                policy,
                "test://long-bad-value",
                new NdJsonReaderCounters(),
                warnings::add
            )
        ) {
            return decoder.decodePage();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // StreamReadConstraints violations. Jackson enforces its read limits in the TOKEN SCANNER, so
    // these never reach a decode arm or the per-cell coercionFailure sink — they belong to the
    // whole-line class routed through onNdjsonLineParseError. See that method's javadoc for why
    // null_field drops the line here instead of nulling a cell.
    // ---------------------------------------------------------------------------------------------

    /** A JSON number token longer than {@code StreamReadConstraints.getMaxNumberLength()} (1000). */
    private static String oversizedNumberRecord() {
        return "{\"v\":" + "1".repeat(1200) + "}";
    }

    /** A field name longer than {@code getMaxNameLength()} (50000), on a field that is NOT projected. */
    private static String oversizedFieldNameRecord() {
        return "{\"" + "n".repeat(60_000) + "\":1,\"v\":5}";
    }

    /** Array nesting deeper than {@code getMaxNestingDepth()} (1000). */
    private static String excessiveNestingRecord() {
        int depth = 1100;
        return "{\"v\":" + "[".repeat(depth) + "1" + "]".repeat(depth) + "}";
    }

    /**
     * fail_fast: an oversized number token aborts the read through the whole-line contract every other
     * whole-line failure uses, with Jackson's own limit text on the cause only. Without the constraint arm the raw
     * {@code StreamConstraintsException} escapes {@code decodePage} and is typed by
     * {@code ExternalFailures.surface}, leaving {@code error_mode} no say on any mode. The
     * {@code JSON over a parser limit} kind distinguishes a record that is well-formed but past a parser limit from
     * one that is genuinely malformed.
     */
    public void testOversizedNumberTokenFailsFastUnderStrict() {
        String ndjson = "{\"v\":1}\n" + oversizedNumberRecord() + "\n{\"v\":3}\n";
        ParsingException e = expectThrows(ParsingException.class, () -> decodeOneColumn(ndjson, DataType.LONG, ErrorPolicy.STRICT));
        assertThat(e.getMessage(), Matchers.containsString("row [2]: JSON over a parser limit"));
        assertThat(e.getMessage(), Matchers.not(Matchers.containsString("Number value length")));
        assertThat(e.getCause().getMessage(), Matchers.containsString("Number value length"));
    }

    /** null_field: the offending line is dropped (not null-filled) and both good lines survive. */
    public void testOversizedNumberTokenDropsLineUnderNullField() throws IOException {
        assertConstraintViolationDropsLine(oversizedNumberRecord(), ErrorPolicy.PERMISSIVE, "Number value length");
    }

    /** skip_row: identical outcome to null_field — the whole-line class cannot null a cell. */
    public void testOversizedNumberTokenDropsLineUnderSkipRow() throws IOException {
        assertConstraintViolationDropsLine(oversizedNumberRecord(), ErrorPolicy.LENIENT, "Number value length");
    }

    /**
     * The name-length limit trips on a field the query never projected, so there is no cell to null even
     * in principle — the case that rules a per-cell treatment out for this class.
     */
    public void testOversizedFieldNameDropsLineUnderNullField() throws IOException {
        assertConstraintViolationDropsLine(oversizedFieldNameRecord(), ErrorPolicy.PERMISSIVE, "Name length");
    }

    /** The depth limit trips on structure rather than on any value; same whole-line outcome. */
    public void testExcessiveNestingDropsLineUnderSkipRow() throws IOException {
        assertConstraintViolationDropsLine(excessiveNestingRecord(), ErrorPolicy.LENIENT, "Document nesting depth");
    }

    /** fail_fast on a non-number limit, pinning that the routing is class-level rather than number-specific. */
    public void testExcessiveNestingFailsFastUnderStrict() {
        String ndjson = "{\"v\":1}\n" + excessiveNestingRecord() + "\n";
        ParsingException e = expectThrows(ParsingException.class, () -> decodeOneColumn(ndjson, DataType.LONG, ErrorPolicy.STRICT));
        assertThat(e.getMessage(), Matchers.containsString("row [2]: JSON over a parser limit"));
        assertThat(e.getMessage(), Matchers.not(Matchers.containsString("Document nesting depth")));
        assertThat(e.getCause().getMessage(), Matchers.containsString("Document nesting depth"));
    }

    /**
     * The scanner reaches the token before projection is consulted, so an over-long number in a column the
     * query never asked for still takes the line. Worth pinning because the opposite is the intuitive guess:
     * a user who does not project {@code other} would expect its contents not to matter at all.
     */
    public void testOversizedNumberInAnUnprojectedFieldDropsLine() throws IOException {
        assertConstraintViolationDropsLine("{\"v\":5,\"other\":" + "1".repeat(1200) + "}", ErrorPolicy.LENIENT, "Number value length");
    }

    /** Same, for a token nested inside an array rather than sitting directly under a field. */
    public void testOversizedNumberInsideAnArrayDropsLine() throws IOException {
        assertConstraintViolationDropsLine("{\"v\":[9," + "1".repeat(1200) + "]}", ErrorPolicy.LENIENT, "Number value length");
    }

    /**
     * A record can fail twice — a per-cell coercion failure, then a constraint violation raised while the rest
     * of the record is drained — and must still cost the budget once. {@code max_errors} and
     * {@code max_error_ratio} are documented in records ("maximum malformed rows"), and
     * {@code coercionFailure} already enforces charge-once among per-cell failures; the whole-line sink has to
     * honour the same invariant or a single bad line can exhaust a budget of two.
     * <p>
     * Both warnings are still emitted. Under {@code null_field} the coercion warning says the cell was nulled
     * and the record kept, which the constraint violation then overrides by dropping the record whole — so
     * suppressing the second would leave the client with a warning that no longer describes the outcome.
     */
    public void testARecordFailingBothPerCellAndWholeLineIsChargedOnce() throws IOException {
        for (ErrorPolicy policy : List.of(ErrorPolicy.LENIENT, ErrorPolicy.PERMISSIVE)) {
            String ndjson = "{\"v\":1}\n{\"v\":\"notanumber\",\"other\":" + "1".repeat(1200) + "}\n{\"v\":3}\n";
            List<String> warnings = new ArrayList<>();
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://double-charge",
                    counters,
                    warnings::add
                );
                Page page = decoder.decodePage()
            ) {
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + ": the doubly-bad line is dropped", 2, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(3L, block.getLong(1));
            }
            assertEquals(policy.modeName() + ": one line, one charge", 1L, counters.snapshot().parseErrors());
        }
    }

    /**
     * The charge-once flag is per record, not sticky across records. The second line here is a BARE token, so
     * its violation is raised by the record-opening {@code nextToken} — which runs before the rest of the
     * per-record state is cleared. Resetting the flag with that other state instead of ahead of the token read
     * would let the first line's charge suppress the second's, and a file of consecutive bad lines would cost
     * the budget once in total. Asserts only the charge count: what the parser does with the line after a bare
     * record is a separate, pre-existing question ({@link #testConstraintViolationOnRecordOpeningTokenMatchesBareScalarRecovery}).
     */
    public void testConsecutiveFailingLinesAreEachCharged() throws IOException {
        String ndjson = "{\"v\":\"notanumber\"}\n" + "1".repeat(1200) + "\n";
        List<String> warnings = new ArrayList<>();
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://consecutive",
                counters,
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertTrue("both lines are bad, so nothing is committed", page == null || page.getPositionCount() == 0);
        }
        assertEquals("two distinct bad lines, two charges", 2L, counters.snapshot().parseErrors());
    }

    /**
     * Demonstrates the type-independence the rest of this block argues structurally: the violation is raised
     * while the token is scanned, before any {@code DataType} dispatch, so a keyword column loses the same
     * line a numeric column does. If the routing ever regressed to a per-arm fix in the numeric decoders,
     * this is the cell that would catch it.
     */
    public void testOversizedNumberDropsLineForAKeywordColumn() throws IOException {
        String ndjson = "{\"v\":\"a\"}\n" + oversizedNumberRecord() + "\n{\"v\":\"b\"}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.KEYWORD, ErrorPolicy.LENIENT)) {
            BytesRefBlock block = page.getBlock(0);
            assertEquals("the offending line is dropped, not null-filled", 2, block.getPositionCount());
            BytesRef scratch = new BytesRef();
            assertEquals(new BytesRef("a"), BytesRef.deepCopyOf(block.getBytesRef(0, scratch)));
            assertEquals(new BytesRef("b"), BytesRef.deepCopyOf(block.getBytesRef(1, scratch)));
        }
    }

    /**
     * Recovery on the byte-array path re-anchors by scanning for the next line terminator from the failed
     * parser's byte offset. That offset lands inside the bad line for a constraint violation, so the record
     * that follows it must still decode — a resync that skipped it would lose good data silently.
     */
    public void testConstraintViolationRecoversOnByteArrayPath() throws IOException {
        String ndjson = "{\"v\":1}\n" + oversizedNumberRecord() + "\n{\"v\":3}\n";
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://constraint-bytes",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals("the bad line is dropped, both good lines survive", 2, block.getPositionCount());
            assertEquals(1L, block.getLong(0));
            assertEquals(3L, block.getLong(1));
        }
        assertEquals("row [2]: JSON over a parser limit", warnings.get(1));
    }

    /**
     * The streaming path recovers by rescanning its line-aligned chunk from the failed record's first byte. Two good
     * lines follow the bad one so the assertion fails if recovery lands anywhere but the very next record.
     */
    public void testConstraintViolationRecoversOnStreamingPath() throws IOException {
        String ndjson = "{\"v\":1}\n" + oversizedNumberRecord() + "\n{\"v\":3}\n{\"v\":4}\n";
        try (Page page = decodeOneColumn(ndjson, DataType.LONG, ErrorPolicy.PERMISSIVE)) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals("the bad line is dropped, all three good lines survive", 3, block.getPositionCount());
            assertEquals(1L, block.getLong(0));
            assertEquals(3L, block.getLong(1));
            assertEquals(4L, block.getLong(2));
        }
    }

    /**
     * A constraint violation is an ordinary member of the non-strict error budget, not a free pass: with
     * {@code max_errors: 0} the first one trips the budget and fails the read.
     */
    public void testConstraintViolationCountsAgainstErrorBudget() {
        String ndjson = "{\"v\":1}\n" + oversizedNumberRecord() + "\n{\"v\":3}\n";
        ErrorPolicy noBudget = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0, 0.0, false);
        ParsingException e = expectThrows(ParsingException.class, () -> decodeOneColumn(ndjson, DataType.LONG, noBudget));
        assertThat(e.getMessage(), Matchers.containsString("[1] errors in [2] rows of [test://ul]; over [max_errors] of [0]"));
    }

    /**
     * Bad data is the client's, not ours, so every strict NDJSON read failure answers 400. This asserts the
     * status directly rather than the exception type, because the status is the contract users actually see and
     * the type is only how we carry it. Carrying any of these in the {@code QlServerException} family instead —
     * which has no {@code status()} override and so answers 500 — would page someone over a malformed input file.
     * The two genuine invariant failures in this class (missing lenient scratch builders) deliberately stay
     * server-class and are not listed here.
     */
    public void testEveryStrictReadFailureIsAClientError() {
        String oversized = "{\"v\":" + "1".repeat(1200) + "}\n";
        String badValue = "{\"v\":\"notanumber\"}\n";

        assertEquals(
            "whole-line parse failure",
            RestStatus.BAD_REQUEST,
            expectThrows(ParsingException.class, () -> decodeOneColumn(oversized, DataType.LONG, ErrorPolicy.STRICT)).status()
        );
        assertEquals(
            "per-cell coercion failure",
            RestStatus.BAD_REQUEST,
            expectThrows(ParsingException.class, () -> decodeOneColumn(badValue, DataType.LONG, ErrorPolicy.STRICT)).status()
        );
        assertEquals(
            "error budget exhausted",
            RestStatus.BAD_REQUEST,
            expectThrows(
                ParsingException.class,
                () -> decodeOneColumn(oversized, DataType.LONG, new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0, 0.0, false))
            ).status()
        );
    }

    /**
     * The fail-fast loop guards two call sites: the {@code nextToken} that opens a record, and {@code
     * decodeObject}. Every other strict test here lands on the second. A bare oversized token on its own line —
     * no enclosing object — is scanned by the record-opening {@code nextToken}, so this is the only test that
     * exercises the first. The message no longer names the phase, so this pins the row it reports and the
     * whole-line kind, and that the throw comes through the strict whole-line contract at all.
     */
    public void testConstraintViolationOnRecordOpeningTokenFailsFastUnderStrict() {
        String ndjson = "{\"v\":1}\n" + "1".repeat(1200) + "\n";
        ParsingException e = expectThrows(ParsingException.class, () -> decodeOneColumn(ndjson, DataType.LONG, ErrorPolicy.STRICT));
        assertThat(e.getMessage(), Matchers.containsString("row [2]: JSON over a parser limit; set [error_mode] to [skip_row]"));
        assertThat(e.getCause().getMessage(), Matchers.containsString("Number value length"));
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    /**
     * The limit is a cliff, and this pins which side of it does what. A number that overflows {@code long} but
     * stays under {@code getMaxNumberLength()} is scanned successfully and fails per CELL — the row survives with
     * that one column null. One digit past the limit the scanner never yields the token at all, so the whole line
     * goes. Same column, same {@code error_mode}, two different outcomes; a reader hitting the second case should
     * not be surprised into thinking the first case was in play.
     */
    public void testNumberLengthLimitIsTheBoundaryBetweenPerCellAndPerLine() throws IOException {
        String underLimit = "9".repeat(999);
        String overLimit = "9".repeat(1001);

        try (Page page = decodeOneColumn("{\"v\":" + underLimit + "}\n{\"v\":7}\n", DataType.LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertEquals("under the limit the row survives with a null cell", 2, block.getPositionCount());
            assertTrue("the over-long-but-scannable number nulls its cell", block.isNull(0));
            assertEquals(7L, block.getLong(1));
        }

        try (Page page = decodeOneColumn("{\"v\":" + overLimit + "}\n{\"v\":7}\n", DataType.LONG, ErrorPolicy.PERMISSIVE)) {
            LongBlock block = page.getBlock(0);
            assertEquals("past the limit the whole line goes", 1, block.getPositionCount());
            assertEquals(7L, block.getLong(0));
        }
    }

    /**
     * The decode loops catch the constraint violation at two sites: around {@code decodeObject}, and around the
     * {@code nextToken} that opens a record. A bare oversized scalar on its own line — no enclosing object — trips
     * the second one, which every other test here leaves unexercised.
     * <p>
    * Asserted differentially against a bare scalar that is perfectly VALID ( fix):
     * both must drop only the bad line and keep the record that follows it. This is a paired assertion so that
     * fixing one arm while leaving the other behind fails this test immediately — the two must always agree.
     */
    public void testConstraintViolationOnRecordOpeningTokenMatchesBareScalarRecovery() throws IOException {
        String oversized = "{\"v\":1}\n" + "1".repeat(1200) + "\n{\"v\":3}\n";
        String validBareScalar = "{\"v\":1}\n12345\n{\"v\":3}\n";

        try (
            Page constraintPage = decodeOneColumn(oversized, DataType.LONG, ErrorPolicy.PERMISSIVE);
            Page baselinePage = decodeOneColumn(validBareScalar, DataType.LONG, ErrorPolicy.PERMISSIVE)
        ) {
            LongBlock constraintBlock = constraintPage.getBlock(0);
            LongBlock baselineBlock = baselinePage.getBlock(0);
            assertEquals("baseline: both good records survive", 2, baselineBlock.getPositionCount());
            assertEquals(1L, baselineBlock.getLong(0));
            assertEquals(3L, baselineBlock.getLong(1));
            assertEquals(
                "an oversized bare token must recover exactly as a valid bare scalar does",
                baselineBlock.getPositionCount(),
                constraintBlock.getPositionCount()
            );
            assertEquals(1L, constraintBlock.getLong(0));
            assertEquals(3L, constraintBlock.getLong(1));
        }
    }

    /**
    * A bare JSON number on its own NDJSON line must drop only itself. The record
     * that follows it must survive — before the fix, the recovery logic consumed the line terminator while
     * scanning the number, then scanned forward again and swallowed the following record.
     * <p>
     * Covers both non-strict policies and uses the streaming ({@link java.io.InputStream}) path.
     */
    public void testBareNumberDropsSelf() throws IOException {
        String ndjson = "{\"v\":1}\n42\n{\"v\":2}\n{\"v\":3}\n";
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://bare-number-streaming",
                    counters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + ": page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + ": bare number drops only itself — three records survive", 3, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(2L, block.getLong(1));
                assertEquals(3L, block.getLong(2));
            }
            assertEquals(policy.modeName() + ": the bare number is charged exactly once", 1L, counters.snapshot().parseErrors());
        }
    }

    /**
     * Same as {@link #testBareNumberDropsSelf} but exercises the byte-array path, which recovers through
     * {@link NdJsonPageDecoder#nextLineStartByteAfter}, as the streaming path now does.
     */
    public void testBareNumberDropsSelfByteArray() throws IOException {
        String ndjson = "{\"v\":1}\n42\n{\"v\":2}\n{\"v\":3}\n";
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    bytes,
                    0,
                    bytes.length,
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://bare-number-bytes",
                    counters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + ": page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + ": bare number drops only itself — three records survive", 3, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(2L, block.getLong(1));
                assertEquals(3L, block.getLong(2));
            }
            assertEquals(policy.modeName() + ": the bare number is charged exactly once", 1L, counters.snapshot().parseErrors());
        }
    }

    private NdJsonPageDecoder framingDecoder(
        String ndjson,
        boolean byteArray,
        ErrorPolicy policy,
        NdJsonReaderCounters counters,
        List<String> warnings,
        int chunkSize
    ) throws IOException {
        byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
        if (byteArray) {
            return new NdJsonPageDecoder(
                bytes,
                0,
                bytes.length,
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10_000,
                blockFactory,
                policy,
                "test://framing-bytes",
                counters,
                warnings::add
            );
        }
        NdJsonPageDecoder decoder = new NdJsonPageDecoder(
            new ByteArrayInputStream(bytes),
            null,
            List.of(attribute("v", DataType.LONG)),
            null,
            10_000,
            blockFactory,
            policy,
            "test://framing-stream",
            counters,
            warnings::add
        );
        if (chunkSize > 0) {
            decoder.setChunkSizeForTesting(chunkSize);
        }
        return decoder;
    }

    private void assertFramingDrops(String ndjson, List<Long> expected, boolean byteArray) throws IOException {
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            List<String> warnings = new ArrayList<>();
            try (
                NdJsonPageDecoder decoder = framingDecoder(ndjson, byteArray, policy, counters, warnings, 0);
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + ": page must not be null", page);
                LongBlock block = page.getBlock(0);
                List<Long> actual = new ArrayList<>();
                for (int i = 0; i < block.getPositionCount(); i++) {
                    actual.add(block.getLong(i));
                }
                assertEquals(policy.modeName(), expected, actual);
            }
            assertEquals(policy.modeName() + ": the line is charged exactly once", 1L, counters.snapshot().parseErrors());
            assertThat(warnings.get(warnings.size() - 1), Matchers.containsString("row [2]: "));
        }
    }

    private static final String VALUE_SPANS_LINES = "{\"v\":1}\n{\"a\":\n{\"v\":3}\n";
    private static final String TRAILING_CONTENT = "{\"v\":1}\n{\"v\":2} x\n{\"v\":3}\n";
    private static final String TWO_VALUES_ON_A_LINE = "{\"v\":1}\n{\"v\":8}{\"v\":9}\n{\"v\":3}\n";

    /** The chunk buffer's breaker charge comes back even when closing the input fails. */
    public void testChunkBufferChargeReturnedWhenInputCloseFails() throws IOException {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        InputStream failingClose = new ByteArrayInputStream("{\"v\":1}\n".getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                throw new IOException("close failed");
            }
        };
        NdJsonPageDecoder decoder = new NdJsonPageDecoder(
            failingClose,
            null,
            List.of(attribute("v", DataType.LONG)),
            null,
            10,
            trackingFactory,
            ErrorPolicy.STRICT,
            "test://close-fails",
            new NdJsonReaderCounters()
        );
        try (Page page = decoder.decodePage()) {
            assertNotNull(page);
        }
        expectThrows(IOException.class, decoder::close);
        assertEquals("chunk buffer charge must be released", 0L, breaker.used());
    }

    /** The framing rules hold for every line terminator the splitter accepts, on both read paths. */
    public void testFramingFaultsUnderEveryLineTerminator() throws IOException {
        for (String terminator : List.of("\n", "\r", "\r\n")) {
            for (boolean byteArray : new boolean[] { false, true }) {
                assertFramingDrops(VALUE_SPANS_LINES.replace("\n", terminator), List.of(1L, 3L), byteArray);
                assertFramingDrops(TRAILING_CONTENT.replace("\n", terminator), List.of(1L, 3L), byteArray);
                assertFramingDrops(TWO_VALUES_ON_A_LINE.replace("\n", terminator), List.of(1L, 3L), byteArray);
            }
        }
    }

    /** A value that runs onto the next line drops its own line, and the record on that next line is read. */
    public void testValueSpanningALineTerminatorDropsSelf() throws IOException {
        assertFramingDrops(VALUE_SPANS_LINES, List.of(1L, 3L), false);
    }

    public void testValueSpanningALineTerminatorDropsSelfByteArray() throws IOException {
        assertFramingDrops(VALUE_SPANS_LINES, List.of(1L, 3L), true);
    }

    /** Content after a complete record is that line's fault, not the next row's. */
    public void testTrailingContentDropsItsLine() throws IOException {
        assertFramingDrops(TRAILING_CONTENT, List.of(1L, 3L), false);
    }

    public void testTrailingContentDropsItsLineByteArray() throws IOException {
        assertFramingDrops(TRAILING_CONTENT, List.of(1L, 3L), true);
    }

    /** Two records on one line are one malformed record, not two rows. */
    public void testTwoValuesOnOneLineDropsTheLine() throws IOException {
        assertFramingDrops(TWO_VALUES_ON_A_LINE, List.of(1L, 3L), false);
    }

    public void testTwoValuesOnOneLineDropsTheLineByteArray() throws IOException {
        assertFramingDrops(TWO_VALUES_ON_A_LINE, List.of(1L, 3L), true);
    }

    public void testTrailingContentNamesItsOwnRow() throws IOException {
        for (boolean byteArray : new boolean[] { false, true }) {
            List<String> warnings = new ArrayList<>();
            try (
                NdJsonPageDecoder decoder = framingDecoder(
                    TRAILING_CONTENT,
                    byteArray,
                    ErrorPolicy.LENIENT,
                    new NdJsonReaderCounters(),
                    warnings,
                    0
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
            }
            assertEquals("one summary + one detail warning", 2, warnings.size());
            assertEquals("row [2]: mis-framed record", warnings.get(1));

            ParsingException e = expectThrows(ParsingException.class, () -> {
                try (
                    NdJsonPageDecoder decoder = framingDecoder(
                        TRAILING_CONTENT,
                        byteArray,
                        ErrorPolicy.STRICT,
                        new NdJsonReaderCounters(),
                        new ArrayList<>(),
                        0
                    );
                    Page ignored = decoder.decodePage()
                ) {
                    fail("strict mode must not read past the mis-framed line");
                }
            });
            assertThat(e.getMessage(), Matchers.containsString("row [2]: mis-framed record"));
        }
    }

    /** A pretty-printed object is not one record per line, so it reads as nothing and the next real record survives. */
    public void testPrettyPrintedObjectIsDroppedAndNextRecordSurvives() throws IOException {
        String ndjson = "{\n  \"v\": 1\n}\n{\"v\":2}\n";
        for (boolean byteArray : new boolean[] { false, true }) {
            try (
                NdJsonPageDecoder decoder = framingDecoder(
                    ndjson,
                    byteArray,
                    ErrorPolicy.PERMISSIVE,
                    new NdJsonReaderCounters(),
                    new ArrayList<>(),
                    0
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(page);
                LongBlock block = page.getBlock(0);
                assertEquals(1, block.getPositionCount());
                assertEquals(2L, block.getLong(0));
            }
        }
    }

    /** The chunk the streaming path feeds the parser must not change what is read, wherever the boundary falls. */
    public void testChunkSizeDoesNotChangeWhatIsRead() throws IOException {
        StringBuilder ndjson = new StringBuilder();
        List<Long> expected = new ArrayList<>();
        int records = between(50, 200);
        for (int i = 0; i < records; i++) {
            String terminator = randomFrom("\n", "\r\n", "\r");
            if (i % 17 == 5) {
                ndjson.append("{\"v\":").append(i).append("}{\"v\":0}").append(terminator);
            } else if (i % 13 == 7) {
                ndjson.append("{\"a\":").append(terminator);
            } else {
                ndjson.append("{\"v\":").append(i).append("}").append(randomFrom("", " ", "\t")).append(terminator);
                expected.add((long) i);
            }
        }
        for (int chunkSize : new int[] { 1, 3, 8, randomIntBetween(9, 64), randomIntBetween(65, 1024), 1 << 20 }) {
            try (
                NdJsonPageDecoder decoder = framingDecoder(
                    ndjson.toString(),
                    false,
                    ErrorPolicy.PERMISSIVE,
                    new NdJsonReaderCounters(),
                    new ArrayList<>(),
                    chunkSize
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull("chunkSize=" + chunkSize, page);
                LongBlock block = page.getBlock(0);
                List<Long> actual = new ArrayList<>();
                for (int i = 0; i < block.getPositionCount(); i++) {
                    actual.add(block.getLong(i));
                }
                assertEquals("chunkSize=" + chunkSize, expected, actual);
            }
        }
    }

    /**
     * Jackson can already have crossed a line boundary while tokenizing a bare number, which is why recovery
     * restarts from the failed record's own first byte. Jackson increments its line counter on {@code '\n'} and bare
     * {@code '\r'}, so the detection works for LF, CR, and CRLF line endings.
     * <p>
     * CR risk: a bare CR followed by {@code '\n'} (CRLF) could leave a dangling {@code '\n'} in the
     * released buffer if Jackson's scanner only consumed the {@code '\r'} — but Jackson's byte-stream reader
     * reads the {@code '\n'} too when it follows immediately (CRLF → one line break), so the buffer starts
     * at the next record after both bytes, not just after the {@code '\r'}.
     */
    public void testBareNumberWithCrAndCrlfLineEndings() throws IOException {
        for (String eol : List.of("\r", "\r\n")) {
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                String tag = eol.equals("\r") ? "CR" : "CRLF";
                String ndjson = "{\"v\":1}" + eol + "42" + eol + "{\"v\":2}" + eol + "{\"v\":3}" + eol;
                byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);

                // Streaming path
                NdJsonReaderCounters streamCounters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        new ByteArrayInputStream(bytes),
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://bare-number-" + tag.toLowerCase(Locale.ROOT) + "-streaming",
                        streamCounters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " " + tag + " streaming: page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(policy.modeName() + " " + tag + " streaming: bare number drops only itself", 3, block.getPositionCount());
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(
                    policy.modeName() + " " + tag + " streaming: the bare number is charged exactly once",
                    1L,
                    streamCounters.snapshot().parseErrors()
                );

                // Byte-array path
                NdJsonReaderCounters bytesCounters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        bytes,
                        0,
                        bytes.length,
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://bare-number-" + tag.toLowerCase(Locale.ROOT) + "-bytes",
                        bytesCounters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " " + tag + " byte-array: page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(policy.modeName() + " " + tag + " byte-array: bare number drops only itself", 3, block.getPositionCount());
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(
                    policy.modeName() + " " + tag + " byte-array: the bare number is charged exactly once",
                    1L,
                    bytesCounters.snapshot().parseErrors()
                );
            }
        }
    }

    /**
     * Bare scalars other than numbers — quoted strings, booleans, null, arrays — already recovered correctly
    * before , because their tokenizers do not consume the line terminator as a
     * lookahead byte. Verifies the fix did not regress them.
     */
    public void testOtherBareScalarsRecoverCorrectly() throws IOException {
        String suffix = "\n{\"v\":2}\n{\"v\":3}\n";
        for (String bareScalar : List.of("\"hello\"", "true", "false", "null", "[1,2,3]")) {
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                String ndjson = "{\"v\":1}\n" + bareScalar + suffix;
                try (Page page = decodeOneColumn(ndjson, DataType.LONG, policy)) {
                    assertNotNull(policy.modeName() + " bare " + bareScalar + ": page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(
                        policy.modeName() + " bare " + bareScalar + ": drops only itself — three records survive",
                        3,
                        block.getPositionCount()
                    );
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
            }
        }
    }

    /**
     * An oversized bare number (one that trips {@code StreamReadConstraints}' number-length limit during
     * {@code nextToken}) must also drop only itself, not the following record.
     * Both the streaming and byte-array paths are exercised, under both non-strict policies.
     */
    public void testConstraintViolationOnBareNumberDropsSelf() throws IOException {
        String ndjson = "{\"v\":1}\n" + "1".repeat(1200) + "\n{\"v\":2}\n{\"v\":3}\n";
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            // Streaming path
            NdJsonReaderCounters streamingCounters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://bare-constraint-streaming",
                    streamingCounters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + " streaming: page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + " streaming: oversized bare number drops only itself", 3, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(2L, block.getLong(1));
                assertEquals(3L, block.getLong(2));
            }
            assertEquals(
                policy.modeName() + " streaming: the oversized number is charged exactly once",
                1L,
                streamingCounters.snapshot().parseErrors()
            );

            // Byte-array path
            byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
            NdJsonReaderCounters bytesCounters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    bytes,
                    0,
                    bytes.length,
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://bare-constraint-bytes",
                    bytesCounters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + " byte-array: page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + " byte-array: oversized bare number drops only itself", 3, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(2L, block.getLong(1));
                assertEquals(3L, block.getLong(2));
            }
            assertEquals(
                policy.modeName() + " byte-array: the oversized number is charged exactly once",
                1L,
                bytesCounters.snapshot().parseErrors()
            );
        }
    }

    /**
     * An invalid bare token (not a JSON object; one whose tokenizer advances past the line terminator without
     * bumping Jackson's line counter) must drop only itself, not the following record. Exercises the streaming
     * path, whose chunk rescan restarts at the line after the failed record's first byte, wherever the tokenizer stopped.
     * <p>
     * Tokens covered: every identifier-like token whose rejection path in Jackson consumes the newline as the
     * first non-{@link Character#isJavaIdentifierPart} byte, plus the lone {@code -} case that goes through
     * {@code _parseNegNumber}. Valid bare numbers ({@code 42}) are already covered by
     * {@link #testBareNumberDropsSelf}.
     */
    public void testInvalidBareTokenDropsSelf() throws IOException {
        //
        for (String badToken : List.of("not_json", "nul", "tru", "falsey", "n", "nan", "Infinityx", "-")) {
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                String ndjson = "{\"v\":1}\n" + badToken + "\n{\"v\":2}\n{\"v\":3}\n";
                NdJsonReaderCounters counters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://invalid-bare-token-streaming",
                        counters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " bare " + badToken + ": page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(
                        policy.modeName() + " bare " + badToken + ": drops only itself — three records survive",
                        3,
                        block.getPositionCount()
                    );
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(policy.modeName() + " bare " + badToken + ": charged exactly once", 1L, counters.snapshot().parseErrors());
            }
        }
    }

    /**
     * Same as {@link #testInvalidBareTokenDropsSelf} but exercises the byte-array path, which recovers through
     * {@link NdJsonPageDecoder#nextLineStartByteAfter}, which the streaming path now shares.
     */
    public void testInvalidBareTokenDropsSelfByteArray() throws IOException {
        //
        for (String badToken : List.of("not_json", "nul", "tru", "falsey", "n", "nan", "Infinityx", "-")) {
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                String ndjson = "{\"v\":1}\n" + badToken + "\n{\"v\":2}\n{\"v\":3}\n";
                byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
                NdJsonReaderCounters counters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        bytes,
                        0,
                        bytes.length,
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://invalid-bare-token-bytes",
                        counters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " bare " + badToken + " byte-array: page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(
                        policy.modeName() + " bare " + badToken + " byte-array: drops only itself — three records survive",
                        3,
                        block.getPositionCount()
                    );
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(
                    policy.modeName() + " bare " + badToken + " byte-array: charged exactly once",
                    1L,
                    counters.snapshot().parseErrors()
                );
            }
        }
    }

    /**
     * Two consecutive invalid bare tokens between valid records. Each recovery creates a fresh
     * parser, so no state may carry from the first recovery into the second. Pins the "consecutive bad lines" invariant noted
     * in the spec.
     */
    public void testConsecutiveInvalidBareTokensDropThemselves() throws IOException {
        //
        String ndjson = "{\"v\":1}\nnot_json\nnul\n{\"v\":2}\n";
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://consecutive-invalid-bare-tokens",
                    counters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + ": page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + ": both bad lines drop, both good records survive", 2, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
                assertEquals(2L, block.getLong(1));
            }
            assertEquals(policy.modeName() + ": two bad lines, two charges", 2L, counters.snapshot().parseErrors());
        }
    }

    /**
     * CR and CRLF line-ending variants of {@link #testInvalidBareTokenDropsSelf} and
     * {@link #testInvalidBareTokenDropsSelfByteArray}, mirroring
     * {@link #testBareNumberWithCrAndCrlfLineEndings}.
     */
    public void testInvalidBareTokenWithCrAndCrlfLineEndings() throws IOException {
        //
        for (String eol : List.of("\r", "\r\n")) {
            String tag = eol.equals("\r") ? "CR" : "CRLF";
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
                String ndjson = "{\"v\":1}" + eol + "not_json" + eol + "{\"v\":2}" + eol + "{\"v\":3}" + eol;
                byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);

                // Streaming path
                NdJsonReaderCounters streamCounters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        new ByteArrayInputStream(bytes),
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://invalid-bare-token-" + tag.toLowerCase(Locale.ROOT) + "-streaming",
                        streamCounters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " " + tag + " streaming: page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(
                        policy.modeName() + " " + tag + " streaming: bare not_json drops only itself",
                        3,
                        block.getPositionCount()
                    );
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(
                    policy.modeName() + " " + tag + " streaming: charged exactly once",
                    1L,
                    streamCounters.snapshot().parseErrors()
                );

                // Byte-array path
                NdJsonReaderCounters bytesCounters = new NdJsonReaderCounters();
                try (
                    NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                        bytes,
                        0,
                        bytes.length,
                        null,
                        List.of(attribute("v", DataType.LONG)),
                        null,
                        10,
                        blockFactory,
                        policy,
                        "test://invalid-bare-token-" + tag.toLowerCase(Locale.ROOT) + "-bytes",
                        bytesCounters
                    );
                    Page page = decoder.decodePage()
                ) {
                    assertNotNull(policy.modeName() + " " + tag + " byte-array: page must not be null", page);
                    LongBlock block = page.getBlock(0);
                    assertEquals(
                        policy.modeName() + " " + tag + " byte-array: bare not_json drops only itself",
                        3,
                        block.getPositionCount()
                    );
                    assertEquals(1L, block.getLong(0));
                    assertEquals(2L, block.getLong(1));
                    assertEquals(3L, block.getLong(2));
                }
                assertEquals(
                    policy.modeName() + " " + tag + " byte-array: charged exactly once",
                    1L,
                    bytesCounters.snapshot().parseErrors()
                );
            }
        }
    }

    /**
     * An invalid bare token at EOF (no trailing newline) must drop only itself and leave the last committed
     * record intact. The rescan finds no terminator after the record's start, reaches EOF
     * and exits cleanly.
     */
    public void testInvalidBareTokenAtEofDropsSelf() throws IOException {
        //
        String ndjson = "{\"v\":1}\nnot_json"; // no trailing \n
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, ErrorPolicy.LENIENT)) {
            NdJsonReaderCounters counters = new NdJsonReaderCounters();
            try (
                NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                    new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                    null,
                    List.of(attribute("v", DataType.LONG)),
                    null,
                    10,
                    blockFactory,
                    policy,
                    "test://invalid-bare-token-eof",
                    counters
                );
                Page page = decoder.decodePage()
            ) {
                assertNotNull(policy.modeName() + ": page must not be null", page);
                LongBlock block = page.getBlock(0);
                assertEquals(policy.modeName() + ": the one committed record survives", 1, block.getPositionCount());
                assertEquals(1L, block.getLong(0));
            }
            assertEquals(policy.modeName() + ": bad token charged exactly once", 1L, counters.snapshot().parseErrors());
        }
    }

    /**
     * Shared body for the non-strict cases: one good line, the offending line, one good line. The offending
     * line is dropped, both good lines decode, and the client sees SkipWarnings' summary plus a detail naming
     * the row and the kind only. {@code jacksonLimitText} is the name of the limit in Jackson's own message,
     * which names Jackson's classes and so must not reach the client.
     */
    private void assertConstraintViolationDropsLine(String badRecord, ErrorPolicy policy, String jacksonLimitText) throws IOException {
        String ndjson = "{\"v\":1}\n" + badRecord + "\n{\"v\":3}\n";
        List<String> warnings = new ArrayList<>();
        NdJsonReaderCounters counters = new NdJsonReaderCounters();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG)),
                null,
                10,
                blockFactory,
                policy,
                "test://constraint",
                counters,
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock block = page.getBlock(0);
            assertEquals("the offending line is dropped, not null-filled", 2, block.getPositionCount());
            assertFalse("a dropped line must not leave a null position behind", block.isNull(0));
            assertFalse("a dropped line must not leave a null position behind", block.isNull(1));
            assertEquals(1L, block.getLong(0));
            assertEquals(3L, block.getLong(1));
        }
        // SkipWarnings.add() emits a one-time summary header on the first call, then the detail.
        assertEquals("one summary + one detail warning for the dropped line", 2, warnings.size());
        assertEquals("row [2]: JSON over a parser limit", warnings.get(1));
        assertThat(warnings.get(1), Matchers.not(Matchers.containsString(jacksonLimitText)));
        assertEquals("the dropped line is charged exactly once", 1L, counters.snapshot().parseErrors());
    }

    /**
     * A coercion failure inside a nested array (array of arrays flattened) must leave the parser past the inner
     * END_ARRAY — otherwise the outer array stops too early and sibling fields on the same record read the wrong
     * tokens and come back null. Under {@code null_field} the bad element is dropped from the flattened entry and
     * the decode continues; under {@code skip_row} the poison drains both arrays and the record is dropped.
     *
     * <p>Input: {@code {"v":[[10,"notanumber"],30],"w":1}}.
     * Expected under {@code null_field}: {@code v} is {@code [10, 30]}, {@code w} is 1.
     */
    public void testNestedArrayPoisonDrainsToInnerEndArray() throws IOException {
        String ndjson = "{\"v\":[[10,\"notanumber\"],30],\"w\":1}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG), attribute("w", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.PERMISSIVE,
                "test://nested-array-poison",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock v = page.getBlock(0);
            LongBlock w = page.getBlock(1);
            assertEquals(1, v.getPositionCount());
            assertEquals(1, w.getPositionCount());
            assertEquals("only the bad element is dropped from the flattened entry", 2, v.getValueCount(0));
            assertEquals(10L, v.getLong(v.getFirstValueIndex(0)));
            assertEquals(30L, v.getLong(v.getFirstValueIndex(0) + 1));
            assertFalse("w must not be null — sibling field after the nested array", w.isNull(0));
            assertEquals(1L, w.getLong(w.getFirstValueIndex(0)));
        }

        String withCleanRecord = ndjson + "{\"v\":[5],\"w\":2}\n";
        try (
            Page page = decodePage(
                withCleanRecord,
                List.of(attribute("v", DataType.LONG), attribute("w", DataType.LONG)),
                new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 100, 0.0, false)
            )
        ) {
            assertNotNull(page);
            assertEquals("the poisoned record is dropped whole", 1, page.getPositionCount());
            LongBlock w = page.getBlock(1);
            assertEquals("w belongs to the clean record, so the poison drained both arrays", 2L, w.getLong(w.getFirstValueIndex(0)));
        }
    }

    /**
     * Under {@code skip_row}, two poisoned arrays in the same record must not assert.
     * The first array sets {@code rowDroppedBySkipRow = true}; the second array then re-enters
     * {@code coercionFailure} with {@code rowDroppedBySkipRow} already set and {@code inArray = true}.
     * Without the fix the early return exits without throwing {@code PoisonedPositionException}, so
     * the array loop calls {@code endPositionEntry} with no values appended → {@code AssertionError}.
     */
    public void testSkipRowTwoPoisonedArraysNoAssert() throws IOException {
        String ndjson = "{\"a\":[\"x\"],\"b\":[\"y\"]}\n{\"a\":[1],\"b\":[2]}\n";
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("a", DataType.LONG), attribute("b", DataType.LONG)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://skip-row-two-arrays",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            LongBlock a = page.getBlock(0);
            LongBlock b = page.getBlock(1);
            assertEquals("only the clean second row survives", 1, a.getPositionCount());
            assertEquals(1L, a.getLong(a.getFirstValueIndex(0)));
            assertEquals(2L, b.getLong(b.getFirstValueIndex(0)));
        }
    }

    /**
     * One decodable JSON token per declarable type, so a test can sweep {@link DeclaredSchemaValidator#declarableTypes()}
     * and fail loudly when a newly declarable type has no fixture rather than silently skipping it.
     * <p>
     * A superset: it carries {@code TEXT}, which is not declarable but is still a type this decoder handles. The
     * sweeps index by declarable type, so the extra entry is inert.
     */
    private static final Map<DataType, String> DECLARABLE_TOKEN = Map.of(
        DataType.KEYWORD,
        "\"abc\"",
        DataType.TEXT,
        "\"abc\"",
        DataType.LONG,
        "123",
        DataType.INTEGER,
        "123",
        DataType.DOUBLE,
        "1.5",
        DataType.BOOLEAN,
        "true",
        DataType.DATETIME,
        "\"2020-01-01T00:00:00.000Z\"",
        DataType.DATE_NANOS,
        "\"2020-01-01T00:00:00.000Z\"",
        DataType.UNSIGNED_LONG,
        "18446744073709551615",
        DataType.IP,
        "\"192.168.0.1\""
    );

    /**
     * Drift pin. setupBuilders no longer enumerates the type -> shape mapping; it derives it from the shared
     * authority. Every declarable type must therefore build, with the shape that authority prescribes, and no
     * type may reach unsupportedTypeForNdjson. This is what stops the next declarable type repeating the
     * unsigned_long bug.
     */
    public void testEveryDeclarableTypeBuildsTheAuthorityShape() throws IOException {
        for (DataType type : DeclaredSchemaValidator.declarableTypes()) {
            String cell = DECLARABLE_TOKEN.get(type);
            assertNotNull("no fixture token for declarable type [" + type + "] — add one", cell);
            try (Page page = decodeOneColumn("{\"v\":" + cell + "}\n", type, ErrorPolicy.STRICT)) {
                assertNotNull("no page for declared [" + type + "]", page);
                Block block = page.getBlock(0);
                assertEquals("shape drift for declared [" + type + "]", DeclaredTypeCoercions.elementTypeFor(type), block.elementType());
                assertFalse("declared [" + type + "] produced a null cell — missing decode arm?", block.isNull(0));
            }
        }
    }

    // --- lenient scratch-builder sizing ---

    /**
     * Batch size for the scratch-sizing tests. Large enough that one page-sized builder reservation
     * ({@code batchSize * Long.BYTES}) is unmistakable next to the tens of bytes a record-sized scratch
     * builder reserves, and larger than the streaming chunk buffer ({@link NdJsonPageDecoder#DEFAULT_CHUNK_SIZE}), which
     * is charged to the same breaker.
     */
    private static final int LENIENT_BATCH_SIZE = 64 * 1024;

    /** What a LONG builder charges for a page-sized backing array. */
    private static final long PAGE_SIZED_BYTES = (long) LENIENT_BATCH_SIZE * Long.BYTES;

    /**
     * The lenient decode path builds a fresh set of scratch builders for every record so a mid-record parse
     * error can be discarded without corrupting the page. Those builders hold exactly one record, so they must
     * be sized for one record: sizing them at {@code batchSize} zero-fills a page-sized array and reserves it on
     * the breaker once per record, which is the dominant cost of the lenient path on a large file.
     * <p>
     * Asserted as a count of page-sized reservations: only the once-per-page builders set up in
     * {@code decodePage} may make one, so the total is the number of projected columns whose builders draw on
     * {@code breaker} — regardless of how many records were decoded. A per-record page-sized scratch turns that
     * into {@code columns * (1 + records)}.
     */
    private static void assertScratchIsRecordSized(CountingBreaker breaker, int pageSizedColumns) {
        assertEquals(
            "only the once-per-page builders may reserve page-sized memory; more means the lenient per-record "
                + "scratch builders are page-sized again",
            pageSizedColumns,
            breaker.reservationsOfAtLeast(PAGE_SIZED_BYTES)
        );
        assertEquals("every reservation released once decoder and page are closed", 0L, breaker.used());
    }

    /**
     * {@code error_mode: null_field} ({@link ErrorPolicy#PERMISSIVE}) decodes through the per-record scratch
     * builders. Covers a multivalue array (exercising the scratch's grow-on-demand path now that it no longer
     * starts page-sized), a single value, a missing field, a keyword column, and a dotted column reached through
     * {@code setupBuilders}' recursion — so the nested arm is held to the same sizing as the flat one. Pins that
     * the decoded values are unchanged alongside the allocation invariant.
     * <p>
     * The KEYWORD column is not counted: {@code BytesRefBlockBuilder} backs onto {@code BytesRefArray} over
     * {@link BigArrays#NON_RECYCLING_INSTANCE}, which draws on no breaker. Its sizing is covered by
     * {@link #testLenientCostsNoMoreThanStrictForEveryDeclarableType}.
     */
    public void testLenientScratchBuildersAreRecordSizedNotPageSized() throws IOException {
        String ndjson = """
            {"v":[1,2,3],"w":10,"k":"a","a":{"b":100}}
            {"v":42,"w":20,"k":"b","a":{"b":200}}
            {"w":30,"k":"c","a":{"b":300}}
            {"v":[7,8],"w":40,"k":"d","a":{"b":400}}
            """;
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(
                    attribute("v", DataType.LONG),
                    attribute("w", DataType.LONG),
                    attribute("k", DataType.KEYWORD),
                    attribute("a.b", DataType.LONG)
                ),
                null,
                LENIENT_BATCH_SIZE,
                trackingFactory,
                ErrorPolicy.PERMISSIVE,
                "test://lenient-scratch",
                new NdJsonReaderCounters()
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals(4, page.getPositionCount());
            LongBlock v = page.getBlock(0);
            LongBlock w = page.getBlock(1);
            BytesRefBlock k = page.getBlock(2);
            LongBlock nested = page.getBlock(3);
            BytesRef scratch = new BytesRef();

            assertEquals(3, v.getValueCount(0));
            int i0 = v.getFirstValueIndex(0);
            assertEquals(1L, v.getLong(i0));
            assertEquals(2L, v.getLong(i0 + 1));
            assertEquals(3L, v.getLong(i0 + 2));

            assertEquals(42L, v.getLong(v.getFirstValueIndex(1)));
            assertTrue("missing field nulls the cell", v.isNull(2));

            assertEquals(2, v.getValueCount(3));
            int i3 = v.getFirstValueIndex(3);
            assertEquals(7L, v.getLong(i3));
            assertEquals(8L, v.getLong(i3 + 1));

            for (int p = 0; p < 4; p++) {
                assertFalse("w present at " + p, w.isNull(p));
                assertEquals((p + 1) * 10L, w.getLong(w.getFirstValueIndex(p)));
                assertFalse("a.b present at " + p, nested.isNull(p));
                assertEquals((p + 1) * 100L, nested.getLong(nested.getFirstValueIndex(p)));
            }
            assertMvAt(k, 0, scratch, List.of("a"));
            assertMvAt(k, 1, scratch, List.of("b"));
            assertMvAt(k, 2, scratch, List.of("c"));
            assertMvAt(k, 3, scratch, List.of("d"));
        }
        assertScratchIsRecordSized(breaker, 3);
    }

    /**
     * The same invariant across every declarable type, stated against the strict path.
     * <p>
     * The two assertions above count reservations made through the block factory's breaker, which covers the
     * fixed-width types but not {@code keyword}/{@code text}/{@code ip}: those back onto a {@code BytesRefArray}
     * charged to {@link BigArrays} instead. Wiring one counter into both places and comparing lenient against
     * strict covers every type uniformly — strict decodes the same records into the same page builders with no
     * scratch at all, so it is the natural baseline for what the data legitimately costs, and no knowledge of how
     * {@code BigArrays} splits a large allocation into reservations is needed to state the claim.
     * <p>
     * Sweeping {@link DeclaredSchemaValidator#declarableTypes()} rather than naming types means a type that
     * becomes declarable later is held to this invariant automatically, and one whose builder is special-cased
     * out of the shared {@code setupBuilders} path fails here rather than silently regressing.
     */
    public void testLenientCostsNoMoreThanStrictForEveryDeclarableType() throws IOException {
        for (DataType type : DeclaredSchemaValidator.declarableTypes()) {
            String cell = DECLARABLE_TOKEN.get(type);
            assertNotNull("no fixture token for declarable type [" + type + "] — add one", cell);
            String ndjson = ("{\"v\":" + cell + "}\n").repeat(5);
            assertEquals(
                "lenient decoding of ["
                    + type
                    + "] must not reserve page-scale memory that strict does not: any excess is per-record "
                    + "scratch sized for a whole page",
                pageScaleReservations(type, ndjson, ErrorPolicy.STRICT),
                pageScaleReservations(type, ndjson, ErrorPolicy.PERMISSIVE)
            );
        }
    }

    /**
     * Decodes one page of a single {@code type} column under {@code policy} and returns how many reservations
     * were page-scale. One counting breaker serves both the block factory and {@link BigArrays} so that
     * fixed-width backing arrays and {@code BytesRefArray} byte storage land in the same tally. The floor is one
     * {@link PageCacheRecycler#PAGE_SIZE_IN_BYTES BigArrays page}: a builder holding a whole batch always reaches
     * it (the narrowest declarable type, boolean, charges a byte per position, and the string types' offset
     * arrays are charged in page units), while a builder holding one record never comes close. Do not raise this
     * to the batch size in bytes — the string types' page-scale reservations land below that, and the sweep would
     * silently compare zero against zero for keyword, text and ip.
     */
    private int pageScaleReservations(DataType type, String ndjson, ErrorPolicy policy) throws IOException {
        CountingBreaker breaker = new CountingBreaker();
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breaker.service());
        BlockFactory trackingFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        breaker.reset();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", type)),
                null,
                LENIENT_BATCH_SIZE,
                trackingFactory,
                policy,
                "test://lenient-scratch-" + type.typeName(),
                new NdJsonReaderCounters()
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull("no page for declared [" + type + "]", page);
            assertEquals(5, page.getPositionCount());
            Block block = page.getBlock(0);
            assertFalse("declared [" + type + "] produced a null cell", block.isNull(0));
        }
        assertEquals("every reservation for [" + type + "] released once decoder and page are closed", 0L, breaker.used());
        return breaker.reservationsOfAtLeast(PageCacheRecycler.PAGE_SIZE_IN_BYTES);
    }

    /**
     * {@code error_mode: skip_row} ({@link ErrorPolicy#LENIENT}) takes the same scratch path, including when a
     * poisoned record is dropped whole and its scratch builders are released without reaching the page.
     */
    public void testLenientScratchBuildersAreRecordSizedUnderSkipRow() throws IOException {
        String ndjson = """
            {"v":[1,"bad"],"w":10}
            {"v":5,"w":20}
            {"v":[6,7],"w":30}
            """;
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        List<String> warnings = new ArrayList<>();
        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                new ByteArrayInputStream(ndjson.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of(attribute("v", DataType.LONG), attribute("w", DataType.LONG)),
                null,
                LENIENT_BATCH_SIZE,
                trackingFactory,
                ErrorPolicy.LENIENT,
                "test://lenient-scratch-skip-row",
                new NdJsonReaderCounters(),
                warnings::add
            );
            Page page = decoder.decodePage()
        ) {
            assertNotNull(page);
            assertEquals("the poisoned record is dropped whole", 2, page.getPositionCount());
            LongBlock v = page.getBlock(0);
            LongBlock w = page.getBlock(1);
            assertEquals(5L, v.getLong(v.getFirstValueIndex(0)));
            assertEquals(20L, w.getLong(w.getFirstValueIndex(0)));
            assertEquals(2, v.getValueCount(1));
            int i1 = v.getFirstValueIndex(1);
            assertEquals(6L, v.getLong(i1));
            assertEquals(7L, v.getLong(i1 + 1));
            assertEquals(30L, w.getLong(w.getFirstValueIndex(1)));
        }
        assertFalse("expected skip_row warnings for the poisoned record", warnings.isEmpty());
        assertScratchIsRecordSized(breaker, 2);
    }

    public void testDeclaredDoubleRefusesJavaOnlySpellings() {
        for (String text : List.of("10D", "14f", "0x1p3", "١٢٣")) {
            expectThrows(ParsingException.class, () -> decodeOneColumn("{\"v\":\"" + text + "\"}\n", DataType.DOUBLE, ErrorPolicy.STRICT));
        }
    }

    public void testDeclaredDoubleReadsOrdinarySpellingsFromStrings() throws IOException {
        try (Page page = decodeOneColumn("{\"v\":\"1e5\"}\n{\"v\":\"+5\"}\n{\"v\":\"NaN\"}\n", DataType.DOUBLE, ErrorPolicy.STRICT)) {
            DoubleBlock block = page.getBlock(0);
            assertEquals(100000.0, block.getDouble(0), 0.0);
            assertEquals(5.0, block.getDouble(1), 0.0);
            assertTrue(Double.isNaN(block.getDouble(2)));
        }
    }

    /**
     * {@code tokenStartOffset} must subtract {@code initialSliceStart} so a non-zero sourceOffset
     * (pooled chunk prefix) does not inflate stripe attribution. Without the subtract these offsets
     * would be {@code statsBase + pad}.
     */
    public void testTokenStartOffsetIgnoresPooledBufferPrefix() throws IOException {
        String ndjson = "{\"id\":1}\n{\"id\":22}\n";
        byte[] payload = ndjson.getBytes(StandardCharsets.UTF_8);
        int pad = 5;
        byte[] padded = new byte[pad + payload.length];
        Arrays.fill(padded, 0, pad, (byte) 'X');
        System.arraycopy(payload, 0, padded, pad, payload.length);
        long statsBase = 1000L;

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                padded,
                pad,
                payload.length,
                null,
                List.of(attribute("id", DataType.INTEGER)),
                null,
                10,
                blockFactory,
                ErrorPolicy.STRICT,
                "test://padded-offset",
                new NdJsonReaderCounters()
            )
        ) {
            decoder.enableRecordOffsetTracking(statsBase);
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(2, page.getPositionCount());
                assertEquals(2, decoder.lastPageRecordCount());
                long[] offsets = decoder.lastPageRecordOffsets();
                assertEquals("first record starts at statsBase, not statsBase+pad", statsBase, offsets[0]);
                assertEquals("second record is 9 bytes after the first (\"{\\\"id\\\":1}\\n\")", statsBase + 9, offsets[1]);
            }
        }
    }

    /**
     * After lenient recovery {@code parserSliceStart} moves to an absolute index in the padded
     * buffer. The recovered record's stripe offset must still be file-relative.
     */
    public void testTokenStartOffsetAfterRecoveryIgnoresPooledBufferPrefix() throws IOException {
        String ndjson = "{\"id\":1}\nNOT-JSON\n{\"id\":3}\n";
        byte[] payload = ndjson.getBytes(StandardCharsets.UTF_8);
        int pad = 5;
        byte[] padded = new byte[pad + payload.length];
        Arrays.fill(padded, 0, pad, (byte) 'X');
        System.arraycopy(payload, 0, padded, pad, payload.length);
        long statsBase = 1000L;
        int secondRecordStart = "{\"id\":1}\nNOT-JSON\n".getBytes(StandardCharsets.UTF_8).length;

        try (
            NdJsonPageDecoder decoder = new NdJsonPageDecoder(
                padded,
                pad,
                payload.length,
                null,
                List.of(attribute("id", DataType.INTEGER)),
                null,
                10,
                blockFactory,
                ErrorPolicy.LENIENT,
                "test://padded-recovery",
                new NdJsonReaderCounters()
            )
        ) {
            decoder.enableRecordOffsetTracking(statsBase);
            try (Page page = decoder.decodePage()) {
                assertNotNull(page);
                assertEquals(2, page.getPositionCount());
                assertEquals(2, decoder.lastPageRecordCount());
                long[] offsets = decoder.lastPageRecordOffsets();
                assertEquals(statsBase, offsets[0]);
                assertEquals(statsBase + secondRecordStart, offsets[1]);
            }
        }
    }

}
