/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Golden behavior of the CSV/TSV read path, pinning the exact, observable output of the
 * Jackson-backed parser so that the direct-to-block parser (issue #774) is held to it. Every
 * assertion here is a contract both parsers must reproduce byte-for-byte.
 *
 * <p>The read goes through {@link #read}, which is the single A/B seam: it reads with both the
 * direct-block arm ({@code CsvFormatReader.withDirectBlockEnabled(true)}) and the Jackson arm and
 * asserts the two agree, so every test in this suite is a parity check with no per-test changes.
 *
 * <p>Values are rendered per element type: numeric/boolean as boxed primitives, datetime/date_nanos
 * as their stored {@code long}, and any {@code BYTES_REF} column (keyword/text/ip/version) as the
 * raw {@link BytesRef} so keyword text and the encoded ip/version forms are both unambiguous.
 */
public class CsvDirectBlockParityTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /** Lenient reads emit response-header warnings; drop them so the parent {@code ensureNoWarnings} passes. */
    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // max_field_size cap (parity with Jackson's StreamReadConstraints.maxStringLength)
    // ---------------------------------------------------------------------------------------------

    /** A plain unquoted field over the cap fails fast with byte-for-byte Jackson's maxStringLength message. */
    public void testMaxFieldSizePlainFailFast() throws IOException {
        assertFailFastParity(
            false,
            Map.of("max_field_size", 10),
            null,
            "k:keyword\nhelloworld12\n",
            "Row [1] of [csv-direct-block-parity-tests]: field of [12] characters exceeds [10]; row: <unparsed>; "
                + "set [error_mode] to [skip_row] to skip the row instead"
        );
    }

    /** The cap counts the decoded value of a quoted field, not its raw (quote-delimited) span. */
    public void testMaxFieldSizeQuotedFailFast() throws IOException {
        assertFailFastParity(
            false,
            Map.of("max_field_size", 5),
            null,
            "k:keyword\n\"helloworld\"\n",
            "Row [1] of [csv-direct-block-parity-tests]: field of [10] characters exceeds [5]; row: <unparsed>; "
                + "set [error_mode] to [skip_row] to skip the row instead"
        );
    }

    /** A non-projected field still trips the cap: Jackson tokenizes every column regardless of projection. */
    public void testMaxFieldSizeNonProjectedFailFast() throws IOException {
        assertFailFastParity(
            false,
            Map.of("max_field_size", 5),
            List.of("a"),
            "a:keyword,b:keyword\nshort,helloworld\n",
            "Row [1] of [csv-direct-block-parity-tests]: field of [10] characters exceeds [5]; row: <unparsed>; "
                + "set [error_mode] to [skip_row] to skip the row instead"
        );
    }

    /** Under skip_row an over-cap row is dropped and surrounding rows survive, matching Jackson. */
    public void testMaxFieldSizeSkipRow() throws IOException {
        List<List<Object>> rows = read(false, Map.of("max_field_size", 10), skipRow(), null, "k:keyword\nok\nhelloworld12\nfine\n");
        assertEquals(List.of(row(br("ok")), row(br("fine"))), rows);
    }

    /**
     * Both arms report the identical message for junk after a closing quote.
     */
    public void testContentAfterCloseQuoteErrorParity() throws IOException {
        assertFailFastParity(
            false,
            Map.of(),
            null,
            "k:keyword\n\"x\"y\n",
            "Row [1] of [csv-direct-block-parity-tests]: unexpected content after a closing quote; row: <unparsed>; "
                + "set [error_mode] to [skip_row] to skip the row instead"
        );
    }

    /** The cap is measured on the trimmed value, so surrounding whitespace does not push a field over. */
    public void testMaxFieldSizeTrimmedWithinCap() throws IOException {
        List<List<Object>> rows = read(false, Map.of("max_field_size", 5, "trim_spaces", true), "k:keyword\n  abc  \n");
        assertEquals(List.of(row(br("abc"))), rows);
    }

    /**
     * Under no-trim the cap governs the RAW token, so a padded typed value whose raw length (9) exceeds the
     * cap (5) is dropped even though its trimmed value (3) would fit — and identically whether the padded
     * column is projected or not, so projection cannot change whether the row survives.
     */
    public void testMaxFieldSizePaddedTypedNoTrimDroppedRegardlessOfProjection() throws IOException {
        Map<String, Object> config = Map.of("max_field_size", 5);
        String content = "a:integer,b:integer\n   123   ,7\n";
        assertEquals(List.of(), read(false, config, skipRow(), null, content));
        assertEquals(List.of(), read(false, config, skipRow(), List.of("b"), content));
    }

    /** A doubled quote decodes to a single character, so {@code "a""b"} (decoded {@code a"b}) is within a cap of 5. */
    public void testMaxFieldSizeQuotedDoubledWithinCap() throws IOException {
        List<List<Object>> rows = read(false, Map.of("max_field_size", 5), "k:keyword\n\"a\"\"b\"\n");
        assertEquals(List.of(row(br("a\"b"))), rows);
    }

    /**
     * Runs both the direct-block and Jackson arms under FAIL_FAST and asserts each throws a
     * {@link ExternalClientException} whose message equals {@code expectedMessage}. Pinning the literal also
     * guards the Jackson baseline: a Jackson upgrade that reworded the constraint message trips this test.
     *
     * <p>Pinned under {@link Locale#ROOT}: Jackson formats the length numbers in this particular message
     * with the default {@code FORMAT} locale (so e.g. a Bengali locale yields Bengali numerals), whereas
     * the direct path emits locale-independent ASCII digits on purpose, the ES-idiomatic choice. Under a
     * non-ROOT locale the two would differ only in digit script; forcing ROOT pins the contract in the
     * production-relevant ASCII case without asserting that Jackson locale quirk.
     */

    private void assertFailFastParity(boolean tsv, Map<String, Object> config, List<String> projection, String content, String expected)
        throws IOException {
        Locale previous = Locale.getDefault();
        Locale.setDefault(Locale.ROOT);
        try {
            CsvFormatReader base = config.isEmpty() ? baseReader(tsv) : (CsvFormatReader) baseReader(tsv).withConfig(config);
            String jackson = captureFailFastMessage(base.withDirectBlockEnabled(false), projection, content);
            String direct = captureFailFastMessage(base.withDirectBlockEnabled(true), projection, content);
            assertEquals("Jackson baseline message changed", expected, jackson);
            assertEquals("direct-block message diverged from the Jackson baseline", jackson, direct);
        } finally {
            Locale.setDefault(previous);
        }
    }

    private String captureFailFastMessage(CsvFormatReader reader, List<String> projection, String content) throws IOException {
        try {
            drain(reader, projection, 1024, ErrorPolicy.STRICT, content);
            throw new AssertionError("expected an ExternalClientException but the read completed");
        } catch (ExternalClientException e) {
            return e.getMessage();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Integer / long
    // ---------------------------------------------------------------------------------------------

    public void testLongAndIntegerBasic() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long,b:integer\n1,2\n-3,-4\n0,0\n");
        assertEquals(List.of(row(1L, 2), row(-3L, -4), row(0L, 0)), rows);
    }

    public void testLongLeadingPlusAndZeros() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long,b:integer\n+5,+6\n007,008\n");
        assertEquals(List.of(row(5L, 6), row(7L, 8)), rows);
    }

    public void testLongMaxMin() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long\n" + Long.MAX_VALUE + "\n" + Long.MIN_VALUE + "\n");
        assertEquals(List.of(row(Long.MAX_VALUE), row(Long.MIN_VALUE)), rows);
    }

    /**
     * unsigned_long is stored in a LongBlock as the sign-flip encoding, and it is decoded by two entirely
     * separate paths — the direct-to-block byte parser and the Jackson bulk reader. The read() harness runs both
     * and asserts they agree, so these cases pin that the two paths produce bit-identical blocks across the full
     * domain, including the (2^63, 2^64) range where a naive signed accumulate would diverge.
     */
    public void testUnsignedLongDirectVsJacksonParity() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:unsigned_long\n0\n9223372036854775808\n18446744073709551615\n");
        assertEquals(List.of(row(ul("0")), row(ul("9223372036854775808")), row(ul("18446744073709551615"))), rows);
    }

    /**
     * Exact whole-number tokens (trailing-zero decimal, scientific) agree on both arms; a non-whole
     * fraction is refused and nulls the cell under {@code null_field}, deliberately unlike
     * {@code ::unsigned_long} which truncates toward zero.
     */
    public void testUnsignedLongExactWholeTokensParity() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:unsigned_long\n42.0\n1e3\n");
        assertEquals(List.of(row(ul("42")), row(ul("1000"))), rows);
        assertEquals(List.of(row((Object) null), row(ul("5"))), read(false, nullField(), "a:unsigned_long\n42.9\n5\n"));
    }

    public void testUnsignedLongOutOfRangeNullFieldParity() throws IOException {
        List<List<Object>> rows = read(false, nullField(), "a:unsigned_long\n-1\n18446744073709551616\n1e999999999\n7\n");
        assertEquals(List.of(row((Object) null), row((Object) null), row((Object) null), row(ul("7"))), rows);
    }

    private static long ul(String magnitude) {
        return NumericUtils.asLongUnsigned(new BigInteger(magnitude));
    }

    public void testNumericWhitespaceTrimmed() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long,b:integer\n  7 , 8 \n");
        assertEquals(List.of(row(7L, 8)), rows);
    }

    public void testLongOverflowNullFieldYieldsNull() throws IOException {
        List<List<Object>> rows = read(false, nullField(), "a:long\n99999999999999999999999\n");
        assertEquals(List.of(row((Object) null)), rows);
    }

    public void testIntegerOverflowNullFieldYieldsNull() throws IOException {
        List<List<Object>> rows = read(false, nullField(), "a:integer\n3000000000\n");
        assertEquals(List.of(row((Object) null)), rows);
    }

    public void testDecimalInLongColumnRefusesNonWholeUnderNullField() throws IOException {
        // A non-whole decimal in a long column is a value error (exact read); under null_field the cell
        // nulls. Exact wholes still succeed. Deliberately unlike ::long, which rounds.
        assertEquals(List.of(row((Object) null)), read(false, nullField(), "a:long\n1.6\n"));
        assertEquals(List.of(row(2L)), read(false, nullField(), "a:long\n2.0\n"));
    }

    /**
     * A whitespace-bearing {@code null_value} nulls a typed value that equals the RAW marker, identically on
     * both arms — the direct arm previously trimmed the value before the marker check and missed it.
     */
    public void testPaddedNullMarkerOnTypedColumnParity() throws IOException {
        // Padded marker " 0 ", value " 0 " (== raw marker) → null on both arms.
        assertEquals(List.of(row((Object) null)), read(false, Map.of("null_value", " 0 "), "a:integer\n 0 \n"));
        // Unpadded marker "0", padded value " 0 " → null via the trimmed re-check (both arms already agree).
        assertEquals(List.of(row((Object) null)), read(false, Map.of("null_value", "0"), "a:integer\n 0 \n"));
        // A padded value that is NOT the marker still parses.
        assertEquals(List.of(row(5)), read(false, Map.of("null_value", " 0 "), "a:integer\n 5 \n"));
        // Escaped path: field "\ 5 " (escaped space + "5 ") decodes to " 5 " == the padded marker, and nulls
        // on both arms — emitUnquotedEscapedField now defers the typed trim to tryConvertValue like its house
        // peer, so the raw marker isn't stripped before the check.
        assertEquals(List.of(row((Object) null)), read(false, Map.of("null_value", " 5 "), "a:integer\n\\ 5 \n"));
    }

    /** Bracket mode drops trailing whitespace after a closing quote under no-trim, matching the quoted grammar. */
    public void testBracketTrailingWhitespaceAfterCloseQuoteDropped() throws IOException {
        // Unprojected read → the full-split bracket walker.
        assertEquals(
            List.of(row(br("x"), br("y"))),
            read(false, Map.of("multi_value_syntax", "brackets"), "a:keyword,b:keyword\nx,\"y\"  \n")
        );
        // Projected read → the fused bracket walker.
        assertEquals(
            List.of(row(br("y"))),
            read(false, Map.of("multi_value_syntax", "brackets"), null, List.of("b"), "a:keyword,b:keyword\nx,\"y\"  \n")
        );
        // Trailing whitespace then a delimiter (not EOL) — the other disjunct of the skip.
        assertEquals(
            List.of(row(br("x"), br("y"), br("z"))),
            read(false, Map.of("multi_value_syntax", "brackets"), "a:keyword,b:keyword,c:keyword\nx,\"y\" ,z\n")
        );
    }

    // ---------------------------------------------------------------------------------------------
    // Double
    // ---------------------------------------------------------------------------------------------

    public void testDoubleForms() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "d:double\n1.5\n-2.25\n3\n1e3\n-4.5E-2\n");
        assertEquals(List.of(row(1.5), row(-2.25), row(3.0), row(1000.0), row(-0.045)), rows);
    }

    /**
     * Probes the boundary of the direct path's char-range double parser (jackson-core's fast parser)
     * against the Jackson baseline. The cross-check inside {@code read}
     * asserts the two paths agree; golden values pin the accepted forms: leading sign and bare-dot literals.
     */
    public void testDoubleParserBoundaryForms() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "d:double\n+1.5\n.5\n5.\n");
        assertEquals(List.of(row(1.5), row(0.5), row(5.0)), rows);
    }

    /** Java's type suffixes, hexadecimal floats and non-ASCII digits are not numbers in a data file, on either path. */
    public void testDoubleRefusesJavaOnlySpellings() throws IOException {
        CsvFormatReader base = baseReader(false);
        for (String text : List.of("1.5d", "2.5f", "3D", "4F", "0x1.8p1", "١٢٣")) {
            for (boolean directBlock : List.of(false, true)) {
                String message = captureFailFastMessage(base.withDirectBlockEnabled(directBlock), null, "d:double\n" + text + "\n");
                assertTrue("direct_block=" + directBlock + " [" + text + "]: " + message, message.contains("as [double]"));
            }
        }
    }

    /** NaN / Infinity forms accepted by {@link Double#parseDouble} must parse identically on both paths. */
    public void testDoubleSpecialValues() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "d:double\nNaN\nInfinity\n-Infinity\n+Infinity\n");
        assertEquals(
            List.of(row(Double.NaN), row(Double.POSITIVE_INFINITY), row(Double.NEGATIVE_INFINITY), row(Double.POSITIVE_INFINITY)),
            rows
        );
    }

    /** Whitespace around a numeric cell is trimmed before parsing on both paths. */
    public void testDoubleSurroundingWhitespaceTrimmed() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "d:double\n  1.5  \n\t-2.25\t\n");
        assertEquals(List.of(row(1.5), row(-2.25)), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Boolean
    // ---------------------------------------------------------------------------------------------

    public void testBoolean() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "b:boolean\ntrue\nfalse\nTRUE\nFalse\n");
        assertEquals(List.of(row(true), row(false), row(true), row(false)), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Keyword / text
    // ---------------------------------------------------------------------------------------------

    public void testKeywordBasicAndUnicode() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\nhello\nna\u00efve caf\u00e9\n\u4f60\u597d\n");
        assertEquals(List.of(row(br("hello")), row(br("na\u00efve caf\u00e9")), row(br("\u4f60\u597d"))), rows);
    }

    public void testKeywordWhitespaceTrimmed() throws IOException {
        // Trimming a string column is opt-in now (default is no-trim, RFC 4180); with trim_spaces both the
        // direct-block and Jackson paths trim to "spaced".
        List<List<Object>> rows = read(false, Map.of("trim_spaces", true), "k:keyword\n  spaced  \n");
        assertEquals(List.of(row(br("spaced"))), rows);
    }

    public void testKeywordWhitespacePreservedByDefault() throws IOException {
        // Default is no-trim: a string column keeps its surrounding whitespace, identically on both paths.
        // Uses a second column so the value under test is not at column 0; column-0 leading-whitespace
        // preservation is pinned separately by testColumnZeroLeadingWhitespaceCsv / ...TsvPlain, which
        // agree on both the direct and house arms under no-trim (QUOTED / PLAIN). Escaped no-trim also
        // preserves col-0 leading whitespace (house grammar); not exercised here.
        List<List<Object>> rows = read(false, Map.of(), "a:keyword,b:keyword\nx,  spaced  \n");
        assertEquals(List.of(row(br("x"), br("  spaced  "))), rows);
    }

    public void testQuotedFieldWithDelimiterAndDoubledQuote() throws IOException {
        String csv = "a:keyword,b:keyword\n\"has,comma\",\"he said \"\"hi\"\"\"\n";
        List<List<Object>> rows = read(false, Map.of(), csv);
        assertEquals(List.of(row(br("has,comma"), br("he said \"hi\""))), rows);
    }

    public void testQuotedEmbeddedNewline() throws IOException {
        String csv = "a:keyword,b:keyword\n\"line1\nline2\",tail\n";
        List<List<Object>> rows = read(false, Map.of("multiline_fields", true), csv);
        assertEquals(List.of(row(br("line1\nline2"), br("tail"))), rows);
    }

    public void testEmptyQuotedFieldIsEmptyString() throws IOException {
        // A present-but-empty quoted field "" on a DECLARED string column reads as the empty string, exactly
        // like an empty unquoted cell; pin that so the direct-block parser must match.
        List<List<Object>> rows = readDeclared(false, Map.of(), "a:keyword,b:keyword\n\"\",x\n");
        assertEquals(List.of(row(br(""), br("x"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Empty / null handling
    // ---------------------------------------------------------------------------------------------

    public void testEmptyCellIsEmptyStringOnDeclaredStringColumnNullOnNumeric() throws IOException {
        // A present-but-empty cell reads as the empty string on a string (KEYWORD) column and as
        // null on a numeric column, which has no empty representation.
        List<List<Object>> rows = readDeclared(false, Map.of(), "a:keyword,b:long\n,5\nx,\n");
        assertEquals(List.of(row(br(""), 5L), row(br("x"), null)), rows);
    }

    /**
     * An inferred read: blank cell on a string column reads {@code ""}, blank on a numeric column reads
     * {@code null}. Both arms (direct walker and replay) must agree — identical to the declared-arm result
     * in {@link #testEmptyCellIsEmptyStringOnDeclaredStringColumnNullOnNumeric}.
     */
    public void testBlankCellIsEmptyStringOnInferredStringColumnNullOnNumeric() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:keyword,b:long\n,5\nx,\n");
        assertEquals(List.of(row(br(""), 5L), row(br("x"), null)), rows);
    }

    /** {@code null_value: ""} names the blank, which nulls it on both declared and inferred string columns. */
    public void testEmptyNullValueNullsStringColumn() throws IOException {
        List<List<Object>> rows = readDeclared(false, Map.of("null_value", ""), "a:keyword,b:long\n,5\nx,\n");
        assertEquals(List.of(row(null, 5L), row(br("x"), null)), rows);
        List<List<Object>> rowsInferred = read(false, Map.of("null_value", ""), "a:keyword,b:long\n,5\nx,\n");
        assertEquals(List.of(row(null, 5L), row(br("x"), null)), rowsInferred);
    }

    /**
     * The blank must read the same on both sides of the prefetch boundary. An inferred schema samples
     * {@code schema_sample_size} rows to infer, and every one of those sampled rows is replayed through
     * the shared conversion before the direct walkers see anything past it. So with
     * {@code schema_sample_size: 2} the boundary sits after row 2: the blank in row 2 is decided by the
     * replay and the one in row 5 by the direct loop. Six rows rather than two is what puts a row past
     * the boundary at all.
     * Both blanks in {@code phrase} read {@code ""} (string column); the trailing blank in {@code tail} also
     * reads {@code ""} because tail infers as keyword too.
     */
    public void testInferredBlankIsEmptyStringAcrossThePrefetchBoundary() throws IOException {
        String csv = "id,phrase,tail\n1,apple,x\n2,,y\n3,pear,z\n4,plum,w\n5,,v\n6,banana,\n";
        List<List<Object>> rows = read(false, Map.of("schema_sample_size", 2), csv);
        assertEquals(
            List.of(
                row(1, br("apple"), br("x")),
                row(2, br(""), br("y")), // replayed from the prefetch -- blank phrase -> ""
                row(3, br("pear"), br("z")),
                row(4, br("plum"), br("w")),
                row(5, br(""), br("v")), // decoded by the direct loop -- blank phrase -> ""
                row(6, br("banana"), br("")) // trailing blank tail (keyword) -> ""
            ),
            rows
        );
    }

    public void testCustomNullValue() throws IOException {
        List<List<Object>> rows = read(false, Map.of("null_value", "NULL"), "a:keyword,b:long\nNULL,NULL\nx,5\n");
        assertEquals(List.of(row(null, null), row(br("x"), 5L)), rows);
    }

    /** A declared KEYWORD column must be able to hold the literal string "null" (any case) — see #1098. */
    public void testLiteralNullTextOnKeywordIsPreserved() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:keyword,b:long\nnull,1\nNULL,2\n");
        assertEquals(List.of(row(br("null"), 1L), row(br("NULL"), 2L)), rows);
    }

    /** Non-string columns keep classifying the literal "null" token as a null marker. */
    public void testLiteralNullTextOnTypedColumnIsNull() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long,b:keyword\nnull,null\n1,x\n");
        assertEquals(List.of(row(null, br("null")), row(1L, br("x"))), rows);
    }

    /**
     * B1 inference parity: an untyped header forces inference, which under no-trim samples rows through the
     * house record tokenizer. The configured {@code null_value} marker must map to null before the inferrer
     * sees it (it only knows empty / {@code "null"}), so {@code score} infers INTEGER and the marker row reads
     * back as null on both the direct-block and house arms.
     */
    public void testCustomNullValueInferredNumericUnderNoTrim() throws IOException {
        List<List<Object>> rows = read(false, Map.of("null_value", "NA"), "id,score\n1,NA\n2,7\n");
        assertEquals(List.of(row(1, null), row(2, 7)), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Datetime / date_nanos
    // ---------------------------------------------------------------------------------------------

    public void testDatetimeEpochAndIso() throws IOException {
        long epoch = 1609459200000L; // 2021-01-01T00:00:00Z
        List<List<Object>> rows = read(false, Map.of(), "ts:datetime\n" + epoch + "\n2021-01-01T00:00:00Z\n");
        assertEquals(List.of(row(epoch), row(epoch)), rows);
    }

    public void testDateNanosIso() throws IOException {
        String iso = "2024-01-15T12:34:56.123456789Z";
        List<List<Object>> rows = read(false, Map.of(), "ts:date_nanos\n" + iso + "\n");
        assertEquals(List.of(row(EsqlDataTypeConverter.dateNanosToLong(iso))), rows);
    }

    /**
     * Differential check of the direct arm's allocation-free date parse ({@link CsvFormatReader#tryParseIsoDate}) against
     * the String path, which the Jackson arm runs for every cell: random ISO-8601, space-separated, out-of-range and
     * malformed cells must read the same as {@code datetime} and as {@code date_nanos}.
     */
    public void testDatesMatchStringPathRandomized() throws IOException {
        boolean tsv = randomBoolean();
        char delimiter = tsv ? '\t' : ',';
        StringBuilder content = new StringBuilder("id:long").append(delimiter)
            .append("ts:datetime")
            .append(delimiter)
            .append("ns:date_nanos")
            .append(delimiter)
            .append("q:keyword\n");
        List<String> cells = new ArrayList<>();
        int millisTaken = 0;
        int nanosTaken = 0;
        for (int i = 0; i < 2000; i++) {
            String cell = randomDateCell(tsv);
            cells.add(cell);
            byte[] utf8 = cell.getBytes(StandardCharsets.UTF_8);
            for (boolean nanos : List.of(true, false)) {
                if (CsvFormatReader.tryParseIsoDate(utf8, utf8.length, nanos) != DateFormatter.DECLINED) {
                    // The reader's pre-check must not turn away a cell the parse takes.
                    assertTrue("cell [" + cell + "]", CsvFormatReader.isIsoDateShaped(cell.toCharArray(), 0, cell.length(), nanos));
                    nanosTaken += nanos ? 1 : 0;
                    millisTaken += nanos ? 0 : 1;
                }
            }
            String padded = randomBoolean() ? cell : " " + cell + "  ";
            content.append(i).append(delimiter).append(padded).append(delimiter).append(padded).append(delimiter);
            // A quoted field sends the row, date cells included, through the quoted walker.
            content.append(randomBoolean() ? "a" : "\"a\"").append('\n');
        }
        // Fails if the generator stops producing cells the direct parse takes.
        assertTrue("datetime cells taken: " + millisTaken, millisTaken > 50);
        assertTrue("date_nanos cells taken: " + nanosTaken, nanosTaken > 50);

        // No error budget: most cells are unreadable by design.
        ErrorPolicy policy = new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, Long.MAX_VALUE, 0.0, false);
        List<List<Object>> direct = drain(baseReader(tsv).withDirectBlockEnabled(true), null, 1024, policy, content.toString());
        List<List<Object>> jackson = drain(baseReader(tsv).withDirectBlockEnabled(false), null, 1024, policy, content.toString());
        assertEquals(cells.size(), jackson.size());
        assertEquals(cells.size(), direct.size());
        for (int i = 0; i < cells.size(); i++) {
            assertEquals("cell [" + cells.get(i) + "]", jackson.get(i), direct.get(i));
        }
    }

    /** An ISO-8601-like cell, at times invalid; free of the delimiter (a decimal comma only on TSV), quotes and escapes. */
    private static String randomDateCell(boolean decimalComma) {
        StringBuilder b = new StringBuilder();
        b.append(String.format(Locale.ROOT, "%04d-%02d", randomBoolean() ? between(1960, 2300) : between(0, 9999), between(0, 13)));
        b.append(String.format(Locale.ROOT, "-%02d", randomInt(9) == 0 ? between(0, 32) : between(1, 28)));
        if (randomInt(4) > 0) {
            b.append(randomFrom('T', 'T', ' ', 't')).append(String.format(Locale.ROOT, "%02d", randomInt(9) == 0 ? 24 : between(0, 23)));
            // At times without seconds, or without minutes too.
            for (int parts = randomInt(9) == 0 ? between(0, 1) : 2; parts > 0; parts--) {
                b.append(String.format(Locale.ROOT, ":%02d", randomInt(19) == 0 ? 60 : between(0, 59)));
            }
            if (randomBoolean()) {
                b.append(decimalComma && randomInt(9) == 0 ? ',' : '.');
                for (int digits = randomBoolean() ? 3 : between(0, 10); digits > 0; digits--) {
                    b.append(between(0, 9));
                }
            }
            b.append(randomFrom("", "", "", "Z", "z", "+01:00", "-05:30", "+18:00", "+18:30", "+0100", "+01", "UTC", "Europe/Paris"));
        }
        if (randomInt(9) == 0) {
            int pos = between(0, b.length() - 1);
            switch (between(0, 2)) {
                case 0 -> b.insert(pos, randomFrom('x', '-', ':', '9', ' '));
                case 1 -> b.deleteCharAt(pos);
                case 2 -> b.setCharAt(pos, (char) (b.charAt(pos) + 0x100)); // non-ASCII
                default -> throw new AssertionError();
            }
        }
        return b.toString();
    }

    /** A format, file-level or declared, outranks the direct ISO parse, also for a cell that parse would take. */
    public void testDateFormatOutranksDirectIsoParse() throws IOException {
        long millis = Instant.parse("2024-02-01T00:00:00Z").toEpochMilli();
        for (String type : List.of("datetime", "date_nanos")) {
            List<List<Object>> expected = List.of(row(type.equals("datetime") ? millis : millis * 1_000_000L));
            String content = "ts:" + type + "\n2024-01-02\n";
            assertEquals(expected, read(false, Map.of("datetime_format", "yyyy-dd-MM"), content));
            CsvFormatReader declared = baseReader(false).withDeclaredDateFormats(Map.of("ts", "yyyy-dd-MM"));
            assertEquals(expected, drain(declared.withDirectBlockEnabled(true), null, 1024, null, content));
        }
    }

    /** A cell the direct ISO parse declines fails with the String path's message: here a date_nanos before the epoch. */
    public void testDateNanosOutOfRangeFailFast() throws IOException {
        String content = "ts:date_nanos\n1969-12-31T23:59:59Z\n";
        String prefix = "Row [1] of [csv-direct-block-parity-tests]: cannot read [1969-12-31T23:59:59Z] as [date_nanos]; row: ";
        // Each path's own excerpt, as in testDatetimeFormatUnparseableValueFailFast.
        Map<Boolean, String> excerpt = Map.of(false, "col0=[1969-12-31T23:59:59Z]", true, "1969-12-31T23:59:59Z");
        for (boolean directBlock : List.of(false, true)) {
            String message = captureFailFastMessage(baseReader(false).withDirectBlockEnabled(directBlock), null, content);
            assertTrue("direct_block=" + directBlock + " message: " + message, message.startsWith(prefix + excerpt.get(directBlock)));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // File-level datetime_format. The option compiles to an ES DateFormatter, so a pattern means on
    // CSV/TSV exactly what it means on NDJSON, on a per-column declared `format` and in a date
    // mapping: zone-aware, missing fields defaulted, named formats and `a||b` composites accepted.
    //
    // For DATETIME the zone-offset and date-only cases are twin-pinned against NDJSON over the identical
    // pattern and bytes (NdJsonPageIteratorTests), so the two formats agree exactly there. DATE_NANOS has
    // no NDJSON counterpart -- that reader has no date_nanos support -- so its expectations below are
    // anchored on EsqlDataTypeConverter.dateNanosToLong, the conversion the reader itself calls.
    //
    // The pattern outranks the numeric-epoch shortcut whenever it matches the cell, so all-digit patterns
    // work; a numeric cell the pattern does NOT match falls back to epoch millis
    // (testDatetimeFormatNumericFallbackWhenPatternDoesNotMatch), which is CSV's stand-in for NDJSON's
    // JSON-number token bypassing that reader's string formatter.
    // ---------------------------------------------------------------------------------------------

    /** A zone-bearing pattern honors the parsed offset rather than re-anchoring the wall clock to UTC. */
    public void testDatetimeFormatHonorsZoneOffset() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ssXXX"),
            "ts:datetime\n2024-01-01 10:00:00+05:00\n2024-01-01 10:00:00Z\n"
        );
        assertEquals(
            List.of(row(Instant.parse("2024-01-01T05:00:00Z").toEpochMilli()), row(Instant.parse("2024-01-01T10:00:00Z").toEpochMilli())),
            rows
        );
    }

    public void testDateNanosFormatHonorsZoneOffset() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ssXXX"),
            "ts:date_nanos\n2024-01-01 10:00:00+05:00\n"
        );
        assertEquals(List.of(row(EsqlDataTypeConverter.dateNanosToLong("2024-01-01T05:00:00Z"))), rows);
    }

    /** A date-only pattern parses; the missing time-of-day defaults to midnight UTC. */
    public void testDatetimeFormatDateOnly() throws IOException {
        List<List<Object>> rows = read(false, Map.of("datetime_format", "yyyy-MM-dd"), "ts:datetime\n2024-01-01\n");
        assertEquals(List.of(row(Instant.parse("2024-01-01T00:00:00Z").toEpochMilli())), rows);
    }

    public void testDateNanosFormatDateOnly() throws IOException {
        List<List<Object>> rows = read(false, Map.of("datetime_format", "yyyy-MM-dd"), "ts:date_nanos\n2024-01-01\n");
        assertEquals(List.of(row(EsqlDataTypeConverter.dateNanosToLong("2024-01-01T00:00:00Z"))), rows);
    }

    /** Sub-millisecond digits survive into the date_nanos block; the datetime block truncates to millis. */
    public void testDatetimeFormatSubMillisecondPrecision() throws IOException {
        String pattern = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS";
        String value = "2024-01-15 12:34:56.123456789";
        assertEquals(
            List.of(row(EsqlDataTypeConverter.dateNanosToLong("2024-01-15T12:34:56.123456789Z"))),
            read(false, Map.of("datetime_format", pattern), "ts:date_nanos\n" + value + "\n")
        );
        assertEquals(
            List.of(row(Instant.parse("2024-01-15T12:34:56.123Z").toEpochMilli())),
            read(false, Map.of("datetime_format", pattern), "ts:datetime\n" + value + "\n")
        );
    }

    /** BWC: a zone-less pattern keeps producing the UTC-anchored instant it produced before. */
    public void testDatetimeFormatZonelessPatternUnchanged() throws IOException {
        List<List<Object>> rows = read(false, Map.of("datetime_format", "dd/MM/yyyy HH:mm:ss"), "ts:datetime\n15/01/2021 14:30:00\n");
        assertEquals(List.of(row(Instant.parse("2021-01-15T14:30:00Z").toEpochMilli())), rows);
    }

    /** ES named formats and `a||b` composites are accepted, matching NDJSON. */
    public void testDatetimeFormatNamedFormat() throws IOException {
        List<List<Object>> rows = read(false, Map.of("datetime_format", "basic_date_time_no_millis"), "ts:datetime\n20240101T100000Z\n");
        assertEquals(List.of(row(Instant.parse("2024-01-01T10:00:00Z").toEpochMilli())), rows);
    }

    public void testDatetimeFormatCompositePattern() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss||yyyy-MM-dd"),
            "ts:datetime\n2024-01-01 10:00:00\n2024-01-02\n"
        );
        assertEquals(
            List.of(row(Instant.parse("2024-01-01T10:00:00Z").toEpochMilli()), row(Instant.parse("2024-01-02T00:00:00Z").toEpochMilli())),
            rows
        );
    }

    /**
     * An all-digit pattern now wins over the numeric-epoch shortcut, because the shortcut only claims a cell the
     * pattern cannot parse. Before this change every value such a pattern would match was swallowed by the shortcut
     * and reinterpreted as epoch millis: {@code yyyyMMdd} on {@code 20240101} read as 1970-01-01T05:37:20.101Z, and
     * the ES named formats that compile to all-digit patterns were rejected outright.
     */
    public void testDatetimeFormatAllDigitPatternsWin() throws IOException {
        for (String pattern : List.of("yyyyMMdd", "basic_date")) {
            assertEquals(
                "pattern " + pattern,
                List.of(row(Instant.parse("2024-01-01T00:00:00Z").toEpochMilli())),
                read(false, Map.of("datetime_format", pattern), "ts:datetime\n20240101\n")
            );
        }
        assertEquals(
            List.of(row(Instant.parse("2021-01-01T00:00:00Z").toEpochMilli())),
            read(false, Map.of("datetime_format", "epoch_second"), "ts:datetime\n1609459200\n")
        );
        assertEquals(
            List.of(row(Instant.parse("2024-01-01T00:00:00Z").toEpochMilli())),
            read(false, Map.of("datetime_format", "year"), "ts:datetime\n2024\n")
        );
        // date_nanos rides the same rail.
        assertEquals(
            List.of(row(EsqlDataTypeConverter.dateNanosToLong("2021-01-01T00:00:00Z"))),
            read(false, Map.of("datetime_format", "epoch_second"), "ts:date_nanos\n1609459200\n")
        );
    }

    /**
     * A numeric cell the pattern cannot parse still reads as epoch millis, so a file whose datetime columns use a
     * string pattern can still carry an epoch column. This is what keeps the precedence change from regressing a
     * currently-correct read.
     */
    public void testDatetimeFormatNumericFallbackWhenPatternDoesNotMatch() throws IOException {
        long epoch = 1609459200000L; // 2021-01-01T00:00:00Z; 13 digits, no match for yyyy-MM-dd HH:mm:ss
        assertEquals(List.of(row(epoch)), read(false, Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"), "ts:datetime\n" + epoch + "\n"));
        assertEquals(
            List.of(row(epoch * 1_000_000L)),
            read(false, Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"), "ts:date_nanos\n" + epoch + "\n")
        );
        // Negative epoch is numeric and unmatchable by the pattern; it stays epoch.
        assertEquals(List.of(row(-1000L)), read(false, Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"), "ts:datetime\n-1000\n"));
        // With no file-level pattern at all, the shortcut is untouched.
        assertEquals(List.of(row(epoch)), read(false, Map.of(), "ts:datetime\n" + epoch + "\n"));
    }

    /** The per-column declared `format` still outranks both the file-level pattern and the epoch shortcut. */
    public void testDeclaredColumnFormatOverridesNumericEpochShortcut() throws IOException {
        CsvFormatReader reader = baseReader(false).withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        StorageObject object = new InMemoryStorageObject("ts:datetime\n1609459200\n".getBytes(StandardCharsets.UTF_8));
        try (CloseableIterator<Page> pages = reader.read(object, null, 10)) {
            Page page = pages.next();
            try {
                assertEquals(Instant.parse("2021-01-01T00:00:00Z").toEpochMilli(), ((LongBlock) page.getBlock(0)).getLong(0));
            } finally {
                page.releaseBlocks();
            }
        }
    }

    /**
     * Schema inference uses the file-level {@code datetime_format}, so an untyped column in the file's date dialect is
     * inferred DATETIME rather than KEYWORD. Before this change inference only ever probed ISO-8601, so the option was
     * a no-op on any CSV whose header does not declare {@code ts:datetime}.
     */
    public void testDatetimeFormatDrivesSchemaInference() throws IOException {
        CsvFormatReader reader = (CsvFormatReader) baseReader(false).withConfig(Map.of("datetime_format", "dd/MM/yyyy HH:mm:ss"));
        StorageObject object = new InMemoryStorageObject("ts\n25/12/2023 10:30:00\n01/01/2024 00:00:00\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(DataType.DATETIME, reader.schema(object).get(0).dataType());
    }

    /** Without the option, inference still probes ISO-8601 only, and a custom-dialect column stays KEYWORD. */
    public void testSchemaInferenceWithoutDatetimeFormatUnchanged() throws IOException {
        StorageObject custom = new InMemoryStorageObject("ts\n25/12/2023 10:30:00\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(DataType.KEYWORD, baseReader(false).schema(custom).get(0).dataType());
        StorageObject iso = new InMemoryStorageObject("ts\n2023-12-25T10:30:00Z\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(DataType.DATETIME, baseReader(false).schema(iso).get(0).dataType());
    }

    /** The headerless (synthesized column names) inference path honors the pattern too, not just the header path. */
    public void testDatetimeFormatDrivesHeaderlessSchemaInference() throws IOException {
        CsvFormatReader reader = (CsvFormatReader) baseReader(false).withConfig(
            Map.of("datetime_format", "dd/MM/yyyy HH:mm:ss", "header_row", false)
        );
        StorageObject object = new InMemoryStorageObject("25/12/2023 10:30:00\n01/01/2024 00:00:00\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(DataType.DATETIME, reader.schema(object).get(0).dataType());
    }

    /** Numeric candidates are tried before DATETIME, so an all-digit column stays numeric even under an all-digit pattern. */
    public void testDatetimeFormatDoesNotMakeNumericColumnsDates() throws IOException {
        CsvFormatReader reader = (CsvFormatReader) baseReader(false).withConfig(Map.of("datetime_format", "yyyyMMdd"));
        StorageObject object = new InMemoryStorageObject("id\n20240101\n20240102\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(DataType.INTEGER, reader.schema(object).get(0).dataType());
    }

    /**
     * A per-column declared `format` reaches date_nanos columns, not just datetime. Before this change
     * tryParseDateNanos never received the column index, so a declared format on a date_nanos column was ignored and
     * the read failed outright under the default error policy.
     */
    public void testDeclaredColumnFormatAppliesToDateNanos() throws IOException {
        CsvFormatReader reader = baseReader(false).withDeclaredDateFormats(Map.of("ts", "dd/MM/yyyy"));
        StorageObject object = new InMemoryStorageObject("ts:date_nanos\n02/01/2024\n".getBytes(StandardCharsets.UTF_8));
        try (CloseableIterator<Page> pages = reader.read(object, null, 10)) {
            Page page = pages.next();
            try {
                assertEquals(EsqlDataTypeConverter.dateNanosToLong("2024-01-02T00:00:00Z"), ((LongBlock) page.getBlock(0)).getLong(0));
            } finally {
                page.releaseBlocks();
            }
        }
    }

    /**
     * ES compiles custom patterns with {@link java.time.format.ResolverStyle#STRICT}; the JDK's {@code ofPattern}
     * defaulted to SMART, which clamped a calendar-invalid day-of-month to the end of the month. {@code 2024-02-31}
     * therefore used to read as {@code 2024-02-29} and now fails the field, converging on NDJSON and the date mapper.
     */
    public void testDatetimeFormatStrictResolverRejectsInvalidCalendarDate() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"),
            nullField(),
            null,
            "ts:datetime\n2024-02-31 10:00:00\n"
        );
        assertEquals(List.of(row((Object) null)), rows);
    }

    /** Named formats and composites reach date_nanos too, not just datetime. */
    public void testDateNanosFormatNamedFormatAndComposite() throws IOException {
        assertEquals(
            List.of(row(EsqlDataTypeConverter.dateNanosToLong("2024-01-01T10:00:00Z"))),
            read(false, Map.of("datetime_format", "basic_date_time_no_millis"), "ts:date_nanos\n20240101T100000Z\n")
        );
        assertEquals(
            List.of(row(EsqlDataTypeConverter.dateNanosToLong("2024-01-02T00:00:00Z"))),
            read(false, Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss||yyyy-MM-dd"), "ts:date_nanos\n2024-01-02\n")
        );
    }

    /** Under skip_row a datetime cell the pattern cannot parse drops its whole row; neighbours survive. */
    public void testDatetimeFormatUnparseableValueSkipRow() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"),
            skipRow(),
            null,
            "id:long,ts:datetime\n1,nope\n2,2024-01-01 10:00:00\n"
        );
        assertEquals(List.of(row(2L, Instant.parse("2024-01-01T10:00:00Z").toEpochMilli())), rows);
    }

    /** An unparseable cell routes through the error policy: null-filled under null_field, surrounding rows survive. */
    public void testDatetimeFormatUnparseableValueNullsCell() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"),
            nullField(),
            null,
            "id:long,ts:datetime\n1,not-a-date\n2,2024-01-01 10:00:00\n"
        );
        assertEquals(List.of(row(1L, null), row(2L, Instant.parse("2024-01-01T10:00:00Z").toEpochMilli())), rows);
    }

    /**
     * ...and under the default fail-fast policy the read aborts with that same per-field message rather than letting a
     * raw parse exception escape the batch. Asserted as a prefix: the two arms render the trailing {@code row:}
     * fragment differently for <em>every</em> field-level error (Jackson names the columns, the direct arm echoes the
     * raw record), a pre-existing divergence that has nothing to do with datetime parsing.
     */
    public void testDatetimeFormatUnparseableValueFailFast() throws IOException {
        String content = "id:long,ts:datetime\n1,not-a-date\n";
        CsvFormatReader base = (CsvFormatReader) baseReader(false).withConfig(Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"));
        String prefix = "Row [1] of [csv-direct-block-parity-tests]: cannot read [not-a-date] as [datetime]; row: ";
        // Each path's own excerpt, so a guard that dropped one cannot pass unnoticed.
        Map<Boolean, String> excerpt = Map.of(false, "col0=[1], col1=[not-a-date]", true, "1,not-a-date");
        for (boolean directBlock : List.of(false, true)) {
            String message = captureFailFastMessage(base.withDirectBlockEnabled(directBlock), null, content);
            assertTrue("direct_block=" + directBlock + " message: " + message, message.startsWith(prefix + excerpt.get(directBlock)));
        }
    }

    public void testDateNanosFormatUnparseableValueNullsCell() throws IOException {
        List<List<Object>> rows = read(
            false,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ss"),
            nullField(),
            null,
            "id:long,ts:date_nanos\n1,nope\n"
        );
        assertEquals(List.of(row(1L, null)), rows);
    }

    /**
     * date_nanos cannot hold pre-epoch instants. The pattern MUST match the value here: a value the pattern rejects
     * merely fails to parse, whereas a value it accepts reaches DateUtils.toLong, whose IllegalArgumentException the
     * old catch did not cover -- it escaped the batch and aborted the read even under null_field. The range error now
     * nulls the cell. Post-2262 is the same path on the high side.
     */
    public void testDateNanosFormatOutOfRangeInstantNullsCell() throws IOException {
        String pattern = "yyyy-MM-dd HH:mm:ss";
        assertEquals(
            List.of(row(1L, null)),
            read(false, Map.of("datetime_format", pattern), nullField(), null, "id:long,ts:date_nanos\n1,1900-01-01 00:00:00\n")
        );
        assertEquals(
            List.of(row(1L, null)),
            read(false, Map.of("datetime_format", pattern), nullField(), null, "id:long,ts:date_nanos\n1,2300-01-01 00:00:00\n")
        );
    }

    /**
     * A time-only pattern used to null the column (LocalDateTime.parse needs a date); it now parses, with the missing
     * date defaulted to the epoch day by DateFormatters.from. Previously-null becomes a value -- pinned so the epoch-day
     * default is a decision, not a surprise.
     */
    public void testDatetimeFormatTimeOnlyPatternDefaultsToEpochDay() throws IOException {
        assertEquals(
            List.of(row(Instant.parse("1970-01-01T10:30:00Z").toEpochMilli())),
            read(false, Map.of("datetime_format", "HH:mm:ss"), "ts:datetime\n10:30:00\n")
        );
    }

    /** TSV shares the reader, so it shares the fix. */
    public void testTsvDatetimeFormatHonorsZoneOffset() throws IOException {
        List<List<Object>> rows = read(
            true,
            Map.of("datetime_format", "yyyy-MM-dd HH:mm:ssXXX"),
            "ts:datetime\n2024-01-01 10:00:00+05:00\n"
        );
        assertEquals(List.of(row(Instant.parse("2024-01-01T05:00:00Z").toEpochMilli())), rows);
    }

    /** A per-column declared `format` still overrides the file-level one for that column only. */
    public void testDeclaredColumnFormatOverridesFileLevelDatetimeFormat() throws IOException {
        CsvFormatReader reader = (CsvFormatReader) baseReader(false).withConfig(Map.of("datetime_format", "yyyy-MM-dd HH:mm:ssXXX"));
        reader = reader.withDeclaredDateFormats(Map.of("ts", "dd/MM/yyyy"));
        StorageObject object = new InMemoryStorageObject("ts:datetime\n02/01/2024\n".getBytes(StandardCharsets.UTF_8));
        try (CloseableIterator<Page> pages = reader.read(object, null, 1024)) {
            Page page = pages.next();
            try {
                assertEquals(Instant.parse("2024-01-02T00:00:00Z").toEpochMilli(), ((LongBlock) page.getBlock(0)).getLong(0));
            } finally {
                page.releaseBlocks();
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // ip / version (encoded BytesRef)
    // ---------------------------------------------------------------------------------------------

    public void testIp() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "addr:ip\n1.1.1.1\n8.8.8.8\n");
        assertEquals(List.of(row(ip("1.1.1.1")), row(ip("8.8.8.8"))), rows);
    }

    public void testVersion() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "v:version\n1.0.0\n2.3.1\n");
        assertEquals(
            List.of(row(EsqlDataTypeConverter.stringToVersion("1.0.0")), row(EsqlDataTypeConverter.stringToVersion("2.3.1"))),
            rows
        );
    }

    // ---------------------------------------------------------------------------------------------
    // TSV + modes
    // ---------------------------------------------------------------------------------------------

    public void testTsvBasic() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\tb:keyword\n1\thello\n2\tworld\n");
        assertEquals(List.of(row(1L, br("hello")), row(2L, br("world"))), rows);
    }

    public void testTsvPlainFieldLeadingQuoteIsLiteral() throws IOException {
        List<List<Object>> rows = read(true, Map.of("mode", "plain"), "a:keyword\tb:keyword\n\"quote\tnormal\n");
        assertEquals(List.of(row(br("\"quote"), br("normal"))), rows);
    }

    public void testQuotedEscapeNoneKeepsBackslashLiteral() throws IOException {
        List<List<Object>> rows = read(false, Map.of("escape", "none"), "p:keyword\n\"C:\\Users\"\n");
        assertEquals(List.of(row(br("C:\\Users"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // TSV plain mode: these are eligible for the direct-to-block path, so the read(...) parity
    // harness compares the direct arm against the Jackson arm for every one of them.
    // ---------------------------------------------------------------------------------------------

    public void testTsvPlainLongAndIntegerBasic() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\tb:integer\n1\t2\n-3\t-4\n0\t0\n");
        assertEquals(List.of(row(1L, 2), row(-3L, -4), row(0L, 0)), rows);
    }

    public void testTsvPlainLeadingPlusAndZeros() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\tb:integer\n+5\t+6\n007\t008\n");
        assertEquals(List.of(row(5L, 6), row(7L, 8)), rows);
    }

    public void testTsvPlainLongMaxMin() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\n" + Long.MAX_VALUE + "\n" + Long.MIN_VALUE + "\n");
        assertEquals(List.of(row(Long.MAX_VALUE), row(Long.MIN_VALUE)), rows);
    }

    public void testTsvPlainNumericWhitespaceTrimmed() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\tb:integer\n  7 \t 8 \n");
        assertEquals(List.of(row(7L, 8)), rows);
    }

    public void testTsvPlainLongOverflowNullFieldYieldsNull() throws IOException {
        List<List<Object>> rows = read(true, nullField(), "a:long\n99999999999999999999999\n");
        assertEquals(List.of(row((Object) null)), rows);
    }

    public void testTsvPlainIntegerOverflowNullFieldYieldsNull() throws IOException {
        List<List<Object>> rows = read(true, nullField(), "a:integer\n3000000000\n");
        assertEquals(List.of(row((Object) null)), rows);
    }

    public void testTsvPlainDecimalInLongColumnRefusesNonWholeUnderNullField() throws IOException {
        assertEquals(List.of(row((Object) null)), read(true, nullField(), "a:long\n1.6\n"));
        assertEquals(List.of(row(2L)), read(true, nullField(), "a:long\n2.0\n"));
    }

    public void testTsvPlainDoubleForms() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "d:double\n1.5\n-2.25\n3\n1e3\n-4.5E-2\n");
        assertEquals(List.of(row(1.5), row(-2.25), row(3.0), row(1000.0), row(-0.045)), rows);
    }

    public void testTsvPlainBoolean() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "b:boolean\ntrue\nfalse\nTRUE\nFalse\n");
        assertEquals(List.of(row(true), row(false), row(true), row(false)), rows);
    }

    public void testTsvPlainKeywordBasicAndUnicode() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "k:keyword\nhello\nna\u00efve caf\u00e9\n\u4f60\u597d\n");
        assertEquals(List.of(row(br("hello")), row(br("na\u00efve caf\u00e9")), row(br("\u4f60\u597d"))), rows);
    }

    public void testTsvPlainKeywordWhitespaceTrimmed() throws IOException {
        List<List<Object>> rows = read(true, Map.of("trim_spaces", true), "k:keyword\n  spaced  \n");
        assertEquals(List.of(row(br("spaced"))), rows);
    }

    public void testTsvPlainNonAsciiWhitespaceNotTrimmed() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "k:keyword\n\u00a0x\u00a0\n");
        assertEquals(List.of(row(br("\u00a0x\u00a0"))), rows);
    }

    public void testTsvPlainEmptyCellIsEmptyStringOnDeclaredStringColumnNullOnNumeric() throws IOException {
        // A present-but-empty cell reads as the empty string on a string (KEYWORD) column and as
        // null on a numeric column, which has no empty representation.
        List<List<Object>> rows = readDeclared(true, Map.of(), "a:keyword\tb:long\n\t5\nx\t\n");
        assertEquals(List.of(row(br(""), 5L), row(br("x"), null)), rows);
    }

    public void testTsvPlainCustomNullValue() throws IOException {
        List<List<Object>> rows = read(true, Map.of("null_value", "NULL"), "a:keyword\tb:long\nNULL\tNULL\nx\t5\n");
        assertEquals(List.of(row(null, null), row(br("x"), 5L)), rows);
    }

    /** A declared KEYWORD column must be able to hold the literal string "null" (any case) — see #1098. */
    public void testTsvPlainLiteralNullTextOnKeywordIsPreserved() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "k:keyword\nnull\nNULL\nx\n");
        assertEquals(List.of(row(br("null")), row(br("NULL")), row(br("x"))), rows);
    }

    /** Non-string columns keep classifying the literal "null" token as a null marker. */
    public void testTsvPlainLiteralNullTextOnTypedColumnIsNull() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\tb:keyword\nnull\tnull\n1\tx\n");
        assertEquals(List.of(row(null, br("null")), row(1L, br("x"))), rows);
    }

    public void testTsvPlainDatetimeEpochAndIso() throws IOException {
        long epoch = 1609459200000L;
        List<List<Object>> rows = read(true, Map.of(), "ts:datetime\n" + epoch + "\n2021-01-01T00:00:00Z\n");
        assertEquals(List.of(row(epoch), row(epoch)), rows);
    }

    public void testTsvPlainDateNanosIso() throws IOException {
        String iso = "2024-01-15T12:34:56.123456789Z";
        List<List<Object>> rows = read(true, Map.of(), "ts:date_nanos\n" + iso + "\n");
        assertEquals(List.of(row(EsqlDataTypeConverter.dateNanosToLong(iso))), rows);
    }

    public void testTsvPlainIp() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "addr:ip\n1.1.1.1\n8.8.8.8\n");
        assertEquals(List.of(row(ip("1.1.1.1")), row(ip("8.8.8.8"))), rows);
    }

    public void testTsvPlainVersion() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "v:version\n1.0.0\n2.3.1\n");
        assertEquals(
            List.of(row(EsqlDataTypeConverter.stringToVersion("1.0.0")), row(EsqlDataTypeConverter.stringToVersion("2.3.1"))),
            rows
        );
    }

    /** A row that stops short of the header is dropped on TSV too, and both walkers drop the same row. */
    public void testTsvPlainMissingTrailingColumnSkipRowDropsRow() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), skipRow(), null, "a:long\tb:keyword\n1\n2\ty\n");
        assertEquals(List.of(row(2L, br("y"))), rows);
    }

    /** {@code pad_short_rows} null-fills it instead, identically on both arms. */
    public void testTsvPlainMissingTrailingColumnNullFilledWhenPadded() throws IOException {
        List<List<Object>> rows = read(true, Map.of("pad_short_rows", true), nullField(), null, "a:long\tb:keyword\n1\n");
        assertEquals(List.of(row(1L, null)), rows);
    }

    public void testTsvPlainExtraColumnSkipRowDropsRow() throws IOException {
        List<List<Object>> rows = read(true, skipRow(), "a:long\tb:keyword\n1\tx\textra\n2\ty\n");
        assertEquals(List.of(row(2L, br("y"))), rows);
    }

    public void testTsvPlainProjectionSubset() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), null, List.of("c", "a"), "a:long\tb:keyword\tc:integer\n1\tx\t9\n");
        assertEquals(List.of(row(9, 1L)), rows);
    }

    public void testTsvPlainStrictAbortsOnBadNumeric() {
        assertThrows(Exception.class, () -> read(true, Map.of(), ErrorPolicy.STRICT, null, "a:long\n1\nnotanumber\n3\n"));
    }

    public void testTsvPlainSkipRowDropsBadRow() throws IOException {
        List<List<Object>> rows = read(true, skipRow(), "a:long\n1\nnotanumber\n3\n");
        assertEquals(List.of(row(1L), row(3L)), rows);
    }

    public void testTsvPlainNullFieldNullsBadCell() throws IOException {
        List<List<Object>> rows = read(true, nullField(), "a:long\tb:keyword\n1\tx\nnotanumber\ty\n");
        assertEquals(List.of(row(1L, br("x")), row(null, br("y"))), rows);
    }

    public void testTsvPlainBlankLinesSkipped() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:long\n1\n\n2\n\n");
        assertEquals(List.of(row(1L), row(2L)), rows);
    }

    public void testTsvSeparatorOnlyRowNotDropped() throws IOException {
        // A row that is all TAB delimiters (\t\t = 3 fields) must reach the output, not be silently
        // dropped as blank. TAB (0x09) ≤ space (0x20), so the old delimiter-blind check wrongly skipped
        // it; the delimiter-aware check must keep it.
        List<List<Object>> rows = read(true, Map.of(), "a:keyword\tb:keyword\tc:keyword\nx\ty\tz\n\t\t\np\tq\tr\n");
        assertEquals("separator-only TSV row must not be dropped", 3, rows.size());
        // The separator row produces three blank fields: "" on inferred keyword columns.
        assertEquals(row(br(""), br(""), br("")), rows.get(1));
    }

    public void testTsvPlainCommentLinesSkipped() throws IOException {
        List<List<Object>> rows = read(true, Map.of("comment", "//"), "a:long\n1\n// a comment\n2\n");
        assertEquals(List.of(row(1L), row(2L)), rows);
    }

    public void testTsvPlainWhitespaceOnlyLine() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), "a:keyword\nx\n   \ny\n");
        assertEquals(List.of(row(br("x")), row(br("y"))), rows);
    }

    public void testTsvPlainMultiplePagesPreserveRowOrder() throws IOException {
        StringBuilder tsv = new StringBuilder("a:long\n");
        for (int i = 0; i < 7; i++) {
            tsv.append(i).append('\n');
        }
        List<List<Object>> rows = read(true, Map.of(), null, null, 2, tsv.toString());
        assertEquals(7, rows.size());
        for (int i = 0; i < 7; i++) {
            assertEquals(List.of((Object) (long) i), rows.get(i));
        }
    }

    public void testTsvPlainInferredSchemaFromHeader() throws IOException {
        // Untyped header forces schema inference, which samples rows via Jackson; those prefetched
        // rows are drained through the String[] path before the direct-block loop takes over. Exercises
        // that hand-off boundary.
        List<List<Object>> rows = read(true, Map.of(), "a\tb\n1\thello\n2\tworld\n3\tagain\n");
        assertEquals(List.of(row(1, br("hello")), row(2, br("world")), row(3, br("again"))), rows);
    }

    public void testTsvPlainHeaderlessSynthesizedColumns() throws IOException {
        List<List<Object>> rows = read(true, Map.of("header_row", false), "1\thello\n2\tworld\n");
        assertEquals(List.of(row(1, br("hello")), row(2, br("world"))), rows);
    }

    public void testSkipRowsProsePreambleThenHeader() throws IOException {
        String csv = """
            This is a dump of user sessions
            Generated 2026-04-01
            state:keyword,ip:keyword,user_agent:keyword
            CA,10.0.0.1,Mozilla
            NY,10.0.0.2,Safari
            """;
        List<List<Object>> rows = read(false, Map.of("skip_rows", 2, "header_row", true), csv);
        assertEquals(List.of(row(br("CA"), br("10.0.0.1"), br("Mozilla")), row(br("NY"), br("10.0.0.2"), br("Safari"))), rows);
    }

    public void testSkipRowsJacksonBulkPathTrimSpaces() throws IOException {
        // jacksonGrammarApplies needs trim_spaces; default skip cases compare direct-to-block vs the
        // house tokenizer, not Jackson bulk. Skip advances CsvLogicalRecordReader then Jackson resumes
        // on the same BufferedReader (same pattern as consumeHeaderLine). Padded Mozilla proves trim.
        String csv = """
            This is a dump of user sessions
            Generated 2026-04-01
            state:keyword,user_agent:keyword
            CA,  Mozilla
            NY,Safari
            """;
        List<List<Object>> rows = read(false, Map.of("skip_rows", 2, "header_row", true, "trim_spaces", true), csv);
        assertEquals(List.of(row(br("CA"), br("Mozilla")), row(br("NY"), br("Safari"))), rows);
    }

    public void testSkipRowsCommentsDoNotCount() throws IOException {
        String csv = """
            This is a dump of user sessions
            // internal note
            Generated 2026-04-01
            state:keyword,ip:keyword
            CA,10.0.0.1
            """;
        List<List<Object>> rows = read(false, Map.of("skip_rows", 2, "header_row", true), csv);
        assertEquals(List.of(row(br("CA"), br("10.0.0.1"))), rows);
    }

    public void testSkipRowsZeroKeepsCommentSkip() throws IOException {
        String csv = """
            // Generated
            k:keyword
            hello
            """;
        List<List<Object>> rows = read(false, Map.of("skip_rows", 0), csv);
        assertEquals(List.of(row(br("hello"))), rows);
    }

    public void testSkipRowsHeaderless() throws IOException {
        String csv = """
            ignore me
            also ignore
            1,hello
            2,world
            """;
        List<List<Object>> rows = read(false, Map.of("skip_rows", 2, "header_row", false), csv);
        assertEquals(List.of(row(1, br("hello")), row(2, br("world"))), rows);
    }

    public void testSkipRowsTsvProsePreamble() throws IOException {
        String tsv = """
            This is a dump of user sessions
            Generated 2026-04-01
            state:keyword\tip:keyword
            CA\t10.0.0.1
            NY\t10.0.0.2
            """;
        List<List<Object>> rows = read(true, Map.of("skip_rows", 2, "header_row", true), tsv);
        assertEquals(List.of(row(br("CA"), br("10.0.0.1")), row(br("NY"), br("10.0.0.2"))), rows);
    }

    public void testSkipRowsNonFirstSplitDoesNotSkipAgain() throws IOException {
        String csv = "CA,10.0.0.1,Mozilla\nNY,10.0.0.2,Safari\n";
        List<Attribute> schema = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "state", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "ip", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "user_agent", DataType.KEYWORD)
        );
        CsvFormatReader configured = (CsvFormatReader) baseReader(false).withConfig(Map.of("skip_rows", 2, "header_row", false));
        StorageObject object = new InMemoryStorageObject(csv.getBytes(StandardCharsets.UTF_8));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(1024)
            .firstSplit(false)
            .recordAligned(true)
            .readSchema(schema)
            .build();
        List<List<Object>> direct = collect(configured.withDirectBlockEnabled(true).withSchema(schema), object, ctx);
        List<List<Object>> jackson = collect(configured.withDirectBlockEnabled(false).withSchema(schema), object, ctx);
        assertEquals("direct-block output diverged from the Jackson baseline", jackson, direct);
        assertEquals(List.of(row(br("CA"), br("10.0.0.1"), br("Mozilla")), row(br("NY"), br("10.0.0.2"), br("Safari"))), direct);
    }

    public void testTsvPlainCountStar() throws IOException {
        List<List<Object>> rows = read(true, Map.of(), null, List.of(), "a:long\tb:keyword\n1\tx\n2\ty\n3\tz\n");
        assertEquals(3, rows.size());
        for (List<Object> r : rows) {
            assertEquals(List.of(), r);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Blank / comment lines and row counts
    // ---------------------------------------------------------------------------------------------

    public void testBlankLinesSkipped() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:long\n1\n\n2\n\n");
        assertEquals(List.of(row(1L), row(2L)), rows);
    }

    public void testCommentLinesSkipped() throws IOException {
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:long\n1\n// a comment\n2\n");
        assertEquals(List.of(row(1L), row(2L)), rows);
    }

    public void testWhitespaceOnlyLine() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:keyword\nx\n   \ny\n");
        assertEquals(List.of(row(br("x")), row(br("y"))), rows);
    }

    public void testCommentWithLeadingWhitespaceSkipped() throws IOException {
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:long\n1\n   // indented comment\n2\n");
        assertEquals(List.of(row(1L), row(2L)), rows);
    }

    public void testTsvLeadingDelimiterBeforeCommentPrefixIsDataRow() throws IOException {
        // A TSV line whose first cell is empty (a leading TAB delimiter) is NOT a comment, even though
        // the comment prefix follows: Jackson classifies comments on the first parsed cell, so the
        // direct path must keep this as a two-column data row rather than dropping it. The blank first
        // cell reads as "" on this inferred keyword schema; what matters here is that the row survives.
        List<List<Object>> rows = read(true, Map.of("comment", "//"), "a:keyword\tb:keyword\nx\ty\n\t// c\n");
        assertEquals(List.of(row(br("x"), br("y")), row(br(""), br("// c"))), rows);
    }

    public void testCommaLeadingDelimiterBeforeCommentPrefixIsDataRow() throws IOException {
        // Same first-cell rule for CSV: an empty first cell before the comment prefix is a data row.
        // The blank first cell reads as "" on this inferred keyword schema.
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:keyword,b:keyword\nx,y\n,// c\n");
        assertEquals(List.of(row(br("x"), br("y")), row(br(""), br("// c"))), rows);
    }

    public void testQuotedFirstCellThatDecodesToCommentIsSkipped() throws IOException {
        // The first cell is quoted, so its raw bytes start with a quote, but its DECODED value is
        // "//x", which Jackson classifies as a comment (it decides on the decoded, trimmed first cell)
        // and drops the whole row. The direct quoted path must decode the first cell and skip it too.
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:keyword,b:keyword\n\"//x\",1\nkeep,2\n");
        assertEquals(List.of(row(br("keep"), br("2"))), rows);
    }

    public void testQuotedFirstCellWithInnerLeadingWhitespaceDecodesToComment() throws IOException {
        // Jackson trims the decoded first cell before the prefix test, so quoted inner leading
        // whitespace (" //x") still classifies as a comment. The direct path mirrors that trim.
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:keyword,b:keyword\n\"  //x\",1\nkeep,2\n");
        assertEquals(List.of(row(br("keep"), br("2"))), rows);
    }

    public void testQuotedFirstCellThatIsNotACommentIsKept() throws IOException {
        // A field-leading quote whose decoded value is not a comment must NOT be dropped: the decode
        // re-check only skips genuine comments, so this row survives on both paths.
        List<List<Object>> rows = read(false, Map.of("comment", "//"), "a:keyword,b:keyword\n\"hello\",1\nkeep,2\n");
        assertEquals(List.of(row(br("hello"), br("1")), row(br("keep"), br("2"))), rows);
    }

    public void testNonAsciiWhitespaceNotTrimmed() throws IOException {
        // Only ASCII whitespace is trimmed; a leading/trailing NBSP (U+00A0) is data and survives.
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\u00a0x\u00a0\n");
        assertEquals(List.of(row(br("\u00a0x\u00a0"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Structural edge cases
    // ---------------------------------------------------------------------------------------------

    public void testExtraColumnSkipRowDropsRow() throws IOException {
        List<List<Object>> rows = read(false, skipRow(), "a:long,b:keyword\n1,x,extra\n2,y\n");
        assertEquals(List.of(row(2L, br("y"))), rows);
    }

    public void testUnclosedQuoteAtEofStrictAborts() {
        assertThrows(Exception.class, () -> read(false, Map.of(), "a:keyword,b:keyword\n\"unterminated,x\n"));
    }

    public void testMultiplePagesPreserveRowOrder() throws IOException {
        StringBuilder csv = new StringBuilder("a:long\n");
        for (int i = 0; i < 7; i++) {
            csv.append(i).append('\n');
        }
        List<List<Object>> rows = read(false, Map.of(), null, null, 2, csv.toString());
        assertEquals(7, rows.size());
        for (int i = 0; i < 7; i++) {
            assertEquals(List.of((Object) (long) i), rows.get(i));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Ragged / extra columns
    // ---------------------------------------------------------------------------------------------

    /**
     * A row narrower than the file's width is a structural row error, as a wider one is, so {@code skip_row} drops
     * it and its neighbour survives — the mirror of {@code testTsvPlainExtraColumnSkipRowDropsRow}. Both walkers
     * must drop the same row; the error's wording is pinned in {@code CsvFormatReaderTests}.
     */
    public void testMissingTrailingColumnSkipRowDropsRow() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), skipRow(), null, "a:long,b:keyword\n1\n2,y\n");
        assertEquals(List.of(row(2L, br("y"))), rows);
    }

    /** {@code null_field} does not save it either: a row of the wrong shape has no one cell to null. */
    public void testMissingTrailingColumnUnderNullFieldDropsRow() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), nullField(), null, "a:long,b:keyword\n1\n2,y\n");
        assertEquals(List.of(row(2L, br("y"))), rows);
    }

    /** {@code pad_short_rows} restores the null-fill, on both walkers. */
    public void testMissingTrailingColumnNullFilledWhenPadded() throws IOException {
        List<List<Object>> rows = read(false, Map.of("pad_short_rows", true), nullField(), null, "a:long,b:keyword\n1\n");
        assertEquals(List.of(row(1L, null)), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Projection
    // ---------------------------------------------------------------------------------------------

    public void testProjectionSubset() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), null, List.of("c", "a"), "a:long,b:keyword,c:integer\n1,x,9\n");
        assertEquals(List.of(row(9, 1L)), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Error policy: STRICT aborts
    // ---------------------------------------------------------------------------------------------

    public void testStrictAbortsOnBadNumeric() {
        assertThrows(Exception.class, () -> read(false, Map.of(), ErrorPolicy.STRICT, null, "a:long\n1\nnotanumber\n3\n"));
    }

    public void testSkipRowDropsBadRow() throws IOException {
        List<List<Object>> rows = read(false, skipRow(), "a:long\n1\nnotanumber\n3\n");
        assertEquals(List.of(row(1L), row(3L)), rows);
    }

    public void testNullFieldNullsBadCell() throws IOException {
        List<List<Object>> rows = read(false, nullField(), "a:long,b:keyword\n1,x\nnotanumber,y\n");
        assertEquals(List.of(row(1L, br("x")), row(null, br("y"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Quoted CSV escape / whitespace semantics (default QUOTED mode is eligible for the direct path,
    // so these run direct-vs-Jackson). Pinned from the current Jackson behavior.
    // ---------------------------------------------------------------------------------------------

    public void testQuotedInnerWhitespacePreserved() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"  x  \"\n");
        assertEquals(List.of(row(br("  x  "))), rows);
    }

    public void testQuotedOuterWhitespaceTrimmed() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n  \"x\"  \n");
        assertEquals(List.of(row(br("x"))), rows);
    }

    public void testQuotedEscapedQuote() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"a\\\"b\"\n");
        assertEquals(List.of(row(br("a\"b"))), rows);
    }

    public void testQuotedEscapedBackslash() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"a\\\\b\"\n");
        assertEquals(List.of(row(br("a\\b"))), rows);
    }

    public void testQuotedEscapedTabDecodesToTab() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"a\\tb\"\n");
        assertEquals(List.of(row(br("a\tb"))), rows);
    }

    /**
     * The QUOTED + escaping dialect follows Jackson's CSV escape, whose control set is exactly
     * {@code \t \n \r \0}; every other {@code \c} — including {@code \b} and {@code \f} — is the literal
     * {@code c} (the escape only protects the next character). The C-style {@link CsvFormatReader#decodeEscapeChar}
     * would map {@code \b}/{@code \f} to backspace/form-feed, which is the {@code mode: escaped} semantics and
     * would diverge from Jackson under trim (its fallback arm). Pinned in both trim polarities so the direct
     * walker, the house tokenizer, and Jackson all agree.
     */
    public void testQuotedEscapedBackslashBAndFAreLiteral() throws IOException {
        assertEquals(List.of(row(br("abb"))), read(false, Map.of(), "k:keyword\n\"a\\bb\"\n"));
        assertEquals(List.of(row(br("abb"))), read(false, Map.of("trim_spaces", true), "k:keyword\n\"a\\bb\"\n"));
        assertEquals(List.of(row(br("afb"))), read(false, Map.of(), "k:keyword\n\"a\\fb\"\n"));
        assertEquals(List.of(row(br("afb"))), read(false, Map.of("trim_spaces", true), "k:keyword\n\"a\\fb\"\n"));
        // \t \n \r \0 stay control escapes (unchanged, and agreeing with Jackson).
        assertEquals(List.of(row(br("a\tb"))), read(false, Map.of("trim_spaces", true), "k:keyword\n\"a\\tb\"\n"));
        assertEquals(List.of(row(br("a\nb"))), read(false, Map.of("trim_spaces", true), "k:keyword\n\"a\\nb\"\n"));
        // An unquoted escaped field in the same dialect follows the identical rule.
        assertEquals(List.of(row(br("abb"))), read(false, Map.of(), "k:keyword\na\\bb\n"));
    }

    public void testUnquotedEscapedCommaIsLiteral() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\na\\,b\n");
        assertEquals(List.of(row(br("a,b"))), rows);
    }

    public void testQuotedEscapedQuoteThenComma() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"a\\\",b\"\n");
        assertEquals(List.of(row(br("a\",b"))), rows);
    }

    public void testQuoteInMiddleOfUnquotedIsLiteral() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\nab\"cd\"\n");
        assertEquals(List.of(row(br("ab\"cd\""))), rows);
    }

    public void testQuotedNumericParses() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "n:long\n\"123\"\n");
        assertEquals(List.of(row(123L)), rows);
    }

    public void testTrailingContentAfterCloseQuoteStrictAborts() {
        assertThrows(Exception.class, () -> read(false, Map.of(), "k:keyword\n\"x\"y\n"));
    }

    public void testTrailingContentAfterCloseQuoteSkipRow() throws IOException {
        List<List<Object>> rows = read(false, skipRow(), "k:keyword\n\"x\"y\n\"ok\"\n");
        assertEquals(List.of(row(br("ok"))), rows);
    }

    public void testQuotedWhitespaceThenDelimiter() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:keyword,b:keyword\n\"x\"  ,y\n");
        assertEquals(List.of(row(br("x"), br("y"))), rows);
    }

    public void testEscapedNewlineUnquotedStaysInField() throws IOException {
        List<List<Object>> rows = read(false, Map.of("multiline_fields", true), "k:keyword\na\\\nb\n");
        assertEquals(List.of(row(br("a\nb"))), rows);
    }

    public void testEscapedNewlineInQuotesStaysInField() throws IOException {
        List<List<Object>> rows = read(false, Map.of("multiline_fields", true), "k:keyword\n\"a\\\nb\"\n");
        assertEquals(List.of(row(br("a\nb"))), rows);
    }

    public void testTrailingLoneEscapeDropped() throws IOException {
        List<List<Object>> rows = read(false, Map.of("trim_spaces", true, "multiline_fields", true), "k:keyword\nab\\\n");
        assertEquals(List.of(row(br("ab"))), rows);
    }

    /**
     * Regression for the escaped-unquoted trim-order fix: an unquoted field whose raw bytes end with
     * {@code \ } (backslash + space) must be trimmed AFTER escape-decode: Jackson decodes {@code \ }
     * to a literal space and then trims trailing decoded whitespace, yielding {@code x}, not {@code x }.
     * The direct path must match that order.
     */
    public void testUnquotedEscapedTrailingSpaceTrimmedAfterDecode() throws IOException {
        // Raw field: x\ (x + backslash + space). With trim_spaces: skip-leading-ws, decode \ → ' ' giving
        // "x ", then trim the trailing decoded ws → "x". Without trim_spaces the decoded "x " is kept.
        assertEquals(List.of(row(br("x"))), read(false, Map.of("trim_spaces", true), "k:keyword\nx\\ \n"));
        assertEquals(List.of(row(br("x "))), read(false, Map.of(), "k:keyword\nx\\ \n"));
    }

    /**
     * Companion to {@link #testUnquotedEscapedTrailingSpaceTrimmedAfterDecode}: leading raw whitespace
     * before the value is also stripped before the escape loop, and trailing decoded whitespace is
     * stripped after it. Both paths must agree on the trim order for this composite case.
     */
    public void testUnquotedEscapedLeadingAndTrailingWhitespaceTrimOrder() throws IOException {
        // Raw field: " x\ " (two spaces + x + backslash + space).
        // Jackson: skip-leading-raw-ws → "x\ ", decode → "x ", trim-trailing-decoded → "x".
        List<List<Object>> rows = read(false, Map.of("trim_spaces", true), "k:keyword\n  x\\ \n");
        assertEquals(List.of(row(br("x"))), rows);
    }

    public void testEscapeNValueIsLiteralN() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\n\"a\\Nb\"\n");
        assertEquals(List.of(row(br("aNb"))), rows);
    }

    public void testTwoQuotedFieldsWithEmbeddedDelimiter() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "a:keyword,b:keyword\n\"p,q\",\"r\"\n");
        assertEquals(List.of(row(br("p,q"), br("r"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // Fast path: quoted-dialect rows with no embedded quote or escape byte.
    //
    // splitAndConvertOptimisticQuoted does a single pass over the row, watching for a
    // field-leading quote char or (when escaping is on) an escape char mid-field. On either
    // detection it falls back to splitAndConvertQuoted; otherwise it emits each field directly
    // via emitPlainField. These tests verify that the optimistic path produces byte-for-byte
    // identical output to the Jackson baseline (which the read() harness checks automatically),
    // covering both the no-special-char case and mixed inputs where some rows fall back.
    // ---------------------------------------------------------------------------------------------

    /**
     * Rows with no embedded quotes or escapes — the common case for typical CSV — take the
     * optimistic plain-field path within the quoted dialect. The A/B harness confirms the
     * optimistic and Jackson/quoted arms produce identical typed blocks.
     */
    public void testQuotedDialectNoEmbeddedQuotesFastPath() throws IOException {
        // Multi-type row: the optimistic path must handle all supported data types correctly.
        List<List<Object>> rows = read(false, Map.of(), "id:long,name:keyword,score:double\n1,hello,1.5\n2,world,-2.5\n");
        assertEquals(List.of(row(1L, br("hello"), 1.5), row(2L, br("world"), -2.5)), rows);
    }

    /**
     * Rows with no embedded quotes interleaved with rows that do embed a quote or delimiter.
     * The optimistic dispatcher re-evaluates each row independently, so plain rows and quoted
     * rows can co-exist within a single file.
     */
    public void testQuotedDialectMixedFastPathAndQuotedPathRows() throws IOException {
        String csv = "a:keyword,b:keyword\nplain,row\n\"has,comma\",quoted\nplain2,again\n";
        List<List<Object>> rows = read(false, Map.of(), csv);
        assertEquals(List.of(row(br("plain"), br("row")), row(br("has,comma"), br("quoted")), row(br("plain2"), br("again"))), rows);
    }

    /**
     * A row that contains an unquoted escape sequence (e.g. {@code a\,b}) is NOT eligible for the
     * plain-field path because the optimistic dispatcher detects the escape char and falls back to
     * the quoted walker. The row must still parse correctly.
     */
    public void testQuotedDialectUnquotedEscapeBypassesFastPath() throws IOException {
        List<List<Object>> rows = read(false, Map.of(), "k:keyword\na\\,b\n");
        assertEquals(List.of(row(br("a,b"))), rows);
    }

    /**
     * With {@code escape: none} the dialect is {@code quoting=true, escaping=false}. In this mode
     * the optimistic dispatcher does not watch for the escape char; a backslash is a literal and
     * a row containing one takes the plain-field fast path. The backslash must survive intact.
     */
    public void testQuotedDialectEscapeNoneFastPathPreservesBackslash() throws IOException {
        List<List<Object>> rows = read(false, Map.of("escape", "none"), "k:keyword\nhello\\world\n");
        assertEquals(List.of(row(br("hello\\world"))), rows);
    }

    /**
     * {@code quoteChar == delimiter} is an invalid configuration: {@link CsvFormatOptions} rejects
     * it at construction time, so the optimistic dispatcher can never encounter a row where the
     * quote char and the field separator are the same character.
     */
    public void testQuotedDialectQuoteCharEqualsDelimiterIsRejected() {
        // The default CSV delimiter is comma; setting quote=, makes quoteChar == delimiter.
        assertThrows(IllegalArgumentException.class, () -> read(false, Map.of("quote", ","), "k:keyword\nhello\n"));
    }

    /**
     * When a non-default {@code quoteChar} (here {@code |}) appears at field start in every data
     * row, the optimistic dispatcher detects the field-leading {@code |} and hands off each row to
     * {@code splitAndConvertQuoted}. The A/B harness confirms the quoted path and Jackson arms
     * produce identical results.
     */
    public void testQuotedDialectCustomQuoteCharInEveryRowBypassesFastPath() throws IOException {
        List<List<Object>> rows = read(false, Map.of("quote", "|"), "a:keyword,b:keyword\n|hello|,|world|\n|foo|,bar\n");
        assertEquals(List.of(row(br("hello"), br("world")), row(br("foo"), br("bar"))), rows);
    }

    /**
     * Doubling the {@code quoteChar} inside a quoted field is the RFC 4180 escape for a literal
     * occurrence of that character. The optimistic dispatcher sees the field-leading {@code |} and
     * routes the row through {@code splitAndConvertQuoted}, which must decode
     * {@code |hello||world|} as {@code hello|world}.
     */
    public void testQuotedDialectCustomQuoteCharDoubledWithinQuotedField() throws IOException {
        List<List<Object>> rows = read(false, Map.of("quote", "|"), "k:keyword\n|hello||world|\n");
        assertEquals(List.of(row(br("hello|world"))), rows);
    }

    // ---------------------------------------------------------------------------------------------
    // B1: padded-quoted fields and column-0 whitespace. Under no-trim the fallback arm is now the house
    // per-record tokenizer, so each read() below is a direct-vs-house differential; under trim both arms
    // agree with Jackson (the quirks are masked). Every case is asserted in both polarities.
    // ---------------------------------------------------------------------------------------------

    public void testPaddedQuoteBeforeQuotedField() throws IOException {
        assertEquals(List.of(row(br("x"), br("y"))), read(false, Map.of(), "a:keyword,b:keyword\nx,  \"y\"\n"));
        assertEquals(List.of(row(br("x"), br("y"))), read(false, Map.of("trim_spaces", true), "a:keyword,b:keyword\nx,  \"y\"\n"));
    }

    public void testPaddedQuoteBeforeQuotedFieldTsvQuotedMode() throws IOException {
        assertEquals(List.of(row(br("x"), br("y"))), read(true, Map.of("mode", "quoted"), "a:keyword\tb:keyword\nx\t  \"y\"\n"));
        assertEquals(
            List.of(row(br("x"), br("y"))),
            read(true, Map.of("mode", "quoted", "trim_spaces", true), "a:keyword\tb:keyword\nx\t  \"y\"\n")
        );
    }

    public void testPaddedQuoteWithEmbeddedDelimiterKeepsThreeColumns() throws IOException {
        String csv = "a:keyword,b:keyword,c:keyword\nx, \"a,b\",z\n";
        assertEquals(List.of(row(br("x"), br("a,b"), br("z"))), read(false, Map.of(), csv));
        assertEquals(List.of(row(br("x"), br("a,b"), br("z"))), read(false, Map.of("trim_spaces", true), csv));
    }

    public void testPaddedQuoteTypedHeadlineRepro() throws IOException {
        String csv = "id:integer,name:keyword\n1, \"Alice, PhD\"\n";
        assertEquals(List.of(row(1, br("Alice, PhD"))), read(false, Map.of(), csv));
        assertEquals(List.of(row(1, br("Alice, PhD"))), read(false, Map.of("trim_spaces", true), csv));
    }

    public void testColumnZeroLeadingWhitespaceCsv() throws IOException {
        assertEquals(List.of(row(br("  a"), br("b"))), read(false, Map.of(), "a:keyword,b:keyword\n  a,b\n"));
        assertEquals(List.of(row(br("a"), br("b"))), read(false, Map.of("trim_spaces", true), "a:keyword,b:keyword\n  a,b\n"));
    }

    public void testColumnZeroPaddedBeforeQuoteCsv() throws IOException {
        assertEquals(List.of(row(br("q"), br("b"))), read(false, Map.of(), "a:keyword,b:keyword\n  \"q\",b\n"));
        assertEquals(List.of(row(br("q"), br("b"))), read(false, Map.of("trim_spaces", true), "a:keyword,b:keyword\n  \"q\",b\n"));
    }

    public void testColumnZeroLeadingWhitespaceTsvPlain() throws IOException {
        assertEquals(List.of(row(br("  a"), br("b"))), read(true, Map.of(), "a:keyword\tb:keyword\n  a\tb\n"));
        assertEquals(List.of(row(br("a"), br("b"))), read(true, Map.of("trim_spaces", true), "a:keyword\tb:keyword\n  a\tb\n"));
    }

    public void testTrailingWhitespaceAfterCloseQuoteBothPolarities() throws IOException {
        assertEquals(List.of(row(br("x"), br("y"))), read(false, Map.of(), "a:keyword,b:keyword\n\"x\"  ,y\n"));
        assertEquals(List.of(row(br("x"), br("y"))), read(false, Map.of("trim_spaces", true), "a:keyword,b:keyword\n\"x\"  ,y\n"));
    }

    public void testWhitespaceOnlyLineBothPolarities() throws IOException {
        assertEquals(List.of(row(br("x")), row(br("y"))), read(false, Map.of(), "a:keyword\nx\n   \ny\n"));
        assertEquals(List.of(row(br("x")), row(br("y"))), read(false, Map.of("trim_spaces", true), "a:keyword\nx\n   \ny\n"));
    }

    /**
     * Prefetch replay: with a tiny {@code schema_sample_size}, the inferred-schema sample rows are read
     * via the house per-record path and replayed, while later rows flow through a fresh iterator. Padded
     * quotes inside AND beyond the sample window must tokenize identically (3 columns, {@code a,b} intact)
     * on both arms.
     */
    public void testPrefetchReplayPaddedQuotedAcrossSampleBoundary() throws IOException {
        String csv = "h1,h2,h3\nx, \"a,b\",z\np, \"c,d\",q\nr, \"e,f\",s\nt, \"g,h\",u\n";
        List<List<Object>> rows = read(false, Map.of("schema_sample_size", 2), null, null, csv);
        assertEquals(
            List.of(
                row(br("x"), br("a,b"), br("z")),
                row(br("p"), br("c,d"), br("q")),
                row(br("r"), br("e,f"), br("s")),
                row(br("t"), br("g,h"), br("u"))
            ),
            rows
        );
    }

    /**
     * {@code _rowPosition} misbind pin: projecting the synthetic offset column (which forces the
     * recordReader path on both arms) must not change the tokenized value of a padded-quoted data column
     * versus a read that does not project it.
     */
    public void testRowPositionProjectionDoesNotChangeValues() throws IOException {
        String csv = "id:integer,name:keyword\n1, \"Alice, PhD\"\n2, \"Bob, MD\"\n";
        assertEquals(List.of(row(br("Alice, PhD")), row(br("Bob, MD"))), read(false, Map.of(), null, List.of("name"), csv));
        List<List<Object>> withPos = read(false, Map.of(), null, List.of("_rowPosition", "name"), csv);
        List<Object> names = new ArrayList<>();
        for (List<Object> r : withPos) {
            names.add(r.get(1));
        }
        assertEquals(List.of(br("Alice, PhD"), br("Bob, MD")), names);
    }

    /**
     * Escaped-mode {@code _rowPosition} double-decode pin: projecting the synthetic offset column (which forces
     * the CsvRecordIterator path) must not re-decode parseRecord's already-decoded values. On disk row 1 carries
     * {@code x\\ty} and row 2 {@code \\N}; one decode yields {@code x\ty} (literal backslash-t) and the literal
     * two-character {@code \N}. A second decode would turn those into a TAB and a null.
     */
    public void testRowPositionProjectionDoesNotChangeEscapedValues() throws IOException {
        String tsv = "id:integer\tnote:keyword\n1\tx\\\\ty\n2\t\\\\N\n";
        assertEquals(List.of(row(br("x\\ty")), row(br("\\N"))), read(true, Map.of("mode", "escaped"), null, List.of("note"), tsv));
        List<List<Object>> withPos = read(true, Map.of("mode", "escaped"), null, List.of("_rowPosition", "note"), tsv);
        assertEquals(List.of(br("x\\ty"), br("\\N")), column(withPos, 1));
    }

    /**
     * Second axis of the same bug: with an inferred schema the first {@code schema_sample_size} rows are replayed
     * from the (already-decoded) prefetched sample while later rows come from the live iterator. Under
     * {@code _rowPosition} both must decode exactly once, so the value must not depend on the row's index
     * relative to the sample window. Modeled on {@link #testPrefetchReplayPaddedQuotedAcrossSampleBoundary}.
     */
    public void testRowPositionEscapedDecodesOnceAcrossSampleBoundary() throws IOException {
        String tsv = "id\tnote\n1\tx\\\\ty\n2\tx\\\\ty\n3\tx\\\\ty\n4\tx\\\\ty\n";
        Map<String, Object> config = Map.of("mode", "escaped", "schema_sample_size", 2);
        List<List<Object>> withPos = read(true, config, null, List.of("_rowPosition", "note"), tsv);
        assertEquals(List.of(br("x\\ty"), br("x\\ty"), br("x\\ty"), br("x\\ty")), column(withPos, 1));
    }

    /**
     * Escaped-mode escape-set breadth under {@code _rowPosition}: every C-style sequence a second decode would
     * re-interpret. On disk each cell carries a doubled backslash, so one decode yields a literal backslash
     * followed by the escape letter; a second decode would collapse it to the control character.
     */
    public void testRowPositionEscapedDecodesOnceForFullEscapeSet() throws IOException {
        String tsv = "id:integer\tnote:keyword\n1\t\\\\t\n2\t\\\\n\n3\t\\\\r\n4\t\\\\0\n5\t\\\\b\n6\t\\\\f\n7\t\\\\\\\\\n";
        List<Object> expected = List.of(br("\\t"), br("\\n"), br("\\r"), br("\\0"), br("\\b"), br("\\f"), br("\\\\"));
        assertEquals(expected, column(read(true, Map.of("mode", "escaped"), null, List.of("note"), tsv), 0));
        assertEquals(expected, column(read(true, Map.of("mode", "escaped"), null, List.of("_rowPosition", "note"), tsv), 1));
    }

    /**
     * A custom {@code null_value} is matched against the decoded field on both escaped arms, so projecting
     * {@code _rowPosition} must not change which cells are null nor re-decode the surviving ones.
     */
    public void testRowPositionEscapedCustomNullValueUnchanged() throws IOException {
        String tsv = "id:integer\tnote:keyword\n1\tNA\n2\tx\\\\ty\n";
        Map<String, Object> config = Map.of("mode", "escaped", "null_value", "NA");
        assertEquals(List.of(row((Object) null), row(br("x\\ty"))), read(true, config, null, List.of("note"), tsv));
        assertEquals(Arrays.asList(null, br("x\\ty")), column(read(true, config, null, List.of("_rowPosition", "note"), tsv), 1));
    }

    /**
     * The escaped-mode routing gate consults no delimiter, so comma-delimited CSV must behave exactly as the TSV
     * cases above. Pinned separately because every other escaped × {@code _rowPosition} test here is TSV, and a
     * custom {@code escape} char rides the same {@code decodeFieldValue} that the gate now guards.
     */
    public void testRowPositionEscapedDecodesOnceForCommaCsvAndCustomEscapeChar() throws IOException {
        String csv = "id:integer,note:keyword\n1,x~~ty\n";
        Map<String, Object> config = Map.of("mode", "escaped", "escape", "~");
        assertEquals(List.of(row(br("x~ty"))), read(false, config, null, List.of("note"), csv));
        assertEquals(List.of(br("x~ty")), column(read(false, config, null, List.of("_rowPosition", "note"), csv), 1));
    }

    /**
     * Stripe ALL + escaped uses the house iterator, which already decodes. Guards against running
     * {@code decodeFieldValue} a second time (or skipping it) on that seam.
     */
    public void testEscapedTrackedBulkPathStillDecodesOnce() throws IOException {
        assertEquals(List.of(row(br("x\\ty"))), readAllScope(Map.of("mode", "escaped"), "note:keyword\nx\\\\ty\n"));
    }

    /** Projects column {@code index} out of every row. */
    private static List<Object> column(List<List<Object>> rows, int index) {
        List<Object> values = new ArrayList<>(rows.size());
        for (List<Object> r : rows) {
            values.add(r.get(index));
        }
        return values;
    }

    // ---------------------------------------------------------------------------------------------
    // Bracket-mode quote-prefix alignment (B-5): both bracket walkers must drop the outer whitespace
    // before a quote so ` "y"` yields `y`, matching the direct quoted grammar.
    // ---------------------------------------------------------------------------------------------

    /** Fused bracket path (splitAndConvertProjected, walker 2) — the default (non-ALL) scope. */
    public void testBracketModePaddedQuoteFusedPath() throws IOException {
        List<List<Object>> rows = read(false, Map.of("multi_value_syntax", "brackets"), "a:keyword,b:keyword\nx,  \"y\"\n");
        assertEquals(List.of(row(br("x"), br("y"))), rows);
    }

    /** Full-split bracket path (splitCommaDelimiterBracketAwareFields, walker 1) — reached via ALL scope. */
    public void testBracketModePaddedQuoteAllScopeFullSplitPath() throws IOException {
        List<List<Object>> rows = readAllScope(Map.of("multi_value_syntax", "brackets"), "a:keyword,b:keyword\nx,  \"y\"\n");
        assertEquals(List.of(row(br("x"), br("y"))), rows);
    }

    /**
     * Under {@code null_field} a bracket element that does not parse is removed from its cell and the rest kept, on
     * both bracket walkers: the fused projected one and the full-split ALL-scope one. {@link #valueAt} reads a cell's
     * first value, so a leading bad element is what tells removal (the next element) from nulling (null).
     */
    public void testBracketElementFailureRemovesElementOnBothWalkers() throws IOException {
        Map<String, Object> config = Map.of("multi_value_syntax", "brackets", "error_mode", "null_field", "max_errors", 100);
        String content = "a:long,b:long\n1,[oops,2]\n2,[x,y]\n";
        List<List<Object>> expected = List.of(row(1L, 2L), row(2L, null));
        assertEquals(expected, read(false, config, nullField(), List.of("a", "b"), content));
        assertEquals(expected, readAllScope(config, content));
    }

    /**
     * Reads with an ALL stats scope bound to a throwaway sink, which routes bracket parsing through the
     * full-split walker rather than the fused one. Only the direct-block arm is exercised (bracket mode is
     * not direct-eligible, so both arms parse identically); the golden assertion pins the value.
     */
    private List<List<Object>> readAllScope(Map<String, Object> config, String content) throws IOException {
        CsvFormatReader reader = (CsvFormatReader) baseReader(false).withConfig(config);
        StorageObject object = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(1024)
            .recordAligned(true)
            .firstSplit(true)
            .lastSplit(true)
            .splitStartByte(0)
            .stats(0, 1024, true)
            .statsColumnScope(StripeColumnScope.ALL)
            .build();
        List<List<Object>> rows = new ArrayList<>();
        try (
            var handle = ExternalStatsCapture.bind(ExternalStatsCapture.newSink());
            CloseableIterator<Page> pages = reader.read(object, ctx)
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> r = new ArrayList<>(page.getBlockCount());
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            r.add(valueAt(page.getBlock(b), p));
                        }
                        rows.add(r);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return rows;
    }

    // ---------------------------------------------------------------------------------------------
    // Harness
    // ---------------------------------------------------------------------------------------------

    private static ErrorPolicy skipRow() {
        return new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 100, 0.0, true);
    }

    private static ErrorPolicy nullField() {
        return new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 100, 0.0, true);
    }

    private CsvFormatReader baseReader(boolean tsv) {
        return tsv
            ? new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv"))
            : new CsvFormatReader(blockFactory, "csv", List.of(".csv"));
    }

    private List<List<Object>> read(boolean tsv, Map<String, Object> config, String content) throws IOException {
        return read(tsv, config, null, null, content);
    }

    private List<List<Object>> read(boolean tsv, ErrorPolicy policy, String content) throws IOException {
        return read(tsv, Map.of(), policy, null, content);
    }

    private List<List<Object>> read(boolean tsv, Map<String, Object> config, ErrorPolicy policy, List<String> projection, String content)
        throws IOException {
        return read(tsv, config, policy, projection, 1024, content);
    }

    private List<List<Object>> read(
        boolean tsv,
        Map<String, Object> config,
        ErrorPolicy policy,
        List<String> projection,
        int batchSize,
        String content
    ) throws IOException {
        CsvFormatReader configured = config.isEmpty() ? baseReader(tsv) : (CsvFormatReader) baseReader(tsv).withConfig(config);
        // Parity harness: read once with the direct-to-block path (default) and once with it forced
        // off, and assert the two agree row-for-row. For modes that are not eligible for the
        // direct path (bracket multi-values, escaped) both arms use the same house/Jackson tokenizer
        // and the comparison is trivially true, but the golden assertEquals in each test still pins
        // behavior.
        // The direct arm is read first so a test using assertThrows still observes the direct path's
        // exception.
        List<List<Object>> direct = drain(configured.withDirectBlockEnabled(true), projection, batchSize, policy, content);
        List<List<Object>> jackson = drain(configured.withDirectBlockEnabled(false), projection, batchSize, policy, content);
        assertEquals("direct-block output diverged from the Jackson baseline", jackson, direct);
        return direct;
    }

    /**
     * The DECLARED-provenance twin of {@link #read(boolean, Map, String)}: the file's own schema is read back
     * through {@code metadata} and pinned as a user declaration, which is what a dataset registered with
     * explicit mappings produces. Both arms are compared as usual. Needed wherever the expected value is the
     * empty string, which only a declared {@code keyword}/{@code text} column produces for a blank cell.
     */
    private List<List<Object>> readDeclared(boolean tsv, Map<String, Object> config, String content) throws IOException {
        CsvFormatReader configured = config.isEmpty() ? baseReader(tsv) : (CsvFormatReader) baseReader(tsv).withConfig(config);
        List<List<Object>> direct = drainDeclared(configured.withDirectBlockEnabled(true), content);
        List<List<Object>> jackson = drainDeclared(configured.withDirectBlockEnabled(false), content);
        assertEquals("direct-block output diverged from the Jackson baseline", jackson, direct);
        return direct;
    }

    private List<List<Object>> drainDeclared(CsvFormatReader reader, String content) throws IOException {
        StorageObject object = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(1024)
            .errorPolicy(ErrorPolicy.STRICT)
            .firstSplit(true)
            .recordAligned(true)
            .readSchema(reader.metadata(object).schema())
            .build();
        return collect(reader.withDeclaredProvenanceBinding(true), object, ctx);
    }

    private List<List<Object>> drain(CsvFormatReader reader, List<String> projection, int batchSize, ErrorPolicy policy, String content)
        throws IOException {
        StorageObject object = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(projection).batchSize(batchSize).errorPolicy(policy).build();
        return collect(reader, object, ctx);
    }

    private List<List<Object>> collect(CsvFormatReader reader, StorageObject object, FormatReadContext ctx) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(object, ctx)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> r = new ArrayList<>(page.getBlockCount());
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            r.add(valueAt(page.getBlock(b), p));
                        }
                        rows.add(r);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return rows;
    }

    private static Object valueAt(Block block, int p) {
        if (block.isNull(p)) {
            return null;
        }
        int first = block.getFirstValueIndex(p);
        return switch (block.elementType()) {
            case LONG -> ((LongBlock) block).getLong(first);
            case INT -> ((IntBlock) block).getInt(first);
            case DOUBLE -> ((DoubleBlock) block).getDouble(first);
            case BOOLEAN -> ((BooleanBlock) block).getBoolean(first);
            case BYTES_REF -> ((BytesRefBlock) block).getBytesRef(first, new BytesRef());
            default -> throw new AssertionError("unexpected element type: " + block.elementType());
        };
    }

    private static List<Object> row(Object... values) {
        List<Object> r = new ArrayList<>(values.length);
        for (Object v : values) {
            r.add(v);
        }
        return r;
    }

    private static BytesRef br(String s) {
        return new BytesRef(s);
    }

    private static BytesRef ip(String s) {
        return new BytesRef(InetAddressPoint.encode(InetAddresses.forString(s)));
    }

    private record InMemoryStorageObject(byte[] bytes) implements StorageObject {
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(bytes);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(bytes, Math.toIntExact(position), Math.toIntExact(length));
        }

        @Override
        public long length() {
            return bytes.length;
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
            return StoragePath.of("mem://host/csv-direct-block-parity-tests");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return AbstractTestStorageObject.NOOP;
        }
    }
}
