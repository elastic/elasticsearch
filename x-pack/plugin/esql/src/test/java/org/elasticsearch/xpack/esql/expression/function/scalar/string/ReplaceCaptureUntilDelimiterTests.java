/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end and white-box tests for {@link ReplaceCaptureUntilDelimiter}, the idiom-detected byte-scan
 * fast path for {@link Replace} (see that class's javadoc). End-to-end tests come first since they're
 * more readily understood; the white-box tests further down exercise {@link ReplaceCaptureUntilDelimiter}'s
 * internals directly.
 */
public class ReplaceCaptureUntilDelimiterTests extends ComputeTestCase {

    // The line terminators recognized by java.util.regex.Pattern's default (non-UNIX_LINES) mode.
    private static final String[] LINE_TERMINATORS = { "\n", "\r", "\u0085", "\u2028", "\u2029" };

    private static final String URL_REGEX = "^https?://(?:www\\.)?([^/]+)/.*$";
    // Two independent optional prefix segments: scheme and www. can each be present or absent.
    private static final String URL_OPTIONAL_SCHEME_REGEX = "^(?:https://)?(?:www\\.)?([^/]+)/.*$";

    private record CommonPatternCase(String regex, String newStr, String input, String expected, String description) {}

    /**
     * Common real-world patterns of the recipe: a fixed (possibly-optional) literal prefix, one capture
     * up to the first occurrence of a single-byte delimiter, and anything after. Shared by the
     * evaluator-selection test below and the direct fast-path-vs-real-regex-engine differential test.
     */
    private static List<CommonPatternCase> commonPatternCases() {
        // tag::noformat
        return List.of(
            new CommonPatternCase(URL_REGEX,                        "$1",     "http://example.com/a",        "example.com",
                "URL host, http(s) + optional www."),
            new CommonPatternCase(URL_REGEX,                        "$1",     "https://www.example.com/x/y", "example.com",
                "URL host, with www. prefix present"),
            new CommonPatternCase(URL_REGEX,                        "$1",     "https://wwwexample.com/x/y",  "wwwexample.com",
                "URL hostname with www prefix"),
            new CommonPatternCase(URL_REGEX,                        "$1",     "https://example.com/",        "example.com",
                "URL host, bare trailing slash"),
            new CommonPatternCase(URL_OPTIONAL_SCHEME_REGEX,        "$1",     "https://www.example.com/x",   "example.com",
                "URL host, scheme and www. both present"),
            new CommonPatternCase(URL_OPTIONAL_SCHEME_REGEX,        "$1",     "example.com/x",               "example.com",
                "URL host, scheme and www. both omitted"),
            new CommonPatternCase("^([^@]+)@.*$",                   "$1",     "alice@example.com",           "alice",
                "email username"),
            new CommonPatternCase("^([^=]+)=.*$",                   "$1",     "retries=3",                   "retries",
                "key from a key=value pair"),
            new CommonPatternCase("^([^,]+),.*$",                   "$1",     "a,b,c",                       "a",
                "first CSV field"),
            new CommonPatternCase("^([^\\.]+)\\..*$",               "$1.bak", "archive.tar.gz",              "archive.bak",
                "base filename, literal suffix"),
            new CommonPatternCase("^JSESSIONID=([^;]+);.*$",        "sid=$1!", "JSESSIONID=abc123; Path=/",  "sid=abc123!",
                "cookie value with literal prefix and suffix"),
            new CommonPatternCase("^/api/v1/(?:beta/)?([^/]+)/.*$", "$1",     "/api/v1/beta/svc/x",          "svc",
                "path segment, skips optional version prefix"),
            new CommonPatternCase("^(?:https://)([^/]+)/.*$",       "$1",     "https://example.com/x",       "example.com",
                "required (non-optional) (?:...) prefix segment"),
            new CommonPatternCase("^Mozilla/5\\.0 \\(([^;]+);.*$",  "$1",     "Mozilla/5.0 (X11; Linux)",    "X11",
                "user-agent token inside parens"),
            new CommonPatternCase("\\A([^/]+)/.*$",                 "$1",     "host/path-tail",              "host",
                "\\A start anchor instead of ^"),
            new CommonPatternCase("^\\Qapi.v1.\\E([^/]+)/.*$",      "$1",     "api.v1.svc/tail",             "svc",
                "\\Q...\\E quoted literal prefix containing dots"),
            new CommonPatternCase("^\\Q\\E([^/]+)/.*$",             "$1",     "host/tail",                   "host",
                "empty \\Q\\E section, equivalent to no prefix"),
            new CommonPatternCase("^\uD83D\uDE00([^/]+)/.*$",       "$1",     "\uD83D\uDE00host/tail",       "host",
                "supplementary-plane literal (surrogate pair) prefix char"),
            new CommonPatternCase("^([^/]+?)/.*$",                  "$1",     "hostname/tail",               "hostname",
                "lazy quantifier on the capture group"),
            new CommonPatternCase("^a?b?c?d?([^/]+)/.*$",           "$1",     "abcdhost/tail",               "host",
                "four independent optional prefix segments, the maximum supported")
        );
        // end::noformat
    }

    public void testExtractsCommonPatterns() {
        for (CommonPatternCase c : commonPatternCases()) {
            forEachTailAnchoring(
                c.regex(),
                regex -> assertThat(c.description(), processConstantRegexAndNewStr(c.input(), regex, c.newStr()), equalTo(c.expected()))
            );
        }

        // No match cases -- REPLACE returns the input unchanged, exactly like the regex path.
        forEachTailAnchoring(URL_REGEX, regex -> {
            assertThat(processConstantRegexAndNewStr("ftp://example.com/a", regex, "$1"), equalTo("ftp://example.com/a"));
            assertThat(processConstantRegexAndNewStr("http://example.com", regex, "$1"), equalTo("http://example.com"));
            assertThat(processConstantRegexAndNewStr("http:///x", regex, "$1"), equalTo("http:///x"));
            assertThat(processConstantRegexAndNewStr("", regex, "$1"), equalTo(""));
        });
    }

    public void testProcessReturnsNullForNullInput() {
        ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(Pattern.compile(URL_REGEX), new BytesRef("$1"));
        assertNotNull(idiom);
        assertNull(ReplaceCaptureUntilDelimiter.process(null, idiom));
    }

    /**
     * Checks that the byte-scan fast path produces the same result as the real regex engine, for each of
     * {@link #commonPatternCases}, by calling {@link ReplaceCaptureUntilDelimiter#process} and
     * {@link Replace#safeReplace} directly and comparing their output.
     */
    public void testFastPathAgreesWithRealRegexEngineForCommonPatterns() {
        for (CommonPatternCase c : commonPatternCases()) {
            Pattern pattern = Pattern.compile(c.regex());
            BytesRef newStrRef = new BytesRef(c.newStr());
            ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
            assertNotNull(c.description(), idiom);
            BytesRef input = new BytesRef(c.input());
            BytesRef groundTruth = Replace.safeReplace(input, pattern, newStrRef);
            assertThat(c.description(), ReplaceCaptureUntilDelimiter.process(input, idiom), equalTo(groundTruth));
        }
    }

    /**
     * Checks that the byte-scan fast path produces the same result as the real regex engine, for many
     * random inputs against several representative idiom shapes, by calling
     * {@link ReplaceCaptureUntilDelimiter#process} and {@link Replace#safeReplace} directly and comparing
     * their output.
     */
    public void testFastPathAgreesWithRealRegexEngineOnRandomInput() {
        record Shape(String regex, int flags, String newStr, Supplier<String> randomInput) {
            Shape(String regex, String newStr, Supplier<String> randomInput) {
                this(regex, 0, newStr, randomInput);
            }
        }
        List<Shape> shapes = List.of(
            new Shape(URL_REGEX, "$1", ReplaceCaptureUntilDelimiterTests::randomUrlInput),
            new Shape("^([^,]+),.*$", "name=$1!", ReplaceCaptureUntilDelimiterTests::randomLiteralAroundGroupInput),
            // Multiple independent optional prefix segments, which can require backtracking across more
            // than one at once.
            new Shape("^(?:a)?(?:b)?(?:c)?([^/]+)/.*$", "$1", ReplaceCaptureUntilDelimiterTests::randomMultiOptionalPrefixInput),
            // DOTALL enabled: embedded newlines must still match correctly.
            new Shape("^([^/]+)/.*$", Pattern.DOTALL, "$1", ReplaceCaptureUntilDelimiterTests::randomHostSlashTailInput),
            // No trailing $ anchor.
            new Shape("^([^/]+)/.*", "$1", ReplaceCaptureUntilDelimiterTests::randomHostSlashTailInput)
        );
        int iterationsPerShape = atLeast(200);
        for (Shape shape : shapes) {
            Pattern pattern = Pattern.compile(shape.regex(), shape.flags());
            BytesRef newStrRef = new BytesRef(shape.newStr());
            ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
            assertNotNull(shape.regex(), idiom);
            for (int i = 0; i < iterationsPerShape; i++) {
                BytesRef input = new BytesRef(shape.randomInput().get());
                BytesRef groundTruth = Replace.safeReplace(input, pattern, newStrRef);
                assertThat(
                    shape.regex() + " / " + input.utf8ToString(),
                    ReplaceCaptureUntilDelimiter.process(input, idiom),
                    equalTo(groundTruth)
                );
            }
        }
    }

    private static String randomUrlInput() {
        // Includes schemes the regex doesn't match, for a no-match case too.
        String scheme = randomFrom("http", "https", "ftp", "ftps");
        String www = randomBoolean() ? "www." : "";
        // Occasionally empty, so an empty host right after "www." forces backtracking (see
        // testBacktracksOptionalPrefix).
        String host = randomBoolean() ? "" : randomAlphaOfLengthBetween(1, 12);
        // Occasionally omit the delimiter, for a no-match case too.
        return randomBoolean() ? scheme + "://" + www + host + "/" + randomTailContent() : scheme + "://" + www + host;
    }

    private static String randomMultiOptionalPrefixInput() {
        String prefix = "";
        for (String segment : new String[] { "a", "b", "c" }) {
            if (randomBoolean()) {
                prefix += segment;
            }
        }
        // Occasionally empty, so an empty host forces backtracking across more than one optional segment.
        String host = randomBoolean() ? "" : randomAlphaOfLengthBetween(1, 12);
        // Occasionally omit the delimiter, for a no-match case too.
        return randomBoolean() ? prefix + host + "/" + randomTailContent() : prefix + host;
    }

    private static String randomHostSlashTailInput() {
        String host = randomBoolean() ? "" : randomAlphaOfLengthBetween(1, 12);
        // Occasionally omit the delimiter, for a no-match case too.
        return randomBoolean() ? host + "/" + randomTailContent() : host;
    }

    private static String randomLiteralAroundGroupInput() {
        String body = randomAlphaOfLengthBetween(0, 12);
        // Occasionally omit the delimiter, for a no-match case too.
        return randomBoolean() ? body + "," + randomTailContent() : body;
    }

    /** Random tail content that occasionally embeds a line terminator, to exercise that fallback too. */
    private static String randomTailContent() {
        String base = randomAlphaOfLengthBetween(0, 20);
        if (rarely()) {
            int pos = randomIntBetween(0, base.length());
            base = base.substring(0, pos) + randomFrom(LINE_TERMINATORS) + base.substring(pos);
        }
        return base;
    }

    /**
     * A required literal immediately after an optional one, where the two share bytes, so the greedy
     * pass's consumption of the optional segment can shift the required check to a position where it no
     * longer matches -- even though skipping the optional segment lets it match. E.g. greedily consuming
     * "(?:xy)?" from "xyzhost" leaves "zhost", which the required "xyz" can't match, though skipping "xy"
     * lets "xyz" match directly.
     */
    public void testRequiredLiteralAfterOverlappingOptionalPrefix() {
        forEachTailAnchoring("^(?:xy)?xyz([^/]+)/.*$", regex -> {
            assertThat(processConstantRegexAndNewStr("xyzhost/tail", regex, "$1"), equalTo("host"));
            // The optional segment genuinely present: greedy consumption is correct here, no backtrack.
            assertThat(processConstantRegexAndNewStr("xyxyzhost/tail", regex, "$1"), equalTo("host"));
            // Neither the optional nor a bare "xyz" present at all -- genuinely no match.
            assertThat(processConstantRegexAndNewStr("nomatch/tail", regex, "$1"), equalTo("nomatch/tail"));
        });
        // Same idiom, but with multiple independent optional segments before the overlapping required one.
        forEachTailAnchoring("^(?:a)?(?:xy)?xyz([^/]+)/.*$", regex -> {
            assertThat(processConstantRegexAndNewStr("axyzhost/tail", regex, "$1"), equalTo("host"));
            assertThat(processConstantRegexAndNewStr("xyzhost/tail", regex, "$1"), equalTo("host"));
            assertThat(processConstantRegexAndNewStr("axyxyzhost/tail", regex, "$1"), equalTo("host"));
        });
    }

    /**
     * Randomized differential test for the same overlap class as
     * {@link #testRequiredLiteralAfterOverlappingOptionalPrefix}: random optional-then-required literal
     * prefixes built so the required literal's bytes can overlap with the optional one, cross-checked
     * against the real regex engine on random inputs that may or may not include the optional segment.
     */
    public void testFastPathAgreesWithRealRegexEngineOnOverlappingRequiredAfterOptionalPrefix() {
        String[] optionalLiterals = { "xy", "ab", "a", "xx" };
        String[] requiredLiterals = { "xyz", "abc", "aa", "xxy" };
        for (String opt : optionalLiterals) {
            for (String req : requiredLiterals) {
                String regex = "^(?:" + opt + ")?" + req + "([^/]+)/.*$";
                Pattern pattern = Pattern.compile(regex);
                BytesRef newStrRef = new BytesRef("$1");
                ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
                assertNotNull(regex, idiom);
                for (int i = 0; i < 50; i++) {
                    boolean includeOptional = randomBoolean();
                    String host = randomBoolean() ? "" : randomAlphaOfLengthBetween(1, 8);
                    String prefix = (includeOptional ? opt : "") + req;
                    String input = randomBoolean() ? prefix + host + "/" + randomTailContent() : prefix + host;
                    BytesRef inputRef = new BytesRef(input);
                    BytesRef groundTruth = Replace.safeReplace(inputRef, pattern, newStrRef);
                    assertThat(regex + " / " + input, ReplaceCaptureUntilDelimiter.process(inputRef, idiom), equalTo(groundTruth));
                }
            }
        }
    }

    /**
     * Grammar-based differential fuzzer: builds random sequences of required/optional literal prefix
     * segments (not just the one overlap shape in {@link #testRequiredLiteralAfterOverlappingOptionalPrefix}),
     * so any part can be required or optional in any position, and their literal content can overlap in
     * either direction. Cross-checks against the real regex engine on inputs built by independently
     * including or excluding each segment's literal (even a "required" one -- to also exercise genuine
     * no-match cases), so a required segment can legitimately be absent from the input.
     */
    public void testFastPathAgreesWithRealRegexEngineOnRandomPrefixStructures() {
        String[] alphabet = { "a", "b", "ab", "ba", "aa" };
        int iterations = atLeast(100);
        for (int iter = 0; iter < iterations; iter++) {
            int numParts = randomIntBetween(1, 4);
            record Part(String literal, boolean optional) {}
            List<Part> partsSpec = new ArrayList<>();
            int numOptional = 0;
            for (int p = 0; p < numParts; p++) {
                boolean optional = numOptional < 4 && randomBoolean();
                if (optional) {
                    numOptional++;
                }
                partsSpec.add(new Part(randomFrom(alphabet), optional));
            }
            StringBuilder regexBuilder = new StringBuilder("^");
            for (Part part : partsSpec) {
                if (part.optional()) {
                    regexBuilder.append("(?:").append(part.literal()).append(")?");
                } else {
                    regexBuilder.append(part.literal());
                }
            }
            regexBuilder.append("([^/]+)/.*$");
            String regex = regexBuilder.toString();
            Pattern pattern = Pattern.compile(regex);
            BytesRef newStrRef = new BytesRef("$1");
            ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
            assertNotNull(regex, idiom);

            for (int i = 0; i < 30; i++) {
                StringBuilder inputBuilder = new StringBuilder();
                for (Part part : partsSpec) {
                    // Independently include/exclude every segment's literal, required or not, so some
                    // inputs are genuine no-match cases and others test backtracking across combinations.
                    if (randomBoolean()) {
                        inputBuilder.append(part.literal());
                    }
                }
                String host = randomBoolean() ? "" : randomAlphaOfLengthBetween(0, 6);
                inputBuilder.append(host);
                if (randomBoolean()) {
                    inputBuilder.append('/').append(randomTailContent());
                }
                BytesRef inputRef = new BytesRef(inputBuilder.toString());
                BytesRef groundTruth = Replace.safeReplace(inputRef, pattern, newStrRef);
                assertThat(regex + " / " + inputBuilder, ReplaceCaptureUntilDelimiter.process(inputRef, idiom), equalTo(groundTruth));
            }
        }
    }

    /**
     * A prefix literal of up to eight bytes is compared with one wide load that may read past the literal, and past
     * the row, within the backing array. It must still agree with a plain byte comparison for every literal length,
     * for a literal that sits right at the end of the array (no room for a wide load), at a non-zero offset, and when
     * the bytes around the match differ.
     */
    public void testPrefixPartMatchesAtAgreesWithByteComparison() {
        for (int litLen = 1; litLen <= 10; litLen++) {
            byte[] literal = randomByteArrayOfLength(litLen);
            ReplaceCaptureUntilDelimiter.Idiom.PrefixPart part = new ReplaceCaptureUntilDelimiter.Idiom.PrefixPart(
                literal,
                randomBoolean()
            );
            for (int iter = 0; iter < 50; iter++) {
                int before = randomIntBetween(0, 12);
                int after = randomIntBetween(0, 12);
                byte[] array = randomByteArrayOfLength(before + litLen + after);
                System.arraycopy(literal, 0, array, before, litLen);
                int off = randomIntBetween(0, before);
                int pos = before - off;
                assertTrue("exact match, litLen=" + litLen, part.matchesAt(array, off, pos));

                int flip = randomIntBetween(0, litLen - 1);
                array[before + flip] ^= (byte) randomIntBetween(1, 255);
                assertFalse("mismatch at " + flip + ", litLen=" + litLen, part.matchesAt(array, off, pos));
            }
        }
    }

    /**
     * A row is a view into a larger page, so the bytes just past its end can complete a prefix literal that the row
     * itself only partly contains. They must not count.
     */
    public void testPrefixLiteralCannotBeCompletedByBytesPastTheRow() {
        Pattern pattern = Pattern.compile(URL_REGEX);
        BytesRef newStrRef = new BytesRef("$1");
        ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
        assertNotNull(idiom);
        BytesRef page = new BytesRef("http://www.host/x");
        for (int rowLen = 0; rowLen < page.length; rowLen++) {
            BytesRef row = new BytesRef(page.bytes, page.offset, rowLen);
            BytesRef expected = Replace.safeReplace(new BytesRef(row.utf8ToString()), pattern, newStrRef);
            assertThat("rowLen=" + rowLen, ReplaceCaptureUntilDelimiter.process(row, idiom), equalTo(expected));
        }
    }

    /**
     * Differential test over prefix literals of 1 to about 30 bytes, built from ASCII and multi-byte UTF-8 characters,
     * so that literals fall on both sides of the eight-byte limit of the wide-load comparison. Each row is a view
     * into a larger array whose surrounding bytes are filled with the literal's own bytes, the likeliest bytes to
     * wrongly complete a partial match. The result must agree with the real regex engine.
     */
    public void testFastPathAgreesWithRealRegexEngineOnLongAndNonAsciiPrefixLiterals() {
        String[] alphabet = { "a", "b", "\u00e9", "\u65e5", "\uD83D\uDE00" };
        int iterations = atLeast(200);
        for (int iter = 0; iter < iterations; iter++) {
            String optional = randomLiteral(alphabet, 1, 6);
            String required = randomLiteral(alphabet, 1, 8);
            boolean optionalFirst = randomBoolean();
            String regex = "^" + (optionalFirst ? "(?:" + optional + ")?" + required : required + "(?:" + optional + ")?") + "([^/]+)/.*$";
            Pattern pattern = Pattern.compile(regex);
            BytesRef newStrRef = new BytesRef("$1");
            ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
            assertNotNull(regex, idiom);

            for (int i = 0; i < 30; i++) {
                StringBuilder input = new StringBuilder();
                for (String literal : optionalFirst ? new String[] { optional, required } : new String[] { required, optional }) {
                    // Mostly include each literal, so some rows match, but not always so that some are genuine misses.
                    if (randomInt(9) > 0) {
                        input.append(literal);
                    }
                    if (randomInt(9) == 0) {
                        input.append(randomFrom(alphabet));
                    }
                }
                input.append(randomBoolean() ? "" : randomLiteral(alphabet, 1, 4));
                if (randomBoolean()) {
                    input.append('/').append(randomTailContent());
                }
                byte[] raw = input.toString().getBytes(UTF_8);
                byte[] garbage = required.getBytes(UTF_8);
                int before = randomIntBetween(0, 10);
                int after = randomIntBetween(0, 10);
                byte[] backing = new byte[before + raw.length + after];
                for (int k = 0; k < backing.length; k++) {
                    backing[k] = garbage[k % garbage.length];
                }
                System.arraycopy(raw, 0, backing, before, raw.length);

                BytesRef expected = Replace.safeReplace(new BytesRef(input.toString()), pattern, newStrRef);
                BytesRef actual = ReplaceCaptureUntilDelimiter.process(new BytesRef(backing, before, raw.length), idiom);
                assertThat(regex + " / " + input, actual.utf8ToString(), equalTo(expected.utf8ToString()));
            }
        }
    }

    /**
     * The wide-load comparison can only be used when eight bytes are readable from the start of a literal, which is
     * not the case near the end of a storage page, and a row that crosses a page boundary is copied out rather than
     * viewed in place. Placing a URL row so that it starts at every distance from 0 to 20 bytes before the end of
     * the first page, and then a stream of rows of varying length across several pages, exercises both situations
     * through the real evaluator.
     */
    public void testEvaluatorAgreesWithRegexEngineAcrossStoragePageBoundaries() {
        String[] urls = { "http://www.example.com/path", "https://example.org/", "http://a/x", "https://www.b.net/q?z=1" };
        for (int distanceFromPageEnd = 0; distanceFromPageEnd <= 20; distanceFromPageEnd++) {
            for (String url : urls) {
                List<String> inputs = new ArrayList<>();
                inputs.add("x".repeat(PageCacheRecycler.PAGE_SIZE_IN_BYTES - distanceFromPageEnd));
                inputs.add(url);
                inputs.add(url);
                assertEvaluatorAgreesWithRegexEngine(inputs);
            }
        }

        List<String> inputs = new ArrayList<>();
        int totalBytes = 0;
        while (totalBytes < 4 * PageCacheRecycler.PAGE_SIZE_IN_BYTES) {
            String input = randomUrlInput();
            inputs.add(input);
            totalBytes += input.getBytes(UTF_8).length;
        }
        assertEvaluatorAgreesWithRegexEngine(inputs);
    }

    private void assertEvaluatorAgreesWithRegexEngine(List<String> inputs) {
        Pattern pattern = Pattern.compile(URL_REGEX);
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(inputs.size())) {
            for (String input : inputs) {
                builder.appendBytesRef(new BytesRef(input));
            }
            try (
                BytesRefBlock block = builder.build().asBlock();
                var eval = constantRegexAndNewStrEvaluator(URL_REGEX, "$1").get(driverContext());
                Block output = eval.eval(new Page(block))
            ) {
                assertThat(eval.toString(), containsString("idiom=true"));
                for (int i = 0; i < inputs.size(); i++) {
                    BytesRef expected = Replace.safeReplace(new BytesRef(inputs.get(i)), pattern, new BytesRef("$1"));
                    assertThat(
                        "row " + i,
                        ((BytesRef) BlockUtils.toJavaObject(output, i)).utf8ToString(),
                        equalTo(expected.utf8ToString())
                    );
                }
            }
        }
    }

    private static String randomLiteral(String[] alphabet, int minChars, int maxChars) {
        StringBuilder sb = new StringBuilder();
        int chars = randomIntBetween(minChars, maxChars);
        for (int i = 0; i < chars; i++) {
            sb.append(randomFrom(alphabet));
        }
        return sb.toString();
    }

    /**
     * A row with no delimiter after the prefix, like {@code http://host}, has no match whatever combination of the
     * optional segments is tried, so it is returned unchanged without trying them. The delimiter byte {@code /} is
     * itself part of the required {@code ://} literal here, which must not be mistaken for the delimiter of the capture.
     */
    public void testRowWithoutDelimiterAfterPrefixIsReturnedUnchanged() {
        Pattern pattern = Pattern.compile(URL_REGEX);
        BytesRef newStrRef = new BytesRef("$1");
        ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
        assertNotNull(idiom);
        assertThat(idiom.minCaptureStart(), equalTo("http".length() + "://".length()));
        for (String input : List.of(
            "http://host",
            "https://host",
            "http://www.host",
            "https://www.",
            "http://",
            "http://www.",
            "http:///",
            "http://www./",
            "http://www.host/x"
        )) {
            BytesRef in = new BytesRef(input);
            assertThat(input, ReplaceCaptureUntilDelimiter.process(in, idiom), equalTo(Replace.safeReplace(in, pattern, newStrRef)));
        }
        BytesRef noPath = new BytesRef("http://host");
        assertSame(noPath, ReplaceCaptureUntilDelimiter.process(noPath, idiom));
    }

    /**
     * As {@link #testFastPathAgreesWithRealRegexEngineOnRandomPrefixStructures}, but the prefix literals contain the
     * delimiter itself, so a delimiter byte can sit inside a prefix segment that one combination of the optional
     * segments consumes and another does not.
     */
    public void testFastPathAgreesWithRealRegexEngineWhenPrefixLiteralsContainTheDelimiter() {
        String[] alphabet = { "a/", "/a", "//", "a", "/" };
        int iterations = atLeast(100);
        for (int iter = 0; iter < iterations; iter++) {
            int numParts = randomIntBetween(1, 4);
            record Part(String literal, boolean optional) {}
            List<Part> partsSpec = new ArrayList<>();
            int numOptional = 0;
            for (int p = 0; p < numParts; p++) {
                boolean optional = numOptional < 4 && randomBoolean();
                if (optional) {
                    numOptional++;
                }
                partsSpec.add(new Part(randomFrom(alphabet), optional));
            }
            StringBuilder regexBuilder = new StringBuilder("^");
            for (Part part : partsSpec) {
                String literal = part.literal().replace("/", "\\/");
                regexBuilder.append(part.optional() ? "(?:" + literal + ")?" : literal);
            }
            regexBuilder.append("([^/]+)/.*$");
            String regex = regexBuilder.toString();
            Pattern pattern = Pattern.compile(regex);
            BytesRef newStrRef = new BytesRef("$1");
            ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStrRef);
            assertNotNull(regex, idiom);

            for (int i = 0; i < 50; i++) {
                StringBuilder inputBuilder = new StringBuilder();
                for (Part part : partsSpec) {
                    if (randomBoolean()) {
                        inputBuilder.append(part.literal());
                    }
                }
                inputBuilder.append(randomBoolean() ? "" : randomAlphaOfLengthBetween(0, 4));
                if (randomBoolean()) {
                    inputBuilder.append('/').append(randomAlphaOfLengthBetween(0, 4));
                }
                BytesRef inputRef = new BytesRef(inputBuilder.toString());
                BytesRef groundTruth = Replace.safeReplace(inputRef, pattern, newStrRef);
                assertThat(regex + " / " + inputBuilder, ReplaceCaptureUntilDelimiter.process(inputRef, idiom), equalTo(groundTruth));
            }
        }
    }

    public void testBacktracksOptionalPrefix() {
        // Greedily consuming the optional "www." would leave an empty capture ("www./x" -> host starts
        // right at the delimiter), which isn't a valid match; the real regex backtracks to capture
        // "www." itself instead.
        forEachTailAnchoring("^(?:www\\.)?([^/]+)/.*$", regex -> {
            assertThat(processConstantRegexAndNewStr("www./x", regex, "$1"), equalTo("www."));
            assertThat(processConstantRegexAndNewStr("www.example.com/x", regex, "$1"), equalTo("example.com"));
            // Same backtracked match, but with a literal prefix and suffix around $1 too.
            assertThat(processConstantRegexAndNewStr("www./x", regex, "host=$1!"), equalTo("host=www.!"));
        });
    }

    public void testLiteralAroundGroup() {
        forEachTailAnchoring("^([^,]+),.*$", regex -> {
            assertThat(processConstantRegexAndNewStr("alice,30,nyc", regex, "name=$1!"), equalTo("name=alice!"));
            assertThat(processConstantRegexAndNewStr("chris,dub", regex, "name=$1"), equalTo("name=chris"));
            assertThat(processConstantRegexAndNewStr("bob,50", regex, "$1!"), equalTo("bob!"));
            assertThat(processConstantRegexAndNewStr("no-comma-here", regex, "name=$1!"), equalTo("no-comma-here"));
            assertThat(processConstantRegexAndNewStr("chris", regex, "name=!!!$1!!!"), equalTo("chris"));
        });
    }

    public void testUnicodeCapturedContent() {
        // Only the literal prefix/delimiter must be ASCII -- the captured segment itself can be
        // arbitrary UTF-8 (including multi-byte and surrogate-pair code points).
        forEachTailAnchoring("^([^/]+)/.*$", regex -> {
            assertThat(processConstantRegexAndNewStr("caf\u00e9/x", regex, "$1"), equalTo("caf\u00e9"));
            assertThat(processConstantRegexAndNewStr("caf\u00e9/", regex, "$1"), equalTo("caf\u00e9"));
            // No delimiter present -- not a capture case at all, just the no-match passthrough
            assertThat(processConstantRegexAndNewStr("caf\u00e9", regex, "$1"), equalTo("caf\u00e9"));
            assertThat(processConstantRegexAndNewStr("a\ud83d\udc05b/x", regex, "$1"), equalTo("a\ud83d\udc05b"));
            // 3-byte BMP code points (CJK).
            assertThat(processConstantRegexAndNewStr("\u4e0a\u6d77/x", regex, "$1"), equalTo("\u4e0a\u6d77"));
            // 2-byte BMP code points, right-to-left script (Hebrew).
            assertThat(processConstantRegexAndNewStr("\u05e9\u05dc\u05d5\u05dd/x", regex, "$1"), equalTo("\u05e9\u05dc\u05d5\u05dd"));
            // Decomposed (NFD) grapheme cluster -- a base letter followed by a combining diacritic,
            // i.e. two separate code points forming what looks like one character.
            assertThat(processConstantRegexAndNewStr("cafe\u0301/x", regex, "$1"), equalTo("cafe\u0301"));
            // Multiple adjacent surrogate pairs (two 4-byte code points back to back).
            assertThat(processConstantRegexAndNewStr("\ud83d\udc05\ud83d\udc06/x", regex, "$1"), equalTo("\ud83d\udc05\ud83d\udc06"));
            // ZWJ emoji sequence -- mixes 4-byte emoji code points with a 3-byte zero-width joiner
            // within a single captured grapheme cluster (family: man + ZWJ + woman + ZWJ + girl).
            assertThat(
                processConstantRegexAndNewStr("\ud83d\udc68\u200d\ud83d\udc69\u200d\ud83d\udc67/x", regex, "$1"),
                equalTo("\ud83d\udc68\u200d\ud83d\udc69\u200d\ud83d\udc67")
            );
        });
    }

    public void testFallsBackOnEmbeddedNewline() {
        // `.*$` (no DOTALL) can't cross an embedded, non-trailing newline
        final String regex = "^([^/]+)/.*$";
        final String withEmbeddedNewline = "host/pa\nth-tail";
        // A newline embedded in the *captured* segment itself (before the delimiter)
        final String newlineInCapturedSegment = "ho\nst/path-tail";
        forEachTailAnchoring(regex, r -> {
            for (String input : List.of(withEmbeddedNewline, newlineInCapturedSegment)) {
                assertThat(processConstantRegexAndNewStr(input, r, "$1"), equalTo(input.replaceAll(r, "$1")));
            }
        });

        // With DOTALL enabled.
        Pattern dotAllPattern = Pattern.compile(regex, Pattern.DOTALL);
        BytesRef dotAllNewStr = new BytesRef("$1");
        ReplaceCaptureUntilDelimiter.Idiom dotAllIdiom = ReplaceCaptureUntilDelimiter.extract(dotAllPattern, dotAllNewStr);
        assertNotNull(dotAllIdiom);
        BytesRef dotAllInput = new BytesRef(withEmbeddedNewline);
        assertThat(
            ReplaceCaptureUntilDelimiter.process(dotAllInput, dotAllIdiom),
            equalTo(Replace.safeReplace(dotAllInput, dotAllPattern, dotAllNewStr))
        );
    }

    public void testLineTerminatorScanWordBoundaries() {
        // Every line terminator, at every position and tail length, cross-checked against Java's own regex.
        final String regex = "^([^/]+)/.*$";
        final String newStr = "$1";
        for (String term : LINE_TERMINATORS) {
            for (int tailLen = 1; tailLen <= 20; tailLen++) {
                for (int pos = 0; pos < tailLen; pos++) {
                    StringBuilder tail = new StringBuilder();
                    for (int i = 0; i < tailLen; i++) {
                        tail.append(i == pos ? term : "x");
                    }
                    String input = "host/" + tail;
                    String expected = input.replaceAll(regex, newStr);
                    assertThat(
                        "term=U+" + Integer.toHexString(term.codePointAt(0)) + " tailLen=" + tailLen + " pos=" + pos,
                        processConstantRegexAndNewStr(input, regex, newStr),
                        equalTo(expected)
                    );
                }
            }
        }
        // No terminator at all, at every length -- must not false-positive.
        for (int tailLen = 0; tailLen <= 20; tailLen++) {
            String input = "host/" + "x".repeat(tailLen);
            assertThat("tailLen=" + tailLen, processConstantRegexAndNewStr(input, regex, newStr), equalTo("host"));
        }
    }

    /**
     * Many-row pages, large enough to span several storage pages, with a line terminator (or just an unrelated
     * byte that shares a terminator's UTF-8 lead byte) placed in one random row of some of them. The page-wide
     * proof must never hold when a row really has a terminator, must always hold when no row has even a lead byte,
     * and, whether or not it holds, every row must still agree with the real regex engine.
     */
    public void testMultiRowPagesAgreeWithRegexEngine() {
        final Pattern pattern = Pattern.compile(URL_REGEX);
        for (int iter = 0; iter < 30; iter++) {
            // At least two rows: a single row builds a constant vector, for which the proof is deliberately never given.
            int rows = randomIntBetween(2, 400);
            int oddRow = randomIntBetween(0, rows - 1);
            // A real terminator, a lookalike lead byte (em-dash: E2 80 94), or nothing.
            String odd = randomFrom("", "\n", "\r", "\u0085", "\u2028", "\u2029", "\u2014", "\u00ab");
            List<String> inputs = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                StringBuilder sb = new StringBuilder(randomBoolean() ? "https://" : "http://");
                sb.append(randomBoolean() ? "www." : "").append(randomAlphaOfLengthBetween(1, 12));
                if (randomInt(9) > 0) {
                    sb.append('/').append(randomAlphaOfLengthBetween(0, randomBoolean() ? 20 : 300));
                }
                if (i == oddRow) {
                    sb.insert(randomIntBetween(0, sb.length()), odd);
                }
                inputs.add(sb.toString());
            }
            boolean anyLeadByte = false;
            boolean realTerminator = odd.equals("\n")
                || odd.equals("\r")
                || odd.equals("\u0085")
                || odd.equals("\u2028")
                || odd.equals("\u2029");
            try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(rows)) {
                for (String input : inputs) {
                    BytesRef ref = new BytesRef(input);
                    for (int b = 0; b < ref.length; b++) {
                        byte x = ref.bytes[ref.offset + b];
                        anyLeadByte |= x == '\n' || x == '\r' || x == (byte) 0xC2 || x == (byte) 0xE2;
                    }
                    builder.appendBytesRef(ref);
                }
                try (
                    BytesRefBlock input = builder.build().asBlock();
                    var eval = constantRegexAndNewStrEvaluator(URL_REGEX, "$1").get(driverContext());
                    Block output = eval.eval(new Page(input))
                ) {
                    assertThat(eval.toString(), containsString("idiom=true"));
                    boolean proven = ReplaceCaptureUntilDelimiter.provablyHasNoLineTerminators(input);
                    if (realTerminator) {
                        assertFalse("proof must not hold when a row has a line terminator", proven);
                    }
                    if (anyLeadByte == false) {
                        assertTrue("proof must hold when no row has even a lead byte", proven);
                    }
                    for (int i = 0; i < rows; i++) {
                        BytesRef expected = Replace.safeReplace(new BytesRef(inputs.get(i)), pattern, new BytesRef("$1"));
                        assertThat(
                            inputs.get(i),
                            ((BytesRef) BlockUtils.toJavaObject(output, i)).utf8ToString(),
                            equalTo(expected.utf8ToString())
                        );
                    }
                }
            }
        }
    }

    /** Lookalike lead bytes (an em-dash, or "\u00ab") must not spoil the proof, as they do in real web data. */
    public void testLookalikeLeadBytesStillProveNoLineTerminators() {
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(2)) {
            builder.appendBytesRef(new BytesRef("https://a.com/x \u2014 y"));
            builder.appendBytesRef(new BytesRef("https://b.com/\u00ab"));
            try (BytesRefBlock block = builder.build().asBlock()) {
                assertTrue(ReplaceCaptureUntilDelimiter.provablyHasNoLineTerminators(block));
            }
        }
    }

    /** A multi-byte terminator whose lead byte is the last byte of a storage page can't be confirmed, so it must not be proven absent. */
    public void testTerminatorSplitAcrossPagesIsNotProvenAbsent() {
        for (String terminator : new String[] { "\u0085", "\u2028", "\u2029" }) {
            int length = terminator.getBytes(UTF_8).length;
            for (int cut = 1; cut < length; cut++) {
                // Pad so exactly `cut` bytes of the terminator land at the end of the first storage page.
                int pad = PageCacheRecycler.PAGE_SIZE_IN_BYTES - cut;
                try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(2)) {
                    builder.appendBytesRef(new BytesRef("x".repeat(pad)));
                    builder.appendBytesRef(new BytesRef(terminator));
                    try (BytesRefBlock block = builder.build().asBlock()) {
                        assertFalse("cut=" + cut, ReplaceCaptureUntilDelimiter.provablyHasNoLineTerminators(block));
                    }
                }
            }
        }
    }

    /** Only vectors that expose their backing pages can be proven; everything else must answer "unknown". */
    public void testProvablyHasNoLineTerminatorsIsUnknownWithoutBackingPages() {
        try (BytesRefBlock constant = blockFactory().newConstantBytesRefBlockWith(new BytesRef("host/path"), 3)) {
            assertFalse(ReplaceCaptureUntilDelimiter.provablyHasNoLineTerminators(constant));
        }
        try (
            BytesRefBlock nulls = blockFactory().newBytesRefBlockBuilder(2).appendNull().appendBytesRef(new BytesRef("host/path")).build()
        ) {
            assertFalse(ReplaceCaptureUntilDelimiter.provablyHasNoLineTerminators(nulls));
        }
    }

    /** Skipping the per-row scan is only allowed to change the cost, never the answer, when the caller's claim holds. */
    public void testProcessWithNoLineTerminatorsClaimAgreesWithDefault() {
        Pattern pattern = Pattern.compile(URL_REGEX);
        BytesRef newStr = new BytesRef("$1");
        ReplaceCaptureUntilDelimiter.Idiom idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStr);
        assertNotNull(idiom);
        for (int i = 0; i < 1000; i++) {
            BytesRef input = new BytesRef(randomUrlInput().replaceAll("[\\n\\r\u0085\u2028\u2029]", ""));
            assertThat(
                ReplaceCaptureUntilDelimiter.process(input, idiom, true),
                equalTo(ReplaceCaptureUntilDelimiter.process(input, idiom))
            );
        }
    }

    public void testCaptureUntilDelimiterEvaluatorNotUsedWhenIdiomDoesNotMatch() {
        // 0 or multiple capturing groups -- must fall back to the real regex engine.
        assertEvaluatorToStringContains("^abc/.*$", "$0", "idiom=false");
        assertEvaluatorToStringContains("^(a)([^/]+)/.*$", "$2", "idiom=false");
        assertEvaluatorToStringContains("^(a)(b)([^/]+)/.*$", "$3", "idiom=false");
    }

    public void testEmptyRegex() {
        // Empty regex ("") is valid Pattern syntax but not our shape -- extract() bails on it directly.
        assertNull(ReplaceCaptureUntilDelimiter.extract(Pattern.compile(""), new BytesRef("-")));
        // Falls back to the existing evaluator, which must still match real empty-pattern semantics.
        assertThat(processViaOrdinaryEvaluator("abc", "", "-"), equalTo("abc".replaceAll("", "-")));
    }

    public void testEmptyNewStr() {
        // Empty newStr has no "$1" group reference at all, so extract() bails regardless of the regex.
        String regex = "^([^/]+)/.*$";
        assertNull(ReplaceCaptureUntilDelimiter.extract(Pattern.compile(regex), new BytesRef("")));
        // Falls back to the existing evaluator, which must still discard the whole match as expected.
        String text = "host/path-tail";
        assertThat(processViaOrdinaryEvaluator(text, regex, ""), equalTo(text.replaceAll(regex, "")));
    }

    // --- detection (white-box) ---

    public void testCaptureUntilDelimiterIdiomDetectsMotivatingPattern() {
        // Common pattern, e.g. `REPLACE(Referer, "^https?://(?:www\.)?([^/]+)/.*$", "$1")` -- extract URL host
        var idiom = ReplaceCaptureUntilDelimiter.extract(Pattern.compile("^https?://(?:www\\.)?([^/]+)/.*$"), new BytesRef("$1"));
        assertNotNull(idiom);
        assertThat(idiom.delimiter(), equalTo((byte) '/'));
        assertThat(idiom.originalNewStr(), equalTo(new BytesRef("$1")));
        assertFalse(idiom.prefix()[0].optional());
        assertThat(idiom.prefix()[1].literal(), equalTo("s".getBytes(UTF_8)));
        assertTrue(idiom.prefix()[1].optional());
        assertThat(idiom.prefix()[2].literal(), equalTo("://".getBytes(UTF_8)));
        assertFalse(idiom.prefix()[2].optional());
        assertThat(idiom.prefix()[3].literal(), equalTo("www.".getBytes(UTF_8)));
        assertTrue(idiom.prefix()[3].optional());

        idiom = ReplaceCaptureUntilDelimiter.extract(Pattern.compile("^https://([^/]+)/.*$"), new BytesRef("https://$1x"));
        assertNotNull(idiom);
        assertThat(idiom.delimiter(), equalTo((byte) '/'));
        assertThat(idiom.originalNewStr(), equalTo(new BytesRef("https://$1x")));
        assertThat(idiom.prefix(), arrayWithSize(1));
        assertFalse(idiom.prefix()[0].optional());
        assertThat(idiom.prefix()[0].literal(), equalTo("https://".getBytes(UTF_8)));
        assertThat(idiom.replacementPrefix(), equalTo("https://".getBytes(UTF_8)));
        assertThat(idiom.replacementSuffix(), equalTo("x".getBytes(UTF_8)));
    }

    /**
     * The ways of making {@code .*} cross line terminators that the byte scan models: the {@link Pattern#DOTALL}
     * flag, a leading inline {@code (?s)}, and a {@code [\s\S]*} tail. They must all hit the fast
     * path (with the per-row line-terminator scan skipped) rather than silently falling back to the regex engine.
     */
    private static List<String> dotAllRegexVariants() {
        return List.of(
            "(?s)^https?://(?:www\\.)?([^/]+)/.*$",
            "(?s)\\Ahttps?://(?:www\\.)?([^/]+)/.*$",
            "(?s)^https?://(?:www\\.)?([^/]+)/.*",
            "^https?://(?:www\\.)?([^/]+)/[\\s\\S]*$",
            "^https?://(?:www\\.)?([^/]+)/[\\S\\s]*$",
            "^https?://(?:www\\.)?([^/]+)/[\\s\\S]*"
        );
    }

    public void testExtractAcceptsDotAllVariants() {
        for (String regex : dotAllRegexVariants()) {
            var idiom = ReplaceCaptureUntilDelimiter.extract(Pattern.compile(regex), new BytesRef("$1"));
            assertNotNull(regex, idiom);
            assertTrue(regex, idiom.tailDotAll());
            assertThat(regex, idiom.delimiter(), equalTo((byte) '/'));
            assertThat(regex, idiom.prefix(), arrayWithSize(4));
        }
        var flagged = ReplaceCaptureUntilDelimiter.extract(Pattern.compile(URL_REGEX, Pattern.DOTALL), new BytesRef("$1"));
        assertNotNull(flagged);
        assertTrue(flagged.tailDotAll());
        // Control: without any DOTALL equivalent the line-terminator check stays on.
        var plain = ReplaceCaptureUntilDelimiter.extract(Pattern.compile(URL_REGEX), new BytesRef("$1"));
        assertNotNull(plain);
        assertFalse(plain.tailDotAll());
    }

    public void testDotAllVariantsAgreeWithRealRegexEngine() {
        for (String regex : dotAllRegexVariants()) {
            // Embedded line terminators in the tail must be consumed by the wildcard, not trigger a mismatch.
            for (String terminator : LINE_TERMINATORS) {
                assertThat(
                    regex,
                    processConstantRegexAndNewStr("https://www.example.com/pa" + terminator + "th", regex, "$1"),
                    equalTo("example.com")
                );
                assertThat(regex, processConstantRegexAndNewStr("http://example.com/" + terminator, regex, "$1"), equalTo("example.com"));
            }
            assertThat(processConstantRegexAndNewStr("ftp://example.com/a", regex, "$1"), equalTo("ftp://example.com/a"));
            assertThat(processConstantRegexAndNewStr("http://example.com", regex, "$1"), equalTo("http://example.com"));
            // A terminator inside the captured segment is matched by [^/] regardless of DOTALL.
            assertThat(processConstantRegexAndNewStr("http://ex\nample.com/x", regex, "$1"), equalTo("ex\nample.com"));

            Pattern pattern = Pattern.compile(regex);
            BytesRef newStr = new BytesRef("$1");
            var idiom = ReplaceCaptureUntilDelimiter.extract(pattern, newStr);
            assertNotNull(regex, idiom);
            for (int i = 0; i < atLeast(200); i++) {
                BytesRef input = new BytesRef(randomUrlInput());
                assertThat(
                    regex + " / " + input.utf8ToString(),
                    ReplaceCaptureUntilDelimiter.process(input, idiom),
                    equalTo(Replace.safeReplace(input, pattern, newStr))
                );
            }
        }
    }

    public void testExtractBailsOnUnmodeledDotAllSpellings() {
        for (String regex : List.of(
            "^(?s)([^/]+)/.*$", // inline flag right after the anchor: only a leading flag is recognized
            "^([^/]+)/(?s).*$", // inline flag after the capture group
            "^([^/]+)/(?s:.*)$", // scoped flag group
            "(?si)^([^/]+)/.*$", // combined flags
            "(?is)^([^/]+)/.*$",
            "(?s)(?s)^([^/]+)/.*$",
            "^([^/]+)/[\\s\\S]+$", // wrong quantifier
            "^([^/]+)/[\\s]*$" // not the full complement pair
        )) {
            assertNull(regex, ReplaceCaptureUntilDelimiter.extract(Pattern.compile(regex), new BytesRef("$1")));
        }
    }

    /**
     * A trailing '?' right after a \Q...\E section must split the prefix at the \Q boundary, not pull in
     * whatever character preceded \Q too -- even in the pathological case of a lone UTF-16 surrogate
     * immediately before \Q that would otherwise combine with the first (also lone) surrogate inside the
     * quoted section into what looks like one codepoint.
     */
    public void testExtractQuotedSectionLastAtomNeverCrossesChunkBoundary() {
        String regex = "^" + '\uD83D' + "\\Q" + '\uDE00' + "\\E?([^/]+)/.*$";
        var idiom = ReplaceCaptureUntilDelimiter.extract(Pattern.compile(regex), new BytesRef("$1"));
        assertNotNull(idiom);
        // Two separate prefix parts, split right at the \Q boundary: the lone high surrogate is required,
        // the lone low surrogate from inside \Q...\E is optional. Each encodes to the JDK's UTF-8
        // substitution byte ('?', 0x3F).
        assertThat(idiom.prefix(), arrayWithSize(2));
        assertFalse(idiom.prefix()[0].optional());
        assertThat(idiom.prefix()[0].literal(), equalTo(new byte[] { '?' }));
        assertTrue(idiom.prefix()[1].optional());
        assertThat(idiom.prefix()[1].literal(), equalTo(new byte[] { '?' }));
    }

    public void testExtractAcceptsValidShapeVariants() {
        record Case(String regex, String newStr, String description) {}
        List<Case> cases = List.of(
            new Case("^([^/]+)/.*", "$1", "bare trailing wildcard, no $ anchor"),
            new Case("\\A([^/]+)/.*$", "$1", "\\A start anchor instead of ^"),
            new Case("^([^,]+),.*$", "name=$1!", "literal text before and after the group"),
            // Other common real-world patterns of the same recipe: a fixed (possibly-optional) literal
            // prefix, one capture up to the first occurrence of a single-byte delimiter, and anything after.
            new Case("^([^@]+)@.*$", "$1", "email username"),
            new Case("^([^=]+)=.*$", "$1", "key from a key=value pair"),
            new Case("^([^,]+),.*$", "$1", "first CSV field"),
            new Case("^([^\\.]+)\\..*$", "$1", "base filename, strip extension (escaped '.' delimiter)"),
            new Case("^JSESSIONID=([^;]+);.*$", "sid=$1", "cookie value with a literal name prefix"),
            new Case("^/api/v1/(?:beta/)?([^/]+)/.*$", "$1", "path segment, skipping an optional version prefix"),
            new Case("^Mozilla/5\\.0 \\(([^;]+);.*$", "$1", "user-agent token inside parens")
        );
        for (Case c : cases) {
            assertNotNull(c.description(), ReplaceCaptureUntilDelimiter.extract(Pattern.compile(c.regex()), new BytesRef(c.newStr())));
        }
    }

    /**
     * extract() is conservative by design (see its javadoc): every one of these is a different reason it
     * bails ({@code null}) rather than risk approximating a shape it can't fully verify.
     */
    public void testExtractBailsOnUnsupportedShapes() {
        record Case(String regex, int flags, String newStr, String description) {
            Case(String regex, String newStr, String description) {
                this(regex, 0, newStr, description);
            }
        }
        List<Case> cases = List.of(
            new Case("([^/]+)/.*$", "$1", "missing ^ / \\A anchor"),
            new Case("^", "$1", "bare anchor, nothing else"),
            new Case("^a|([^/]+)/.*$", "$1", "top-level alternation invalidates anchoring"),
            new Case("^(?:a|b)([^/]+)/.*$", "$1", "alternation inside a group also bails"),
            new Case("^([^/]+)/.*$", Pattern.CASE_INSENSITIVE, "$1", "CASE_INSENSITIVE flag"),
            new Case("^([^/]+)/.*$", Pattern.MULTILINE, "$1", "MULTILINE flag"),
            new Case("^([^/]+)/.*$", Pattern.UNIX_LINES, "$1", "UNIX_LINES flag"),
            new Case("^(?d)([^/]+)/.*$", "$1", "inline (?d) UNIX_LINES modifier"),
            new Case("^([^/]+)/.*$", Pattern.UNICODE_CASE, "$1", "UNICODE_CASE flag"),
            new Case("^([^/]+)/.*$", Pattern.COMMENTS, "$1", "COMMENTS flag"),
            new Case("^([^/]+)/.*$", Pattern.CANON_EQ, "$1", "CANON_EQ flag"),
            new Case("^([^/]+)/.*$", Pattern.LITERAL, "$1", "LITERAL flag"),
            new Case("^(?:ab*)([^/]+)/.*$", "$1", "non-literal content inside a (?:...) prefix group"),
            new Case("^(?:a[(]b)([^/]+)/.*$", "$1", "paren hidden inside a character class confuses matchingParen"),
            new Case("^\\Qabc", "$1", "unterminated \\Q...\\E with no capturing group after it"),
            new Case("^\\Q", "$1", "unterminated \\Q with nothing after it at all"),
            new Case("^\\d([^/]+)/.*$", "$1", "regex shorthand class (\\d) in the prefix"),
            new Case("^a??([^/]+)/.*$", "$1", "second '?' with no preceding atom (lazy quantifier)"),
            new Case("^a*([^/]+)/.*$", "$1", "unsupported prefix quantifier: *"),
            new Case("^a+([^/]+)/.*$", "$1", "unsupported prefix quantifier: +"),
            new Case("^a{1,2}([^/]+)/.*$", "$1", "unsupported prefix quantifier: {1,2}"),
            new Case("^abc/.*$", "$1", "no capturing group at all"),
            new Case("^(a)([^/]+)/.*$", "$2", "more than one capturing group"),
            new Case("^(a)(b)([^/]+)/.*$", "$3", "three capturing groups"),
            new Case("^(a)(b)(c)([^/]+)/.*$", "$4", "four capturing groups"),
            new Case("^(?<host>[^/]+)/.*$", "$1", "named group instead of a plain capturing group"),
            new Case("^(abc)/.*$", "$1", "capturing group isn't a negated character class"),
            new Case("^()", "$1", "empty capturing group"),
            new Case("^([^.]+).*$", "$1", "unescaped meta char as the delimiter"),
            new Case("^([^\\d]+)/.*$", "$1", "regex shorthand class (\\d) as the delimiter"),
            new Case("^([^ab]+)a.*$", "$1", "more than one char in the negated class"),
            new Case("^([^/])/.*$", "$1", "missing + quantifier after the negated class"),
            new Case("^([^/]+[^,]+)/.*$", "$1", "extra content inside the group before the closing paren"),
            new Case("^([^\u00e9]+)\u00e9.*$", "$1", "non-ASCII delimiter"),
            new Case("^([^/]+),.*$", "$1", "delimiter mismatch after group"),
            new Case("^([^/]+).*$", "$1", "no literal delimiter repeat immediately after the group"),
            new Case("^([^/]+)\\d.*$", "$1", "regex shorthand class (\\d) as the literal repeat after the group"),
            new Case("^([^/]+)/x.*$", "$1", "content between the delimiter repeat and .*"),
            new Case("^([^/]+)/.*x$", "$1", "trailing content after tail wildcard"),
            new Case("^a?b?c?d?e?([^/]+)/.*$", "$1", "too many optional prefix segments"),
            new Case("^([^/]+)/.*$", "$10", "ambiguous replacement: $10 could be group 10"),
            new Case("^([^/]+)/.*$", "$1$1", "ambiguous replacement: more than one group reference"),
            new Case("^([^/]+)/.*$", "\\$1", "ambiguous replacement: backslash escape"),
            new Case("^([^/]+)/.*$", "no group ref", "ambiguous replacement: no group reference")
        );
        for (Case c : cases) {
            assertNull(
                c.description(),
                ReplaceCaptureUntilDelimiter.extract(Pattern.compile(c.regex(), c.flags()), new BytesRef(c.newStr()))
            );
        }
    }

    // --- internal parsing helpers (white-box) ---

    public void testMatchingParenFindsCorrectClose() {
        assertMatchingParenBody("abc", "tail");
        assertMatchingParenBody("", "tail");
        // Nested parens must not make matchingParen stop early at an inner one.
        assertMatchingParenBody("a(b)c", "tail");
        assertMatchingParenBody("(a)(b)", "tail");
        // An escaped, or \Q...\E-quoted, ')' must not be mistaken for the real closing paren.
        assertMatchingParenBody("a\\)b", "tail");
        assertMatchingParenBody("\\Q)(\\Eb", "tail");
    }

    public void testMatchingParenUnterminated() {
        assertEquals(-1, ReplaceCaptureUntilDelimiter.matchingParen("(?:abc", 3));
        assertEquals(-1, ReplaceCaptureUntilDelimiter.matchingParen("(?:a(b)c", 3)); // nested paren also unbalanced
    }

    /** Builds {@code "(?:" + body + ")" + trailing} and asserts matchingParen finds body's exact end. */
    private static void assertMatchingParenBody(String body, String trailing) {
        String regex = "(?:" + body + ")" + trailing;
        int from = 3; // right after "(?:"
        assertEquals("body=[" + body + "]", from + body.length(), ReplaceCaptureUntilDelimiter.matchingParen(regex, from));
    }

    public void testParsePureLiteralParsesLiteralContent() {
        record Case(String regex, String expected, String description) {}
        List<Case> cases = List.of(
            new Case("abc", "abc", "plain literal"),
            new Case("a\\.c", "a.c", "escaped meta char"),
            new Case("\\Qa.b\\Ec", "a.bc", "\\Q...\\E quoted section"),
            new Case("\\Qa.b", "a.b", "unterminated \\Q...\\E runs to end")
        );
        for (Case c : cases) {
            assertArrayEquals(
                c.description(),
                c.expected().getBytes(UTF_8),
                ReplaceCaptureUntilDelimiter.parsePureLiteral(c.regex(), 0, c.regex().length())
            );
        }
    }

    public void testParsePureLiteralBailsOnNonLiteralContent() {
        record Case(String regex, String description) {}
        List<Case> cases = List.of(
            new Case("a.c", "unescaped meta char"),
            new Case("a\\d", "disallowed escape (\\d is a class, not a literal escape)"),
            new Case("", "empty range")
        );
        for (Case c : cases) {
            assertNull(c.description(), ReplaceCaptureUntilDelimiter.parsePureLiteral(c.regex(), 0, c.regex().length()));
        }
    }

    public void testExtractLiteralReplacementPartsParsesValidShapes() {
        record Case(String newStr, String expectedPrefix, String expectedSuffix, String description) {}
        List<Case> cases = List.of(
            new Case("name=$1!", "name=", "!", "literal prefix and suffix around $1"),
            new Case("$1", "", "", "bare group reference"),
            new Case("sid=$1", "sid=", "", "literal prefix only, no suffix")
        );
        for (Case c : cases) {
            byte[][] parts = ReplaceCaptureUntilDelimiter.extractLiteralReplacementParts(new BytesRef(c.newStr()));
            assertArrayEquals(c.description(), c.expectedPrefix().getBytes(UTF_8), parts[0]);
            assertArrayEquals(c.description(), c.expectedSuffix().getBytes(UTF_8), parts[1]);
        }
    }

    public void testExtractLiteralReplacementPartsBailsOnUnsupportedShapes() {
        record Case(String newStr, String description) {}
        List<Case> cases = List.of(
            new Case("no group ref", "no group reference"),
            new Case("$2", "wrong group number ($2)"),
            new Case("$10", "ambiguous digit ($10 could be group 10)"),
            new Case("$1$1", "more than one group reference"),
            new Case("\\$1", "backslash escape"),
            new Case("$", "single dollar $)")
        );
        for (Case c : cases) {
            assertNull(c.description(), ReplaceCaptureUntilDelimiter.extractLiteralReplacementParts(new BytesRef(c.newStr())));
        }
    }

    public void testHasLineTerminatorFindsEachTerminator() {
        for (String term : LINE_TERMINATORS) {
            byte[] b = ("host/tail" + term + "more").getBytes(UTF_8);
            assertTrue(term, ReplaceCaptureUntilDelimiter.hasLineTerminator(b, 0, 0, b.length));
        }
    }

    public void testHasLineTerminatorFalseForNonTerminatorContent() {
        // No terminator-like bytes at all.
        byte[] plain = "host/tail-with-no-terminator".getBytes(UTF_8);
        assertFalse(ReplaceCaptureUntilDelimiter.hasLineTerminator(plain, 0, 0, plain.length));
        // U+2014 EM DASH looks similar in UTF-8 to U+2028/U+2029 but isn't itself a terminator.
        byte[] emDash = "before\u2014after".getBytes(UTF_8);
        assertFalse(ReplaceCaptureUntilDelimiter.hasLineTerminator(emDash, 0, 0, emDash.length));
    }

    public void testHasLineTerminatorResumesScanPastFalsePositive() {
        // A look-alike (EM DASH) followed later by a real terminator -- the scan must not give up early.
        byte[] b = "before\u2014middle\u2028after".getBytes(UTF_8);
        assertTrue(ReplaceCaptureUntilDelimiter.hasLineTerminator(b, 0, 0, b.length));
    }

    public void testHasLineTerminatorRespectsFromAndLenBounds() {
        byte[] b = "\nhost/tail".getBytes(UTF_8);
        assertFalse(ReplaceCaptureUntilDelimiter.hasLineTerminator(b, 0, 1, b.length)); // terminator before `from`
        byte[] b2 = "host/tail\n".getBytes(UTF_8);
        assertFalse(ReplaceCaptureUntilDelimiter.hasLineTerminator(b2, 0, 0, b2.length - 1)); // terminator excluded by `len`
        assertTrue(ReplaceCaptureUntilDelimiter.hasLineTerminator(b2, 0, 0, b2.length));
    }

    public void testHasLineTerminatorHonorsNonZeroOffset() {
        byte[] padded = "XXXXXhost/tail\nmore".getBytes(UTF_8);
        int off = 5;
        assertTrue(ReplaceCaptureUntilDelimiter.hasLineTerminator(padded, off, 0, padded.length - off));
    }

    public void testLineTerminatorLengthAtEachTerminator() {
        record Case(String term, int expectedLen) {}
        List<Case> cases = List.of(
            new Case("\n", 1),
            new Case("\r", 1),
            new Case("\u0085", 2),
            new Case("\u2028", 3),
            new Case("\u2029", 3)
        );
        for (Case c : cases) {
            byte[] b = (c.term() + "tail").getBytes(UTF_8);
            assertEquals(c.term(), c.expectedLen(), ReplaceCaptureUntilDelimiter.lineTerminatorLengthAt(b, 0, 0, b.length));
        }
    }

    public void testLineTerminatorLengthAtZeroForNonTerminatorBytes() {
        byte[] ordinary = "a".getBytes(UTF_8);
        assertEquals(0, ReplaceCaptureUntilDelimiter.lineTerminatorLengthAt(ordinary, 0, 0, ordinary.length));
        // A truncated multi-byte terminator, cut off at the end of the scanned range -- not a terminator.
        byte[] truncatedC2 = { (byte) 0xC2 };
        assertEquals(0, ReplaceCaptureUntilDelimiter.lineTerminatorLengthAt(truncatedC2, 0, 0, truncatedC2.length));
        byte[] truncatedE2 = { (byte) 0xE2, (byte) 0x80 };
        assertEquals(0, ReplaceCaptureUntilDelimiter.lineTerminatorLengthAt(truncatedE2, 0, 0, truncatedE2.length));
    }

    /**
     * Runs {@code check} once with {@code regexEndingInDollar} as given and once with its trailing
     * {@code $} stripped; both are valid shapes and must produce identical results. Don't use this for
     * tests where a trailing {@code $} genuinely changes the outcome, e.g. embedded line terminators.
     */
    private static void forEachTailAnchoring(String regexEndingInDollar, Consumer<String> check) {
        assertThat(regexEndingInDollar, endsWith("$"));
        check.accept(regexEndingInDollar);
        check.accept(regexEndingInDollar.substring(0, regexEndingInDollar.length() - 1));
    }

    private void assertEvaluatorToStringContains(String regex, String newStr, String expectedSubstring) {
        try (var eval = constantRegexAndNewStrEvaluator(regex, newStr).get(driverContext())) {
            assertThat(eval.toString(), containsString(expectedSubstring));
        }
    }

    /**
     * Runs {@code text} through the real evaluator-selection path (fast path or not, whichever
     * {@link Replace#toEvaluator} picks for this {@code regex}/{@code newStr}), and asserts:
     * <ul>
     * <li>the fast path was actually selected -- every caller of this helper is testing
     * {@link ReplaceCaptureUntilDelimiter}, so a silent fallback to the ordinary evaluator would mean the
     * test isn't exercising what it thinks it is (see {@link #testCaptureUntilDelimiterEvaluatorNotUsedWhenIdiomDoesNotMatch}
     * for the one place that deliberately checks the opposite).
     * <li>the result always agrees with {@link Replace#safeReplace} -- the real regex engine, which the
     * fast path must be byte-for-byte indistinguishable from.
     * </ul>
     * Both are a blanket safety net on top of whatever the caller separately asserts (e.g. a hand-computed
     * {@code expected} string): every call site gets them for free, so a wrong hand-computed value can't
     * silently mask a real disagreement between the two engines.
     */
    private String processConstantRegexAndNewStr(String text, String regex, String newStr) {
        String result;
        try (
            var eval = constantRegexAndNewStrEvaluator(regex, newStr).get(driverContext());
            Block block = eval.eval(row(List.of(new BytesRef(text))))
        ) {
            assertThat(regex + " / " + newStr, eval.toString(), containsString("idiom=true"));
            result = block.isNull(0) ? null : ((BytesRef) BlockUtils.toJavaObject(block, 0)).utf8ToString();
        }
        BytesRef groundTruth = Replace.safeReplace(new BytesRef(text), Pattern.compile(regex), new BytesRef(newStr));
        assertThat(regex + " / " + newStr + " / " + text, result, equalTo(groundTruth.utf8ToString()));
        return result;
    }

    /**
     * The mirror image of {@link #processConstantRegexAndNewStr}, for shapes that deliberately do NOT
     * match {@link ReplaceCaptureUntilDelimiter}'s idiom (see
     * {@link #testCaptureUntilDelimiterEvaluatorNotUsedWhenIdiomDoesNotMatch}): asserts the fast path was
     * NOT selected, and that the ordinary evaluator's result still agrees with the real regex engine.
     */
    private String processViaOrdinaryEvaluator(String text, String regex, String newStr) {
        String result;
        try (
            var eval = constantRegexAndNewStrEvaluator(regex, newStr).get(driverContext());
            Block block = eval.eval(row(List.of(new BytesRef(text))))
        ) {
            assertThat(regex + " / " + newStr, eval.toString(), containsString("idiom=false"));
            result = block.isNull(0) ? null : ((BytesRef) BlockUtils.toJavaObject(block, 0)).utf8ToString();
        }
        BytesRef groundTruth = Replace.safeReplace(new BytesRef(text), Pattern.compile(regex), new BytesRef(newStr));
        assertThat(regex + " / " + newStr + " / " + text, result, equalTo(groundTruth.utf8ToString()));
        return result;
    }

    private ExpressionEvaluator.Factory constantRegexAndNewStrEvaluator(String regex, String newStr) {
        return AbstractScalarFunctionTestCase.evaluator(
            new Replace(
                Source.EMPTY,
                field("text", DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef(regex), DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef(newStr), DataType.KEYWORD)
            )
        );
    }

    private static Page row(List<Object> values) {
        return new Page(1, BlockUtils.fromListRow(TestBlockFactory.getNonBreakingInstance(), values));
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.synthetic(name), name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    /**
     * A {@link DriverContext} backed by {@link #blockFactory()}, whose circuit-breaker/block-release
     * checks are asserted automatically by {@link ComputeTestCase#allBreakersEmpty}.
     */
    private DriverContext driverContext() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }
}
