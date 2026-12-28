/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene;

import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

public class RegexpComplementTests extends ESTestCase {

    /**
     * Every case Lucene 10 recorded in {@link RegexpComplementLucene10Data#RESOURCE} gives the same result here, and every
     * input matches as it did. Lucene 10 is the reference, since nodes on it read {@code ~} that way and stored patterns were
     * written for it. When a pattern has {@code ~} and the operator is on, an invalid pattern must also give Lucene 10's
     * message. Other patterns are parsed by Lucene 11 alone, whose messages are its own.
     */
    public void testMatchesLucene10() throws IOException {
        assertMatchesLucene10(RegexpComplement::toAutomaton);
    }

    /**
     * The breaker-charged build, which the terms aggregation's include and exclude use, reads {@code ~} the same way and
     * matches the same Lucene 10 data.
     */
    public void testCircuitBreakingRegExpMatchesLucene10() throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        assertMatchesLucene10((pattern, syntaxFlags, matchFlags) -> {
            try {
                return new CircuitBreakingRegExp(pattern, syntaxFlags, matchFlags).toAutomaton(breaker, "test");
            } finally {
                assertEquals("everything charged while building [" + pattern + "] is released", 0L, breaker.getUsed());
            }
        });
    }

    @FunctionalInterface
    private interface Compiler {
        Automaton compile(String pattern, int syntaxFlags, int matchFlags);
    }

    private static void assertMatchesLucene10(Compiler compiler) throws IOException {
        List<String> differences = new ArrayList<>();
        int cases = 0;
        int inputs = 0;
        int messages = 0;
        try (
            InputStream resource = RegexpComplementTests.class.getResourceAsStream(RegexpComplementLucene10Data.RESOURCE);
            BufferedReader reader = new BufferedReader(new InputStreamReader(new GZIPInputStream(resource), StandardCharsets.US_ASCII))
        ) {
            reader.readLine(); // metadata
            String line;
            while ((line = reader.readLine()) != null) {
                Map<String, Object> recorded = XContentHelper.convertToMap(JsonXContent.jsonXContent, line, false);
                String pattern = (String) recorded.get("p");
                int syntaxFlags = (Integer) recorded.get("s");
                int matchFlags = (Integer) recorded.get("m");
                String expected = (String) recorded.get("r");
                String description = "[" + pattern + "] syntax flags [" + syntaxFlags + "] match flags [" + matchFlags + "]";
                cases++;
                Automaton automaton = null;
                String actual;
                try {
                    automaton = compiler.compile(pattern, syntaxFlags, matchFlags);
                    actual = "ok";
                } catch (TooComplexToDeterminizeException e) {
                    actual = "too_complex";
                } catch (IllegalArgumentException e) {
                    actual = "invalid";
                    if ("invalid".equals(expected) && (syntaxFlags & RegexpComplement.COMPLEMENT) != 0 && pattern.indexOf('~') >= 0) {
                        messages++;
                        Object expectedMessage = recorded.get("e");
                        if (expectedMessage.equals(e.getMessage()) == false) {
                            differences.add(description + ": expected message [" + expectedMessage + "] but was [" + e.getMessage() + "]");
                        }
                    }
                }
                if (actual.equals(expected) == false) {
                    differences.add(description + ": expected " + expected + " but was " + actual);
                    continue;
                }
                if (automaton == null) {
                    continue;
                }
                @SuppressWarnings("unchecked")
                List<String> in = (List<String>) recorded.get("in");
                String out = (String) recorded.get("out");
                for (int i = 0; i < in.size(); i++) {
                    inputs++;
                    boolean matched = RegexpComplementLucene10Data.accepts(automaton, in.get(i));
                    if (matched != (out.charAt(i) == '1')) {
                        differences.add(description + ": input [" + in.get(i) + "] expected match " + (matched == false));
                    }
                }
            }
        }
        assertThat(
            differences.size() + " differences from Lucene 10, first ones: " + differences.stream().limit(20).toList(),
            differences,
            empty()
        );
        // the whole resource was read
        assertThat("cases", cases, equalTo(10661));
        assertThat("inputs", inputs, equalTo(115296));
        assertThat("messages", messages, equalTo(1618));
    }

    public void testPlainRegexpUnchanged() {
        assertMatches("foo.*", "foobar");
        assertNoMatch("foo.*", "bar");
    }

    public void testComplementOfLiteral() {
        assertNoMatch("~(notStr)", "notStr");
        assertMatches("~(notStr)", "other");
        assertMatches("~(notStr)", "notStrX");
    }

    /** The docs example: {@code ~} applies to the next item only, here {@code b}. */
    public void testComplementAppliesToTheNextItemOnly() {
        assertMatches("a~bc", "adc");
        assertMatches("a~bc", "ac");
        assertMatches("a~bc", "abbc");
        assertNoMatch("a~bc", "abc");
    }

    /** {@code ~} binds tighter than repeats: {@code ~a*} is {@code (~a)*}. */
    public void testComplementBindsTighterThanRepeat() {
        assertMatches("~a*x", "x");
        assertMatches("~a*x", "bbx");
        assertMatches("~a*x", "aax"); // "aa" is not "a", so it is one repeat of ~a
        assertNoMatch("~a*x", "ax");
    }

    public void testComplementOfCharacterClass() {
        assertNoMatch("~[ab]", "a");
        assertMatches("~[ab]", "c");
        assertMatches("~[ab]", "ab");
        assertMatches("~[ab]", "");
    }

    public void testNestedComplement() {
        assertMatches("~~(ab)", "ab");
        assertNoMatch("~~(ab)", "abc");
        assertMatches("~(a~(b))", "ab");
        assertNoMatch("~(a~(b))", "ac");
    }

    public void testIntersectionWithComplement() {
        String pattern = "metrics-.*&~(metrics-endpoint\\.metadata_current_default.*)";
        assertMatches(pattern, "metrics-apm");
        assertMatches(pattern, "metrics-cpu");
        assertNoMatch(pattern, "metrics-endpoint.metadata_current_default");
        assertNoMatch(pattern, "metrics-endpoint.metadata_current_default-9.0.0");
        assertNoMatch(pattern, "logs-foo");
    }

    public void testAnyStringMinusPrefixes() {
        String pattern = "@&~(\\.security.*)&~(\\.async-search.*)";
        assertMatches(pattern, "logs-1");
        assertMatches(pattern, "foo");
        assertNoMatch(pattern, ".security");
        assertNoMatch(pattern, ".security-7");
        assertNoMatch(pattern, ".async-search");
        assertNoMatch(pattern, ".async-search-results");
    }

    public void testHiddenAndIlmHistoryExclusion() {
        String pattern = "~(([.]|ilm-history-).*)";
        assertMatches(pattern, "logs-1");
        assertMatches(pattern, "abcde");
        assertNoMatch(pattern, ".hidden");
        assertNoMatch(pattern, "ilm-history-3");
    }

    public void testConcatenatedComplement() {
        String pattern = "\\.fleet-actions~(-results.*)";
        assertMatches(pattern, ".fleet-actions-7");
        assertMatches(pattern, ".fleet-actions");
        assertNoMatch(pattern, ".fleet-actions-results");
        assertNoMatch(pattern, ".fleet-actions-results-1");
    }

    public void testTildeInCharacterClassIsLiteral() {
        assertMatches("[a~]b", "ab");
        assertMatches("[a~]b", "~b");
        assertNoMatch("[a~]b", "cb");
    }

    /** Text in double quotes is literal, {@code ~} included. */
    public void testTildeInQuotesIsLiteral() {
        assertMatches("\"~(x)\"y", "~(x)y");
        assertNoMatch("\"~(x)\"y", "zy");
    }

    public void testEscapedTildeIsLiteral() {
        assertMatches("a\\~b", "a~b");
        assertNoMatch("a\\~b", "acb");
    }

    /** Without {@link RegexpComplement#COMPLEMENT}, {@code ~} is a plain character. */
    public void testTildeIsLiteralWithoutTheComplementFlag() {
        Automaton automaton = RegexpComplement.toAutomaton("a~bc", RegExp.ALL, 0);
        assertTrue(RegexpComplementLucene10Data.accepts(automaton, "a~bc"));
        assertFalse(RegexpComplementLucene10Data.accepts(automaton, "adc"));
    }

    /** The operand is built with the caller's match flags, so a case-insensitive complement refuses every case. */
    public void testCaseInsensitiveOperand() {
        Automaton automaton = RegexpComplement.toAutomaton("~(abc)", RegexpComplement.ALL, RegExp.CASE_INSENSITIVE);
        assertFalse(RegexpComplementLucene10Data.accepts(automaton, "abc"));
        assertFalse(RegexpComplementLucene10Data.accepts(automaton, "ABC"));
        assertTrue(RegexpComplementLucene10Data.accepts(automaton, "abd"));
    }

    /** Without AUTOMATON or INTERVAL, {@code <} is a plain character, also next to a complement. */
    public void testLessThanStaysLiteralWithoutAutomatonFlag() {
        Automaton automaton = RegexpComplement.toAutomaton("<x>~a", RegExp.INTERSECTION | RegexpComplement.COMPLEMENT, 0);
        assertTrue(RegexpComplementLucene10Data.accepts(automaton, "<x>b"));
        assertFalse(RegexpComplementLucene10Data.accepts(automaton, "<x>a"));
    }

    /** A named automaton the user writes is not found, as on Lucene 10, even when it looks like the names used for complements. */
    public void testUserNamedAutomatonIsNotFound() {
        for (String name : List.of("x", "complement0", "complement_0")) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> RegexpComplement.toAutomaton("<" + name + ">~a", RegexpComplement.ALL, 0)
            );
            assertThat(e.getMessage(), containsString("'" + name + "' not found"));
        }
    }

    /** Each complement has the fixed determinize work limit Lucene 10 gave it. */
    public void testComplementWorkLimitIsFixed() {
        RegexpComplement.toAutomaton("~(.*a.{12})", RegexpComplement.ALL, 0);
        expectThrows(TooComplexToDeterminizeException.class, () -> RegexpComplement.toAutomaton("~(.*a.{13})", RegexpComplement.ALL, 0));
    }

    /** As on Lucene 10, a syntax error is reported even when a complement before it is too complex. */
    public void testSyntaxErrorWinsOverTooComplex() {
        expectThrows(IllegalArgumentException.class, () -> RegexpComplement.toAutomaton("~(.*a.{13})[", RegexpComplement.ALL, 0));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RegexpComplement.toAutomaton("~(.*a.{13})a{3,1}", RegexpComplement.ALL, 0)
        );
        assertThat(e.getMessage(), equalTo("invalid repetition range(out of order): 3..1"));
    }

    /**
     * Complements are built when Lucene's build reaches them, so whichever of an unknown name and a too-complex complement
     * comes first is the one reported, as on Lucene 10.
     */
    public void testErrorsFollowBuildOrder() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RegexpComplement.toAutomaton("<x>~(.*a.{13})", RegexpComplement.ALL, 0)
        );
        assertThat(e.getMessage(), equalTo("'x' not found"));
        expectThrows(TooComplexToDeterminizeException.class, () -> RegexpComplement.toAutomaton("~(.*a.{13})<x>", RegexpComplement.ALL, 0));
    }

    /** Errors give Lucene 10's message and a position in the pattern as written, also inside or after a complement. */
    public void testErrorMessagesMatchLucene10() {
        assertError("~(a)<a-b>", "interval syntax error at position 8");
        assertError("abc~d<1-2-3>", "interval syntax error at position 11");
        assertError("~(<a-b>)", "interval syntax error at position 6");
        assertError("~[a-]", "invalid range: from (97) cannot be > to (93)");
        assertError("~a\\q", "invalid character class \\113");
    }

    public void testUnbalancedComplement() {
        expectThrows(IllegalArgumentException.class, () -> RegexpComplement.toAutomaton("~(abc", RegexpComplement.ALL, 0));
        expectThrows(IllegalArgumentException.class, () -> RegexpComplement.toAutomaton("a~", RegexpComplement.ALL, 0));
    }

    /**
     * A pattern deep enough to overflow the stack, in this class or in Lucene's parser, is reported as a client error
     * instead of a {@link StackOverflowError}, which can stop the node.
     */
    public void testTooDeeplyNested() {
        int depth = 100_000;
        assertError("~".repeat(depth) + "a", "regexp is too deeply nested");
        assertError("~(".repeat(depth) + "a" + ")".repeat(depth), "regexp is too deeply nested");
        // Without ~ the pattern goes straight to Lucene, which overflows on nested groups too
        assertError("(".repeat(depth) + "a" + ")".repeat(depth), "regexp is too deeply nested");
    }

    private static void assertError(String pattern, String message) {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RegexpComplement.toAutomaton(pattern, RegexpComplement.ALL, 0)
        );
        assertThat(e.getMessage(), equalTo(message));
    }

    private static void assertMatches(String pattern, String input) {
        assertTrue(
            "[" + pattern + "] should match [" + input + "]",
            RegexpComplementLucene10Data.accepts(RegexpComplement.toAutomaton(pattern, RegexpComplement.ALL, 0), input)
        );
    }

    private static void assertNoMatch(String pattern, String input) {
        assertFalse(
            "[" + pattern + "] should not match [" + input + "]",
            RegexpComplementLucene10Data.accepts(RegexpComplement.toAutomaton(pattern, RegexpComplement.ALL, 0), input)
        );
    }
}
