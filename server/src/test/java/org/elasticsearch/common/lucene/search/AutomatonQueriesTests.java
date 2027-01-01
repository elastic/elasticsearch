/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene.search;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.AutomatonQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.tests.util.automaton.AutomatonTestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.RegexpComplement;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;

import java.util.Locale;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class AutomatonQueriesTests extends ESTestCase {

    public void testCaseInsensitiveCharHandlesAscii() {
        // Verify ASCII case folding works through Lucene's makeCaseInsensitiveChar
        int codepoint = randomInt(128);
        Automaton automaton = Automata.makeCaseInsensitiveChar(codepoint);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(new String(Character.toChars(codepoint)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        int altCase = Character.isLowerCase(codepoint) ? Character.toUpperCase(codepoint) : Character.toLowerCase(codepoint);
        br = new BytesRef(new String(Character.toChars(altCase)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
    }

    public void testCaseInsensitiveCharHandlesUnicode() {
        // Verify Unicode case folding works for non-ASCII codepoints
        int codepoint = randomUnicodeOfLength(1).codePointAt(0);
        Automaton automaton = Automata.makeCaseInsensitiveChar(codepoint);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        // original codepoint is always accepted
        BytesRef br = new BytesRef(new String(Character.toChars(codepoint)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        // uppercase and lowercase variants are accepted
        int upper = Character.toUpperCase(codepoint);
        br = new BytesRef(new String(Character.toChars(upper)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        int lower = Character.toLowerCase(codepoint);
        br = new BytesRef(new String(Character.toChars(lower)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
    }

    public void testCaseInsensitiveCharHandlesSpecialUnicodeMappings() {
        // Kelvin sign (U+212A) should match K and k
        Automaton automaton = Automata.makeCaseInsensitiveChar(0x212A);
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef("\u212A");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("K");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("k");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        // K should also match Kelvin sign
        automaton = Automata.makeCaseInsensitiveChar('K');
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef("K");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("k");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("\u212A");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        // Long S (U+017F) should match s and S
        automaton = Automata.makeCaseInsensitiveChar(0x017F);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef("\u017F");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("s");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("S");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        // Micro sign (U+00B5) should match Greek small letter mu (U+03BC) and Greek capital letter mu (U+039C)
        automaton = Automata.makeCaseInsensitiveChar(0x00B5);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef("\u00B5");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("\u03BC");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef("\u039C");
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
    }

    public void testMakeCaseInsensitiveString() {
        String s = randomAlphaOfLengthBetween(10, 100);
        Automaton automaton = Automata.makeCaseInsensitiveString(s);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(s);
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef(randomBoolean() ? s.toLowerCase(Locale.ROOT) : s.toUpperCase(Locale.ROOT));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
    }

    public void testToCaseInsensitivePrefix() {
        String s = randomAlphaOfLengthBetween(10, 100);
        Automaton automaton = AutomatonQueries.caseInsensitivePrefix(s);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(s + randomRealisticUnicodeOfLengthBetween(10, 20));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef(
            (randomBoolean() ? s.toLowerCase(Locale.ROOT) : s.toUpperCase(Locale.ROOT)) + randomRealisticUnicodeOfLengthBetween(10, 20)
        );
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
    }

    public void testCollapseConsecutiveQuantifierStacksUpToThree() {
        // Generates all +/*/? stacks of length 1..3 and verifies collapse and language equivalence
        // (e.g. a++ -> a+, a+? -> a*, a+*? -> a*).
        char[] quantifiers = new char[] { '+', '*', '?' };
        for (int length = 1; length <= 3; length++) {
            int combinations = (int) Math.pow(quantifiers.length, length);
            for (int i = 0; i < combinations; i++) {
                String stack = toQuantifierStack(i, length, quantifiers);
                char collapsedQuantifier = expectedCollapsedQuantifier(stack);
                assertCollapsedAndLanguagePreserved("a" + stack, "a" + collapsedQuantifier);
            }
        }
    }

    public void testCollapseConsecutiveQuantifiersPathologicalPattern() {
        assertCollapsedAndLanguagePreserved("(ab)+++.+.???.*", "(ab)+.+.?.*");
        assertCollapsedAndLanguagePreserved("(ab)+++++??*", "(ab)*");
        assertCollapsedAndLanguagePreserved("(.[^A-Za-z0-9_])?Ben+++++.?", "(.[^A-Za-z0-9_])?Ben+.?");
    }

    public void testCollapseConsecutiveQuantifiersHandlesEscapes() {
        assertCollapsedAndLanguagePreserved("a\\+\\+\\+", "a\\+\\+\\+");
        assertCollapsedAndLanguagePreserved("a+\\++", "a+\\++");
        assertCollapsedAndLanguagePreserved("\\+\\*\\?", "\\+\\*\\?");
    }

    public void testCollapseConsecutiveQuantifiersAfterSurrogatePair() {
        String emoji = "\uD83D\uDE00";
        assertCollapsedAndLanguagePreserved(emoji + "+++", emoji + "+");
        assertCollapsedAndLanguagePreserved("\\" + emoji + "+++", "\\" + emoji + "+");
    }

    public void testCollapseConsecutiveQuantifiersHandlesCharClasses() {
        assertCollapsedAndLanguagePreserved("[+*?]+", "[+*?]+");
        assertCollapsedAndLanguagePreserved("[+++]+", "[+++]+");
        assertCollapsedAndLanguagePreserved("[^+*?]++", "[^+*?]+");
    }

    public void testCollapseConsecutiveQuantifiersHandlesQuotedStrings() {
        assertCollapsedAndLanguagePreserved("\"+++\"a+", "\"+++\"a+");
        assertCollapsedAndLanguagePreserved("\"***\"b+", "\"***\"b+");
        assertCollapsedAndLanguagePreserved("a+\"+++\"b+", "a+\"+++\"b+");
    }

    public void testCollapseConsecutiveQuantifiersBackslashInQuotedString() {
        // a backslash is a literal in a quoted string, so it doesn't escape the closing quote
        assertCollapsedAndLanguagePreserved("\"\\\"+++", "\"\\\"+");
        assertCollapsedAndLanguagePreserved("\"\\\"\"+?\"", "\"\\\"\"+?\"");
        assertCollapsedAndLanguagePreserved("\"\\\"a\"?+\"b++", "\"\\\"a\"?+\"b+");
    }

    public void testCollapseConsecutiveQuantifiersClosingBracketInCharClass() {
        // a ']' is a literal as the first character of a class
        assertCollapsedAndLanguagePreserved("[]+?]++", "[]+?]+");
        assertCollapsedAndLanguagePreserved("[^]+?]++", "[^]+?]+");
        // and as the end of a range
        assertCollapsedAndLanguagePreserved("[+-]+?]++", "[+-]+?]+");
        assertCollapsedAndLanguagePreserved("[+-\\]+?]++", "[+-\\]+?]+");
        // an escaped character doesn't start a range
        assertCollapsedAndLanguagePreserved("[\\+-]++", "[\\+-]+");
        assertCollapsedAndLanguagePreserved("[\\]+?]++", "[\\]+?]+");
        // a surrogate pair is one character, so the '-' after it doesn't start another range
        String emoji = "\uD83D\uDE00";
        assertCollapsedAndLanguagePreserved("[a-" + emoji + "-]++", "[a-" + emoji + "-]+");
        assertCollapsedAndLanguagePreserved("[\\" + emoji + "-]++", "[\\" + emoji + "-]+");
        assertCollapsedAndLanguagePreserved("[a-" + emoji + "-]\"]+?\"", "[a-" + emoji + "-]\"]+?\"");
    }

    public void testCollapseConsecutiveQuantifiersEmptyAndSimplePatterns() {
        assertCollapsedAndLanguagePreserved("", "");
        assertCollapsedAndLanguagePreserved("abc", "abc");
        assertCollapsedAndLanguagePreserved(".", ".");
    }

    public void testCollapseConsecutiveQuantifiersTrailingBackslash() {
        assertCollapsedAndInvalidRegexHandled("a\\", "a\\");
    }

    public void testCollapseConsecutiveQuantifiersResetsOnNonQuantifier() {
        assertCollapsedAndLanguagePreserved("a++b++", "a+b+");
        assertCollapsedAndLanguagePreserved("a??z**", "a?z*");
    }

    public void testCollapseConsecutiveQuantifiersKeepsLiteralAtItemStart() {
        for (String start : new String[] { "", "(", "a|", "a&", ".*&", "a|(", "(a|", "~", "a~", "~~", "~(" }) {
            String end = start.contains("(") ? ")" : "";
            for (char literal : new char[] { '+', '*', '?' }) {
                // the first character is a literal, so a single quantifier after it is already collapsed
                for (char quantifier : new char[] { '+', '*', '?' }) {
                    String pattern = start + literal + quantifier + end;
                    assertCollapsedAndLanguagePreservedForAllSyntaxFlags(pattern, pattern);
                }
                // the quantifiers after the literal still collapse
                assertCollapsedAndLanguagePreservedForAllSyntaxFlags(start + literal + "+?" + end, start + literal + "*" + end);
                assertCollapsedAndLanguagePreservedForAllSyntaxFlags(start + literal + "+++" + end, start + literal + "+" + end);
            }
        }
    }

    public void testCollapseConsecutiveQuantifiersAfterEscapedOrQuotedItemStart() {
        // these characters don't start an item when they are escaped, quoted or in a character class
        for (String item : new String[] { "\\(", "\\|", "\\&", "\\~", "\"(\"", "\"~\"", "[(]", "[~]" }) {
            assertCollapsedAndLanguagePreservedForAllSyntaxFlags(item + "?+", item + "*");
            assertCollapsedAndLanguagePreservedForAllSyntaxFlags(item + "+++", item + "+");
        }
        // a closed group is an item, so the quantifiers after it collapse
        for (String group : new String[] { "()", "(a)" }) {
            assertCollapsedAndLanguagePreservedForAllSyntaxFlags(group + "?+", group + "*");
            assertCollapsedAndLanguagePreservedForAllSyntaxFlags(group + "+++", group + "+");
        }
    }

    public void testCollapseConsecutiveQuantifiersLiteralAtItemStartMatches() {
        assertMatches("?+", RegExp.ALL, new String[] { "?", "??" }, new String[] { "", "*" });
        assertMatches("*+", RegExp.ALL, new String[] { "*", "**" }, new String[] { "", "+" });
        assertMatches("(?+)", RegExp.ALL, new String[] { "?", "??" }, new String[] { "", "*" });
        assertMatches("a|?+", RegExp.ALL, new String[] { "a", "?", "??" }, new String[] { "", "*" });
        assertMatches("?*&?+", RegExp.ALL, new String[] { "?", "??" }, new String[] { "", "*" });
        // '~' is the complement operator
        assertMatches("~?+", RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT, new String[] { "*", "a" }, new String[] { "?" });
        // '~' is a literal
        assertMatches("~?+", RegExp.ALL, new String[] { "", "~", "~~" }, new String[] { "?", "*", "a" });
    }

    public void testCollapseConsecutiveQuantifiersBoundsLongStacksAtItemStart() {
        // too long to build uncollapsed, each quantifier doubles the automaton
        String stack = "+".repeat(500);
        for (String start : new String[] { "", "(", "a|", "a&", "~" }) {
            assertCollapsed(start + "?" + stack, start + "?+");
            assertCollapsed(start + stack, start + "++");
        }
        assertCollapsed("a" + stack, "a+");
    }

    public void testCollapseConsecutiveQuantifiersUnclosedQuoteOrClass() {
        assertCollapsedAndInvalidRegexHandled("\"+++", "\"+++");
        assertCollapsedAndInvalidRegexHandled("[+++", "[+++");
        for (String pattern : new String[] { "\"", "[", "[^", "[]", "[\\", "[+-", "[+-]", "[+-\\" }) {
            assertCollapsedAndInvalidRegexHandled(pattern, pattern);
        }
    }

    public void testCollapseConsecutiveQuantifiersNullPattern() {
        expectThrows(NullPointerException.class, () -> AutomatonQueries.collapseConsecutiveQuantifiers(null));
    }

    private static void assertCollapsed(String input, String expected) {
        assertEquals(expected, AutomatonQueries.collapseConsecutiveQuantifiers(input));
    }

    public void testToRegexpAutomatonReservesAndReleasesBreakerMemory() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        Term term = new Term("field", "a{100}b?c*");
        Automaton dfa = AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, breaker);
        assertTrue(dfa.isDeterministic());
        assertEquals("all reserved memory should be released after a successful build", 0, breaker.getUsed());
    }

    public void testToRegexpAutomatonWithoutBreakerMatchesLucene() {
        Term term = new Term("field", "a{3}b?c*|[x-z]+");
        Automaton dfa = AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, null);
        Automaton lucene = Operations.determinize(
            new RegExp(term.text(), RegExp.ALL, 0).toAutomaton(),
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
        );
        assertTrue(dfa.isDeterministic());
        assertTrue(AutomatonTestUtil.sameLanguage(lucene, dfa));
    }

    /** A repetition past the work limit is refused before anything is reserved, so it cannot trip the breaker. */
    public void testToRegexpAutomatonRefusesHugeRepetitionBeforeReserving() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(500));
        Term term = new Term("field", "a{10000000}");
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, breaker)
        );
        assertEquals("nothing is reserved for a pattern refused for its work", 0, breaker.getUsed());
        assertEquals("the breaker is not tripped by a pattern refused for its work", 0, breaker.getTrippedCount());
    }

    /** A repetition within the work limit whose predicted peak exceeds the breaker trips it before the build starts. */
    public void testToRegexpAutomatonTripsBreakerForLargeRepetitionBeforeBuild() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(50));
        Term term = new Term("field", "a{300000}");
        expectThrows(
            CircuitBreakingException.class,
            () -> AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, breaker)
        );
        assertEquals("no memory should remain reserved after the breaker trips", 0, breaker.getUsed());
    }

    /**
     * Lucene parses nested groups recursively, so a deep pattern overflows the stack while parsing; it must surface as a
     * client error, with and without a breaker.
     */
    public void testDeeplyNestedRegexpIsAClientError() {
        int depth = 20_000;
        Term term = new Term("field", "(".repeat(depth) + "a" + ")".repeat(depth));
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        for (CircuitBreaker maybeBreaker : new CircuitBreaker[] { breaker, null }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, maybeBreaker)
            );
            assertThat(e.getMessage(), containsString("too deeply nested"));
        }
        assertEquals(0, breaker.getUsed());
    }

    /** {@code ~} applies to the next item, so {@code a~bc} matches {@code a}, anything but {@code b}, then {@code c}. */
    public void testRegexpAutomataReadComplement() {
        Term term = new Term("field", "a~bc");
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        for (CircuitBreaker maybeBreaker : new CircuitBreaker[] { breaker, null }) {
            Automaton dfa = AutomatonQueries.toRegexpAutomaton(
                term,
                RegexpComplement.ALL,
                0,
                Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
                maybeBreaker
            );
            assertComplementOfB(dfa);
            ByteRunAutomaton bytes = AutomatonQueries.toRegexpByteRunAutomaton(
                "field",
                term.text(),
                RegexpComplement.ALL,
                0,
                Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
                maybeBreaker
            );
            assertTrue(bytes.run(new BytesRef("adc").bytes, 0, 3));
            assertFalse(bytes.run(new BytesRef("abc").bytes, 0, 3));
        }
        assertEquals(0, breaker.getUsed());
    }

    public void testRegexpQueryReadsComplement() {
        AutomatonQuery query = AutomatonQueries.regexpQuery(new Term("field", "a~bc"), RegexpComplement.ALL, 0, null);
        assertThat(query, not(instanceOf(RegexpQuery.class)));
        assertEquals("field:/a~bc/", query.toString());
        assertEquals("/a~bc/", query.toString("field"));
        assertSame(MultiTermQuery.CONSTANT_SCORE_BLENDED_REWRITE, query.getRewriteMethod());
        assertComplementOfB(Operations.determinize(query.getAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT));
    }

    /** Without the complement flag {@code ~} is a literal, and a pattern without {@code ~} needs no rewrite: both get Lucene's query. */
    public void testRegexpQueryWithoutComplementIsLucenes() {
        AutomatonQuery literal = AutomatonQueries.regexpQuery(new Term("field", "a~bc"), RegExp.ALL, 0, MultiTermQuery.DOC_VALUES_REWRITE);
        assertThat(literal, instanceOf(RegexpQuery.class));
        assertSame(MultiTermQuery.DOC_VALUES_REWRITE, literal.getRewriteMethod());
        Automaton dfa = Operations.determinize(literal.getAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        assertTrue(Operations.run(dfa, "a~bc"));
        assertFalse(Operations.run(dfa, "adc"));

        AutomatonQuery plain = AutomatonQueries.regexpQuery(new Term("field", "a.c"), RegexpComplement.ALL, 0, null);
        assertThat(plain, instanceOf(RegexpQuery.class));
        assertEquals(new RegexpQuery(new Term("field", "a.c")).toString(), plain.toString());
    }

    /** The query cache keys on {@code equals} and {@code hashCode}, so the same {@code ~} pattern must give equal queries. */
    public void testRegexpQueryWithComplementEquality() {
        AutomatonQuery query = AutomatonQueries.regexpQuery(new Term("field", "a~bc"), RegexpComplement.ALL, 0, null);
        AutomatonQuery same = AutomatonQueries.regexpQuery(new Term("field", "a~bc"), RegexpComplement.ALL, 0, null);
        assertEquals(query, same);
        assertEquals(query.hashCode(), same.hashCode());

        assertNotEquals(query, AutomatonQueries.regexpQuery(new Term("field", "a~bd"), RegexpComplement.ALL, 0, null));
        assertNotEquals(query, AutomatonQueries.regexpQuery(new Term("other", "a~bc"), RegexpComplement.ALL, 0, null));
        assertNotEquals(
            query,
            AutomatonQueries.regexpQuery(new Term("field", "a~bc"), RegexpComplement.ALL, 0, MultiTermQuery.DOC_VALUES_REWRITE)
        );
    }

    private static void assertComplementOfB(Automaton dfa) {
        assertTrue(Operations.run(dfa, "adc"));
        assertTrue(Operations.run(dfa, "ac"));
        assertTrue(Operations.run(dfa, "abbc"));
        assertFalse(Operations.run(dfa, "abc"));
    }

    private static void assertCollapsedAndLanguagePreserved(String pattern, String collapsed) {
        assertCollapsedAndLanguagePreserved(pattern, collapsed, RegExp.ALL);
    }

    private static void assertCollapsedAndLanguagePreserved(String pattern, String collapsed, int syntaxFlags) {
        assertCollapsed(pattern, collapsed);
        Automaton originalAutomaton = Operations.determinize(new RegExp(pattern, syntaxFlags).toAutomaton(), 10_000);
        Automaton collapsedAutomaton = Operations.determinize(new RegExp(collapsed, syntaxFlags).toAutomaton(), 10_000);
        assertTrue(
            "collapsed regex must accept the same language, pattern=["
                + pattern
                + "], collapsed=["
                + collapsed
                + "], syntaxFlags=["
                + syntaxFlags
                + "]",
            AutomatonTestUtil.sameLanguage(originalAutomaton, collapsedAutomaton)
        );
    }

    private static void assertCollapsedAndLanguagePreservedForAllSyntaxFlags(String pattern, String collapsed) {
        // the collapsing doesn't know the syntax flags, so it has to be right with '&' and '~' as operators and as literals
        for (int syntaxFlags : new int[] {
            RegExp.NONE,
            RegExp.ALL,
            RegExp.DEPRECATED_COMPLEMENT,
            RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT }) {
            assertCollapsedAndLanguagePreserved(pattern, collapsed, syntaxFlags);
        }
        // query_string collapses the pattern in the parser and again in the field type
        assertCollapsed(collapsed, collapsed);
    }

    private static void assertMatches(String pattern, int syntaxFlags, String[] matching, String[] notMatching) {
        String collapsed = AutomatonQueries.collapseConsecutiveQuantifiers(pattern);
        Automaton dfa = Operations.determinize(new RegExp(collapsed, syntaxFlags).toAutomaton(), 10_000);
        for (String s : matching) {
            assertTrue("[" + pattern + "] must match [" + s + "]", Operations.run(dfa, s));
        }
        for (String s : notMatching) {
            assertFalse("[" + pattern + "] must not match [" + s + "]", Operations.run(dfa, s));
        }
    }

    private void assertCollapsedAndInvalidRegexHandled(String pattern, String expectedCollapsed) {
        assertCollapsed(pattern, expectedCollapsed);
        Exception original = expectThrows(IllegalArgumentException.class, () -> new RegExp(pattern).toAutomaton());
        Exception reduced = expectThrows(IllegalArgumentException.class, () -> new RegExp(expectedCollapsed).toAutomaton());
        assertEquals(original.getMessage(), reduced.getMessage());
    }

    private static String toQuantifierStack(int value, int length, char[] quantifiers) {
        char[] stack = new char[length];
        for (int i = length - 1; i >= 0; i--) {
            stack[i] = quantifiers[value % quantifiers.length];
            value /= quantifiers.length;
        }
        return new String(stack);
    }

    private static char expectedCollapsedQuantifier(String stack) {
        boolean seenPlus = false;
        boolean seenStar = false;
        boolean seenQuestion = false;
        for (char c : stack.toCharArray()) {
            switch (c) {
                case '+' -> seenPlus = true;
                case '*' -> seenStar = true;
                case '?' -> seenQuestion = true;
                default -> throw new IllegalArgumentException("unexpected quantifier [" + c + "]");
            }
        }
        if (seenStar || (seenPlus && seenQuestion)) {
            return '*';
        }
        if (seenPlus) {
            return '+';
        }
        return '?';
    }

}
