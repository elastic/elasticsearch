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
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;

import java.util.Locale;

import static org.apache.lucene.util.automaton.Operations.subsetOf;

public class AutomatonQueriesTests extends ESTestCase {

    public void testToCaseInsensitiveChar() {
        int codepoint = randomBoolean() ? randomInt(128) : randomUnicodeOfLength(1).codePointAt(0);
        Automaton automaton = AutomatonQueries.toCaseInsensitiveChar(codepoint);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(new String(Character.toChars(codepoint)));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        // only codepoints below 128 are converted to a case-insensitive automaton, so only test that for those cases
        if (codepoint <= 128) {
            int altCase = Character.isLowerCase(codepoint) ? Character.toUpperCase(codepoint) : Character.toLowerCase(codepoint);
            br = new BytesRef(new String(Character.toChars(altCase)));
            assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        }
    }

    public void testToCaseInsensitiveString() {
        String s = randomAlphaOfLengthBetween(10, 100);
        Automaton automaton = AutomatonQueries.toCaseInsensitiveString(s);
        assertTrue(automaton.isDeterministic());
        ByteRunAutomaton runAutomaton = new ByteRunAutomaton(automaton);
        BytesRef br = new BytesRef(s);
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));
        br = new BytesRef(randomBoolean() ? s.toLowerCase(Locale.ROOT) : s.toUpperCase(Locale.ROOT));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        // we cannot really upper/lowercase any random unicode string, for details
        // see restrictions in AutomatonQueries.toCaseInsensitiveChar, but we can
        // at least check the original string is accepted
        s = randomRealisticUnicodeOfLengthBetween(10, 100);
        automaton = AutomatonQueries.toCaseInsensitiveString(s);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef(s);
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        s = randomUnicodeOfLengthBetween(10, 100);
        automaton = AutomatonQueries.toCaseInsensitiveString(s);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef(s);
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

        // We cannot uppercase or lowercase any random unicode string.
        // For details see restrictions in AutomatonQueries.toCaseInsensitiveChar.
        // However, we can at least check the original string is accepted here.
        s = randomRealisticUnicodeOfLengthBetween(10, 100);
        automaton = AutomatonQueries.caseInsensitivePrefix(s);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef(s + randomRealisticUnicodeOfLengthBetween(10, 20));
        assertTrue(runAutomaton.run(br.bytes, br.offset, br.length));

        s = randomUnicodeOfLengthBetween(10, 100);
        automaton = AutomatonQueries.caseInsensitivePrefix(s);
        runAutomaton = new ByteRunAutomaton(automaton);
        br = new BytesRef(s + randomRealisticUnicodeOfLengthBetween(10, 20));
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
        // an escaped character can start a range
        assertCollapsedAndLanguagePreserved("[\\+-]+?]++", "[\\+-]+?]+");
        assertCollapsedAndLanguagePreserved("[\\]+?]++", "[\\]+?]+");
        // but an escaped backslash and a predefined class don't
        assertCollapsedAndLanguagePreserved("[\\\\-]++", "[\\\\-]+");
        for (char predefined : new char[] { 'd', 'D', 'w', 'W', 's', 'S' }) {
            assertCollapsedAndLanguagePreserved("[\\" + predefined + "-]++", "[\\" + predefined + "-]+");
        }
        // a surrogate pair is one character, so the '-' after it doesn't start another range
        String emoji = "\uD83D\uDE00";
        assertCollapsedAndLanguagePreserved("[a-" + emoji + "-]++", "[a-" + emoji + "-]+");
        assertCollapsedAndLanguagePreserved("[\\" + emoji + "-" + emoji + "-]++", "[\\" + emoji + "-" + emoji + "-]+");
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
        assertMatches("~?+", RegExp.ALL, new String[] { "*", "a" }, new String[] { "?" });
        // '~' is a literal
        assertMatches("~?+", RegExp.ALL & ~RegExp.COMPLEMENT, new String[] { "", "~", "~~" }, new String[] { "?", "*", "a" });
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

    public void testToRegexpAutomatonTripsBreakerForHugeRepetitionBeforeBuild() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(500));
        Term term = new Term("field", "a{10000000}");
        expectThrows(
            CircuitBreakingException.class,
            () -> AutomatonQueries.toRegexpAutomaton(term, RegExp.ALL, 0, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, breaker)
        );
        assertEquals("no memory should remain reserved after the breaker trips", 0, breaker.getUsed());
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
            sameLanguage(originalAutomaton, collapsedAutomaton)
        );
    }

    private static boolean sameLanguage(Automaton a1, Automaton a2) {
        if (a1 == a2) {
            return true;
        }
        Automaton normalizedA1 = Operations.removeDeadStates(a1);
        Automaton normalizedA2 = Operations.removeDeadStates(a2);
        return subsetOf(normalizedA2, normalizedA1) && subsetOf(normalizedA1, normalizedA2);
    }

    private static void assertCollapsedAndLanguagePreservedForAllSyntaxFlags(String pattern, String collapsed) {
        // the collapsing doesn't know the syntax flags, so it has to be right with '&' and '~' as operators and as literals
        for (int syntaxFlags : new int[] { RegExp.NONE, RegExp.ALL, RegExp.COMPLEMENT, RegExp.ALL & ~RegExp.COMPLEMENT }) {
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
