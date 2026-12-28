/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.util.automaton;

import org.apache.lucene.tests.util.automaton.AutomatonTestUtil;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.RegexpComplement;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp.Cost;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp.Shape;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class CircuitBreakingRegExpTests extends ESTestCase {

    private static final int FLAGS = RegexpComplement.ALL;

    /** One pattern per kind of parse-tree node, and the combinations whose sizes the costs model. */
    public void testSameLanguageAsLuceneForEveryKind() {
        for (String pattern : List.of(
            "a|bc|d",
            "abc",
            "ab(c|d)e",
            "(a|b)&(b|c)",
            "a?",
            "(ab)*",
            "a{3,}",
            "(ab){2,4}",
            "a{0,3}",
            "a{1,3}",
            "a{3}",
            "~(ab)",
            "[^a-c]",
            "x",
            "[a-f]",
            "[a-cx-z]",
            ".",
            "#",
            "\"quoted\"",
            "@",
            "<1-100>",
            "(a?){20}",
            "((a|b){2,3}){0,4}",
            "a+++",
            "#{3}",
            "#{0,3}",
            "#*",
            "(a?|b){2,5}c",
            "a*b?c+",
            "(x?){5}{3}",
            "(.*a.*)&(.*b.*)",
            "(ab|a){1,}",
            ""
        )) {
            assertSameLanguageAsLucene(pattern, FLAGS, 0);
        }
    }

    public void testSameLanguageAsLuceneWhenCaseInsensitive() {
        for (String pattern : List.of("AbC", "a[b-d]E", "(Ab|cD){2}", "[^A]x")) {
            assertSameLanguageAsLucene(pattern, FLAGS, RegExp.CASE_INSENSITIVE);
        }
    }

    public void testSameLanguageAsLuceneOnRandomRegexps() {
        int checked = 0;
        for (int i = 0; i < 500; i++) {
            if (sameLanguageAsLuceneIfBuildable(AutomatonTestUtil.randomRegexp(random()), null)) {
                checked++;
            }
        }
        assertThat(checked, greaterThanOrEqualTo(100));
    }

    /**
     * {@code randomRegexp} writes {@code . ? * + ( ) - [ ] |} on purpose and reaches {@code &}, {@code ~} and bounded
     * repeats only by chance, so the kinds with ported code and closed-form costs get random operands here, wrapped in each
     * operator in turn. Lucene's parser folds some compositions, {@code (ab)(cd)} into one string for instance, so a pattern
     * whose parsed kind is not the intended one is skipped rather than counted.
     */
    public void testSameLanguageAsLuceneOnComposedRegexps() {
        for (RegExp.Kind kind : List.of(
            RegExp.Kind.REGEXP_INTERSECTION,
            RegExp.Kind.REGEXP_AUTOMATON,
            RegExp.Kind.REGEXP_REPEAT_MINMAX,
            RegExp.Kind.REGEXP_REPEAT_MIN,
            RegExp.Kind.REGEXP_UNION,
            RegExp.Kind.REGEXP_CONCATENATION
        )) {
            int checked = 0;
            for (int i = 0; i < 100; i++) {
                if (sameLanguageAsLuceneIfBuildable(composed(kind), kind)) {
                    checked++;
                }
            }
            assertThat(kind + " patterns checked", checked, greaterThanOrEqualTo(20));
        }
    }

    private static String composed(RegExp.Kind kind) {
        String left = "(" + AutomatonTestUtil.randomRegexp(random()) + ")";
        String right = "(" + AutomatonTestUtil.randomRegexp(random()) + ")";
        int min = between(0, 3);
        return switch (kind) {
            case REGEXP_INTERSECTION -> left + "&" + right;
            // a ~X parses to a named automaton that stands for X
            case REGEXP_AUTOMATON -> "~" + left;
            case REGEXP_REPEAT_MINMAX -> left + "{" + min + "," + (min + between(0, 3)) + "}";
            case REGEXP_REPEAT_MIN -> left + "{" + min + ",}";
            case REGEXP_UNION -> left + "|" + right;
            case REGEXP_CONCATENATION -> left + right;
            default -> throw new AssertionError(kind);
        };
    }

    /**
     * Builds {@code pattern} with Lucene and with the charged compiler and asserts the same language and nothing left on
     * the breaker; returns false, asserting nothing, when Lucene cannot parse or determinize it, when it parses to a kind
     * other than {@code expectedKind} if one is given, or when the charged build refuses it as too complex.
     */
    private static boolean sameLanguageAsLuceneIfBuildable(String pattern, RegExp.Kind expectedKind) {
        int matchFlags = randomBoolean() ? 0 : RegExp.CASE_INSENSITIVE;
        RegexpComplement.Parsed lucene;
        try {
            lucene = RegexpComplement.parse(pattern, FLAGS, matchFlags);
        } catch (IllegalArgumentException e) {
            return false;
        }
        if (expectedKind != null && lucene.regExp().kind != expectedKind) {
            return false;
        }
        Automaton expected;
        try {
            expected = Operations.determinize(lucene.toAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        } catch (TooComplexToDeterminizeException | IllegalArgumentException e) {
            return false;
        }
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        Automaton actual;
        try {
            actual = new CircuitBreakingRegExp(pattern, FLAGS, matchFlags).toAutomaton(breaker, "test");
        } catch (TooComplexToDeterminizeException e) {
            return false;
        }
        assertEquals("everything charged while building [" + pattern + "] is released", 0L, breaker.getUsed());
        assertTrue(
            "same language as Lucene for [" + pattern + "]",
            AutomatonTestUtil.sameLanguage(expected, Operations.determinize(actual, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT))
        );
        return true;
    }

    /**
     * Every cost bounds the states and transitions of the automaton the Lucene operation returns. Operations trim dead states
     * before returning, so this checks the result rather than what was built on the way to it.
     */
    public void testCostsBoundTheBuiltAutomaton() {
        for (int i = 0; i < 300; i++) {
            Automaton a = AutomatonTestUtil.randomAutomaton(random());
            Automaton b = AutomatonTestUtil.randomAutomaton(random());
            Shape shape = Shape.of(a);
            int min = between(0, 12);
            int max = min + between(0, 12);
            assertBounds(CircuitBreakingRegExp.concatenateCost(new Automaton[] { a, b }), Operations.concatenate(List.of(a, b)), a);
            assertBounds(CircuitBreakingRegExp.unionCost(new Automaton[] { a, b }), Operations.union(List.of(a, b)), a);
            assertBounds(CircuitBreakingRegExp.optionalCost(shape), Operations.optional(a), a);
            assertBounds(CircuitBreakingRegExp.starCost(shape), Operations.repeat(a), a);
            assertBounds(CircuitBreakingRegExp.repeatCost(shape, min), Operations.repeat(a, min), a);
            assertBounds(CircuitBreakingRegExp.repeatCost(shape, min, max), Operations.repeat(a, min, max), a);
        }
    }

    /**
     * {@code copiesCost} is {@code concatenateCost} over identical pieces, in closed form: for any operand, count and tail,
     * the two must agree exactly.
     */
    public void testCopiesClosedFormMatchesTheLoop() {
        for (int i = 0; i < 200; i++) {
            long states = between(1, 50);
            Shape a = new Shape(states, between(0, 200), between(1, (int) states), between(0, 20), randomBoolean());
            int count = between(1, 1000);
            Shape tail = randomBoolean() ? null : new Shape(a.states() + 1, between(0, 300), a.accepts() + 1, a.initial(), true);
            Shape[] pieces = new Shape[tail == null ? count : count + 1];
            Arrays.fill(pieces, 0, count, a);
            if (tail != null) {
                pieces[count] = tail;
            }
            assertEquals(
                a + " x " + count + " then " + tail,
                CircuitBreakingRegExp.concatenateCost(pieces, pieces.length),
                CircuitBreakingRegExp.copiesCost(a, count, tail)
            );
        }
    }

    /**
     * For operands without dead states of their own, what Lucene trims from an operation's build is at most the copies'
     * unreachable initial states and the transitions leaving them, so the bounds stay within a small factor of what it
     * builds: a regression that over-reserves by an order of magnitude fails here.
     */
    public void testBoundsStayCloseToTheBuildForNamedOperands() {
        for (String operand : List.of("x", "x?", "[ab]", "ab|c", "(ab)*", "a?b?", "[acegikmoqsuwy]")) {
            Automaton a = new RegExp(operand).toAutomaton();
            Shape shape = Shape.of(a);
            int min = between(0, 100);
            int max = min + between(0, 100);
            assertClose(operand + "*", CircuitBreakingRegExp.starCost(shape), Operations.repeat(a), a);
            assertClose(operand + "{" + min + ",}", CircuitBreakingRegExp.repeatCost(shape, min), Operations.repeat(a, min), a);
            assertClose(
                operand + "{" + min + "," + max + "}",
                CircuitBreakingRegExp.repeatCost(shape, min, max),
                Operations.repeat(a, min, max),
                a
            );
        }
    }

    /**
     * Pieces that accept the empty string make a concatenation's transitions grow with the square of its length, which the
     * state count does not show. Sized so that the build fits in the test heap even if it were not charged.
     */
    public void testNullableRepeatsAreCharged() {
        assertTripsSmallAndReleases("x?{500}{2}", ByteSizeValue.ofMb(4));
    }

    /** An intersection with a complement written inside one pattern is a product, charged as it grows. */
    public void testIntersectionWithComplementIsCharged() {
        assertTripsSmallAndReleases("[ab]{200}&~((a|b)*b(a|b){10})", ByteSizeValue.ofMb(2));
    }

    /**
     * With enough breaker for its bookkeeping, an empty-language repeat is still refused for the time its copies take.
     * Sized so that without the per-copy work the build would still finish in well under a second.
     */
    public void testRepeatOfEmptyLanguageCountsItsCopiesAsWork() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp("#{0,20000000}", FLAGS, 0).toAutomaton(breaker, "test")
        );
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * An operand that accepts only the empty string adds no transitions when its copies are linked, but Lucene still walks
     * every later copy from each accept state, so the time grows with the square of the count while the automaton stays
     * tiny. The limit is lowered to keep the refused walk short; the same count of a one-character operand walks one copy
     * per accept state and fits.
     */
    public void testRepeatsOfTheEmptyStringCountTheirWalkAsWork() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        for (String pattern : List.of("(a{0}){20000}", "(a{0}){20000,}", "(a{0}){20000,20001}")) {
            expectThrows(
                TooComplexToDeterminizeException.class,
                () -> new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test", 100_000_000)
            );
            assertEquals(pattern, 0L, breaker.getUsed());
        }
        new CircuitBreakingRegExp("(a{1}){20000}", FLAGS, 0).toAutomaton(breaker, "test", 100_000_000);
        assertEquals(0L, breaker.getUsed());
    }

    /** A written-out concatenation is costed piece by piece, not by the closed form a repeat uses, and takes the same walk. */
    public void testConcatenationOfEmptyStringsCountsItsWalkAsWork() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp("(a{0})".repeat(20000), FLAGS, 0).toAutomaton(breaker, "test", 100_000_000)
        );
        assertEquals(0L, breaker.getUsed());
        new CircuitBreakingRegExp("(a{1})".repeat(20000), FLAGS, 0).toAutomaton(breaker, "test", 100_000_000);
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * An intersection's size is only known once it is built, so it is refused as soon as it outgrows the work left, even
     * when the breaker would let it continue. The limit is lowered to keep the refused product small.
     */
    public void testIntersectionIsBoundedByTheWorkLeft() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp("(x?){100}&(x?){100}", FLAGS, 0).toAutomaton(breaker, "test", 10_000_000)
        );
        assertEquals(0L, breaker.getUsed());
        new CircuitBreakingRegExp("(x?){10}&(x?){10}", FLAGS, 0).toAutomaton(breaker, "test", 10_000_000);
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * A complement copies the whole DFA it is given, and nested complements each copy the last, so how many fit is bounded
     * by the work left. The operand is parenthesised because {@code ~} binds tighter than a repeat: {@code ~x{2}} is
     * {@code (~x){2}}.
     */
    public void testNestedComplementsAreBoundedByTheWorkLeft() {
        String operand = "((a{100}){100})";
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        new CircuitBreakingRegExp("~~" + operand, FLAGS, 0).toAutomaton(breaker, "test", 20_000_000);
        assertEquals(0L, breaker.getUsed());
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp("~".repeat(20) + operand, FLAGS, 0).toAutomaton(breaker, "test", 20_000_000)
        );
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * A product that trims away to nothing still took the time to build, so the walk counts what was built before trimming.
     * Each product here pairs strings of {@code x} with strings that must end in {@code y}: every pair is reachable and none
     * accepts. Under the lowered limit one such product fits and three do not.
     */
    public void testProductsThatTrimAwayStillCountAsWork() {
        String piece = "((x?){20}&(x?){20}y)";
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        new CircuitBreakingRegExp(piece, FLAGS, 0).toAutomaton(breaker, "test", 5_000_000);
        expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp(piece + "|" + piece + "|" + piece, FLAGS, 0).toAutomaton(breaker, "test", 5_000_000)
        );
        assertEquals(0L, breaker.getUsed());
    }

    /** Repeating an empty language builds nothing, but Lucene still allocates per copy. */
    public void testRepeatOfEmptyLanguageIsCharged() {
        for (String pattern : List.of("#{200000000}", "#{200000000,}", "#{0,5000000}")) {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
            expectThrows(CircuitBreakingException.class, () -> new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test"));
            assertEquals(0L, breaker.getUsed());
        }
    }

    /**
     * Each stacked quantifier roughly doubles what the one inside it built; the doubling is charged step by step. Sized so
     * that the build fits in the test heap even if it were not charged.
     */
    public void testStackedQuantifiersAreCharged() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        expectThrows(
            CircuitBreakingException.class,
            () -> new CircuitBreakingRegExp("a" + "+".repeat(16), FLAGS, 0).toAutomaton(breaker, "test")
        );
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Optional copies are linked by scanning everything built so far, so their work grows with the square of the count while
     * the output stays small. The work limit refuses them before Lucene starts. Sized so that without the check the build
     * would still finish in about a second, and the test would fail rather than hang.
     */
    public void testConstructionWorkIsBounded() {
        Cost cost = CircuitBreakingRegExp.repeatCost(Shape.of(Automata.makeChar('x')), 0, 20_000);
        assertThat(cost.work(), greaterThan((long) CircuitBreakingRegExp.DEFAULT_WORK_LIMIT));
        for (String pattern : List.of("x{0,20000}", "((a?){50}){0,100}")) {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
            expectThrows(
                TooComplexToDeterminizeException.class,
                () -> new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test")
            );
            assertEquals(0L, breaker.getUsed());
        }
    }

    public void testOrdinaryBoundedRepeatsFitTheWorkLimit() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        for (String pattern : List.of(
            "[a-z]{1,64}",
            ".{0,2000}",
            "(foo|bar){0,50}",
            "[0-9]{4}-[0-9]{2}-[0-9]{2}",
            ".{0,10000}",
            "[a-z]{0,12000}",
            "(x?){1000}"
        )) {
            new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test");
            assertEquals(0L, breaker.getUsed());
        }
    }

    /** The walk is iterative, so a long run of character classes, which Lucene parses iteratively, builds on a small stack. */
    public void testLongConcatenationBuildsOnASmallStack() throws InterruptedException {
        String pattern = "[^a]".repeat(50_000);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicReference<Automaton> built = new AtomicReference<>();
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        Thread thread = new Thread(null, () -> {
            try {
                built.set(new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test"));
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "small-stack-regex", 256 * 1024);
        thread.setDaemon(true);
        thread.start();
        thread.join(TimeValue.timeValueSeconds(30).millis());
        assertFalse("regex compilation did not finish", thread.isAlive());
        assertNull(thrown.get());
        assertEquals(0L, breaker.getUsed());
        assertTrue(Operations.run(Operations.determinize(built.get(), Integer.MAX_VALUE), "b".repeat(50_000)));
    }

    public void testUnknownNamedAutomatonIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new CircuitBreakingRegExp("<foo>", FLAGS, 0).toAutomaton(newLimitedBreaker(ByteSizeValue.ofMb(1)), "test")
        );
        assertEquals("'foo' not found", e.getMessage());
    }

    /**
     * A name the user wrote is not found, even when a {@code ~X} in the same pattern would get that name, and the complement
     * built before the failure is released.
     */
    public void testUserNamedAutomatonNextToComplementIsRejected() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new CircuitBreakingRegExp("~a<complement0>", FLAGS, 0).toAutomaton(breaker, "test")
        );
        assertEquals("'complement0' not found", e.getMessage());
        assertEquals("the complement built before the failure is released", 0L, breaker.getUsed());
    }

    /** Without the complement flag, {@code ~} is a plain character. */
    public void testTildeIsLiteralWithoutTheComplementFlag() {
        Automaton built = new CircuitBreakingRegExp("~(ab)", RegExp.ALL, 0).toAutomaton(newLimitedBreaker(ByteSizeValue.ofMb(1)), "test");
        Automaton dfa = Operations.determinize(built, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        assertTrue(Operations.run(dfa, "~ab"));
        assertFalse(Operations.run(dfa, "b"));
    }

    /**
     * A pattern refused for its work gets Lucene's exception, whose type name is what REST responses and other nodes see, and a
     * pattern without {@code ~} is named in the message as written.
     */
    public void testTooComplexKeepsLuceneType() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        String plain = "(x?){100}&(x?){100}";
        for (String pattern : List.of("~".repeat(20) + "((a{100}){100})", plain)) {
            TooComplexToDeterminizeException e = expectThrows(
                TooComplexToDeterminizeException.class,
                () -> new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(breaker, "test", 10_000_000)
            );
            assertEquals(10_000_000, e.getDeterminizeWorkLimit());
            assertEquals("too_complex_to_determinize_exception", ElasticsearchException.getExceptionName(e));
        }
        TooComplexToDeterminizeException e = expectThrows(
            TooComplexToDeterminizeException.class,
            () -> new CircuitBreakingRegExp(plain, FLAGS, 0).toAutomaton(breaker, "test", 10_000_000)
        );
        assertEquals("Determinizing " + plain + " would require more than 10000000 effort.", e.getMessage());
        assertEquals(0L, breaker.getUsed());
    }

    private static void assertSameLanguageAsLucene(String pattern, int syntaxFlags, int matchFlags) {
        Automaton expected = Operations.determinize(
            RegexpComplement.toAutomaton(pattern, syntaxFlags, matchFlags),
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
        );
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        Automaton actual = new CircuitBreakingRegExp(pattern, syntaxFlags, matchFlags).toAutomaton(breaker, "test");
        assertEquals("everything charged while building [" + pattern + "] is released", 0L, breaker.getUsed());
        assertTrue(
            "same language as Lucene for [" + pattern + "]",
            AutomatonTestUtil.sameLanguage(expected, Operations.determinize(actual, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT))
        );
    }

    private static void assertTripsSmallAndReleases(String pattern, ByteSizeValue small) {
        CircuitBreaker tight = newLimitedBreaker(small);
        expectThrows(CircuitBreakingException.class, () -> new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(tight, "test"));
        assertEquals("everything reserved is released on failure", 0L, tight.getUsed());
        CircuitBreaker roomy = newLimitedBreaker(ByteSizeValue.ofGb(1));
        Automaton built = new CircuitBreakingRegExp(pattern, FLAGS, 0).toAutomaton(roomy, "test");
        assertTrue(built.getNumStates() > 0);
        assertEquals("everything reserved is released after the build", 0L, roomy.getUsed());
    }

    /** The bound covers the build and stays within three times it, give or take a few states and transitions. */
    private static void assertClose(String what, Cost cost, Automaton built, Automaton operand) {
        assertBounds(cost, built, operand);
        if (built == operand) {
            return;
        }
        assertThat(what + " states", cost.states(), lessThanOrEqualTo(3L * built.getNumStates() + 3));
        assertThat(what + " transitions", cost.transitions(), lessThanOrEqualTo(3L * built.getNumTransitions() + 3));
    }

    /** An operation that returns its operand unchanged allocates nothing, so there is nothing to bound. */
    private static void assertBounds(Cost cost, Automaton built, Automaton operand) {
        if (built == operand) {
            return;
        }
        assertThat("states", cost.states(), greaterThanOrEqualTo((long) built.getNumStates()));
        assertThat("transitions", cost.transitions(), greaterThanOrEqualTo((long) built.getNumTransitions()));
    }
}
