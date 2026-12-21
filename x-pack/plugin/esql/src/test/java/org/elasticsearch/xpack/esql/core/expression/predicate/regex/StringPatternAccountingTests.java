/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression.predicate.regex;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.tests.util.automaton.AutomatonTestUtil;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.elasticsearch.xpack.esql.core.util.StringUtils.luceneWildcardToRegExp;
import static org.hamcrest.Matchers.equalTo;

/**
 * The automaton of a {@code LIKE} or {@code RLIKE} pattern is the one Lucene builds for it, built with its memory accounted.
 */
public class StringPatternAccountingTests extends ESTestCase {

    private static final List<String> REGEXES = List.of(
        "(a|b)*a(a|b){3}",
        ".*-prod",
        "error|warn(ing)?",
        "[a-f0-9]{8}",
        "é.+ü",
        "",
        "~(a*)"
    );
    private static final List<String> WILDCARDS = List.of("*-prod", "a?c*", "\\*literal", "é*ü?", "", "*", "plain", "a**b***", "\\***x");

    public void testAccountedRLikeIsWhatLuceneBuilds() {
        String regex = randomFrom(REGEXES);
        boolean ignoreCase = randomBoolean();
        assertAccountedIs(luceneRegex(regex, ignoreCase), new RLikePattern(regex), ignoreCase);
    }

    public void testAccountedWildcardIsWhatLuceneBuilds() {
        String wildcard = randomFrom(WILDCARDS);
        boolean ignoreCase = randomBoolean();
        assertAccountedIs(luceneWildcard(wildcard, ignoreCase), new WildcardPattern(wildcard), ignoreCase);
    }

    public void testAccountedRLikeListIsWhatLuceneBuilds() {
        List<String> regexes = randomNonEmptySubsetOf(REGEXES);
        boolean ignoreCase = randomBoolean();
        Automaton union = Operations.union(regexes.stream().map(r -> luceneRegex(r, ignoreCase)).toList());
        assertAccountedIs(
            Operations.determinize(union, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT),
            new RLikePatternList(regexes.stream().map(RLikePattern::new).toList()),
            ignoreCase
        );
    }

    public void testAccountedWildcardListIsWhatLuceneBuilds() {
        List<String> wildcards = randomNonEmptySubsetOf(WILDCARDS);
        boolean ignoreCase = randomBoolean();
        Automaton union = Operations.union(wildcards.stream().map(w -> luceneWildcard(w, ignoreCase)).toList());
        assertAccountedIs(
            Operations.determinize(union, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT),
            new WildcardPatternList(wildcards.stream().map(WildcardPattern::new).toList()),
            ignoreCase
        );
    }

    public void testEmptyListsMatchNothing() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        assertTrue(Operations.isEmpty(new RLikePatternList(List.of()).createAutomaton(false, breaker, "test")));
        assertTrue(Operations.isEmpty(new WildcardPatternList(List.of()).createAutomaton(false, breaker, "test")));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** A pattern whose deterministic automaton has thousands of states trips a small breaker, and leaves nothing on it. */
    public void testTripsBreaker() {
        AbstractStringPattern pattern = randomFrom(
            new RLikePattern("(a|b)*a(a|b){12}"),
            new WildcardPattern("*a????????????"),
            new RLikePatternList(List.of(new RLikePattern("x"), new RLikePattern("(a|b)*a(a|b){12}"))),
            new WildcardPatternList(List.of(new WildcardPattern("x"), new WildcardPattern("*a????????????")))
        );
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofKb(64));
        expectThrows(CircuitBreakingException.class, () -> pattern.createAutomaton(randomBoolean(), breaker, "test"));
        assertThat("nothing stays reserved", breaker.getUsed(), equalTo(0L));
    }

    /** A regex of a few characters for which Lucene links about a million transitions. */
    public void testShortRegexWithALargeNfaTripsBreaker() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        expectThrows(CircuitBreakingException.class, () -> new RLikePattern("x?{1000}").createAutomaton(false, breaker, "test"));
        assertThat("nothing stays reserved", breaker.getUsed(), equalTo(0L));
    }

    public void testWithoutABreakerTheBuildIsStillBounded() {
        AbstractStringPattern needsTooMuch = new RLikePattern("a") {
            @Override
            public Automaton createAutomaton(boolean ignoreCase, CircuitBreaker circuitBreaker, String label) {
                circuitBreaker.addEstimateBytesAndMaybeBreak(Long.MAX_VALUE / 2, label);
                throw new AssertionError("a budget of 5% of the heap can't fit this");
            }
        };
        var e = expectThrows(IllegalArgumentException.class, () -> needsTooMuch.createAutomaton(false));
        assertThat(e.getMessage(), equalTo("Pattern needs too much memory to build"));
        e = expectThrows(IllegalArgumentException.class, needsTooMuch::matchesAll);
        assertThat(e.getMessage(), equalTo("Pattern needs too much memory to build"));
    }

    /** The chain built for a wildcard accepts what the automata Lucene links for it accept. */
    public void testWildcardNfaIsWhatLuceneBuilds() {
        String[] pieces = { "*", "*", "?", "\\", "a", "b", "é", "\uD83D\uDE00", "\uD83D" };
        for (int i = 0; i < 500; i++) {
            StringBuilder wildcard = new StringBuilder();
            for (int length = between(0, 10); length > 0; length--) {
                wildcard.append(randomFrom(pieces));
            }
            Automaton lucene = WildcardQuery.toAutomaton(new Term(null, wildcard.toString()), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
            Automaton chain = Operations.determinize(WildcardPattern.toNfa(wildcard.toString()), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
            assertTrue(wildcard.toString(), AutomatonTestUtil.sameLanguage(lucene, chain));
        }
    }

    /** Lucene links a run of n stars with about n squared transitions; here it is one loop. */
    public void testALongRunOfStarsIsCheap() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        Automaton automaton = new WildcardPattern("*".repeat(between(5_000, 10_000))).createAutomaton(false, breaker, "test");
        assertTrue(Operations.isTotal(automaton));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** What a wildcard's automaton takes is known from its length, so a long one is refused before anything is built. */
    public void testLongWildcardIsRefusedByItsLength() {
        WildcardPattern pattern = new WildcardPattern("a".repeat(100_000) + "?");
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        expectThrows(CircuitBreakingException.class, () -> pattern.createAutomaton(false, breaker, "test"));
        assertThat(breaker.getUsed(), equalTo(0L));

        CircuitBreaker enough = newLimitedBreaker(ByteSizeValue.ofMb(16));
        assertThat(pattern.createAutomaton(false, enough, "test").getNumStates(), equalTo(100_002));
        assertThat(enough.getUsed(), equalTo(0L));
    }

    private static void assertAccountedIs(Automaton lucene, AbstractStringPattern pattern, boolean ignoreCase) {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        Automaton accounted = pattern.createAutomaton(ignoreCase, breaker, "test");
        assertTrue(accounted.isDeterministic());
        assertTrue(AutomatonTestUtil.sameLanguage(lucene, accounted));
        assertThat("nothing stays reserved", breaker.getUsed(), equalTo(0L));
        assertTrue("without a breaker at hand", AutomatonTestUtil.sameLanguage(lucene, pattern.createAutomaton(ignoreCase)));
    }

    /** {@link RLikePattern} as Lucene builds it with nothing accounted. */
    private static Automaton luceneRegex(String regex, boolean ignoreCase) {
        return Operations.determinize(
            new RegExp(regex, RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT, ignoreCase ? RegExp.CASE_INSENSITIVE : 0).toAutomaton(),
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
        );
    }

    /** {@link WildcardPattern} as Lucene builds it with nothing accounted. */
    private static Automaton luceneWildcard(String wildcard, boolean ignoreCase) {
        return ignoreCase
            ? Operations.determinize(
                new RegExp(luceneWildcardToRegExp(wildcard), RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT, RegExp.CASE_INSENSITIVE)
                    .toAutomaton(),
                Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
            )
            : WildcardQuery.toAutomaton(new Term(null, wildcard), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
    }
}
