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
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.MinimizationOperations;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.lucene.search.cost.RegexpNfaRamEstimator;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Helper functions for creating various forms of {@link AutomatonQuery}
 */
public class AutomatonQueries {

    /** Build an automaton query accepting all terms with the specified prefix, ASCII case insensitive. */
    public static Automaton caseInsensitivePrefix(String s) {
        List<Automaton> list = new ArrayList<>();
        Iterator<Integer> iter = s.codePoints().iterator();
        while (iter.hasNext()) {
            list.add(toCaseInsensitiveChar(iter.next()));
        }
        list.add(Automata.makeAnyString());

        Automaton a = Operations.concatenate(list);
        // since all elements in the list should be deterministic already, the concatenation also is, so no need to determinized
        assert a.isDeterministic();
        a = MinimizationOperations.minimize(a, 0);
        assert a.isDeterministic();
        return a;
    }

    /** Build an automaton query accepting all terms with the specified prefix, ASCII case insensitive. */
    public static AutomatonQuery caseInsensitivePrefixQuery(Term prefix) {
        return new CaseInsensitivePrefixQuery(prefix);
    }

    /** Build an automaton accepting all terms ASCII case insensitive. */
    public static AutomatonQuery caseInsensitiveTermQuery(Term term) {
        return new CaseInsensitiveTermQuery(term);
    }

    /** Build an automaton matching a wildcard pattern, ASCII case insensitive. */
    public static AutomatonQuery caseInsensitiveWildcardQuery(Term wildcardquery) {
        return new CaseInsensitiveWildcardQuery(wildcardquery);
    }

    /** String equality with support for wildcards */
    public static final char WILDCARD_STRING = '*';

    /** Char equality with support for wildcards */
    public static final char WILDCARD_CHAR = '?';

    /** Escape character */
    public static final char WILDCARD_ESCAPE = '\\';

    /**
     * Convert Lucene wildcard syntax into an automaton.
     */
    public static Automaton toCaseInsensitiveWildcardAutomaton(Term wildcardquery) {
        Automaton nfa = toCaseInsensitiveWildcardNFA(wildcardquery);
        return Operations.determinize(nfa, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
    }

    /**
     * Convert Lucene wildcard syntax into an automaton, checking a circuit breaker
     * during determinization to prevent OOM from huge automatons.
     */
    public static Automaton toCaseInsensitiveWildcardAutomaton(Term wildcardquery, CircuitBreaker circuitBreaker) {
        Automaton nfa = toCaseInsensitiveWildcardNFA(wildcardquery);
        return CircuitBreakingOperations.determinize(
            nfa,
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            circuitBreaker,
            "wildcard-ci:" + wildcardquery.field()
        );
    }

    /**
     * Convert Lucene wildcard syntax into a case-sensitive automaton, checking a circuit breaker
     * during determinization to prevent OOM from huge automatons.
     */
    public static Automaton toWildcardAutomaton(Term wildcardquery, CircuitBreaker circuitBreaker) {
        Automaton nfa = toWildcardNFA(wildcardquery);
        return CircuitBreakingOperations.determinize(
            nfa,
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            circuitBreaker,
            "wildcard:" + wildcardquery.field()
        );
    }

    /**
     * Build a deterministic automaton from a regular expression, using the circuit breaker to avoid running
     * out of memory on huge patterns. Two steps can use a lot of heap and are each guarded:
     * - Building the NFA ({@link #buildRegexpNfa}), which can blow up while expanding bounded repetitions
     * - Determinizing it into a DFA ({@link CircuitBreakingOperations#determinize}), which accounts for the DFA as it grows.
     * If either step would exceed the breaker's budget the query is rejected with a {@code CircuitBreakingException}.
     */
    public static Automaton toRegexpAutomaton(
        Term term,
        int syntaxFlags,
        int matchFlags,
        int maxDeterminizedStates,
        CircuitBreaker circuitBreaker
    ) {
        Automaton nfa = buildRegexpNfa(term.text(), syntaxFlags, matchFlags, circuitBreaker, term.field());
        return CircuitBreakingOperations.determinize(nfa, maxDeterminizedStates, circuitBreaker, "regexp:" + term.field());
    }

    /**
     * Build a {@link ByteRunAutomaton} from a regular expression for the doc-values / script paths. This is the
     * same idea as {@link #toRegexpAutomaton(Term, int, int, int, CircuitBreaker)} but with one extra step, so
     * when a breaker is supplied three steps are guarded: building the NFA, determinizing it, and converting the
     * DFA into a {@code ByteRunAutomaton} (which expands it to UTF-8 and determinizes again).
     */
    public static ByteRunAutomaton toRegexpByteRunAutomaton(
        String field,
        String pattern,
        int syntaxFlags,
        int matchFlags,
        int maxDeterminizedStates,
        @Nullable CircuitBreaker circuitBreaker
    ) {
        Automaton nfa = buildRegexpNfa(pattern, syntaxFlags, matchFlags, circuitBreaker, field);
        if (circuitBreaker == null) {
            return new ByteRunAutomaton(Operations.determinize(nfa, maxDeterminizedStates));
        }

        Automaton dfa = CircuitBreakingOperations.determinize(nfa, maxDeterminizedStates, circuitBreaker, "regexp:" + field);
        return new ByteRunAutomaton(dfa);
    }

    /**
     * Parse {@code pattern} into an NFA via {@link RegExp#toAutomaton()}, reserving a slight over-estimate of
     * the build's peak heap on {@code circuitBreaker} beforehand and releasing it once the NFA is built. When
     * {@code circuitBreaker} is {@code null} the NFA is built without accounting.
     */
    private static Automaton buildRegexpNfa(
        String pattern,
        int syntaxFlags,
        int matchFlags,
        @Nullable CircuitBreaker circuitBreaker,
        String field
    ) {
        RegExp re = new RegExp(pattern, syntaxFlags, matchFlags);
        if (circuitBreaker == null) {
            return re.toAutomaton();
        }
        final long reservation = RegexpNfaRamEstimator.estimateRamBytes(re);
        circuitBreaker.addEstimateBytesAndMaybeBreak(reservation, "regexp:" + field);
        try {
            return re.toAutomaton();
        } finally {
            circuitBreaker.addWithoutBreaking(-reservation);
        }
    }

    /**
     * Build the NFA for a case-insensitive wildcard pattern without determinizing.
     */
    @SuppressWarnings("fallthrough")
    static Automaton toCaseInsensitiveWildcardNFA(Term wildcardquery) {
        List<Automaton> automata = new ArrayList<>();

        String wildcardText = wildcardquery.text();

        for (int i = 0; i < wildcardText.length();) {
            final int c = wildcardText.codePointAt(i);
            int length = Character.charCount(c);
            switch (c) {
                case WILDCARD_STRING:
                    automata.add(Automata.makeAnyString());
                    break;
                case WILDCARD_CHAR:
                    automata.add(Automata.makeAnyChar());
                    break;
                case WILDCARD_ESCAPE:
                    // add the next codepoint instead, if it exists
                    if (i + length < wildcardText.length()) {
                        final int nextChar = wildcardText.codePointAt(i + length);
                        length += Character.charCount(nextChar);
                        automata.add(Automata.makeChar(nextChar));
                        break;
                    } // else fallthru, lenient parsing with a trailing \
                default:
                    automata.add(toCaseInsensitiveChar(c));
            }
            i += length;
        }

        return Operations.concatenate(automata);
    }

    /**
     * Build the NFA for a case-sensitive wildcard pattern without determinizing.
     */
    @SuppressWarnings("fallthrough")
    public static Automaton toWildcardNFA(Term wildcardquery) {
        List<Automaton> automata = new ArrayList<>();

        String wildcardText = wildcardquery.text();

        for (int i = 0; i < wildcardText.length();) {
            final int c = wildcardText.codePointAt(i);
            int length = Character.charCount(c);
            switch (c) {
                case WILDCARD_STRING:
                    automata.add(Automata.makeAnyString());
                    break;
                case WILDCARD_CHAR:
                    automata.add(Automata.makeAnyChar());
                    break;
                case WILDCARD_ESCAPE:
                    // add the next codepoint instead, if it exists
                    if (i + length < wildcardText.length()) {
                        final int nextChar = wildcardText.codePointAt(i + length);
                        length += Character.charCount(nextChar);
                        automata.add(Automata.makeChar(nextChar));
                        break;
                    } // else fallthru, lenient parsing with a trailing \
                default:
                    automata.add(Automata.makeChar(c));
            }
            i += length;
        }

        return Operations.concatenate(automata);
    }

    protected static Automaton toCaseInsensitiveString(BytesRef br) {
        return toCaseInsensitiveString(br.utf8ToString());
    }

    public static Automaton toCaseInsensitiveString(String s) {
        List<Automaton> list = new ArrayList<>();
        Iterator<Integer> iter = s.codePoints().iterator();
        while (iter.hasNext()) {
            list.add(toCaseInsensitiveChar(iter.next()));
        }

        Automaton a = Operations.concatenate(list);
        // concatenating deterministic automata should result in a deterministic automaton. No need to determinize here.
        assert a.isDeterministic();
        a = MinimizationOperations.minimize(a, 0);
        return a;
    }

    /**
     * Collapses consecutive repetition operators ({@code +}, {@code *}, {@code ?}) in a Lucene regex
     * pattern down to a single, language-equivalent operator. Stacking quantifiers is always
     * semantically redundant (e.g. {@code x+++} = {@code x+}, {@code x+?} = {@code x*}) and causes
     * exponential NFA state growth in {@link org.apache.lucene.util.automaton.RegExp#toAutomaton()},
     * leading to OOM.
     * <p>
     * The scan respects escape sequences ({@code \+}), character classes ({@code [+*?]}), and
     * Lucene quoted strings ({@code "+++"}) where these characters are literals. An operator character
     * that starts an item (at the start of the pattern or after {@code (}, {@code |}, {@code &} or
     * {@code ~}) is a literal too, so it is kept and only the operators after it are collapsed.
     *
     * @param pattern the raw regex pattern string
     * @return the pattern with redundant consecutive quantifiers collapsed
     * @throws NullPointerException if {@code pattern} is {@code null}
     */
    public static String collapseConsecutiveQuantifiers(String pattern) {
        Objects.requireNonNull(pattern, "pattern must not be null");
        final int length = pattern.length();
        StringBuilder sb = new StringBuilder(length);
        boolean prevWasQuantifier = false;
        boolean atItemStart = true;
        for (int i = 0; i < length;) {
            char c = pattern.charAt(i);
            if (atItemStart == false && isRepetitionOperator(c)) {
                if (prevWasQuantifier == false) {
                    sb.append(c);
                    prevWasQuantifier = true;
                } else {
                    int previousQuantifierIndex = sb.length() - 1;
                    sb.setCharAt(previousQuantifierIndex, collapseConsecutiveQuantifierPair(sb.charAt(previousQuantifierIndex), c));
                }
                i++;
            } else {
                int end = Math.min(endOfToken(pattern, i), length);
                sb.append(pattern, i, end);
                prevWasQuantifier = false;
                // '&' and '~' are operators only with some syntax flags. If they are literals here, one more quantifier is kept,
                // which doesn't change what the pattern matches.
                atItemStart = c == '(' || c == '|' || c == '&' || c == '~';
                i = end;
            }
        }
        return sb.toString();
    }

    /**
     * Returns the index after the escape, quoted string, character class or single character that starts at {@code start}.
     * It can be past the end of the pattern if the token is not closed.
     */
    private static int endOfToken(String pattern, int start) {
        char c = pattern.charAt(start);
        if (c == '\\') {
            return nextCodePoint(pattern, start + 1);
        }
        if (c == '"') {
            // a backslash is a literal in a quoted string
            int close = pattern.indexOf('"', start + 1);
            return close == -1 ? pattern.length() : close + 1;
        }
        if (c == '[') {
            return endOfCharClass(pattern, start);
        }
        return nextCodePoint(pattern, start);
    }

    /** Ends the class where {@code RegExp} does: a {@code ]} that is its first character or the end of a range is a literal. */
    private static int endOfCharClass(String pattern, int start) {
        int i = start + 1;
        if (hasCharAt(pattern, i, '^')) {
            i++;
        }
        do {
            boolean canStartRange = true;
            if (hasCharAt(pattern, i, '\\')) {
                i++;
                // an escaped backslash or a predefined class like \d doesn't start a range, any other escaped character can
                canStartRange = i < pattern.length() && "\\dDwWsS".indexOf(pattern.charAt(i)) == -1;
            }
            i = nextCodePoint(pattern, i);
            if (canStartRange && hasCharAt(pattern, i, '-')) {
                i++;
                i = nextCodePoint(pattern, hasCharAt(pattern, i, '\\') ? i + 1 : i);
            }
        } while (i < pattern.length() && pattern.charAt(i) != ']');
        return i + 1;
    }

    private static int nextCodePoint(String pattern, int index) {
        return index < pattern.length() ? index + Character.charCount(pattern.codePointAt(index)) : index + 1;
    }

    private static boolean hasCharAt(String pattern, int index, char c) {
        return index < pattern.length() && pattern.charAt(index) == c;
    }

    private static char collapseConsecutiveQuantifierPair(char existing, char incoming) {
        assert isRepetitionOperator(existing) && isRepetitionOperator(incoming)
            : "expected repetition operators but got [" + existing + "] and [" + incoming + "]";
        if (existing == incoming) {
            return existing;
        }
        return '*';
    }

    private static boolean isRepetitionOperator(char c) {
        return c == '+' || c == '*' || c == '?';
    }

    public static Automaton toCaseInsensitiveChar(int codepoint) {
        Automaton case1 = Automata.makeChar(codepoint);
        if (codepoint > 128) {
            return case1;
        }
        int altCase = Character.isLowerCase(codepoint) ? Character.toUpperCase(codepoint) : Character.toLowerCase(codepoint);
        Automaton result;
        if (altCase != codepoint) {
            result = Operations.union(case1, Automata.makeChar(altCase));
            // this automaton should always be deterministic, no need to determinize
            result = MinimizationOperations.minimize(result, 0);
            assert result.isDeterministic();
        } else {
            result = case1;
        }
        return result;
    }
}
