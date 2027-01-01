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
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.lucene.RegexpComplement;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.lucene.search.cost.AutomatonQueryCostEstimator;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Helper functions for creating various forms of {@link AutomatonQuery}
 */
public class AutomatonQueries {

    /** Build an automaton query accepting all terms with the specified prefix, case insensitive. */
    public static Automaton caseInsensitivePrefix(String s) {
        List<Automaton> list = new ArrayList<>();
        Iterator<Integer> iter = s.codePoints().iterator();
        while (iter.hasNext()) {
            list.add(Automata.makeCaseInsensitiveChar(iter.next()));
        }
        list.add(Automata.makeAnyString());

        Automaton a = Operations.concatenate(list);
        // since all elements in the list should be deterministic already, the concatenation also is, so no need to determinized
        assert a.isDeterministic();
        return a;
    }

    /** Build an automaton query accepting all terms with the specified prefix, case insensitive. */
    public static AutomatonQuery caseInsensitivePrefixQuery(Term prefix) {
        return new CaseInsensitivePrefixQuery(prefix);
    }

    /** Build an automaton accepting all terms case insensitive. */
    public static AutomatonQuery caseInsensitiveTermQuery(Term term) {
        return new CaseInsensitiveTermQuery(term);
    }

    /** Build an automaton matching a wildcard pattern, case insensitive. */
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
     * If {@code circuitBreaker} is {@code null}, falls back to unguarded determinization.
     */
    public static Automaton toCaseInsensitiveWildcardAutomaton(Term wildcardquery, @Nullable CircuitBreaker circuitBreaker) {
        if (circuitBreaker == null) {
            return toCaseInsensitiveWildcardAutomaton(wildcardquery);
        }
        Automaton nfa = toCaseInsensitiveWildcardNFA(wildcardquery);
        return CircuitBreakingOperations.determinize(
            nfa,
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            circuitBreaker,
            ChildMemoryCircuitBreaker.CATEGORY_WILDCARD + "[ci]:" + wildcardquery.field()
        );
    }

    /**
     * Convert Lucene wildcard syntax into a case-sensitive automaton, checking a circuit breaker
     * during determinization to prevent OOM from huge automatons.
     * If {@code circuitBreaker} is {@code null}, falls back to unguarded determinization.
     */
    public static Automaton toWildcardAutomaton(Term wildcardquery, @Nullable CircuitBreaker circuitBreaker) {
        if (circuitBreaker == null) {
            return Operations.determinize(WildcardQuery.toAutomaton(wildcardquery), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        }
        Automaton nfa = toWildcardNFA(wildcardquery);
        return CircuitBreakingOperations.determinize(
            nfa,
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            circuitBreaker,
            ChildMemoryCircuitBreaker.CATEGORY_WILDCARD + ":" + wildcardquery.field()
        );
    }

    /**
     * Build a {@link ByteRunAutomaton} from a wildcard pattern. This is the same idea as
     * {@link #toWildcardAutomaton(Term, CircuitBreaker)} / {@link #toCaseInsensitiveWildcardAutomaton(Term, CircuitBreaker)} but with
     * one extra step, so when a breaker is supplied two steps are guarded: determinizing the pattern's NFA, and converting the DFA
     * into a {@code ByteRunAutomaton} (which expands it to UTF-8 and determinizes again).
     */
    public static ByteRunAutomaton toWildcardByteRunAutomaton(
        Term wildcardquery,
        boolean caseInsensitive,
        @Nullable CircuitBreaker circuitBreaker
    ) {
        if (circuitBreaker == null) {
            Automaton dfa = caseInsensitive
                ? toCaseInsensitiveWildcardAutomaton(wildcardquery)
                : Operations.determinize(WildcardQuery.toAutomaton(wildcardquery), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
            return new ByteRunAutomaton(dfa);
        }
        Automaton dfa = caseInsensitive
            ? toCaseInsensitiveWildcardAutomaton(wildcardquery, circuitBreaker)
            : toWildcardAutomaton(wildcardquery, circuitBreaker);
        String label = ChildMemoryCircuitBreaker.CATEGORY_WILDCARD + (caseInsensitive ? "[ci]:" : ":") + wildcardquery.field();
        return toByteRunAutomaton(dfa, circuitBreaker, label);
    }

    /**
     * Build a deterministic automaton from a regular expression, using the circuit breaker to avoid running
     * out of memory on huge patterns. Two steps can use a lot of heap and are each guarded:
     * - Building the NFA ({@link #buildRegexpNfa}), which can blow up while expanding bounded repetitions and is reserved
     *   step by step by {@link CircuitBreakingRegExp}
     * - Determinizing it into a DFA ({@link CircuitBreakingOperations#determinize}), which accounts for the DFA as it grows.
     * If either step would exceed the breaker's budget the query is rejected with a {@code CircuitBreakingException}.
     * If {@code circuitBreaker} is {@code null}, both steps run without accounting.
     */
    public static Automaton toRegexpAutomaton(
        Term term,
        int syntaxFlags,
        int matchFlags,
        int maxDeterminizedStates,
        @Nullable CircuitBreaker circuitBreaker
    ) {
        Automaton nfa = buildRegexpNfa(term.text(), syntaxFlags, matchFlags, circuitBreaker, term.field());
        if (circuitBreaker == null) {
            return Operations.determinize(nfa, maxDeterminizedStates);
        }
        return determinizeHoldingNfa(nfa, maxDeterminizedStates, circuitBreaker, "regexp:" + term.field());
    }

    /** Determinizes {@code nfa} with the DFA charged as it grows, holding the NFA itself on the breaker until it is done. */
    private static Automaton determinizeHoldingNfa(Automaton nfa, int maxDeterminizedStates, CircuitBreaker circuitBreaker, String label) {
        long held = nfa.ramBytesUsed();
        circuitBreaker.addEstimateBytesAndMaybeBreak(held, label);
        try {
            return CircuitBreakingOperations.determinize(nfa, maxDeterminizedStates, circuitBreaker, label);
        } finally {
            circuitBreaker.addWithoutBreaking(-held, label);
        }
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

        Automaton dfa = determinizeHoldingNfa(nfa, maxDeterminizedStates, circuitBreaker, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        return toByteRunAutomaton(dfa, circuitBreaker, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
    }

    /**
     * Builds a regexp query that reads {@code ~} as complement when {@code syntaxFlags} has
     * {@link RegexpComplement#COMPLEMENT}. Lucene 11 has no {@code ~}, so a pattern that may use it is built by
     * {@link RegexpComplement}; any other pattern gets Lucene's own query.
     * <p>
     * This path does not determinize the whole pattern, as Lucene 11's {@link RegexpQuery} does not; only each {@code ~}
     * operand is determinized, with the fixed limit Lucene 10 used. So {@code max_determinized_states} does not apply here.
     *
     * @param method the rewrite method, or {@code null} for Lucene's default
     */
    public static AutomatonQuery regexpQuery(Term term, int syntaxFlags, int matchFlags, @Nullable MultiTermQuery.RewriteMethod method) {
        MultiTermQuery.RewriteMethod rewriteMethod = method == null ? MultiTermQuery.CONSTANT_SCORE_BLENDED_REWRITE : method;
        if (RegexpComplement.mayUseComplement(term.text(), syntaxFlags) == false) {
            int luceneSyntaxFlags = syntaxFlags & ~RegexpComplement.COMPLEMENT;
            return new RegexpQuery(term, luceneSyntaxFlags, matchFlags, RegexpQuery.DEFAULT_PROVIDER, rewriteMethod);
        }
        return new ComplementRegexpQuery(term, RegexpComplement.toAutomaton(term.text(), syntaxFlags, matchFlags), rewriteMethod);
    }

    /** A regexp query whose pattern may use {@code ~}. It prints as Lucene's {@link RegexpQuery} does. */
    private static final class ComplementRegexpQuery extends AutomatonQuery {
        ComplementRegexpQuery(Term term, Automaton automaton, MultiTermQuery.RewriteMethod rewriteMethod) {
            super(term, automaton, false, rewriteMethod);
        }

        @Override
        public String toString(String field) {
            StringBuilder buffer = new StringBuilder();
            if (term.field().equals(field) == false) {
                buffer.append(term.field()).append(':');
            }
            return buffer.append('/').append(term.text()).append('/').toString();
        }
    }

    public static ByteRunAutomaton toByteRunAutomaton(Automaton automaton, @Nullable CircuitBreaker circuitBreaker, String category) {
        if (circuitBreaker == null) {
            return new ByteRunAutomaton(automaton);
        }
        long reservation = new AutomatonQueryCostEstimator(automaton.ramBytesUsed()).estimate();
        circuitBreaker.addEstimateBytesAndMaybeBreak(reservation, category);
        try {
            return new ByteRunAutomaton(automaton);
        } finally {
            circuitBreaker.addWithoutBreaking(-reservation, category);
        }
    }

    /**
     * Parse {@code pattern} into an NFA, with each step of the build reserved on {@code circuitBreaker} while it runs and
     * bounded by {@link CircuitBreakingRegExp#DEFAULT_WORK_LIMIT}. When {@code circuitBreaker} is {@code null} the NFA is
     * built without accounting. Either way {@code ~} is read as {@link RegexpComplement} reads it.
     */
    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    private static Automaton buildRegexpNfa(
        String pattern,
        int syntaxFlags,
        int matchFlags,
        @Nullable CircuitBreaker circuitBreaker,
        String field
    ) {
        try {
            if (circuitBreaker == null) {
                return RegexpComplement.parse(pattern, syntaxFlags, matchFlags).toAutomaton();
            }
            return new CircuitBreakingRegExp(pattern, syntaxFlags, matchFlags).toAutomaton(
                circuitBreaker,
                ChildMemoryCircuitBreaker.CATEGORY_REGEXP
            );
        } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
            // Lucene's parser recurses on nested groups; the pattern is the user's, so this is a client error, not an Error
            throw new IllegalArgumentException("The regex used in the regexp query on field [" + field + "] is too deeply nested");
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
                    automata.add(Automata.makeCaseInsensitiveChar(c));
            }
            i += length;
        }

        return Operations.concatenate(automata);
    }

    /**
     * Build the NFA for a case-sensitive wildcard pattern without determinizing.
     * This mirrors {@link WildcardQuery#toAutomaton(Term)} but stops before the determinize step.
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
            if (hasCharAt(pattern, i, '\\')) {
                i = nextCodePoint(pattern, i + 1);
            } else {
                i = nextCodePoint(pattern, i);
                if (hasCharAt(pattern, i, '-')) {
                    i++;
                    i = nextCodePoint(pattern, hasCharAt(pattern, i, '\\') ? i + 1 : i);
                }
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

}
