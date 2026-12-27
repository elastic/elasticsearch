/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression.predicate.regex;

import org.apache.lucene.util.IntsRef;
import org.apache.lucene.util.UnicodeUtil;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeStringRenderable;
import org.elasticsearch.xpack.esql.core.tree.Source;

public abstract class AbstractStringPattern implements StringPattern, NodeStringRenderable {

    private static final Logger logger = LogManager.getLogger(AbstractStringPattern.class);

    /**
     * Default-safe rendering: quote the whole pattern and route it through the mapper as a single
     * identifier token. Subclasses override to preserve structure (wildcard / regex metacharacters,
     * list shape). Under {@link NodeStringMapper#IDENTITY} this is the raw quoted pattern.
     */
    @Override
    public void nodeString(StringBuilder sb, Node.NodeStringFormat format, NodeStringMapper mapper) {
        sb.append('"').append(mapper.column(pattern())).append('"');
    }

    /** Names the memory of a pattern's automaton on a circuit breaker. */
    public static final String BREAKER_LABEL = "esql_pattern_automaton";

    private Automaton automaton;

    /**
     * The automaton that accepts what this pattern matches, as code points, for a caller with no circuit breaker at hand.
     */
    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    public final Automaton createAutomaton(boolean ignoreCase) {
        try {
            return doCreateAutomaton(ignoreCase);
        } catch (TooComplexToDeterminizeException e) {
            throw new IllegalArgumentException("Pattern was too complex to determinize", e);
        } catch (FoldContext.FoldTooMuchMemoryException e) {
            throw new IllegalArgumentException("Pattern needs too much memory to build", e);
        } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
            throw new IllegalArgumentException("Pattern nesting is too deep to evaluate", e);
        }
    }

    /**
     * The automaton of {@link #createAutomaton(boolean)}, built with every step accounted on {@code circuitBreaker}, as a
     * shard builds the automaton of a {@code regexp} or {@code wildcard} query. Nothing stays reserved once it returns; the
     * caller accounts the automaton it gets.
     *
     * @throws TooComplexToDeterminizeException if building or determinizing the automaton takes too much work
     */
    public abstract Automaton createAutomaton(boolean ignoreCase, CircuitBreaker circuitBreaker, String label);

    /**
     * Bounds the build the way constant folding is bounded: by a fold budget of its own, held only while the automaton is
     * built. A subclass that overrides this builds without one.
     */
    protected Automaton doCreateAutomaton(boolean ignoreCase) {
        return createAutomaton(ignoreCase, FoldContext.small().circuitBreakerView(Source.EMPTY), BREAKER_LABEL);
    }

    /**
     * Determinizes {@code nfa} with the DFA charged to {@code circuitBreaker} as it grows, holding the NFA on the breaker
     * until it is done. Nothing stays reserved once it returns.
     */
    protected static Automaton determinize(Automaton nfa, CircuitBreaker circuitBreaker, String label) {
        long held = nfa.ramBytesUsed();
        circuitBreaker.addEstimateBytesAndMaybeBreak(held, label);
        try {
            return CircuitBreakingOperations.determinize(nfa, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT, circuitBreaker, label);
        } finally {
            circuitBreaker.addWithoutBreaking(-held, label);
        }
    }

    private Automaton automaton() {
        if (automaton == null) {
            automaton = createAutomaton(false);
        }
        return automaton;
    }

    @Override
    public boolean matchesAll() {
        return Operations.isTotal(automaton());
    }

    @Override
    public String exactMatch() {
        return exactMatch(automaton());
    }

    /**
     * The only string {@code a} accepts, or null if it accepts none or several. A string with a surrogate code point, as
     * RE2's {@code \x{D800}} names, is null too: it is in no valid UTF-8 and so in no indexed value, but as a keyword it
     * would encode to U+FFFD and match that, so it is matched as a pattern, which no value matches.
     */
    public static String exactMatch(Automaton a) {
        if (a.getNumStates() == 0) { // workaround for https://github.com/elastic/elasticsearch/pull/128887
            return null; // Empty automaton has no matches
        }
        IntsRef singleton = Operations.getSingleton(a);
        if (singleton == null) {
            return null;
        }
        for (int i = singleton.offset; i < singleton.offset + singleton.length; i++) {
            if (singleton.ints[i] >= Character.MIN_SURROGATE && singleton.ints[i] <= Character.MAX_SURROGATE) {
                return null;
            }
        }
        return UnicodeUtil.newString(singleton.ints, singleton.offset, singleton.length);
    }

    /**
     * Returns the longest string that prefixes every string accepted by this pattern,
     * using Lucene's {@link Operations#getCommonPrefix}. Returns {@code null} if the
     * common prefix is empty (e.g. the pattern starts with a wildcard).
     */
    public String extractPrefix() {
        Automaton a = automaton();
        if (a.getNumStates() == 0) {
            return null;
        }
        Automaton clean = Operations.removeDeadStates(a);
        if (clean.getNumStates() == 0) {
            return null;
        }
        String prefix = Operations.getCommonPrefix(clean);
        return prefix.isEmpty() ? null : prefix;
    }

    /**
     * Returns the longest string that suffixes every string accepted by this pattern.
     * Computed by reversing the automaton and extracting the common prefix of the reversed
     * language, then reversing the result. Returns {@code null} if the common suffix is empty
     * or the reversed automaton is too complex to determinize.
     */
    public String extractSuffix() {
        Automaton a = automaton();
        if (a.getNumStates() == 0) {
            return null;
        }
        Automaton reversed;
        try {
            reversed = Operations.determinize(Operations.reverse(a), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        } catch (TooComplexToDeterminizeException e) {
            logger.debug("reversed automaton too complex to determinize for suffix extraction", e);
            return null;
        }
        reversed = Operations.removeDeadStates(reversed);
        if (reversed.getNumStates() == 0) {
            return null;
        }
        String reversedPrefix = Operations.getCommonPrefix(reversed);
        if (reversedPrefix.isEmpty()) {
            return null;
        }
        int[] codePoints = reversedPrefix.codePoints().toArray();
        StringBuilder sb = new StringBuilder();
        for (int i = codePoints.length - 1; i >= 0; i--) {
            sb.appendCodePoint(codePoints[i]);
        }
        return sb.toString();
    }
}
