/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.expression.predicate.regex;

import org.apache.lucene.util.automaton.Automaton;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * A list of wildcard patterns. Each pattern is a {@link WildcardPattern} that can be used to match strings and is
 * similar to basic regex, supporting '?' wildcard for single character (same as regex  ".")
 * and '*' wildcard for multiple characters (same as regex ".*")
 * <p>
 * Allows escaping based on a regular char.
 *
 */
public class WildcardPatternList extends AbstractStringPattern implements Writeable {
    public static final String NAME = "WildcardPatternList";
    private final List<WildcardPattern> patternList;

    public WildcardPatternList(List<WildcardPattern> patterns) {
        this.patternList = patterns;
    }

    public WildcardPatternList(StreamInput in) throws IOException {
        this(in.readCollectionAsList(WildcardPattern::new));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeCollection(patternList, (o, pattern) -> pattern.writeTo(o));
    }

    public List<WildcardPattern> patternList() {
        return patternList;
    }

    /**
     * Creates an automaton that matches any of the patterns in the list.
     * We create a single automaton that is the union of all individual automata to improve performance
     */
    @Override
    public Automaton createAutomaton(boolean ignoreCase, CircuitBreaker circuitBreaker, String label) {
        List<Automaton> automatonList = new ArrayList<>(patternList.size());
        long held = 0;
        try {
            // each pattern's automaton stays live until the union is determinized, so each is held until then
            for (WildcardPattern pattern : patternList) {
                Automaton automaton = pattern.createAutomaton(ignoreCase, circuitBreaker, label);
                circuitBreaker.addEstimateBytesAndMaybeBreak(automaton.ramBytesUsed(), label);
                held += automaton.ramBytesUsed();
                automatonList.add(automaton);
            }
            return determinize(CircuitBreakingOperations.union(automatonList, circuitBreaker, label), circuitBreaker, label);
        } finally {
            circuitBreaker.addWithoutBreaking(-held, label);
        }
    }

    /**
     * Returns a Java regex that matches any of the patterns in the list.
     * The patterns are joined with the '|' operator to create a single regex.
     */
    @Override
    public String asJavaRegex() {
        return patternList.stream().map(WildcardPattern::asJavaRegex).collect(Collectors.joining("|"));
    }

    /**
     * Returns a string that matches any of the patterns in the list.
     * The patterns are joined with the '|' operator to create a single wildcard string.
     */
    @Override
    public String pattern() {
        if (patternList.isEmpty()) {
            return "";
        }
        if (patternList.size() == 1) {
            return patternList.getFirst().pattern();
        }
        return "(\"" + patternList.stream().map(WildcardPattern::pattern).collect(Collectors.joining("\", \"")) + "\")";
    }

    /**
     * Renders each pattern via its own {@code nodeString} so every element is sanitized: a single
     * pattern renders bare ({@code "a*"}), multiple render as a parenthesized list
     * ({@code ("a*", "b*")}). Under {@link NodeStringMapper#IDENTITY} the single / empty cases match
     * the legacy rendering; the multi-pattern case drops the redundant outer quotes.
     */
    @Override
    public void nodeString(StringBuilder sb, Node.NodeStringFormat format, NodeStringMapper mapper) {
        if (patternList.isEmpty()) {
            sb.append("\"\"");
            return;
        }
        if (patternList.size() == 1) {
            patternList.getFirst().nodeString(sb, format, mapper);
            return;
        }
        sb.append('(');
        for (int i = 0; i < patternList.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            patternList.get(i).nodeString(sb, format, mapper);
        }
        sb.append(')');
    }

    @Override
    public int hashCode() {
        return Objects.hash(patternList);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        WildcardPatternList other = (WildcardPatternList) obj;
        return patternList.equals(other.patternList);
    }

}
