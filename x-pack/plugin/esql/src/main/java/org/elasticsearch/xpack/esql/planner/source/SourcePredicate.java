/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Expression;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * A predicate a {@link SourceStage.Filter} runs, as a tree whose leaves are either a Lucene query or an ordinary evaluator. This is
 * {@code ResidualNode} of #168134 grown to cover the whole predicate, not a new representation beside it. Branches fork and rejoin
 * selections inside the filter, so a value a branch computes is scoped to that branch and is not visible to later stages.
 * <p>
 * An ES|QL predicate has three outcomes for a doc: true, false, or neither (null, or a multivalued input that a single-value function
 * turns into null with a warning). A filter keeps only the true docs, so the docs a predicate rejects are not the docs its
 * negation keeps: {@link Not} keeps the false docs, never the null ones. Selections track only the true docs, so a {@link Not} is
 * only ever over a leaf that answers "false" by itself, such as a Lucene query behind its single-value guard. Other negations are
 * normalized away where that is safe, as #169889 does, and are otherwise evaluated whole.
 */
public sealed interface SourcePredicate {
    /** The ES|QL expression this predicate stands for, which defines its result for every doc. */
    Expression expression();

    /**
     * A leaf Lucene answers. {@code exact} when the docs the query matches are exactly the true docs; otherwise the query only
     * narrows the candidates and the expression must still be evaluated on what it matches.
     */
    record Native(Expression expression, QueryBuilder query, boolean exact) implements SourcePredicate {}

    /** A leaf the ordinary evaluator of {@code expression} answers on the docs in play. */
    record Evaluated(Expression expression) implements SourcePredicate {}

    /** True when every child is true. Each child needs to see only the docs the earlier children kept. */
    record And(Expression expression, List<SourcePredicate> children) implements SourcePredicate {}

    /** True when any child is true. Each child needs to see only the docs the earlier children did not keep. */
    record Or(Expression expression, List<SourcePredicate> children) implements SourcePredicate {}

    /** True when {@code child}, a leaf, is false. Not the complement of what {@code child} keeps: a null stays rejected. */
    record Not(Expression expression, SourcePredicate child) implements SourcePredicate {}
}
