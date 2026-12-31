/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.planner.source.lucene.SourceCapabilities.PredicateSupport;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * The logical form of a predicate a {@link SourceStage.Filter} runs: which docs it keeps, and what every shard of the query
 * guarantees about each leaf. It says nothing about how a shard runs it. The compiler picks that per shard and builds the physical
 * tree out of the runtime stages ({@code AndStage}, {@code OrStage}, {@code NativeStage}, {@code ExpressionStage}), as
 * {@code ResidualNode} of #168134 does today. So there is one logical tree, built once by the planner, and one physical tree per
 * shard, and nothing in between.
 * <p>
 * An ES|QL predicate has three outcomes for a doc: true, false, or neither (null, or a multivalued input that a single-value function
 * turns into null with a warning). A filter keeps only the true docs, so the docs a predicate rejects are not the docs its
 * negation keeps: {@link Not} keeps the false docs, never the null ones. Branches fork and rejoin selections inside the filter, so a
 * value a branch computes is scoped to that branch and is not visible to later stages.
 */
public sealed interface SourcePredicate {
    /** The ES|QL expression this predicate stands for, which defines its result for every doc. */
    Expression expression();

    /**
     * A predicate with no {@code AND}, {@code OR} or {@code NOT} the source splits. {@code everyShard} is the weakest support any shard
     * of the query has for it, and is never {@link PredicateSupport#UNSUPPORTED}: a shard may run it a stronger way, never a weaker
     * one.
     */
    record Leaf(Expression expression, PredicateSupport everyShard) implements SourcePredicate {
        public Leaf {
            if (everyShard == PredicateSupport.UNSUPPORTED) {
                throw new IllegalArgumentException("every shard must be able to run [" + expression + "]");
            }
        }
    }

    /** True when every child is true. Each child needs to see only the docs the earlier children kept. */
    record And(Expression expression, List<SourcePredicate> children) implements SourcePredicate {
        public And {
            children = List.copyOf(children);
        }
    }

    /** True when any child is true. Each child needs to see only the docs the earlier children did not keep. */
    record Or(Expression expression, List<SourcePredicate> children) implements SourcePredicate {
        public Or {
            children = List.copyOf(children);
        }
    }

    /**
     * True when {@code child} is false. Not the complement of what {@code child} keeps: a null stays rejected. Only ever over a leaf,
     * which a shard runs either as a negated Lucene query behind its single-value guard or by evaluating the negated expression whole.
     * Other negations are normalized away where that is safe, as #169889 does, and are otherwise one evaluated leaf.
     */
    record Not(Expression expression, Leaf child) implements SourcePredicate {}
}
