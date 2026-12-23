/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What a source can do. The planner asks the capabilities of every shard of the query together, to decide what the source takes;
 * the compiler asks those of one shard, to decide how. Shards can differ in mappings and indexing, so a leaf can be a Lucene query on
 * one shard and an evaluated expression on another, and both must keep the same docs. It replaces the checks each rule makes on its
 * own today: {@code canRunPass}, {@code loadable}, {@code searchesTheIndex} and the rest.
 * <p>
 * Two rules make the two answers compose:
 * <ul>
 *     <li>the capabilities of every shard are the weakest answer of any one shard, for every question;</li>
 *     <li>so the answer of one shard is never weaker than that of every shard: what the planner relied on, each shard can do.</li>
 * </ul>
 * Questions are asked per leaf, never about a whole {@code AND}, {@code OR} or {@code NOT}: the planner composes the answers into a
 * {@link SourcePredicate}, and one enum value cannot describe a tree whose leaves differ.
 */
public interface SourceCapabilities {
    /** How a leaf predicate, one with no {@code AND}, {@code OR} or {@code NOT} to split, can run in the source. */
    PredicateSupport leaf(Expression predicate);

    /** Whether the source can load {@code attribute} the way a field extraction would, including as null where it is unmapped. */
    boolean loadable(Attribute attribute);

    /** Whether the source can evaluate {@code expression} with its ordinary evaluator over values it loads or computes. */
    boolean computable(Expression expression);

    /** Ordered from weakest to strongest: a shard that supports one also supports every weaker one. */
    enum PredicateSupport {
        /** The source cannot run it; it stays in an ordinary operator above the source. */
        UNSUPPORTED,
        /** Only the evaluator can answer it. */
        EVALUATED,
        /** Lucene narrows the candidates; the expression is evaluated on what it matches. */
        NATIVE_RECHECK,
        /** Lucene matches exactly the true docs. */
        NATIVE_EXACT;

        /** The weaker of the two, which is what two shards together support. */
        public PredicateSupport and(PredicateSupport other) {
            return compareTo(other) <= 0 ? this : other;
        }
    }
}
