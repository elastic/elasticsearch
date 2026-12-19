/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What a source can do, for the planner on the node and again for the compiler on each shard: shards of one query can differ in
 * mappings and indexing, so the same predicate can be a Lucene query on one shard and an evaluated expression on another, and both
 * must keep the same docs.
 */
public interface SourceCapabilities {
    /** How {@code predicate} can run in the source. */
    PredicateSupport predicate(Expression predicate);

    /** Whether the source can load {@code attribute} the way a field extraction would. */
    boolean loadable(Attribute attribute);

    /** Whether the source can evaluate {@code expression} with its ordinary evaluator over values it loads or computes. */
    boolean computable(Expression expression);

    enum PredicateSupport {
        /** Lucene matches exactly the true docs. */
        NATIVE_EXACT,
        /** Lucene narrows the candidates; the expression is evaluated on what it matches. */
        NATIVE_RECHECK,
        /** Only the evaluator can answer it. */
        EVALUATED,
        /** The source cannot run it; it stays in an ordinary operator above the source. */
        UNSUPPORTED
    }
}
