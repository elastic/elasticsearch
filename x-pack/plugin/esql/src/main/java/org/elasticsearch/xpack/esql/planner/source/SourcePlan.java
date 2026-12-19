/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.core.expression.Attribute;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * The computation that runs inside a source: which docs it selects, what it loads, filters, computes and reduces, and what leaves
 * it. It is declarative. It says what the source computes, not in which order or with which operators: the order follows from
 * {@link #dependencies()} and the cost model, and the operators come from {@link SourceCompiler}, per shard.
 * <p>
 * It is a description of a part of a physical plan, not a second physical plan: it reads and produces the same {@link Attribute}s
 * as the plan around it, and everything it does not describe stays in ordinary operators.
 */
public interface SourcePlan {
    /** What leaves the source, in the order of the pages it emits. The projection of the source. */
    List<Attribute> output();

    /**
     * Every stage of the computation. The list is not an execution order: whether the stages run as a sequence, a tree of predicate
     * branches or something else is decided by the compiler from the dependencies, and is an open question of this design.
     */
    List<SourceStage> stages();

    /** What the source can load and what the stages produce. */
    SourceSchema schema();

    /** Which stage produces each value, which stages read it, and when it is no longer needed. */
    ValueDependencies dependencies();

    /** What the plan above the source needs from it, which constrains how the stages can run. */
    ExecutionRequirements requirements();
}
