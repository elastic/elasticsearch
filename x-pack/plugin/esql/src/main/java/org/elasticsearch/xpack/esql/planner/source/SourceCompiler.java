/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * Turns a {@link SourcePlan} into what runs it on one shard, out of the compute engine's existing parts: Lucene queries and
 * weights, block loaders, the evaluators {@code EvalMapper} builds and the aggregators the planner already builds. It specializes
 * within what the planner guaranteed and decides nothing else:
 * <ul>
 *     <li>whether a predicate leaf runs as a Lucene query or its evaluator on this shard, as {@code ResidualNode} does today;</li>
 *     <li>the order among stages the plan leaves interchangeable;</li>
 *     <li>the evaluators, readers and operator factories.</li>
 * </ul>
 * It never drops a stage, and never needs to: every stage has the evaluated form the planner established for every shard.
 * <p>
 * In the source pass work this is {@code EsPhysicalOperationProviders#passSource} and {@code aggregatingSourcePhysicalOperation},
 * and {@link Compiled} is {@code PassSource}. The real signature would take the existing planner and shard contexts.
 */
public interface SourceCompiler {
    Compiled compile(SourcePlan plan, SourceCapabilities thisShard);

    /**
     * The factory each driver builds its own runtime pass from, with its own evaluators, readers and batch. The runtime pass owns
     * every block it loads or computes and releases them when it moves to the next window or closes.
     */
    interface Compiled {}
}
