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
 * weights, block loaders, the evaluators {@code EvalMapper} builds, and the aggregators the planner already builds. It decides
 * nothing the planner did not; it chooses, per shard, how each stage runs (a native leaf or an evaluator, as the shard's
 * {@link SourceCapabilities} allow) and in which order, from the dependencies and the costs.
 * <p>
 * In the current source pass work this is the code in {@code EsPhysicalOperationProviders#passSource} and
 * {@code aggregatingSourcePhysicalOperation}, and {@link Compiled} is its {@code PassSource}.
 */
public interface SourceCompiler {
    Compiled compile(SourcePlan plan, SourceExecutionContext context);

    /**
     * The factory each driver builds its own runtime pass from, with its own evaluators, readers and batch. The runtime pass owns
     * every block it loads or computes and releases them when it moves to the next window or closes.
     */
    interface Compiled {}
}
