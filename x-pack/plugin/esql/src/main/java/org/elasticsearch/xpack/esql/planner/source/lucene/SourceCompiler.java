/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * Turns a {@link SourcePlan} into what runs it on one shard, out of the compute engine's existing parts: Lucene queries and
 * weights, block loaders, the evaluators {@code EvalMapper} builds and the aggregators the planner already builds. It preserves the
 * plan's semantics, value identities and output schema, and is free to choose only:
 * <ul>
 *     <li>whether a predicate leaf runs as a Lucene query or its evaluator on this shard, never weaker than
 *     {@link SourcePredicate.Leaf#everyShard()}, as {@code ResidualNode} does today;</li>
 *     <li>the order among stages the plan leaves interchangeable;</li>
 *     <li>the evaluators, readers and operator factories.</li>
 * </ul>
 * Compiling is total for a plan the planner accepted. The ordinary operators are already gone, so there is nothing to fall back to:
 * a failure here is a planner bug, not a shard that cannot run the plan.
 * <p>
 * In the source pass work this is {@code EsPhysicalOperationProviders#passSource} and {@code aggregatingSourcePhysicalOperation}.
 * The real signature would take the existing planner and shard contexts.
 */
public interface SourceCompiler {
    Compiled compile(SourcePlan plan, SourceCapabilities thisShard);

    /**
     * What one shard runs: {@code PassSource} in the source pass work.
     * <ul>
     *     <li>Built once per shard on the data node, and shared by the drivers that read the shard.</li>
     *     <li>Each driver builds its own runtime pass from it, with its own evaluators, readers and batch, so nothing mutable is
     *     shared between drivers.</li>
     *     <li>It owns nothing that needs releasing. Each runtime pass owns every block it loads or computes, releases them when it
     *     moves to the next window, and is closed by the operator that built it, on every path.</li>
     *     <li>Each runtime stage carries the index of the plan stage it runs, so the profile reports against the plan.</li>
     * </ul>
     */
    interface Compiled {}
}
