/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * Decides what the source computes: one coordinated decision for the plan directly above a source (filters, {@code EVAL}s, field
 * extractions, a count or an aggregation), made from small eligibility checks that can be reused and tested alone. Today the same
 * decisions are made one operation at a time by {@code PushResidualToSourcePass}, {@code PushEvalToSourcePass},
 * {@code PushCountToSourcePass}, the carry rules and the aggregation fusion in {@code LocalExecutionPlanner}.
 * <p>
 * The planner owns whether an operation is fused, whether removing its ordinary operator is safe, the output the plan above needs,
 * and the legal order of the stages. Because it removes operators, it must establish that every stage it takes has a valid
 * implementation on every shard of the query: the evaluated form of a predicate or value, with {@link SourceCapabilities} computed
 * over all of the shards. A shard can then only do better, never fail to do it at all.
 * <p>
 * The general physical planner keeps exchanges, sorts, joins, distributed aggregation and the execution topology. This planner's
 * scope ends at the source.
 */
public interface SourcePlanner {
    Result plan(PhysicalPlan subtree, SourceCapabilities everyShard, ExecutionRequirements requirements);

    /** What the planner decided, with the reason for every operation the source did not take, for the profile and for tests. */
    sealed interface Result {
        List<String> refusals();
    }

    /** The source takes nothing, and {@code subtree} stays as it was. Always a valid answer. */
    record NotTaken(List<String> refusals) implements Result {
        public NotTaken {
            refusals = List.copyOf(refusals);
        }
    }

    /**
     * {@code plan} runs in the source and {@code remainder} runs above it, reading {@link SourceOutput#output()}. The two together are
     * equivalent to the {@code subtree} they replace: the same output attributes in the same order, the same rows, and no warning
     * the subtree would not raise.
     */
    record Taken(SourcePlan plan, PhysicalPlan remainder, List<String> refusals) implements Result {
        public Taken {
            refusals = List.copyOf(refusals);
        }
    }
}
