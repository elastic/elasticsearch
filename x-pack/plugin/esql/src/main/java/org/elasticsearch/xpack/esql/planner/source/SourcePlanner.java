/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.Optional;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * Decides what the source computes. Given the plan directly above a source (filters, {@code EVAL}s, field extractions, an
 * aggregation), it builds the {@link SourcePlan} of what the source can and should take, and returns the rest of the plan, which
 * runs as ordinary operators. This is where the fusion decisions the rules make one operation at a time today
 * ({@code PushResidualToSourcePass}, {@code PushEvalToSourcePass}, {@code PushCountToSourcePass}, the carry rules, the
 * aggregation fusion in {@code LocalExecutionPlanner}) would be made together, from the same capabilities and cost model.
 * <p>
 * Taking nothing is always a valid answer: the ordinary operators are the fallback for anything the source does not take.
 */
public interface SourcePlanner {
    /** The source plan for {@code subtree} and the plan left above it, or empty when the source takes nothing. */
    Optional<Planned> plan(PhysicalPlan subtree, SourceCapabilities capabilities, SourceCostModel costs);

    /** {@code plan} runs in the source; {@code remainder} runs above it and reads {@link SourcePlan#output()}. */
    record Planned(SourcePlan plan, PhysicalPlan remainder) {}
}
