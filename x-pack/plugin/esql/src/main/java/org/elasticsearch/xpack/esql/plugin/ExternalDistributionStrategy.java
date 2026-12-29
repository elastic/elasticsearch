/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

/**
 * Decides whether an external source query should be distributed across eligible
 * remote workers or executed locally on the coordinator. Index-role nodes are never
 * selected as remote workers; an empty eligible-worker set is a {@code LOCAL} fallback,
 * not a failure.
 */
public interface ExternalDistributionStrategy {

    ExternalDistributionPlan planDistribution(ExternalDistributionContext context);

    /**
     * Whether the plan needs a gather boundary above the scan: it holds a {@link #hasReducingOperator reducing operator}, or an
     * {@code INTO}, whose driver chains each report their own counts and so would return one row per driver if their exchange
     * were collapsed. An {@code INTO} does not reduce rows, so it does not change where the scan is distributed.
     */
    static boolean needsGatherBoundary(PhysicalPlan plan) {
        return hasReducingOperator(plan) || plan.anyMatch(IntoExec.class::isInstance);
    }

    /**
     * Whether the plan contains an operator that cannot simply be replicated across parallel scan drivers, because
     * each driver would run it over its own slice of the input and emit its own result: an aggregation would produce
     * one row per driver instead of one merged row, and a {@code TopN} / {@code TopNBy} / {@code LimitBy} its own
     * slice per driver. Distributing such a read has a data node reduce rows before shipping them back.
     *
     * <p>Looks at both physical nodes and the logical plan inside a {@link FragmentExec}: a UNION leaf still holds
     * a pushed-down aggregation as a logical {@link Aggregate} in the fragment, so the physical tree alone would
     * report no reduction.
     *
     * <p>A plain {@code LIMIT} is absent on purpose: it does reduce rows, but a limit-only read is cheapest where the
     * limit is applied once, and {@code LimitOperator.Factory} hands one {@code Limiter} to every driver it creates, so
     * a collapsed scan stays correct without a gather.
     */
    static boolean hasReducingOperator(PhysicalPlan plan) {
        return plan.anyMatch(
            n -> isPerDriverUnsafePhysical(n) || (n instanceof FragmentExec fragment && fragmentHoldsPerDriverUnsafeLogical(fragment))
        );
    }

    private static boolean isPerDriverUnsafePhysical(PhysicalPlan node) {
        return node instanceof AggregateExec || node instanceof TopNExec || node instanceof TopNByExec || node instanceof LimitByExec;
    }

    private static boolean fragmentHoldsPerDriverUnsafeLogical(FragmentExec fragment) {
        return fragment.fragment().anyMatch(ExternalDistributionStrategy::isPerDriverUnsafeLogical);
    }

    private static boolean isPerDriverUnsafeLogical(LogicalPlan node) {
        return node instanceof Aggregate || node instanceof TopN || node instanceof TopNBy || node instanceof LimitBy;
    }
}
