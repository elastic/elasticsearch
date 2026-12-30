/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.xpack.esql.datasources.RendezvousSplitAssigner;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;

/**
 * Adaptive distribution strategy for external sources.
 * <p>
 * Distributes when the plan reduces rows (aggregations, TopN, and the same operators inside a
 * fragment), when the split count exceeds the number of eligible remote workers, or when this is
 * a UNION leaf with sibling datasets. Stays on the coordinator for a single split that has no
 * source siblings, for LIMIT-only plans, and for an empty split list. An empty eligible-worker
 * set, including an index-only cluster, returns {@code LOCAL} so the coordinator runs the scan
 * itself.
 * <p>
 * When soft affinity is enabled, uses {@link RendezvousSplitAssigner} for coordinator-independent
 * bounded-load placement while retaining {@link SiblingPlacement#stride(int, int)} rotation when
 * {@code splits.size() < nodes.size() && placement.count() > 1} so sibling branches do not
 * stack on the same winners. When disabled, offsets assignment by
 * {@link SiblingPlacement#stride(int, int)} so concurrent UNION leaves (and concurrent FORK
 * branches) do not all start at eligible node 0.
 */
public final class AdaptiveStrategy implements ExternalDistributionStrategy {

    private final NodeEligibilityStrategy eligibility;
    private final boolean softAffinity;

    public AdaptiveStrategy(NodeEligibilityStrategy eligibility) {
        this(eligibility, false);
    }

    public AdaptiveStrategy(NodeEligibilityStrategy eligibility, boolean softAffinity) {
        if (eligibility == null) {
            throw new IllegalArgumentException("eligibility must not be null");
        }
        this.eligibility = eligibility;
        this.softAffinity = softAffinity;
    }

    public AdaptiveStrategy() {
        this(NodeEligibilityStrategy.EXTERNAL_WORKER_NODES, false);
    }

    public AdaptiveStrategy(boolean softAffinity) {
        this(NodeEligibilityStrategy.EXTERNAL_WORKER_NODES, softAffinity);
    }

    boolean softAffinity() {
        return softAffinity;
    }

    @Override
    public ExternalDistributionPlan planDistribution(ExternalDistributionContext context) {
        List<ExternalSplit> splits = context.splits();
        if (splits.isEmpty()) {
            return ExternalDistributionPlan.LOCAL;
        }
        if (splits.size() == 1 && context.placement().hasSourceSiblings() == false) {
            return ExternalDistributionPlan.LOCAL;
        }

        PhysicalPlan plan = context.plan();

        if (isLimitOnly(plan)) {
            return ExternalDistributionPlan.LOCAL;
        }

        List<DiscoveryNode> nodes = eligibility.eligibleNodes(context.availableNodes());
        if (nodes.isEmpty()) {
            return ExternalDistributionPlan.LOCAL;
        }

        boolean hasPipelineBreaker = ExternalDistributionStrategy.hasReducingOperator(plan);
        boolean manySplits = splits.size() > nodes.size();

        if (hasPipelineBreaker || manySplits || context.placement().hasSourceSiblings()) {
            boolean allHaveSize = true;
            for (ExternalSplit split : splits) {
                // Unknown size is negative. Zero is an empty file; it still has open cost.
                if (split.estimatedSizeInBytes() < 0) {
                    allHaveSize = false;
                    break;
                }
            }
            boolean keepSiblingStride = splits.size() < nodes.size() && context.placement().count() > 1;
            if (softAffinity && keepSiblingStride == false) {
                return new ExternalDistributionPlan(RendezvousSplitAssigner.assign(splits, nodes, allHaveSize), true);
            }
            int stride = context.placement().stride(splits.size(), nodes.size());
            if (allHaveSize) {
                return WeightedRoundRobinStrategy.assignByWeight(splits, nodes, stride);
            }
            return RoundRobinStrategy.assignRoundRobin(splits, nodes, stride);
        }

        return ExternalDistributionPlan.LOCAL;
    }

    /**
     * True when a coordinator {@code LimitExec} is the only breaker: no aggregation, TopN, TopNBy, or
     * LimitBy on the physical tree or inside a fragment. A UNION STATS leaf that still carries a limit
     * is not limit-only, so the reduction check can still hop it. Public so {@code ComputeService} can
     * request paged listing; {@code FileSplitProvider} does not call this.
     */
    public static boolean isLimitOnly(PhysicalPlan plan) {
        return plan.anyMatch(n -> n instanceof LimitExec) && ExternalDistributionStrategy.hasReducingOperator(plan) == false;
    }
}
