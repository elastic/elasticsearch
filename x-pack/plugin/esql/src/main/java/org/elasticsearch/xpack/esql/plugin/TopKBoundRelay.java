/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

import java.util.List;

/**
 * Per-broker coordinator relay holding the single most competitive leading-key
 * {@link TopKRelayBound} published by participating workers. Scoped to one
 * {@link ExternalSplitBroker} instance (never per session, so FORK/UNION branches stay isolated).
 */
final class TopKBoundRelay {

    @Nullable
    private TopKRelayBound best;

    /**
     * Single shared gating predicate for cross-node TopK bound relay: requires the dynamic
     * kill-switch setting enabled, fail-fast delivery ({@code allowPartialResults == false}),
     * and more than one participating worker.
     */
    static boolean isEnabled(boolean killSwitchEnabled, boolean allowPartialResults, int workerCount) {
        return killSwitchEnabled && allowPartialResults == false && workerCount > 1;
    }

    /**
     * Worker-side gating predicate. Requires explicit coordinator opt-in via
     * {@link org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef#topKBoundRelayEnabled()}
     * in addition to the local kill-switch setting and fail-fast delivery.
     */
    static boolean isWorkerEnabled(boolean killSwitchEnabled, boolean allowPartialResults) {
        return isEnabled(killSwitchEnabled, allowPartialResults, 2);
    }

    /**
     * True when {@code dataNodePlan} contains exactly one plain {@code TopN} (no {@code Aggregate},
     * {@code TopNBy}, or {@code LimitBy}) whose leading sort key is a plain attribute of a
     * relay-supported {@link org.elasticsearch.xpack.esql.core.type.DataType}.
     */
    static boolean isEligiblePlan(PhysicalPlan dataNodePlan) {
        PlanShape shape = new PlanShape();
        collectPlanShape(dataNodePlan, shape);
        return shape.disqualified == false && shape.topNCount == 1 && shape.supportedLeadingKey;
    }

    private static final class PlanShape {
        boolean disqualified;
        int topNCount;
        boolean supportedLeadingKey;
    }

    private static void collectPlanShape(PhysicalPlan node, PlanShape shape) {
        if (shape.disqualified) {
            return;
        }
        if (node instanceof AggregateExec || node instanceof TopNByExec || node instanceof LimitByExec) {
            shape.disqualified = true;
            return;
        }
        if (node instanceof TopNExec topN) {
            recordTopN(topN.order(), shape);
        } else if (node instanceof FragmentExec fragment) {
            fragment.fragment().forEachDown(LogicalPlan.class, logical -> {
                if (shape.disqualified) {
                    return;
                }
                if (logical instanceof Aggregate || logical instanceof TopNBy || logical instanceof LimitBy) {
                    shape.disqualified = true;
                } else if (logical instanceof TopN topN) {
                    recordTopN(topN.order(), shape);
                }
            });
        }
        for (PhysicalPlan child : node.children()) {
            collectPlanShape(child, shape);
        }
    }

    private static void recordTopN(List<Order> orders, PlanShape shape) {
        shape.topNCount++;
        if (shape.topNCount != 1 || orders.isEmpty()) {
            shape.disqualified = true;
            return;
        }
        Attribute leading = Expressions.attribute(orders.getFirst().child());
        shape.supportedLeadingKey = leading != null && TopKRelayBound.isSupportedDataType(leading.dataType());
    }

    /**
     * Merges {@code offered} into this relay and returns the current most competitive bound.
     * Bounds with mismatched descriptors are silently ignored without disturbing {@link #best}.
     */
    @Nullable
    synchronized TopKRelayBound mergeAndGet(@Nullable TopKRelayBound offered) {
        if (offered != null) {
            if (best == null || offered.isStrictlyMoreCompetitiveThan(best)) {
                best = offered;
            }
        }
        return best;
    }

    @Nullable
    synchronized TopKRelayBound current() {
        return best;
    }
}
