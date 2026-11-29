/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.LogicalPlanPostOptimizerRule;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;

/**
 * Runs optimization rules that may do asynchronous work, such as fetching statistics for cost-based decisions.
 */
public class LogicalPlanPostOptimizer {
    private final List<LogicalPlanPostOptimizerRule> rules;

    public LogicalPlanPostOptimizer(LogicalPostOptimizerContext context) {
        this(List.of());
    }

    LogicalPlanPostOptimizer(List<LogicalPlanPostOptimizerRule> rules) {
        this.rules = rules;
    }

    public void postOptimize(LogicalPlan plan, ActionListener<LogicalPlan> listener) {
        if (plan.optimized() == false) {
            listener.onFailure(new IllegalStateException("Expected optimized plan"));
            return;
        }
        SubscribableListener<LogicalPlan> chain = SubscribableListener.newSucceeded(plan);
        for (LogicalPlanPostOptimizerRule rule : rules) {
            chain = chain.andThen((l, p) -> rule.apply(p, PlanningCpuTracker.inheritMeteredCpu(l)));
        }
        chain.addListener(listener.delegateFailureAndWrap((l, p) -> {
            p.setOptimized();
            l.onResponse(p);
        }));
    }
}
