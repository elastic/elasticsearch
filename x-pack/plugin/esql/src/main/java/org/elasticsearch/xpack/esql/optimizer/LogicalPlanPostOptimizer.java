/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.LogicalPlanPostOptimizerRule;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.SplitTimeSeriesByTsid;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;

/**
 * Runs optimization rules that may do asynchronous work, such as fetching statistics for cost-based decisions.
 */
public class LogicalPlanPostOptimizer {
    public static final LogicalPlanPostOptimizer INSTANCE = new LogicalPlanPostOptimizer(List.of(new SplitTimeSeriesByTsid()));

    private final List<LogicalPlanPostOptimizerRule> rules;

    LogicalPlanPostOptimizer(List<LogicalPlanPostOptimizerRule> rules) {
        this.rules = List.copyOf(rules);
    }

    public void postOptimize(LogicalPlan plan, LogicalPostOptimizerContext context, ActionListener<LogicalPlan> listener) {
        if (plan.optimized() == false) {
            listener.onFailure(new IllegalStateException("Expected optimized plan"));
            return;
        }
        // Wire all rules and the completion listener before starting so an async rule cannot complete
        // on another thread with response headers before downstream listeners subscribe.
        SubscribableListener<LogicalPlan> start = new SubscribableListener<>();
        SubscribableListener<LogicalPlan> chain = start;
        for (LogicalPlanPostOptimizerRule rule : rules) {
            chain = chain.andThen((l, p) -> rule.apply(p, context, l));
        }
        chain.addListener(listener.delegateFailureAndWrap((l, p) -> {
            p.setOptimized();
            l.onResponse(p);
        }));
        start.onResponse(plan);
    }
}
