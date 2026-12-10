/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.LogicalPlanPostOptimizerRule;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;

public class LogicalPlanPostOptimizerTests extends ESTestCase {
    // These rules do not send transport requests.
    private static final LogicalPostOptimizerContext CONTEXT = new LogicalPostOptimizerContext(
        EsqlTestUtils.TEST_CFG,
        null,
        new EsqlFlags(true),
        TransportVersion.current(),
        null,
        null
    );

    public void testRejectsPlanThatIsNotOptimized() {
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        LogicalPlanPostOptimizer.INSTANCE.postOptimize(EsqlTestUtils.relation(), CONTEXT, future);
        expectThrows(IllegalStateException.class, future::actionGet);
    }

    public void testEmptyReturnsThePlan() {
        LogicalPlan plan = optimized(EsqlTestUtils.relation());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        LogicalPlanPostOptimizer.INSTANCE.postOptimize(plan, CONTEXT, future);
        assertSame(plan, safeGet(future));
    }

    public void testAppliesRulesInOrder() {
        LogicalPlan plan = optimized(EsqlTestUtils.relation());
        LogicalPlanPostOptimizerRule first = (p, context, l) -> {
            assertSame(CONTEXT, context);
            l.onResponse(limit(10, p));
        };
        LogicalPlanPostOptimizerRule second = (p, context, l) -> {
            assertSame(CONTEXT, context);
            new Thread(() -> l.onResponse(limit(5, p))).start();
        };
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        new LogicalPlanPostOptimizer(List.of(first, second)).postOptimize(plan, CONTEXT, future);

        LogicalPlan result = safeGet(future);
        Limit outer = as(result, Limit.class);
        assertEquals(5, outer.limit().fold(FoldContext.small()));
        Limit inner = as(outer.child(), Limit.class);
        assertEquals(10, inner.limit().fold(FoldContext.small()));
        assertSame(plan, inner.child());
        assertTrue(result.optimized());
    }

    public void testStopsAtTheFirstFailure() {
        LogicalPlan plan = optimized(EsqlTestUtils.relation());
        AtomicBoolean secondApplied = new AtomicBoolean();
        LogicalPlanPostOptimizerRule failing = (p, context, l) -> l.onFailure(new IllegalArgumentException("boom"));
        LogicalPlanPostOptimizerRule second = (p, context, l) -> {
            secondApplied.set(true);
            l.onResponse(p);
        };
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        new LogicalPlanPostOptimizer(List.of(failing, second)).postOptimize(plan, CONTEXT, future);

        expectThrows(IllegalArgumentException.class, future::actionGet);
        assertFalse(secondApplied.get());
    }

    public void testResponseHeadersPreservedWhenRuleCompletesOnAnotherThreadBeforeReturn() {
        LogicalPlan plan = optimized(EsqlTestUtils.relation());
        String expectedWarning = "post-optimizer async warning";
        LogicalPlanPostOptimizerRule asyncWarningRule = (p, context, l) -> {
            Thread worker = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    HeaderWarning.addWarning("{}", expectedWarning);
                    l.onResponse(p);
                }
            });
            worker.start();
            try {
                worker.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                l.onFailure(e);
            }
        };

        AtomicReference<List<String>> observedWarnings = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        new LogicalPlanPostOptimizer(List.of(asyncWarningRule)).postOptimize(
            plan,
            CONTEXT,
            ActionListener.wrap(
                r -> observedWarnings.set(List.copyOf(threadContext.getResponseHeaders().getOrDefault("Warning", List.of()))),
                failure::set
            )
        );

        assertNull(failure.get());
        assertNotNull(observedWarnings.get());
        assertThat(observedWarnings.get(), hasItem(containsString(expectedWarning)));
    }

    private static LogicalPlan optimized(LogicalPlan plan) {
        plan.setOptimized();
        return plan;
    }

    private static Limit limit(int limit, LogicalPlan child) {
        return new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, limit), child);
    }
}
