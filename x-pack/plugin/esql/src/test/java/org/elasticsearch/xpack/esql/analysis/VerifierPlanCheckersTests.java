/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * The {@link Verifier} runs every plan checker on every node of the plan. Each aggregate function asks for its checker, and the checker
 * does not depend on the function, so it is the same object every time. Running it once per function walks each node's expressions
 * once per function, which for a {@code STATS} with hundreds of aggregate functions over a large {@code IN} list dominated planning.
 * These tests check that identical checkers are collected, and so run, once.
 */
public class VerifierPlanCheckersTests extends ESTestCase {

    private static final String FEW_AGGREGATES = "FROM employees | STATS a = MAX(salary) | LIMIT 10";
    private static final String MANY_AGGREGATES = """
        FROM employees
        | STATS a = MAX(salary), b = MIN(salary), c = AVG(salary), d = SUM(salary), e = COUNT(*), f = COUNT(emp_no),
                g = MAX(emp_no), h = MIN(emp_no)
            BY languages
        | LIMIT 10
        """;

    public void testCheckersDoNotGrowWithTheNumberOfAggregateFunctions() {
        assertThat(planCheckers(MANY_AGGREGATES), hasSize(planCheckers(FEW_AGGREGATES).size()));
    }

    public void testIdenticalCheckersAreCollectedOnce() {
        List<BiConsumer<LogicalPlan, Failures>> checkers = planCheckers(MANY_AGGREGATES);
        var distinct = Collections.newSetFromMap(new IdentityHashMap<BiConsumer<LogicalPlan, Failures>, Boolean>());
        distinct.addAll(checkers);
        assertThat(checkers.size(), equalTo(distinct.size()));
    }

    /**
     * Collecting once must not lose a check: an aggregate function outside of {@code STATS} is still reported.
     */
    public void testAggregateOutsideOfStatsIsStillReported() {
        analyzer().addEmployees()
            .error(
                "FROM employees | WHERE MAX(salary) > 1 AND MIN(salary) < 10 | LIMIT 10",
                allOf(
                    containsString("aggregate function [MAX(salary)] not allowed outside STATS command"),
                    containsString("aggregate function [MIN(salary)] not allowed outside STATS command")
                )
            );
    }

    private static List<BiConsumer<LogicalPlan, Failures>> planCheckers(String query) {
        LogicalPlan plan = analyzer().addEmployees().query(query);
        return Verifier.planCheckers(plan, null, warning -> {}, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS);
    }
}
