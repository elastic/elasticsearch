/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests that two uses of a subquery are still recognized as the same query after the analyzer and the optimizer have worked on
 * each of them. {@code SameQueryTests} compares plans built by hand, in which nothing but the attribute ids differs. Here the
 * optimizer rules have rewritten both copies, and a rule that leaves a trace of its own run in a plan, such as a counter in a
 * generated name, makes the copies differ in more than their ids.
 */
public class SameQueryOptimizedPlanTests extends AbstractLogicalPlanOptimizerTests {

    public SameQueryOptimizedPlanTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testFilteredSubquery() {
        assertShared("FROM test | WHERE emp_no < 10005 | KEEP emp_no");
    }

    public void testSubqueryWithRenamedColumn() {
        assertShared("FROM test | EVAL x = emp_no | KEEP x");
    }

    public void testSubqueryWithComputedColumn() {
        assertShared("FROM test | EVAL x = languages + 1 | WHERE x > 2 | KEEP x");
    }

    public void testSubqueryWithAggregate() {
        assertShared("FROM test | STATS m = MAX(salary) BY gender | KEEP m");
    }

    public void testSubqueryWithAggregateOfExpression() {
        assertShared("FROM test | STATS m = MAX(salary + 1) BY gender | KEEP m");
    }

    public void testSubqueryWithGroupingExpression() {
        assertShared("FROM test | STATS m = MAX(salary) BY g = languages + 1 | KEEP m");
    }

    public void testSubqueryWithTopN() {
        assertShared("FROM test | SORT salary DESC | LIMIT 5 | KEEP emp_no");
    }

    /**
     * A known limit. The optimizer renames a column that shadows one it still needs, and puts a new id into the generated name,
     * so the two copies differ in a name and each of them runs. This is the safe direction: if this test fails because the two
     * are shared, the limit is gone and the assertion can be turned around.
     */
    public void testSubqueryWithShadowedColumnIsNotShared() {
        String subquery = "FROM test | EVAL x = emp_no, emp_no = salary + 1 | WHERE emp_no > 5 | KEEP x";
        assertThat(sharedWithFirst(subquery, subquery), empty());
    }

    public void testSubqueriesThatDiffer() {
        assertThat(
            sharedWithFirst("FROM test | WHERE emp_no < 10005 | KEEP emp_no", "FROM test | WHERE emp_no < 10006 | KEEP emp_no"),
            empty()
        );
    }

    public void testSubqueriesOnOtherColumns() {
        assertThat(sharedWithFirst("FROM test | KEEP emp_no", "FROM test | KEEP languages"), empty());
    }

    private void assertShared(String subquery) {
        List<SubPlans.SharedResult> shared = sharedWithFirst(subquery, subquery);
        assertThat(shared, hasSize(1));
        assertThat(shared.getFirst().id(), equalTo(1));
    }

    /**
     * The sub-plans that take the result of the first sub-plan of a query that filters on both subqueries.
     */
    private List<SubPlans.SharedResult> sharedWithFirst(String first, String second) {
        LogicalPlan plan = optimize(
            analyzer().addEmployees("test")
                .query("FROM test | WHERE emp_no IN (" + first + ") | WHERE languages NOT IN (" + second + ") | KEEP emp_no")
        );
        SubPlans subPlans = SubPlans.of(plan);
        assertThat(subPlans.dependencies().keySet(), hasSize(2));
        SubPlans.SubPlan subPlan = subPlans.next();
        assertThat(subPlan.id(), equalTo(0));
        return subPlan.sharedWith();
    }
}
