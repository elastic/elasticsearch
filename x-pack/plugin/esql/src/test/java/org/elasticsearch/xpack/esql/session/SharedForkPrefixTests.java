/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefixRef;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas.ForkSharePrefix;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests which {@code FORK} branches share a prefix, and that what they share is cut to what they read. The execution of a shared prefix is
 * covered by {@code ForkSharedPrefixIT}.
 */
public class SharedForkPrefixTests extends AbstractLogicalPlanOptimizerTests {

    public SharedForkPrefixTests(VersionMode versionMode) {
        super(versionMode);
    }

    private static final String AGGREGATED_PREFIX = "FROM test | STATS n = COUNT(*), s = SUM(salary), m = MAX(emp_no) BY gender";

    private LogicalPlan analyzed(String query) {
        return analyzer().addEmployees("test").query(query);
    }

    private static List<SharedPrefixRef> refs(LogicalPlan plan) {
        List<SharedPrefixRef> refs = new ArrayList<>();
        plan.forEachDown(SharedPrefixRef.class, refs::add);
        return refs;
    }

    public void testOffSharesNothing() {
        LogicalPlan plan = analyzed(AGGREGATED_PREFIX + " | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(n))");
        assertThat(SharedForkPrefix.share(plan, ForkSharePrefix.OFF), sameInstance(plan));
    }

    public void testBoundedSharesAnAggregatedPrefix() {
        LogicalPlan plan = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(n)) (STATS c = SUM(s) BY gender)"),
            ForkSharePrefix.BOUNDED
        );
        List<SharedPrefixRef> refs = refs(plan);
        assertThat(refs, hasSize(3));
        // one plan for all the branches, and it is the aggregation
        assertThat(refs.stream().map(r -> r.prefix().id()).distinct().toList(), hasSize(1));
        assertThat(refs.getFirst().prefix().plan(), instanceOf(Aggregate.class));
        assertTrue(plan.analyzed());
        assertTrue(plan.preOptimized());
    }

    /**
     * A prefix that only filters is every row of the source, and each branch can push the filter that follows it to Lucene.
     */
    public void testBoundedLeavesAFilterOnlyPrefixToTheBranches() {
        LogicalPlan plan = analyzed("FROM test | WHERE salary > 1000 | FORK (STATS c = COUNT(*) BY gender) (STATS c = SUM(salary))");
        assertThat(SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED), sameInstance(plan));
    }

    public void testNothingIsSharedWhenTheBranchesDifferAtTheSource() {
        LogicalPlan plan = analyzed(
            "FROM test | FORK (WHERE gender == \"M\" | STATS c = COUNT(*)) (WHERE gender == \"F\" | STATS c = COUNT(*))"
        );
        assertThat(SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED), sameInstance(plan));
    }

    /**
     * The largest plan that all the branches have is shared, wherever each of them has it.
     */
    public void testTheLargestCommonPlanIsShared() {
        LogicalPlan plan = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | EVAL k = n / 2 | FORK (STATS c = COUNT(*) BY k) (STATS c = SUM(s))"),
            ForkSharePrefix.BOUNDED
        );
        // the EVAL above the aggregation is in the prefix: it is the same for both
        assertThat(refs(plan).getFirst().prefix().plan().output().stream().map(a -> a.name()).toList().contains("k"), equalTo(true));
    }

    /**
     * Once the branches are optimized, the prefix is cut to the columns that any of them reads, and optimized once for that.
     */
    public void testThePrefixIsCutToWhatTheBranchesRead() {
        LogicalPlan shared = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | FORK (STATS c = SUM(n) BY gender) (STATS t = SUM(n))"),
            ForkSharePrefix.BOUNDED
        );
        int columnsBefore = refs(shared).getFirst().output().size();
        LogicalPlan optimized = optimize(shared);
        assertTrue(SharedForkPrefix.canRun(optimized));
        LogicalPlan result = SharedForkPrefix.optimizePrefixes(optimized, p -> optimize(p));

        List<SharedPrefixRef> refs = refs(result);
        assertThat(refs, hasSize(2));
        // gender and n are read, s and m are not
        assertThat(refs.getFirst().output().size(), lessThan(columnsBefore));
        assertThat(refs.get(0).output().size(), equalTo(refs.get(1).output().size()));
        assertThat(refs.getFirst().prefix().plan().output().size(), equalTo(refs.getFirst().output().size()));
        assertThat(refs.getFirst().prefix().plan().output().stream().map(a -> a.name()).toList(), contains("n", "gender"));
        assertTrue(result.optimized());
    }

    public void testAPlanWithoutAForkIsLeftAlone() {
        LogicalPlan plan = analyzed(AGGREGATED_PREFIX + " | SORT n DESC | LIMIT 3");
        assertThat(SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED), sameInstance(plan));
        assertThat(refs(plan), empty());
    }

    /**
     * INLINE STATS runs in phases, and takes an aggregation for its child: a FORK whose branches have one shares nothing.
     */
    public void testNothingIsSharedWithAnInlineStats() {
        LogicalPlan plan = analyzed(
            AGGREGATED_PREFIX + " | INLINE STATS total = SUM(n) | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(total))"
        );
        assertThat(SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED), sameInstance(plan));
    }

    /**
     * A plan with a join that runs a sub-plan runs in phases, and the sub-plan is built from the side of the join that would hold a
     * prefix, so the plan cannot run with the prefixes shared.
     */
    public void testAPlanWithASubPlanJoinCannotRunShared() {
        LogicalPlan optimized = optimize(
            analyzed(AGGREGATED_PREFIX + " | INLINE STATS total = SUM(n) | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(total))")
        );
        assertThat(optimized.anyMatch(SubPlanJoin.class::isInstance), equalTo(true));
        assertFalse(SharedForkPrefix.canRun(optimized));
        assertTrue(SharedForkPrefix.canRun(optimize(analyzed(AGGREGATED_PREFIX + " | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(n))"))));
    }
}
