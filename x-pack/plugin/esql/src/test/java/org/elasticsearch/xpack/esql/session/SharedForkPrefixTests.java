/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefixRef;
import org.elasticsearch.xpack.esql.plan.logical.WithSharedPrefix;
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
 * Tests which {@code FORK} branches share a prefix, subset sharing, filter disjunction pushdown,
 * and {@link WithSharedPrefix} tree visibility. Execution is covered by {@code ForkSharedPrefixIT}.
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

    private static List<WithSharedPrefix> withShared(LogicalPlan plan) {
        List<WithSharedPrefix> nodes = new ArrayList<>();
        plan.forEachDown(WithSharedPrefix.class, nodes::add);
        return nodes;
    }

    public void testOffSharesNothing() {
        LogicalPlan plan = analyzed(AGGREGATED_PREFIX + " | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(n))");
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(plan, ForkSharePrefix.OFF);
        assertFalse(shared.hasShared());
        assertThat(shared.plan(), sameInstance(plan));
    }

    public void testBoundedSharesAnAggregatedPrefix() {
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(n)) (STATS c = SUM(s) BY gender)"),
            ForkSharePrefix.BOUNDED
        );
        assertTrue(shared.hasShared());
        List<SharedPrefixRef> refs = refs(shared.plan());
        assertThat(refs, hasSize(3));
        assertThat(refs.stream().map(SharedPrefixRef::prefixId).distinct().toList(), hasSize(1));
        assertThat(shared.prefixes().get(refs.getFirst().prefixId()), instanceOf(Aggregate.class));
        assertTrue(shared.plan().analyzed());
        assertTrue(shared.plan().preOptimized());
    }

    /**
     * A prefix that only filters is every row of the source, and each branch can push the filter that follows it to Lucene.
     */
    public void testBoundedLeavesAFilterOnlyPrefixToTheBranches() {
        LogicalPlan plan = analyzed("FROM test | WHERE salary > 1000 | FORK (STATS c = COUNT(*) BY gender) (STATS c = SUM(salary))");
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED);
        assertFalse(shared.hasShared());
        assertThat(shared.plan(), sameInstance(plan));
    }

    public void testNothingIsSharedWhenTheBranchesDifferAtTheSource() {
        LogicalPlan plan = analyzed(
            "FROM test | FORK (WHERE gender == \"M\" | STATS c = COUNT(*)) (WHERE gender == \"F\" | STATS c = COUNT(*))"
        );
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED);
        assertFalse(shared.hasShared());
        assertThat(shared.plan(), sameInstance(plan));
    }

    /**
     * The largest plan that all the branches have is shared, wherever each of them has it.
     */
    public void testTheLargestCommonPlanIsShared() {
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | EVAL k = n / 2 | FORK (STATS c = COUNT(*) BY k) (STATS c = SUM(s))"),
            ForkSharePrefix.BOUNDED
        );
        String id = refs(shared.plan()).getFirst().prefixId();
        assertThat(shared.prefixes().get(id).output().stream().map(a -> a.name()).toList().contains("k"), equalTo(true));
    }

    /**
     * Branches that share a prefix form a group even when another sibling branch does not share it.
     */
    public void testSubsetSharingLeavesUnrelatedBranchAlone() {
        String query = """
            FROM test
            | FORK (STATS n = COUNT(*), s = SUM(salary) BY gender | SORT n DESC | LIMIT 3)
                   (STATS n = COUNT(*), s = SUM(salary) BY gender | STATS t = SUM(n))
                   (WHERE salary > 1000 | STATS c = COUNT(*))
            """;
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(analyzed(query), ForkSharePrefix.BOUNDED);
        assertTrue(shared.hasShared());
        List<SharedPrefixRef> refs = refs(shared.plan());
        assertThat(refs, hasSize(2));
        assertThat(shared.prefixes().size(), equalTo(1));

        LogicalPlan optimized = optimize(shared.plan());
        LogicalPlan result = SharedForkPrefix.optimizePrefixes(optimized, shared.prefixes(), this::optimize);
        assertThat(withShared(result), hasSize(1));
        // Both the shared prefix's EsRelation and the unshared branch's EsRelation are visible in the tree.
        assertThat(result.collect(EsRelation.class), hasSize(2));
    }

    /**
     * Once the branches are optimized, the prefix is cut to the columns that any of them reads, optimized once,
     * and attached via {@link WithSharedPrefix} so tree walks see its relations.
     */
    public void testThePrefixIsCutToWhatTheBranchesReadAndVisibleInTree() {
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(
            analyzed(AGGREGATED_PREFIX + " | FORK (STATS c = SUM(n) BY gender) (STATS t = SUM(n))"),
            ForkSharePrefix.BOUNDED
        );
        int columnsBefore = refs(shared.plan()).getFirst().output().size();
        LogicalPlan optimized = optimize(shared.plan());
        assertTrue(SharedForkPrefix.canRun(optimized));
        LogicalPlan result = SharedForkPrefix.optimizePrefixes(optimized, shared.prefixes(), this::optimize);

        List<WithSharedPrefix> wrappers = withShared(result);
        assertThat(wrappers, hasSize(1));
        List<SharedPrefixRef> refs = refs(result);
        assertThat(refs, hasSize(2));
        LogicalPlan prefixPlan = wrappers.getFirst().prefixes().get(refs.getFirst().prefixId());
        // gender and n are read, s and m are not
        assertThat(refs.getFirst().output().size(), lessThan(columnsBefore));
        assertThat(refs.get(0).output().size(), equalTo(refs.get(1).output().size()));
        assertThat(prefixPlan.output().size(), equalTo(refs.getFirst().output().size()));
        assertThat(prefixPlan.output().stream().map(a -> a.name()).toList(), contains("n", "gender"));
        // The underlying EsRelation is reachable via normal tree traversal.
        assertThat(result.collect(EsRelation.class), hasSize(1));
        assertTrue(result.optimized());
    }

    /**
     * When every branch ends up with the same deterministic filter directly above the shared prefix after optimization
     * (e.g. after eval inlining or constant folding), that filter is pushed into the shared prefix so it runs once.
     * Distinct per-branch filters are left on the branches so moderate-selectivity queries do not pay extra compaction.
     */
    public void testCommonBranchFilterIsPushedIntoPrefix() {
        String commonQuery = AGGREGATED_PREFIX
            + " | FORK (EVAL g = gender | WHERE g == \"M\" | STATS c = SUM(n)) (WHERE gender == \"M\" | STATS t = SUM(s))";
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(analyzed(commonQuery), ForkSharePrefix.BOUNDED);
        LogicalPlan optimized = optimize(shared.plan());
        LogicalPlan result = SharedForkPrefix.optimizePrefixes(optimized, shared.prefixes(), this::optimize);

        WithSharedPrefix wrapper = withShared(result).getFirst();
        LogicalPlan prefixPlan = wrapper.prefixes().values().iterator().next();
        assertTrue("expected common branch filter pushed into shared prefix: " + prefixPlan, prefixPlan.anyMatch(Filter.class::isInstance));

        // Distinct per-branch filters must not add a synthetic OR filter above the shared aggregation.
        String distinctQuery = AGGREGATED_PREFIX
            + " | FORK (WHERE gender == \"M\" | STATS c = SUM(n)) (WHERE gender == \"F\" | STATS t = SUM(s))";
        SharedForkPrefix.Shared distinctShared = SharedForkPrefix.share(analyzed(distinctQuery), ForkSharePrefix.BOUNDED);
        LogicalPlan distinctResult = SharedForkPrefix.optimizePrefixes(
            optimize(distinctShared.plan()),
            distinctShared.prefixes(),
            this::optimize
        );
        LogicalPlan distinctPrefix = withShared(distinctResult).getFirst().prefixes().values().iterator().next();
        assertFalse(
            "distinct filters should not add an OR filter above Aggregate: " + distinctPrefix,
            distinctPrefix.anyMatch(Filter.class::isInstance)
        );
    }

    public void testAPlanWithoutAForkIsLeftAlone() {
        LogicalPlan plan = analyzed(AGGREGATED_PREFIX + " | SORT n DESC | LIMIT 3");
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED);
        assertFalse(shared.hasShared());
        assertThat(shared.plan(), sameInstance(plan));
        assertThat(refs(plan), empty());
    }

    /**
     * INLINE STATS runs in phases, and takes an aggregation for its child: a FORK whose branches have one shares nothing.
     */
    public void testNothingIsSharedWithAnInlineStats() {
        LogicalPlan plan = analyzed(
            AGGREGATED_PREFIX + " | INLINE STATS total = SUM(n) | FORK (SORT n DESC | LIMIT 3) (STATS c = SUM(total))"
        );
        SharedForkPrefix.Shared shared = SharedForkPrefix.share(plan, ForkSharePrefix.BOUNDED);
        assertFalse(shared.hasShared());
        assertThat(shared.plan(), sameInstance(plan));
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
