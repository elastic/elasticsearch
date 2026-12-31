/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.SubPlans;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

/**
 * These are negative tests for IN and NOT IN subquery, the positive tests are in {@code LogicalPlanOptimizerInSubqueryGoldenTests}.
 * <ul>
 *     <li>If {@code Knn} is referenced inside an IN subquery without an explicit {@code Limit}, {@code VerificationException} is thrown.
 *     <li>If {@code Sort} is referenced inside an IN subquery without an explicit {@code Limit}, {@code VerificationException} is thrown.
 * </ul>
 * These queries work if an explicit {@code Limit} is specified inside the IN subquery.
 */
public class LogicalPlanOptimizerInSubqueryTests extends AbstractLogicalPlanOptimizerTests {

    public LogicalPlanOptimizerInSubqueryTests(VersionMode versionMode) {
        super(versionMode);
    }

    // -- SORT inside IN subquery tests --
    public void testRejectsSortWithoutLimitInSubquery() {
        String operator = randomBoolean() ? "IN" : "NOT IN";
        String inSubquery = "emp_no " + operator + " (FROM test | SORT emp_no | KEEP emp_no)";
        var e = expectThrows(VerificationException.class, () -> planInSubquery("FROM test | WHERE " + inSubquery));
        assertThat(e.getMessage(), containsString("IN subquery [" + inSubquery + "] cannot yet have an unbounded SORT"));
    }

    // -- KNN inside IN subquery tests --
    /**
     * Verifies that a {@code KNN} function inside an IN / NOT IN subquery without a LIMIT in the subquery is rejected: KNN needs
     * a LIMIT after it to set the number of nearest neighbors (k).
     * <p>
     * The trailing {@code STATS} is an optimization breaker: it stops the outer query's implicit {@code LIMIT} from being
     * pushed (by {@code PushLimitToKnn}) through the SemiJoin into the subquery's KNN, so the KNN genuinely has no LIMIT.
     */
    public void testRejectsKnnWithoutLimitInSubquery() {
        String operator = randomBoolean() ? "IN" : "NOT IN";
        var e = expectThrows(
            VerificationException.class,
            () -> optimize(
                typesAnalyzer().query(
                    "FROM types | WHERE integer "
                        + operator
                        + " (FROM types | WHERE knn(dense_vector, [0, 1, 2]) | KEEP integer) | STATS c = COUNT(*)"
                )
            )
        );
        assertThat(
            e.getMessage(),
            containsString(
                "[KNN] function must specify a k option or be used with a LIMIT clause after it to set"
                    + " the number of nearest neighbors to find"
            )
        );
    }

    // -- view with unbounded SORT referenced from an IN subquery tests --

    /**
     * Verifies that an IN / NOT IN subquery referencing a view whose definition contains a SORT (but the subquery has no LIMIT)
     * is rejected: after the view is expanded into the SemiJoin, its unbounded SORT is not supported.
     */
    public void testRejectsViewWithUnboundedSortInSubquery() {
        String operator = randomBoolean() ? "IN" : "NOT IN";
        var e = expectThrows(VerificationException.class, () -> {
            TestAnalyzer viewAnalyzer = analyzer().addEmployees("test").addView("sorted_emps", "FROM test | SORT emp_no | KEEP emp_no");
            optimize(viewAnalyzer.query("FROM test | WHERE emp_no " + operator + " (FROM sorted_emps)"));
        });
        assertThat(e.getMessage(), containsString("cannot yet have an unbounded SORT"));
    }

    private void planInSubquery(String query) {
        TestAnalyzer inSubqueryAnalyzer = analyzer().addEmployees("test");
        optimize(inSubqueryAnalyzer.query(query));
    }

    // -- postSubstitutionFilterPushdown() tests --

    public void testPostSubstitutionBatchNameAndUnresolvedHolderGuard() {
        assertThat(LogicalPlanOptimizer.postSubstitutionFilterPushdown().name(), equalTo("Post Substitution Filter Pushdown"));

        LogicalPlan optimized = optimize(
            analyzer().addEmployees("test").query("FROM test | WHERE emp_no IN (FROM test | KEEP emp_no) | KEEP emp_no")
        );
        SubPlans subPlans = SubPlans.of(optimized);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> LogicalPlanOptimizer.optimizePostSubstitution(subPlans.mainPlan(), logicalOptimizerCtx)
        );
        assertThat(e.getMessage(), containsString("unresolved sub-plan holders or stubs"));
    }

    public void testPostSubstitutionStackedAliasProjectEvalConvergence() throws Exception {
        LogicalPlan baseOptimized = optimize(analyzer().addEmployees("test").query("FROM test | KEEP emp_no, first_name"));
        EsRelation relation = baseOptimized.collect(EsRelation.class).getFirst();
        Attribute empNo = relation.output().stream().filter(a -> a.name().equals("emp_no")).findFirst().orElseThrow();
        Attribute firstName = relation.output().stream().filter(a -> a.name().equals("first_name")).findFirst().orElseThrow();

        // Build a stacked Project -> Eval -> Project -> Project chain with an unoptimized substituted Filter on top.
        Alias evalAlias = new Alias(Source.EMPTY, "a", empNo);
        Eval eval = new Eval(Source.EMPTY, relation, List.of(evalAlias));
        Alias proj1Alias = new Alias(Source.EMPTY, "b", evalAlias.toAttribute());
        Project proj1 = new Project(Source.EMPTY, eval, List.of(firstName, proj1Alias));
        Alias proj2Alias = new Alias(Source.EMPTY, "c", proj1Alias.toAttribute());
        Project proj2 = new Project(Source.EMPTY, proj1, List.of(firstName, proj2Alias));
        Alias proj3Alias = new Alias(Source.EMPTY, "d", proj2Alias.toAttribute());
        Project proj3 = new Project(Source.EMPTY, proj2, List.of(firstName, proj3Alias));

        Filter substitutedFilter = new Filter(
            Source.EMPTY,
            proj3,
            new In(Source.EMPTY, proj3Alias.toAttribute(), List.of(Literal.integer(Source.EMPTY, 10001)))
        );
        LogicalPlan completed = new Project(Source.EMPTY, substitutedFilter, List.of(firstName, proj3Alias.toAttribute()));
        // Only pre-existing leaf/base nodes were marked optimized before substitution; substitutedFilter and stacked wrapper are not.
        assertThat(completed.optimized(), is(false));

        LogicalPlan rewritten = LogicalPlanOptimizer.optimizePostSubstitution(completed, logicalOptimizerCtx);

        assertOutputIdsAndTypesEqual(completed.output(), rewritten.output());
        rewritten.forEachDown(node -> assertThat("every node must be marked optimized", node.optimized(), is(true)));

        // Single invocation must converge across all stacked Project and Eval nodes onto EsRelation.
        EsRelation leaf = rewritten.collect(EsRelation.class).getFirst();
        Filter pushedFilter = rewritten.collect(Filter.class).getFirst();
        assertThat(pushedFilter.child(), is(leaf));
        In pushedIn = as(pushedFilter.condition(), In.class);
        assertThat(as(pushedIn.value(), Attribute.class).id(), equalTo(empNo.id()));
        assertThat(rewritten.collect(Filter.class).size(), equalTo(1));

        // Data-node local optimizer must also preserve convergence without pushing or splitting the filter away.
        LogicalPlan locallyOptimized = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(
                logicalOptimizerCtx.configuration(),
                logicalOptimizerCtx.foldCtx(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ).localOptimize(rewritten);
        Filter localFilter = locallyOptimized.collect(Filter.class).getFirst();
        assertThat(localFilter.child(), is(locallyOptimized.collect(EsRelation.class).getFirst()));
        assertThat(as(as(localFilter.condition(), In.class).value(), Attribute.class).id(), equalTo(empNo.id()));
        assertThat(locallyOptimized.collect(Filter.class).size(), equalTo(1));
    }

    public void testPostSubstitutionSkipsUntouchedOptimizedSubtrees() throws Exception {
        LogicalPlan baseLeft = optimize(analyzer().addEmployees("left_ds").query("FROM left_ds | KEEP emp_no"));
        EsRelation leftRel = baseLeft.collect(EsRelation.class).getFirst();
        Attribute leftEmpNo = leftRel.output().getFirst();

        LogicalPlan baseRight = optimize(analyzer().addEmployees("right_ds").query("FROM right_ds | KEEP emp_no"));
        EsRelation rightRel = baseRight.collect(EsRelation.class).getFirst();
        Attribute rightEmpNo = rightRel.output().getFirst();

        LogicalPlan untouchedRight = new Filter(
            Source.EMPTY,
            new Project(Source.EMPTY, rightRel, List.of(rightEmpNo)),
            new IsNotNull(Source.EMPTY, rightEmpNo)
        );
        untouchedRight.forEachUp(LogicalPlan::setOptimized);

        Alias leftAlias = new Alias(Source.EMPTY, "a", leftEmpNo);
        Eval leftEval = new Eval(Source.EMPTY, leftRel, List.of(leftAlias));
        Join join = new Join(
            Source.EMPTY,
            leftEval,
            untouchedRight,
            JoinTypes.LEFT,
            List.of(leftEmpNo),
            List.of(rightEmpNo),
            null,
            Join.ExecuteLocation.ANY
        );
        Filter rootFilter = new Filter(
            Source.EMPTY,
            join,
            new In(Source.EMPTY, leftAlias.toAttribute(), List.of(Literal.integer(Source.EMPTY, 10001)))
        );

        LogicalPlan rewritten = LogicalPlanOptimizer.optimizePostSubstitution(rootFilter, logicalOptimizerCtx);
        Join rewrittenJoin = rewritten.collect(Join.class).getFirst();
        assertThat("untouched already-optimized subtree must be skipped intact", rewrittenJoin.right(), sameInstance(untouchedRight));
        Filter pushedLeft = rewrittenJoin.left().collect(Filter.class).getFirst();
        assertThat(pushedLeft.child(), sameInstance(leftRel));
    }

    public void testPostSubstitutionInlineJoinAndHashJoinMapping() throws Exception {
        assumeTrue("INLINE STATS requires INLINE_STATS capability", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());

        // 1. Ungrouped INLINE STATS + IN subquery: InlineJoin resolves to Eval, and Filter pushes past Eval & Project to EsRelation.
        LogicalPlan ungroupedPlan = optimize(
            analyzer().addEmployees("test")
                .query("FROM test | EVAL y = emp_no | INLINE STATS c = COUNT(*) | WHERE y IN (FROM test | KEEP emp_no) | KEEP emp_no, c")
        );
        LogicalPlan ungroupedCompleted = completeSubPlans(ungroupedPlan, AbstractInSubqueryJoin.DEFAULT_FILTER_PATH_MAX_VALUES, 10001);
        LogicalPlan ungroupedRewritten = LogicalPlanOptimizer.optimizePostSubstitution(ungroupedCompleted, logicalOptimizerCtx);
        assertOutputIdsAndTypesEqual(ungroupedCompleted.output(), ungroupedRewritten.output());
        ungroupedRewritten.forEachDown(node -> assertThat(node.optimized(), is(true)));
        Filter ungroupedFilter = ungroupedRewritten.collect(Filter.class).getFirst();
        assertThat(ungroupedFilter.child(), instanceOf(EsRelation.class));
        assertThat(as(as(ungroupedFilter.condition(), In.class).value(), Attribute.class).name(), equalTo("emp_no"));
        assertThat(ungroupedCompleted.collect(Filter.class).getFirst().optimized(), is(false));
        assertThat(ungroupedRewritten.optimized(), is(true));
        assertThat(ungroupedRewritten.anyMatch(InlineJoin.class::isInstance), is(false));
        assertThat(ungroupedRewritten.anyMatch(Eval.class::isInstance), is(true));
        new Mapper().map(new Versioned<>(ungroupedRewritten, minimumVersion));

        // 2. Grouped INLINE STATS + IN subquery on grouping key: InlineJoin stays InlineJoin(left, LocalRelation) and maps cleanly.
        LogicalPlan groupedPlan = optimize(
            analyzer().addEmployees("test")
                .query("FROM test | INLINE STATS c = COUNT(*) BY emp_no | WHERE emp_no IN (FROM test | KEEP emp_no) | KEEP emp_no, c")
        );
        LogicalPlan groupedCompleted = completeSubPlans(groupedPlan, AbstractInSubqueryJoin.DEFAULT_FILTER_PATH_MAX_VALUES, 10001);
        LogicalPlan groupedRewritten = LogicalPlanOptimizer.optimizePostSubstitution(groupedCompleted, logicalOptimizerCtx);
        assertOutputIdsAndTypesEqual(groupedCompleted.output(), groupedRewritten.output());
        groupedRewritten.forEachDown(node -> assertThat(node.optimized(), is(true)));
        InlineJoin inlineJoin = groupedRewritten.collect(InlineJoin.class).getFirst();
        assertThat(inlineJoin.right(), instanceOf(LocalRelation.class));
        assertThat(inlineJoin.left(), instanceOf(Filter.class));
        assertThat(as(inlineJoin.left(), Filter.class).child(), instanceOf(EsRelation.class));
        new Mapper().map(new Versioned<>(groupedRewritten, minimumVersion));

        // 3. Hash-join route (threshold = 0): Join(left, LocalRelation) stays un-pushed into LocalRelation and maps to HashJoinExec.
        LogicalPlan hashPlan = optimize(
            analyzer().addEmployees("test").query("FROM test | EVAL y = emp_no | WHERE y IN (FROM test | KEEP emp_no) | KEEP emp_no")
        );
        LogicalPlan hashCompleted = completeSubPlans(hashPlan, 0, 10001);
        LogicalPlan hashRewritten = LogicalPlanOptimizer.optimizePostSubstitution(hashCompleted, logicalOptimizerCtx);
        assertOutputIdsAndTypesEqual(hashCompleted.output(), hashRewritten.output());
        hashRewritten.forEachDown(node -> assertThat(node.optimized(), is(true)));
        Join hashJoin = hashRewritten.collect(Join.class).getFirst();
        assertThat(hashJoin.right(), instanceOf(LocalRelation.class));
        PhysicalPlan hashPhysical = new Mapper().map(new Versioned<>(hashRewritten, minimumVersion));
        assertThat(
            hashPhysical.anyMatch(
                p -> p instanceof HashJoinExec || (p instanceof FragmentExec f && f.fragment().anyMatch(Join.class::isInstance))
            ),
            is(true)
        );
    }

    private static LogicalPlan completeSubPlans(LogicalPlan optimizedPlan, int hashJoinThreshold, int keyVal) throws Exception {
        SubPlans subPlans = SubPlans.of(optimizedPlan);
        SubPlanJoin.ResultContext ctx = new SubPlanJoin.ResultContext(
            hashJoinThreshold,
            rel -> 0,
            TestBlockFactory.getNonBreakingInstance(),
            null
        );
        while (true) {
            SubPlans.SubPlan next = subPlans.next();
            if (next == null) {
                return subPlans.mainPlan();
            }
            List<Attribute> schema = next.plan().output();
            Block[] blocks = new Block[schema.size()];
            for (int i = 0; i < schema.size(); i++) {
                Attribute attr = schema.get(i);
                blocks[i] = switch (attr.dataType()) {
                    case INTEGER -> BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), keyVal, 1);
                    case LONG -> BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), 1L, 1);
                    default -> throw new AssertionError("unexpected schema attribute type: " + attr);
                };
            }
            Page page = new Page(blocks);
            subPlans.complete(next.id(), new LocalRelation(Source.EMPTY, schema, LocalSupplier.of(page)), ctx);
        }
    }

    private static void assertOutputIdsAndTypesEqual(List<Attribute> expected, List<Attribute> actual) {
        assertThat(actual.size(), equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat(actual.get(i).id(), equalTo(expected.get(i).id()));
            assertThat(actual.get(i).dataType(), equalTo(expected.get(i).dataType()));
        }
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }
}
