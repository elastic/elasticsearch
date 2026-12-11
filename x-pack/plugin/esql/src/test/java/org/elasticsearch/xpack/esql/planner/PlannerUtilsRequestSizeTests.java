/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.EnrichResolution;
import org.elasticsearch.xpack.esql.analysis.Verifier;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.telemetry.Metrics;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.emptyInferenceResolution;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.loadMapping;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.of;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.relation;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.testAnalyzerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.defaultLookupResolution;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.indexResolutions;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests the request size {@link PlannerUtils#requestSizeForDataNodeRequest} reads from the plan of a data node request.
 * The queries are planned as the coordinator plans them and split as
 * {@link org.elasticsearch.xpack.esql.plugin.ComputeService} splits them, so that the plans read here have the shape of
 * the ones a data node receives. The plans built by hand are put below the sink of an exchange for the same reason.
 */
public class PlannerUtilsRequestSizeTests extends ESTestCase {

    private TestPlannerOptimizer planner;

    @Before
    public void init() {
        Map<String, EsField> mapping = loadMapping("mapping-basic.json");
        EsIndex test = EsIndexGenerator.esIndex("test", mapping, Map.of("test", IndexMode.STANDARD));
        Analyzer analyzer = new Analyzer(
            testAnalyzerContext(
                TEST_CFG,
                TEST_FUNCTION_REGISTRY,
                indexResolutions(test),
                defaultLookupResolution(),
                new EnrichResolution(),
                emptyInferenceResolution()
            ),
            new Verifier(new Metrics(TEST_FUNCTION_REGISTRY, true, true), new XPackLicenseState(() -> 0L))
        );
        planner = new TestPlannerOptimizer(TEST_CFG, analyzer);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testLimit() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | LIMIT 20
            """), equalTo(20));
    }

    /**
     * A query without a {@code LIMIT} gets the default one, which the shards are asked for like any other.
     */
    public void testDefaultLimit() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            """), equalTo(TEST_CFG.resultTruncationDefaultSize(false)));
    }

    public void testLimitAboveRowPreservingCommands() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | EVAL double_salary = salary * 2
            | KEEP last_name, double_salary
            | LIMIT 20
            """), equalTo(20));
    }

    /**
     * The fragment sent to the data nodes ends with the top N that a {@code SORT} followed by a {@code LIMIT} becomes.
     */
    public void testTopNOnScore() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test METADATA _score
            | WHERE MATCH(last_name, "doe")
            | SORT _score DESC
            | LIMIT 20
            """), equalTo(20));
    }

    public void testTopNOnField() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | SORT emp_no
            | LIMIT 20
            """), equalTo(20));
    }

    /**
     * The plan sent to the data nodes ends at the first limit above the relation. A filter and a second limit above it
     * run on the coordinator, so the larger, inner limit is the one the shards are asked for.
     */
    public void testNearestLimit() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | LIMIT 200
            | WHERE salary > 1
            | LIMIT 100
            """), equalTo(200));
    }

    /**
     * Variation of {@code testNearestLimit} with a {@code SORT} between the two limits, which becomes a {@code TopN} on the data nodes.
     */
    public void testNearestLimitTopN() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | SORT emp_no
            | LIMIT 200
            | WHERE salary > 1
            | LIMIT 100
            """), equalTo(200));
    }

    /**
     * Two limits with nothing between them that drops rows are combined into the smaller one before the plan is sent.
     */
    public void testCombinedLimits() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | LIMIT 200
            | EVAL double_salary = salary * 2
            | LIMIT 100
            """), equalTo(100));
    }

    public void testLimitAboveLookupJoin() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | RENAME languages AS language_code
            | LOOKUP JOIN languages_lookup ON language_code
            | LIMIT 20
            """), equalTo(20));
    }

    /**
     * An aggregation reads every row its input matches, so the shards are not asked for any number of them.
     */
    public void testAggregationHasNoRequestSize() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | STATS c = COUNT(*)
            """), nullValue());
    }

    /**
     * A limit above an aggregation bounds the groups the query returns, not the rows the aggregation reads.
     */
    public void testLimitAboveAggregationHasNoRequestSize() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | STATS c = COUNT(*) BY gender
            | SORT c DESC
            | LIMIT 5
            """), nullValue());
    }

    public void testAggregationAboveLimit() {
        assertThat(buildPlanAndGetDataNodeRequestSize("""
            FROM test
            | WHERE MATCH(last_name, "doe")
            | LIMIT 20
            | STATS c = COUNT(*)
            """), equalTo(20));
    }

    /**
     * Each branch of a {@code FORK} is sent to the data nodes in a request of its own, with its own limit.
     */
    public void testForkBranchesWithDifferentLimits() {
        assertThat(buildPlanAndGetDataNodeRequestSizes("""
            FROM test
            | FORK (WHERE MATCH(last_name, "doe") | LIMIT 15)
                   (WHERE MATCH(last_name, "smith") | LIMIT 25)
            """), contains(15, 25));
    }

    /**
     * Each subquery is sent to the data nodes in a request of its own, with its own limit.
     */
    public void testSubqueriesWithDifferentLimits() {
        assumeTrue("Requires subquery in FROM command support", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertThat(buildPlanAndGetDataNodeRequestSizes("""
            FROM (FROM test | WHERE MATCH(last_name, "doe") | LIMIT 15),
                 (FROM test | WHERE MATCH(last_name, "smith") | LIMIT 25)
            """), contains(15, 25));
    }

    public void testSubqueriesWithLimitAndTopNAndAggregation() {
        assumeTrue("Requires subquery in FROM command support", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertThat(buildPlanAndGetDataNodeRequestSizes("""
            FROM (FROM test | WHERE MATCH(last_name, "doe") | LIMIT 15 | KEEP emp_no),
                 (FROM test | WHERE MATCH(last_name, "smith") | SORT emp_no | LIMIT 25 | KEEP emp_no),
                 (FROM test | WHERE MATCH(last_name, "jones") | STATS emp_no = MAX(emp_no))
            """), contains(15, 25, null));
    }

    /**
     * A fragment can hold more than one limit, the limit nearest to the relation is the
     * one that bounds the rows read from the shard, whatever the limits above it are.
     */
    public void testSeveralLimitsInTheSameFragment() {
        LogicalPlan inner =
            new Limit(Source.EMPTY, of(200),
              new Filter(Source.EMPTY, relation(), Literal.TRUE));
        LogicalPlan plan =
            new Limit(Source.EMPTY, of(100),
              new Filter(Source.EMPTY, inner, Literal.TRUE));
        assertThat(wrapInExchangeSinkAndGetRequestSize(plan), equalTo(200));

        LogicalPlan smallerInner =
            new Limit(Source.EMPTY, of(50),
              new Filter(Source.EMPTY, relation(), Literal.TRUE));
        plan =
            new Limit(Source.EMPTY, of(100),
                new Filter(Source.EMPTY, smallerInner, Literal.TRUE));
        assertThat(wrapInExchangeSinkAndGetRequestSize(plan), equalTo(50));
    }

    public void testLimitAboveAggregationInTheSameFragment() {
        EsRelation relation = relation();
        LogicalPlan fragment = new Limit(Source.EMPTY, of(5), new Aggregate(Source.EMPTY, relation, List.of(), List.of()));
        assertThat(wrapInExchangeSinkAndGetRequestSize(fragment), nullValue());
    }

    /**
     * A limit per group lets through more rows than its limit, and stops the limit above it from bounding its input.
     */
    public void testLimitByHasNoRequestSize() {
        EsRelation relation = relation();
        LogicalPlan limitBy = new LimitBy(Source.EMPTY, of(3), relation, List.of());
        assertThat(wrapInExchangeSinkAndGetRequestSize(limitBy), nullValue());
        assertThat(wrapInExchangeSinkAndGetRequestSize(new Limit(Source.EMPTY, of(20), limitBy)), nullValue());
        assertThat(wrapInExchangeSinkAndGetRequestSize(new LimitBy(Source.EMPTY, of(3), new Limit(Source.EMPTY, of(20), relation), List.of())), equalTo(20));
    }

    public void testLimitThatIsNotAnIntegerLiteral() {
        LogicalPlan fragment = new Limit(Source.EMPTY, Literal.keyword(Source.EMPTY, "20"), relation());
        assertThat(wrapInExchangeSinkAndGetRequestSize(fragment), nullValue());
    }

    public void testPlanWithoutFragmentHasNoRequestSize() {
        PhysicalPlan coordinatorOnly = planner.distributedPlan("ROW a = 1 | LIMIT 20");
        assertThat(coordinatorOnly.collect(FragmentExec.class), hasSize(0));
        assertThat(PlannerUtils.requestSizeForDataNodeRequest(belowSink(coordinatorOnly)), nullValue());
    }

    private Integer buildPlanAndGetDataNodeRequestSize(String query) {
        SubPlan subPlan = PlannerUtils.buildSubPlan(planner.distributedPlan(query));
        assertThat("expected a query with a single branch", subPlan, instanceOf(SubPlan.Leaf.class));
        return PlannerUtils.requestSizeForDataNodeRequest(dataNodePlan(subPlan.plan()));
    }

    /**
     * The request size of each branch of a query that has several, in the order of the branches.
     */
    private List<Integer> buildPlanAndGetDataNodeRequestSizes(String query) {
        SubPlan subPlan = PlannerUtils.buildSubPlan(planner.distributedPlan(query));
        assertThat("expected a query with several branches", subPlan, instanceOf(SubPlan.Merge.class));
        List<Integer> sizes = new ArrayList<>();
        for (SubPlan branch : ((SubPlan.Merge) subPlan).children()) {
            assertThat("expected a branch without branches of its own", branch, instanceOf(SubPlan.Leaf.class));
            sizes.add(PlannerUtils.requestSizeForDataNodeRequest(dataNodePlan(branch.plan())));
        }
        return sizes;
    }

    /**
     * The request size of a data node request that runs {@code fragment}.
     */
    private static Integer wrapInExchangeSinkAndGetRequestSize(LogicalPlan fragment) {
        return PlannerUtils.requestSizeForDataNodeRequest(belowSink(new FragmentExec(fragment)));
    }

    /**
     * Puts {@code plan} below the sink of an exchange, which is what the plan of a data node request starts with.
     */
    private static PhysicalPlan belowSink(PhysicalPlan plan) {
        return new ExchangeSinkExec(Source.EMPTY, plan.output(), false, plan);
    }

    /**
     * The plan a data node runs for {@code plan}: the part below its exchange, which holds a single fragment.
     */
    private static PhysicalPlan dataNodePlan(PhysicalPlan plan) {
        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, TEST_CFG).v2();
        assertNotNull("expected a plan that reads from data nodes", dataNodePlan);
        List<FragmentExec> fragments = new ArrayList<>();
        dataNodePlan.forEachDown(FragmentExec.class, fragments::add);
        assertThat(fragments, hasSize(1));
        return dataNodePlan;
    }
}
