/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushLimitIntoEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.optimizer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests for {@link PushLimitIntoEqlRelation}: only a {@code LIMIT} directly above an event {@link EqlRelation} with
 * {@code result_position: head} and no EQL {@code head}/{@code tail} pipe is pushed; otherwise {@code pushedLimit} is {@code null}.
 */
public class LogicalPlanOptimizerEqlTests extends ESTestCase {

    private static final String HEAD = " WITH {\"result_position\": \"head\"}";

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testHeadLimitIsPushedIntoEventRelation() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | LIMIT 5", 5);
    }

    public void testHeadLimitBehindKeepIsPushed() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | KEEP pid | LIMIT 2", 2);
    }

    public void testHeadLimitBehindEvalIsPushed() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | EVAL next = pid + 1 | LIMIT 2", 2);
    }

    public void testHeadSequenceLimitIsNotPushed() {
        assertPushedLimit("EQL eql_test \"sequence [process where true] [network where true]\"" + HEAD + " | LIMIT 3", null);
    }

    public void testHeadSampleLimitIsNotPushed() {
        assertPushedLimit("EQL eql_test \"sample by category [process where true] [network where true]\"" + HEAD + " | LIMIT 4", null);
    }

    public void testSmallestLimitIsPushed() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | LIMIT 5 | KEEP pid | LIMIT 3", 3);
    }

    public void testTailIsTheDefaultAndBlocksPush() {
        assertPushedLimit("EQL eql_test \"process where true\" | LIMIT 5", null);
    }

    public void testExplicitTailResultPositionBlocksPush() {
        assertPushedLimit("EQL eql_test \"process where true\" WITH {\"result_position\": \"tail\"} | LIMIT 2", null);
    }

    public void testTailSequenceLimitIsNotPushed() {
        assertPushedLimit("EQL eql_test \"sequence [process where true] [network where true]\" | LIMIT 3", null);
    }

    public void testTailSampleLimitIsNotPushed() {
        assertPushedLimit("EQL eql_test \"sample by category [process where true] [network where true]\" | LIMIT 4", null);
    }

    public void testImplicitLimitIsPushedLikeAnyOther() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD, 1000);
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | KEEP pid", 1000);
    }

    public void testLimitEqualToTheImplicitOneIsPushed() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | LIMIT 1000", 1000);
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | LIMIT 10000", 10000);
    }

    public void testLimitAboveTheMaxIsPushedAsTheMax() {
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | LIMIT 1000000", 10000);
    }

    public void testImplicitLimitOfATailQueryIsNotPushed() {
        assertPushedLimit("EQL eql_test \"process where true\"", null);
    }

    public void testStatsBlocksLimitPushdown() {
        // The implicit limit sits above the Aggregate, never reaching the relation.
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | STATS c = COUNT(*)", null);
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | STATS c = COUNT(*) | LIMIT 2", null);
    }

    public void testFilterBlocksLimitPushdown() {
        // A limit above a Filter must not be pushed: the source has to over-scan so the filter still sees enough.
        assertPushedLimit("EQL eql_test \"process where true\"" + HEAD + " | WHERE pid == 100 | LIMIT 2", null);
    }

    public void testExplicitQueryTailBlocksPush() {
        // The EQL query carries its own | tail 3; an outer LIMIT must not be pushed on top of it (it would fold into
        // the tail and change which events come back).
        assertPushedLimit("EQL eql_test \"process where true | tail 3\"" + HEAD + " | LIMIT 2", null);
    }

    public void testExplicitQueryHeadBlocksPush() {
        assertPushedLimit("EQL eql_test \"process where true | head 3\"" + HEAD + " | LIMIT 2", null);
    }

    public void testLimitPushdownPreservesMetadataColumns() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        LogicalPlan optimized = optimizer().addIndex("eql_test", "mapping-eql_test.json")
            .coordinatorPlan("EQL eql_test \"process where true\" METADATA _id" + HEAD + " | LIMIT 5");
        List<EqlRelation> leaves = new ArrayList<>();
        optimized.forEachDown(EqlRelation.class, leaves::add);
        assertThat(leaves, hasSize(1));
        assertThat(leaves.get(0).pushedLimit(), equalTo(5));
        Attribute id = leaves.get(0).output().stream().filter(a -> a.name().equals("_id")).findFirst().orElseThrow();
        assertThat("_id must survive limit pushdown as a metadata column", id, instanceOf(MetadataAttribute.class));
    }

    public void testEvalAndWhereKeepWhatTheyRead() {
        String query = "EQL eql_test \"process where true\" | WHERE name == \"x\" | EVAL next = pid + 1 | KEEP next";
        assertThat(outputNames(relation(query)), containsInAnyOrder("name", "pid"));
    }

    public void testUnusedMetadataIsPruned() {
        String query = "EQL eql_test \"process where true\" METADATA _id, _source | KEEP _id, pid";
        assertThat(outputNames(relation(query)), containsInAnyOrder("pid", "_id"));
    }

    public void testUsedMetadataSourceIsKept() {
        String query = "EQL eql_test \"process where true\" METADATA _source | KEEP _source";
        Attribute source = relation(query).output().getFirst();
        assertThat(source.name(), equalTo("_source"));
        assertThat(source, instanceOf(MetadataAttribute.class));
    }

    public void testSequenceDropsUnusedSyntheticColumns() {
        String query = "EQL eql_test \"sequence [process where true] [network where true]\" | KEEP _sequence, pid";
        assertThat(outputNames(relation(query)), containsInAnyOrder("_sequence", "pid"));
    }

    public void testNothingUsedKeepsTheNoFieldsPlaceholder() {
        assertThat(relation("EQL eql_test \"process where true\" | STATS c = COUNT(*)").output(), equalTo(Analyzer.NO_FIELDS));
        assertThat(relation("EQL eql_test \"process where true\" | EVAL x = 1 | KEEP x").output(), equalTo(Analyzer.NO_FIELDS));
    }

    public void testInlineStatsKeepsWhatItsAggregateReads() {
        String query = "EQL eql_test \"process where true\" | INLINE STATS c = COUNT(*) BY name | KEEP c";
        assertThat(outputNames(relation(query)), contains("name"));
    }

    public void testEachForkBranchIsPrunedOnItsOwn() {
        List<EqlRelation> relations = relations("EQL eql_test \"process where true\" | FORK (KEEP pid) (STATS c = COUNT(*))");
        assertThat(relations, hasSize(2));
        assertThat(
            relations.stream().map(LogicalPlanOptimizerEqlTests::outputNames).toList(),
            containsInAnyOrder(List.of("pid"), List.of(Analyzer.NO_FIELDS.getFirst().name()))
        );
    }

    public void testMatchPushedIntoTheEqlBranchOfAUnionFails() {
        assertOptimizationFails(
            "FROM eql_test, (EQL eql_test \"process where true\") | WHERE MATCH(name, \"cmd\")",
            "[MATCH] function cannot be used after EQL eql_test \"process where true\""
        );
    }

    public void testScoreOfAMatchOnAnEqlColumnFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | EVAL s = SCORE(MATCH(name, \"cmd\"))",
            "[MATCH] function inside [SCORE] cannot be used after EQL when it targets an indexed field"
        );
    }

    public void testScoreOfAMatchOnARenamedEqlColumnFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | RENAME name AS n | EVAL s = SCORE(MATCH(n, \"cmd\"))",
            "[MATCH] function inside [SCORE] cannot be used after EQL when it targets an indexed field"
        );
    }

    public void testScoreOfAMatchOnACopiedEqlColumnFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | EVAL n = name | EVAL s = SCORE(MATCH(n, \"cmd\")) | KEEP s",
            "[MATCH] function inside [SCORE] cannot be used after EQL when it targets an indexed field"
        );
    }

    public void testScoreOfAQueryStringAfterEqlFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | EVAL s = SCORE(QSTR(\"name:cmd\"))",
            "[QSTR] function inside [SCORE] cannot be used after EQL"
        );
    }

    public void testScoreInAForkBranchAfterEqlFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | FORK (EVAL s = SCORE(MATCH(name, \"cmd\"))) (KEEP pid)",
            "[MATCH] function inside [SCORE] cannot be used after EQL when it targets an indexed field"
        );
    }

    public void testMatchOnARenamedEqlColumnFails() {
        assertOptimizationFails(
            "EQL eql_test \"process where true\" | RENAME name AS n | WHERE MATCH(n, \"cmd\")",
            "[MATCH] function cannot be used after EQL when it targets an indexed field"
        );
    }

    public void testScoreOfARuntimeSearchAfterEqlIsAllowed() {
        assertThat(
            runtimeSearches(
                "EQL eql_test \"process where true\" | EVAL n = TO_TEXT(name) | WHERE MATCH(n, \"cmd\") | EVAL s = SCORE(MATCH(n, \"cmd\"))"
            ),
            contains(true, true)
        );
    }

    public void testScoreOfACopiedEqlColumnWithoutAProjectionIsARuntimeSearch() {
        assertThat(
            runtimeSearches("EQL eql_test \"process where true\" | EVAL n = name | EVAL s = SCORE(MATCH(n, \"cmd\"))"),
            contains(true)
        );
    }

    public void testMatchOnTheOuterIndexBesideAnEqlInSubqueryIsAllowed() {
        assertThat(
            runtimeSearches("FROM eql_test | WHERE pid IN (EQL eql_test \"process where true\" | KEEP pid) AND MATCH(name, \"cmd\")"),
            contains(false)
        );
    }

    public void testScoreOnTheOuterIndexBesideAnEqlInSubqueryIsAllowed() {
        assertThat(
            runtimeSearches(
                "FROM eql_test | WHERE pid IN (EQL eql_test \"process where true\" | KEEP pid) | EVAL s = SCORE(MATCH(name, \"cmd\"))"
            ),
            contains(false)
        );
    }

    private static List<Boolean> runtimeSearches(String query) {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        LogicalPlan optimized = optimizer().addIndex("eql_test", "mapping-eql_test.json").coordinatorPlan(query);
        List<Boolean> runtime = new ArrayList<>();
        optimized.forEachExpressionDown(Match.class, match -> runtime.add(match.isRuntimeSearch()));
        return runtime;
    }

    private static void assertOptimizationFails(String query, String error) {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> optimizer().addIndex("eql_test", "mapping-eql_test.json").coordinatorPlan(query)
        );
        assertThat(e.getMessage(), containsString(error));
    }

    private static List<EqlRelation> relations(String query) {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        LogicalPlan optimized = optimizer().addIndex("eql_test", "mapping-eql_test.json").coordinatorPlan(query);
        List<EqlRelation> leaves = new ArrayList<>();
        optimized.forEachDown(EqlRelation.class, leaves::add);
        return leaves;
    }

    private static EqlRelation relation(String query) {
        List<EqlRelation> leaves = relations(query);
        assertThat(leaves, hasSize(1));
        return leaves.get(0);
    }

    private static List<String> outputNames(EqlRelation relation) {
        return relation.output().stream().map(Attribute::name).toList();
    }

    private static void assertPushedLimit(String query, Integer expected) {
        assertThat(relation(query).pushedLimit(), expected == null ? nullValue() : equalTo(expected));
    }
}
