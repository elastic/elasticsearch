/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Logical optimization of {@code LEFT OUTER JOIN} on a subquery that is rejected. The plans of queries that optimize are captured in
 * {@link LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class LogicalPlanOptimizerSubqueryJoinTests extends AbstractLogicalPlanOptimizerTests {

    private static final String PAYLOAD_TYPE_ERROR =
        "cannot return column [m] of type [AGGREGATE_METRIC_DOUBLE]; remove it from the subquery with KEEP or DROP";

    public LogicalPlanOptimizerSubqueryJoinTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void checkGrammar() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());
    }

    /**
     * The join copies the subquery's columns with {@code Block#lookup}, which some block types do not implement. The check runs after
     * optimization, so a column that nothing reads after the join is pruned instead of rejected (see
     * {@link LogicalPlanOptimizerSubqueryJoinGoldenTests#testPayloadTypeWithoutLookupIsPruned}).
     */
    public void testPayloadTypesWithoutLookup() {
        String query = """
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1)) ON language_code
            """;
        VerificationException e = expectThrows(VerificationException.class, () -> optimizedJoinPlan(query));
        assertThat(
            e.getMessage(),
            containsString("[LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1)) ON language_code]")
        );
        assertThat(e.getMessage(), containsString(PAYLOAD_TYPE_ERROR));
    }

    /**
     * The filter turns the join into an inner join, which the error must not name, since the query wrote {@code LEFT OUTER JOIN}.
     */
    public void testPayloadTypesWithoutLookupAfterFilterTurnsJoinIntoInnerJoin() {
        String query = """
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1), n = "x") ON language_code
            | WHERE n == "x"
            """;
        VerificationException e = expectThrows(VerificationException.class, () -> optimizedJoinPlan(query));
        assertThat(
            e.getMessage(),
            containsString("[LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1), n = \"x\") ON language_code]")
        );
        assertThat(e.getMessage(), containsString(PAYLOAD_TYPE_ERROR));
    }

    /**
     * A branch of a {@code UNION ALL} keeps its columns, since branches line up by position, so dropping the column after the union
     * doesn't reach the join. The error points at the subquery, where dropping it always works.
     */
    public void testPayloadTypeWithoutLookupInUnionBranch() {
        VerificationException e = expectThrows(VerificationException.class, () -> optimizedJoinPlan("""
            FROM (
                FROM test
                | EVAL language_code = languages
                | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1)) ON language_code
              ), (FROM test | EVAL language_code = languages)
            | DROP m
            """));
        assertThat(e.getMessage(), containsString(PAYLOAD_TYPE_ERROR));

        optimizedJoinPlan("""
            FROM (
                FROM test
                | EVAL language_code = languages
                | LEFT OUTER JOIN (ROW language_code = 1, m = TO_AGGREGATE_METRIC_DOUBLE(1) | DROP m) ON language_code
              ), (FROM test | EVAL language_code = languages)
            """);
    }

    /**
     * Analysis doesn't follow an {@code EVAL} copy, as it doesn't for a field of a {@code LOOKUP JOIN}. The optimizer replaces the
     * copy with the column it copies, so the search is rejected then, and the error names that column.
     */
    public void testFullTextFunctionOnEvalCopyOfSubqueryColumn() {
        VerificationException e = expectThrows(VerificationException.class, () -> optimizedJoinPlan("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | EVAL l = language_name
            | WHERE MATCH(l, "French")
            """));
        assertThat(
            e.getMessage(),
            containsString(
                "line 4:12: [MATCH] function cannot operate on [language_name], "
                    + "supplied by a JOIN on a subquery [LEFT OUTER JOIN (FROM languages) ON language_code]"
            )
        );
    }

    public void testFullTextFunctionPushedIntoUnionAllBranch() {
        LogicalPlan analyzed = analyzer().addEmployees("test").addLanguages().query("""
            FROM
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code),
              (FROM languages)
            | WHERE MATCH(language_name, "French")
            """);
        expectThrows(
            VerificationException.class,
            containsString(
                "[MATCH] function cannot operate on [FROM languages], "
                    + "supplied by a JOIN on a subquery [LEFT OUTER JOIN (FROM languages) ON language_code]"
            ),
            () -> optimize(analyzed)
        );
    }

    /**
     * The optimizer replaces the join with a hash join, which is the only join on a subquery the mapper can plan.
     */
    public void testMapperRejectsJoinThatWasNotReplaced() {
        LogicalPlan plan = analyzer().addEmployees("test").addLanguages().query("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> new Mapper().map(new Versioned<>(plan, minimumVersion)));
        assertThat(e.getMessage(), containsString("JOIN on a subquery must be replaced with a hash join before mapping"));
    }

    /**
     * A join whose left side reads a remote cluster runs on the coordinator, so the subquery's result stays on the coordinating
     * cluster. A remote {@code LOOKUP JOIN} or {@code ENRICH} can't follow it, as after {@code LOOKUP JOIN _coordinator:}.
     */
    public void testRemoteCommandsAfterJoinWithRemoteLeftSide() {
        TestAnalyzer analyzer = analyzer().addIndex("test,remote:test", "mapping-default.json")
            .addLanguages()
            .addLanguagesLookup()
            .addAnalysisTestsEnrichResolution();
        for (String joinType : List.of("LEFT OUTER", "INNER")) {
            String join = joinType + " JOIN (FROM languages) ON language_code";
            for (var commandAndError : Map.of(
                "LOOKUP JOIN languages_lookup ON language_code",
                "LOOKUP JOIN with remote indices can't be executed after ["
                    + join
                    + "]@3:3; this JOIN on a subquery runs on the coordinating cluster; "
                    + "move LOOKUP JOIN before the join or use [_coordinator:]",
                "ENRICH _remote:languages_remote ON language_code",
                "ENRICH with remote policy can't be executed after ["
                    + join
                    + "]@3:3; this JOIN on a subquery runs on the coordinating cluster; "
                    + "move ENRICH before the join or use [_coordinator:]"
            ).entrySet()) {
                VerificationException e = expectThrows(VerificationException.class, () -> optimize(analyzer.query(Strings.format("""
                    FROM test,remote:test
                    | EVAL language_code = languages
                    | %s
                    | %s
                    """, join, commandAndError.getKey()))));
                assertThat(e.getMessage(), containsString("line 4:3: " + commandAndError.getValue()));
            }
        }
    }

    public void testRightKeyConstantFoldsToNullWithoutLeakingIntoHashJoinOutput() {
        assertHashJoinDoesNotLeakRightKey(optimizedJoinPlan("""
            ROW lv = 10, k = 1
            | LEFT OUTER JOIN (
                FROM test
                | EVAL k = MV_MEDIAN(MV_DIFFERENCE(1, 1)), rv = "W"
                | KEEP k, rv
                | LIMIT 10
              ) ON k
            | KEEP lv, k, rv
            """));

        assertHashJoinDoesNotLeakRightKey(optimizedJoinPlan("""
            ROW lv = 10, k = TO_LONG(1)
            | LEFT OUTER JOIN (
                FROM test
                | EVAL k = MV_MEDIAN(MV_DIFFERENCE(1, 1)), rv = "W"
                | KEEP k, rv
                | LIMIT 10
              ) ON k
            | KEEP lv, k, rv
            """));
    }

    private static void assertHashJoinDoesNotLeakRightKey(LogicalPlan plan) {
        List<HashJoin> joins = plan.collect(HashJoin.class);
        assertThat(joins.size(), equalTo(1));
        HashJoin join = joins.getFirst();
        AttributeSet outputIds = join.outputSet();
        for (var rightKey : join.rightFields()) {
            assertFalse("right join key leaked into HashJoin output: " + join.output(), outputIds.contains(rightKey));
        }
        assertEquals(join.left().outputSet().combine(AttributeSet.of(join.addedFields())), outputIds);
        assertEquals(outputIds.size(), join.output().size());
    }

    private LogicalPlan optimizedJoinPlan(String query) {
        return optimize(analyzer().addEmployees("test").addLanguages().query(query));
    }
}
