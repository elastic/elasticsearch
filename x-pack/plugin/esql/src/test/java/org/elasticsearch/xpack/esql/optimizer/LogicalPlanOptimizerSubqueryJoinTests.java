/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Strings;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.xpack.core.enrich.EnrichPolicy.MATCH_TYPE;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Logical optimization verification tests for {@code JOIN} on a subquery. The plans of queries that optimize are captured in
 * {@link LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class LogicalPlanOptimizerSubqueryJoinTests extends AbstractLogicalPlanOptimizerTests {

    private static final String PAYLOAD_TYPE_ERROR =
        "LEFT OUTER JOIN cannot return column [m] of type [AGGREGATE_METRIC_DOUBLE]; remove it from the subquery with KEEP or DROP";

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

    public void testCoordinatorSubqueryJoinFilterMessage() {
        TransportVersion beforeDataNodeHashJoin = TransportVersionUtils.getPreviousVersion(HashJoin.ESQL_HASH_JOIN_ON_DATA_NODES);
        LogicalPlanOptimizer coordinatorJoinOptimizer = new LogicalPlanOptimizer(
            logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), beforeDataNodeHashJoin)
        );
        for (String joinType : List.of("LEFT OUTER JOIN", "INNER JOIN")) {
            LogicalPlan analyzed = analyzer().minimumTransportVersion(beforeDataNodeHashJoin)
                .addEmployees("test")
                .addLanguages()
                .query(Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s (FROM languages) ON language_code
                    | WHERE MATCH(first_name, "Anna") OR language_name == "French"
                    """, joinType));
            VerificationException e = expectThrows(
                VerificationException.class,
                containsString(
                    Strings.format(
                        "[MATCH] function cannot be used in a filter that stays after %s, it would search the index on the coordinator",
                        joinType
                    )
                ),
                () -> coordinatorJoinOptimizer.optimize(analyzed)
            );
            assertThat(e.getMessage(), not(containsString("LOOKUP JOIN _coordinator:")));
        }
    }

    public void testFullTextFunctionPushedIntoUnionAllBranch() {
        for (String query : List.of("""
            FROM
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code),
              (FROM languages)
            | WHERE MATCH(language_name, "French")
            """, """
            FROM
              (FROM languages),
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code)
            | WHERE MATCH(language_name, "French")
            """)) {
            LogicalPlan analyzed = analyzer().addEmployees("test").addLanguages().query(query);
            expectThrows(
                VerificationException.class,
                containsString(
                    "[MATCH] function cannot operate on [language_name], "
                        + "supplied by a JOIN on a subquery [LEFT OUTER JOIN (FROM languages) ON language_code]"
                ),
                () -> optimize(analyzed)
            );
        }
    }

    public void testQueryStringAfterUnionAllWithSubqueryJoin() {
        for (String joinType : List.of("LEFT OUTER JOIN", "INNER JOIN")) {
            for (String function : List.of("QSTR", "KQL")) {
                LogicalPlan analyzed = analyzer().addEmployees("test").addLanguages().query(Strings.format("""
                    FROM
                      (FROM test | EVAL language_code = languages | %s (FROM languages) ON language_code),
                      (FROM languages)
                    | WHERE %s("first_name: Georgi") OR language_name == "French"
                    """, joinType, function));
                expectThrows(
                    VerificationException.class,
                    containsString(Strings.format("[%s] function cannot be used after %s", function, joinType)),
                    () -> optimize(analyzed)
                );
            }
        }
    }

    public void testCoordinatorEnrichInSubqueryDoesNotAffectOuterFilter() {
        assumeTrue("requires data-node hash join", minimumVersion.supports(HashJoin.ESQL_HASH_JOIN_ON_DATA_NODES));
        LogicalPlan analyzed = analyzer().addEmployees("test")
            .addLanguages()
            .addEnrichPolicy(Enrich.Mode.COORDINATOR, MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .query("""
                FROM test
                | EVAL language_code = languages
                | LEFT OUTER JOIN (
                    FROM languages
                    | ENRICH _coordinator:languages ON language_code WITH l = language_name
                    | KEEP language_code, l
                  ) ON language_code
                | WHERE MATCH(first_name, "Anna") OR l == "French"
                """);
        optimize(analyzed);
    }

    public void testLimitAndStatsInSubqueryDoNotAffectOuterFilter() {
        assumeTrue("requires data-node hash join", minimumVersion.supports(HashJoin.ESQL_HASH_JOIN_ON_DATA_NODES));
        for (String subquery : List.of(
            "FROM languages | LIMIT 5",
            "FROM languages | SORT language_code | LIMIT 5",
            "FROM languages | STATS language_name = MAX(language_name) BY language_code"
        )) {
            LogicalPlan analyzed = analyzer().addEmployees("test").addLanguages().query(Strings.format("""
                FROM test
                | EVAL language_code = languages
                | LEFT OUTER JOIN (%s) ON language_code
                | WHERE MATCH(first_name, "Anna") OR language_name == "French"
                """, subquery));
            optimize(analyzed);
        }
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

    private LogicalPlan optimizedJoinPlan(String query) {
        return optimize(analyzer().addEmployees("test").addLanguages().query(query));
    }
}
