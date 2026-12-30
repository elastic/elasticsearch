/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SourceCommand;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalToIgnoringIds;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;

public class SubqueryJoinParserTests extends AbstractStatementParserTests {

    public void testLeftOuterJoinSubquery() {
        assumeDevVersion();
        List<Attribute> key = List.of(attribute("key"));
        assertQuery(
            "FROM left | LEFT OUTER JOIN (FROM right | KEEP key) ON key",
            new SubqueryJoin(
                EMPTY,
                relation("left"),
                new Keep(EMPTY, relation("right"), key),
                new JoinConfig(JoinTypes.LEFT, key, key, null)
            )
        );
    }

    public void testLeftOuterJoinSubqueryTargets() {
        assumeDevVersion();
        for (String target : List.of(
            "(ROW key = 1)",
            "(TS metrics | KEEP key)",
            "(FROM (FROM nested) | KEEP key)",
            "(FROM right /* nested comment */ | WHERE key > 1 | KEEP key)",
            "(FROM right | LOOKUP JOIN nested ON key)",
            "(FROM right | LEFT OUTER JOIN (FROM nested) ON key)"
        )) {
            var join = as(query("FROM left | LEFT OUTER JOIN " + target + " ON key"), SubqueryJoin.class);
            assertThat(target, join.config().type(), equalTo(JoinTypes.LEFT));
        }
    }

    public void testMultipleJoinFields() {
        assumeDevVersion();
        var join = as(query("FROM left | LEFT OUTER JOIN (FROM right) ON a, b"), SubqueryJoin.class);
        assertThat(join.config().leftFields().stream().map(Attribute::name).toList(), contains("a", "b"));
        assertThat(join.config().rightFields().stream().map(Attribute::name).toList(), contains("a", "b"));
        assertNull(join.config().joinOnConditions());
    }

    /**
     * {@code LEFT JOIN} is short for {@code LEFT OUTER JOIN}, and a bare {@code JOIN} for {@code INNER JOIN}.
     */
    public void testShortForms() {
        assumeDevVersion();
        assertSameJoin(
            "FROM left | LEFT JOIN (FROM right | KEEP key) ON key",
            "FROM left | LEFT OUTER JOIN (FROM right | KEEP key) ON key",
            JoinTypes.LEFT
        );
        assertSameJoin(
            "FROM left | JOIN (FROM right | KEEP key) ON key",
            "FROM left | INNER JOIN (FROM right | KEEP key) ON key",
            JoinTypes.INNER
        );
        assertSameJoin("FROM left | LEFT JOIN right ON key", "FROM left | LEFT OUTER JOIN right ON key", JoinTypes.LEFT);
        assertSameJoin("FROM left | JOIN right ON key", "FROM left | INNER JOIN right ON key", JoinTypes.INNER);
    }

    /**
     * A bare index pattern is short for a subquery that only reads it, whichever keywords introduce the join. The relation is the
     * one {@code FROM} parses to, so it later resolves the same way: to an index, alias, view, dataset or named subquery.
     */
    public void testIndexPatternTarget() {
        assumeDevVersion();
        for (String join : List.of("LEFT OUTER JOIN", "LEFT JOIN", "INNER JOIN", "JOIN")) {
            for (String target : List.of(
                "right",
                "right*",
                "\"right\"",
                "remote:right",
                "*:right",
                "\"right::failures\"",
                "<right-{now/d}>"
            )) {
                assertSameJoin(
                    "FROM left | " + join + " " + target + " ON key",
                    "FROM left | " + join + " (FROM " + target + ") ON key",
                    null
                );
            }
        }
    }

    public void testIndexPatternTargetSource() {
        assumeDevVersion();
        var join = as(query("FROM left | LEFT JOIN right ON key"), SubqueryJoin.class);
        var right = as(join.right(), UnresolvedRelation.class);
        assertThat(right.source().text(), equalTo("right"));
        assertThat(right.sourceCommand(), equalTo(SourceCommand.FROM));
    }

    /**
     * A bare index pattern is rejected where {@code FROM} would reject it, with the same error.
     */
    public void testIndexPatternTargetIsValidatedLikeFrom() {
        assumeDevVersion();
        expectError("FROM \"right,\"", "Blank index specified in index pattern");
        expectError("FROM left | LEFT JOIN \"right,\" ON key", "Blank index specified in index pattern");

        expectError("FROM \"right::fail\"", "invalid usage of :: separator, [fail] is not a recognized selector");
        expectError("FROM left | JOIN \"right::fail\" ON key", "invalid usage of :: separator, [fail] is not a recognized selector");

        expectError("FROM \"<right-{now/x}>\"", "unit [x] not supported for date math [/x]");
        expectError("FROM left | JOIN \"<right-{now/x}>\" ON key", "unit [x] not supported for date math [/x]");
    }

    /**
     * An unquoted {@code ::} selector isn't a bare target: the join lexer mode has no token for it, so it needs quotes, as in
     * {@code JOIN "logs::failures"}.
     */
    public void testUnquotedSelectorTarget() {
        assumeDevVersion();
        expectError("FROM left | JOIN logs::failures ON key", "line 1:23: extraneous input ':' expecting UNQUOTED_SOURCE");
    }

    public void testExpressionJoinConditions() {
        assumeDevVersion();
        for (String condition : List.of("a1 == a2", "a1 == a2 AND b1 == b2 AND c1 > c2", "a1 == a2 OR b1 == b2", "key, a1 == a2")) {
            expectError(
                "FROM left | LEFT OUTER JOIN (FROM right) ON " + condition,
                "JOIN on a subquery only supports a comma separated list of fields in ON"
            );
        }
    }

    public void testInvalidJoinFields() {
        assumeDevVersion();
        expectError("FROM left | LEFT OUTER JOIN (FROM right) ON key, key", "found multiple instances of [key]");
        expectError("FROM left | LEFT OUTER JOIN (FROM right) ON 1", "JOIN on a subquery only supports a comma separated list of fields");
    }

    public void testInnerJoinSubquery() {
        assumeDevVersion();
        List<Attribute> key = List.of(attribute("key"));
        assertQuery(
            "FROM left | INNER JOIN (FROM right | KEEP key) ON key",
            new SubqueryJoin(
                EMPTY,
                relation("left"),
                new Keep(EMPTY, relation("right"), key),
                new JoinConfig(JoinTypes.INNER, key, key, null)
            )
        );
    }

    public void testInnerJoinExpressionJoinCondition() {
        assumeDevVersion();
        expectError(
            "FROM left | INNER JOIN (FROM right) ON a1 == a2",
            "JOIN on a subquery only supports a comma separated list of fields in ON"
        );
    }

    public void testOuterKeyword() {
        assumeDevVersion();
        expectError("FROM left | LEFT fake JOIN (FROM right) ON key", "extraneous input 'fake' expecting {'join', 'outer'}");
        expectError("FROM left | INNER OUTER JOIN (FROM right) ON key", "extraneous input 'OUTER' expecting 'join'");
        expectError("FROM left | OUTER JOIN (FROM right) ON key", "mismatched input 'OUTER'");
        expectError("FROM left | JOIN JOIN (FROM right) ON key", "extraneous input 'JOIN'");
        expectError("FROM left | LEFT OUTER OUTER JOIN (FROM right) ON key", "extraneous input 'OUTER' expecting 'join'");
    }

    /**
     * {@code LEFT JOIN} is a join on a subquery, not a {@code LOOKUP JOIN}, so a {@code LOOKUP JOIN} qualifier doesn't parse.
     */
    public void testLeftJoinIsNotLookupJoin() {
        assumeDevVersion();
        expectError("FROM left | LEFT JOIN right AS r ON key", "mismatched input 'AS'");
    }

    /** All RIGHT JOIN forms should point to the unsupported command, regardless of the target. */
    public void testRightJoinIsUnsupported() {
        assumeDevVersion();
        String error = "line 1:13: RIGHT JOIN unsupported at the moment";
        expectError("FROM left | RIGHT JOIN right ON key", error);
        expectError("FROM left | RIGHT JOIN (FROM right) ON key", error);
        expectError("FROM left | RIGHT OUTER JOIN right ON key", error);
        expectError("FROM left | RIGHT OUTER JOIN (FROM right) ON key", error);
    }

    /**
     * A bare {@code JOIN} starts a command only where a command starts, so {@code FROM join} still reads an index. After a join
     * keyword, {@code join} is the keyword, as {@code outer} is, so an index of that name has to be quoted there.
     */
    public void testJoinAsIndexName() {
        assumeDevVersion();
        assertQuery("FROM join", relation("join"));
        var join = as(query("FROM left | JOIN \"join\" ON key"), SubqueryJoin.class);
        assertThat(as(join.right(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("join"));
        expectError("FROM left | JOIN join ON key", "mismatched input 'join' expecting {QUOTED_STRING, '(', UNQUOTED_SOURCE}");
    }

    /**
     * The bare target names one index pattern, view, dataset or named subquery. Unlike {@code FROM}, it takes no list, quoted or not:
     * joining more than one takes a subquery.
     */
    public void testIndexPatternListTarget() {
        assumeDevVersion();
        expectError("FROM left | JOIN a, b ON key", "token recognition error at: ','");
        expectError("FROM left | LEFT JOIN a, b ON key", "token recognition error at: ','");
        expectError(
            "FROM left | JOIN \"a,b\" ON key",
            "JOIN target must be one index pattern, view, dataset or named subquery, found [\"a,b\"]; use [(FROM \"a,b\")] for a list"
        );
        expectError(
            "FROM left | LEFT OUTER JOIN \"a, b\" ON key",
            "JOIN target must be one index pattern, view, dataset or named subquery, found [\"a, b\"]; use [(FROM \"a, b\")] for a list"
        );
        expectError(
            "FROM left | INNER JOIN \"right-*,-right-old\" ON key",
            "JOIN target must be one index pattern, view, dataset or named subquery, found [\"right-*,-right-old\"]; "
                + "use [(FROM \"right-*,-right-old\")] for a list"
        );

        var subqueryJoin = as(query("FROM left | JOIN (FROM \"a,b\") ON key"), SubqueryJoin.class);
        assertThat(as(subqueryJoin.right(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("a,b"));
    }

    public void testLookupJoinRejectsSubqueryTarget() {
        expectError("FROM main | LOOKUP JOIN (FROM sub) ON key", "mismatched input '('");
    }

    public void testTimeSeriesSubqueryDoesNotMakeStatsTimeSeries() {
        assumeDevVersion();
        LogicalPlan plan = query("FROM left | LEFT OUTER JOIN (TS metrics | KEEP key) ON key | STATS c = COUNT(*)");
        assertThat(plan.getClass(), equalTo(Aggregate.class));
    }

    public void testSubqueryStatsDoesNotHideTimeSeriesStats() {
        assumeDevVersion();
        LogicalPlan plan = query("TS metrics | LEFT OUTER JOIN (FROM right | STATS c = COUNT(*) BY key) ON key | STATS m = MAX(c)");
        as(plan, TimeSeriesAggregate.class);
    }

    public void testSubqueryInfoCommandDoesNotHideTimeSeriesStats() {
        assumeDevVersion();
        LogicalPlan plan = query("TS metrics | LEFT OUTER JOIN (TS metrics | TS_INFO | KEEP key) ON key | STATS c = COUNT(*)");
        as(plan, TimeSeriesAggregate.class);
    }

    public void testRemoteEnrichDoesNotChangeSubqueryLookupJoin() {
        assumeDevVersion();
        LogicalPlan plan = query("""
            FROM left
            | LOOKUP JOIN outer_lookup ON key
            | LEFT OUTER JOIN (FROM right | LOOKUP JOIN inner_lookup ON key) ON key
            | ENRICH _remote:policy ON key""");
        var enrich = as(plan, Enrich.class);
        var join = as(enrich.child(), SubqueryJoin.class);
        assertThat(as(join.left(), LookupJoin.class).executesOn(), equalTo(ExecuteLocation.REMOTE));
        assertThat(as(join.right(), LookupJoin.class).executesOn(), equalTo(ExecuteLocation.ANY));
    }

    /**
     * Asserts that {@code query} and {@code expected} parse to the same plan, a join of the given type unless it is {@code null}.
     */
    private void assertSameJoin(String query, String expected, JoinType type) {
        LogicalPlan actual = query(query);
        assertThat(query, actual, equalToIgnoringIds(query(expected)));
        if (type != null) {
            assertThat(query, as(actual, SubqueryJoin.class).config().type(), equalTo(type));
        }
    }

    private static void assumeDevVersion() {
        assumeTrue("requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());
    }
}
