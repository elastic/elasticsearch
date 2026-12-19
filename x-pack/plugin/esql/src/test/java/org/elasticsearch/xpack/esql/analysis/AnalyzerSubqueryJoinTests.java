/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.junit.Before;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.core.enrich.EnrichPolicy.MATCH_TYPE;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Analysis and verification of {@code LEFT OUTER JOIN} on a subquery. The plans of queries that analyze are captured in
 * {@code LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class AnalyzerSubqueryJoinTests extends AnalyzerTestCase {

    private static final String LEFT_JOIN_LANGUAGES = "LEFT OUTER JOIN (FROM languages) ON language_code";
    private static final List<String> JOIN_TYPES = List.of("LEFT OUTER", "INNER");

    private static final String JOIN_LANGUAGES = """
        FROM test
        | EVAL language_code = languages
        | LEFT OUTER JOIN (FROM languages) ON language_code
        """;

    public AnalyzerSubqueryJoinTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void checkGrammar() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());
    }

    @Override
    protected TestAnalyzer analyzer() {
        return super.analyzer().addEmployees("test").addLanguages();
    }

    public void testUnknownKeys() {
        analyzer().error("""
            FROM test
            | LEFT OUTER JOIN (FROM languages) ON language_code
            """, containsString("Unknown column [language_code] in left side of join"));
        analyzer().error("""
            FROM test
            | LEFT OUTER JOIN (FROM languages) ON emp_no
            """, containsString("Unknown column [emp_no] in right side of join"));
    }

    /**
     * The golden plans don't print data types, so the resolved key types are checked here. ES|QL reads the byte field
     * {@code languages} as an integer.
     */
    public void testKeyTypes() {
        SubqueryJoin join = findJoin(analyzer().query("""
            FROM test
            | EVAL language_code = languages, language_name = first_name
            | LEFT OUTER JOIN (FROM languages) ON language_code, language_name
            """));
        assertThat(join.config().leftFields().stream().map(Attribute::dataType).toList(), contains(DataType.INTEGER, DataType.KEYWORD));
        assertThat(join.config().rightFields().stream().map(Attribute::dataType).toList(), contains(DataType.INTEGER, DataType.KEYWORD));
    }

    public void testNumericKeysOfDifferentTypes() {
        for (String types : List.of("1, 1.0", "1, 1::long", "1::long, 1.5", "1.5, 1", "1::long, 1::long")) {
            String[] values = types.split(", ");
            SubqueryJoin join = findJoin(
                analyzer().query("ROW k = " + values[0] + " | LEFT OUTER JOIN (ROW k = " + values[1] + ", v = 2) ON k")
            );
            assertTrue(types, join.config().leftFields().getFirst().resolved());
        }
    }

    public void testKeywordAndTextKeys() {
        SubqueryJoin join = findJoin(analyzer().query("""
            FROM test
            | KEEP emp_no, gender
            | LEFT OUTER JOIN (ROW gender = "F", g = 1) ON gender
            """));
        assertThat(join.config().leftFields().getFirst().dataType(), equalTo(DataType.TEXT));
        assertThat(join.config().rightFields().getFirst().dataType(), equalTo(DataType.KEYWORD));
    }

    public void testIncompatibleKeyTypes() {
        for (String types : List.of(
            "\"a\", 1, KEYWORD, INTEGER",
            "true, 1, BOOLEAN, INTEGER",
            "1::unsigned_long, 1.0, UNSIGNED_LONG, DOUBLE",
            "1, 1::unsigned_long, INTEGER, UNSIGNED_LONG",
            "TO_DATETIME(\"2023-01-01T00:00:00Z\"), TO_DATE_NANOS(\"2023-01-01T00:00:00Z\"), DATETIME, DATE_NANOS"
        )) {
            String[] parts = types.split(", ");
            analyzer().error(
                "ROW k = " + parts[0] + " | LEFT OUTER JOIN (ROW k = " + parts[1] + ", v = 2) ON k",
                containsString(
                    "JOIN subquery left field [k] of type ["
                        + parts[2]
                        + "] is incompatible with right field [k] of type ["
                        + parts[3]
                        + "]"
                )
            );
        }
    }

    /**
     * As in LOOKUP JOIN, only the left key may be {@code null} typed.
     */
    public void testNullTypedSubqueryKeyIsRejected() {
        for (String join : List.of("LEFT OUTER", "INNER")) {
            analyzer().error(
                "ROW k = 1 | " + join + " JOIN (ROW k = null, v = 2) ON k",
                containsString("JOIN subquery left field [k] of type [INTEGER] is incompatible with right field [k] of type [NULL]")
            );
        }
    }

    /**
     * The second key is checked as well as the first.
     */
    public void testIncompatibleSecondKey() {
        analyzer().error(
            "ROW a = 1, b = \"x\" | LEFT OUTER JOIN (ROW a = 1, b = 2) ON a, b",
            allOf(
                containsString("Found 1 problem"),
                containsString("JOIN subquery left field [b] of type [KEYWORD] is incompatible with right field [b] of type [INTEGER]")
            )
        );
    }

    public void testUnsupportedKeyTypes() {
        for (String value : List.of("1::unsigned_long", "TO_GEOPOINT(\"POINT(1 2)\")")) {
            analyzer().error(
                "ROW k = " + value + " | LEFT OUTER JOIN (ROW k = " + value + ", v = 2) ON k",
                containsString("JOIN subquery with right field [k] of type [")
            );
        }
    }

    /**
     * A name after the join that neither side outputs is nullified or loaded on the left side only, and nowhere in the subquery: a
     * subquery column of that name would replace the left side's. A {@code DROP} passes on whatever its input gains, so a field
     * added to the subquery's index would reach the join.
     */
    public void testNameAfterJoinStaysOutOfSubquery() {
        for (String joinType : JOIN_TYPES) {
            for (UnmappedResolution resolution : List.of(
                UnmappedResolution.NULLIFY,
                UnmappedResolution.LOAD,
                UnmappedResolution.LOAD_ALL
            )) {
                for (String subquery : List.of("FROM languages", "FROM languages | DROP language_name", "ROW language_code = 1, v = 2")) {
                    SubqueryJoin join = findJoin(analyzer().unmappedResolution(resolution).query(Strings.format("""
                        FROM test
                        | EVAL language_code = languages
                        | %s JOIN (%s) ON language_code
                        | KEEP emp_no, foo
                        """, joinType, subquery)));
                    String description = joinType + ", " + resolution.settingValue() + ": " + subquery;
                    assertTrue(description, join.left().anyMatch(p -> p instanceof EsRelation && hasColumn(p, "foo")));
                    assertFalse(description, join.right().anyMatch(p -> hasColumn(p, "foo")));
                }
            }
        }
    }

    /**
     * The subquery is a scope of its own, but under the setting of the query around it, unlike a view.
     */
    public void testNameInSubqueryFollowsTheMode() {
        for (String joinType : JOIN_TYPES) {
            for (var expected : Map.of(
                UnmappedResolution.NULLIFY,
                DataType.NULL,
                UnmappedResolution.LOAD,
                DataType.KEYWORD,
                UnmappedResolution.LOAD_ALL,
                DataType.KEYWORD
            ).entrySet()) {
                LogicalPlan plan = analyzer().unmappedResolution(expected.getKey()).query(Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s JOIN (FROM languages | KEEP language_code, foo) ON language_code
                    | KEEP emp_no, foo
                    """, joinType));
                SubqueryJoin join = findJoin(plan);
                String description = joinType + ", " + expected.getKey().settingValue();
                assertTrue(description, join.right().anyMatch(p -> p instanceof EsRelation && hasColumn(p, "foo")));
                assertFalse(description, join.left().anyMatch(p -> hasColumn(p, "foo")));
                assertThat(description, plan.output().get(1).dataType(), equalTo(expected.getValue()));
            }
        }
    }

    /**
     * A {@code FORK} after the join aligns the unmapped fields of its branches, which an unmapped field that the subquery drops is not
     * one of: it is neither a column of the {@code FORK} nor loaded on the left side.
     */
    public void testUnmappedFieldDroppedInSubqueryBeforeFork() {
        for (String joinType : JOIN_TYPES) {
            for (UnmappedResolution resolution : List.of(
                UnmappedResolution.NULLIFY,
                UnmappedResolution.LOAD,
                UnmappedResolution.LOAD_ALL
            )) {
                LogicalPlan plan = analyzer().unmappedResolution(resolution).query(Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s JOIN (FROM languages | EVAL right_foo = foo | DROP foo) ON language_code
                    | FORK (WHERE true) (WHERE true)
                    """, joinType));
                String description = joinType + ", " + resolution.settingValue();
                assertTrue(description, hasColumn(plan, "right_foo"));
                assertFalse(description, hasColumn(plan, "foo"));
                assertFalse(
                    description,
                    plan.anyMatch(p -> p instanceof SubqueryJoin join && join.left().anyMatch(left -> hasColumn(left, "foo")))
                );
            }
        }
    }

    /**
     * A field that one {@code FORK} branch loads after the join is loaded on the left side of a sibling branch that returns it too,
     * rather than null-filled there: the left side's columns pass through an INNER join as through a LEFT OUTER one.
     */
    public void testUnmappedFieldLoadedInOneForkBranch() {
        for (String joinType : JOIN_TYPES) {
            for (UnmappedResolution resolution : List.of(UnmappedResolution.LOAD, UnmappedResolution.LOAD_ALL)) {
                LogicalPlan plan = analyzer().unmappedResolution(resolution).query(Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s JOIN (FROM languages) ON language_code
                    | FORK (KEEP emp_no, foo) (WHERE true)
                    """, joinType));
                String description = joinType + ", " + resolution.settingValue();
                List<LogicalPlan> joins = plan.collect(SubqueryJoin.class::isInstance);
                assertThat(description, joins, hasSize(2));
                for (LogicalPlan join : joins) {
                    assertTrue(description, ((SubqueryJoin) join).left().anyMatch(p -> p instanceof EsRelation && hasColumn(p, "foo")));
                }
            }
        }
    }

    /**
     * A left key missing from the left side is nullified or loaded there, as in {@code LOOKUP JOIN}. A loaded key is a keyword,
     * which the integer key of the subquery doesn't match.
     */
    public void testLeftKeyMissingFromLeftSide() {
        for (String join : JOIN_TYPES) {
            String query = "FROM test | " + join + " JOIN (FROM languages) ON language_code";
            SubqueryJoin subqueryJoin = findJoin(analyzer().unmappedResolution(UnmappedResolution.NULLIFY).query(query));
            assertThat(join, subqueryJoin.config().leftFields().getFirst().dataType(), equalTo(DataType.NULL));
            for (UnmappedResolution resolution : List.of(UnmappedResolution.LOAD, UnmappedResolution.LOAD_ALL)) {
                analyzer().unmappedResolution(resolution)
                    .error(
                        query,
                        containsString(
                            "JOIN subquery left field [language_code] of type [KEYWORD] is incompatible with right field [language_code]"
                                + " of type [INTEGER]"
                        )
                    );
            }
        }
    }

    /**
     * As in {@code LOOKUP JOIN}, a right key must be a column of the subquery's result in every mode: a key name of the join is a
     * name of the query around the subquery, so it is not nullified or loaded in it.
     */
    public void testRightKeyMissingFromSubquery() {
        for (String joinType : JOIN_TYPES) {
            for (UnmappedResolution resolution : UnmappedResolution.values()) {
                analyzer().unmappedResolution(resolution)
                    .error(
                        "FROM test | " + joinType + " JOIN (FROM languages) ON emp_no",
                        containsString("Unknown column [emp_no] in right side of join")
                    );
            }
        }
    }

    /**
     * A left key missing from the left side too is not nullified or loaded there while the join fails on the right key anyway, so
     * its error still names the side it is missing from.
     */
    public void testKeyMissingFromBothSides() {
        for (String joinType : JOIN_TYPES) {
            for (UnmappedResolution resolution : UnmappedResolution.values()) {
                analyzer().unmappedResolution(resolution)
                    .error(
                        "FROM test | " + joinType + " JOIN (FROM languages) ON does_not_exist",
                        allOf(
                            containsString("Unknown column [does_not_exist] in left side of join"),
                            containsString("Unknown column [does_not_exist] in right side of join")
                        )
                    );
            }
        }
    }

    /**
     * A right key that the subquery nullifies is {@code null} typed, so the join could never match a row.
     */
    public void testNullifiedRightKeyIsRejected() {
        analyzer().unmappedResolution(UnmappedResolution.NULLIFY)
            .error(
                "FROM test | LEFT OUTER JOIN (FROM languages | KEEP language_name, emp_no) ON emp_no",
                containsString(
                    "JOIN subquery left field [emp_no] of type [INTEGER] is incompatible with right field [emp_no] of type [NULL]"
                )
            );
    }

    /**
     * Under {@code LOAD_ALL} the {@code _unmapped_fields} column comes from the left side only: the subquery's would replace it.
     */
    public void testUnmappedFieldsColumnFromLeftSideOnly() {
        for (String joinType : JOIN_TYPES) {
            LogicalPlan plan = analyzer().unmappedResolution(UnmappedResolution.LOAD_ALL)
                .query(JOIN_LANGUAGES.replace("LEFT OUTER", joinType));
            SubqueryJoin join = findJoin(plan);
            assertTrue(
                joinType,
                join.left()
                    .anyMatch(p -> p instanceof EsRelation && p.output().stream().anyMatch(UnmappedFieldsAttribute.class::isInstance))
            );
            assertFalse(joinType, join.right().anyMatch(p -> p.output().stream().anyMatch(UnmappedFieldsAttribute.class::isInstance)));
            assertThat(joinType, plan.output().getLast(), instanceOf(UnmappedFieldsAttribute.class));
        }
    }

    /**
     * A view decides the {@code unmapped_fields} mode of its own body, a join on a subquery included, whatever mode the query reading
     * the view sets.
     */
    public void testUnmappedFieldsModeOfView() {
        String body = JOIN_LANGUAGES + "| KEEP emp_no, foo";
        LogicalPlan plan = analyzer().addView("v", "SET unmapped_fields=\"nullify\";\n" + body).statement("FROM v");
        assertThat(plan.output().get(1).dataType(), equalTo(DataType.NULL));
        analyzer().addView("v", body).statementError("SET unmapped_fields=\"nullify\"; FROM v", containsString("Unknown column [foo]"));
    }

    /**
     * The mode of the query reaches into the subquery, but not into a view the subquery reads, so a view gives the right side a mode
     * of its own.
     */
    public void testUnmappedFieldsModeOfViewInSubquery() {
        String viewBody = "FROM languages | KEEP language_code, foo";
        for (String joinType : JOIN_TYPES) {
            String query = "FROM test | EVAL language_code = languages | "
                + joinType
                + " JOIN (FROM v) ON language_code | KEEP emp_no, foo";
            for (UnmappedResolution outer : List.of(UnmappedResolution.NULLIFY, UnmappedResolution.LOAD, UnmappedResolution.LOAD_ALL)) {
                analyzer().addView("v", viewBody).statementError(set(outer) + query, containsString("Unknown column [foo]"));
            }
            for (var view : Map.of(UnmappedResolution.NULLIFY, DataType.NULL, UnmappedResolution.LOAD, DataType.KEYWORD).entrySet()) {
                for (UnmappedResolution outer : UnmappedResolution.values()) {
                    LogicalPlan plan = analyzer().addView("v", set(view.getKey()) + viewBody).statement(set(outer) + query);
                    String description = joinType + ", view " + view.getKey().settingValue() + ", query " + outer.settingValue();
                    assertThat(description, plan.output().get(1).dataType(), equalTo(view.getValue()));
                }
            }
        }
    }

    /**
     * A view on the left side keeps its own mode too. A name after the join that the view doesn't output is null, and it is not
     * loaded in the subquery either, while a view that loads the field returns it whatever the mode of the query.
     */
    public void testUnmappedFieldsModeOfViewOnLeftSide() {
        String query = "FROM v | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code | KEEP emp_no, foo";
        for (var outer : Map.of(UnmappedResolution.NULLIFY, DataType.NULL, UnmappedResolution.LOAD, DataType.KEYWORD).entrySet()) {
            LogicalPlan plan = analyzer().addView("v", "FROM test").statement(set(outer.getKey()) + query);
            String description = outer.getKey().settingValue();
            assertThat(description, plan.output().get(1).dataType(), equalTo(outer.getValue()));
            assertFalse(description, findJoin(plan).right().anyMatch(p -> hasColumn(p, "foo")));
        }
        assertWarnings(
            "SET unmapped_fields does not affect the contents of a view, so this field is null in its rows; to load it, "
                + "the view definition must reference it under SET unmapped_fields=\"load\": [foo] in view [v]"
        );
        for (UnmappedResolution outer : UnmappedResolution.values()) {
            LogicalPlan plan = analyzer().addView("v", "SET unmapped_fields=\"load\";\nFROM test | KEEP emp_no, languages, foo")
                .statement(set(outer) + query);
            assertThat(outer.settingValue(), plan.output().get(1).dataType(), equalTo(DataType.KEYWORD));
        }
    }

    /**
     * A {@code LIMIT} in the subquery limits only the subquery, so a full-text function may follow the join. A {@code LIMIT} on the
     * left side still counts.
     */
    public void testFullTextFunctionAfterLimitInSubquery() {
        findJoin(analyzer().query("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | LIMIT 5) ON language_code
            | WHERE MATCH(first_name, "x")
            """));
        analyzer().error("""
            FROM test
            | LIMIT 5
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages) ON language_code
            | WHERE MATCH(first_name, "x")
            """, containsString("[MATCH] function cannot be used after LIMIT"));
    }

    /**
     * A subquery column holds the subquery's result, not a field of the indices the main query reads, so it can't be searched, as a
     * field of a {@code LOOKUP JOIN} can't.
     */
    public void testFullTextFunctionOnSubqueryColumn() {
        assertSearchOnSubqueryColumnRejected("MATCH(language_name, \"French\")", "[MATCH] function");
        assertSearchOnSubqueryColumnRejected("MATCH_PHRASE(language_name, \"French\")", "[MATCH_PHRASE] function");
        assertSearchOnSubqueryColumnRejected("language_name : \"French\"", "[:] operator");
    }

    private void assertSearchOnSubqueryColumnRejected(String searchPredicate, String expectedOperatorLabel) {
        for (String joinType : List.of("LEFT OUTER JOIN", "INNER JOIN")) {
            analyzer().error(
                Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s (FROM languages) ON language_code
                    | WHERE %s
                    """, joinType, searchPredicate),
                containsString(
                    Strings.format(
                        "%s cannot operate on [language_name], supplied by a JOIN on a subquery [%s (FROM languages) ON language_code]",
                        expectedOperatorLabel,
                        joinType
                    )
                )
            );
        }
    }

    public void testKnnOnSubqueryColumn() {
        analyzer().error("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (ROW language_code = 1, v = TO_DENSE_VECTOR([1.0, 2.0])) ON language_code
            | WHERE KNN(v, [1.0, 2.0])
            """, containsString("[KNN] function cannot operate on [v], supplied by a JOIN on a subquery"));
    }

    /**
     * The searched column is followed back to the join through the commands after it, as a field of a {@code LOOKUP JOIN} is,
     * however the subquery defines the column. A conversion that doesn't change how the values match still searches the column.
     */
    public void testFullTextFunctionOnSubqueryColumnThroughCommands() {
        analyzer().error(JOIN_LANGUAGES + """
            | RENAME language_name AS l
            | WHERE MATCH(l, "French")
            """, containsString(matchOnSubqueryColumnError("l", LEFT_JOIN_LANGUAGES)));
        analyzer().error(JOIN_LANGUAGES + """
            | MV_EXPAND language_name
            | WHERE MATCH(language_name, "French")
            """, containsString(matchOnSubqueryColumnError("language_name", LEFT_JOIN_LANGUAGES)));
        analyzer().error(JOIN_LANGUAGES + """
            | WHERE MATCH(TO_STRING(language_name), "French")
            """, containsString(matchOnSubqueryColumnError("TO_STRING(language_name)", LEFT_JOIN_LANGUAGES)));
        for (String subqueryCommand : List.of("RENAME language_name AS l", "EVAL l = language_name")) {
            String join = Strings.format("LEFT OUTER JOIN (FROM languages | %s) ON language_code", subqueryCommand);
            analyzer().error(Strings.format("""
                FROM test
                | EVAL language_code = languages
                | %s
                | WHERE MATCH(l, "French")
                """, join), containsString(matchOnSubqueryColumnError("l", join)));
        }
    }

    /**
     * A {@code FORK} or {@code UNION ALL} merges the columns of its branches, so the searched column is followed into each branch, as a
     * field of a {@code LOOKUP JOIN} is: when every branch outputs a field or a subquery column of that name, the column of the last
     * branch decides. The {@code LIMIT}s keep the search above the merge.
     */
    public void testFullTextFunctionOnSubqueryColumnAfterMerge() {
        String expectedError = matchOnSubqueryColumnError("language_name", LEFT_JOIN_LANGUAGES);
        for (String query : List.of(JOIN_LANGUAGES + """
            | FORK (WHERE emp_no > 10050 | LIMIT 5) (WHERE emp_no < 10010 | LIMIT 5)
            | WHERE MATCH(language_name, "French")
            """, """
            FROM
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code),
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code)
            | SORT emp_no
            | LIMIT 5
            | WHERE MATCH(language_name, "French")
            """, """
            FROM
              (FROM languages),
              (FROM test | EVAL language_code = languages | LEFT OUTER JOIN (FROM languages) ON language_code)
            | SORT language_code
            | LIMIT 5
            | WHERE MATCH(language_name, "French")
            """)) {
            analyzer().error(query, containsString(expectedError));
        }
    }

    /**
     * The subquery's column replaces the left column of the same name, so the search is of the subquery's column.
     */
    public void testFullTextFunctionOnSubqueryColumnThatShadowsLeftField() {
        analyzer().error("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | RENAME language_name AS first_name) ON language_code
            | WHERE MATCH(first_name, "French")
            """, containsString("[MATCH] function cannot operate on [first_name], supplied by a JOIN on a subquery"));
    }

    /**
     * A search that filters or scores rows can't search a subquery column, wherever it is.
     */
    public void testFullTextFunctionOnSubqueryColumnByCommand() {
        String expectedError = matchOnSubqueryColumnError("language_name", LEFT_JOIN_LANGUAGES);
        analyzer().error(JOIN_LANGUAGES + "| STATS c = COUNT(*) WHERE MATCH(language_name, \"French\")", containsString(expectedError));
        analyzer().error(JOIN_LANGUAGES + "| EVAL s = SCORE(MATCH(language_name, \"French\"))", containsString(expectedError));
        analyzer().addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            MATCH_TYPE,
            "languages",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        ).error(JOIN_LANGUAGES + """
            | ENRICH _coordinator:languages ON language_code WITH l = language_name
            | WHERE MATCH(language_name, "French")
            """, containsString(expectedError));
    }

    /**
     * {@code QSTR} and {@code KQL} search the whole index, and the rows after the join aren't only the index's.
     */
    public void testQueryStringAfterJoin() {
        for (String joinType : List.of("LEFT OUTER JOIN", "INNER JOIN")) {
            for (String function : List.of("QSTR", "KQL")) {
                analyzer().error(Strings.format("""
                    FROM test
                    | EVAL language_code = languages
                    | %s (FROM languages) ON language_code
                    | WHERE %s("first_name: Georgi")
                    """, joinType, function), containsString(Strings.format("[%s] function cannot be used after %s", function, joinType)));
            }
        }
    }

    private static String matchOnSubqueryColumnError(String searched, String join) {
        return Strings.format("[MATCH] function cannot operate on [%s], supplied by a JOIN on a subquery [%s]", searched, join);
    }

    /**
     * The rows come from the left side of the join: a {@code LIMIT} in the subquery limits only the subquery.
     */
    public void testMMRLimitedInput() {
        analyzer().error("""
            FROM test
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | LIMIT 10) ON language_code
            | EVAL dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector
            | MMR ON dense_embedding LIMIT 10
            """, containsString("MMR can only be used on a limited number of rows. Consider adding a LIMIT before MMR."));
    }

    public void testImplicitDefaultLimitWithLimitOnlyInSubquery() {
        for (String join : List.of("LEFT OUTER", "INNER")) {
            Limit limit = as(analyzer().query(Strings.format("""
                FROM test
                | EVAL language_code = languages
                | %s JOIN (FROM languages | SORT language_code | LIMIT 5) ON language_code
                """, join)), Limit.class);
            assertThat(join, as(limit.limit(), Literal.class).value(), equalTo(1000));
            assertWarnings("No limit defined, adding default limit of [1000]");
        }
    }

    /**
     * The first aggregation of a {@code TS} groups the rows of each time series where they are read, and the join runs on the
     * coordinator, so the join can't come before it, as for {@code LOOKUP JOIN}.
     */
    public void testJoinBeforeTimeSeriesAggregation() {
        analyzer().addK8s()
            .error(
                """
                    TS k8s
                    | LEFT OUTER JOIN (ROW cluster = "prod", team = "a") ON cluster
                    | STATS max(rate(network.total_bytes_in)) BY team
                    """,
                allOf(
                    containsString("line 2:3: JOIN on a subquery [LEFT OUTER JOIN (ROW cluster = \"prod\", team = \"a\") ON cluster]"),
                    containsString("in the time-series before the first aggregation")
                )
            );
    }

    /**
     * A field with conflicting types can only be converted where it is read, inside the subquery. After the join it is a column of
     * the subquery's result with type {@code unsupported}, so converting it there fails like converting any unsupported column.
     */
    public void testUnionTypedSubqueryColumn() {
        TestAnalyzer analyzer = super.analyzer().addIndex(AnalyzerTestUtils.indexWithDateDateNanosUnionType());
        analyzer.error("""
            FROM index*
            | EVAL k = 1
            | LEFT OUTER JOIN (FROM index* | EVAL k = 1 | KEEP k, date_and_date_nanos_and_long) ON k
            | EVAL c = date_and_date_nanos_and_long::date_nanos
            """, containsString("found value [date_and_date_nanos_and_long] type [unsupported]"));

        LogicalPlan plan = analyzer.query("""
            FROM index*
            | EVAL k = 1
            | LEFT OUTER JOIN (FROM index* | EVAL k = 1, c = date_and_date_nanos_and_long::date_nanos | KEEP k, c) ON k
            | KEEP c
            """);
        assertThat(plan.output().getFirst().dataType(), equalTo(DataType.DATE_NANOS));
    }

    public void testFlattenedKeyNotInheritedByJoinSubquery() {
        assumeTrue("requires flattened keys", minimumVersion.supports(TransportVersion.fromName("esql_flattened_keys")));
        TestAnalyzer analyzer = flattenedAnalyzer(
            "flat",
            Set.of("attributes.host"),
            false,
            capsIndex("flat", cap("id", "keyword"), cap("attributes", "flattened"))
        );

        analyzer.error("""
            ROW id = "f2"
            | LEFT OUTER JOIN (FROM flat) ON id
            | KEEP attributes.host
            """, containsString("Unknown column [attributes.host]"));

        LogicalPlan dropped = analyzer.query("""
            FROM flat
            | WHERE attributes.host == "a"
            | KEEP id
            | LEFT OUTER JOIN (FROM flat) ON id
            | KEEP id, attributes*
            """);
        assertThat(Expressions.names(dropped.output()), contains("id", "attributes"));

        LogicalPlan leftKeyword = analyzer.query("""
            FROM kw
            | LEFT OUTER JOIN (FROM flat) ON id
            | KEEP id, attributes.host
            """);
        assertThat(Expressions.names(leftKeyword.output()), contains("id", "attributes.host"));
        assertThat(hasColumn(findJoin(leftKeyword).right(), "attributes.host"), equalTo(false));
    }

    public void testFlattenedKeyUnderUnsupportedParentScopedInJoin() {
        assumeTrue("requires flattened keys", minimumVersion.supports(TransportVersion.fromName("esql_flattened_keys")));
        TestAnalyzer analyzer = flattenedAnalyzer(
            "flat_unsup",
            Set.of("attributes.host"),
            false,
            capsIndex("flat", cap("id", "keyword"), cap("attributes", "flattened")),
            capsIndex("unsup", cap("id", "keyword"), cap("attributes", "completion"))
        );

        LogicalPlan plan = analyzer.query("""
            FROM flat_unsup
            | INNER JOIN (FROM kw | SORT attributes.host | KEEP id) ON id
            | KEEP id, attributes*
            """);
        assertThat(Expressions.names(plan.output()), contains("id", "attributes"));
    }

    public void testNestedFlattenedKeyScopedInJoin() {
        assumeTrue("requires flattened keys", minimumVersion.supports(TransportVersion.fromName("esql_flattened_keys")));
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        TestAnalyzer analyzer = flattenedAnalyzer(
            "nested_flat",
            Set.of("items.attributes.host"),
            true,
            capsIndex("nested_flat", cap("id", "keyword"), cap("items", "nested"), cap("items.attributes", "flattened"))
        ).addIndex(
            "nested_kw",
            resolvedIndex(
                "nested_kw",
                Set.of(),
                false,
                capsIndex("nested_kw", cap("id", "keyword"), cap("items.attributes.host", "keyword"))
            )
        );

        LogicalPlan scopedOut = analyzer.query("""
            FROM nested_flat
            | NESTED_EXPAND items
            | INNER JOIN (FROM nested_kw | SORT items.attributes.host | KEEP id) ON id
            | KEEP id, items.*
            """);
        assertThat(Expressions.names(scopedOut.output()), contains("id", "items.attributes"));

        LogicalPlan namedInOuter = analyzer.query("""
            FROM nested_flat
            | NESTED_EXPAND items
            | WHERE items.attributes.host == "a"
            | INNER JOIN (FROM nested_kw | KEEP id) ON id
            | KEEP id, items.attributes.host
            """);
        assertThat(Expressions.names(namedInOuter.output()), contains("id", "items.attributes.host"));
    }

    public void testFlattenedKeyScopedAcrossMergeBranches() {
        assumeTrue("requires flattened keys", minimumVersion.supports(TransportVersion.fromName("esql_flattened_keys")));
        TestAnalyzer analyzer = flattenedAnalyzer(
            "flat",
            Set.of("attributes.host"),
            false,
            capsIndex("flat", cap("id", "keyword"), cap("attributes", "flattened"))
        );

        LogicalPlan unionPlan = analyzer.query("""
            FROM flat, (FROM kw | SORT attributes.host | KEEP id)
            | KEEP id, attributes*
            """);
        assertThat(Expressions.names(unionPlan.output()), contains("id", "attributes"));

        LogicalPlan forkPlan = analyzer.query("""
            FROM flat
            | FORK (WHERE attributes.host == "a" | KEEP id) (KEEP id, attributes*)
            | KEEP _fork, id, attributes*
            """);
        assertThat(Expressions.names(forkPlan.output()), contains("_fork", "id", "attributes"));
    }

    private TestAnalyzer flattenedAnalyzer(
        String indexPattern,
        Set<String> keyNames,
        boolean nestedScope,
        FieldCapabilitiesIndexResponse... indices
    ) {
        return super.analyzer().configuration(TEST_CFG.withFlattenedKeys(true))
            .addIndex(indexPattern, resolvedIndex(indexPattern, keyNames, nestedScope, indices))
            .addIndex("kw", resolvedIndex("kw", Set.of(), false, capsIndex("kw", cap("id", "keyword"), cap("attributes.host", "keyword"))));
    }

    private IndexResolution resolvedIndex(
        String indexPattern,
        Set<String> keyNames,
        boolean nestedScope,
        FieldCapabilitiesIndexResponse... indices
    ) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            indexPattern,
            false,
            new IndexResolver.FieldsInfo(
                caps,
                minimumVersion,
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                new IndexResolver.NamedFields(keyNames, Set.of()),
                nestedScope
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );
    }

    private static IndexFieldCapabilities cap(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static FieldCapabilitiesIndexResponse capsIndex(String name, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(name, name, byName, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    private static SubqueryJoin findJoin(LogicalPlan plan) {
        List<LogicalPlan> joins = plan.collect(SubqueryJoin.class::isInstance);
        assertThat(joins, hasSize(1));
        return (SubqueryJoin) joins.getFirst();
    }

    private static boolean hasColumn(LogicalPlan plan, String name) {
        return Expressions.names(plan.output()).contains(name);
    }

    private static String set(UnmappedResolution resolution) {
        return resolution == UnmappedResolution.DEFAULT ? "" : "SET unmapped_fields=\"" + resolution.settingValue() + "\";\n";
    }
}
