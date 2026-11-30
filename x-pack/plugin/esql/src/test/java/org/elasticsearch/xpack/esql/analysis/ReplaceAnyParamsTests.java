/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.AnyParam;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsIdentifier;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * The conditions that compare with a parameter that stands for "Any" are replaced with {@code true}, and every other use of the
 * parameter is reported.
 */
public class ReplaceAnyParamsTests extends ESTestCase {

    private static final String ANY = QuerySettings.PARAM_ANY_VALUE_DEFAULT;

    @BeforeClass
    public static void requireAnyParam() {
        assumeTrue("requires the Any controls", EsqlCapabilities.Cap.PARAM_ANY_VALUE.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    private static TestAnalyzer analyzer() {
        return EsqlTestUtils.analyzer().addDefaultIndex().stripErrorPrefix(true);
    }

    private static QueryParams anyParams() {
        return new QueryParams(List.of(paramAsConstant("x", ANY), paramAsConstant("f", ANY), paramAsIdentifier("i", ANY)));
    }

    private static String anyMessage(String parameter, String where) {
        return "Query parameter [" + parameter + "] has the value [" + ANY + "], which stands for \"Any\" and can't be used " + where;
    }

    /** The plan has no marker and the first {@link Filter} has {@code true} as its condition. */
    private static Filter assertWhereIsTrue(String query) {
        return assertWhereIsTrue(analyzer(), query);
    }

    private static Filter assertWhereIsTrue(TestAnalyzer analyzer, String query) {
        LogicalPlan plan = analyzer.query(query, anyParams());
        assertNoMarkers(plan);
        List<Filter> filters = new ArrayList<>();
        plan.forEachDown(Filter.class, filters::add);
        assertThat(query, filters.size(), equalTo(1));
        assertThat(query, filters.getFirst().condition(), equalTo(trueLiteral(filters.getFirst().condition())));
        return filters.getFirst();
    }

    private static Literal trueLiteral(Expression replaced) {
        return new Literal(replaced.source(), true, DataType.BOOLEAN);
    }

    private static void assertNoMarkers(LogicalPlan plan) {
        AtomicBoolean found = new AtomicBoolean();
        plan.forEachExpressionDown(AnyParam.class, a -> found.set(true));
        assertFalse("there are markers left in " + plan, found.get());
    }

    public void testEachSupportedShapeBecomesTrue() {
        for (String condition : List.of(
            "emp_no == ?x",
            "?x == emp_no",
            "??f == ?x",
            "?i == ?x",
            "??f == 1",
            "emp_no IN (1, ?x)",
            "emp_no IN (?x)",
            "emp_no IN (?x, ?f)",
            "?x IN (emp_no, 1)",
            "MV_CONTAINS(languages, ?x)",
            "MV_CONTAINS(?x, languages)",
            "MV_CONTAINS(?x, ?f)",
            "MV_INTERSECTS(languages, ?x)",
            "MV_INTERSECTS(?x, languages)",
            "?x IS NULL",
            "??f IS NULL"
        )) {
            assertWhereIsTrue("FROM test | WHERE " + condition);
        }
    }

    public void testTheOtherOperandCanBeAnyExpression() {
        assertWhereIsTrue("FROM test | WHERE TO_LOWER(first_name) == ?x");
        assertWhereIsTrue("FROM test | WHERE emp_no + salary * 2 == ?x");
        assertWhereIsTrue("FROM test | WHERE (NOT languages > 1) == ?x");
    }

    public void testOnlyTheConditionIsReplaced() {
        LogicalPlan plan = analyzer().query("FROM test | WHERE emp_no > 1 AND emp_no == ?x", anyParams());
        assertNoMarkers(plan);
        List<Filter> filters = new ArrayList<>();
        plan.forEachDown(Filter.class, filters::add);
        And and = as(filters.getFirst().condition(), And.class);
        assertThat(and.left(), instanceOf(GreaterThan.class));
        assertThat(and.right(), equalTo(trueLiteral(and.right())));
    }

    public void testOldGuardStillWorks() {
        for (String query : List.of(
            "FROM test | WHERE ?x IS NULL OR MV_INTERSECTS(?x, languages)",
            "FROM test | WHERE ?x IS NULL OR languages == ?x"
        )) {
            assertNoMarkers(analyzer().query(query, anyParams()));
        }
    }

    public void testEveryPositionOfAnExpression() {
        for (String query : List.of(
            "FROM test | EVAL y = emp_no == ?x",
            "FROM test | EVAL y = CASE(emp_no == ?x, 1, 2)",
            "FROM test | EVAL y = CASE(emp_no == ?x, \"a\", \"b\") | WHERE y == \"a\"",
            "FROM test | WHERE emp_no == ?x | WHERE languages IN (?x)",
            "FROM test | SORT emp_no == ?x",
            "FROM test | STATS c = COUNT(*) WHERE emp_no == ?x",
            "FROM test | STATS c = COUNT(*) BY emp_no == ?x",
            "FROM test | STATS c = COUNT(*) BY b = emp_no == ?x",
            "FROM test | STATS c = COUNT(*) BY languages, emp_no == ?x",
            "FROM test | INLINE STATS c = COUNT(*) WHERE emp_no == ?x",
            "FROM test | INLINE STATS c = COUNT(*) BY emp_no == ?x",
            "ROW a = 1 | WHERE a == ?x",
            "ROW a = 1 | EVAL b = a == ?x",
            "FROM test | LIMIT 5 BY emp_no == ?x",
            "FROM test | WHERE emp_no == ?x OR languages == ?x",
            "FROM test | WHERE first_name IN (\"a\", ?x) AND (emp_no == ?x OR NOT languages > 1)"
        )) {
            assertNoMarkers(analyzer().query(query, anyParams()));
        }
    }

    /**
     * A key that is a condition is a general expression, not a field: it is a column with its own name that the commands after the
     * {@code STATS} can use, and with "Any" it is {@code true} for every row, which is one group. It is not dropped as a key that
     * is a parameter for a field ({@code BY ??g}) is, as that one stands for the field to group by, and "Any" is no group.
     */
    public void testAGroupingThatIsAConditionBecomesAConstantKey() {
        LogicalPlan plan = analyzer().query("FROM test | STATS c = COUNT(*) BY emp_no == ?x", anyParams());
        Aggregate aggregate = (Aggregate) plan.collect(Aggregate.class::isInstance).getFirst();
        assertThat(aggregate.groupings().size(), equalTo(1));
        Alias key = as(aggregate.groupings().getFirst(), Alias.class);
        assertThat(key.child(), equalTo(trueLiteral(key.child())));
    }

    public void testStructures() {
        for (String query : List.of(
            "FROM test | FORK (WHERE emp_no == ?x) (WHERE languages == ?x | LIMIT 3)",
            "FROM test, (FROM test | WHERE emp_no == ?x)",
            "FROM test | WHERE emp_no IN (FROM test | WHERE emp_no == ?x | KEEP emp_no)",
            "FROM test | WHERE emp_no == ?x | EVAL y = salary | WHERE y == ?x"
        )) {
            assertNoMarkers(analyzer().query(query, anyParams()));
        }
    }

    public void testALongPipeline() {
        StringBuilder query = new StringBuilder("FROM test");
        for (int i = 0; i < 40; i++) {
            query.append(" | WHERE emp_no == ?x");
            query.append(" | EVAL y").append(i).append(" = languages IN (?x)");
        }
        assertNoMarkers(analyzer().query(query.toString(), anyParams()));
    }

    public void testNotAnyIsNotReplaced() {
        LogicalPlan plan = analyzer().query("FROM test | WHERE emp_no == ?x", new QueryParams(List.of(paramAsConstant("x", 5))));
        List<Filter> filters = new ArrayList<>();
        plan.forEachDown(Filter.class, filters::add);
        assertThat(filters.getFirst().condition(), instanceOf(Equals.class));
    }

    public void testUnmappedFieldsAreMatchedToo() {
        for (UnmappedResolution resolution : List.of(UnmappedResolution.NULLIFY, UnmappedResolution.LOAD)) {
            LogicalPlan plan = analyzer().unmappedResolution(resolution).query("FROM test | WHERE nope == ?x", anyParams());
            assertNoMarkers(plan);
        }
    }

    // Unsupported uses

    public void testUnsupportedUsesAreReported() {
        QueryParams params = anyParams();
        List<String> problems = new ArrayList<>();
        for (String query : List.of(
            "FROM test | WHERE emp_no != ?x",
            "FROM test | WHERE emp_no > ?x",
            "FROM test | WHERE first_name IS NOT NULL AND ?x IS NOT NULL",
            "FROM test | WHERE TO_UPPER(?x) == \"A\"",
            "FROM test | WHERE ?x AND emp_no > 1",
            "FROM test | EVAL y = ?x",
            "ROW a = ?x",
            "FROM test | SORT ??f",
            "FROM test | EVAL b = BUCKET(hire_date, ?x, \"2020-01-01\", \"2021-01-01\")",
            "FROM test | STATS c = COUNT(*) BY b = BUCKET(emp_no, ?x, 1, 100)",
            "FROM test | WHERE MV_CONTAINS(languages, ?x + 1)",
            "FROM test | WHERE emp_no == ?x + 1"
        )) {
            try {
                analyzer().error(query, containsString("stands for \"Any\""), params);
            } catch (AssertionError | RuntimeException e) {
                problems.add(query + " -> " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        assertThat(String.join("\n", problems), problems, empty());
    }

    public void testUnderNotIsReported() {
        QueryParams params = anyParams();
        String where = "under a NOT or a !=, as it would match nothing instead of everything";
        analyzer().error("FROM test | WHERE emp_no != ?x", containsString(anyMessage("?x", where)), params);
        analyzer().error("FROM test | WHERE NOT (emp_no == ?x)", containsString(anyMessage("?x", where)), params);
        analyzer().error("FROM test | WHERE emp_no NOT IN (1, ?x)", containsString(anyMessage("?x", where)), params);
        analyzer().error("FROM test | WHERE NOT MV_CONTAINS(languages, ?x)", containsString(anyMessage("?x", where)), params);
        analyzer().error("FROM test | WHERE NOT ?x IS NULL", containsString(anyMessage("?x", where)), params);
        analyzer().error(
            "FROM test | WHERE NOT (languages > 1 AND (emp_no == ?x OR salary > 1))",
            containsString(anyMessage("?x", where)),
            params
        );
        analyzer().error("FROM test | WHERE NOT CASE(emp_no == ?x, true, false)", containsString(anyMessage("?x", where)), params);
    }

    /** An unsupported use under a {@code NOT} says what's wrong with the use, not with the {@code NOT}. */
    public void testUnsupportedUnderNotKeepsTheGeneralMessage() {
        analyzer().error("FROM test | WHERE NOT (emp_no > ?x)", containsString(anyMessage("?x", "here")), anyParams());
    }

    /** A {@code NOT} below the condition doesn't change what the condition says about the parameter. */
    public void testNotBelowTheConditionIsFine() {
        assertWhereIsTrue("FROM test | WHERE (NOT languages > 1) == ?x");
    }

    /** The condition is inverted by something that can't be detected: documented, not handled. */
    public void testIndirectInversionsMatchNothing() {
        LogicalPlan plan = analyzer().query("FROM test | WHERE (emp_no == ?x) == false", anyParams());
        assertNoMarkers(plan);
        List<Filter> filters = new ArrayList<>();
        plan.forEachDown(Filter.class, filters::add);
        Equals equals = as(filters.getFirst().condition(), Equals.class);
        assertThat(equals.left(), equalTo(trueLiteral(equals.left())));
        assertThat(equals.right().fold(FoldContext.small()), equalTo(false));
    }

    // Type checks

    /** The condition has the error it has with any value: here, an {@code IN} with values of different types. */
    public void testTypeErrorsAreTheOnesOfAnyValue() {
        String query = "FROM test | WHERE first_name IN (1, ?x)";
        String withAny = analyzer().error(query, containsString("must be"), anyParams());
        String withValue = analyzer().error(query, containsString("must be"), new QueryParams(List.of(paramAsConstant("x", "a"))));
        assertThat(withAny, not(containsString("stands for \"Any\"")));
        assertThat(withAny, equalTo(withValue));
    }

    /** A list of values that can't be compared with each other is wrong for every value, so it is not hidden by the marker. */
    public void testInValuesOfIncompatibleTypesAreAnError() {
        String error = analyzer().error(
            "FROM test | WHERE ?x IN (emp_no, first_name)",
            containsString("must be [integer], found value [first_name] type [keyword]"),
            anyParams()
        );
        assertThat(error, not(containsString("stands for \"Any\"")));
        analyzer().error(
            "FROM test | WHERE ?x IN (1, emp_no, first_name)",
            containsString("must be [integer], found value [first_name] type [keyword]"),
            anyParams()
        );
        // the types that can be compared with each other are fine, even if they are not the same
        assertWhereIsTrue("FROM test | WHERE ?x IN (emp_no, 1, salary, ?f)");
    }

    /** The error names the position of the value in the list as it is written, as it does for a value that isn't a marker. */
    public void testInValuesErrorNamesThePositionInTheWrittenList() {
        for (String[] test : new String[][] {
            { "(emp_no, first_name)", "2nd argument" },
            { "(1, emp_no, first_name)", "3rd argument" },
            { "(?f, emp_no, first_name)", "3rd argument" },
            { "(null, 1, null, first_name)", "4th argument" } }) {
            String withAny = analyzer().error("FROM test | WHERE ?x IN " + test[0], containsString(test[1]), anyParams());
            assertThat(test[0], withAny, not(containsString("stands for \"Any\"")));
            if (test[0].contains("?f") == false) {
                analyzer().error("FROM test | WHERE emp_no IN " + test[0], containsString(test[1]), anyParams());
            }
        }
    }

    /** The values that are strings are cast to the type of the others, as they are for a value that isn't a marker. */
    public void testInStringValuesAreCastToTheTypeOfTheOthers() {
        assertWhereIsTrue("FROM test | WHERE ?x IN (hire_date, \"2020-01-01\")");
        assertWhereIsTrue("FROM test | WHERE ?x IN (\"2020-01-01\", hire_date)");
        assertWhereIsTrue("FROM test | WHERE ?x IN (\"2020-01-01\", hire_date, \"2021-01-01T00:00:00Z\")");
        assertWhereIsTrue("FROM test | WHERE ?x IN (TO_IP(\"127.0.0.1\"), \"127.0.0.2\")");
        assertWhereIsTrue("FROM test | WHERE ?x IN (TO_VERSION(\"1.0.0\"), \"2.0.0\")");
        assertWhereIsTrue("FROM test | WHERE ?x IN (true, \"false\")");
        // the strings stay strings next to the types they can't be cast to
        assertWhereIsTrue("FROM test | WHERE ?x IN (first_name, \"a\")");
        assertWhereIsTrue("FROM test | WHERE ?x IN (\"a\", \"b\")");
        analyzer().error(
            "FROM test | WHERE ?x IN (emp_no, \"a\")",
            containsString("2nd argument of [?x IN (emp_no, \"a\")] must be [integer], found value [\"a\"] type [keyword]"),
            anyParams()
        );
    }

    /** A string that can't be cast is the error that it is for a value of the type, whatever the value is. */
    public void testInStringValueThatCantBeCastIsAnError() {
        String withAny = analyzer().error(
            "FROM test | WHERE ?x IN (hire_date, \"garbage\")",
            containsString("Cannot convert string [garbage] to [DATETIME]"),
            anyParams()
        );
        assertThat(withAny, not(containsString("stands for \"Any\"")));
        analyzer().error(
            "FROM test | WHERE hire_date IN (hire_date, \"garbage\")",
            containsString("Cannot convert string [garbage] to [DATETIME]"),
            anyParams()
        );
    }

    /** The dates of a list have to be of the same kind, the first one included, as they are for a value that isn't a marker. */
    public void testInDatesOfDifferentKindsAreAnError() {
        String millis = "TO_DATETIME(\"2020-01-01T00:00:00Z\")";
        String nanos = "TO_DATE_NANOS(\"2020-01-01T00:00:00Z\")";
        String values = "(" + millis + ", " + nanos + ")";
        String withAny = analyzer().error(
            "FROM test | WHERE ?x IN " + values,
            allOf(containsString("must be [datetime]"), containsString("type [date_nanos]")),
            anyParams()
        );
        assertThat(withAny, not(containsString("stands for \"Any\"")));
        analyzer().error(
            "FROM test | WHERE " + millis + " IN " + values,
            allOf(containsString("must be [datetime]"), containsString("type [date_nanos]")),
            anyParams()
        );
        assertWhereIsTrue("FROM test | WHERE ?x IN (" + millis + ", " + millis + ")");
    }

    /**
     * The condition that doesn't type check yet may do after the operands are cast, which can take a pass of the analyzer more:
     * here, when the {@code IN} value is the result of a condition that is replaced first.
     */
    public void testConditionThatNeedsACastOfItsOperandsIsReplaced() {
        assertWhereIsTrue("FROM test | WHERE (emp_no == ?x) IN (\"false\", ?x)");
    }

    /** The analyzer compares an {@code aggregate_metric_double} by its default metric, but not if the other operand is a marker. */
    public void testAggregateMetricDoubleIsComparedByItsDefaultMetric() {
        assertWhereIsTrue(EsqlTestUtils.analyzer().addK8sDownsampled().stripErrorPrefix(true), "FROM k8s | WHERE network.eth0.tx == ?x");
        assertWhereIsTrue(EsqlTestUtils.analyzer().addK8sDownsampled().stripErrorPrefix(true), "FROM k8s | WHERE ?x == network.eth0.tx");
    }

    // The errors of the other operands are the ones that are reported

    public void testUnknownColumnIsReported() {
        analyzer().error("FROM test | WHERE nope == ?x", containsString("Unknown column [nope]"), anyParams());
        analyzer().error("FROM test | WHERE MV_CONTAINS(nope, ?x)", containsString("Unknown column [nope]"), anyParams());
    }

}
