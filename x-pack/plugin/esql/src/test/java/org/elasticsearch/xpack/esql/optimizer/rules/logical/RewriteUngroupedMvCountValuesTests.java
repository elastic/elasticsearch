/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests for {@link RewriteUngroupedMvCountValues}, verifying rule placement,
 * type whitelisting, filter pushdown, expression extraction, output schema preservation,
 * and negative cases that must remain unrewritten.
 */
public class RewriteUngroupedMvCountValuesTests extends AbstractLogicalPlanOptimizerTests {

    private static final List<String> WHITELISTED_FIELDS = List.of(
        "integer",
        "long",
        "unsigned_long",
        "date",
        "date_nanos",
        "keyword",
        "ip",
        "version",
        "boolean"
    );

    public RewriteUngroupedMvCountValuesTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testRewritesAllWhitelistedTypesAndPreservesIntegerOutput() {
        for (String field : WHITELISTED_FIELDS) {
            String query = "FROM types | STATS u = MV_COUNT(VALUES(" + field + "))";
            LogicalPlan analyzed = typesAnalyzer().query(query);
            Attribute expectedOutput = analyzed.output().get(0);

            LogicalPlan substitutionOnly = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
            assertRewrittenPlan("substitution-only for field [" + field + "]", substitutionOnly, expectedOutput);

            LogicalPlan fullOptimized = logicalOptimizer.optimize(analyzed);
            assertRewrittenPlan("full optimizer for field [" + field + "]", fullOptimized, expectedOutput);
        }
    }

    public void testFilteredSoleAggregateNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS u = MV_COUNT(VALUES(emp_no)) WHERE salary > 50000"));
        assertNotRewrittenFullOptimizer(defaultAnalyzer().query("FROM test | STATS u = MV_COUNT(VALUES(emp_no)) WHERE salary > 50000"));
    }

    public void testFilteredValuesNotKeptNotRewritten() {
        assertNotRewritten(
            defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) WHERE salary > 50000 | EVAL u = MV_COUNT(v) | KEEP u")
        );
        assertNotRewrittenFullOptimizer(
            defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) WHERE salary > 50000 | EVAL u = MV_COUNT(v) | KEEP u")
        );
    }

    public void testFilteredExpressionWithSideEffectNotRewritten() {
        LogicalPlan analyzed = defaultAnalyzer().query("FROM test | STATS u = MV_COUNT(VALUES(10 / emp_no)) WHERE emp_no != 0");
        assertNotRewritten(analyzed);
        assertNotRewrittenFullOptimizer(analyzed);
    }

    public void testRewritesExpressionInput() {
        String query = "FROM test | STATS u = MV_COUNT(VALUES(emp_no + 1))";
        LogicalPlan analyzed = defaultAnalyzer().query(query);
        Attribute expectedOutput = analyzed.output().get(0);

        LogicalPlan optimized = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
        assertRewrittenPlan("expression input", optimized, expectedOutput);

        boolean hasEvalBelowFilter = optimized.anyMatch(
            node -> node instanceof Filter f && f.condition() instanceof IsNotNull && f.child() instanceof Eval
        );
        assertTrue("Expected Eval(key = expr) below Filter(key IS NOT NULL):\n" + optimized, hasEvalBelowFilter);
    }

    public void testDirectRuleExtractsNonAttributeExpressionBelowFilter() {
        Source source = Source.EMPTY;
        FieldAttribute empNo = fieldAttr("emp_no", DataType.INTEGER);
        LocalRelation relation = new LocalRelation(source, List.of(empNo), EmptyLocalSupplier.EMPTY);

        Add addExpr = new Add(source, empNo, new Literal(source, 1, DataType.INTEGER), null);
        Values valuesExpr = new Values(source, addExpr, Literal.TRUE, AggregateFunction.NO_WINDOW);
        Alias valuesAlias = new Alias(source, "v", valuesExpr, new NameId());
        Aggregate agg = new Aggregate(source, relation, List.of(), List.of(valuesAlias));

        Alias mvCountAlias = new Alias(source, "u", new MvCount(source, valuesAlias.toAttribute()), new NameId());
        Eval eval = new Eval(source, agg, List.of(mvCountAlias));
        Project project = new Project(source, eval, List.of(mvCountAlias.toAttribute()));

        LogicalPlan rewritten = new RewriteUngroupedMvCountValues().rule(project);
        assertRewrittenPlan("direct rule non-attribute expr", rewritten, mvCountAlias.toAttribute());

        assertTrue(
            "Expected Eval(key = emp_no + 1) below Filter(key IS NOT NULL):\n" + rewritten,
            rewritten.anyMatch(
                node -> node instanceof Filter f
                    && f.condition() instanceof IsNotNull
                    && f.child() instanceof Eval e
                    && e.fields().size() == 1
                    && e.fields().get(0).child() instanceof Add
            )
        );
    }

    public void testRewritesWhenValuesNotKept() {
        String query = "FROM test | STATS v = VALUES(emp_no) | EVAL u = MV_COUNT(v) | KEEP u";
        LogicalPlan analyzed = defaultAnalyzer().query(query);
        Attribute expectedOutput = analyzed.output().get(0);

        LogicalPlan optimized = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
        assertRewrittenPlan("VALUES not kept", optimized, expectedOutput);
    }

    public void testGroupedNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS u = MV_COUNT(VALUES(emp_no)) BY first_name"));
    }

    public void testInlineStatsOverFieldNotRewritten() {
        LogicalPlan analyzed = defaultAnalyzer().query("FROM test | INLINE STATS u = MV_COUNT(VALUES(emp_no))");
        assertNotRewritten(analyzed);
        assertNotRewrittenFullOptimizer(analyzed);
    }

    public void testInlineStatsOverExpressionNotRewritten() {
        LogicalPlan analyzed = defaultAnalyzer().query("FROM test | INLINE STATS u = MV_COUNT(VALUES(salary + 1))");
        assertNotRewritten(analyzed);
        assertNotRewrittenFullOptimizer(analyzed);
    }

    public void testSiblingAggregateNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS c = COUNT(*), u = MV_COUNT(VALUES(emp_no))"));
    }

    public void testValuesKeptInOutputNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) | EVAL u = MV_COUNT(v) | KEEP v, u"));
    }

    public void testValuesReferencedElsewhereInEvalNotRewritten() {
        assertNotRewritten(
            defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) | EVAL u = MV_COUNT(v), f = MV_FIRST(v) | KEEP u, f")
        );
    }

    public void testValuesWrappedInsideMvCountNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) | EVAL u = MV_COUNT(MV_SORT(v)) | KEEP u"));
    }

    public void testValuesExposedWithoutKeepNotRewritten() {
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS v = VALUES(emp_no) | EVAL u = MV_COUNT(v)"));
    }

    public void testNonWhitelistedTextNotRewritten() {
        assertNotRewritten(typesAnalyzer().query("FROM types | STATS u = MV_COUNT(VALUES(text))"));
    }

    public void testDoubleNotRewritten() {
        assertNotRewritten(typesAnalyzer().query("FROM types | STATS u = MV_COUNT(VALUES(double))"));
    }

    public void testNonWhitelistedTypesNotRewrittenDirectRule() {
        for (DataType disallowed : List.of(
            DataType.DOUBLE,
            DataType.TEXT,
            DataType.GEO_POINT,
            DataType.CARTESIAN_POINT,
            DataType.GEO_SHAPE,
            DataType.CARTESIAN_SHAPE,
            DataType.FLATTENED,
            DataType.GEOHASH,
            DataType.GEOTILE,
            DataType.GEOHEX,
            DataType.DATE_RANGE,
            DataType.DOUBLE_RANGE,
            DataType.NULL
        )) {
            Source source = Source.EMPTY;
            FieldAttribute field = fieldAttr("x", disallowed);
            LocalRelation relation = new LocalRelation(source, List.of(field), EmptyLocalSupplier.EMPTY);

            Values valuesExpr = new Values(source, field, Literal.TRUE, AggregateFunction.NO_WINDOW);
            Alias valuesAlias = new Alias(source, "v", valuesExpr, new NameId());
            Aggregate agg = new Aggregate(source, relation, List.of(), List.of(valuesAlias));
            Alias mvCountAlias = new Alias(source, "u", new MvCount(source, valuesAlias.toAttribute()), new NameId());
            Eval eval = new Eval(source, agg, List.of(mvCountAlias));
            Project project = new Project(source, eval, List.of(mvCountAlias.toAttribute()));

            LogicalPlan result = new RewriteUngroupedMvCountValues().rule(project);
            assertSame("Expected type [" + disallowed + "] not to be rewritten", project, result);
        }
    }

    private void assertNotRewritten(LogicalPlan analyzed) {
        LogicalPlan optimized = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
        assertTrue("Expected Values aggregate to remain:\n" + optimized, hasValuesAggregate(optimized));
    }

    private void assertNotRewrittenFullOptimizer(LogicalPlan analyzed) {
        LogicalPlan optimized = logicalOptimizer.optimize(analyzed);
        assertTrue("Expected Values aggregate to remain under full optimizer:\n" + optimized, hasValuesAggregate(optimized));
    }

    private static void assertRewrittenPlan(String label, LogicalPlan plan, Attribute expectedOutput) {
        assertFalse(label + ": expected Values aggregate to be rewritten:\n" + plan, hasValuesAggregate(plan));
        assertThat(label + ": output size", plan.output(), hasSize(1));
        Attribute actualOutput = plan.output().get(0);
        assertThat(label + ": output name", actualOutput.name(), equalTo(expectedOutput.name()));
        assertThat(label + ": output id", actualOutput.id(), equalTo(expectedOutput.id()));
        assertThat(label + ": output type", actualOutput.dataType(), equalTo(DataType.INTEGER));

        assertTrue(
            label + ": expected inner grouped Aggregate(groupings=[key], aggs=[key]):\n" + plan,
            plan.anyMatch(
                node -> node instanceof Aggregate agg
                    && agg.groupings().size() == 1
                    && agg.aggregates().size() == 1
                    && agg.groupings().get(0).equals(agg.aggregates().get(0))
            )
        );
        assertTrue(
            label + ": expected outer ungrouped Aggregate:\n" + plan,
            plan.anyMatch(
                node -> node instanceof Aggregate agg
                    && agg.groupings().isEmpty()
                    && agg.aggregates().size() == 1
                    && agg.aggregates().get(0) instanceof Alias a
                    && (a.child() instanceof Count)
            )
        );
        assertTrue(
            label + ": expected IsNotNull filter:\n" + plan,
            plan.anyMatch(node -> node instanceof Filter f && f.condition() instanceof IsNotNull)
        );
        assertTrue(
            label + ": expected CASE(cnt == 0L, null, TO_INTEGER(cnt)) returning INTEGER:\n" + plan,
            plan.anyMatch(
                node -> node instanceof Eval eval
                    && eval.fields()
                        .stream()
                        .anyMatch(
                            f -> f.child() instanceof Case c
                                && c.dataType() == DataType.INTEGER
                                && c.children().get(0) instanceof Equals
                                && c.children().get(1) instanceof Literal lit
                                && lit.value() == null
                                && c.children().get(2) instanceof ToInteger
                        )
            )
        );
    }

    private static FieldAttribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static boolean hasValuesAggregate(LogicalPlan plan) {
        return plan.anyMatch(
            node -> node instanceof Aggregate agg
                && agg.aggregates().stream().anyMatch(ne -> ne instanceof Alias a && a.child() instanceof Values)
        );
    }
}
