/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinctExact;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests for {@link RewriteUngroupedCountDistinctExact}, verifying rule placement,
 * plan equivalence with the hand-written two-stage {@code COUNT(x)} form,
 * type whitelisting, expression extraction, output schema preservation,
 * and negative cases that must remain on {@link CountDistinctExact}.
 */
public class RewriteUngroupedCountDistinctExactTests extends AbstractLogicalPlanOptimizerTests {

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

    public RewriteUngroupedCountDistinctExactTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testRewritesAllWhitelistedTypesAndPreservesLongOutput() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        for (String field : WHITELISTED_FIELDS) {
            String query = "FROM types | STATS u = COUNT_DISTINCT_EXACT(" + field + ")";
            LogicalPlan analyzed = typesAnalyzer().query(query);
            Attribute expectedOutput = analyzed.output().get(0);

            LogicalPlan substitutionOnly = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
            assertRewrittenPlan("substitution-only for field [" + field + "]", substitutionOnly, expectedOutput);

            LogicalPlan fullOptimized = logicalOptimizer.optimize(analyzed);
            assertRewrittenPlan("full optimizer for field [" + field + "]", fullOptimized, expectedOutput);
        }
    }

    public void testRewrittenPlanMatchesHandWrittenTwoStagePlan() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        String cdeQuery = "FROM types | STATS u = COUNT_DISTINCT_EXACT(long)";
        String twoQuery = "FROM types | STATS BY long | STATS u = COUNT(long)";

        LogicalPlan cdeSubst = new TestSubstitutionOnlyOptimizer().optimize(typesAnalyzer().query(cdeQuery));
        LogicalPlan twoSubst = new TestSubstitutionOnlyOptimizer().optimize(typesAnalyzer().query(twoQuery));
        assertSameShape("substitution-only", cdeSubst, twoSubst);

        LogicalPlan cdeFull = logicalOptimizer.optimize(typesAnalyzer().query(cdeQuery));
        LogicalPlan twoFull = logicalOptimizer.optimize(typesAnalyzer().query(twoQuery));
        assertSameShape("full optimizer", cdeFull, twoFull);
    }

    public void testRewrittenPlanPreservesEvalAndRenameWiring() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        String query =
            "FROM types | EVAL x = long + 1 | RENAME x AS y | STATS u = COUNT_DISTINCT_EXACT(y) | RENAME u AS v | EVAL w = v + 10";
        LogicalPlan analyzed = typesAnalyzer().query(query);
        Attribute expectedV = analyzed.output().get(0);
        Attribute expectedW = analyzed.output().get(1);

        LogicalPlan subst = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
        assertFalse("substitution-only should rewrite CDE:\n" + subst, hasCdeAggregate(subst));
        assertThat("substitution-only output[0] id", subst.output().get(0).id(), equalTo(expectedV.id()));
        assertThat("substitution-only output[1] id", subst.output().get(1).id(), equalTo(expectedW.id()));
        assertTrue(
            "expected Project renaming u AS v:\n" + subst,
            subst.anyMatch(
                node -> node instanceof Project p
                    && p.projections().stream().anyMatch(e -> e instanceof Alias a && a.id().equals(expectedV.id()) && a.name().equals("v"))
            )
        );
        assertTrue(
            "expected Project renaming x AS y:\n" + subst,
            subst.anyMatch(
                node -> node instanceof Project p
                    && p.projections()
                        .stream()
                        .anyMatch(
                            e -> e instanceof Alias a
                                && a.name().equals("y")
                                && a.child() instanceof Attribute src
                                && src.name().equals("x")
                        )
            )
        );
        assertTrue(
            "expected downstream Eval referencing v:\n" + subst,
            subst.anyMatch(
                node -> node instanceof Eval e
                    && e.fields()
                        .stream()
                        .anyMatch(
                            f -> f.name().equals("w") && f.anyMatch(expr -> expr instanceof Attribute a && a.id().equals(expectedV.id()))
                        )
            )
        );

        LogicalPlan full = logicalOptimizer.optimize(analyzed);
        assertFalse("full optimizer should rewrite CDE:\n" + full, hasCdeAggregate(full));
        assertThat("full optimizer output[0] id", full.output().get(0).id(), equalTo(expectedV.id()));
        assertThat("full optimizer output[1] id", full.output().get(1).id(), equalTo(expectedW.id()));
        assertThat("full optimizer output[0] name", full.output().get(0).name(), equalTo("v"));
        assertThat("full optimizer output[1] name", full.output().get(1).name(), equalTo("w"));
        assertTrue(
            "expected full optimizer downstream Eval referencing v:\n" + full,
            full.anyMatch(
                node -> node instanceof Eval e
                    && e.fields()
                        .stream()
                        .anyMatch(
                            f -> f.name().equals("w") && f.anyMatch(expr -> expr instanceof Attribute a && a.id().equals(expectedV.id()))
                        )
            )
        );
    }

    public void testRewritesExpressionInput() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        String query = "FROM test | STATS u = COUNT_DISTINCT_EXACT(emp_no + 1)";
        LogicalPlan analyzed = defaultAnalyzer().query(query);
        Attribute expectedOutput = analyzed.output().get(0);

        LogicalPlan optimized = new TestSubstitutionOnlyOptimizer().optimize(analyzed);
        assertRewrittenPlan("expression input", optimized, expectedOutput);

        boolean hasEvalBelowDedup = optimized.anyMatch(
            node -> node instanceof Aggregate agg
                && agg.groupings().size() == 1
                && agg.aggregates().size() == 1
                && agg.child() instanceof Eval
        );
        assertTrue("Expected Eval(key = expr) directly below dedup Aggregate:\n" + optimized, hasEvalBelowDedup);
    }

    public void testDirectRuleExtractsNonAttributeExpressionBelowDedupAggregate() {
        Source source = Source.EMPTY;
        FieldAttribute empNo = fieldAttr("emp_no", DataType.INTEGER);
        LocalRelation relation = new LocalRelation(source, List.of(empNo), EmptyLocalSupplier.EMPTY);

        Add addExpr = new Add(source, empNo, new Literal(source, 1, DataType.INTEGER), null);
        CountDistinctExact cde = new CountDistinctExact(source, addExpr, Literal.TRUE, AggregateFunction.NO_WINDOW);
        Alias cdeAlias = new Alias(source, "u", cde, new NameId());
        Aggregate agg = new Aggregate(source, relation, List.of(), List.of(cdeAlias));

        LogicalPlan rewritten = new RewriteUngroupedCountDistinctExact().rule(agg);
        assertRewrittenPlan("direct rule non-attribute expr", rewritten, cdeAlias.toAttribute());

        assertTrue(
            "Expected Eval(key = emp_no + 1) directly below dedup Aggregate:\n" + rewritten,
            rewritten.anyMatch(
                node -> node instanceof Aggregate inner
                    && inner.groupings().size() == 1
                    && inner.aggregates().size() == 1
                    && inner.child() instanceof Eval e
                    && e.fields().size() == 1
                    && e.fields().get(0).child() instanceof Add
            )
        );
    }

    public void testFilteredNotRewritten() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS u = COUNT_DISTINCT_EXACT(emp_no) WHERE salary > 50000"));
        assertNotRewrittenFullOptimizer(defaultAnalyzer().query("FROM test | STATS u = COUNT_DISTINCT_EXACT(emp_no) WHERE salary > 50000"));
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS u = COUNT_DISTINCT_EXACT(10 / emp_no) WHERE emp_no != 0"));
        assertNotRewrittenFullOptimizer(
            defaultAnalyzer().query("FROM test | STATS u = COUNT_DISTINCT_EXACT(10 / emp_no) WHERE emp_no != 0")
        );
    }

    public void testWindowedNotRewrittenDirectRule() {
        Source source = Source.EMPTY;
        FieldAttribute empNo = fieldAttr("emp_no", DataType.INTEGER);
        LocalRelation relation = new LocalRelation(source, List.of(empNo), EmptyLocalSupplier.EMPTY);
        CountDistinctExact cde = new CountDistinctExact(source, empNo, Literal.TRUE, new Literal(source, 10L, DataType.LONG));
        Aggregate agg = new Aggregate(source, relation, List.of(), List.of(new Alias(source, "u", cde, new NameId())));

        LogicalPlan result = new RewriteUngroupedCountDistinctExact().rule(agg);
        assertSame("Expected windowed CDE not to be rewritten", agg, result);
    }

    public void testFoldableLiteralSkippedForSurrogate() {
        Source source = Source.EMPTY;
        FieldAttribute empNo = fieldAttr("emp_no", DataType.INTEGER);
        LocalRelation relation = new LocalRelation(source, List.of(empNo), EmptyLocalSupplier.EMPTY);
        CountDistinctExact cde = new CountDistinctExact(
            source,
            new Literal(source, 1L, DataType.LONG),
            Literal.TRUE,
            AggregateFunction.NO_WINDOW
        );
        Aggregate agg = new Aggregate(source, relation, List.of(), List.of(new Alias(source, "u", cde, new NameId())));

        LogicalPlan result = new RewriteUngroupedCountDistinctExact().rule(agg);
        assertSame("Expected foldable literal CDE to be skipped for surrogate()", agg, result);
    }

    public void testGroupedNotRewritten() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS u = COUNT_DISTINCT_EXACT(emp_no) BY first_name"));
    }

    public void testSiblingAggregateNotRewritten() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        assertNotRewritten(defaultAnalyzer().query("FROM test | STATS c = COUNT(*), u = COUNT_DISTINCT_EXACT(emp_no)"));
    }

    public void testInlineStatsNotRewritten() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        assertNotRewritten(defaultAnalyzer().query("FROM test | INLINE STATS u = COUNT_DISTINCT_EXACT(emp_no)"));
        assertNotRewrittenFullOptimizer(defaultAnalyzer().query("FROM test | INLINE STATS u = COUNT_DISTINCT_EXACT(emp_no)"));
        assertNotRewritten(defaultAnalyzer().query("FROM test | INLINE STATS u = COUNT_DISTINCT_EXACT(salary + 1)"));
        assertNotRewrittenFullOptimizer(defaultAnalyzer().query("FROM test | INLINE STATS u = COUNT_DISTINCT_EXACT(salary + 1)"));
    }

    public void testDoubleAndNonWhitelistedTypesNotRewritten() {
        assumeTrue("COUNT_DISTINCT_EXACT is snapshot-only", Build.current().isSnapshot());
        assertNotRewritten(typesAnalyzer().query("FROM types | STATS u = COUNT_DISTINCT_EXACT(double)"));
        assertNotRewritten(typesAnalyzer().query("FROM types | STATS u = COUNT_DISTINCT_EXACT(text)"));

        for (DataType disallowed : List.of(
            DataType.DOUBLE,
            DataType.TEXT,
            DataType.FLATTENED,
            DataType.GEOHASH,
            DataType.GEOTILE,
            DataType.GEOHEX,
            DataType.GEO_POINT,
            DataType.NULL
        )) {
            Source source = Source.EMPTY;
            FieldAttribute field = fieldAttr("x", disallowed);
            LocalRelation relation = new LocalRelation(source, List.of(field), EmptyLocalSupplier.EMPTY);
            CountDistinctExact cde = new CountDistinctExact(source, field, Literal.TRUE, AggregateFunction.NO_WINDOW);
            Aggregate agg = new Aggregate(source, relation, List.of(), List.of(new Alias(source, "u", cde, new NameId())));

            LogicalPlan result = new RewriteUngroupedCountDistinctExact().rule(agg);
            assertSame("Expected type [" + disallowed + "] not to be rewritten", agg, result);
        }
    }

    private void assertNotRewritten(LogicalPlan analyzed) {
        LogicalPlan optimized = new TestSubstitutionOnlyOptimizer(TransportVersion.current()).optimize(analyzed);
        assertTrue("Expected CountDistinctExact aggregate to remain:\n" + optimized, hasCdeAggregate(optimized));
    }

    private void assertNotRewrittenFullOptimizer(LogicalPlan analyzed) {
        LogicalPlan optimized = new LogicalPlanOptimizer(unboundLogicalOptimizerContext(TransportVersion.current())).optimize(analyzed);
        assertTrue("Expected CountDistinctExact aggregate to remain under full optimizer:\n" + optimized, hasCdeAggregate(optimized));
    }

    private static void assertSameShape(String label, LogicalPlan actual, LogicalPlan expected) {
        Map<NameId, NameId> actualToExpectedIds = new HashMap<>();
        Map<NameId, NameId> expectedToActualIds = new HashMap<>();
        assertSameShape(label, actual, expected, actualToExpectedIds, expectedToActualIds);
    }

    private static void assertSameShape(
        String label,
        LogicalPlan actual,
        LogicalPlan expected,
        Map<NameId, NameId> actualToExpectedIds,
        Map<NameId, NameId> expectedToActualIds
    ) {
        for (int i = 0; i < actual.children().size(); i++) {
            assertSameShape(
                label + "[" + i + "]",
                actual.children().get(i),
                expected.children().get(i),
                actualToExpectedIds,
                expectedToActualIds
            );
        }
        assertThat(label + ": node class", actual.getClass(), equalTo(expected.getClass()));
        assertThat(label + ": child count", actual.children().size(), equalTo(expected.children().size()));
        assertThat(label + ": output size", actual.output().size(), equalTo(expected.output().size()));
        for (int i = 0; i < actual.output().size(); i++) {
            Attribute actOut = actual.output().get(i);
            Attribute expOut = expected.output().get(i);
            assertThat(label + ": output[" + i + "] type", actOut.dataType(), equalTo(expOut.dataType()));
            assertThat(label + ": output[" + i + "] nullability", actOut.nullable(), equalTo(expOut.nullable()));
            bindOrAssertId(label + ": output[" + i + "] id", actOut.id(), expOut.id(), actualToExpectedIds, expectedToActualIds);
        }
        if (actual instanceof Aggregate actualAgg && expected instanceof Aggregate expectedAgg) {
            assertThat(label + ": groupings size", actualAgg.groupings().size(), equalTo(expectedAgg.groupings().size()));
            for (int i = 0; i < actualAgg.groupings().size(); i++) {
                assertSameExprWiring(
                    label + ": grouping[" + i + "]",
                    actualAgg.groupings().get(i),
                    expectedAgg.groupings().get(i),
                    actualToExpectedIds,
                    expectedToActualIds
                );
            }
            assertThat(label + ": aggregates size", actualAgg.aggregates().size(), equalTo(expectedAgg.aggregates().size()));
            for (int i = 0; i < actualAgg.aggregates().size(); i++) {
                assertSameExprWiring(
                    label + ": agg[" + i + "]",
                    actualAgg.aggregates().get(i),
                    expectedAgg.aggregates().get(i),
                    actualToExpectedIds,
                    expectedToActualIds
                );
            }
        } else if (actual instanceof Filter actualFilter && expected instanceof Filter expectedFilter) {
            assertSameExprWiring(
                label + ": filter condition",
                actualFilter.condition(),
                expectedFilter.condition(),
                actualToExpectedIds,
                expectedToActualIds
            );
        }
    }

    private static void assertSameExprWiring(
        String label,
        Expression actual,
        Expression expected,
        Map<NameId, NameId> actualToExpectedIds,
        Map<NameId, NameId> expectedToActualIds
    ) {
        assertThat(label + ": expr class", actual.getClass(), equalTo(expected.getClass()));
        assertThat(label + ": expr child count", actual.children().size(), equalTo(expected.children().size()));
        if (actual instanceof Attribute actAttr && expected instanceof Attribute expAttr) {
            assertThat(label + ": attr type", actAttr.dataType(), equalTo(expAttr.dataType()));
            bindOrAssertId(label + ": attr id", actAttr.id(), expAttr.id(), actualToExpectedIds, expectedToActualIds);
        } else if (actual instanceof Alias actAlias && expected instanceof Alias expAlias) {
            bindOrAssertId(label + ": alias id", actAlias.id(), expAlias.id(), actualToExpectedIds, expectedToActualIds);
        }
        for (int i = 0; i < actual.children().size(); i++) {
            assertSameExprWiring(
                label + ".arg[" + i + "]",
                actual.children().get(i),
                expected.children().get(i),
                actualToExpectedIds,
                expectedToActualIds
            );
        }
    }

    private static void bindOrAssertId(
        String label,
        NameId actualId,
        NameId expectedId,
        Map<NameId, NameId> actualToExpectedIds,
        Map<NameId, NameId> expectedToActualIds
    ) {
        NameId existingExpected = actualToExpectedIds.putIfAbsent(actualId, expectedId);
        if (existingExpected != null) {
            assertThat(label + " actual->expected mismatch", existingExpected, equalTo(expectedId));
        }
        NameId existingActual = expectedToActualIds.putIfAbsent(expectedId, actualId);
        if (existingActual != null) {
            assertThat(label + " expected->actual mismatch", existingActual, equalTo(actualId));
        }
    }

    private static void assertRewrittenPlan(String label, LogicalPlan plan, Attribute expectedOutput) {
        assertFalse(label + ": expected CountDistinctExact to be rewritten:\n" + plan, hasCdeAggregate(plan));
        assertThat(label + ": output size", plan.output(), hasSize(1));
        Attribute actualOutput = plan.output().get(0);
        assertThat(label + ": output name", actualOutput.name(), equalTo(expectedOutput.name()));
        assertThat(label + ": output id", actualOutput.id(), equalTo(expectedOutput.id()));
        assertThat(label + ": output type", actualOutput.dataType(), equalTo(DataType.LONG));
        assertThat(label + ": output nullability", actualOutput.nullable(), equalTo(Nullability.FALSE));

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
            label + ": expected outer ungrouped Aggregate with COUNT(key):\n" + plan,
            plan.anyMatch(
                node -> node instanceof Aggregate agg
                    && agg.groupings().isEmpty()
                    && agg.aggregates().size() == 1
                    && agg.aggregates().get(0) instanceof Alias a
                    && a.child() instanceof Count
            )
        );
        assertFalse(
            label + ": expected no IsNotNull filter (COUNT(key) skips the null group):\n" + plan,
            plan.anyMatch(node -> node instanceof Filter f && f.condition() instanceof IsNotNull)
        );
    }

    private static FieldAttribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static boolean hasCdeAggregate(LogicalPlan plan) {
        return plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(CountDistinctExact.class::isInstance)));
    }
}
