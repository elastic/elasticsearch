/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.Random;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * Tests which pairs of plans {@link SameQuery} takes for the same query. A pair it misses only costs a second run, but a pair it
 * accepts wrongly gives a join the result of another query, so most of these tests are about pairs it must reject.
 * <p>
 * The plans are built by hand, so that each pair differs in exactly one thing. {@code SameQueryOptimizedPlanTests} has the plans
 * that the analyzer and the optimizer make of real queries.
 */
public class SameQueryTests extends ESTestCase {

    public void testPlanIsTheSameQueryAsItself() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan plan = new Filter(Source.EMPTY, relation(a), new IsNotNull(Source.EMPTY, a));
        assertThat(SameQuery.exceptIds(plan, plan), is(true));
    }

    /**
     * What two uses of a subquery look like: the same plan, in which every attribute has another id.
     */
    public void testAttributeIdsAreRenamed() {
        LogicalPlan first = filterOnFirstColumn();
        LogicalPlan second = filterOnFirstColumn();
        assertThat(first, not(equalTo(second)));
        assertThat(SameQuery.exceptIds(first, second), is(true));
        assertThat(SameQuery.exceptIds(second, first), is(true));
    }

    /**
     * An alias has an id of its own, which the attributes that refer to it carry.
     */
    public void testAliasIdsAreRenamed() {
        LogicalPlan first = projectedAlias("x", 1);
        LogicalPlan second = projectedAlias("x", 1);
        assertThat(first, not(equalTo(second)));
        assertThat(SameQuery.exceptIds(first, second), is(true));
    }

    public void testAliasWithAnotherNameIsRejected() {
        assertThat(SameQuery.exceptIds(projectedAlias("x", 1), projectedAlias("y", 1)), is(false));
    }

    public void testAliasOfAnotherExpressionIsRejected() {
        assertThat(SameQuery.exceptIds(projectedAlias("x", 1), projectedAlias("x", 2)), is(false));
    }

    /**
     * The same columns, of which the other one is used.
     */
    public void testReferenceToAnotherColumnIsRejected() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute b = getFieldAttribute("b", DataType.INTEGER);
        LogicalPlan onSecondColumn = new Filter(Source.EMPTY, relation(a, b), new IsNotNull(Source.EMPTY, b));
        assertThat(SameQuery.exceptIds(filterOnFirstColumn(), onSecondColumn), is(false));
    }

    /**
     * An attribute that is not one the plan below it has: its id maps to nothing that makes the plans equal.
     */
    public void testReferenceToColumnOutsideThePlanIsRejected() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute b = getFieldAttribute("b", DataType.INTEGER);
        LogicalPlan onForeignColumn = new Filter(
            Source.EMPTY,
            relation(a, b),
            new IsNotNull(Source.EMPTY, getFieldAttribute("a", DataType.INTEGER))
        );
        assertThat(SameQuery.exceptIds(filterOnFirstColumn(), onForeignColumn), is(false));
    }

    /**
     * Two columns of the candidate must not become one column of the reference. Renaming alone would make the candidate equal to
     * the reference here, though it compares two columns where the reference compares a column to itself.
     */
    public void testTwoCandidateColumnsDoNotBecomeOne() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan reference = new Filter(Source.EMPTY, relation(), new Equals(Source.EMPTY, a, a));
        LogicalPlan candidate = new Filter(
            Source.EMPTY,
            relation(),
            new Equals(Source.EMPTY, getFieldAttribute("a", DataType.INTEGER), getFieldAttribute("a", DataType.INTEGER))
        );
        assertThat(SameQuery.exceptIds(reference, candidate), is(false));
    }

    /**
     * The other direction: one column of the candidate must not stand for two columns of the reference.
     */
    public void testOneCandidateColumnDoesNotBecomeTwo() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan reference = new Filter(
            Source.EMPTY,
            relation(),
            new Equals(Source.EMPTY, getFieldAttribute("a", DataType.INTEGER), getFieldAttribute("a", DataType.INTEGER))
        );
        LogicalPlan candidate = new Filter(Source.EMPTY, relation(), new Equals(Source.EMPTY, a, a));
        assertThat(SameQuery.exceptIds(reference, candidate), is(false));
    }

    /**
     * The columns of a shared result are matched by position, so the same columns in another order are another query.
     */
    public void testOutputInAnotherOrderIsRejected() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute b = getFieldAttribute("b", DataType.INTEGER);
        FieldAttribute otherA = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute otherB = getFieldAttribute("b", DataType.INTEGER);
        LogicalPlan reference = new Project(Source.EMPTY, relation(a, b), List.of(a, b));
        assertThat(SameQuery.exceptIds(reference, new Project(Source.EMPTY, relation(otherA, otherB), List.of(otherA, otherB))), is(true));
        assertThat(SameQuery.exceptIds(reference, new Project(Source.EMPTY, relation(otherA, otherB), List.of(otherB, otherA))), is(false));
    }

    public void testColumnOfAnotherTypeIsRejected() {
        assertThat(
            SameQuery.exceptIds(relation(getFieldAttribute("a", DataType.INTEGER)), relation(getFieldAttribute("a", DataType.LONG))),
            is(false)
        );
    }

    public void testColumnOfAnotherNameIsRejected() {
        assertThat(
            SameQuery.exceptIds(relation(getFieldAttribute("a", DataType.INTEGER)), relation(getFieldAttribute("b", DataType.INTEGER))),
            is(false)
        );
    }

    public void testAnotherNumberOfColumnsIsRejected() {
        LogicalPlan one = relation(getFieldAttribute("a", DataType.INTEGER));
        LogicalPlan two = relation(getFieldAttribute("a", DataType.INTEGER), getFieldAttribute("b", DataType.INTEGER));
        assertThat(SameQuery.exceptIds(one, two), is(false));
        assertThat(SameQuery.exceptIds(two, one), is(false));
    }

    public void testSameDatasetWithDifferentAttributeIds() {
        var first = dataset("employees", getFieldAttribute("emp_no", DataType.INTEGER));
        var second = dataset("employees", getFieldAttribute("emp_no", DataType.INTEGER));
        assertThat(SameQuery.key(first), equalTo(SameQuery.key(second)));
        assertThat(SameQuery.exceptIds(first, second), is(true));
    }

    public void testAnotherDatasetNameOnTheSameFileIsRejected() {
        FieldAttribute empNo = getFieldAttribute("emp_no", DataType.INTEGER);
        assertThat(SameQuery.exceptIds(dataset("employees", empNo), dataset("staff", empNo)), is(false));
    }

    public void testSameDatasetWithDifferentPruningConditionsIsRejected() {
        FieldAttribute empNo = getFieldAttribute("emp_no", DataType.INTEGER);
        var employees = dataset("employees", empNo);
        var first = employees.withPruningConditions(List.of(new Equals(Source.EMPTY, empNo, Literal.integer(Source.EMPTY, 1))));
        var second = employees.withPruningConditions(List.of(new Equals(Source.EMPTY, empNo, Literal.integer(Source.EMPTY, 2))));
        assertThat(SameQuery.exceptIds(first, second), is(false));
    }

    /**
     * Plans with the same ids in the same order, which differ in a node or in something that is not an id.
     */
    public void testAnotherPlanOverTheSameColumnsIsRejected() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan ten = new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 10), relation(a));
        LogicalPlan twenty = new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 20), relation(a));
        assertThat(SameQuery.exceptIds(ten, twenty), is(false));
        assertThat(SameQuery.exceptIds(ten, relation(a)), is(false));
        assertThat(SameQuery.exceptIds(relation(a), ten), is(false));
    }

    /**
     * A plan that samples is found wherever the sample is, and is the same query as its copy all the same: whether two plans are
     * the same query and whether one run serves both are two questions.
     */
    public void testPlanThatSamplesDoesNotRunOnceForAll() {
        LogicalPlan plain = new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 10), relation(getFieldAttribute("a", DataType.INTEGER)));
        assertThat(SameQuery.runsOnceForAll(plain), is(true));

        LogicalPlan sampled = sampledBelowLimit();
        assertThat(SameQuery.runsOnceForAll(sampled), is(false));
        assertThat(SameQuery.exceptIds(sampled, sampledBelowLimit()), is(true));
    }

    /**
     * A plan that computes a random value gives other rows each time, as one that samples does.
     */
    public void testPlanWithNonDeterministicExpressionDoesNotRunOnceForAll() {
        Alias random = new Alias(Source.EMPTY, "r", new Random(Source.EMPTY, Literal.integer(Source.EMPTY, 10)));
        LogicalPlan plan = new Eval(Source.EMPTY, relation(getFieldAttribute("a", DataType.INTEGER)), List.of(random));
        assertThat(SameQuery.runsOnceForAll(plan), is(false));
    }

    /**
     * The key leaves out what {@link SameQuery#exceptIds} maps, so plans that are the same query have the same key.
     */
    public void testSameQueriesHaveTheSameKey() {
        assertThat(SameQuery.key(filterOnFirstColumn()), equalTo(SameQuery.key(filterOnFirstColumn())));
        assertThat(SameQuery.key(projectedAlias("x", 1)), equalTo(SameQuery.key(projectedAlias("x", 1))));
        assertThat(SameQuery.key(sampledBelowLimit()), equalTo(SameQuery.key(sampledBelowLimit())));
    }

    /**
     * The key looks at the values in a plan, so that plans that differ only in a literal, the common case of subqueries that are
     * not the same, need no full comparison.
     */
    public void testPlansThatDifferInALiteralHaveOtherKeys() {
        assertThat(SameQuery.key(projectedAlias("x", 1)), not(equalTo(SameQuery.key(projectedAlias("x", 2)))));
        assertThat(SameQuery.key(projectedAlias("x", 1)), not(equalTo(SameQuery.key(projectedAlias("y", 1)))));
    }

    private static LogicalPlan filterOnFirstColumn() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute b = getFieldAttribute("b", DataType.INTEGER);
        return new Filter(Source.EMPTY, relation(a, b), new IsNotNull(Source.EMPTY, a));
    }

    /**
     * {@code EVAL <name> = <value> | KEEP <name>} over a relation with one column.
     */
    private static LogicalPlan projectedAlias(String name, int value) {
        Alias alias = new Alias(Source.EMPTY, name, Literal.integer(Source.EMPTY, value));
        Eval eval = new Eval(Source.EMPTY, relation(getFieldAttribute("a", DataType.INTEGER)), List.of(alias));
        return new Project(Source.EMPTY, eval, List.of(alias.toAttribute()));
    }

    private static LogicalPlan sampledBelowLimit() {
        return new Limit(
            Source.EMPTY,
            Literal.integer(Source.EMPTY, 10),
            new Sample(Source.EMPTY, Literal.fromDouble(Source.EMPTY, 0.5), relation(getFieldAttribute("a", DataType.INTEGER)))
        );
    }

    private static ExternalRelation dataset(String name, Attribute empNo) {
        String path = "file:///employees.csv";
        List<Attribute> output = List.of(empNo);
        var metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "csv", path);
        return new ExternalRelation(Source.EMPTY, path, metadata, output, FileList.UNRESOLVED, Map.of(), name);
    }

    private static LocalRelation relation(Attribute... output) {
        return new LocalRelation(Source.EMPTY, List.of(output), EmptyLocalSupplier.EMPTY);
    }
}
