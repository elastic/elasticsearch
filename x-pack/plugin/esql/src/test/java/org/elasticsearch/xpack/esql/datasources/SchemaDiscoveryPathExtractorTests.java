/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Which relations a query asks for a schema and no rows. The set gates how much of a glob the
 * resolver must list, so a false positive bounds a listing that then reaches split discovery, and the query
 * returns a fraction of its rows and reports success; a narrower set of partition columns is the lesser
 * consequence. A false negative only costs the listing we pay today. The cases below pin that asymmetry: every shape
 * whose rows are actually consumed must stay out of the set, including when the same path is also
 * named by a branch that discards them.
 */
public class SchemaDiscoveryPathExtractorTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final String PATH = "s3://bucket/data/*.parquet";
    private static final String OTHER = "s3://bucket/other/*.parquet";

    public void testLimitZeroReadsNoRows() {
        LogicalPlan plan = new Limit(SRC, intLiteral(0), externalRelation(PATH));

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testPositiveLimitReadsRows() {
        LogicalPlan plan = new Limit(SRC, intLiteral(5), externalRelation(PATH));

        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testNoLimitReadsRows() {
        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(externalRelation(PATH)));
    }

    public void testLimitZeroAboveAFilterStillReadsNoRows() {
        // The filter changes which rows would be produced, not how many are kept: none.
        Filter filter = new Filter(SRC, externalRelation(PATH), new GreaterThan(SRC, unresolved("x"), intLiteral(1)));
        LogicalPlan plan = new Limit(SRC, intLiteral(0), filter);

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testLimitZeroAboveProjectionStillReadsNoRows() {
        Keep keep = new Keep(SRC, externalRelation(PATH), List.of(unresolved("a")));
        LogicalPlan plan = new Limit(SRC, intLiteral(0), keep);

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testDescribeReadsNoRows() {
        LogicalPlan plan = new Describe(SRC, externalRelation(PATH));

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testAggregateUnderDescribeReadsNoRows() {
        // Unlike LIMIT 0, DESCRIBE replaces its whole input during analysis, so the aggregate below it never runs.
        Aggregate aggregate = new Aggregate(SRC, externalRelation(PATH), List.of(), List.<NamedExpression>of());
        LogicalPlan plan = new Describe(SRC, aggregate);

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testAggregateUnderLimitZeroReadsNoRows() {
        // SkipQueryOnLimitZero replaces the entire Limit(0) subtree (including the aggregate) with an empty plan.
        Aggregate aggregate = new Aggregate(SRC, externalRelation(PATH), List.of(), List.<NamedExpression>of());
        LogicalPlan plan = new Limit(SRC, intLiteral(0), aggregate);

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testInlineStatsUnderLimitZeroReadsNoRows() {
        // SkipQueryOnLimitZero removes the entire Limit(0) subtree including INLINESTATS.
        Aggregate aggregate = new Aggregate(SRC, externalRelation(PATH), List.of(), List.<NamedExpression>of());
        LogicalPlan plan = new Limit(SRC, intLiteral(0), new InlineStats(SRC, aggregate));

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testLimitByZeroReadsNoRows() {
        LogicalPlan plain = new LimitBy(SRC, intLiteral(0), externalRelation(PATH), List.of(unresolved("k")));
        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plain));

        Aggregate grouped = new Aggregate(SRC, externalRelation(PATH), List.of(unresolved("k")), List.<NamedExpression>of());
        LogicalPlan plan = new LimitBy(SRC, intLiteral(0), grouped, List.of(unresolved("k")));
        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testPositiveLimitByReadsRows() {
        LogicalPlan plan = new LimitBy(SRC, intLiteral(5), externalRelation(PATH), List.of(unresolved("k")));
        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testConstantFalseOrNullFilterReadsNoRows() {
        Expression nullLit = new Literal(SRC, null, DataType.NULL);
        Expression flag = unresolved("flag");
        Expression fn = new UnresolvedFunction(SRC, "f", List.of(unresolved("x")));
        List<Expression> alwaysEmpty = List.of(
            Literal.FALSE,
            nullLit,
            new Not(SRC, Literal.TRUE),
            new And(SRC, Literal.FALSE, new GreaterThan(SRC, unresolved("x"), intLiteral(1))),
            new And(SRC, new GreaterThan(SRC, unresolved("x"), intLiteral(1)), nullLit),
            new And(SRC, flag, Literal.FALSE),
            new And(SRC, Literal.FALSE, flag),
            new And(SRC, fn, Literal.FALSE),
            new And(SRC, Literal.FALSE, fn),
            new Or(SRC, nullLit, Literal.FALSE)
        );
        for (Expression condition : alwaysEmpty) {
            LogicalPlan plan = new Filter(SRC, externalRelation(PATH), condition);
            assertEquals(
                "condition " + condition + " discards all rows",
                Set.of(spec(PATH)),
                SchemaDiscoveryPathExtractor.specsReadingNoRows(plan)
            );
        }

        // Aggregate above constant-false filter is folded by PropagateEmptyRelation without reading rows.
        LogicalPlan aggOverFalse = new Aggregate(
            SRC,
            new Filter(SRC, externalRelation(PATH), Literal.FALSE),
            List.of(),
            List.<NamedExpression>of()
        );
        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(aggOverFalse));

        // Constant-false filter above aggregate discards the aggregate output via PruneFilters.
        LogicalPlan falseOverAgg = new Filter(
            SRC,
            new Aggregate(SRC, externalRelation(PATH), List.of(), List.<NamedExpression>of()),
            Literal.FALSE
        );
        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(falseOverAgg));
    }

    public void testNonEmptyFilterAndConstantEvalReadRows() {
        Expression nullLit = new Literal(SRC, null, DataType.NULL);
        Expression flag = unresolved("flag");
        Expression fn = new UnresolvedFunction(SRC, "f", List.of(unresolved("x")));
        List<Expression> mayPass = List.of(
            Literal.TRUE,
            new Not(SRC, Literal.FALSE),
            flag,
            fn,
            new Or(SRC, flag, Literal.FALSE),
            new Or(SRC, Literal.FALSE, flag),
            new Or(SRC, nullLit, new GreaterThan(SRC, unresolved("x"), intLiteral(1))),
            new GreaterThan(SRC, unresolved("x"), intLiteral(1))
        );
        for (Expression condition : mayPass) {
            LogicalPlan plan = new Filter(SRC, externalRelation(PATH), condition);
            assertEquals("condition " + condition + " may pass rows", Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
        }

        LogicalPlan evalKeep = new Keep(
            SRC,
            new Eval(SRC, externalRelation(PATH), List.of(new Alias(SRC, "x", intLiteral(1)))),
            List.of(unresolved("x"))
        );
        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(evalKeep));
    }

    public void testIntoGuardPreservesReadingDemand() {
        LogicalPlan plan = new Limit(SRC, intLiteral(0), new Into(SRC, externalRelation(PATH), "dst", IntoOptions.DEFAULT));
        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testUnionMixedBranchesKeepReadingDemand() {
        LogicalPlan union = new UnionAll(
            SRC,
            List.of(new Filter(SRC, externalRelation(PATH), Literal.FALSE), externalRelation(PATH)),
            List.of()
        );
        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(union));
    }

    public void testInnerLimitZeroReadsNoRowsRegardlessOfOuterLimit() {
        Limit inner = new Limit(SRC, intLiteral(0), externalRelation(PATH));
        LogicalPlan plan = new Limit(SRC, intLiteral(10), inner);

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    public void testPathReadByAnyBranchNeedsMoreThanSchemaDiscovery() {
        // One resolution feeds every branch, so a path whose rows one arm consumes must resolve as
        // a reading query even though the other arm discards them. This is the case that makes the
        // extractor subtract rather than union.
        Fork fork = new Fork(
            SRC,
            List.of(new Limit(SRC, intLiteral(0), externalRelation(PATH)), new Limit(SRC, intLiteral(5), externalRelation(PATH))),
            List.of()
        );

        assertEquals("a path read by one arm is not schema discovery", Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(fork));
    }

    public void testEachPathDecidedIndependently() {
        Fork fork = new Fork(
            SRC,
            List.of(new Limit(SRC, intLiteral(0), externalRelation(PATH)), new Limit(SRC, intLiteral(5), externalRelation(OTHER))),
            List.of()
        );

        assertEquals(Set.of(spec(PATH)), SchemaDiscoveryPathExtractor.specsReadingNoRows(fork));
    }

    public void testNonLiteralPathIsOmittedRatherThanThrowing() {
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(SRC, unresolved("p"), Map.of());
        LogicalPlan plan = new Limit(SRC, intLiteral(0), relation);

        assertEquals(Set.of(), SchemaDiscoveryPathExtractor.specsReadingNoRows(plan));
    }

    /** The spec the relations above denote: they all carry an empty config. */
    private static ExternalSourceSpec spec(String path) {
        return new ExternalSourceSpec(path, Map.of());
    }

    private static UnresolvedExternalRelation externalRelation(String path) {
        return new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, path), Map.of());
    }

    private static UnresolvedAttribute unresolved(String name) {
        return new UnresolvedAttribute(SRC, name);
    }

    /**
     * A zero of any other numeric type is a limit {@code SkipQueryOnLimitZero} does not remove, so treating it as
     * schema discovery would leave a plan that survives to execution reading its rows from a bounded listing.
     */
    public void testNonIntegerZeroNeedsMoreThanSchemaDiscovery() {
        for (DataType type : List.of(DataType.LONG, DataType.DOUBLE)) {
            Expression zero = new Literal(SRC, type == DataType.LONG ? (Object) 0L : (Object) 0.0d, type);
            LogicalPlan plan = new Limit(SRC, zero, externalRelation(PATH));

            assertEquals(
                "a " + type + " zero must resolve as a reading query",
                Set.of(),
                SchemaDiscoveryPathExtractor.specsReadingNoRows(plan)
            );
        }
    }

    private static Expression intLiteral(int value) {
        return new Literal(SRC, value, DataType.INTEGER);
    }
}
