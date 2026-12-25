/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.Build;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

/**
 * Unit tests for {@link ExternalStatsRequirementExtractor}. The detector marks a path only when an
 * <b>ungrouped</b> aggregate is an ancestor of its {@link UnresolvedExternalRelation} and no
 * {@link Filter}, {@link Limit}, or {@link Sample} sits on that path. {@code KEEP} (and other
 * projection-like nodes) stay non-blocking. Every other shape (grouped {@code STATS ... BY},
 * {@code INLINESTATS}, {@code LIMIT}-only, {@code SELECT *}, {@code WHERE}-only, filtered COUNT)
 * leaves the path absent so the resolver defers its per-file footer reads.
 */
public class ExternalStatsRequirementExtractorTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final String PATH = "s3://bucket/data/*.parquet";
    private static final EsqlParser PARSER = new EsqlParser(new EsqlConfig(TEST_FUNCTION_REGISTRY));

    public void testUngroupedStatsRequiresEagerStats() {
        // ungrouped STATS COUNT(*) -> path present
        LogicalPlan plan = ungroupedAggregate(externalRelation(PATH));

        Set<ExternalSourceSpec> paths = ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan);
        assertEquals(Set.of(spec(PATH)), paths);
    }

    public void testFilterBetweenStatsAndRelationDoesNotRequireEagerStats() {
        // ... | WHERE x > 5 | STATS COUNT(*) — skip-discovery cannot fire; do not harvest every footer
        LogicalPlan filter = new Filter(SRC, externalRelation(PATH), new GreaterThan(SRC, unresolved("x"), intLiteral(5)));
        LogicalPlan plan = ungroupedAggregate(filter);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testLimitBetweenStatsAndRelationDoesNotRequireEagerStats() {
        // ... | LIMIT 10 | STATS COUNT(*)
        LogicalPlan limit = new Limit(SRC, intLiteral(10), externalRelation(PATH));
        LogicalPlan plan = ungroupedAggregate(limit);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testSampleBetweenStatsAndRelationDoesNotRequireEagerStats() {
        // ... | SAMPLE 0.1 | STATS COUNT(*)
        LogicalPlan sample = new Sample(SRC, new Literal(SRC, 0.1d, DataType.DOUBLE), externalRelation(PATH));
        LogicalPlan plan = ungroupedAggregate(sample);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testFilterAndLimitBetweenStatsAndRelationDoesNotRequireEagerStats() {
        // ... | WHERE x > 5 | LIMIT 10 | STATS COUNT(*) — the VPC hive-WHERE waste case
        LogicalPlan relation = externalRelation(PATH);
        LogicalPlan filter = new Filter(SRC, relation, new GreaterThan(SRC, unresolved("x"), intLiteral(5)));
        LogicalPlan limit = new Limit(SRC, intLiteral(10), filter);
        LogicalPlan plan = ungroupedAggregate(limit);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testKeepBetweenStatsAndRelationStillRequiresEagerStats() {
        // ... | KEEP x | STATS COUNT(*) — KEEP is non-blocking (PruneColumns strips unused KEEP)
        LogicalPlan keep = new Keep(SRC, externalRelation(PATH), List.of(unresolved("x")));
        LogicalPlan plan = ungroupedAggregate(keep);

        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testUngroupedStatsBelowOtherNodesStillRequiresEagerStats() {
        // STATS COUNT(*) | LIMIT 5 — the ungrouped aggregate is not the plan root. The
        // ancestor-anywhere walk still propagates the flag down to the relation. This mirrors what
        // optimization can produce: nodes above the aggregate are irrelevant to detection, only the
        // aggregate-to-relation ancestry matters, and that ancestry is preserved across the
        // prune/pushdown rules that reshape the plan between parsing and the physical fast path.
        LogicalPlan agg = ungroupedAggregate(externalRelation(PATH));
        LogicalPlan plan = new Limit(SRC, intLiteral(5), agg);

        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testGroupedStatsDoesNotRequireEagerStats() {
        // STATS COUNT(*) BY g -> grouped aggregate, path absent
        LogicalPlan plan = new Aggregate(SRC, externalRelation(PATH), List.of(unresolved("g")), List.<NamedExpression>of());

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testInlineStatsDoesNotRequireEagerStats() {
        // INLINESTATS embeds an (ungrouped) aggregate as its child, but produces an InlineJoin that
        // never reaches the ungrouped-aggregate metadata fast path, so the path must stay deferred.
        Aggregate embedded = ungroupedAggregate(externalRelation(PATH));
        LogicalPlan plan = new InlineStats(SRC, embedded);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testLimitOnlyDoesNotRequireEagerStats() {
        LogicalPlan plan = new Limit(SRC, intLiteral(10), externalRelation(PATH));

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testSelectStarDoesNotRequireEagerStats() {
        // A bare relation (SELECT *) has no aggregate ancestor.
        LogicalPlan plan = externalRelation(PATH);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testWhereOnlyDoesNotRequireEagerStats() {
        LogicalPlan plan = new Filter(SRC, externalRelation(PATH), new GreaterThan(SRC, unresolved("salary"), intLiteral(100)));

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testMixedBranchesUnionMarksPathEager() {
        // Same path under an ungrouped aggregate in one FORK arm and under LIMIT in another: the
        // union marks it eager because the single resolution feeds both branches.
        LogicalPlan aggBranch = ungroupedAggregate(externalRelation(PATH));
        LogicalPlan limitBranch = new Limit(SRC, intLiteral(10), externalRelation(PATH));
        LogicalPlan plan = new Fork(SRC, List.of(aggBranch, limitBranch), List.of());

        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testForkBareStatsArmKeepsPathEagerDespiteFilteredArm() {
        // Bare ungrouped STATS in one arm, filtered COUNT in the other: union stays eager.
        LogicalPlan bare = ungroupedAggregate(externalRelation(PATH));
        LogicalPlan filtered = ungroupedAggregate(
            new Filter(SRC, externalRelation(PATH), new GreaterThan(SRC, unresolved("x"), intLiteral(5)))
        );
        LogicalPlan plan = new Fork(SRC, List.of(bare, filtered), List.of());

        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testForkAllFilteredArmsStayDeferred() {
        LogicalPlan filtered = ungroupedAggregate(
            new Filter(SRC, externalRelation(PATH), new GreaterThan(SRC, unresolved("x"), intLiteral(5)))
        );
        LogicalPlan limited = ungroupedAggregate(new Limit(SRC, intLiteral(10), externalRelation(PATH)));
        LogicalPlan plan = new Fork(SRC, List.of(filtered, limited), List.of());

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testDistinctPathsTrackedIndependently() {
        String aggPath = "s3://bucket/agg/*.parquet";
        String limitPath = "s3://bucket/limit/*.parquet";
        LogicalPlan aggBranch = ungroupedAggregate(externalRelation(aggPath));
        LogicalPlan limitBranch = new Limit(SRC, intLiteral(10), externalRelation(limitPath));
        LogicalPlan plan = new Fork(SRC, List.of(aggBranch, limitBranch), List.of());

        // Only the path under the ungrouped aggregate is marked eager.
        assertEquals(Set.of(spec(aggPath)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testNonLiteralTablePathIsSkipped() {
        // Detection never throws on a non-literal tablePath; the path is simply not keyed (resolver
        // stays eager by legacy default for paths it cannot match).
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(SRC, unresolved("?param"), Map.of());
        LogicalPlan plan = ungroupedAggregate(relation);

        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
    }

    public void testZeroDiscoveryShapesSuppressEagerStats() {
        LogicalPlan agg = ungroupedAggregate(externalRelation(PATH));
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(new Limit(SRC, intLiteral(0), agg)).isEmpty());
        assertTrue(
            ExternalStatsRequirementExtractor.specsRequiringEagerStats(new LimitBy(SRC, intLiteral(0), agg, List.of(unresolved("k"))))
                .isEmpty()
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(new Describe(SRC, agg)).isEmpty());
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(new Filter(SRC, agg, Literal.FALSE)).isEmpty());
        assertTrue(
            ExternalStatsRequirementExtractor.specsRequiringEagerStats(
                ungroupedAggregate(new Filter(SRC, externalRelation(PATH), Literal.FALSE))
            ).isEmpty()
        );
        assertTrue(
            ExternalStatsRequirementExtractor.specsRequiringEagerStats(
                ungroupedAggregate(
                    new Filter(SRC, externalRelation(PATH), new And(SRC, new Literal(SRC, null, DataType.NULL), unresolved("flag")))
                )
            ).isEmpty()
        );
        Expression fn = new UnresolvedFunction(SRC, "f", List.of(unresolved("x")));
        for (Expression cond : List.of(
            new And(SRC, unresolved("flag"), Literal.FALSE),
            new And(SRC, Literal.FALSE, unresolved("flag")),
            new And(SRC, fn, Literal.FALSE),
            new And(SRC, Literal.FALSE, fn)
        )) {
            assertTrue(
                ExternalStatsRequirementExtractor.specsRequiringEagerStats(
                    ungroupedAggregate(new Filter(SRC, externalRelation(PATH), cond))
                ).isEmpty()
            );
        }
    }

    public void testLiteralOnlyUngroupedStatsDoesNotRequireEagerStats() {
        NamedExpression literalOnly = new Alias(SRC, "x", intLiteral(1));
        LogicalPlan plan = new Aggregate(SRC, externalRelation(PATH), List.of(), List.of(literalOnly));
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(plan).isEmpty());
    }

    public void testUnresolvedAggregateFunctionRequiresEagerStats() {
        NamedExpression count = new Alias(SRC, "c", new UnresolvedFunction(SRC, "COUNT", List.of()));
        LogicalPlan plan = new Aggregate(SRC, externalRelation(PATH), List.of(), List.of(count));
        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testServableUnresolvedAggregatesRequireEagerStats() {
        assumeTrue("EXTERNAL requires snapshot builds", Build.current().isSnapshot());
        List<String> eagerQueries = List.of(
            "EXTERNAL \"" + PATH + "\" | STATS COUNT(*)",
            "EXTERNAL \"" + PATH + "\" | STATS COUNT()",
            "EXTERNAL \"" + PATH + "\" | STATS COUNT(1)",
            "EXTERNAL \"" + PATH + "\" | STATS c = count(UserID), lo = min(UserID), hi = MAX(UserID)",
            "EXTERNAL \"" + PATH + "\" | RENAME uid AS UserID | STATS lo = MIN(UserID), hi = MAX(UserID)",
            "EXTERNAL \"" + PATH + "\" | STATS r = MAX(a) - MIN(a)",
            "EXTERNAL \"" + PATH + "\" | STATS r = COUNT(*) + 1",
            "EXTERNAL \"" + PATH + "\" | STATS r = ROUND(MAX(a))",
            "EXTERNAL \"" + PATH + "\" | STATS r = COALESCE(MAX(a), 0)",
            "EXTERNAL \"" + PATH + "\" | STATS r = COUNT(*) / 2.0, s = 1"
        );
        for (String query : eagerQueries) {
            LogicalPlan plan = parse(query);
            assertEquals(
                "expected eager stats for: " + query,
                Set.of(spec(PATH)),
                ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan)
            );
        }
    }

    public void testUnservableUnresolvedAggregatesDoNotRequireEagerStats() {
        assumeTrue("EXTERNAL requires snapshot builds", Build.current().isSnapshot());
        List<String> deferredQueries = List.of(
            "EXTERNAL \"" + PATH + "\" | STATS a = AVG(TO_DOUBLE(UserID))",
            "EXTERNAL \"" + PATH + "\" | STATS a = AVG(x) + 1",
            "EXTERNAL \"" + PATH + "\" | STATS s = SUM(UserID)",
            "EXTERNAL \"" + PATH + "\" | STATS cd = COUNT_DISTINCT(UserID)",
            "EXTERNAL \"" + PATH + "\" | STATS c = COUNT(TO_LONG(x))",
            "EXTERNAL \"" + PATH + "\" | STATS c = COUNT(x IN (1, 2))",
            "EXTERNAL \"" + PATH + "\" | STATS m = MIN(TO_DOUBLE(x))",
            "EXTERNAL \"" + PATH + "\" | STATS m = MAX(x + 1)",
            "EXTERNAL \"" + PATH + "\" | STATS c = COUNT(*) WHERE x > 5",
            "EXTERNAL \"" + PATH + "\" | STATS c = COUNT(*), a = AVG(TO_DOUBLE(UserID))",
            "EXTERNAL \"" + PATH + "\" | STATS r = MAX(a) - AVG(b)",
            "EXTERNAL \"" + PATH + "\" | STATS r = COUNT(*) + x",
            "EXTERNAL \"" + PATH + "\" | STATS x = 1 + 2",
            "EXTERNAL \"" + PATH + "\" | STATS r = VALUES(a)"
        );
        for (String query : deferredQueries) {
            LogicalPlan plan = parse(query);
            assertTrue("expected deferred stats for: " + query, ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
        }

        // Also cover filtered COUNT wrapped inside outer arithmetic directly (parser rejects parentheses around WHERE).
        Expression countStar = new UnresolvedFunction(SRC, "COUNT", List.of(Literal.keyword(SRC, "*")));
        Expression filterCond = new GreaterThan(SRC, unresolved("x"), intLiteral(5));
        LogicalPlan filteredWrapped = new Aggregate(
            SRC,
            externalRelation(PATH),
            List.of(),
            List.of(
                new Alias(
                    SRC,
                    "c_plus_one",
                    new UnresolvedFunction(SRC, "+", List.of(new FilteredExpression(SRC, countStar, filterCond), intLiteral(1)))
                )
            )
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(filteredWrapped).isEmpty());

        // Multi-arg COUNT is not servable.
        LogicalPlan twoArgCount = new Aggregate(
            SRC,
            externalRelation(PATH),
            List.of(),
            List.of(new Alias(SRC, "c_two", new UnresolvedFunction(SRC, "COUNT", List.of(unresolved("x"), unresolved("y")))))
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(twoArgCount).isEmpty());

        // MIN of a literal is not servable.
        LogicalPlan minLit = new Aggregate(
            SRC,
            externalRelation(PATH),
            List.of(),
            List.of(new Alias(SRC, "min_lit", new UnresolvedFunction(SRC, "MIN", List.of(intLiteral(1)))))
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringEagerStats(minLit).isEmpty());
    }

    public void testResolvedAggregatesMatchServabilityRules() {
        Expression filterCond = new GreaterThan(SRC, unresolved("x"), intLiteral(5));
        Expression toDouble = new UnresolvedFunction(SRC, "TO_DOUBLE", List.of(unresolved("x")));

        LogicalPlan servable = new Aggregate(
            SRC,
            externalRelation(PATH),
            List.of(),
            List.of(
                new Alias(SRC, "c_star", new Count(SRC, Literal.keyword(SRC, "*"))),
                new Alias(SRC, "c_col", new Count(SRC, unresolved("x"))),
                new Alias(SRC, "min_col", new Min(SRC, unresolved("x"), false)),
                new Alias(SRC, "max_col", new Max(SRC, unresolved("x"), false))
            )
        );
        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(servable));

        for (NamedExpression agg : List.of(
            new Alias(SRC, "c_filt", new Count(SRC, unresolved("x"), filterCond, AggregateFunction.NO_WINDOW)),
            new Alias(SRC, "min_filt", new Min(SRC, unresolved("x"), filterCond, AggregateFunction.NO_WINDOW)),
            new Alias(SRC, "max_filt", new Max(SRC, unresolved("x"), filterCond, AggregateFunction.NO_WINDOW)),
            new Alias(SRC, "c_expr", new Count(SRC, toDouble)),
            new Alias(SRC, "min_expr", new Min(SRC, toDouble, false)),
            new Alias(SRC, "max_expr", new Max(SRC, toDouble, false))
        )) {
            LogicalPlan plan = new Aggregate(SRC, externalRelation(PATH), List.of(), List.of(agg));
            assertTrue("expected deferred stats for " + agg, ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty());
        }
    }

    public void testForkWithLimitZeroAndUngroupedStatsStaysEager() {
        LogicalPlan discarded = new Limit(SRC, intLiteral(0), ungroupedAggregate(externalRelation(PATH)));
        LogicalPlan live = ungroupedAggregate(externalRelation(PATH));
        LogicalPlan plan = new Fork(SRC, List.of(discarded, live), List.of());
        assertEquals(Set.of(spec(PATH)), ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan));
    }

    public void testUnservableUngroupedAggregatesKeepUnboundedListing() {
        Expression filterCond = new GreaterThan(SRC, unresolved("x"), intLiteral(5));
        for (NamedExpression agg : List.of(
            new Alias(SRC, "s", new UnresolvedFunction(SRC, "SUM", List.of(unresolved("x")))),
            new Alias(SRC, "a", new UnresolvedFunction(SRC, "AVG", List.of(unresolved("x")))),
            new Alias(
                SRC,
                "c_filt",
                new FilteredExpression(SRC, new UnresolvedFunction(SRC, "COUNT", List.of(Literal.keyword(SRC, "*"))), filterCond)
            ),
            new Alias(
                SRC,
                "c_plus_x",
                new UnresolvedFunction(
                    SRC,
                    "+",
                    List.of(new UnresolvedFunction(SRC, "COUNT", List.of(Literal.keyword(SRC, "*"))), unresolved("x"))
                )
            )
        )) {
            LogicalPlan plan = new Aggregate(SRC, externalRelation(PATH), List.of(), List.of(agg));
            assertTrue(
                "expected deferred eager stats for " + agg,
                ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan).isEmpty()
            );
            assertEquals(
                "expected unbounded listing for " + agg,
                Set.of(spec(PATH)),
                ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(plan)
            );
        }

        // Grouped STATS, INLINESTATS, and Filter/Limit/Sample below STATS stay out of both sets.
        LogicalPlan sumAgg = new Aggregate(
            SRC,
            externalRelation(PATH),
            List.of(unresolved("g")),
            List.of(new Alias(SRC, "s", new UnresolvedFunction(SRC, "SUM", List.of(unresolved("x")))))
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(sumAgg).isEmpty());

        LogicalPlan filteredBelow = new Aggregate(
            SRC,
            new Filter(SRC, externalRelation(PATH), filterCond),
            List.of(),
            List.of(new Alias(SRC, "s", new UnresolvedFunction(SRC, "SUM", List.of(unresolved("x")))))
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(filteredBelow).isEmpty());

        LogicalPlan limitBelow = new Aggregate(
            SRC,
            new Limit(SRC, intLiteral(10), externalRelation(PATH)),
            List.of(),
            List.of(new Alias(SRC, "s", new UnresolvedFunction(SRC, "SUM", List.of(unresolved("x")))))
        );
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(limitBelow).isEmpty());

        LogicalPlan inlineStats = new InlineStats(SRC, ungroupedAggregate(externalRelation(PATH)));
        assertTrue(ExternalStatsRequirementExtractor.specsRequiringUnboundedListing(inlineStats).isEmpty());
    }

    private static LogicalPlan parse(String query) {
        return PARSER.createStatement(query).plan();
    }

    private static Aggregate ungroupedAggregate(LogicalPlan child) {
        return new Aggregate(SRC, child, List.of(), List.<NamedExpression>of());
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

    private static Expression intLiteral(int value) {
        return new Literal(SRC, value, DataType.INTEGER);
    }
}
