/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.BoundRange;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;

import java.time.Instant;
import java.time.Period;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;

public class PartitionFilterHintExtractorTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    public void testEqualsHint() {
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, unresolved("year"), intLiteral(2024)), "s3://bucket/data/*.parquet");

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        assertEquals(1, hints.size());
        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertNotNull(pathHints);
        assertEquals(1, pathHints.size());
        assertEquals("year", pathHints.get(0).columnName());
        assertEquals(Operator.EQUALS, pathHints.get(0).operator());
        assertEquals(List.of(2024), pathHints.get(0).values());
    }

    /**
     * NESTED_EXPAND repeats the parent columns unchanged, so a filter on a partition column keeps the same rows whether
     * it runs before or after it: the listing is narrowed the same way.
     */
    public void testHintPastNestedExpand() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        Expression year = new Equals(SRC, unresolved("year"), intLiteral(2024));
        Map<String, List<PartitionFilterHint>> without = PartitionFilterHintExtractor.extract(new Filter(SRC, rel, year));
        Map<String, List<PartitionFilterHint>> with = PartitionFilterHintExtractor.extract(
            new Filter(SRC, new NestedExpand(SRC, rel, unresolved("items")), year)
        );
        assertEquals(1, without.size());
        assertEquals(without, with);
    }

    /**
     * {@code items.qty} above NESTED_EXPAND is an element's value, not the {@code items.qty=3/} folder the row came from.
     * Only the conjunct on the partition column is kept.
     */
    public void testNestedExpandDropsConjunctsOnItsColumns() {
        LogicalPlan expand = new NestedExpand(SRC, externalRelation(PATH), unresolved("items"));
        for (String column : List.of("items.qty", "items")) {
            Expression condition = new And(SRC, unresolvedEquals(column, 3), unresolvedEquals("year", 2024));
            List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(new Filter(SRC, expand, condition)).get(PATH);
            assertEquals(column, List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2024))), hints);
        }
    }

    /** After {@code RENAME items AS i}, {@code NESTED_EXPAND i} adds {@code i.x}, so a conjunct on it is dropped. */
    public void testNestedExpandOfRenamedColumnDropsConjunctsOnItsColumns() {
        LogicalPlan rename = new Rename(SRC, externalRelation(PATH), List.of(new Alias(SRC, "i", unresolved("items"))));
        LogicalPlan expand = new NestedExpand(SRC, rename, unresolved("i"));
        Expression condition = new And(SRC, unresolvedEquals("i.x", 1), unresolvedEquals("year", 2024));
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(new Filter(SRC, expand, condition)).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2024))), hints);
    }

    /** Only names below the target are dropped: {@code items_total} is another column, and so is {@code order.id}. */
    public void testNestedExpandKeepsConjunctsOnOtherColumns() {
        assertKeptPastNestedExpand("items", "items_total");
        assertKeptPastNestedExpand("order.items", "order.id");
    }

    private static void assertKeptPastNestedExpand(String target, String column) {
        LogicalPlan expand = new NestedExpand(SRC, externalRelation(PATH), unresolved(target));
        LogicalPlan plan = new Filter(SRC, expand, unresolvedEquals(column, 3));
        assertEquals(
            List.of(new PartitionFilterHint(column, Operator.EQUALS, List.of(3))),
            PartitionFilterHintExtractor.extract(plan).get(PATH)
        );
    }

    /** A bound expansion has its columns, and is past the layer that lists files: it stops the hint. */
    public void testBoundNestedExpandDropsHints() {
        LogicalPlan bound = new NestedExpand(SRC, externalRelation(PATH), null, "items", List.of(), List.of());
        assertTrue(PartitionFilterHintExtractor.extract(new Filter(SRC, bound, unresolvedEquals("year", 2024))).isEmpty());
    }

    /** A LIMIT below NESTED_EXPAND still stops the hint. */
    public void testLimitBelowNestedExpandDropsHints() {
        Expression year = unresolvedEquals("year", 2024);
        LogicalPlan expand = new NestedExpand(SRC, externalRelation(PATH), unresolved("items"));
        assertEquals(1, PartitionFilterHintExtractor.extract(new Filter(SRC, expand, year)).size());
        LogicalPlan limited = new NestedExpand(SRC, new Limit(SRC, intLiteral(4), externalRelation(PATH)), unresolved("items"));
        assertTrue(PartitionFilterHintExtractor.extract(new Filter(SRC, limited, year)).isEmpty());
    }

    /** An EVAL below NESTED_EXPAND that redefines a partition column still drops the conjunct on it. */
    public void testEvalBelowNestedExpandStillShadows() {
        LogicalPlan eval = new Eval(SRC, externalRelation(PATH), List.of(new Alias(SRC, "year", unresolved("id"))));
        LogicalPlan expand = new NestedExpand(SRC, eval, unresolved("items"));
        Expression condition = new And(SRC, unresolvedEquals("year", 615), unresolvedEquals("month", 6));
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(new Filter(SRC, expand, condition)).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("month", Operator.EQUALS, List.of(6))), hints);
    }

    public void testNotEqualsHint() {
        LogicalPlan plan = filterAboveExternal(
            new NotEquals(SRC, unresolved("status"), keywordLiteral("deleted")),
            "s3://bucket/data/*.parquet"
        );

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        assertEquals(1, hints.size());
        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals(Operator.NOT_EQUALS, pathHints.get(0).operator());
        assertEquals("deleted", pathHints.get(0).values().get(0));
    }

    public void testGreaterThanHint() {
        LogicalPlan plan = filterAboveExternal(new GreaterThan(SRC, unresolved("year"), intLiteral(2020)), "s3://bucket/data/*.parquet");

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals(Operator.GREATER_THAN, pathHints.get(0).operator());
    }

    public void testGreaterThanOrEqualHint() {
        LogicalPlan plan = filterAboveExternal(
            new GreaterThanOrEqual(SRC, unresolved("year"), intLiteral(2020)),
            "s3://bucket/data/*.parquet"
        );

        List<PartitionFilterHint> pathHints = PartitionFilterHintExtractor.extract(plan).get("s3://bucket/data/*.parquet");
        assertEquals(Operator.GREATER_THAN_OR_EQUAL, pathHints.get(0).operator());
    }

    public void testLessThanHint() {
        LogicalPlan plan = filterAboveExternal(new LessThan(SRC, unresolved("year"), intLiteral(2025)), "s3://bucket/data/*.parquet");

        List<PartitionFilterHint> pathHints = PartitionFilterHintExtractor.extract(plan).get("s3://bucket/data/*.parquet");
        assertEquals(Operator.LESS_THAN, pathHints.get(0).operator());
    }

    public void testLessThanOrEqualHint() {
        LogicalPlan plan = filterAboveExternal(
            new LessThanOrEqual(SRC, unresolved("year"), intLiteral(2025)),
            "s3://bucket/data/*.parquet"
        );

        List<PartitionFilterHint> pathHints = PartitionFilterHintExtractor.extract(plan).get("s3://bucket/data/*.parquet");
        assertEquals(Operator.LESS_THAN_OR_EQUAL, pathHints.get(0).operator());
    }

    public void testReversedComparison() {
        LogicalPlan plan = filterAboveExternal(new LessThan(SRC, intLiteral(2020), unresolved("year")), "s3://bucket/data/*.parquet");

        List<PartitionFilterHint> pathHints = PartitionFilterHintExtractor.extract(plan).get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals("year", pathHints.get(0).columnName());
        assertEquals(Operator.GREATER_THAN, pathHints.get(0).operator());
    }

    public void testInHint() {
        LogicalPlan plan = filterAboveExternal(
            new In(SRC, unresolved("month"), List.of(intLiteral(1), intLiteral(2), intLiteral(3))),
            "s3://bucket/data/*.parquet"
        );

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals("month", pathHints.get(0).columnName());
        assertEquals(Operator.IN, pathHints.get(0).operator());
        assertEquals(List.of(1, 2, 3), pathHints.get(0).values());
    }

    public void testAndCombinedHints() {
        Expression condition = new And(
            SRC,
            new Equals(SRC, unresolved("year"), intLiteral(2024)),
            new In(SRC, unresolved("month"), List.of(intLiteral(1), intLiteral(2), intLiteral(3)))
        );

        LogicalPlan plan = filterAboveExternal(condition, "s3://bucket/data/*.parquet");

        List<PartitionFilterHint> pathHints = PartitionFilterHintExtractor.extract(plan).get("s3://bucket/data/*.parquet");
        assertEquals(2, pathHints.size());
        assertEquals("year", pathHints.get(0).columnName());
        assertEquals(Operator.EQUALS, pathHints.get(0).operator());
        assertEquals("month", pathHints.get(1).columnName());
        assertEquals(Operator.IN, pathHints.get(1).operator());
    }

    public void testOrOnOneColumnBecomesIn() {
        Expression condition = new Or(SRC, unresolvedEquals("hour", 5), unresolvedEquals("hour", 7));
        assertEquals(List.of(new PartitionFilterHint("hour", Operator.IN, List.of(5, 7))), hintsOf(condition));
    }

    /**
     * Two hours on two different days, the shape ES|QL can only write as an {@code OR}. Each column gets the union of
     * the values its branches name: a superset of the two hours, but four folders rather than the whole dataset.
     */
    public void testOrAcrossColumnsBecomesOneInPerColumn() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("day", 17), unresolvedEquals("hour", 23)),
            new And(SRC, unresolvedEquals("day", 18), unresolvedEquals("hour", 0))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("day", Operator.IN, List.of(17, 18)),
                new PartitionFilterHint("hour", Operator.IN, List.of(23, 0))
            ),
            hintsOf(condition)
        );
    }

    public void testOrWithOneValueAcrossBranchesKeepsEquals() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("day", 18), unresolvedEquals("hour", 5)),
            new And(SRC, unresolvedEquals("day", 18), unresolvedEquals("hour", 7))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("day", Operator.EQUALS, List.of(18)),
                new PartitionFilterHint("hour", Operator.IN, List.of(5, 7))
            ),
            hintsOf(condition)
        );
    }

    /** A branch that leaves {@code hour} open can match any hour, so only {@code day} may narrow the listing. */
    public void testOrColumnOpenInOneBranchGetsNoHint() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("day", 17), unresolvedEquals("hour", 23)),
            unresolvedEquals("day", 18)
        );
        assertEquals(List.of(new PartitionFilterHint("day", Operator.IN, List.of(17, 18))), hintsOf(condition));
    }

    /** No column is pinned by both branches, so nothing may narrow the listing. */
    public void testOrWithBranchesOnDifferentColumnsEmitsNothing() {
        Expression condition = new Or(SRC, unresolvedEquals("year", 2025), unresolvedEquals("id", 20240101));
        assertTrue(PartitionFilterHintExtractor.extract(filterAboveExternal(condition, PATH)).isEmpty());
    }

    /**
     * A range is not a finite set of folders, so the column cannot become {@code IN}. It is still a bound:
     * the {@code ==} branch is a point and the {@code >} branch is one-sided, so the hint is {@code RANGE}
     * with no hull (the union is unbounded).
     */
    public void testOrWithARangeBranchEmitsRangeNotIn() {
        Expression condition = new Or(SRC, unresolvedEquals("hour", 5), new GreaterThan(SRC, unresolved("hour"), intLiteral(20)));
        assertEquals(
            List.of(
                new PartitionFilterHint(
                    "hour",
                    Operator.RANGE,
                    List.of(new BoundRange(5, true, 5, true), new BoundRange(20, false, null, true))
                )
            ),
            hintsOf(condition)
        );
    }

    /** Closed ranges in every branch also emit a hull the AND-of-hints matcher can apply to a plain column. */
    public void testOrOfClosedRangesEmitsRangeAndHull() {
        Expression condition = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(5)),
                new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(6))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(8)),
                new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(9))
            )
        );
        assertEquals(
            List.of(
                new PartitionFilterHint(
                    "hour",
                    Operator.RANGE,
                    List.of(new BoundRange(5, true, 6, true), new BoundRange(8, true, 9, true))
                ),
                new PartitionFilterHint("hour", Operator.GREATER_THAN_OR_EQUAL, List.of(5)),
                new PartitionFilterHint("hour", Operator.LESS_THAN_OR_EQUAL, List.of(9))
            ),
            hintsOf(condition)
        );
    }

    /** Wraparound is unbounded: {@code RANGE} only, no hull that would claim every hour. */
    public void testOrWraparoundEmitsRangeWithoutHull() {
        Expression condition = new Or(
            SRC,
            new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(22)),
            new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(1))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint(
                    "hour",
                    Operator.RANGE,
                    List.of(new BoundRange(null, true, 1, true), new BoundRange(22, true, null, true))
                )
            ),
            hintsOf(condition)
        );
    }

    /** A branch that leaves {@code hour} open can match any hour, so the {@code OR} must not narrow it. */
    public void testOrRangeWithAnOpenBranchEmitsNothingForThatColumn() {
        Expression condition = new Or(SRC, new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(22)), unresolvedEquals("day", 18));
        assertTrue(PartitionFilterHintExtractor.extract(filterAboveExternal(condition, PATH)).isEmpty());
    }

    /**
     * {@code (day==17 AND hour>=22) OR (day==18 AND hour<=1)} still unions {@code day}. Hour is wraparound:
     * {@code RANGE} without a hull, so listing glob rewrite keeps only the day IN.
     */
    public void testOrMixedEqualsAndWraparoundKeepsDayIn() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("day", 17), new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(22))),
            new And(SRC, unresolvedEquals("day", 18), new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(1)))
        );
        List<PartitionFilterHint> hints = hintsOf(condition);
        assertEquals(new PartitionFilterHint("day", Operator.IN, List.of(17, 18)), hints.get(0));
        assertEquals("hour", hints.get(1).columnName());
        assertEquals(Operator.RANGE, hints.get(1).operator());
        assertEquals(2, hints.size());
    }

    /** Same OR in either branch order yields the same RANGE (sorted BoundRanges). */
    public void testOrRangeBranchOrderDoesNotChangeHint() {
        Expression firstThenSecond = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(8)),
                new LessThan(SRC, unresolved("hour"), intLiteral(10))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(4)),
                new LessThan(SRC, unresolved("hour"), intLiteral(6))
            )
        );
        Expression secondThenFirst = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(4)),
                new LessThan(SRC, unresolved("hour"), intLiteral(6))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(8)),
                new LessThan(SRC, unresolved("hour"), intLiteral(10))
            )
        );
        assertEquals(hintsOf(firstThenSecond), hintsOf(secondThenFirst));
    }

    /**
     * {@code Integer 5} and {@code Double 5.0} compare equal in the matcher but are not {@code equals}.
     * RANGE keeps both spellings, sorted by class so branch order does not split FORK identity.
     */
    public void testOrRangeMixedNumericSpellingsStableIdentity() {
        Expression intThenDouble = new Or(
            SRC,
            new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(5)),
            new GreaterThanOrEqual(SRC, unresolved("hour"), new Literal(SRC, 5.0, DataType.DOUBLE))
        );
        Expression doubleThenInt = new Or(
            SRC,
            new GreaterThanOrEqual(SRC, unresolved("hour"), new Literal(SRC, 5.0, DataType.DOUBLE)),
            new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(5))
        );
        List<PartitionFilterHint> expected = List.of(
            new PartitionFilterHint(
                "hour",
                Operator.RANGE,
                List.of(new BoundRange(5.0, true, null, true), new BoundRange(5, true, null, true))
            )
        );
        assertEquals(expected, hintsOf(intThenDouble));
        assertEquals(expected, hintsOf(doubleThenInt));
    }

    /**
     * Closed mixed integral/float is still RANGE-only: a hull that kept the double exclusive
     * bound at 2^53 would drop the matching long {@code 2^53+1} folder.
     */
    public void testOrClosedMixedNumericSpellingsOmitsHull() {
        Expression condition = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("id"), new Literal(SRC, 9007199254740992L, DataType.LONG)),
                new LessThan(SRC, unresolved("id"), new Literal(SRC, 9007199254740994L, DataType.LONG))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("id"), new Literal(SRC, 9007199254740992.0, DataType.DOUBLE)),
                new LessThan(SRC, unresolved("id"), new Literal(SRC, 9007199254740994.0, DataType.DOUBLE))
            )
        );
        List<PartitionFilterHint> hints = hintsOf(condition);
        assertEquals(Operator.RANGE, hints.get(0).operator());
        assertEquals(1, hints.size());
    }

    /**
     * An {@code OR} nested under {@code AND} is extracted as {@code RANGE} first; the outer {@code OR}
     * copies those {@code BoundRange}s rather than dropping the column.
     */
    public void testOrNestedRangeDisjunctionUnionsBoundRanges() {
        Expression inner = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(5)),
                new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(6))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(8)),
                new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(9))
            )
        );
        Expression condition = new Or(
            SRC,
            new And(SRC, inner, unresolvedEquals("day", 17)),
            new And(
                SRC,
                unresolvedEquals("day", 18),
                new And(
                    SRC,
                    new GreaterThanOrEqual(SRC, unresolved("hour"), intLiteral(11)),
                    new LessThanOrEqual(SRC, unresolved("hour"), intLiteral(12))
                )
            )
        );
        List<PartitionFilterHint> hints = hintsOf(condition);
        assertEquals(new PartitionFilterHint("day", Operator.IN, List.of(17, 18)), hints.get(0));
        assertEquals(
            new PartitionFilterHint(
                "hour",
                Operator.RANGE,
                List.of(new BoundRange(5, true, 6, true), new BoundRange(8, true, 9, true), new BoundRange(11, true, 12, true))
            ),
            hints.get(1)
        );
        assertEquals(new PartitionFilterHint("hour", Operator.GREATER_THAN_OR_EQUAL, List.of(5)), hints.get(2));
        assertEquals(new PartitionFilterHint("hour", Operator.LESS_THAN_OR_EQUAL, List.of(12)), hints.get(3));
    }

    public void testOrMergesInValuesWithoutDuplicates() {
        Expression condition = new Or(
            SRC,
            new Or(SRC, new In(SRC, unresolved("hour"), List.of(intLiteral(1), intLiteral(2))), unresolvedEquals("hour", 2)),
            unresolvedEquals("hour", 3)
        );
        assertEquals(List.of(new PartitionFilterHint("hour", Operator.IN, List.of(1, 2, 3))), hintsOf(condition));
    }

    /** A branch is read like a whole condition, so an {@code OR} nested inside a branch contributes its own values. */
    public void testOrNestedInsideABranch() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("day", 17), new Or(SRC, unresolvedEquals("hour", 1), unresolvedEquals("hour", 2))),
            new And(SRC, unresolvedEquals("day", 18), unresolvedEquals("hour", 3))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("day", Operator.IN, List.of(17, 18)),
                new PartitionFilterHint("hour", Operator.IN, List.of(1, 2, 3))
            ),
            hintsOf(condition)
        );
    }

    public void testOrNextToOtherConjuncts() {
        Expression condition = new And(
            SRC,
            unresolvedEquals("year", 2026),
            new Or(SRC, unresolvedEquals("hour", 5), unresolvedEquals("hour", 7))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.EQUALS, List.of(2026)),
                new PartitionFilterHint("hour", Operator.IN, List.of(5, 7))
            ),
            hintsOf(condition)
        );
    }

    /** A branch that pins a column twice contributes the smaller of its two sets; each one covers the branch. */
    public void testOrBranchPinningAColumnTwiceKeepsTheSmallerSet() {
        Expression condition = new Or(
            SRC,
            new And(SRC, new In(SRC, unresolved("hour"), List.of(intLiteral(5), intLiteral(6))), unresolvedEquals("hour", 6)),
            unresolvedEquals("hour", 7)
        );
        assertEquals(List.of(new PartitionFilterHint("hour", Operator.IN, List.of(6, 7))), hintsOf(condition));
    }

    /**
     * {@code year == 2025 AND year == 2025.0} matches the {@code year=2025} folder, but {@code Integer 2025} and
     * {@code Double 2025.0} are not {@code equals}. Intersecting them would empty the branch and list only 2024.
     */
    public void testOrBranchPinningAColumnWithTwoNumericSpellingsKeepsItsValue() {
        Expression condition = new Or(
            SRC,
            new And(SRC, unresolvedEquals("year", 2025), new Equals(SRC, unresolved("year"), new Literal(SRC, 2025.0, DataType.DOUBLE))),
            unresolvedEquals("year", 2024)
        );
        assertEquals(List.of(new PartitionFilterHint("year", Operator.IN, List.of(2025, 2024))), hintsOf(condition));
    }

    /** A {@code == null} compares unknown against every row: it names no folder, and must not fail the query. */
    public void testNullComparisonEmitsNothing() {
        Expression condition = new Equals(SRC, unresolved("year"), Literal.NULL);
        assertTrue(PartitionFilterHintExtractor.extract(filterAboveExternal(condition, PATH)).isEmpty());
    }

    /** A branch that compares with {@code null} pins nothing, so the {@code OR} leaves the column open. */
    public void testOrWithANullBranchEmitsNothing() {
        Expression condition = new Or(SRC, unresolvedEquals("year", 2025), new Equals(SRC, unresolved("year"), Literal.NULL));
        assertTrue(PartitionFilterHintExtractor.extract(filterAboveExternal(condition, PATH)).isEmpty());
    }

    /** A null item never makes an {@code IN} true, so the hint keeps the other items. */
    public void testOrWithANullInsideInDropsTheNull() {
        Expression condition = new Or(
            SRC,
            new In(SRC, unresolved("year"), List.of(intLiteral(2025), Literal.NULL)),
            unresolvedEquals("year", 2024)
        );
        assertEquals(List.of(new PartitionFilterHint("year", Operator.IN, List.of(2025, 2024))), hintsOf(condition));
    }

    /** The same {@code OR} yields the same hint in every occurrence, so {@code FORK} branches that share it keep it. */
    public void testForkBranchesWithTheSameOrKeepTheHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        Expression condition = new Or(SRC, unresolvedEquals("hour", 5), unresolvedEquals("hour", 7));
        LogicalPlan fork = new Fork(SRC, List.of(new Filter(SRC, rel, condition), new Filter(SRC, rel, condition)), List.of());

        assertEquals(
            List.of(new PartitionFilterHint("hour", Operator.IN, List.of(5, 7))),
            PartitionFilterHintExtractor.extract(fork).get(PATH)
        );
    }

    public void testNoFilterReturnsEmpty() {
        UnresolvedExternalRelation rel = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, "s3://bucket/data/*.parquet"), Map.of());

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(rel);
        assertTrue(hints.isEmpty());
    }

    /**
     * Field {@code DATE_EXTRACT} is not a Hive folder bind. C2 inverts it after analysis;
     * listing still sees an unresolved function and must not emit {@code year=}.
     */
    public void testDateExtractOnTimestampFieldIsNotHiveHint() {
        String path = "s3://bucket/data/year=*/*.parquet";
        Expression extract = new UnresolvedFunction(SRC, "DATE_EXTRACT", List.of(keywordLiteral("year"), unresolved("ts")));
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, extract, intLiteral(2024)), path);

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);
        assertTrue("DATE_EXTRACT on ts must not emit year=", hints.isEmpty());
        assertEquals(path, GlobExpander.rewriteGlobWithHints(path, hints.getOrDefault(path, List.of())));
    }

    public void testDateTruncOnTimestampFieldIsNotHiveHint() {
        String path = "s3://bucket/data/year=*/*.parquet";
        Expression trunc = new UnresolvedFunction(
            SRC,
            "DATE_TRUNC",
            List.of(new Literal(SRC, Period.ofYears(1), DataType.DATE_PERIOD), unresolved("ts"))
        );
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, trunc, keywordLiteral("2024-01-01T00:00:00Z")), path);

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);
        assertTrue("DATE_TRUNC on ts must not emit year=", hints.isEmpty());
        assertEquals(path, GlobExpander.rewriteGlobWithHints(path, hints.getOrDefault(path, List.of())));
    }

    public void testUnsupportedExpressionIgnored() {
        // func(year) = 2024 — function call on column side, should be ignored
        // We simulate this by using a Literal on both sides (neither is UnresolvedAttribute)
        Expression condition = new Equals(SRC, intLiteral(1), intLiteral(2024));

        LogicalPlan plan = filterAboveExternal(condition, "s3://bucket/data/*.parquet");

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);
        assertTrue(hints.isEmpty());
    }

    public void testInWithNonLiteralListIgnored() {
        // IN where one list item is not a literal — should be ignored
        Expression condition = new In(SRC, unresolved("month"), List.of(intLiteral(1), unresolved("other")));

        LogicalPlan plan = filterAboveExternal(condition, "s3://bucket/data/*.parquet");

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);
        assertTrue(hints.isEmpty());
    }

    public void testKeywordLiteralNormalizedToString() {
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, unresolved("country"), keywordLiteral("US")), "s3://bucket/data/*.parquet");

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals("country", pathHints.get(0).columnName());
        assertEquals(Operator.EQUALS, pathHints.get(0).operator());
        Object value = pathHints.get(0).values().get(0);
        assertFalse("hint value should not be a BytesRef", value instanceof BytesRef);
        assertEquals("US", value);
    }

    public void testInWithKeywordLiteralsNormalizedToString() {
        LogicalPlan plan = filterAboveExternal(
            new In(SRC, unresolved("country"), List.of(keywordLiteral("US"), keywordLiteral("DE"))),
            "s3://bucket/data/*.parquet"
        );

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);

        List<PartitionFilterHint> pathHints = hints.get("s3://bucket/data/*.parquet");
        assertEquals(1, pathHints.size());
        assertEquals(Operator.IN, pathHints.get(0).operator());
        for (Object val : pathHints.get(0).values()) {
            assertFalse("hint value should not be a BytesRef", val instanceof BytesRef);
        }
        assertEquals(List.of("US", "DE"), pathHints.get(0).values());
    }

    public void testMultipleExternalRelations() {
        UnresolvedExternalRelation rel1 = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, "s3://bucket/a/*.parquet"), Map.of());
        UnresolvedExternalRelation rel2 = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, "s3://bucket/b/*.parquet"), Map.of());

        // Filter -> rel1 (only rel1 gets the hint)
        Filter filterPlan = new Filter(SRC, rel1, new Equals(SRC, unresolved("year"), intLiteral(2024)));

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(filterPlan);
        assertEquals(1, hints.size());
        assertNotNull(hints.get("s3://bucket/a/*.parquet"));
        assertNull(hints.get("s3://bucket/b/*.parquet"));
    }

    // -- A hint rewrites the glob, so folders it excludes are never listed. These pin when it may not be trusted. --

    /**
     * {@code SORT id | LIMIT 4 | WHERE year == 2025} takes four rows and filters them <em>afterwards</em>. Narrowing
     * the listing to {@code year=2025/} first would refill the {@code LIMIT} window from the surviving folders and
     * return rows the query never asked for. No hint may cross a {@code LIMIT}.
     */
    public void testLimitBarrierDropsHints() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan limit = new Limit(SRC, intLiteral(4), rel);
        LogicalPlan plan = new Filter(SRC, limit, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        assertTrue("a filter above a LIMIT must not narrow the listing", PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    /** Same rule, a node that collapses rows rather than truncating them. */
    public void testAggregateBarrierDropsHints() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan stats = new Aggregate(SRC, rel, List.of(), List.of(unresolved("id")));
        LogicalPlan plan = new Filter(SRC, stats, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        assertTrue("a filter above STATS must not narrow the listing", PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    /**
     * {@code EVAL year = ...} redefines {@code year} as a row value that has nothing to do with the {@code year=2024/}
     * folder the row came from. Rewriting the glob to {@code year=615/} would list nothing at all.
     */
    public void testEvalShadowDropsMatchingHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan eval = new Eval(SRC, rel, List.of(new Alias(SRC, "year", unresolved("id"))));
        LogicalPlan plan = new Filter(SRC, eval, new Equals(SRC, unresolved("year"), intLiteral(615)));

        assertTrue(
            "a hint on a column an EVAL redefined must not narrow the listing",
            PartitionFilterHintExtractor.extract(plan).isEmpty()
        );
    }

    /** Only the shadowed conjunct is dropped — a genuine partition predicate alongside it still prunes. */
    public void testEvalShadowKeepsUnrelatedHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan eval = new Eval(SRC, rel, List.of(new Alias(SRC, "year", unresolved("id"))));
        Expression condition = new And(
            SRC,
            new Equals(SRC, unresolved("year"), intLiteral(615)),
            new Equals(SRC, unresolved("month"), intLiteral(6))
        );
        LogicalPlan plan = new Filter(SRC, eval, condition);

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull("the untouched `month` predicate must survive", hints);
        assertEquals(1, hints.size());
        assertEquals("month", hints.get(0).columnName());
    }

    /**
     * Direction check. Here the {@code WHERE} reads the real partition column and the {@code EVAL} only affects rows
     * downstream of it, so the hint is still good. Applying shadowing at the relation rather than at the moment the
     * walk passes the {@code EVAL} would wrongly drop it.
     */
    public void testFilterBelowEvalKeepsHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan filter = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2025)));
        LogicalPlan plan = new Eval(SRC, filter, List.of(new Alias(SRC, "year", intLiteral(9))));

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull("a filter BELOW the EVAL reads the partition column and must still prune", hints);
        assertEquals("year", hints.get(0).columnName());
    }

    /** {@code RENAME id AS year} makes `year` row-derived just as an EVAL would; the new name is the dangerous one. */
    public void testRenameShadowDropsHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan rename = new Rename(SRC, rel, List.of(new Alias(SRC, "year", unresolved("id"))));
        LogicalPlan plan = new Filter(SRC, rename, new Equals(SRC, unresolved("year"), intLiteral(615)));

        assertTrue("a hint on a RENAMEd column must not narrow the listing", PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    /**
     * {@code ENRICH} is the reason the listing layer cannot reuse the {@code Streaming} marker: it is row-preserving,
     * but until the analyzer loads the policy its generated fields are unknown, so a policy that contributes a
     * {@code year} column would shadow the partition column invisibly. It must stop the hint.
     */
    public void testEnrichBarrierDropsHints() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan enrich = new Enrich(
            SRC,
            rel,
            Enrich.Mode.ANY,
            Literal.keyword(SRC, "policy"),
            unresolved("id"),
            null,
            Map.of(),
            List.of()
        );
        LogicalPlan plan = new Filter(SRC, enrich, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        assertTrue(
            "ENRICH may introduce columns not knowable pre-resolution, so no hint may cross it",
            PartitionFilterHintExtractor.extract(plan).isEmpty()
        );
    }

    /** KEEP/DROP only remove columns; they never redefine one, so the common shapes must keep pruning. */
    public void testKeepAndDropAreTransparent() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan drop = new Drop(SRC, rel, List.of(unresolved("unused")));
        LogicalPlan plan = new Filter(SRC, drop, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull("DROP must not stop a partition hint", hints);
        assertEquals("year", hints.get(0).columnName());
    }

    // -- One listing serves every occurrence of a path, so a folder may be skipped only if EVERY occurrence excludes it --

    /**
     * {@code FORK} reaches the same relation from two branches, and both are served by one listing. A folder excluded
     * by one branch's filter may still be needed by the other, so an unfiltered branch has to veto the rewrite
     * outright — otherwise it silently loses the folders the other branch pruned away.
     */
    public void testForkUnfilteredBranchVetoesTheRewrite() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan guarded = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2025)));
        LogicalPlan fork = new Fork(SRC, List.of(guarded, rel), List.of());

        assertTrue(
            "one branch's filter must not narrow a listing the other branch reads unfiltered",
            PartitionFilterHintExtractor.extract(fork).isEmpty()
        );
    }

    /** Both branches exclude the same folders, so the listing may safely skip them. */
    public void testForkAgreeingBranchesKeepTheCommonHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan left = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2025)));
        LogicalPlan right = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2025)));
        LogicalPlan fork = new Fork(SRC, List.of(left, right), List.of());

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(fork).get(PATH);
        assertNotNull("both branches want only year=2025, so the rest may be skipped", hints);
        assertEquals(1, hints.size());
        assertEquals("year", hints.get(0).columnName());
    }

    /**
     * A subquery, or the body of a view, hands the rows of its child on as they are. A filter on its output is a filter on
     * the relation inside it.
     */
    public void testFilterAboveSubqueryNarrowsTheListing() {
        LogicalPlan subquery = new Subquery(SRC, externalRelation(PATH));
        LogicalPlan plan = new Filter(SRC, subquery, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull("a filter above a subquery guards the relation inside it", hints);
        assertEquals(1, hints.size());
        assertEquals("year", hints.get(0).columnName());
    }

    /** What sits between the filter and the relation counts inside a subquery as it does outside of one. */
    public void testSubqueryDoesNotHideALimitOrARedefinition() {
        Expression condition = new Equals(SRC, unresolved("year"), intLiteral(2025));

        LogicalPlan limited = new Subquery(SRC, new Limit(SRC, intLiteral(4), externalRelation(PATH)));
        assertTrue(PartitionFilterHintExtractor.extract(new Filter(SRC, limited, condition)).isEmpty());

        LogicalPlan redefined = new Subquery(SRC, new Eval(SRC, externalRelation(PATH), List.of(new Alias(SRC, "year", intLiteral(9)))));
        assertTrue(PartitionFilterHintExtractor.extract(new Filter(SRC, redefined, condition)).isEmpty());
    }

    /** A filter on the rows of a union filters the rows of each of its branches. */
    public void testFilterAboveUnionNarrowsEveryBranch() {
        String otherPath = "s3://bucket/other/*.parquet";
        LogicalPlan union = new UnionAll(SRC, List.of(externalRelation(PATH), new Subquery(SRC, externalRelation(otherPath))), List.of());
        LogicalPlan plan = new Filter(SRC, union, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        Map<String, List<PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(plan);
        assertEquals(Set.of(PATH, otherPath), hints.keySet());
        assertEquals("year", hints.get(PATH).get(0).columnName());
        assertEquals("year", hints.get(otherPath).get(0).columnName());
    }

    /** One listing serves every branch that reads a path, so a branch that the filter does not reach vetoes the rewrite. */
    public void testUnionBranchBehindALimitVetoesTheRewrite() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan union = new UnionAll(SRC, List.of(rel, new Subquery(SRC, new Limit(SRC, intLiteral(4), rel))), List.of());
        LogicalPlan plan = new Filter(SRC, union, new Equals(SRC, unresolved("year"), intLiteral(2025)));

        assertTrue(PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    /**
     * A {@code _file.*} predicate is a listing hint only when that name is in the relation's
     * {@code METADATA} clause. Without the clause the name is an ordinary data column.
     */
    public void testFileMetadataHintRequiresMetadataClause() {
        Expression sizeFilter = new GreaterThan(SRC, unresolved(FileMetadataColumns.SIZE), intLiteral(100));

        assertTrue(
            "no METADATA clause: the storage-stat predicate is not a listing hint",
            PartitionFilterHintExtractor.extract(filterAboveExternal(sizeFilter, PATH)).isEmpty()
        );

        NamedExpression requested = MetadataAttribute.create(SRC, FileMetadataColumns.SIZE);
        UnresolvedExternalRelation rel = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, PATH), Map.of(), List.of(requested));
        LogicalPlan plan = new Filter(SRC, rel, sizeFilter);

        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull(hints);
        assertEquals(1, hints.size());
        assertEquals(FileMetadataColumns.SIZE, hints.get(0).columnName());
        assertEquals(Operator.GREATER_THAN, hints.get(0).operator());
    }

    /**
     * The parser wraps {@code FROM ... METADATA ...} in {@link UnresolvedMetadata}. That wrapper introduces only the
     * names from the clause, so a hint collected above it still names the storage column.
     */
    public void testHintsCrossUnresolvedMetadata() {
        NamedExpression requested = MetadataAttribute.create(SRC, FileMetadataColumns.SIZE);
        UnresolvedExternalRelation rel = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, PATH), Map.of(), List.of(requested));
        LogicalPlan sizePlan = new Filter(
            SRC,
            new UnresolvedMetadata(SRC, rel, List.of(requested)),
            new GreaterThan(SRC, unresolved(FileMetadataColumns.SIZE), intLiteral(100))
        );
        List<PartitionFilterHint> sizeHints = PartitionFilterHintExtractor.extract(sizePlan).get(PATH);
        assertNotNull(sizeHints);
        assertEquals(1, sizeHints.size());
        assertEquals(FileMetadataColumns.SIZE, sizeHints.get(0).columnName());

        LogicalPlan yearPlan = new Filter(
            SRC,
            new UnresolvedMetadata(SRC, externalRelation(PATH), List.of(requested)),
            new Equals(SRC, unresolved("year"), intLiteral(2024))
        );
        List<PartitionFilterHint> yearHints = PartitionFilterHintExtractor.extract(yearPlan).get(PATH);
        assertNotNull(yearHints);
        assertEquals(1, yearHints.size());
        assertEquals("year", yearHints.get(0).columnName());
    }

    /**
     * Crossing the wrapper does not bypass the clause gate: a {@code _file.*} predicate is a hint only when the
     * relation itself requested that field.
     */
    public void testUnresolvedMetadataDoesNotHintUnrequestedFileColumn() {
        LogicalPlan plan = new Filter(
            SRC,
            new UnresolvedMetadata(SRC, externalRelation(PATH), List.of(MetadataAttribute.create(SRC, FileMetadataColumns.PATH))),
            new GreaterThan(SRC, unresolved(FileMetadataColumns.SIZE), intLiteral(100))
        );
        assertTrue(PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    /**
     * {@code MetadataAttribute.create} returns {@code UnresolvedMetadataAttributeExpression} for
     * {@code _file.*} names, whose {@code name()} throws. The extractor must read the clause through
     * {@link MetadataAttribute#metadataName}.
     */
    public void testFileMetadataClauseNameDoesNotUseThrowingAccessor() {
        NamedExpression requested = MetadataAttribute.create(SRC, FileMetadataColumns.PATH);
        expectThrows(Exception.class, requested::name);
        assertEquals(FileMetadataColumns.PATH, MetadataAttribute.metadataName(requested));
    }

    /**
     * One listing serves every occurrence of a path. A branch that omits {@code METADATA _file.size}
     * must veto a listing prune the other branch would have applied.
     */
    public void testUnboundOccurrenceVetoesFileMetadataListingHint() {
        Expression sizeFilter = new GreaterThan(SRC, unresolved(FileMetadataColumns.SIZE), intLiteral(100));
        UnresolvedExternalRelation bound = new UnresolvedExternalRelation(
            SRC,
            Literal.keyword(SRC, PATH),
            Map.of(),
            List.of(MetadataAttribute.create(SRC, FileMetadataColumns.SIZE))
        );
        UnresolvedExternalRelation unbound = externalRelation(PATH);
        LogicalPlan left = new Filter(SRC, bound, sizeFilter);
        LogicalPlan right = new Filter(SRC, unbound, sizeFilter);
        LogicalPlan fork = new Fork(SRC, List.of(left, right), List.of());

        assertTrue(
            "an occurrence without METADATA _file.size must keep the shared listing unpruned",
            PartitionFilterHintExtractor.extract(fork).isEmpty()
        );
    }

    public void testUnboundFileSizeInHintIsNotExtracted() {
        Expression sizeFilter = new In(SRC, unresolved(FileMetadataColumns.SIZE), List.of(intLiteral(10), intLiteral(100)));

        assertTrue(
            "no METADATA clause: an IN predicate on storage size is not a listing hint",
            PartitionFilterHintExtractor.extract(filterAboveExternal(sizeFilter, PATH)).isEmpty()
        );
    }

    /** Branches wanting different years between them need every folder, so nothing may be skipped. */
    public void testForkDisagreeingBranchesKeepNoHint() {
        UnresolvedExternalRelation rel = externalRelation(PATH);
        LogicalPlan left = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2025)));
        LogicalPlan right = new Filter(SRC, rel, new Equals(SRC, unresolved("year"), intLiteral(2024)));
        LogicalPlan fork = new Fork(SRC, List.of(left, right), List.of());

        assertTrue(
            "the branches need different folders, so neither may narrow the shared listing",
            PartitionFilterHintExtractor.extract(fork).isEmpty()
        );
    }

    /**
     * Extractor stays attr-vs-literal: a raw {@code DATE_EXTRACT} call is not a hint even when
     * every argument is a literal. Listing must run the preprocessor first.
     */
    public void testExtractorIgnoresRawDateExtract() {
        Expression condition = new Equals(SRC, unresolved("year"), dateExtract("YEAR", datetimeLiteral(DASHBOARD_TS)));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        assertTrue("extractor must stay dumb about UnresolvedFunction", PartitionFilterHintExtractor.extract(plan).isEmpty());
    }

    public void testPreprocessorFoldsDashboardDateExtracts() {
        Literal ts = datetimeLiteral(DASHBOARD_TS);
        Expression condition = new And(
            SRC,
            new And(
                SRC,
                new Equals(SRC, unresolved("year"), dateExtract("YEAR", ts)),
                new Equals(SRC, unresolved("month"), dateExtract("MONTH_OF_YEAR", ts))
            ),
            new Equals(SRC, unresolved("day"), dateExtract("DAY_OF_MONTH", ts))
        );
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertNotSame("folding must copy the Filter, not mutate the session plan", plan, foldForListing(plan));
        assertNotNull(hints);
        assertEquals(3, hints.size());
        assertEquals(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L)), hints.get(0));
        assertEquals(new PartitionFilterHint("month", Operator.EQUALS, List.of(7L)), hints.get(1));
        assertEquals(new PartitionFilterHint("day", Operator.EQUALS, List.of(13L)), hints.get(2));

        assertTrue(
            "session plan must keep the unresolved DATE_EXTRACT calls",
            ((Filter) plan).condition().anyMatch(e -> e instanceof UnresolvedFunction)
        );
    }

    public void testPreprocessorFoldsDateExtractOnLeft() {
        Expression condition = new Equals(SRC, dateExtract("YEAR", datetimeLiteral(DASHBOARD_TS)), unresolved("year"));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertNotNull(hints);
        assertEquals(1, hints.size());
        assertEquals(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L)), hints.get(0));
    }

    public void testPreprocessorDoesNotFoldFieldDateExtract() {
        Expression condition = new Equals(SRC, unresolved("year"), dateExtract("YEAR", unresolved("start")));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        assertTrue("DATE_EXTRACT over an unresolved field cannot become a partition hint", extractFolded(plan).isEmpty());
        assertSame("nothing folded, so the listing copy is the original plan", plan, foldForListing(plan));
    }

    /**
     * Fold + hint are real. {@link Operator#canRewriteGlob} is EQUALS/IN only, so this
     * GREATER_THAN is the same as {@code year > 2024}: list every prefix, drop files at
     * split-discovery. Do not teach the glob ranges here.
     */
    public void testPreprocessorFoldsYearGreaterThanLiteral() {
        Expression condition = new GreaterThan(SRC, unresolved("year"), yearFn(keywordLiteral("2024-01-01")));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.GREATER_THAN, List.of(2024L))), hints);
    }

    public void testPreprocessorFoldsYearEqualsParam() {
        Expression condition = new Equals(SRC, yearFn(datetimeLiteral(DASHBOARD_TS)), unresolved("year"));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L))), hints);
    }

    public void testPreprocessorFoldsMonthEqualsLiteral() {
        Expression condition = new Equals(SRC, unresolved("month"), monthFn(keywordLiteral("2024-06-15")));
        LogicalPlan plan = filterAboveExternal(condition, PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("month", Operator.EQUALS, List.of(6L))), hints);
    }

    public void testResolvedEqualsOnYear() {
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(
            List.of(new Equals(SRC, intField("year"), intLiteral(2024))),
            Set.of(),
            Set.of("year")
        );
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2024))), hints);
    }

    public void testResolvedMvInRangeOnYearEmitsClosedBounds() {
        List<PartitionFilterHint> closed = List.of(
            new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2024)),
            new PartitionFilterHint("year", Operator.LESS_THAN_OR_EQUAL, List.of(2025))
        );
        Expression filter = new MvInRange(SRC, intField("year"), intLiteral(2024), intLiteral(2025));
        assertEquals(closed, PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")));
        // Inclusivity is not read: exclusive options still emit the closed superset.
        Expression exclusive = new MapExpression(
            SRC,
            List.of(
                Literal.keyword(SRC, "include_lower"),
                new Literal(SRC, false, DataType.BOOLEAN),
                Literal.keyword(SRC, "include_upper"),
                new Literal(SRC, false, DataType.BOOLEAN)
            )
        );
        Expression exclusiveFilter = new MvInRange(SRC, intField("year"), intLiteral(2024), intLiteral(2025), exclusive);
        assertEquals(closed, PartitionFilterHintExtractor.fromConjuncts(List.of(exclusiveFilter), Set.of(), Set.of("year")));
    }

    public void testResolvedMvGreaterOnYearEmitsGte() {
        Expression filter = new MvGreater(SRC, intField("year"), intLiteral(2024));
        assertEquals(
            List.of(new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2024))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year"))
        );
    }

    public void testResolvedMvLessOnYearEmitsLte() {
        Expression filter = new MvLess(SRC, intField("year"), intLiteral(2025));
        assertEquals(
            List.of(new PartitionFilterHint("year", Operator.LESS_THAN_OR_EQUAL, List.of(2025))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year"))
        );
    }

    public void testResolvedMvInRangeListBoundEmitsNothing() {
        Literal listBound = new Literal(SRC, List.of(2020, 2024), DataType.INTEGER);
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new MvInRange(SRC, intField("year"), listBound, intLiteral(2025))),
                Set.of(),
                Set.of("year")
            ).isEmpty()
        );
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new MvInRange(SRC, intField("year"), intLiteral(2020), listBound)),
                Set.of(),
                Set.of("year")
            ).isEmpty()
        );
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(List.of(new MvGreater(SRC, intField("year"), listBound)), Set.of(), Set.of("year"))
                .isEmpty()
        );
    }

    public void testResolvedMvInRangeNonLiteralBoundEmitsNothing() {
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new MvInRange(SRC, intField("year"), intField("start"), intLiteral(2025))),
                Set.of(),
                Set.of("year")
            ).isEmpty()
        );
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new MvInRange(SRC, intField("year"), intLiteral(2020), intField("end"))),
                Set.of(),
                Set.of("year")
            ).isEmpty()
        );
    }

    public void testResolvedMvInRangeOnDataColumnEmitsNothing() {
        Expression filter = new MvInRange(SRC, intField("id"), intLiteral(1), intLiteral(9));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedRangeInclusivityPairs() {
        FieldAttribute year = intField("year");
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2020)),
                new PartitionFilterHint("year", Operator.LESS_THAN_OR_EQUAL, List.of(2024))
            ),
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new Range(SRC, year, intLiteral(2020), true, intLiteral(2024), true, ZoneOffset.UTC)),
                Set.of(),
                Set.of("year")
            )
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN, List.of(2020)),
                new PartitionFilterHint("year", Operator.LESS_THAN, List.of(2024))
            ),
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new Range(SRC, year, intLiteral(2020), false, intLiteral(2024), false, ZoneOffset.UTC)),
                Set.of(),
                Set.of("year")
            )
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2020)),
                new PartitionFilterHint("year", Operator.LESS_THAN, List.of(2024))
            ),
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new Range(SRC, year, intLiteral(2020), true, intLiteral(2024), false, ZoneOffset.UTC)),
                Set.of(),
                Set.of("year")
            )
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN, List.of(2020)),
                new PartitionFilterHint("year", Operator.LESS_THAN_OR_EQUAL, List.of(2024))
            ),
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new Range(SRC, year, intLiteral(2020), false, intLiteral(2024), true, ZoneOffset.UTC)),
                Set.of(),
                Set.of("year")
            )
        );
    }

    public void testResolvedNotMvInRangeEmitsNothing() {
        Expression filter = new Not(SRC, new MvInRange(SRC, intField("year"), intLiteral(2024), intLiteral(2025)));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testTemporalNormalizerMapsDatetimeNumberToInstant() {
        Expression filter = new GreaterThan(SRC, datetimeField("ts"), datetimeLiteral(1L));
        assertEquals(
            List.of(new PartitionFilterHint("ts", Operator.GREATER_THAN, List.of(Instant.ofEpochMilli(1L)))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("ts"), PartitionFilterHintExtractor.TEMPORAL)
        );
    }

    public void testTemporalNormalizerMapsDateNanosNumberToInstant() {
        long nanos = 1_700_000_000_123_456_789L;
        Expression filter = new GreaterThan(SRC, dateNanosField("ts"), new Literal(SRC, nanos, DataType.DATE_NANOS));
        assertEquals(
            List.of(new PartitionFilterHint("ts", Operator.GREATER_THAN, List.of(Instant.parse("2023-11-14T22:13:20.123456789Z")))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("ts"), PartitionFilterHintExtractor.TEMPORAL)
        );
    }

    public void testResolvedEqualsOnDataColumnEmitsNothing() {
        Expression filter = new Equals(SRC, intField("id"), intLiteral(123));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedInOnDataColumnEmitsNothing() {
        Expression filter = new In(SRC, intField("id"), List.of(intLiteral(1), intLiteral(2)));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedGreaterThanOnRequestedFileModifiedEmitsHint() {
        Expression filter = new GreaterThan(SRC, fileMeta(FileMetadataColumns.MODIFIED), datetimeLiteral(1L));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.MODIFIED, Operator.GREATER_THAN, List.of(1L))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.MODIFIED), Set.of())
        );
    }

    /** The listing reads a bare number as milliseconds, so a bound in nanoseconds must not reach it after analysis either. */
    public void testResolvedNanosecondBoundOnFileModifiedEmitsNothing() {
        Literal nanos = new Literal(SRC, 1_700_000_000_123_456_789L, DataType.DATE_NANOS);
        Set<String> requested = Set.of(FileMetadataColumns.MODIFIED);
        Expression modified = new ExternalMetadataAttribute(SRC, FileMetadataColumns.MODIFIED, DataType.DATETIME);

        Expression nanosBound = new GreaterThanOrEqual(SRC, modified, nanos);
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(nanosBound), requested, Set.of()).isEmpty());
        Expression nanosIn = new In(SRC, modified, List.of(nanos, new Literal(SRC, 1_700_000_001_000_000_000L, DataType.DATE_NANOS)));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(nanosIn), requested, Set.of()).isEmpty());

        // A bound in milliseconds beside it is still a hint.
        Expression millisBound = new LessThan(SRC, modified, datetimeLiteral(2L));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.MODIFIED, Operator.LESS_THAN, List.of(2L))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(nanosBound, millisBound), requested, Set.of())
        );
    }

    public void testUnresolvedEqualsIsEmptyOnResolvedFromConjuncts() {
        assertTrue(
            PartitionFilterHintExtractor.fromConjuncts(
                List.of(new Equals(SRC, unresolved("year"), intLiteral(2024))),
                Set.of(),
                Set.of("year")
            ).isEmpty()
        );
    }

    public void testResolvedStartsWithFileNameEmitsLike() {
        Expression filter = new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("2024-03-15"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("2024-03-15*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedStartsWithDataColumnEmitsNothing() {
        Expression filter = new StartsWith(SRC, keywordField("STATION"), keywordLiteral("a"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedStartsWithPartitionYearEmitsRange() {
        Expression field = new StartsWith(SRC, keywordField("year"), keywordLiteral("2024"));
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of("2024")),
                new PartitionFilterHint("year", Operator.LESS_THAN, List.of("2025"))
            ),
            PartitionFilterHintExtractor.fromConjuncts(List.of(field), Set.of(), Set.of("year"))
        );
        // Hive partition columns are ReferenceAttribute after analysis, not FieldAttribute.
        Expression ref = new StartsWith(SRC, new ReferenceAttribute(SRC, "year", DataType.KEYWORD), keywordLiteral("2024"));
        assertEquals(
            List.of(
                new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of("2024")),
                new PartitionFilterHint("year", Operator.LESS_THAN, List.of("2025"))
            ),
            PartitionFilterHintExtractor.fromConjuncts(List.of(ref), Set.of(), Set.of("year"))
        );
    }

    public void testResolvedRLikeEmitsNothing() {
        Expression filter = new RLike(SRC, fileMeta(FileMetadataColumns.NAME), new RLikePattern("a-.*"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testResolvedNotStartsWithEmitsNothing() {
        Expression filter = new Not(SRC, new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("a-")));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testUnrequestedFileNameStartsWithEmitsNothing() {
        Expression filter = new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("a-"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of()).isEmpty());
    }

    public void testResolvedWildcardLikePrefixOnFileNameEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("a-*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedStartsWithAndLikeDropsSubsumedPrefix() {
        Expression filter = new And(
            SRC,
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("a-")),
            new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*z"))
        );
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("a-*z"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedStartsWithMetacharLiteralNotDroppedByUnrelatedLike() {
        Expression filter = new And(
            SRC,
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("a*")),
            new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a*z"))
        );
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(
            List.of(filter),
            Set.of(FileMetadataColumns.NAME),
            Set.of()
        );
        assertEquals(2, hints.size());
        assertEquals(Operator.LIKE, hints.get(0).operator());
        assertEquals(Operator.LIKE, hints.get(1).operator());
        assertEquals("a\\**", hints.get(0).values().get(0));
        assertEquals("a*z", hints.get(1).values().get(0));
    }

    public void testExtractFileNameLikeRequiresMetadataClause() {
        Expression like = new WildcardLike(SRC, unresolved(FileMetadataColumns.NAME), new WildcardPattern("*_20261118T14*"));
        assertTrue(PartitionFilterHintExtractor.extract(filterAboveExternal(like, PATH)).isEmpty());

        NamedExpression requested = MetadataAttribute.create(SRC, FileMetadataColumns.NAME);
        UnresolvedExternalRelation rel = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, PATH), Map.of(), List.of(requested));
        LogicalPlan plan = new Filter(SRC, rel, like);
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.extract(plan).get(PATH);
        assertNotNull(hints);
        assertEquals(1, hints.size());
        assertEquals(FileMetadataColumns.NAME, hints.get(0).columnName());
        assertEquals(Operator.LIKE, hints.get(0).operator());
        assertEquals("*_20261118T14*", hints.get(0).values().get(0));
    }

    public void testResolvedWildcardLikeNonPrefixOnFileNameEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*z"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("a-*z"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedWildcardLikeContainsTimestampEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("*_20261118T14*"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*_20261118T14*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedWildcardLikeEscapeEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("file\\*.parquet"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("file\\*.parquet"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedWildcardLikeSingleCharWildcardEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("file?.parquet"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("file?.parquet"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedWildcardLikeOnFilePathEmitsLike() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.PATH), new WildcardPattern("*/2026/11/18/*"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.PATH, Operator.LIKE, List.of("*/2026/11/18/*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.PATH), Set.of())
        );
    }

    public void testUnrequestedFileNameLikeEmitsNothing() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("*_20261118T14*"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of()).isEmpty());
    }

    public void testResolvedWildcardLikeNonPrefixOnPartitionKeyEmitsNothing() {
        Expression filter = new WildcardLike(SRC, keywordField("year"), new WildcardPattern("*24"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedWildcardLikePrefixOnPartitionKeyEmitsRange() {
        Expression filter = new WildcardLike(SRC, keywordField("year"), new WildcardPattern("2024*"));
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year"));
        assertEquals(Operator.GREATER_THAN_OR_EQUAL, hints.get(0).operator());
        assertEquals("2024", hints.get(0).values().get(0));
        assertEquals(Operator.LESS_THAN, hints.get(1).operator());
    }

    public void testResolvedEqualsOnAliasEmitsNothing() {
        Expression filter = new Equals(SRC, new Alias(SRC, "year", intField("year")), intLiteral(2024));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("year")).isEmpty());
    }

    public void testResolvedEmptyPrefixEmitsNothing() {
        Expression filter = new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral(""));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testResolvedOrAcrossPartitionKeysBecomesOneInPerColumn() {
        Expression filter = new Or(
            SRC,
            new And(SRC, new Equals(SRC, intField("day"), intLiteral(17)), new Equals(SRC, intField("hour"), intLiteral(23))),
            new And(SRC, new Equals(SRC, intField("day"), intLiteral(18)), new Equals(SRC, intField("hour"), intLiteral(0)))
        );
        assertEquals(
            List.of(
                new PartitionFilterHint("day", Operator.IN, List.of(17, 18)),
                new PartitionFilterHint("hour", Operator.IN, List.of(23, 0))
            ),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("day", "hour"))
        );
    }

    /** A data column is not a listing key, so inside a branch it is ignored and the partition key still narrows. */
    public void testResolvedOrIgnoresDataColumnsInsideBranches() {
        Expression filter = new Or(
            SRC,
            new And(SRC, new Equals(SRC, intField("day"), intLiteral(17)), new Equals(SRC, intField("id"), intLiteral(1))),
            new And(SRC, new Equals(SRC, intField("day"), intLiteral(18)), new Equals(SRC, intField("id"), intLiteral(2)))
        );
        assertEquals(
            List.of(new PartitionFilterHint("day", Operator.IN, List.of(17, 18))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("day"))
        );
    }

    /** A branch on a data column alone can match any file, so the {@code OR} must not narrow the listing. */
    public void testResolvedOrWithADataColumnBranchEmitsNothing() {
        Expression filter = new Or(SRC, new Equals(SRC, intField("day"), intLiteral(17)), new Equals(SRC, intField("id"), intLiteral(1)));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of("day")).isEmpty());
    }

    public void testResolvedOrOfTimestampWindowsEmitsRange() {
        Instant start1 = Instant.parse("2026-11-17T22:00:00Z");
        Instant end1 = Instant.parse("2026-11-18T00:00:00Z");
        Instant start2 = Instant.parse("2026-11-19T04:00:00Z");
        Instant end2 = Instant.parse("2026-11-19T06:00:00Z");
        Expression filter = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, datetimeField("ts"), datetimeLiteral(start1.toEpochMilli())),
                new LessThan(SRC, datetimeField("ts"), datetimeLiteral(end1.toEpochMilli()))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, datetimeField("ts"), datetimeLiteral(start2.toEpochMilli())),
                new LessThan(SRC, datetimeField("ts"), datetimeLiteral(end2.toEpochMilli()))
            )
        );
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(
            List.of(filter),
            Set.of(),
            Set.of("ts"),
            PartitionFilterHintExtractor.TEMPORAL
        );
        assertEquals("ts", hints.get(0).columnName());
        assertEquals(Operator.RANGE, hints.get(0).operator());
        assertEquals(List.of(new BoundRange(start1, true, end1, false), new BoundRange(start2, true, end2, false)), hints.get(0).values());
        assertEquals("temporal hull stays off extract so PartitionSpec cannot clip UTC windows with it", 1, hints.size());
    }

    /**
     * Quoted offset windows whose text order is not UTC order. A string hull would invert and
     * drop both; RANGE-only extract keeps Nov 17 10:00 UTC and Nov 18 10:00 UTC.
     */
    public void testQuotedOffsetWindowsSkipHullAndKeepBothFolders() {
        Expression condition = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("ts"), keywordLiteral("2026-11-17T22:00:00-12:00")),
                new LessThan(SRC, unresolved("ts"), keywordLiteral("2026-11-17T23:00:00-12:00"))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("ts"), keywordLiteral("2026-11-18T00:00:00+14:00")),
                new LessThan(SRC, unresolved("ts"), keywordLiteral("2026-11-18T01:00:00+14:00"))
            )
        );
        List<PartitionFilterHint> hints = hintsOf(condition);
        assertEquals(1, hints.size());
        assertEquals("ts", hints.get(0).columnName());
        assertEquals(Operator.RANGE, hints.get(0).operator());
        PartitionSpec spec = PartitionSpec.parse("year(ts), month(ts), day(ts), hour(ts)");
        var predicate = spec.folderRangePredicate(hints);
        assertNotNull(predicate);
        assertTrue(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "17", "hour", "10")));
        assertTrue(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "18", "hour", "10")));
        assertFalse(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "17", "hour", "22")));
        assertFalse(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "18", "hour", "0")));
    }

    /**
     * Offset-less quoted {@code LocalDateTime} windows. Without the local-date-time check,
     * extract would emit a lexical hull; RANGE-only keeps both UTC hours and the gap.
     */
    public void testQuotedOffsetlessWindowsSkipHullAndKeepBothFolders() {
        Expression condition = new Or(
            SRC,
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("ts"), keywordLiteral("2026-11-17T22:00:00")),
                new LessThan(SRC, unresolved("ts"), keywordLiteral("2026-11-18T00:00:00"))
            ),
            new And(
                SRC,
                new GreaterThanOrEqual(SRC, unresolved("ts"), keywordLiteral("2026-11-19T04:00:00")),
                new LessThan(SRC, unresolved("ts"), keywordLiteral("2026-11-19T06:00:00"))
            )
        );
        List<PartitionFilterHint> hints = hintsOf(condition);
        assertEquals(1, hints.size());
        assertEquals("ts", hints.get(0).columnName());
        assertEquals(Operator.RANGE, hints.get(0).operator());
        PartitionSpec spec = PartitionSpec.parse("year(ts), month(ts), day(ts), hour(ts)");
        var predicate = spec.folderRangePredicate(hints);
        assertNotNull(predicate);
        assertTrue(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "17", "hour", "22")));
        assertTrue(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "19", "hour", "4")));
        assertFalse(predicate.mayContain(Map.of("year", "2026", "month", "11", "day", "18", "hour", "3")));
    }

    public void testResolvedOrOfTwoPrefixesEmitsNothing() {
        // Walking OR would AND two GTE/LT ranges in matchesAllFileHints and drop every file.
        Expression filter = new Or(
            SRC,
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("a-")),
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("b-"))
        );
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testResolvedCaseInsensitiveLikeEmitsNothing() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*"), true);
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testResolvedNotLikeEmitsNothing() {
        Expression filter = new Not(SRC, new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("*_20261118T14*")));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of()).isEmpty());
    }

    public void testResolvedContainsFileNameEmitsLike() {
        Expression filter = new Contains(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("_20261118T14"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*_20261118T14*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedContainsEscapesWildcardMetacharacters() {
        Expression filter = new Contains(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("file*.parquet"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*file\\*.parquet*"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testResolvedEndsWithFileNameEmitsLike() {
        Expression filter = new EndsWith(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral(".log.gz"));
        assertEquals(
            List.of(new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*.log.gz"))),
            PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(FileMetadataColumns.NAME), Set.of())
        );
    }

    public void testUnrequestedContainsFileNameEmitsNothing() {
        Expression filter = new Contains(SRC, fileMeta(FileMetadataColumns.NAME), keywordLiteral("_20261118T14"));
        assertTrue(PartitionFilterHintExtractor.fromConjuncts(List.of(filter), Set.of(), Set.of()).isEmpty());
    }

    public void testTimeRangeDoesNotInventFileNameLike() {
        Expression filter = new Range(
            SRC,
            datetimeField(MetadataAttribute.TIMESTAMP_FIELD),
            datetimeLiteral(1L),
            true,
            datetimeLiteral(2L),
            false,
            ZoneOffset.UTC
        );
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(
            List.of(filter),
            Set.of(FileMetadataColumns.NAME),
            Set.of()
        );
        for (PartitionFilterHint hint : hints) {
            assertNotEquals(FileMetadataColumns.NAME, hint.columnName());
            assertNotEquals(Operator.LIKE, hint.operator());
        }
    }

    public void testPreprocessorFoldsNestedDateExtractOverDateTrunc() {
        UnresolvedFunction trunc = new UnresolvedFunction(
            SRC,
            "DATE_TRUNC",
            List.of(new Literal(SRC, Period.ofDays(1), DataType.DATE_PERIOD), datetimeLiteral(DASHBOARD_TS))
        );
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, unresolved("year"), dateExtract("YEAR", trunc)), PATH);

        List<PartitionFilterHint> hints = extractFolded(plan).get(PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L))), hints);
    }

    /**
     * A partition picked relative to the time of the query, the way a dashboard asks for the current year. {@code NOW()}
     * and the time span taken from it fold to the date that the query runs with, so the comparison becomes a hint that
     * narrows the listing.
     */
    public void testPreprocessorFoldsDatesRelativeToNow() {
        UnresolvedFunction now = new UnresolvedFunction(SRC, "NOW", List.of());
        long thisYear = TEST_CFG.now().atZone(ZoneOffset.UTC).getYear();

        LogicalPlan plan = filterAboveExternal(new Equals(SRC, unresolved("year"), yearFn(now)), PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(thisYear))), extractFolded(plan).get(PATH));

        Expression lastYear = new Sub(SRC, now, new Literal(SRC, Period.ofYears(1), DataType.DATE_PERIOD), TEST_CFG);
        plan = filterAboveExternal(new Equals(SRC, unresolved("year"), yearFn(lastYear)), PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(thisYear - 1))), extractFolded(plan).get(PATH));
    }

    /** A date that is parsed with a pattern, or given as milliseconds since the epoch, is a constant like any other. */
    public void testPreprocessorFoldsParsedAndNumericDates() {
        UnresolvedFunction parsed = new UnresolvedFunction(
            SRC,
            "DATE_PARSE",
            List.of(keywordLiteral("yyyy/MM/dd"), keywordLiteral("2026/07/13"))
        );
        LogicalPlan plan = filterAboveExternal(new Equals(SRC, unresolved("month"), monthFn(parsed)), PATH);
        assertEquals(List.of(new PartitionFilterHint("month", Operator.EQUALS, List.of(7L))), extractFolded(plan).get(PATH));

        UnresolvedFunction epochMillis = new UnresolvedFunction(SRC, "TO_DATETIME", List.of(new Literal(SRC, DASHBOARD_TS, DataType.LONG)));
        plan = filterAboveExternal(new Equals(SRC, unresolved("year"), yearFn(epochMillis)), PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L))), extractFolded(plan).get(PATH));
    }

    /**
     * A hint carries a bare number that the listing reads as milliseconds, so a constant in nanoseconds must not
     * become one: it would stand for a time a million times later and prune every file that matches.
     */
    public void testPreprocessorKeepsNanosecondDatesOutOfHints() {
        Literal day = keywordLiteral("2026-07-13T00:00:00Z");
        UnresolvedFunction nanos = new UnresolvedFunction(SRC, "TO_DATE_NANOS", List.of(day));
        UnresolvedFunction millis = new UnresolvedFunction(SRC, "TO_DATETIME", List.of(day));

        LogicalPlan plan = filterAboveExternal(new GreaterThanOrEqual(SRC, unresolved("modified"), millis), PATH);
        assertEquals(
            List.of(new PartitionFilterHint("modified", Operator.GREATER_THAN_OR_EQUAL, List.of(DASHBOARD_TS))),
            extractFolded(plan).get(PATH)
        );

        plan = filterAboveExternal(new GreaterThanOrEqual(SRC, unresolved("modified"), nanos), PATH);
        assertNull(extractFolded(plan).get(PATH));
        plan = filterAboveExternal(new LessThan(SRC, nanos, unresolved("modified")), PATH);
        assertNull(extractFolded(plan).get(PATH));
        plan = filterAboveExternal(new In(SRC, unresolved("modified"), List.of(millis, nanos)), PATH);
        assertNull(extractFolded(plan).get(PATH));

        // The year of a nanosecond date is a plain number, and still a hint.
        plan = filterAboveExternal(new Equals(SRC, unresolved("year"), yearFn(nanos)), PATH);
        assertEquals(List.of(new PartitionFilterHint("year", Operator.EQUALS, List.of(2026L))), extractFolded(plan).get(PATH));
    }

    private static final String PATH = "s3://bucket/data/*.parquet";
    private static final long DASHBOARD_TS = Instant.parse("2026-07-13T00:00:00Z").toEpochMilli();
    private static final EsqlFunctionRegistry FUNCTION_REGISTRY = new EsqlFunctionRegistry();

    private static UnresolvedExternalRelation externalRelation(String path) {
        return new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, path), Map.of());
    }

    private static LogicalPlan filterAboveExternal(Expression condition, String path) {
        UnresolvedExternalRelation rel = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, path), Map.of());
        return new Filter(SRC, rel, condition);
    }

    private static UnresolvedAttribute unresolved(String name) {
        return new UnresolvedAttribute(SRC, name);
    }

    private static Expression unresolvedEquals(String column, int value) {
        return new Equals(SRC, unresolved(column), intLiteral(value));
    }

    /** The hints a single filter over {@link #PATH} yields. */
    private static List<PartitionFilterHint> hintsOf(Expression condition) {
        return PartitionFilterHintExtractor.extract(filterAboveExternal(condition, PATH)).get(PATH);
    }

    private static FieldAttribute intField(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static FieldAttribute datetimeField(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static FieldAttribute dateNanosField(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.DATE_NANOS, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static FieldAttribute keywordField(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static ExternalMetadataAttribute fileMeta(String name) {
        return new ExternalMetadataAttribute(SRC, name, DataType.KEYWORD);
    }

    private static Literal intLiteral(int value) {
        return new Literal(SRC, value, DataType.INTEGER);
    }

    private static Literal keywordLiteral(String value) {
        return Literal.keyword(SRC, value);
    }

    private static Literal datetimeLiteral(long millis) {
        return new Literal(SRC, millis, DataType.DATETIME);
    }

    private static UnresolvedFunction dateExtract(String chrono, Expression date) {
        return new UnresolvedFunction(SRC, "DATE_EXTRACT", List.of(Literal.keyword(SRC, chrono), date));
    }

    private static UnresolvedFunction yearFn(Expression date) {
        return new UnresolvedFunction(SRC, "YEAR", List.of(date));
    }

    private static UnresolvedFunction monthFn(Expression date) {
        return new UnresolvedFunction(SRC, "MONTH", List.of(date));
    }

    private static LogicalPlan foldForListing(LogicalPlan plan) {
        return FoldDateFunctionFiltersForListing.fold(plan, TEST_CFG, FUNCTION_REGISTRY);
    }

    private static Map<String, List<PartitionFilterHint>> extractFolded(LogicalPlan plan) {
        return PartitionFilterHintExtractor.extract(foldForListing(plan));
    }
}
