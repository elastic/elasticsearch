/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalsOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.greaterThanOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.greaterThanOrEqualOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.lessThanOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.lessThanOrEqualOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.notEqualsOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.of;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch.AMBIGUOUS;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch.MATCH;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch.MISS;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.classifyExpression;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.classifySplit;
import static org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.compareValues;

public class SplitFilterClassifierTests extends ESTestCase {

    private static final String COL = "age";
    private static final ReferenceAttribute AGE = referenceAttribute(COL, DataType.LONG);

    /** Standard stats: age in [10, 20], 100 rows, no nulls. */
    private static final SplitStats STATS_10_20 = colStats(COL, 10L, 20L, 100L, 0L);
    /** Stats: age in [30, 50], 100 rows, no nulls. */
    private static final SplitStats STATS_30_50 = colStats(COL, 30L, 50L, 100L, 0L);
    /** Stats: constant column age = 42, 100 rows, no nulls. */
    private static final SplitStats STATS_CONST_42 = colStats(COL, 42L, 42L, 100L, 0L);

    // --- GreaterThan ---

    public void testGreaterThanMatch() {
        assertEquals(MATCH, classify(greaterThanOf(AGE, of(5L)), STATS_10_20));
    }

    public void testGreaterThanMiss() {
        assertEquals(MISS, classify(greaterThanOf(AGE, of(25L)), STATS_10_20));
    }

    public void testGreaterThanMissAtBoundary() {
        assertEquals(MISS, classify(greaterThanOf(AGE, of(20L)), STATS_10_20));
    }

    public void testGreaterThanAmbiguous() {
        assertEquals(AMBIGUOUS, classify(greaterThanOf(AGE, of(15L)), STATS_10_20));
    }

    public void testGreaterThanAmbiguousWithNulls() {
        var stats = colStats(COL, 10L, 20L, 100L, 5L);
        assertEquals(AMBIGUOUS, classify(greaterThanOf(AGE, of(5L)), stats));
    }

    // --- GreaterThanOrEqual ---

    public void testGreaterThanOrEqualMatch() {
        assertEquals(MATCH, classify(greaterThanOrEqualOf(AGE, of(10L)), STATS_10_20));
    }

    public void testGreaterThanOrEqualMiss() {
        assertEquals(MISS, classify(greaterThanOrEqualOf(AGE, of(21L)), STATS_10_20));
    }

    public void testGreaterThanOrEqualAmbiguous() {
        assertEquals(AMBIGUOUS, classify(greaterThanOrEqualOf(AGE, of(15L)), STATS_10_20));
    }

    // --- LessThan ---

    public void testLessThanMatch() {
        assertEquals(MATCH, classify(lessThanOf(AGE, of(25L)), STATS_10_20));
    }

    public void testLessThanMiss() {
        assertEquals(MISS, classify(lessThanOf(AGE, of(5L)), STATS_10_20));
    }

    public void testLessThanMissAtBoundary() {
        assertEquals(MISS, classify(lessThanOf(AGE, of(10L)), STATS_10_20));
    }

    public void testLessThanAmbiguous() {
        assertEquals(AMBIGUOUS, classify(lessThanOf(AGE, of(15L)), STATS_10_20));
    }

    // --- LessThanOrEqual ---

    public void testLessThanOrEqualMatch() {
        assertEquals(MATCH, classify(lessThanOrEqualOf(AGE, of(20L)), STATS_10_20));
    }

    public void testLessThanOrEqualMiss() {
        assertEquals(MISS, classify(lessThanOrEqualOf(AGE, of(9L)), STATS_10_20));
    }

    // --- Equals ---

    public void testEqualsMatch() {
        assertEquals(MATCH, classify(equalsOf(AGE, of(42L)), STATS_CONST_42));
    }

    public void testEqualsMissBelowRange() {
        assertEquals(MISS, classify(equalsOf(AGE, of(5L)), STATS_10_20));
    }

    public void testEqualsMissAboveRange() {
        assertEquals(MISS, classify(equalsOf(AGE, of(25L)), STATS_10_20));
    }

    public void testEqualsAmbiguous() {
        assertEquals(AMBIGUOUS, classify(equalsOf(AGE, of(15L)), STATS_10_20));
    }

    // --- NotEquals ---

    public void testNotEqualsMatch() {
        assertEquals(MATCH, classify(notEqualsOf(AGE, of(99L)), STATS_CONST_42));
    }

    public void testNotEqualsMatchWhenLiteralOutsideRange() {
        assertEquals(MATCH, classify(notEqualsOf(AGE, of(99L)), STATS_10_20));
        assertEquals(MATCH, classify(notEqualsOf(AGE, of(5L)), STATS_10_20));
    }

    public void testNotEqualsOutsideRangeStaysAmbiguousWhenColumnHasNulls() {
        assertEquals(AMBIGUOUS, classify(notEqualsOf(AGE, of(99L)), colStats(COL, 10L, 20L, 100L, 5L)));
    }

    public void testNotEqualsOutsideRangeStaysAmbiguousWhenMultivalued() {
        assertEquals(AMBIGUOUS, classify(notEqualsOf(AGE, of(99L)), colStats(COL, 10L, 20L, 100L, 0L, 150L)));
    }

    public void testNotEqualsAtRangeBoundaryIsAmbiguous() {
        assertEquals(AMBIGUOUS, classify(notEqualsOf(AGE, of(10L)), STATS_10_20));
        assertEquals(AMBIGUOUS, classify(notEqualsOf(AGE, of(20L)), STATS_10_20));
    }

    public void testNotEqualsOutsideRangeMatchesDoubleColumn() {
        ReferenceAttribute score = referenceAttribute("score", DataType.DOUBLE);
        assertEquals(MATCH, classify(notEqualsOf(score, of(99.0)), colStats("score", 5.0, 9.0, 100L, 0L)));
    }

    public void testNotEqualsMiss() {
        assertEquals(MISS, classify(notEqualsOf(AGE, of(42L)), STATS_CONST_42));
    }

    public void testNotEqualsAmbiguous() {
        assertEquals(AMBIGUOUS, classify(notEqualsOf(AGE, of(15L)), STATS_10_20));
    }

    // --- Reversed operand order (literal on left) ---

    public void testReversedGreaterThan() {
        // 25 > age => age < 25
        assertEquals(MATCH, classify(greaterThanOf(of(25L), AGE), STATS_10_20));
    }

    public void testReversedLessThan() {
        // 5 < age => age > 5
        assertEquals(MATCH, classify(lessThanOf(of(5L), AGE), STATS_10_20));
    }

    // --- AND conjunction ---

    public void testClassifySplitSingleConjunctRewritesMixedLiteral() {
        // size==1 must rewrite like the multi-conjunct path; else mixed stays AMBIGUOUS via
        // disagreeingPushdownLiteral. age < 5.5 → age <= 5 is MISS against [10, 20].
        Expression mixed = lessThanOf(AGE, of(5.5));
        assertEquals(MISS, classifySplit(List.of(mixed), STATS_10_20, true));
        assertEquals(MISS, classifySplit(List.of(mixed, greaterThanOrEqualOf(AGE, of(10L))), STATS_10_20, true));
    }

    public void testConjunctionAllMatch() {
        assertEquals(MATCH, classifySplit(List.of(greaterThanOrEqualOf(AGE, of(10L)), lessThanOrEqualOf(AGE, of(20L))), STATS_10_20, true));
    }

    public void testConjunctionOneMiss() {
        assertEquals(MISS, classifySplit(List.of(greaterThanOrEqualOf(AGE, of(10L)), lessThanOf(AGE, of(5L))), STATS_10_20, true));
    }

    public void testConjunctionMixedMatchAndAmbiguous() {
        assertEquals(AMBIGUOUS, classifySplit(List.of(greaterThanOrEqualOf(AGE, of(10L)), lessThanOf(AGE, of(15L))), STATS_10_20, true));
    }

    // --- Edge cases ---

    public void testEmptyConjuncts() {
        assertEquals(AMBIGUOUS, classifySplit(List.of(), STATS_10_20, true));
    }

    public void testNullStats() {
        assertEquals(AMBIGUOUS, classifySplit(List.of(greaterThanOf(AGE, of(5L))), null, true));
    }

    public void testEmptyStats() {
        assertEquals(AMBIGUOUS, classifyExpression(greaterThanOf(AGE, of(5L)), SplitStats.EMPTY, true));
    }

    public void testMissingColumnStats() {
        SplitStats stats = new SplitStats.Builder().rowCount(100).build();
        assertEquals(AMBIGUOUS, classify(greaterThanOf(AGE, of(5L)), stats));
    }

    public void testMissingNullCount() {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int col = builder.addColumn("age");
        builder.min(col, 10L);
        builder.max(col, 20L);
        SplitStats stats = builder.build();
        assertEquals(AMBIGUOUS, classify(greaterThanOf(AGE, of(5L)), stats));
    }

    public void testMissDoesNotRequireNullCount() {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int col = builder.addColumn("age");
        builder.min(col, 10L);
        builder.max(col, 20L);
        SplitStats stats = builder.build();
        assertEquals(MISS, classify(greaterThanOf(AGE, of(25L)), stats));
    }

    // --- Type coercion ---

    public void testIntegerStatLongLiteral() {
        var stats = colStats(COL, 10, 20, 100L, 0L);
        assertEquals(MATCH, classify(greaterThanOf(AGE, of(5L)), stats));
    }

    public void testDoubleStats() {
        ReferenceAttribute score = referenceAttribute("score", DataType.DOUBLE);
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int scoreCol = builder.addColumn("score", 0L, 1.5, 9.5, -1);
        builder.valueCount(scoreCol, 100); // single-valued (one value per row) — required for comparison MATCH
        SplitStats stats = builder.build();
        // min/max omit NaN, so a DOUBLE MATCH would over-count; MISS is still sound.
        assertEquals(AMBIGUOUS, classify(greaterThanOf(score, of(0.5)), stats));
        assertEquals(MISS, classify(greaterThanOf(score, of(10.0)), stats));
    }

    /**
     * File-format min/max omit IEEE NaN. Conservative DOUBLE/FLOAT classification: ordered/eq/IN
     * MATCH is forbidden (NaN fails those comparisons), {@code !=} MISS is forbidden (NaN != lit
     * is true). INTEGER fixtures above are unchanged.
     */
    public void testFloatingStatsMayHideNaN() {
        ReferenceAttribute score = referenceAttribute("score", DataType.DOUBLE);
        SplitStats constFive = colStats("score", 5.0, 5.0, 100L, 0L);
        assertEquals(AMBIGUOUS, classify(notEqualsOf(score, of(5.0)), constFive));
        assertEquals(AMBIGUOUS, classify(greaterThanOf(score, of(4.0)), constFive));
        assertEquals(MISS, classify(lessThanOf(score, of(4.0)), constFive));
        assertEquals(AMBIGUOUS, classify(not(greaterThanOf(score, of(4.0))), constFive));
        // != MATCH stays valid: a hidden NaN also satisfies != 4.
        assertEquals(MATCH, classify(notEqualsOf(score, of(4.0)), constFive));
        assertEquals(AMBIGUOUS, classify(equalsOf(score, of(5.0)), constFive));
        assertEquals(AMBIGUOUS, classify(in(score, of(5.0)), constFive));

        ReferenceAttribute f = referenceAttribute("f", DataType.FLOAT);
        SplitStats floatFive = colStats("f", 5.0f, 5.0f, 100L, 0L);
        assertEquals(AMBIGUOUS, classify(greaterThanOf(f, of(4.0f)), floatFive));
        assertEquals(MISS, classify(lessThanOf(f, of(4.0f)), floatFive));
        assertEquals(AMBIGUOUS, classify(notEqualsOf(f, of(5.0f)), floatFive));
        assertEquals(MATCH, classify(notEqualsOf(f, of(4.0f)), floatFive));

        // In.process uses Double.compare, so a hidden NaN matches IN (NaN). Cannot MISS.
        assertEquals(AMBIGUOUS, classify(in(score, of(Double.NaN), of(9.0)), constFive));
        assertEquals(MISS, classify(in(score, of(9.0)), constFive));

        // Finite extrema contained in the range would MATCH without NaN; DOUBLE MATCH is withheld.
        assertEquals(AMBIGUOUS, classify(new MvInRange(Source.EMPTY, score, of(4.0), of(6.0)), constFive));
        assertEquals(MISS, classify(new MvInRange(Source.EMPTY, score, of(6.0), of(9.0)), constFive));

        // Extrema that are themselves NaN cannot MATCH or MISS (Double.compare orders NaN largest).
        SplitStats nanBounds = colStats("score", Double.NaN, Double.NaN, 100L, 0L);
        assertEquals(AMBIGUOUS, classify(notEqualsOf(score, of(5.0)), nanBounds));
        assertEquals(AMBIGUOUS, classify(lessThanOf(score, of(10.0)), nanBounds));
        assertEquals(AMBIGUOUS, classify(greaterThanOf(score, of(0.0)), nanBounds));
    }

    public void testStringStats() {
        ReferenceAttribute name = referenceAttribute("name", DataType.KEYWORD);
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int nameCol = builder.addColumn("name", 0L, "alice", "charlie", -1);
        builder.valueCount(nameCol, 100); // single-valued (one value per row) — required for comparison MATCH
        SplitStats stats = builder.build();
        assertEquals(MATCH, classify(greaterThanOf(name, of("aaron")), stats));
    }

    /**
     * A withheld text extremum leaves the column with one end, which
     * {@code esql.external.cache.stats.max_extremum_size} makes routine. The classifier stays AMBIGUOUS on
     * every predicate that reads the extrema, for two different reasons. In the first group the end present
     * would decide each literal soundly, so AMBIGUOUS is a deliberate conservatism rather than a safety
     * requirement, and what those cases pin is the behaviour the docs promise -- a withheld end costs the
     * short-circuit -- so an optimisation that started deciding from a single end would have to change them
     * and say why. In the last two the end present settles nothing, so AMBIGUOUS is the only sound answer
     * and any such optimisation still has to return it.
     */
    public void testAOneSidedTextExtremumStaysAmbiguous() {
        ReferenceAttribute note = referenceAttribute("note", DataType.KEYWORD);
        SplitStats withMin = oneSidedNote("alice", null);
        SplitStats withMax = oneSidedNote(null, "charlie");

        assertEquals(AMBIGUOUS, classify(greaterThanOf(note, of("aaron")), withMin));
        assertEquals(AMBIGUOUS, classify(greaterThanOrEqualOf(note, of("aaron")), withMin));
        assertEquals(AMBIGUOUS, classify(lessThanOf(note, of("aaron")), withMin));
        assertEquals(AMBIGUOUS, classify(equalsOf(note, of("aaron")), withMin));
        assertEquals(AMBIGUOUS, classify(notEqualsOf(note, of("aaron")), withMin));
        assertEquals(AMBIGUOUS, classify(in(note, of("aaron")), withMin));

        assertEquals(AMBIGUOUS, classify(greaterThanOf(note, of("delta")), withMax));
        assertEquals(AMBIGUOUS, classify(lessThanOf(note, of("delta")), withMax));
        assertEquals(AMBIGUOUS, classify(lessThanOrEqualOf(note, of("delta")), withMax));
        assertEquals(AMBIGUOUS, classify(equalsOf(note, of("delta")), withMax));
        assertEquals(AMBIGUOUS, classify(in(note, of("delta")), withMax));

        assertEquals(AMBIGUOUS, classify(greaterThanOf(note, of("zulu")), withMin));
        assertEquals(AMBIGUOUS, classify(greaterThanOf(note, of("aaron")), withMax));
    }

    /** A 100-row {@code note} column with no nulls, publishing only the end that is not {@code null}. */
    private static SplitStats oneSidedNote(Object min, Object max) {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int col = builder.addColumn("note", 0L, min, max, -1);
        builder.valueCount(col, 100);
        return builder.build();
    }

    // --- Or ---

    public void testOrBothMatch() {
        assertEquals(MATCH, classify(or(greaterThanOf(AGE, of(20L)), lessThanOf(AGE, of(60L))), STATS_30_50));
    }

    public void testOrLeftMatchRightMiss() {
        assertEquals(MATCH, classify(or(greaterThanOf(AGE, of(20L)), lessThanOf(AGE, of(10L))), STATS_30_50));
    }

    public void testOrLeftMissRightMatch() {
        assertEquals(MATCH, classify(or(greaterThanOf(AGE, of(60L)), lessThanOf(AGE, of(60L))), STATS_30_50));
    }

    public void testOrBothMiss() {
        assertEquals(MISS, classify(or(greaterThanOf(AGE, of(60L)), lessThanOf(AGE, of(20L))), STATS_30_50));
    }

    public void testOrOneAmbiguous() {
        assertEquals(AMBIGUOUS, classify(or(greaterThanOf(AGE, of(40L)), lessThanOf(AGE, of(20L))), STATS_30_50));
    }

    public void testOrBothAmbiguous() {
        assertEquals(AMBIGUOUS, classify(or(greaterThanOf(AGE, of(35L)), lessThanOf(AGE, of(45L))), STATS_30_50));
    }

    // --- Not ---

    public void testNotOfMatchBecomesMiss() {
        assertEquals(MISS, classify(not(greaterThanOf(AGE, of(20L))), STATS_30_50));
    }

    public void testNotOfMissBecomesAmbiguous() {
        assertEquals(AMBIGUOUS, classify(not(greaterThanOf(AGE, of(60L))), STATS_30_50));
    }

    public void testNotOfAmbiguousStaysAmbiguous() {
        assertEquals(AMBIGUOUS, classify(not(greaterThanOf(AGE, of(40L))), STATS_30_50));
    }

    public void testNotNotOfMatch() {
        assertEquals(AMBIGUOUS, classify(not(not(greaterThanOf(AGE, of(20L)))), STATS_30_50));
    }

    // --- Nested And/Or/Not ---

    public void testAndInsideOr() {
        Expression filter = or(and(greaterThanOf(AGE, of(20L)), lessThanOf(AGE, of(60L))), greaterThanOf(AGE, of(70L)));
        assertEquals(MATCH, classify(filter, STATS_30_50));
    }

    public void testOrInsideAnd() {
        Expression filter = and(or(greaterThanOf(AGE, of(60L)), lessThanOf(AGE, of(20L))), greaterThanOf(AGE, of(20L)));
        assertEquals(MISS, classify(filter, STATS_30_50));
    }

    public void testNotInsideOr() {
        assertEquals(MATCH, classify(or(not(greaterThanOf(AGE, of(60L))), greaterThanOf(AGE, of(20L))), STATS_30_50));
    }

    // --- IS NULL ---

    public void testIsNullMissWhenNoNulls() {
        assertEquals(MISS, classify(isNull(AGE), STATS_30_50));
    }

    public void testIsNullMatchWhenAllNull() {
        assertEquals(MATCH, classify(isNull(AGE), colStats(COL, 30L, 50L, 100L, 100L)));
    }

    public void testIsNullAmbiguousWhenSomeNulls() {
        assertEquals(AMBIGUOUS, classify(isNull(AGE), colStats(COL, 30L, 50L, 100L, 50L)));
    }

    public void testIsNullAmbiguousWhenNoNullCount() {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100);
        int col = builder.addColumn("age");
        builder.min(col, 30L);
        builder.max(col, 50L);
        SplitStats stats = builder.build();
        assertEquals(AMBIGUOUS, classify(isNull(AGE), stats));
    }

    /**
     * WRONG-DATA regression: for a format WITHOUT implicit nulls (partially-harvested text stats), an
     * ABSENT column means "not harvested" — its null count is unknowable, NOT rowCount. Classifying it
     * as all-null would MATCH {@code IS NULL} (COUNT(*) served as N where the truth is 0) or MISS
     * {@code IS NOT NULL} (COUNT(*) served as 0 where the truth is N). Both must be AMBIGUOUS so the
     * engine re-scans. Under implicit nulls (footer formats) the all-null classification stays correct.
     */
    public void testIsNullFamilyAmbiguousForUnharvestedTextColumn() {
        // Stats harvested only for "other" — the filtered column "age" was never observed.
        SplitStats partial = colStats("other", 1L, 9L, 100L, 0L);
        assertEquals(AMBIGUOUS, classifyExpression(isNull(AGE), partial, false));
        assertEquals(AMBIGUOUS, classifyExpression(isNotNull(AGE), partial, false));
        // Footer semantics: absent == all-null stays classifiable.
        assertEquals(MATCH, classifyExpression(isNull(AGE), partial, true));
        assertEquals(MISS, classifyExpression(isNotNull(AGE), partial, true));
        // A column the text harvest DID observe classifies normally without implicit nulls.
        SplitStats harvested = colStats(COL, 30L, 50L, 100L, 0L);
        assertEquals(MISS, classifyExpression(isNull(AGE), harvested, false));
        assertEquals(MATCH, classifyExpression(isNotNull(AGE), harvested, false));
    }

    // --- IS NOT NULL ---

    /** An unsupported column reads as null in every row, also from a file whose statistics count values for it. */
    public void testNullChecksOnAnUnsupportedColumnIgnoreTheStatistics() {
        ReferenceAttribute unsupported = referenceAttribute(COL, DataType.UNSUPPORTED);
        for (long nulls : new long[] { 0L, 50L, 100L }) {
            SplitStats stats = colStats(COL, 30L, 50L, 100L, nulls);
            boolean implicitNulls = randomBoolean();
            assertEquals(MATCH, classifyExpression(isNull(unsupported), stats, implicitNulls));
            assertEquals(MISS, classifyExpression(isNotNull(unsupported), stats, implicitNulls));
        }
    }

    public void testIsNotNullMatchWhenNoNulls() {
        assertEquals(MATCH, classify(isNotNull(AGE), STATS_30_50));
    }

    public void testIsNotNullMissWhenAllNull() {
        assertEquals(MISS, classify(isNotNull(AGE), colStats(COL, 30L, 50L, 100L, 100L)));
    }

    public void testIsNotNullAmbiguousWhenSomeNulls() {
        assertEquals(AMBIGUOUS, classify(isNotNull(AGE), colStats(COL, 30L, 50L, 100L, 50L)));
    }

    // --- IN ---

    public void testInMissAllLiteralsOutOfRange() {
        assertEquals(MISS, classify(in(AGE, of(10L), of(15L), of(60L)), STATS_30_50));
    }

    public void testInAmbiguousWhenLiteralInRange() {
        assertEquals(AMBIGUOUS, classify(in(AGE, of(10L), of(40L), of(60L)), STATS_30_50));
    }

    public void testInMatchWhenConstantColumnEqualsLiteral() {
        assertEquals(MATCH, classify(in(AGE, of(10L), of(42L), of(60L)), STATS_CONST_42));
    }

    public void testInAmbiguousWhenConstantColumnNotInList() {
        assertEquals(MISS, classify(in(AGE, of(10L), of(20L), of(60L)), STATS_CONST_42));
    }

    public void testInAmbiguousWithNulls() {
        assertEquals(AMBIGUOUS, classify(in(AGE, of(42L)), colStats(COL, 42L, 42L, 100L, 5L)));
    }

    public void testInWithAndFilter() {
        Expression filter = and(in(AGE, of(10L), of(15L)), greaterThanOf(AGE, of(20L)));
        assertEquals(MISS, classify(filter, STATS_30_50));
    }

    public void testMixedDateLiteralOnDateNanosConvertsAndMatches() {
        long millis = 1_767_312_000_000L;
        long nanos = 1_767_312_000_000_000_000L;
        ReferenceAttribute ts = referenceAttribute("ts", DataType.DATE_NANOS);
        SplitStats stats = colStats("ts", nanos, nanos, 1L, 0L);
        Literal dateLit = new Literal(Source.EMPTY, millis, DataType.DATETIME);
        assertEquals(MATCH, classify(equalsOf(ts, dateLit), stats));
        assertEquals(MATCH, classify(lessThanOrEqualOf(ts, dateLit), stats));
    }

    public void testMatchingDateNanosLiteralStillMatches() {
        long nanos = 1_767_312_000_000_000_000L;
        ReferenceAttribute ts = referenceAttribute("ts", DataType.DATE_NANOS);
        SplitStats stats = colStats("ts", nanos, nanos, 1L, 0L);
        Literal nanosLit = new Literal(Source.EMPTY, nanos, DataType.DATE_NANOS);
        assertEquals(MATCH, classify(equalsOf(ts, nanosLit), stats));
        assertEquals(MATCH, classify(lessThanOrEqualOf(ts, nanosLit), stats));
    }

    public void testMixedIntegerLessThanDoubleConvertsAndMatches() {
        ReferenceAttribute id = referenceAttribute("id", DataType.INTEGER);
        SplitStats stats = colStats("id", 5, 5, 1L, 0L);
        assertEquals(MATCH, classify(lessThanOf(id, of(5.5)), stats));
    }

    public void testMatchingIntegerLiteralStillMatches() {
        ReferenceAttribute id = referenceAttribute("id", DataType.INTEGER);
        SplitStats stats = colStats("id", 5, 5, 1L, 0L);
        assertEquals(MATCH, classify(equalsOf(id, of(5)), stats));
        assertEquals(MATCH, classify(lessThanOf(id, of(10)), stats));
    }

    public void testMixedDateLiteralInOnDateNanosConvertsAndMatches() {
        long millis = 1_767_312_000_000L;
        long nanos = 1_767_312_000_000_000_000L;
        ReferenceAttribute ts = referenceAttribute("ts", DataType.DATE_NANOS);
        SplitStats stats = colStats("ts", nanos, nanos, 1L, 0L);
        Literal dateLit = new Literal(Source.EMPTY, millis, DataType.DATETIME);
        assertEquals(MATCH, classify(in(ts, dateLit), stats));
    }

    public void testMatchingDateNanosLiteralInStillMatches() {
        long nanos = 1_767_312_000_000_000_000L;
        ReferenceAttribute ts = referenceAttribute("ts", DataType.DATE_NANOS);
        SplitStats stats = colStats("ts", nanos, nanos, 1L, 0L);
        Literal nanosLit = new Literal(Source.EMPTY, nanos, DataType.DATE_NANOS);
        assertEquals(MATCH, classify(in(ts, nanosLit), stats));
    }

    public void testMixedIntegerInDoubleConverts() {
        ReferenceAttribute id = referenceAttribute("id", DataType.INTEGER);
        SplitStats stats = colStats("id", 5, 5, 1L, 0L);
        // IN (5.5) alone → contradiction → MISS
        assertEquals(MISS, classify(in(id, of(5.5)), stats));
        // IN (5, 5.5) → drop 5.5 → equals 5 → MATCH
        assertEquals(MATCH, classify(in(id, of(5), of(5.5)), stats));
    }

    public void testMatchingIntegerLiteralInStillMatches() {
        ReferenceAttribute id = referenceAttribute("id", DataType.INTEGER);
        SplitStats stats = colStats("id", 5, 5, 1L, 0L);
        assertEquals(MATCH, classify(in(id, of(5)), stats));
    }

    // --- compareValues ---

    public void testCompareValuesLongs() {
        assertEquals(-1, Integer.signum(compareValues(5L, 10L)));
        assertEquals(0, compareValues(10L, 10L));
        assertEquals(1, Integer.signum(compareValues(15L, 10L)));
    }

    public void testCompareValuesIntAndLong() {
        assertEquals(0, compareValues(10, 10L));
        assertEquals(-1, Integer.signum(compareValues(5, 10L)));
    }

    public void testCompareValuesDoubles() {
        assertEquals(-1, Integer.signum(compareValues(1.5, 2.5)));
        assertEquals(0, compareValues(1.5, 1.5));
    }

    public void testCompareValuesSignedZeros() {
        assertEquals(0, compareValues(-0.0, 0.0));
        assertEquals(0, compareValues(0.0, -0.0));
    }

    public void testEqualsKeepsOppositeSignZero() {
        ReferenceAttribute score = referenceAttribute("score", DataType.DOUBLE);
        SplitStats negZero = colStats("score", -0.0, -0.0, 10L, 0L);
        // DOUBLE MATCH is withheld (NaN may hide); opposite-sign zeros still MISS for > 0.0.
        assertEquals(AMBIGUOUS, classify(equalsOf(score, of(0.0)), negZero));
        assertEquals(AMBIGUOUS, classify(greaterThanOrEqualOf(score, of(0.0)), negZero));
        assertEquals(MISS, classify(greaterThanOf(score, of(0.0)), negZero));
    }

    public void testInLeavesOppositeSignZeroUnknown() {
        ReferenceAttribute score = referenceAttribute("score", DataType.DOUBLE);
        SplitStats negZero = colStats("score", -0.0, -0.0, 10L, 0L);
        assertEquals(AMBIGUOUS, classify(in(score, of(0.0)), negZero));
        // Same-sign IN would MATCH without NaN; DOUBLE MATCH is withheld.
        assertEquals(AMBIGUOUS, classify(in(score, of(-0.0)), negZero));
    }

    public void testCompareValuesNull() {
        assertEquals(Integer.MIN_VALUE, compareValues(null, 10L));
        assertEquals(Integer.MIN_VALUE, compareValues(10L, null));
    }

    // --- helpers ---

    private static SplitFilterClassifier.SplitMatch classify(Expression filter, SplitStats stats) {
        return classifyExpression(filter, stats, true);
    }

    private static SplitStats colStats(String colName, Object min, Object max, long rowCount, long nullCount) {
        // Single-valued: value_count == rowCount - nullCount (one value per non-null row). A comparison MATCH is
        // only sound for single-valued columns, so the classifier requires this; these fixtures model that reality.
        return colStats(colName, min, max, rowCount, nullCount, rowCount - nullCount);
    }

    private static SplitStats colStats(String colName, Object min, Object max, long rowCount, long nullCount, long valueCount) {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(rowCount);
        int col = builder.addColumn(colName);
        builder.nullCount(col, nullCount);
        builder.valueCount(col, valueCount);
        builder.min(col, min);
        builder.max(col, max);
        return builder.build();
    }

    // --- mv_in_range ---

    public void testMvInRangeMissBelow() {
        assertEquals(MISS, classify(mvInRange(5L, 9L), STATS_10_20));
    }

    public void testMvInRangeMissAbove() {
        assertEquals(MISS, classify(mvInRange(21L, 30L), STATS_10_20));
    }

    public void testMvInRangeMissExclusiveLowerOnMax() {
        // [10,20] vs (20, 30] — max sits on the excluded lower bound.
        assertEquals(MISS, classify(mvInRange(20L, 30L, false, true), STATS_10_20));
    }

    public void testMvInRangeAmbiguousOverlap() {
        assertEquals(AMBIGUOUS, classify(mvInRange(15L, 25L), STATS_10_20));
    }

    public void testMvInRangeMatchContained() {
        assertEquals(MATCH, classify(mvInRange(5L, 25L), STATS_10_20));
    }

    public void testMvInRangeAllNullIsMiss() {
        var stats = colStats(COL, 10L, 20L, 100L, 100L);
        assertEquals(MISS, classify(mvInRange(5L, 25L), stats));
    }

    public void testMvInRangeMultivaluedStillMissesWhenDisjoint() {
        SplitStats mv = colStats(COL, 10L, 20L, 100L, 0L, 150L);
        assertEquals(MISS, classify(mvInRange(30L, 40L), mv));
        assertEquals(AMBIGUOUS, classify(mvInRange(5L, 25L), mv));
    }

    public void testComparisonOnMultivaluedColumnIsAmbiguousNotMatch() {
        // B3 (elastic/elasticsearch#150920): a MULTIVALUED column's comparison evaluates to NULL in the engine
        // (e.g. [5,5] == 5 -> NULL, so the row does NOT match), yet min==max would classify MATCH and serve the
        // full count -> an over-count. A split where value_count > rowCount - nullCount (some row has >1 value)
        // must NOT MATCH a comparison/IN -> AMBIGUOUS (the engine re-scans). MISS stays sound.
        SplitStats mv = colStats(COL, 10L, 20L, 100L, 0L, 150L); // 100 rows, 0 nulls, 150 values -> multivalued
        assertEquals(AMBIGUOUS, classify(greaterThanOf(AGE, of(5L)), mv)); // min 10 > 5 -> MATCH if single-valued
        assertEquals(AMBIGUOUS, classify(equalsOf(AGE, of(15L)), colStats(COL, 15L, 15L, 100L, 0L, 200L))); // == on MV
        // MISS is still sound on a multivalued column (every value out of range -> no row can match).
        assertEquals(MISS, classify(greaterThanOf(AGE, of(25L)), mv));
    }

    private static Expression or(Expression left, Expression right) {
        return new Or(Source.EMPTY, left, right);
    }

    private static Expression not(Expression child) {
        return new Not(Source.EMPTY, child);
    }

    private static Expression and(Expression left, Expression right) {
        return new And(Source.EMPTY, left, right);
    }

    private static Expression isNull(Expression child) {
        return new IsNull(Source.EMPTY, child);
    }

    private static Expression isNotNull(Expression child) {
        return new IsNotNull(Source.EMPTY, child);
    }

    private static Expression in(Expression value, Literal... list) {
        return new In(Source.EMPTY, value, List.of(list));
    }

    private static Expression mvInRange(long lower, long upper) {
        return new MvInRange(Source.EMPTY, AGE, of(lower), of(upper));
    }

    private static Expression mvInRange(long lower, long upper, boolean includeLower, boolean includeUpper) {
        return new MvInRange(
            Source.EMPTY,
            AGE,
            of(lower),
            of(upper),
            new MapExpression(
                Source.EMPTY,
                List.of(
                    Literal.keyword(Source.EMPTY, "include_lower"),
                    new Literal(Source.EMPTY, includeLower, DataType.BOOLEAN),
                    Literal.keyword(Source.EMPTY, "include_upper"),
                    new Literal(Source.EMPTY, includeUpper, DataType.BOOLEAN)
                )
            )
        );
    }
}
