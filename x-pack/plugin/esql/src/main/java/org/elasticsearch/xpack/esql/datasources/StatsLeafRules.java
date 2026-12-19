/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

/**
 * The single definition of "min/max prove every row satisfies {@code column op literal}" for the
 * comparison leaves. It is shared by the stats-driven consumers that must agree on it: the planner's
 * split classifier, and the Parquet trivially-passes checker and dictionary/bloom usefulness visitor.
 * A rule patched here changes all of them together.
 * <p>
 * Callers pass {@code minVsLiteral = compare(min, literal)} and {@code maxVsLiteral = compare(max, literal)},
 * each with {@link Comparable#compareTo} sign semantics, or {@link StatValueComparator#INCOMPARABLE} when
 * the values cannot be compared. An incomparable operand never proves a match.
 * <p>
 * Floating-point footer min/max omit NaN, so a column whose extrema are {@link Double} or {@link Float}
 * may hold NaN rows the bounds do not describe. {@code NaN} fails every ordered comparison and {@code ==},
 * so {@code mayHideNaN} withholds the proof for those leaves. {@code !=} is exempt: {@code NaN != literal}
 * is true.
 * <p>
 * These rules cover only the bound comparison. The caller must separately prove that every row holds
 * exactly one non-null value in {@code [min, max]}, because a null row, or a multivalued row, does not
 * satisfy the comparison. What proves that depends on the statistics each format exposes, so it stays
 * with the caller.
 */
public final class StatsLeafRules {

    private StatsLeafRules() {}

    /**
     * True when the extrema are floating-point, so NaN rows may exist that {@code min}/{@code max} omit.
     * Parquet and ORC statistics skip NaN, so even {@code min == max} does not prove a constant column.
     */
    public static boolean mayHideNaN(Object min, Object max) {
        return isFloating(min) || isFloating(max);
    }

    /** {@code col > literal} holds for every row when {@code min > literal}. */
    public static boolean greaterThan(int minVsLiteral, boolean mayHideNaN) {
        return mayHideNaN == false && comparable(minVsLiteral) && minVsLiteral > 0;
    }

    /** {@code col >= literal} holds for every row when {@code min >= literal}. */
    public static boolean greaterThanOrEqual(int minVsLiteral, boolean mayHideNaN) {
        return mayHideNaN == false && comparable(minVsLiteral) && minVsLiteral >= 0;
    }

    /** {@code col < literal} holds for every row when {@code max < literal}. */
    public static boolean lessThan(int maxVsLiteral, boolean mayHideNaN) {
        return mayHideNaN == false && comparable(maxVsLiteral) && maxVsLiteral < 0;
    }

    /** {@code col <= literal} holds for every row when {@code max <= literal}. */
    public static boolean lessThanOrEqual(int maxVsLiteral, boolean mayHideNaN) {
        return mayHideNaN == false && comparable(maxVsLiteral) && maxVsLiteral <= 0;
    }

    /** {@code col == literal} holds for every row when {@code min == max == literal}. */
    public static boolean equal(int minVsLiteral, int maxVsLiteral, boolean mayHideNaN) {
        return mayHideNaN == false && comparable(minVsLiteral) && comparable(maxVsLiteral) && minVsLiteral == 0 && maxVsLiteral == 0;
    }

    /**
     * {@code col != literal} holds for every row when {@code literal} lies strictly outside {@code [min, max]}.
     * A hidden NaN row still satisfies it, so there is no NaN parameter.
     */
    public static boolean notEqual(int minVsLiteral, int maxVsLiteral) {
        return comparable(minVsLiteral) && comparable(maxVsLiteral) && (minVsLiteral > 0 || maxVsLiteral < 0);
    }

    private static boolean comparable(int cmp) {
        return cmp != StatValueComparator.INCOMPARABLE;
    }

    private static boolean isFloating(Object value) {
        return value instanceof Double || value instanceof Float;
    }
}
