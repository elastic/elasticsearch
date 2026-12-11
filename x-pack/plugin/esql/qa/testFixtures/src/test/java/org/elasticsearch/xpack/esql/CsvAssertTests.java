/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.CsvTestUtils.Range;
import org.elasticsearch.xpack.esql.CsvTestUtils.TestResults;
import org.elasticsearch.xpack.esql.CsvTestUtils.Type;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Tests for how {@link CsvAssert#assertData} pairs the rows of a spec with the actual rows for an {@code ignoreOrder:true} comparison,
 * in particular when an expected value is a {@link Range}, as {@code 0.166579..0.166583} is in a csv-spec, or {@link CsvTestUtils#ANY}.
 */
public class CsvAssertTests extends ESTestCase {

    /**
     * A range next to plain values in one column, which is what {@code CsvFillNullIT} makes of a spec that expects a range and nulls
     * once it replaces the nulls with the default of the column (https://github.com/elastic/elasticsearch/issues/168201).
     */
    public void testIgnoreOrderWithARangeNextToPlainValues() {
        TestResults expected = results(new Range(0.166579, 0.166583), 0.0, 0.0);
        List<List<Object>> actual = rows(0.0, 0.166581, 0.0);

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    public void testIgnoreOrderWithSeveralRanges() {
        TestResults expected = results(new Range(3.0, 4.0), new Range(1.0, 2.0), 0.0);
        List<List<Object>> actual = rows(1.5, 0.0, 3.5);

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    /**
     * Two columns where either range accepts either number, so the second column - the group key, as in the {@code _timeseries} spec -
     * decides which rows pair up. The range column must not sort the rows ahead of that key, or {@code (1..5, a)} pairs with {@code (2, b)}.
     */
    public void testIgnoreOrderPairsByGroupKeyNotByRange() {
        TestResults expected = new TestResults(
            List.of("v", "k"),
            List.of(Type.DOUBLE, Type.KEYWORD),
            new ArrayList<>(List.of(List.of(new Range(1.0, 5.0), "a"), List.of(new Range(1.0, 5.0), "b")))
        );
        List<List<Object>> actual = new ArrayList<>(List.of(List.of(4.0, "a"), List.of(2.0, "b")));

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    /**
     * A column that expects {@code {any}} is no group key. Ordering the actual rows by it would reverse them against the expected rows,
     * which a range column orders by its lower bound, and reject results that are right.
     */
    public void testIgnoreOrderDoesNotOrderByAColumnThatExpectsAnyValue() {
        TestResults expected = new TestResults(
            List.of("v", "k"),
            List.of(Type.DOUBLE, Type.KEYWORD),
            new ArrayList<>(List.of(List.of(new Range(1.0, 2.0), CsvTestUtils.ANY), List.of(new Range(3.0, 4.0), CsvTestUtils.ANY)))
        );
        List<List<Object>> actual = new ArrayList<>(List.of(List.of(1.5, "z"), List.of(3.5, "a")));

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    /**
     * A column that expects {@code {any}} in only some rows still has concrete values to pair the rows by: a keyword column that
     * expects {@code a, b, {any}} accepts {@code b, a, z}, and the {@code {any}} cell goes with the value left over.
     */
    public void testIgnoreOrderPairsByTheConcreteValuesOfAColumnThatAlsoExpectsAnyValue() {
        TestResults expected = new TestResults(
            List.of("k"),
            List.of(Type.KEYWORD),
            new ArrayList<>(List.of(List.of("a"), List.of("b"), List.of(CsvTestUtils.ANY)))
        );

        CsvAssert.assertData(expected, new ArrayList<>(List.of(List.of("b"), List.of("a"), List.of("z"))), true, false, null);
    }

    public void testIgnoreOrderStillFindsAConcreteValueMissingFromAColumnThatAlsoExpectsAnyValue() {
        TestResults expected = new TestResults(
            List.of("k"),
            List.of(Type.KEYWORD),
            new ArrayList<>(List.of(List.of("a"), List.of("b"), List.of(CsvTestUtils.ANY)))
        );
        List<List<Object>> actual = new ArrayList<>(List.of(List.of("b"), List.of("c"), List.of("z")));

        AssertionError e = expectThrows(AssertionError.class, () -> CsvAssert.assertData(expected, actual, true, false, null));
        // No actual row equals a, so the diff names a as the missing value rather than passing because {any} swallowed a spare row.
        assertThat(e.getMessage(), containsString("expected \"a\" but"));
    }

    /**
     * An expected row with no actual row to pair with is reported as missing at its own index, not dropped so that a later actual row
     * shifts up into its place and the diff blames the wrong value (a Libra review example): expected {@code [a, b, c]} against actual
     * {@code [a, c]} must report that data is missing after {@code b}, not a mismatch of {@code b} against {@code c}.
     */
    public void testIgnoreOrderReportsAnUnmatchedExpectedRowAsMissingNotAgainstALaterRow() {
        TestResults expected = new TestResults(
            List.of("k"),
            List.of(Type.KEYWORD),
            new ArrayList<>(List.of(List.of("a"), List.of("b"), List.of("c")))
        );
        List<List<Object>> actual = new ArrayList<>(List.of(List.of("a"), List.of("c")));

        AssertionError e = expectThrows(AssertionError.class, () -> CsvAssert.assertData(expected, actual, true, false, null));
        // a and c pair up, so b is the row left without an actual row: reported as missing, with no mismatch blaming c for b.
        assertThat(e.getMessage(), containsString("Expected more data but no more entries found after [2]"));
        assertThat(e.getMessage(), not(containsString("row 1 column 0")));
    }

    public void testIgnoreOrderStillFindsAValueOutsideTheRange() {
        TestResults expected = results(new Range(0.166579, 0.166583), 0.0);
        List<List<Object>> actual = rows(0.0, 0.2);

        expectThrows(AssertionError.class, () -> CsvAssert.assertData(expected, actual, true, false, null));
    }

    /**
     * A range next to a plain value in one column, where the range's lower bound sorts it ahead of a plain value that is actually smaller:
     * expected {@code [1..10, 3]} against actual {@code [3, 9]} is a match, {@code 1..10} with {@code 9} and {@code 3} with {@code 3}, that
     * sorting the rows by the lower bound would miss by pairing {@code 1..10} with {@code 3} and {@code 3} with {@code 9}.
     */
    public void testIgnoreOrderPairsARangeWithAValueAPlainValueSortsBefore() {
        TestResults expected = results(new Range(1.0, 10.0), 3.0);
        List<List<Object>> actual = rows(3.0, 9.0);

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    /**
     * A wildcard next to a concrete value in one column, where the concrete expected value sorts after the actual value the wildcard goes
     * with (a Libra review example): expected {@code [(ANY, a), (b, b)]} against actual {@code [(a, a), (b, b)]} is a match that sorting
     * the rows would miss, sorting the expected rows as {@code b, ANY} but the actual rows as {@code a, b}.
     */
    public void testIgnoreOrderPairsAWildcardWithAValueAConcreteExpectationSortsBefore() {
        TestResults expected = new TestResults(
            List.of("k", "g"),
            List.of(Type.KEYWORD, Type.KEYWORD),
            new ArrayList<>(List.of(List.of(CsvTestUtils.ANY, "a"), List.of("b", "b")))
        );
        List<List<Object>> actual = new ArrayList<>(List.of(List.of("a", "a"), List.of("b", "b")));

        CsvAssert.assertData(expected, actual, true, false, null);
    }

    /**
     * With {@code ignoreValueOrder}, each expected value of a multivalue cell must pair with a distinct equal actual value - the two are
     * compared as multisets (a Libra review example). A repeated expected value is not satisfied by a single matching actual one: expected
     * {@code [a, a]} accepts actual {@code [a, a]} but not {@code [a, b]}, which a "find any equal one" comparison would wrongly accept.
     */
    public void testIgnoreValueOrderComparesAMultivalueCellAsAMultiset() {
        TestResults expected = new TestResults(List.of("k"), List.of(Type.KEYWORD), new ArrayList<>(List.of(List.of(List.of("a", "a")))));

        CsvAssert.assertData(expected, new ArrayList<>(List.of(List.of(List.of("a", "a")))), false, true, null);
        expectThrows(
            AssertionError.class,
            () -> CsvAssert.assertData(expected, new ArrayList<>(List.of(List.of(List.of("a", "b")))), false, true, null)
        );
    }

    /** The rows of the single {@code double} column, one per value. */
    private static TestResults results(Object... values) {
        return new TestResults(List.of("avg"), List.of(Type.DOUBLE), rows(values));
    }

    /** One row per value, each the single cell of its row. */
    private static List<List<Object>> rows(Object... values) {
        List<List<Object>> rows = new ArrayList<>();
        for (Object value : values) {
            rows.add(List.of(value));
        }
        return rows;
    }
}
