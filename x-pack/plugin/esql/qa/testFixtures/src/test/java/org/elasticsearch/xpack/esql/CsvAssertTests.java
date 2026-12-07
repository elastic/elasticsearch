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

/**
 * Tests for how {@link CsvAssert#assertData} orders the rows of a spec with {@code ignoreOrder:true} when an expected value is a
 * {@link Range}, as {@code 0.166579..0.166583} is in a csv-spec.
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

        expectThrows(AssertionError.class, () -> CsvAssert.assertData(expected, actual, true, false, null));
    }

    public void testIgnoreOrderStillFindsAValueOutsideTheRange() {
        TestResults expected = results(new Range(0.166579, 0.166583), 0.0);
        List<List<Object>> actual = rows(0.0, 0.2);

        expectThrows(AssertionError.class, () -> CsvAssert.assertData(expected, actual, true, false, null));
    }

    /** The rows of the single {@code double} column, one per value. */
    private static TestResults results(Object... values) {
        return new TestResults(List.of("avg"), List.of(Type.DOUBLE), rows(values));
    }

    /** The rows are in a mutable list because {@code ignoreOrder} sorts them in place. */
    private static List<List<Object>> rows(Object... values) {
        List<List<Object>> rows = new ArrayList<>();
        for (Object value : values) {
            rows.add(List.of(value));
        }
        return rows;
    }
}
