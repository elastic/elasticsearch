/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class ValueOrderTests extends ESTestCase {

    public void testNoValueIsAscending() {
        final ValueOrder order = new ValueOrder();
        assertFalse(order.hasValue());
        assertTrue(order.ordered());
        assertTrue(order.ascending());
        assertFalse(order.descending());
    }

    public void testEqualValuesAreAscending() {
        final ValueOrder order = feed("a", "a", "a");
        assertTrue(order.ordered());
        assertTrue(order.ascending());
        assertFalse(order.descending());
        assertThat(order.last().utf8ToString(), equalTo("a"));
    }

    public void testRisingValuesAreAscendingAndRepeatsKeepTheDirection() {
        for (String[] values : new String[][] { { "a", "b", "c" }, { "a", "a", "b", "b" } }) {
            final ValueOrder order = feed(values);
            assertTrue(order.ordered());
            assertTrue(order.ascending());
            assertFalse(order.descending());
        }
    }

    public void testFallingValuesAreDescending() {
        for (String[] values : new String[][] { { "c", "b", "a" }, { "c", "c", "b", "b" } }) {
            final ValueOrder order = feed(values);
            assertTrue(order.ordered());
            assertFalse(order.ascending());
            assertTrue(order.descending());
        }
    }

    public void testAValueThatTurnsTheDirectionBreaksTheOrderForGood() {
        for (String[] values : new String[][] { { "a", "b", "a" }, { "c", "b", "c" } }) {
            final ValueOrder order = new ValueOrder();
            assertTrue(order.accept(bytes(values[0])));
            assertTrue(order.accept(bytes(values[1])));
            assertFalse(order.accept(bytes(values[2])));
            assertFalse(order.ordered());
            assertFalse(order.ascending());
            assertThat("the last value accepted in order", order.last().utf8ToString(), equalTo(values[1]));
            assertFalse("a later value cannot restore the order", order.accept(bytes(values[0].compareTo(values[1]) < 0 ? "z" : "0")));
            assertFalse(order.ordered());
        }
    }

    public void testOrderAgreesWithAnIndependentCheck() {
        for (int iteration = 0; iteration < 200; iteration++) {
            final String[] values = new String[between(1, 12)];
            for (int i = 0; i < values.length; i++) {
                values[i] = String.valueOf((char) ('a' + between(0, 3)));
            }
            boolean nonDecreasing = true;
            boolean nonIncreasing = true;
            for (int i = 1; i < values.length; i++) {
                nonDecreasing &= values[i - 1].compareTo(values[i]) <= 0;
                nonIncreasing &= values[i - 1].compareTo(values[i]) >= 0;
            }
            final ValueOrder order = feed(values);
            assertThat(String.join(",", values), order.ordered(), equalTo(nonDecreasing || nonIncreasing));
            assertThat(String.join(",", values), order.ascending(), equalTo(nonDecreasing));
            if (order.ordered()) {
                assertThat(String.join(",", values), order.descending(), equalTo(nonDecreasing == false));
            }
        }
    }

    private static ValueOrder feed(String... values) {
        final ValueOrder order = new ValueOrder();
        for (String value : values) {
            order.accept(bytes(value));
        }
        return order;
    }

    private static BytesRef bytes(String value) {
        return new BytesRef(value);
    }
}
