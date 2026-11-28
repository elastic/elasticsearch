/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

public class ColumnarOrderSourceComparisonTests extends AbstractColumnarOrderContractTestCase {

    private static final Scenario KEYWORD = scenario("keyword", () -> "unused");

    public void testNullStringIsNotAJsonNull() throws IOException {
        final List<Object> expected = List.of("null", "a", "null");
        assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[\"null\",\"a\",\"null\"]}", false, false);
        expectThrows(
            AssertionError.class,
            () -> assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[null,\"a\",null]}", false, false)
        );
    }

    public void testNullStringIsNotAJsonNullWhenIgnoringOrder() {
        final List<Object> expected = List.of("null", "a", "null");
        expectThrows(
            AssertionError.class,
            () -> assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[null,\"a\",null]}", true, false)
        );
    }

    public void testRetainedNullIsRejected() {
        final List<Object> expected = List.of("a", "b");
        expectThrows(
            AssertionError.class,
            () -> assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[\"a\",null,\"b\"]}", false, false)
        );
    }

    public void testRetainedNullIsIgnoredAroundNulls() throws IOException {
        final List<Object> expected = Arrays.asList("a", null, "a");
        assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[\"a\",null,\"a\"]}", false, true);
        assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":[\"a\",\"a\"]}", false, true);
        expectThrows(AssertionError.class, () -> assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":\"a\"}", false, true));
    }

    public void testMissingFieldIsNotAnEmptySequenceOfValues() {
        final List<Object> expected = List.of("null");
        expectThrows(AssertionError.class, () -> assertSourceHoldsSequence(KEYWORD, expected, "{}", false, false));
    }

    public void testDuplicatesAreCounted() {
        final List<Object> expected = List.of("a", "a");
        expectThrows(AssertionError.class, () -> assertSourceHoldsSequence(KEYWORD, expected, "{\"field\":\"a\"}", true, false));
    }
}
