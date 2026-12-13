/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.xpack.esql.datasources.StatValueComparator.INCOMPARABLE;

public class StatsLeafRulesTests extends ESTestCase {

    public void testGreaterThan() {
        assertTrue(StatsLeafRules.greaterThan(1, false));
        assertFalse(StatsLeafRules.greaterThan(0, false));
        assertFalse(StatsLeafRules.greaterThan(-1, false));
    }

    public void testGreaterThanOrEqual() {
        assertTrue(StatsLeafRules.greaterThanOrEqual(1, false));
        assertTrue(StatsLeafRules.greaterThanOrEqual(0, false));
        assertFalse(StatsLeafRules.greaterThanOrEqual(-1, false));
    }

    public void testLessThan() {
        assertTrue(StatsLeafRules.lessThan(-1, false));
        assertFalse(StatsLeafRules.lessThan(0, false));
        assertFalse(StatsLeafRules.lessThan(1, false));
    }

    public void testLessThanOrEqual() {
        assertTrue(StatsLeafRules.lessThanOrEqual(-1, false));
        assertTrue(StatsLeafRules.lessThanOrEqual(0, false));
        assertFalse(StatsLeafRules.lessThanOrEqual(1, false));
    }

    public void testEqual() {
        assertTrue(StatsLeafRules.equal(0, 0, false));
        assertFalse(StatsLeafRules.equal(0, 1, false));
        assertFalse(StatsLeafRules.equal(-1, 0, false));
    }

    public void testNotEqualWhenLiteralOutsideRange() {
        assertTrue(StatsLeafRules.notEqual(1, 2));
        assertTrue(StatsLeafRules.notEqual(-2, -1));
        assertFalse(StatsLeafRules.notEqual(-1, 1));
        assertFalse(StatsLeafRules.notEqual(0, 1));
        assertFalse(StatsLeafRules.notEqual(-1, 0));
    }

    public void testIncomparableNeverProvesAMatch() {
        assertFalse(StatsLeafRules.greaterThan(INCOMPARABLE, false));
        assertFalse(StatsLeafRules.greaterThanOrEqual(INCOMPARABLE, false));
        assertFalse(StatsLeafRules.lessThan(INCOMPARABLE, false));
        assertFalse(StatsLeafRules.lessThanOrEqual(INCOMPARABLE, false));
        assertFalse(StatsLeafRules.equal(INCOMPARABLE, 0, false));
        assertFalse(StatsLeafRules.equal(0, INCOMPARABLE, false));
        assertFalse(StatsLeafRules.notEqual(INCOMPARABLE, 1));
        assertFalse(StatsLeafRules.notEqual(1, INCOMPARABLE));
        assertFalse(StatsLeafRules.notEqual(0, INCOMPARABLE));
    }

    public void testHiddenNaNWithholdsEveryProofExceptNotEqual() {
        assertFalse(StatsLeafRules.greaterThan(1, true));
        assertFalse(StatsLeafRules.greaterThanOrEqual(1, true));
        assertFalse(StatsLeafRules.lessThan(-1, true));
        assertFalse(StatsLeafRules.lessThanOrEqual(-1, true));
        assertFalse(StatsLeafRules.equal(0, 0, true));
        assertTrue(StatsLeafRules.notEqual(1, 2));
    }

    public void testMayHideNaN() {
        assertTrue(StatsLeafRules.mayHideNaN(1.5d, 2.5d));
        assertTrue(StatsLeafRules.mayHideNaN(1.5f, 2.5f));
        assertFalse(StatsLeafRules.mayHideNaN(1L, 2L));
        assertFalse(StatsLeafRules.mayHideNaN(1, 2));
        assertFalse(StatsLeafRules.mayHideNaN("a", "b"));
    }
}
