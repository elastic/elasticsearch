/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;

/**
 * Hamming works on the bit pattern of bytes, so its evaluator accepts integers in [-128, 255] and rejects everything
 * else instead of silently truncating it.
 */
public class HammingVectorRangeTests extends ESTestCase {

    private static float evaluate(float[] left, float[] right) {
        return Hamming.EVALUATOR_SIMILARITY_FUNCTION.calculateSimilarity(left, right);
    }

    public void testValueAbove255IsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> evaluate(new float[] { 1, 456, 3 }, new float[] { 0, 1, 2 })
        );
        assertThat(e.getMessage(), containsString("[-128, 255]"));
        assertThat(e.getMessage(), containsString("456"));
        assertThat(e.getMessage(), containsString("dim [1]"));
    }

    public void testValueBelowMinus128IsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> evaluate(new float[] { 1, -129, 3 }, new float[] { 0, 1, 2 })
        );
        assertThat(e.getMessage(), containsString("-129"));
    }

    public void testDecimalIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> evaluate(new float[] { 1, 2.9f, 3 }, new float[] { 0, 1, 2 })
        );
        assertThat(e.getMessage(), containsString("2.9"));
    }

    public void testRightArgumentIsValidatedToo() {
        expectThrows(IllegalArgumentException.class, () -> evaluate(new float[] { 0, 1, 2 }, new float[] { 1, 456, 3 }));
    }

    public void testNonFiniteIsRejected() {
        expectThrows(IllegalArgumentException.class, () -> evaluate(new float[] { Float.NaN }, new float[] { 0 }));
        expectThrows(IllegalArgumentException.class, () -> evaluate(new float[] { Float.POSITIVE_INFINITY }, new float[] { 0 }));
    }

    public void test128To255KeepTheirBitPattern() {
        float[] right = new float[] { 0, 1, 2 };
        assertEquals(evaluate(new float[] { 1, -56, 3 }, right), evaluate(new float[] { 1, 200, 3 }, right), 0f);
        assertEquals(0f, evaluate(new float[] { 255 }, new float[] { -1 }), 0f);
    }

    public void testBoundariesAreAccepted() {
        evaluate(new float[] { -128, 255, 0 }, new float[] { 127, 0, 0 });
    }
}
