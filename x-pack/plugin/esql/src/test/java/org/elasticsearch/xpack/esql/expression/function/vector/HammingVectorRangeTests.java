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
 * {@link Hamming} validates inputs against the mapper's signed byte bounds {@code [-128, 127]} rather than silently
 * narrowing out-of-range or decimal values.
 */
public class HammingVectorRangeTests extends ESTestCase {

    private static float evaluate(float[] left, float[] right) {
        return Hamming.EVALUATOR_SIMILARITY_FUNCTION.calculateSimilarity(left, right);
    }

    public void testValueAbove127IsRejected() {
        for (float invalid : new float[] { 128, 200, 255, 456 }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> evaluate(new float[] { 1, invalid, 3 }, new float[] { 0, 1, 2 })
            );
            assertThat(e.getMessage(), containsString("[-128, 127]"));
            assertThat(e.getMessage(), containsString(String.valueOf(invalid)));
            assertThat(e.getMessage(), containsString("dim [1]"));
        }
    }

    public void testValueBelowMinus128IsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> evaluate(new float[] { 1, -129, 3 }, new float[] { 0, 1, 2 })
        );
        assertThat(e.getMessage(), containsString("[-128, 127]"));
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
        expectThrows(IllegalArgumentException.class, () -> evaluate(new float[] { Float.NEGATIVE_INFINITY }, new float[] { 0 }));
    }

    public void testBoundariesAreAccepted() {
        assertEquals(8f, evaluate(new float[] { -128, 127, 0 }, new float[] { 127, 127, 0 }), 0f);
    }

    public void testFloatSimilarityFunctionFailsWithClientError() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> Hamming.SIMILARITY_FUNCTION.calculateSimilarity(new float[] { 1, 2, 3 }, new float[] { 1, 2, 3 })
        );
        assertThat(e.getMessage(), containsString("not supported for float vectors"));
    }
}
