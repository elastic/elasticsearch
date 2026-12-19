/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class FrequencySketchTests extends ESTestCase {

    public void testEstimateNeverUnderCountsBetweenHalvings() {
        final FrequencySketch sketch = new FrequencySketch(1024, 1_000_000);
        for (int key = 0; key < 100; key++) {
            for (int i = 0; i <= key % 7; i++) {
                sketch.incrementAndEstimate(key);
            }
        }
        for (int key = 0; key < 100; key++) {
            assertThat(sketch.estimate(key), greaterThanOrEqualTo(key % 7 + 1));
        }
    }

    public void testHalvesAfterTheConfiguredNumberOfAccesses() {
        final long sample = randomLongBetween(50, 500);
        final FrequencySketch sketch = new FrequencySketch(64, sample);
        int halvings = 0;
        int lastEstimate = 0;
        for (long i = 1; i <= 3 * sample; i++) {
            lastEstimate = sketch.incrementAndEstimate(7);
            if (sketch.isSampleFull()) {
                halvings++;
                assertThat("the sample fills every sampleSize/2 increments after the first time", i, greaterThanOrEqualTo(sample));
                sketch.halve();
                assertThat("halving halves the estimate exactly", sketch.estimate(7), equalTo(lastEstimate >>> 1));
                assertThat(sketch.isSampleFull(), equalTo(false));
                lastEstimate = sketch.estimate(7);
            }
        }
        assertThat(halvings, greaterThanOrEqualTo(2));
        assertThat((long) lastEstimate, lessThanOrEqualTo(sample));
    }

    public void testDefaultSampleSizeIsTenTimesTheWidth() {
        final FrequencySketch sketch = new FrequencySketch(16, 160);
        for (int i = 1; i < 160; i++) {
            sketch.incrementAndEstimate(1);
            assertThat(sketch.isSampleFull(), equalTo(false));
        }
        sketch.incrementAndEstimate(1);
        assertThat(sketch.isSampleFull(), equalTo(true));
        sketch.halve();
        assertThat(sketch.isSampleFull(), equalTo(false));
    }

    public void testRejectsInvalidParameters() {
        expectThrows(AssertionError.class, () -> new FrequencySketch(randomFrom(0, 2, 3, 6, 100), 10));
        expectThrows(AssertionError.class, () -> new FrequencySketch(16, randomFrom(0L, -1L, 1L << 31)));
    }
}
