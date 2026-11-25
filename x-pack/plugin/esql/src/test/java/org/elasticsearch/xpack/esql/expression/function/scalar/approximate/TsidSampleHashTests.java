/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * Tests the statistical properties of the hash that {@link TsidSample} samples time series with.
 * The function itself is tested in {@link TsidSampleTests}.
 */
public class TsidSampleHashTests extends ESTestCase {

    private static final int SAMPLE_SIZE = 20000;

    public void testUniform() {
        double sum = 0;
        int belowTenPercent = 0;
        byte[] bytes = randomByteArrayOfLength(randomIntBetween(8, 40));
        int position = randomIntBetween(0, bytes.length - 2);
        long seed = randomLong();
        for (int i = 0; i < SAMPLE_SIZE; i++) {
            // Slight modify `bytes` by setting i on indices position and position+1.
            bytes[position] = (byte) (i >> 8);
            bytes[position + 1] = (byte) i;
            double hash = TsidSample.hash(new BytesRef(bytes), seed);
            assertThat(hash, greaterThanOrEqualTo(0.0));
            assertThat(hash, lessThan(1.0));
            sum += hash;
            if (hash < 0.1) {
                belowTenPercent++;
            }
        }
        // Should fail less than 1 in 10^20 times, so practically never.
        assertThat(sum / SAMPLE_SIZE, closeTo(0.5, 0.02));
        assertThat((double) belowTenPercent / SAMPLE_SIZE, closeTo(0.1, 0.02));
    }

    public void testSameSeedGivesSameSample() {
        long seed = randomLong();
        for (int i = 0; i < SAMPLE_SIZE; i++) {
            BytesRef tsid = randomTsid();
            // tsid is a slice of a larger array, as BytesRefs read from blocks often are.
            byte[] larger = randomByteArrayOfLength(tsid.length + 8);
            System.arraycopy(tsid.bytes, tsid.offset, larger, 4, tsid.length);
            BytesRef slice = new BytesRef(larger, 4, tsid.length);
            double probability = randomDouble();
            assertThat(TsidSample.process(slice, probability, seed), equalTo(TsidSample.process(tsid, probability, seed)));
        }
    }

    public void testDifferentSeedsGiveIndependentSamples() {
        int inBoth = 0;
        long seed = randomLong();
        long otherSeed = randomValueOtherThan(seed, ESTestCase::randomLong);
        for (int i = 0; i < SAMPLE_SIZE; i++) {
            BytesRef tsid = randomTsid();
            if (TsidSample.process(tsid, 0.5, seed) && TsidSample.process(tsid, 0.5, otherSeed)) {
                inBoth++;
            }
        }
        // With two seeds, a time series is in both samples of 50% with a probability of 25%.
        // Should fail less than 1 in 10^20 times, so practically never.
        assertThat((double) inBoth / SAMPLE_SIZE, closeTo(0.25, 0.03));
    }

    private static BytesRef randomTsid() {
        return new BytesRef(randomByteArrayOfLength(randomIntBetween(8, 40)));
    }
}
