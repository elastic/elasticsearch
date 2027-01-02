/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import java.util.Random;

/**
 * Scalar references for the ASH code layouts, {@link AshFastScan} and {@link AshD4Q8}, computed from unpacked levels (one
 * unsigned level per byte, vector after vector) rather than packed codes.
 */
public final class AshTestUtils {

    private AshTestUtils() {}

    /** Returns {@code count} random unsigned levels of {@code bitsPerDim} bits. */
    public static byte[] randomLevels(Random random, int count, int bitsPerDim) {
        byte[] levels = new byte[count];
        for (int i = 0; i < count; i++) {
            levels[i] = (byte) random.nextInt(1 << bitsPerDim);
        }
        return levels;
    }

    /**
     * The {@link AshFastScan} raw score of a vector's levels: the sum of the table entries its groups' nibbles select. It forms
     * the nibbles from the levels itself rather than calling {@link AshFastScan#packBlock}, so that a packing bug does not
     * cancel out in the tests.
     */
    public static long fastScanSum(byte[] levels, int offset, int nDims, int bitsPerDim, byte[] tables) {
        int dimsPerGroup = AshFastScan.GROUP_BITS / bitsPerDim;
        int groups = 2 * AshFastScan.pairs(nDims, bitsPerDim);
        long sum = 0;
        for (int m = 0; m < groups; m++) {
            int nibble = 0;
            for (int s = 0; s < dimsPerGroup && m * dimsPerGroup + s < nDims; s++) {
                nibble |= levels[offset + m * dimsPerGroup + s] << (s * bitsPerDim);
            }
            sum += tables[m * AshFastScan.TABLE_ENTRIES + nibble];
        }
        return sum;
    }

    /**
     * The {@link AshD4Q8} raw score of a vector's levels: their dot product with the int8 query {@code q8}. It works on the
     * levels rather than packed rows, so that a packing bug does not cancel out in the tests.
     */
    public static long d4q8Dot(byte[] levels, int offset, int nDims, byte[] q8) {
        long sum = 0;
        for (int j = 0; j < nDims; j++) {
            sum += (long) q8[j] * levels[offset + j];
        }
        return sum;
    }
}
