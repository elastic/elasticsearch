/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

public class AshFastScanTests extends ESTestCase {

    /** Construct the interleaved codes one dimension at a time, including partially filled pairs and blocks. */
    public void testPackBlock() {
        for (int bits : new int[] { 1, 2 }) {
            for (int count : new int[] { 1, randomIntBetween(2, AshFastScan.BLOCK_SIZE - 1), AshFastScan.BLOCK_SIZE }) {
                for (int nDims : new int[] { 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, randomIntBetween(66, 1024) }) {
                    byte[] levels = AshTestUtils.randomLevels(random(), count * nDims, bits);
                    byte[] expected = new byte[count * AshFastScan.pairs(nDims, bits)];
                    for (int i = 0; i < count; i++) {
                        for (int d = 0; d < nDims; d++) {
                            int bit = d * bits;
                            expected[bit / Byte.SIZE * count + i] |= (byte) (levels[i * nDims + d] << (bit % Byte.SIZE));
                        }
                    }
                    byte[] block = randomByteArrayOfLength(expected.length);
                    AshFastScan.packBlock(levels, count, nDims, bits, block);
                    assertArrayEquals(expected, block);
                }
            }
        }
    }

    /** A vector's raw score maps back to the dot product of the query with its centered levels, to within the table rounding. */
    public void testTablesApproximateDotProduct() {
        int bitsPerDim = randomFrom(1, 2);
        int nDims = randomIntBetween(1, 1024);
        float center = ((1 << bitsPerDim) - 1) / 2f;
        float[] query = randomFloatVector(nDims);
        byte[] levels = AshTestUtils.randomLevels(random(), nDims, bitsPerDim);
        double exact = 0;
        for (int j = 0; j < nDims; j++) {
            exact += query[j] * (levels[j] - center);
        }
        AshPreparedQuery prepared = AshFastScan.buildQuery(query, nDims, bitsPerDim);
        int groups = 2 * AshFastScan.pairs(nDims, bitsPerDim);
        assertThat(prepared.query().bytes().length, equalTo(groups * AshFastScan.TABLE_ENTRIES));
        long raw = AshTestUtils.fastScanSum(levels, 0, nDims, bitsPerDim, prepared.query().bytes());
        // the entry of each group is rounded by at most half a step of the prepared scale
        assertThat((double) prepared.dotProduct(raw), closeTo(exact, groups * 0.5 * prepared.scale() + 1e-3));
    }
}
