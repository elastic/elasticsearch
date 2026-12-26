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

public class AshD4Q8Tests extends ESTestCase {

    /** Check both halves, the odd dimension and bytes outside a row, including at vector boundaries. */
    public void testPackRow() {
        for (int nDims : new int[] { 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129, randomIntBetween(130, 2048) }) {
            int offset = randomIntBetween(0, 17);
            int outOffset = randomIntBetween(0, 17);
            int half = (nDims + 1) / 2;
            byte[] levels = AshTestUtils.randomLevels(random(), offset + nDims, AshD4Q8.BITS_PER_DIM);
            byte[] row = randomByteArrayOfLength(outOffset + half + 5);
            byte[] expected = row.clone();
            for (int i = 0; i < half; i++) {
                int low = i + half < nDims ? levels[offset + half + i] : 0;
                expected[outOffset + i] = (byte) ((levels[offset + i] << 4) | low);
            }
            AshD4Q8.packRow(levels, offset, nDims, row, outOffset);
            assertArrayEquals(expected, row);
        }
    }

    /** A vector's raw score maps back to the dot product of the query with its centered levels, to within the query rounding. */
    public void testQueryApproximatesDotProduct() {
        int nDims = randomIntBetween(1, 1100);
        float center = ((1 << AshD4Q8.BITS_PER_DIM) - 1) / 2f;
        float[] query = randomFloatVector(nDims);
        byte[] levels = AshTestUtils.randomLevels(random(), nDims, AshD4Q8.BITS_PER_DIM);
        double exact = 0;
        long levelSum = 0;
        for (int j = 0; j < nDims; j++) {
            exact = Math.fma(query[j], levels[j] - center, exact);
            levelSum += levels[j];
        }
        AshPreparedQuery prepared = AshD4Q8.buildQuery(query, nDims);
        assertThat(prepared.query().bytes().length, equalTo(AshD4Q8.paddedDims(nDims)));
        long raw = AshTestUtils.d4q8Dot(levels, 0, nDims, prepared.query().bytes());
        // each query value is rounded by at most half a step, and multiplies its level
        assertThat((double) prepared.dotProduct(raw), closeTo(exact, 0.5 * prepared.scale() * levelSum + 1e-2));
    }
}
