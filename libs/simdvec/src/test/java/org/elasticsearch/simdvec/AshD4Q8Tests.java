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
