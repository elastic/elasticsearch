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
