/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search.cost;

import org.apache.lucene.util.LongBitSet;
import org.elasticsearch.test.ESTestCase;

public class LongBitSetCostTests extends ESTestCase {

    public void testMatchesRealBitSet() {
        for (long numBits : new long[] { 0, 1, 63, 64, 65, 1000, 1 << 20, randomLongBetween(1, 1L << 26) }) {
            assertEquals("numBits=" + numBits, new LongBitSet(numBits).ramBytesUsed(), LongBitSetCost.bytes(numBits));
        }
    }
}
