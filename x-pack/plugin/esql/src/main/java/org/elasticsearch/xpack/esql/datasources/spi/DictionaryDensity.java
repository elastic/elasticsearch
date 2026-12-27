/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;

/**
 * Whether a reader that selects some positions of a dictionary-encoded column should keep the dictionary, or copy the
 * strings. Shared by the readers that filter or repeat rows, so that they keep a dictionary in the same cases.
 */
public final class DictionaryDensity {
    /** Positions counted between density checks. */
    private static final int DENSITY_CHUNK = 256;

    private DictionaryDensity() {}

    /**
     * Whether the values at {@code positions} of {@code ordinals} are dense over a dictionary of {@code dictionarySize}
     * entries, as {@link OrdinalBytesRefBlock#isDense()} is for a whole block: a null gives a dictionary nothing to work on,
     * and a position can hold several values. Counted in chunks, so that the loop has no exit branch and still stops once
     * the selection is dense.
     */
    public static boolean isDense(IntBlock ordinals, int[] positions, int dictionarySize) {
        if (ordinals.asVector() != null) {
            return OrdinalBytesRefBlock.isDense(positions.length, dictionarySize);
        }
        long values = 0;
        for (int start = 0; start < positions.length; start += DENSITY_CHUNK) {
            int end = Math.min(start + DENSITY_CHUNK, positions.length);
            for (int i = start; i < end; i++) {
                values += ordinals.getValueCount(positions[i]);
            }
            if (OrdinalBytesRefBlock.isDense(values, dictionarySize)) {
                return true;
            }
        }
        return false;
    }
}
