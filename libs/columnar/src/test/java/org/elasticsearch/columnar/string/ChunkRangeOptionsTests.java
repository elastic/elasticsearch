/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;

public class ChunkRangeOptionsTests extends ESTestCase {

    public void testBoundBytesOutsideTheRangeAreRejected() {
        final int tooFew = randomIntBetween(Integer.MIN_VALUE, ChunkRangeOptions.MIN_BOUND_BYTES - 1);
        final int tooMany = randomIntBetween(ChunkRangeOptions.MAX_BOUND_BYTES + 1, Integer.MAX_VALUE);
        for (final int bytes : new int[] { tooFew, tooMany }) {
            final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new ChunkRangeOptions(true, bytes));
            assertThat(e.getMessage(), containsString("boundBytes must be in [1, 256], got " + bytes));
        }
    }

    public void testTheOptionsKeepTheSettingsThroughOtherChanges() {
        final ChunkRangeOptions skip = new ChunkRangeOptions(true, randomIntBetween(1, 256));
        final StringColumnOptions options = StringColumnOptions.DEFAULT.withChunkRangeOptions(skip);
        assertEquals(skip, options.chunkRangeOptions());
        assertEquals(skip, options.withSizes(StringColumnOptions.DEFAULT_SIZES).chunkRangeOptions());
        assertEquals(skip, options.withSingleValued(true).chunkRangeOptions());
        assertEquals(skip, options.withoutSkipIndex().chunkRangeOptions());
        assertEquals(skip, options.withPlainSkipIndex(true).chunkRangeOptions());
        assertEquals(skip.withEnabled(false), options.withChunkRanges(false).chunkRangeOptions());
        assertFalse(options.withChunkRanges(false).chunkRangesEnabled());
        assertEquals(
            skip,
            options.withPolicies(StringColumnOptions.DEFAULT.dictionary(), StringColumnOptions.DEFAULT.summary()).chunkRangeOptions()
        );
    }
}
