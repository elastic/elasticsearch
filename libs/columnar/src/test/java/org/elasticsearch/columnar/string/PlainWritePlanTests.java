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

public class PlainWritePlanTests extends ESTestCase {

    public void testAColumnThatCapturesNothingStreamsOnlyInputsThatCannotBeSorted() {
        for (boolean separators : new boolean[] { false, true }) {
            for (boolean ranges : new boolean[] { false, true }) {
                final boolean output = (separators || ranges) == false && randomBoolean();
                assertPlan(separators, ranges, output, false, false, new PlainWritePlan(null, false, true, false));
                assertPlan(separators, ranges, output, false, true, new PlainWritePlan(null, false, true, false));
                assertPlan(separators, ranges, output, true, false, new PlainWritePlan(null, true, false, false));
                assertPlan(separators, ranges, output, true, true, new PlainWritePlan(null, false, true, false));
            }
        }
    }

    public void testTheSeparatorsOfAnOrderedColumnComeBeforeTheBoundsOfChunks() {
        final boolean ranges = randomBoolean();
        final boolean sorted = randomBoolean();
        assertPlan(true, ranges, true, false, sorted, new PlainWritePlan(SortedSeparatorsSkip.INSTANCE, false, false, false));
        assertPlan(true, ranges, true, true, sorted, new PlainWritePlan(SortedSeparatorsSkip.INSTANCE, false, false, true));
    }

    public void testAColumnAskingOnlyForTheBoundsOfChunksCapturesThem() {
        final boolean sorted = randomBoolean();
        assertPlan(false, true, true, false, sorted, new PlainWritePlan(ChunkRangeSkip.INSTANCE, false, false, false));
        assertPlan(false, true, true, true, sorted, new PlainWritePlan(ChunkRangeSkip.INSTANCE, false, false, true));
    }

    private static void assertPlan(
        boolean separators,
        boolean ranges,
        boolean output,
        boolean inputsStream,
        boolean mayBeSorted,
        PlainWritePlan expected
    ) {
        final String inputs = "separators="
            + separators
            + " ranges="
            + ranges
            + " output="
            + output
            + " inputsStream="
            + inputsStream
            + " sorted="
            + mayBeSorted;
        assertEquals(inputs, expected, PlainWritePlan.of(separators, ranges, output, inputsStream, mayBeSorted));
    }
}
