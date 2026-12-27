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

import java.util.Arrays;

public class PlainWritePlanTests extends ESTestCase {

    private static PlainSkipKind randomKind() {
        return randomFrom(SortedSeparatorsSkip.INSTANCE, BloomSkip.forWriting(between(1, 16)), ChunkRangeSkip.INSTANCE);
    }

    private static PlainSkipKind[] randomKinds() {
        return randomBoolean()
            ? new PlainSkipKind[] { randomKind() }
            : new PlainSkipKind[] { BloomSkip.forWriting(between(1, 16)), ChunkRangeSkip.INSTANCE };
    }

    public void testAColumnThatCapturesNothingStreamsOnlyInputsThatCannotBeSorted() {
        for (boolean asked : new boolean[] { false, true }) {
            final PlainSkipKind[] requested = asked ? randomKinds() : PlainWritePlan.NO_KINDS;
            // Nothing is captured where no region is asked for, or where there is no output to write one to.
            final boolean output = asked == false && randomBoolean();
            assertPlan(requested, output, false, false, new PlainWritePlan(PlainWritePlan.NO_KINDS, false, true, false));
            assertPlan(requested, output, false, true, new PlainWritePlan(PlainWritePlan.NO_KINDS, false, true, false));
            assertPlan(requested, output, true, false, new PlainWritePlan(PlainWritePlan.NO_KINDS, true, false, false));
            assertPlan(requested, output, true, true, new PlainWritePlan(PlainWritePlan.NO_KINDS, false, true, false));
        }
        assertPlan(randomKinds(), false, true, false, new PlainWritePlan(PlainWritePlan.NO_KINDS, true, false, false));
    }

    public void testAColumnThatAsksForRegionsAndCanWriteThemCapturesTheValues() {
        final PlainSkipKind[] requested = randomKinds();
        final boolean sorted = randomBoolean();
        assertPlan(requested, true, false, sorted, new PlainWritePlan(requested, false, false, false));
        assertPlan(requested, true, true, sorted, new PlainWritePlan(requested, false, false, true));
    }

    public void testTheBoundsOfChunksAreARegionBesideTheFilters() {
        final PlainSkipKind[] requested = { BloomSkip.forWriting(between(1, 16)), ChunkRangeSkip.INSTANCE };
        final boolean sorted = randomBoolean();
        assertPlan(requested, true, false, sorted, new PlainWritePlan(requested, false, false, false));
        assertPlan(requested, true, true, sorted, new PlainWritePlan(requested, false, false, true));
    }

    private static void assertPlan(
        PlainSkipKind[] requested,
        boolean output,
        boolean inputsStream,
        boolean mayBeSorted,
        PlainWritePlan expected
    ) {
        final String inputs = "requested="
            + Arrays.toString(requested)
            + " output="
            + output
            + " inputsStream="
            + inputsStream
            + " sorted="
            + mayBeSorted;
        assertEquals(inputs, expected, PlainWritePlan.of(requested, output, inputsStream, mayBeSorted));
    }
}
