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

    private static PlainSkipKind randomKind() {
        return randomFrom(
            SortedSeparatorsSkip.INSTANCE,
            ChunkRangeSkip.forWriting(AdaptivePlainSkip.DEFAULT_BOUND_BYTES),
            BloomSkip.forWriting(between(1, 16))
        );
    }

    public void testAColumnThatCapturesNothingStreamsOnlyInputsThatCannotBeSorted() {
        for (PlainSkipKind requested : new PlainSkipKind[] { null, randomKind() }) {
            for (boolean output : new boolean[] { false, true }) {
                if (requested != null && output) {
                    continue;
                }
                assertPlan(requested, output, false, false, new PlainWritePlan(null, false, true, false));
                assertPlan(requested, output, false, true, new PlainWritePlan(null, false, true, false));
                assertPlan(requested, output, true, false, new PlainWritePlan(null, true, false, false));
                assertPlan(requested, output, true, true, new PlainWritePlan(null, false, true, false));
            }
        }
    }

    public void testAColumnThatAsksForARegionAndCanWriteItCapturesTheValues() {
        final PlainSkipKind requested = randomKind();
        final boolean sorted = randomBoolean();
        assertPlan(requested, true, false, sorted, new PlainWritePlan(requested, false, false, false));
        assertPlan(requested, true, true, sorted, new PlainWritePlan(requested, false, false, true));
    }

    private static void assertPlan(
        PlainSkipKind requested,
        boolean output,
        boolean inputsStream,
        boolean mayBeSorted,
        PlainWritePlan expected
    ) {
        final String inputs = "requested=" + requested + " output=" + output + " inputsStream=" + inputsStream + " sorted=" + mayBeSorted;
        assertEquals(inputs, expected, PlainWritePlan.of(requested, output, inputsStream, mayBeSorted));
    }
}
