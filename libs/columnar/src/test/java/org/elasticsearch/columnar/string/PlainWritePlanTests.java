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
        return randomFrom(SortedSeparatorsSkip.INSTANCE, BloomSkip.forWriting(between(1, 16)));
    }

    public void testAColumnThatCapturesNothingStreamsOnlyInputsThatCannotBeSorted() {
        for (boolean region : new boolean[] { false, true }) {
            for (boolean ranges : new boolean[] { false, true }) {
                final PlainSkipKind requested = region ? randomKind() : null;
                // Nothing is captured where no region is asked for, or where there is no output to write one to.
                final boolean output = (region || ranges) == false && randomBoolean();
                assertPlan(requested, ranges, output, false, false, new PlainWritePlan(null, false, false, true, false));
                assertPlan(requested, ranges, output, false, true, new PlainWritePlan(null, false, false, true, false));
                assertPlan(requested, ranges, output, true, false, new PlainWritePlan(null, false, true, false, false));
                assertPlan(requested, ranges, output, true, true, new PlainWritePlan(null, false, false, true, false));
            }
        }
        final PlainSkipKind requested = randomKind();
        assertPlan(requested, randomBoolean(), false, true, false, new PlainWritePlan(null, false, true, false, false));
    }

    public void testAColumnThatAsksForARegionAndCanWriteItCapturesTheValues() {
        final PlainSkipKind requested = randomKind();
        final boolean sorted = randomBoolean();
        assertPlan(requested, false, true, false, sorted, new PlainWritePlan(requested, false, false, false, false));
        assertPlan(requested, false, true, true, sorted, new PlainWritePlan(requested, false, false, false, true));
    }

    public void testTheBoundsOfChunksAreARegionBesideTheOneThatServesTerms() {
        final PlainSkipKind requested = randomBoolean() ? null : randomKind();
        final boolean sorted = randomBoolean();
        assertPlan(requested, true, true, false, sorted, new PlainWritePlan(requested, true, false, false, false));
        assertPlan(requested, true, true, true, sorted, new PlainWritePlan(requested, true, false, false, true));
    }

    private static void assertPlan(
        PlainSkipKind requested,
        boolean ranges,
        boolean output,
        boolean inputsStream,
        boolean mayBeSorted,
        PlainWritePlan expected
    ) {
        final String inputs = "requested="
            + requested
            + " ranges="
            + ranges
            + " output="
            + output
            + " inputsStream="
            + inputsStream
            + " sorted="
            + mayBeSorted;
        assertEquals(inputs, expected, PlainWritePlan.of(requested, ranges, output, inputsStream, mayBeSorted));
    }
}
