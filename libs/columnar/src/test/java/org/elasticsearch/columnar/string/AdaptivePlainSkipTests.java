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

public class AdaptivePlainSkipTests extends ESTestCase {

    public void testBoundBytesOutsideTheRangeAreRejected() {
        final int tooFew = randomIntBetween(Integer.MIN_VALUE, AdaptivePlainSkip.MIN_BOUND_BYTES - 1);
        final int tooMany = randomIntBetween(AdaptivePlainSkip.MAX_BOUND_BYTES + 1, Integer.MAX_VALUE);
        for (final int bytes : new int[] { tooFew, tooMany }) {
            final IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> AdaptivePlainSkip.DEFAULT.withBoundBytes(bytes)
            );
            assertThat(e.getMessage(), containsString("boundBytes must be in [1, 256], got " + bytes));
        }
    }

    public void testASettingKeepsTheOthers() {
        final int bytes = randomIntBetween(AdaptivePlainSkip.MIN_BOUND_BYTES, AdaptivePlainSkip.MAX_BOUND_BYTES);
        final SkipEligibility eligibility = new SkipEligibility(randomIntBetween(1, 4096), 10, 0.5, 5, 0.8);
        final boolean enabled = randomBoolean();
        final AdaptivePlainSkip skip = AdaptivePlainSkip.of(enabled).withBoundBytes(bytes).withEligibility(eligibility);
        assertEquals(enabled, skip.enabled());
        assertEquals(bytes, skip.boundBytes());
        assertEquals(eligibility, skip.eligibility());
        assertEquals(
            AdaptivePlainSkip.DEFAULT,
            skip.withEnabled(true).withBoundBytes(AdaptivePlainSkip.DEFAULT_BOUND_BYTES).withEligibility(SkipEligibility.DEFAULT)
        );
        assertEquals(!enabled, skip.withEnabled(!enabled).enabled());
        assertEquals(bytes, skip.withEnabled(!enabled).boundBytes());
    }

    public void testAnEligibilityIsRequired() {
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> AdaptivePlainSkip.DEFAULT.withEligibility(null)
        );
        assertThat(e.getMessage(), containsString("an eligibility is required"));
    }

    public void testTheOptionsKeepTheSettingsThroughOtherChanges() {
        final AdaptivePlainSkip skip = AdaptivePlainSkip.DEFAULT.withBoundBytes(randomIntBetween(1, 256))
            .withEligibility(new SkipEligibility(randomIntBetween(1, 4096), 9, 0.6, 3, 0.7));
        final StringColumnOptions options = StringColumnOptions.DEFAULT.withAdaptivePlainSkip(skip);
        assertEquals(skip, options.adaptivePlainSkip());
        assertEquals(skip, options.withSizes(StringColumnOptions.DEFAULT_SIZES).adaptivePlainSkip());
        assertEquals(skip, options.withSingleValued(true).adaptivePlainSkip());
        assertEquals(skip, options.withoutSkipIndex().adaptivePlainSkip());
        assertEquals(skip, options.withPlainSkipIndex(true).adaptivePlainSkip());
        assertEquals(skip.withEnabled(false), options.withAdaptivePlainSkipIndex(false).adaptivePlainSkip());
        assertFalse(options.withAdaptivePlainSkipIndex(false).enableAdaptivePlainSkipIndex());
        assertEquals(
            skip,
            options.withPolicies(StringColumnOptions.DEFAULT.dictionary(), StringColumnOptions.DEFAULT.summary()).adaptivePlainSkip()
        );
    }
}
