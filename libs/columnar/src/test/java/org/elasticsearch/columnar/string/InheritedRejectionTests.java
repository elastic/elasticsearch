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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class InheritedRejectionTests extends ESTestCase {

    private static final StringColumnMetadata.Plain.Skipper REJECTION = StringColumnMetadata.Plain.Skipper.REJECTION;

    public void testNothingIsInheritedWithoutARejection() {
        final InheritedRejection rejection = new InheritedRejection();
        assertFalse(rejection.holds());
        rejection.add(null, between(1, 1000));
        assertFalse(rejection.holds());
    }

    public void testInputsThatRecordNothingMayHoldUpToAQuarterOfTheSlots() {
        final int third = between(1, 1000);
        final InheritedRejection rejection = new InheritedRejection();
        rejection.add(REJECTION, 3L * third);
        assertTrue(rejection.holds());
        rejection.add(null, third);
        assertTrue(rejection.holds());
        rejection.add(null, 1);
        assertFalse(rejection.holds());
    }

    public void testTheQuarterRoundsDown() {
        for (long rejected : new long[] { 1, 2, 4, 5, 7 }) {
            final InheritedRejection rejection = new InheritedRejection();
            rejection.add(REJECTION, rejected);
            rejection.add(null, rejected / 3);
            assertTrue("rejected " + rejected, rejection.holds());
            rejection.add(null, 1);
            assertFalse("rejected " + rejected, rejection.holds());
        }
    }

    public void testInputsInAnyOrder() {
        final StringColumnMetadata.Plain.Skipper region = new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 0, 1, 1);
        final List<StringColumnMetadata.Plain.Skipper> recorded = new ArrayList<>();
        final List<Long> slots = new ArrayList<>();
        long rejected = 0;
        long unjudged = 0;
        boolean vetoed = false;
        for (int i = between(1, 8); i > 0; i--) {
            final long count = between(0, 100);
            final int kind = between(0, 5);
            if (kind == 0) {
                recorded.add(region);
                vetoed = true;
            } else if (kind < 3) {
                recorded.add(null);
                unjudged += count;
            } else {
                recorded.add(REJECTION);
                rejected += count;
            }
            slots.add(count);
        }
        final boolean expected = vetoed == false && rejected > 0 && 3 * unjudged <= rejected;
        final List<Integer> order = new ArrayList<>();
        for (int i = 0; i < slots.size(); i++) {
            order.add(i);
        }
        for (int round = 0; round < 3; round++) {
            Collections.shuffle(order, random());
            final InheritedRejection rejection = new InheritedRejection();
            for (int i : order) {
                rejection.add(recorded.get(i), slots.get(i));
            }
            assertEquals(expected, rejection.holds());
        }
    }

    public void testAnInputWithARegionEndsTheRejection() {
        final InheritedRejection rejection = new InheritedRejection();
        rejection.add(REJECTION, 1_000_000);
        rejection.add(
            new StringColumnMetadata.Plain.Skipper(randomFrom(SortedSeparatorsSkip.ID, ChunkRangeSkip.ID), 0, 1, 1),
            between(1, 10)
        );
        assertFalse(rejection.holds());
    }

    public void testAForeignInputEndsTheRejection() {
        final InheritedRejection rejection = new InheritedRejection();
        rejection.add(REJECTION, 1_000_000);
        rejection.addForeign();
        assertFalse(rejection.holds());
    }
}
