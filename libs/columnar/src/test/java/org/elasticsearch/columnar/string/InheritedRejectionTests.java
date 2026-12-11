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
