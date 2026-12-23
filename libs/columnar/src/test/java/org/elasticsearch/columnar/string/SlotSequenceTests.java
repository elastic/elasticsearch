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

public class SlotSequenceTests extends ESTestCase {

    public void testTheFirstSlotOfEachChunkOpensIt() {
        final SlotSequence slots = new SlotSequence();
        assertTrue(slots.take(0, 0));
        assertFalse(slots.take(1, 0));
        assertTrue(slots.take(2, 3));
        assertFalse(slots.take(3, 3));
        assertTrue(slots.take(4, 7));
    }

    public void testASlotOutOfTurnIsRejected() {
        final SlotSequence slots = new SlotSequence();
        slots.take(0, 0);
        expectThrows(IllegalStateException.class, () -> slots.take(2, 0));
        expectThrows(IllegalStateException.class, () -> slots.take(0, 0));
    }

    public void testAChunkThatGoesBackIsRejected() {
        final SlotSequence slots = new SlotSequence();
        slots.take(0, 5);
        expectThrows(IllegalStateException.class, () -> slots.take(1, 4));
    }

    public void testAllTheSlotsMustHaveArrivedUnlessTheirNumberIsUnknown() {
        final SlotSequence slots = new SlotSequence();
        slots.take(0, 0);
        slots.take(1, 0);
        slots.requireAll(2);
        slots.requireAll(PlainSkipKind.UNKNOWN_VALUES);
        expectThrows(IllegalStateException.class, () -> slots.requireAll(3));
        expectThrows(IllegalStateException.class, () -> slots.requireAll(1));
    }
}
