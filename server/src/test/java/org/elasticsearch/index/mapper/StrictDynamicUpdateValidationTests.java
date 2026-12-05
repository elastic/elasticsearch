/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicLong;

public class StrictDynamicUpdateValidationTests extends ESTestCase {

    private final AtomicLong nanos = new AtomicLong(randomLongBetween(-1_000_000_000L, 1_000_000_000L));
    private final TimeValue window = TimeValue.timeValueSeconds(60);
    private final StrictDynamicUpdateValidation validation = new StrictDynamicUpdateValidation(nanos::get, window);

    public void testOffByDefault() {
        assertFalse(validation.isEnabled());
    }

    public void testOnAfterARejectionForTheLengthOfTheWindow() {
        validation.onRejected();

        assertTrue(validation.isEnabled());
        nanos.addAndGet(window.nanos() - 1);
        assertTrue(validation.isEnabled());
        nanos.addAndGet(1);
        assertFalse(validation.isEnabled());
    }

    public void testOffForGoodOnceTheWindowHasPassed() {
        validation.onRejected();
        nanos.addAndGet(window.nanos());

        assertFalse(validation.isEnabled());
        assertFalse(validation.isEnabled());
    }

    public void testRejectionAfterTheWindowHasPassedSwitchesItOnAgain() {
        validation.onRejected();
        nanos.addAndGet(window.nanos());
        assertFalse(validation.isEnabled());

        validation.onRejected();

        assertTrue(validation.isEnabled());
    }

    public void testOffAfterAnAcceptance() {
        validation.onRejected();
        validation.onAccepted();

        assertFalse(validation.isEnabled());
    }

    public void testAnAcceptanceWithoutARejectionChangesNothing() {
        validation.onAccepted();

        assertFalse(validation.isEnabled());
    }

    public void testAnotherRejectionExtendsTheWindow() {
        validation.onRejected();
        nanos.addAndGet(window.nanos() / 2);
        validation.onRejected();
        nanos.addAndGet(window.nanos() / 2 + 1);

        assertTrue(validation.isEnabled());
        nanos.addAndGet(window.nanos() / 2);
        assertFalse(validation.isEnabled());
    }

    public void testRejectionAfterAnAcceptanceSwitchesItOnAgain() {
        validation.onRejected();
        validation.onAccepted();
        validation.onRejected();

        assertTrue(validation.isEnabled());
    }
}
