/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.test.ESTestCase;

public class StrictDynamicUpdateValidationTests extends ESTestCase {

    private final StrictDynamicUpdateValidation validation = new StrictDynamicUpdateValidation();

    public void testOffByDefault() {
        assertFalse(validation.isEnabled());
    }

    public void testOnAfterARejection() {
        validation.onRejected();

        assertTrue(validation.isEnabled());
    }

    public void testStaysOnUntilAnUpdateIsAccepted() {
        validation.onRejected();

        for (int i = between(2, 10); i > 0; i--) {
            // further rejections change nothing, and nothing but an acceptance switches it off
            if (randomBoolean()) {
                validation.onRejected();
            }
            assertTrue(validation.isEnabled());
        }
    }

    public void testOffAfterAnAcceptance() {
        validation.onRejected();
        validation.onRejected();

        validation.onAccepted();

        assertFalse(validation.isEnabled());
    }

    public void testAnAcceptanceWithoutARejectionChangesNothing() {
        validation.onAccepted();

        assertFalse(validation.isEnabled());
    }

    public void testRejectionAfterAnAcceptanceSwitchesItOnAgain() {
        validation.onRejected();
        validation.onAccepted();
        validation.onRejected();

        assertTrue(validation.isEnabled());
    }
}
