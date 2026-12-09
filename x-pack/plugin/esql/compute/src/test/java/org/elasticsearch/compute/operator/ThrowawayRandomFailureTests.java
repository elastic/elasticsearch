/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.test.ESTestCase;

// Throw-away test for flakiness detection; do not merge.
public class ThrowawayRandomFailureTests extends ESTestCase {

    public void testFailsAtRandom() {
        assertTrue("fails at random on purpose", randomBoolean());
    }
}
