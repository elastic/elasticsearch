/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.logging.log4j.Level;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.VerificationException;

/**
 * A node that cannot plan its part of an external source query logs why. A query it refuses is the client's error and is
 * answered to the client, so only a server error is logged at WARN.
 */
@TestLogging(
    value = "org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler:DEBUG",
    reason = "a client error is logged at DEBUG, and the tests assert it is logged there and not at WARN"
)
public class DataNodeComputeHandlerPlanFailureLogTests extends ESTestCase {

    private static final String MESSAGE = "failed to plan external source compute on data node [node-1], session [session-1]";

    public void testRefusedQueryIsLoggedAtDebug() {
        VerificationException refusal = new VerificationException("cannot move");
        assertLoggedAt(refusal, Level.DEBUG, Level.WARN);
    }

    public void testServerErrorIsLoggedAtWarn() {
        assertLoggedAt(new IllegalStateException("planner mistake"), Level.WARN, Level.DEBUG);
    }

    private static void assertLoggedAt(Exception e, Level level, Level notLevel) {
        String logger = DataNodeComputeHandler.class.getCanonicalName();
        MockLog.assertThatLogger(
            () -> DataNodeComputeHandler.logLocalPlanFailure("node-1", "session-1", e),
            DataNodeComputeHandler.class,
            new MockLog.SeenEventExpectation("at " + level, logger, level, MESSAGE),
            new MockLog.UnseenEventExpectation("not at " + notLevel, logger, notLevel, MESSAGE)
        );
    }
}
