/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.apache.logging.log4j.Level;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;

public class ChangeLoggerTests extends ESTestCase {

    private static final String LOGGER = ChangeLoggerTests.class.getCanonicalName();

    /** A body with a request id after the status must not make every cycle look like a change. */
    public void testOnlyTheStatusPartOfTheMessageDecidesWhetherItChanged() {
        ChangeLogger changeLogger = new ChangeLogger(LogManager.getLogger(ChangeLoggerTests.class));
        try (MockLog mockLog = MockLog.capture(ChangeLoggerTests.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("first", LOGGER, Level.WARN, "status [403]: request a"));
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("same status", LOGGER, Level.WARN, "status [403]: request b"));
            mockLog.addExpectation(new MockLog.SeenEventExpectation("changed", LOGGER, Level.WARN, "status [401]: request c"));
            changeLogger.problem(ChangeLogger.keyOf("status [403]: request a"), "status [403]: request a");
            changeLogger.problem(ChangeLogger.keyOf("status [403]: request b"), "status [403]: request b");
            changeLogger.problem(ChangeLogger.keyOf("status [401]: request c"), "status [401]: request c");
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testTheEndIsLoggedOnlyIfTheProblemWasPresent() {
        ChangeLogger changeLogger = new ChangeLogger(LogManager.getLogger(ChangeLoggerTests.class));
        try (MockLog mockLog = MockLog.capture(ChangeLoggerTests.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("end", LOGGER, Level.INFO, "over"));
            changeLogger.cleared("never started");
            changeLogger.problem(ChangeLogger.keyOf("problem [1]"), "problem [1]");
            changeLogger.cleared("over");
            changeLogger.cleared("over again");
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("quiet", LOGGER, Level.INFO, "never started"));
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("once", LOGGER, Level.INFO, "over again"));
            mockLog.assertAllExpectationsMatched();
        }
    }
}
