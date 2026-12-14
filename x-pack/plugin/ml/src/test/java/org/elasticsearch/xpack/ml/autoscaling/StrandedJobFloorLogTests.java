/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.Level;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;

public class StrandedJobFloorLogTests extends ESTestCase {

    private static final String LOGGER = StrandedJobFloorLog.class.getCanonicalName();
    private static final String MARKER = StrandedJobFloorLog.LOG_MARKER;

    private static void assertLogged(Level level, String message, Runnable report) {
        try (MockLog mockLog = MockLog.capture(StrandedJobFloorLog.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("expected", LOGGER, level, message));
            report.run();
            mockLog.assertAllExpectationsMatched();
        }
    }

    private static void assertNotLogged(Level level, Runnable report) {
        try (MockLog mockLog = MockLog.capture(StrandedJobFloorLog.class)) {
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("silent", LOGGER, level, MARKER + "*"));
            report.run();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testStartOfADifferenceShouldLogAtInfo() {
        var log = new StrandedJobFloorLog(false);
        assertLogged(
            Level.INFO,
            MARKER
                + " A waiting job fits on no active ML node. The minimum is [3] nodes with the floor and [1] nodes without it. "
                + "The floor is not applied. [2] jobs wait for a node. [2] ML nodes are active.",
            () -> log.reportDifference(1, 3, 2, 2)
        );
    }

    public void testAppliedFloorShouldSayIsApplied() {
        var log = new StrandedJobFloorLog(true);
        assertLogged(Level.INFO, MARKER + " * The floor is applied.*", () -> log.reportDifference(1, 3, 1, 2));
    }

    public void testSameDifferenceShouldLogAtDebugOnly() {
        var log = new StrandedJobFloorLog(false);
        log.reportDifference(1, 3, 1, 2);
        assertNotLogged(Level.INFO, () -> log.reportDifference(1, 3, 1, 2));
    }

    public void testChangedDifferenceShouldLogAtInfo() {
        var log = new StrandedJobFloorLog(false);
        log.reportDifference(1, 3, 1, 2);
        assertLogged(Level.INFO, MARKER + " * The minimum is [4] nodes with the floor and [1] nodes without it.*", () -> {
            log.reportDifference(1, 4, 1, 3);
        });
    }

    public void testEndOfADifferenceShouldLogOnce() {
        var log = new StrandedJobFloorLog(false);
        log.reportDifference(1, 3, 1, 2);
        assertLogged(Level.INFO, MARKER + " The floor and legacy autoscaling give the same minimum node count.", log::reportNoDifference);
        assertNotLogged(Level.INFO, log::reportNoDifference);
    }

    public void testNoDifferenceShouldNotLogWithoutAnEarlierDifference() {
        assertNotLogged(Level.INFO, new StrandedJobFloorLog(false)::reportNoDifference);
    }

    public void testFirstFailureShouldLogAtWarnAndLaterFailuresAtDebug() {
        var log = new StrandedJobFloorLog(false);
        assertLogged(Level.WARN, MARKER + " The stranded job floor failed. Legacy autoscaling is used.", () -> {
            log.reportFailure(new IllegalStateException("test"));
        });
        assertNotLogged(Level.WARN, () -> log.reportFailure(new IllegalStateException("test")));
    }

    public void testFailureAfterASuccessShouldLogAtWarnAgain() {
        var log = new StrandedJobFloorLog(false);
        log.reportFailure(new IllegalStateException("test"));
        log.reportNoDifference();
        assertLogged(Level.WARN, MARKER + " The stranded job floor failed*", () -> log.reportFailure(new IllegalStateException("test")));
    }
}
