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
import org.elasticsearch.xpack.ml.autoscaling.FragmentationAwareScaling.Decision;

import java.util.concurrent.atomic.AtomicLong;

public class FragmentationAwareScalingTests extends ESTestCase {

    private static final String LOGGER = FragmentationAwareScaling.class.getCanonicalName();
    private static final Decision LEGACY = new Decision(1, false);
    private static final Decision AWARE = new Decision(7, false);

    private final AtomicLong clock = new AtomicLong(0);

    private FragmentationAwareScaling scaling(boolean enabled) {
        return new FragmentationAwareScaling(enabled, clock::get);
    }

    private static void assertLogged(Level level, String message, boolean expected, Runnable action) {
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                expected
                    ? new MockLog.SeenEventExpectation("log", LOGGER, level, message)
                    : new MockLog.UnseenEventExpectation("log", LOGGER, level, message)
            );
            action.run();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDivergenceShouldBeLoggedWhenItStartsAndAgainAfterTheRenotifyInterval() {
        FragmentationAwareScaling scaling = scaling(true);
        Runnable report = () -> scaling.report(LEGACY, AWARE, 1, 6);

        assertLogged(
            Level.INFO,
            "[ml_autoscaling_fragmentation] ML autoscaling requests [7] nodes and no node removal. "
                + "Legacy autoscaling would request [1] nodes and no node removal. [1] jobs wait for a node. [6] ML nodes are active.",
            true,
            report
        );

        clock.addAndGet(FragmentationAwareScaling.RENOTIFY_INTERVAL.millis() - 1);
        assertLogged(Level.INFO, "[ml_autoscaling_fragmentation]", false, report);

        clock.addAndGet(1);
        assertLogged(Level.INFO, "[ml_autoscaling_fragmentation] ML autoscaling requests [7] nodes", true, report);
    }

    public void testChangedDivergenceShouldBeLoggedAgain() {
        FragmentationAwareScaling scaling = scaling(true);
        scaling.report(LEGACY, AWARE, 1, 6);
        assertLogged(
            Level.INFO,
            "[ml_autoscaling_fragmentation] ML autoscaling requests [8] nodes",
            true,
            () -> scaling.report(LEGACY, new Decision(8, false), 2, 6)
        );
    }

    public void testEndOfDivergenceShouldBeLoggedOnce() {
        FragmentationAwareScaling scaling = scaling(true);
        scaling.report(LEGACY, AWARE, 1, 6);
        Runnable same = () -> scaling.report(LEGACY, LEGACY, 0, 6);

        assertLogged(Level.INFO, "[ml_autoscaling_fragmentation] Fragmentation-aware autoscaling and legacy", true, same);
        assertLogged(Level.INFO, "[ml_autoscaling_fragmentation]", false, same);
    }

    public void testAgreeingDecisionsShouldNotBeLogged() {
        FragmentationAwareScaling scaling = scaling(true);
        assertLogged(Level.INFO, "[ml_autoscaling_fragmentation]", false, () -> scaling.report(LEGACY, LEGACY, 0, 6));
    }

    public void testDisabledModeShouldSayWhatItWouldRequest() {
        FragmentationAwareScaling scaling = scaling(false);
        assertLogged(
            Level.INFO,
            "[ml_autoscaling_fragmentation] Fragmentation-aware autoscaling is disabled. It would request [7] nodes and no node removal. "
                + "Legacy autoscaling requests [1] nodes and no node removal.",
            true,
            () -> scaling.report(LEGACY, AWARE, 1, 6)
        );
    }

    public void testFailureShouldBeLoggedAsWarningAtMostOncePerInterval() {
        FragmentationAwareScaling scaling = scaling(true);
        String message = "[ml_autoscaling_fragmentation] Fragmentation-aware autoscaling failed. Legacy autoscaling is used.";
        Runnable fail = () -> scaling.reportFailure(new IllegalStateException("test"));

        assertLogged(Level.WARN, message, true, fail);
        clock.addAndGet(FragmentationAwareScaling.RENOTIFY_INTERVAL.millis() - 1);
        assertLogged(Level.WARN, message, false, fail);
        clock.addAndGet(1);
        assertLogged(Level.WARN, message, true, fail);
    }
}
