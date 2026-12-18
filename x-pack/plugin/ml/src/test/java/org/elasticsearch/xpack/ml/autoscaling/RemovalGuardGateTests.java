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
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats.NodeDeletionCost;
import org.elasticsearch.xpack.ml.autoscaling.RemovalGuard.Denial;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;

public class RemovalGuardGateTests extends ESTestCase {

    private static final String LOGGER = RemovalGuardGate.class.getCanonicalName();
    private static final String MARKER = RemovalGuardGate.LOG_MARKER;

    private final AtomicLong now = new AtomicLong();

    private static Denial aDenial() {
        return randomFrom(Denial.NO_RECEIVING_NODE, Denial.SHUTDOWN, Denial.SAVING_NEW_STATE, Denial.UNRESOLVED);
    }

    public void testDisabledGateAllowsTheRemovalWhateverTheCheckSays() {
        RemovalGuardGate gate = new RemovalGuardGate(false, now::get);
        assertThat(gate.allowRemoval(RemovalGuardGateTests::aDenial), equalTo(true));
        assertThat(gate.allowRemoval(() -> { throw new IllegalStateException("test"); }), equalTo(true));
    }

    public void testEnabledGateAppliesTheDenial() {
        RemovalGuardGate gate = new RemovalGuardGate(true, now::get);
        assertThat(gate.allowRemoval(() -> Denial.NONE), equalTo(true));
        assertThat(gate.allowRemoval(RemovalGuardGateTests::aDenial), equalTo(false));
    }

    public void testEnabledGateDeniesWhenTheCheckFails() {
        RemovalGuardGate gate = new RemovalGuardGate(true, now::get);
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("failure", LOGGER, Level.WARN, MARKER + " Checking*The removal is denied.")
            );
            assertThat(gate.allowRemoval(() -> { throw new IllegalStateException("test"); }), equalTo(false));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDeletionCostsAreDroppedWhenTheCheckFails() {
        RemovalGuardGate gate = new RemovalGuardGate(randomBoolean(), now::get);
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("failure", LOGGER, Level.WARN, MARKER + " Checking*No node deletion costs are sent.")
            );
            assertThat(gate.deletionCosts(() -> { throw new IllegalStateException("test"); }), equalTo(List.of()));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDeletionCostsPassThrough() {
        List<NodeDeletionCost> costs = List.of(new NodeDeletionCost("id", "name", 3));
        assertThat(new RemovalGuardGate(randomBoolean(), now::get).deletionCosts(() -> costs), equalTo(costs));
    }

    public void testDenialIsLoggedWhenItStartsChangesAndEndsAndOnceInAWhile() {
        RemovalGuardGate gate = new RemovalGuardGate(true, now::get);
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("start", LOGGER, Level.INFO, MARKER + " *shutting down*"));
            gate.allowRemoval(() -> Denial.SHUTDOWN);
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("repeat", LOGGER, Level.INFO, MARKER + "*"));
            now.addAndGet(RemovalGuardGate.RENOTIFY_INTERVAL.millis() - 1);
            gate.allowRemoval(() -> Denial.SHUTDOWN);
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("renotify", LOGGER, Level.INFO, MARKER + " *shutting down*"));
            now.addAndGet(1);
            gate.allowRemoval(() -> Denial.SHUTDOWN);
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("change", LOGGER, Level.INFO, MARKER + " *could not be resolved*"));
            gate.allowRemoval(() -> Denial.UNRESOLVED);
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("end", LOGGER, Level.INFO, MARKER + " Node removal is no longer denied.")
            );
            gate.allowRemoval(() -> Denial.NONE);
            mockLog.assertAllExpectationsMatched();
        }
    }
}
