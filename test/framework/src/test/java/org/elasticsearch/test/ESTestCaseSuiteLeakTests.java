/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import org.elasticsearch.core.Assertions;
import org.elasticsearch.transport.LeakTracker;
import org.junit.Before;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

/** Covers how suite teardown reports leaks alongside failures from deferred resource cleanup. */
public class ESTestCaseSuiteLeakTests extends ESTestCase {

    @Before
    public void onlyRunWhenAssertionsAreEnabled() {
        assumeTrue("Leak tracking requires assertions", Assertions.ENABLED);
    }

    public void testSuiteLeakIsReportedEvenIfCleanupFails() {
        var window = LeakTracker.newSuiteWindow();
        var closeFailure = new IOException("deferred close failed");
        try (var leaked = LeakTracker.trackUntilSuiteEnd(new Object()); var released = LeakTracker.trackUntilSuiteEnd(new Object())) {
            var failure = expectThrows(
                IOException.class,
                () -> closeSuiteResourcesAndCheckForLeaks(List.of(() -> { throw closeFailure; }, released::close), window)
            );
            assertSame(closeFailure, failure);
            assertEquals(1, failure.getSuppressed().length);
            var leakReport = failure.getSuppressed()[0];
            assertThat(leakReport, instanceOf(AssertionError.class));
            assertThat(leakReport.getMessage(), containsString("Leaked resources (1)"));
            assertFalse(window.hasLeaks());
        }
    }

    public void testSuiteLeakIsThePrimaryFailureWhenCleanupSucceeds() {
        var window = LeakTracker.newSuiteWindow();
        try (var leaked = LeakTracker.trackUntilSuiteEnd(new Object())) {
            var failure = expectThrows(AssertionError.class, () -> closeSuiteResourcesAndCheckForLeaks(List.of(), window));
            assertThat(failure.getMessage(), containsString("Leaked resources (1)"));
        }
    }
}
