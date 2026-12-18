/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.test;

import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.LeakTracker;

import java.io.IOException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class ESTestCaseLeakTrackerTests extends ESTestCase {

    public void testWrappedRefCountedReleasedPassesTeardown() {
        var rc = LeakTracker.wrap(new AbstractRefCounted() {
            @Override
            protected void closeInternal() {}
        });
        assertTrue(rc.decRef());
    }

    public void testUnclosedWrapFailsVerify() throws Exception {
        assumeLeakTrackingEnabled();
        new UnclosedWrapFixture().assertTeardownDetectsLeak();
    }

    public void testFailureMessageMentionsLeak() throws Exception {
        assumeLeakTrackingEnabled();
        new UnclosedWrapFixture().assertMessageContainsCreatedAt();
    }

    public void testSearchHitDecRefSatisfiesTeardown() {
        SearchHit hit = new SearchHit(0);
        assertTrue(hit.decRef());
    }

    public void testUnclosedSearchHitFailsVerify() throws Exception {
        assumeLeakTrackingEnabled();
        new UnclosedSearchHitFixture().assertTeardownDetectsLeak();
    }

    public void testTeardownReportsLeakEvenIfCleanupFails() {
        assumeLeakTrackingEnabled();
        var closeFailure = new IOException("deferred close failed");
        try (var leaked = LeakTracker.track(new Object()); var released = LeakTracker.track(new Object())) {
            closeBeforeLeakCheck(() -> { throw closeFailure; });
            closeBeforeLeakCheck(released::close);

            var failure = expectThrows(IOException.class, this::verifyNoOutstandingLeakTrackerLeaks);
            assertSame(closeFailure, failure);
            assertEquals(1, failure.getSuppressed().length);
            var leakReport = failure.getSuppressed()[0];
            assertThat(leakReport, instanceOf(AssertionError.class));
            assertThat(leakReport.getMessage(), containsString("Leaked resources (1)"));
        }
    }

    public void testFreshCollectorAfterClearIsEmpty() {
        var rc = LeakTracker.wrap(new AbstractRefCounted() {
            @Override
            protected void closeInternal() {}
        });
        assertTrue(rc.decRef());
        // After decRef(), the TrackedResource is removed from activeTrackers; @After verifies no leaks.
    }

    public void testTeardownWithoutBeforeDoesNotThrow() throws Exception {
        new SkippedBeforeFixture().verifyNoOutstandingLeakTrackerLeaks();
    }

    private static void assumeLeakTrackingEnabled() {
        assumeTrue("Leak tracking requires assertions", Assertions.ENABLED);
    }

    private static final class SkippedBeforeFixture extends ESTestCase {
        // before() intentionally not called — simulates setUp() throwing AssumptionViolatedException
        // before @Before methods run, which leaves testLeakWindow null.
    }

    private static final class UnclosedWrapFixture extends ESTestCase {
        void assertTeardownDetectsLeak() throws Exception {
            before();
            var rc = LeakTracker.wrap(new AbstractRefCounted() {
                @Override
                protected void closeInternal() {}
            });
            try {
                after();
                expectThrows(AssertionError.class, this::verifyNoOutstandingLeakTrackerLeaks);
            } finally {
                rc.decRef(); // release so TrackedResource.close() succeeds (idempotent if already drained by assertNoLeaks)
            }
        }

        void assertMessageContainsCreatedAt() throws Exception {
            before();
            var rc = LeakTracker.wrap(new AbstractRefCounted() {
                @Override
                protected void closeInternal() {}
            });
            try {
                after();
                AssertionError e = expectThrows(AssertionError.class, this::verifyNoOutstandingLeakTrackerLeaks);
                assertThat(e.getMessage(), containsString("Leaked resources"));
                assertThat(e.getMessage(), containsString("Created at:"));
            } finally {
                rc.decRef(); // release so TrackedResource.close() succeeds (idempotent if already drained by assertNoLeaks)
            }
        }
    }

    // Note: only SearchHit(int) and SearchHit(int, String, ...) reach LeakTracker.wrap() via refCounted==null.
    // SearchHit.unpooled() passes ALWAYS_REFERENCED directly and is NOT tracked by this registry.
    private static final class UnclosedSearchHitFixture extends ESTestCase {
        void assertTeardownDetectsLeak() throws Exception {
            before();
            SearchHit hit = new SearchHit(0);
            try {
                after();
                AssertionError e = expectThrows(AssertionError.class, this::verifyNoOutstandingLeakTrackerLeaks);
                assertThat(e.getMessage(), containsString("Leaked resources"));
            } finally {
                hit.decRef(); // release so TrackedResource.close() succeeds (idempotent if already drained by assertNoLeaks)
            }
        }
    }
}
