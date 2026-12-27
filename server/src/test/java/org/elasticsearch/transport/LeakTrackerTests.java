/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.ReachabilityChecker;
import org.junit.Before;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

public class LeakTrackerTests extends ESTestCase {

    private static final Logger logger = LogManager.getLogger();

    private final TrackedObjectLifecycle trackedObjectLifecycle;
    private ReachabilityChecker reachabilityChecker;

    @Before
    public void createReachabilityTracker() {
        reachabilityChecker = new ReachabilityChecker();
    }

    @Before
    public void onlyRunWhenAssertionsAreEnabled() {
        assumeTrue("Many of these tests don't make sense when assertions are disabled", Assertions.ENABLED);
    }

    public LeakTrackerTests(@Name("trackingMethod") TrackedObjectLifecycle trackedObjectLifecycle) {
        this.trackedObjectLifecycle = trackedObjectLifecycle;
    }

    @ParametersFactory(shuffle = false)
    public static Iterable<Object[]> parameters() {
        return Stream.of(
            new PojoTrackedObjectLifecycle(),
            new ReleasableTrackedObjectLifecycle(),
            new ReferenceCountedTrackedObjectLifecycle()
        ).map(i -> new Object[] { i }).toList();
    }

    @SuppressWarnings("resource")
    public void testWillDetectLeakWithAssertNoLeaks() {
        var window = LeakTracker.newWindow();
        trackedObjectLifecycle.createAndTrack(reachabilityChecker);
        expectThrows(AssertionError.class, window::assertNoLeaks);
        // window.assertNoLeaks() drained the leaked resource, so @After will not double-report.
    }

    public void testWillNotLogErrorWhenTrackedObjectIsClosed() throws IOException {
        // Close before letting it go out of scope
        trackedObjectLifecycle.createAndTrack(reachabilityChecker).close();
        reachabilityChecker.ensureUnreachable();
    }

    public void testUntrackResourcesOfStoppedOwner() throws IOException {
        final var window = LeakTracker.newWindow();
        final var owner = new Object();
        final var ownedResources = new ArrayList<Closeable>();
        final var otherOwnerResources = new ArrayList<Closeable>();
        LeakTracker.runAsOwner(owner, () -> {
            LeakTracker.runAsOwner(
                new Object(),
                () -> otherOwnerResources.add(trackedObjectLifecycle.createAndTrack(new ReachabilityChecker()))
            );
            ownedResources.add(trackedObjectLifecycle.createAndTrack(reachabilityChecker));
        });
        try (var unownedResource = trackedObjectLifecycle.createAndTrack(new ReachabilityChecker())) {
            final var unreleased = LeakTracker.unreleasedResourcesOf(owner);
            assertThat(unreleased, hasSize(1));
            final var resource = unreleased.getFirst();
            assertTrue(resource.createdIn(trackedObjectLifecycle.getClass().getName(), "createAndTrack"));
            assertFalse(resource.createdIn(trackedObjectLifecycle.getClass().getName(), "toString"));
            assertFalse(resource.createdIn(LeakTrackerTests.class.getName(), "createAndTrack"));

            resource.untrack();
            assertThat(LeakTracker.unreleasedResourcesOf(owner), empty());
            assertFalse(resource.createdIn(trackedObjectLifecycle.getClass().getName(), "createAndTrack"));
        }
        otherOwnerResources.getFirst().close();
        window.assertNoLeaks();
        // Releasing a resource after untrack() is harmless.
        ownedResources.getFirst().close();
    }

    /**
     * Encapsulates the lifecycle for a particular type of tracked object
     */
    public interface TrackedObjectLifecycle {

        /**
         * Create the tracked object, implementations must
         * - track it with the {@link LeakTracker}
         * - register it with the passed reachability checker
         * @param reachabilityChecker The reachability checker
         * @return A {@link Closeable} that retains a reference to the tracked object, and when closed will do the appropriate cleanup
         */
        Closeable createAndTrack(ReachabilityChecker reachabilityChecker);
    }

    private static class PojoTrackedObjectLifecycle implements TrackedObjectLifecycle {

        @Override
        public Closeable createAndTrack(ReachabilityChecker reachabilityChecker) {
            final Object object = reachabilityChecker.register(new Object());
            final Releasable leak = LeakTracker.track(object);
            return () -> {
                logger.info("This log line retains a reference to {}", object);
                leak.close();
            };
        }

        @Override
        public String toString() {
            return "LeakTracker.track(Object)";
        }
    }

    private static class ReferenceCountedTrackedObjectLifecycle implements TrackedObjectLifecycle {

        @Override
        public Closeable createAndTrack(ReachabilityChecker reachabilityChecker) {
            RefCounted refCounted = LeakTracker.wrap(reachabilityChecker.register((RefCounted) AbstractRefCounted.of(() -> {})));
            refCounted.incRef();
            refCounted.tryIncRef();
            return () -> {
                refCounted.decRef();    // tryIncRef
                refCounted.decRef();    // incRef
                refCounted.decRef();    // implicit
            };
        }

        @Override
        public String toString() {
            return "LeakTracker.wrap(RefCounted)";
        }
    }

    private static class ReleasableTrackedObjectLifecycle implements TrackedObjectLifecycle {

        @Override
        public Closeable createAndTrack(ReachabilityChecker reachabilityChecker) {
            return LeakTracker.wrap(reachabilityChecker.register(Releasables.assertOnce(() -> {})));
        }

        @Override
        public String toString() {
            return "LeakTracker.wrap(Releasable)";
        }
    }
}
