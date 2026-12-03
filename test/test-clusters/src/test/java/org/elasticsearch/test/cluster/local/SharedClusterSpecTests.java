/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.cluster.local;

import com.carrotsearch.randomizedtesting.RandomizedRunner;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.test.cluster.local.AbstractLocalClusterSpecBuilder.GRADLE_TEST_WORKER_SYSPROP;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesPattern;
import static org.junit.Assert.assertThrows;

/**
 * How {@code shared(true)} and {@code sharedPerFork()} treat a test task that runs several JVM forks. The Gradle build passes the
 * fork count and task path to the test JVM as system properties, which these tests set themselves.
 */
// building a cluster spec makes random choices, which need a randomized context
@RunWith(RandomizedRunner.class)
public class SharedClusterSpecTests {

    private static final String MAX_PARALLEL_FORKS = "tests.max.parallel.forks";
    private static final String TASK = "tests.task";

    private final Map<String, String> savedProperties = new HashMap<>();

    @Before
    public void saveProperties() {
        for (String key : new String[] { MAX_PARALLEL_FORKS, TASK, GRADLE_TEST_WORKER_SYSPROP }) {
            savedProperties.put(key, System.getProperty(key));
        }
        System.setProperty(TASK, ":some:project:someTask");
    }

    @After
    public void restoreProperties() {
        savedProperties.forEach((key, value) -> {
            if (value == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, value);
            }
        });
    }

    @Test
    public void testSharedIsRefusedWithParallelForks() {
        System.setProperty(MAX_PARALLEL_FORKS, "2");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> new DefaultLocalClusterSpecBuilder().shared(true));
        assertThat(e.getMessage(), containsString("maxParallelForks = 1"));
        assertThat(e.getMessage(), containsString("sharedPerFork()"));
    }

    @Test
    public void testSharedIsAllowedWithOneFork() {
        System.setProperty(MAX_PARALLEL_FORKS, "1");
        LocalClusterSpec spec = specOf(b -> b.shared(true));
        assertThat(spec.isShared(), is(true));
    }

    @Test
    public void testSharedPerForkIsAllowedWithParallelForks() {
        System.setProperty(MAX_PARALLEL_FORKS, "2");
        LocalClusterSpec spec = specOf(b -> b.sharedPerFork());
        assertThat(spec.isShared(), is(true));
    }

    /** The fork count is not even looked at, so a JVM started outside Gradle, which has no such property, can use it too. */
    @Test
    public void testSharedPerForkNeedsNoForkCount() {
        System.clearProperty(MAX_PARALLEL_FORKS);
        LocalClusterSpec spec = specOf(b -> b.sharedPerFork());
        assertThat(spec.isShared(), is(true));
    }

    @Test
    public void testSharedPerForkNamesTheWorkerInTheDefaultClusterName() {
        System.setProperty(GRADLE_TEST_WORKER_SYSPROP, "17");
        LocalClusterSpec spec = specOf(b -> b.sharedPerFork());
        assertThat(spec.getName(), matchesPattern("test-cluster-w17-[a-zA-Z0-9]{8}"));
    }

    @Test
    public void testSharedPerForkWithoutAWorkerUsesThePlainDefaultName() {
        System.clearProperty(GRADLE_TEST_WORKER_SYSPROP);
        LocalClusterSpec spec = specOf(b -> b.sharedPerFork());
        assertThat(spec.getName(), matchesPattern("test-cluster-[a-zA-Z0-9]{8}"));
    }

    @Test
    public void testSharedPerForkKeepsAnExplicitName() {
        System.setProperty(GRADLE_TEST_WORKER_SYSPROP, "17");
        LocalClusterSpec spec = specOf(b -> b.name("mine").sharedPerFork());
        assertThat(spec.getName(), equalTo("mine"));
    }

    /** Asking for {@code shared(true)} after {@code sharedPerFork()} still meets the guard, since the last call wins. */
    @Test
    public void testSharedAfterSharedPerForkIsStillRefusedWithParallelForks() {
        System.setProperty(MAX_PARALLEL_FORKS, "2");
        assertThrows(IllegalStateException.class, () -> new DefaultLocalClusterSpecBuilder().sharedPerFork().shared(true));
    }

    @Test
    public void testSharedFalseAfterSharedPerForkTurnsSharingOff() {
        System.setProperty(MAX_PARALLEL_FORKS, "1");
        System.setProperty(GRADLE_TEST_WORKER_SYSPROP, "17");
        LocalClusterSpec spec = specOf(b -> b.sharedPerFork().shared(false));
        assertThat(spec.isShared(), is(false));
        assertThat(spec.getName(), matchesPattern("test-cluster-[a-zA-Z0-9]{8}"));
    }

    @Test
    public void testOrdinaryClusterNameIgnoresTheWorker() {
        System.setProperty(GRADLE_TEST_WORKER_SYSPROP, "17");
        LocalClusterSpec spec = new DefaultLocalClusterSpecBuilder().buildClusterSpec();
        assertThat(spec.isShared(), is(false));
        assertThat(spec.getName(), matchesPattern("test-cluster-[a-zA-Z0-9]{8}"));
    }

    /** Builds the spec of a cluster configured by {@code config}, which the builder's fluent methods would otherwise hide. */
    static LocalClusterSpec specOf(Consumer<LocalClusterSpecBuilder<?>> config) {
        DefaultLocalClusterSpecBuilder builder = new DefaultLocalClusterSpecBuilder();
        config.accept(builder);
        return builder.buildClusterSpec();
    }
}
