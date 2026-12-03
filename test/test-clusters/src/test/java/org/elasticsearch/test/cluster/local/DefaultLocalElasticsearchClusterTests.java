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

import org.junit.Test;
import org.junit.runner.Description;
import org.junit.runner.RunWith;
import org.junit.runners.model.Statement;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;

/**
 * The lifecycle {@link DefaultLocalElasticsearchCluster} gives a cluster across the test suites that use it as a class rule: a shared
 * cluster, whether {@code shared(true)} or {@code sharedPerFork()}, starts once and stays up, and any other starts and stops with each
 * suite.
 */
// building a cluster spec makes random choices, which need a randomized context
@RunWith(RandomizedRunner.class)
public class DefaultLocalElasticsearchClusterTests {

    @Test
    public void testSharedPerForkClusterStartsOnceAndIsNeverClosed() throws Throwable {
        List<String> events = new ArrayList<>();
        var cluster = clusterRecordingTo(events, () -> SharedClusterSpecTests.specOf(b -> b.sharedPerFork()));

        runSuite(cluster, events);
        runSuite(cluster, events);

        assertThat(events, contains("create", "start", "suite", "suite"));
    }

    @Test
    public void testUnsharedClusterIsCreatedAndClosedForEachSuite() throws Throwable {
        List<String> events = new ArrayList<>();
        var cluster = clusterRecordingTo(events, () -> new DefaultLocalClusterSpecBuilder().buildClusterSpec());

        runSuite(cluster, events);
        runSuite(cluster, events);

        assertThat(events, contains("create", "start", "suite", "close", "create", "start", "suite", "close"));
    }

    private static void runSuite(DefaultLocalElasticsearchCluster<LocalClusterSpec, LocalClusterHandle> cluster, List<String> events)
        throws Throwable {
        cluster.apply(new Statement() {
            @Override
            public void evaluate() {
                events.add("suite");
            }
        }, Description.createSuiteDescription(DefaultLocalElasticsearchClusterTests.class)).evaluate();
    }

    private static DefaultLocalElasticsearchCluster<LocalClusterSpec, LocalClusterHandle> clusterRecordingTo(
        List<String> events,
        Supplier<LocalClusterSpec> spec
    ) {
        return new DefaultLocalElasticsearchCluster<>(spec, new RecordingFactory(events));
    }

    /**
     * Hands out handles that record their lifecycle instead of starting Elasticsearch, which would need a distribution this project
     * doesn't build. The handle is a {@link Proxy} because only {@code start} and {@code close} matter here and
     * {@link LocalClusterHandle} has some two dozen other methods; a call to any of those fails the test.
     */
    private record RecordingFactory(List<String> events) implements LocalClusterFactory<LocalClusterSpec, LocalClusterHandle> {
        @Override
        public LocalClusterHandle create(LocalClusterSpec spec) {
            events.add("create");
            return (LocalClusterHandle) Proxy.newProxyInstance(
                LocalClusterHandle.class.getClassLoader(),
                new Class<?>[] { LocalClusterHandle.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "start", "close" -> {
                        events.add(method.getName());
                        yield null;
                    }
                    // Object's own methods behave as usual, so that logging or hashing the handle doesn't fail the test
                    case "toString" -> "RecordingHandle";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new AssertionError("unexpected call to " + method);
                }
            );
        }
    }
}
