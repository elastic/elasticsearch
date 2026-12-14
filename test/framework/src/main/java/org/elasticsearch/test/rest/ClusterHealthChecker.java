/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.rest;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;

/**
 * Finds the {@link ElasticsearchCluster}s a REST suite declares, so {@link ESRestTestCase} can check them for dead nodes after a
 * test fails.
 * <p>
 * This is kept apart from {@link ESRestTestCase} because {@code test-clusters} is an optional dependency of the test framework.
 * The test runner reflects over the members of a suite's whole class hierarchy, and a {@code test-clusters} type in a field's
 * signature, even as a generic type argument, fails every suite that runs without it on the classpath. Nothing here may be called
 * unless {@code test-clusters} is present.
 */
final class ClusterHealthChecker {

    private ClusterHealthChecker() {}

    /**
     * The clusters found for the suite that last had a test fail. Suites run one at a time, so this saves looking the clusters up
     * again for each further failure in the same suite, while a failure in a different suite finds that suite's clusters afresh.
     * The suite class and its clusters are kept together so they are always read as a matching pair.
     */
    private static volatile LastSuite lastSuite;

    private record LastSuite(Class<?> testClass, List<ElasticsearchCluster> clusters) {}

    /**
     * Checks whether every node of every cluster the suite declares is still running.
     *
     * @throws IOException if a node's process has died
     */
    static void checkHealth(Class<?> testClass) throws IOException {
        for (ElasticsearchCluster cluster : clusters(testClass)) {
            cluster.checkHealth();
        }
    }

    /**
     * Returns the clusters the suite declares in its {@code @ClassRule} fields, looking inside any {@link RuleChain} those fields
     * hold.
     */
    static List<ElasticsearchCluster> clusters(Class<?> testClass) {
        LastSuite last = lastSuite;
        if (last == null || last.testClass() != testClass) {
            last = new LastSuite(testClass, findClusters(testClass));
            lastSuite = last;
        }
        return last.clusters();
    }

    private static List<ElasticsearchCluster> findClusters(Class<?> testClass) {
        List<ElasticsearchCluster> clusters = new ArrayList<>();
        // stop at ESRestTestCase, since everything above it is test framework infrastructure that never declares clusters
        for (Class<?> cls = testClass; ESRestTestCase.class.isAssignableFrom(cls); cls = cls.getSuperclass()) {
            for (Object rule : classRules(cls)) {
                collectClusters(rule, clusters);
            }
        }
        return List.copyOf(clusters);
    }

    private static void collectClusters(Object rule, List<ElasticsearchCluster> clusters) {
        if (rule instanceof ElasticsearchCluster cluster) {
            clusters.add(cluster);
        } else if (rule instanceof RuleChain chain) {
            for (Object chained : chainedRules(chain)) {
                collectClusters(chained, clusters);
            }
        }
    }

    /**
     * Returns the values of the {@code @ClassRule} fields {@code cls} declares. Those fields have to be opened up first: a rule
     * field is usually public, but some suites declare one in a package private class, which puts it out of reach from this package.
     * JUnit opens up rule fields the same way when it collects them. Tests do not run on the module path, so there is no module
     * boundary to open here.
     */
    @SuppressForbidden(reason = "a @ClassRule field can be declared in a package private class, hiding it from this package")
    private static List<Object> classRules(Class<?> cls) {
        List<Object> rules = new ArrayList<>();
        for (Field field : cls.getDeclaredFields()) {
            if (field.isAnnotationPresent(ClassRule.class) == false || Modifier.isStatic(field.getModifiers()) == false) {
                continue;
            }
            field.setAccessible(true);
            try {
                rules.add(field.get(null));
            } catch (IllegalAccessException e) {
                throw new AssertionError("could not read @ClassRule [" + cls.getName() + "#" + field.getName() + "]", e);
            }
        }
        return rules;
    }

    /**
     * Returns the rules a {@link RuleChain} holds, which it keeps in a private field with no accessor. Without this, a cluster that
     * a suite chains together with other rules would be left out of the dead node check.
     */
    @SuppressForbidden(reason = "RuleChain exposes no accessor for the rules it holds")
    private static List<?> chainedRules(RuleChain chain) {
        try {
            Field rules = RuleChain.class.getDeclaredField("rulesStartingWithInnerMost");
            rules.setAccessible(true);
            return (List<?>) rules.get(chain);
        } catch (NoSuchFieldException | IllegalAccessException e) {
            throw new AssertionError("could not read the rules of a " + RuleChain.class.getName(), e);
        }
    }
}
