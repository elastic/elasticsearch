/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.cluster.local;

import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.util.resource.Resource;

import java.util.function.Consumer;
import java.util.function.Supplier;

public interface LocalClusterSpecBuilder<T extends ElasticsearchCluster> extends LocalSpecBuilder<LocalClusterSpecBuilder<T>> {

    /**
     * Sets the node name. By default, a randomized name starting with string {@code "test-cluster-"} is used.
     */
    LocalClusterSpecBuilder<T> name(String name);

    /**
     * Apply configuration from a {@link LocalClusterConfigProvider}. This configuration is applied eagerly. Subsequent calls to this
     * builder will override provider settings.
     */
    LocalClusterSpecBuilder<T> apply(LocalClusterConfigProvider configProvider);

    /**
     * Apply configuration from a {@link LocalClusterConfigProvider} created by the given {@link Supplier}. This configuration is applied
     * lazily and will override existing builder settings.
     */
    LocalClusterSpecBuilder<T> apply(Supplier<LocalClusterConfigProvider> configProvider);

    /**
     * Sets the number of nodes for the cluster.
     */
    LocalClusterSpecBuilder<T> nodes(int nodes);

    /**
     * Adds a new node to the cluster and configures the node.
     */
    LocalClusterSpecBuilder<T> withNode(Consumer<? super LocalNodeSpecBuilder> config);

    /**
     * Configures an existing node.
     *
     * @param index the index of the node to configure
     * @param config configuration to apply to the node
     */
    LocalClusterSpecBuilder<T> node(int index, Consumer<? super LocalNodeSpecBuilder> config);

    /**
     * Register a user using the default test role, as an operator
     */
    LocalClusterSpecBuilder<T> user(String username, String password);

    /**
     * Register a user using the given role.
     * @param operator If true, configure the user as an operator.
     *                 <em>Note</em>: This does <strong>not</strong> automatically enable operator privileges on the cluster
     */
    LocalClusterSpecBuilder<T> user(String username, String password, String role, boolean operator);

    /**
     * Register a roles file with cluster via the supplied {@link Resource}.
     */
    LocalClusterSpecBuilder<T> rolesFile(Resource rolesFile);

    /**
     * Configure whether this cluster should be shared across test suites (classes). If set to {@code true} then the cluster will not be
     * shut down or recreated before the next test suite begins execution. This setting is {@code false} by default.
     *
     * @param isShared whether the cluster should be shared
     */
    LocalClusterSpecBuilder<T> shared(Boolean isShared);

    /**
     * Share this cluster across the test suites (classes) that run in the same test JVM, like {@code shared(true)}, but also allow the
     * test task to run more than one JVM fork. {@code shared(true)} refuses parallel forks because each fork would quietly start its
     * own copy of a cluster that the test author meant to start once. This option asks for that on purpose: each fork starts one cluster
     * the first time one of its suites needs it and reuses it for every later suite in that fork.
     * <p>
     * The clusters of different forks share nothing: each has its own working directory, ports and, unless {@link #name(String)} is set,
     * a cluster name that includes the Gradle test worker id. Like any shared cluster, it is stopped when its JVM exits. Suites must not
     * depend on which other suites ran against the same cluster before them, because the split of suites across forks is not fixed.
     * <p>
     * Builders based on {@link AbstractLocalClusterSpecBuilder} support this. The interface's default throws
     * {@link UnsupportedOperationException}, so that other implementations keep compiling without claiming support.
     */
    default LocalClusterSpecBuilder<T> sharedPerFork() {
        // A default so that builders implementing this interface directly keep compiling; AbstractLocalClusterSpecBuilder overrides it
        throw new UnsupportedOperationException(getClass().getName() + " does not support per-fork shared clusters");
    }

    T build();
}
