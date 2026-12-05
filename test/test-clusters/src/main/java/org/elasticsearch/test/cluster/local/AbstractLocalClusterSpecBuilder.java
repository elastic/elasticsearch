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
import org.elasticsearch.test.cluster.local.LocalClusterSpec.LocalNodeSpec;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.local.model.User;
import org.elasticsearch.test.cluster.util.Version;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.carrotsearch.randomizedtesting.RandomizedTest.randomAsciiAlphanumOfLength;
import static com.carrotsearch.randomizedtesting.RandomizedTest.randomBoolean;

public abstract class AbstractLocalClusterSpecBuilder<T extends ElasticsearchCluster> extends AbstractLocalSpecBuilder<
    LocalClusterSpecBuilder<T>> implements LocalClusterSpecBuilder<T> {

    private static final Version BATCH_INDEXING_SETTING_VERSION = Version.fromString("9.4.0");
    private static final String TESTS_MAX_PARALLEL_FORKS_SYSPROP = "tests.max.parallel.forks";
    /** Set by Gradle in each test JVM it forks; unique among the forks of one build. */
    static final String GRADLE_TEST_WORKER_SYSPROP = "org.gradle.test.worker";

    @Nullable
    private String name;
    private boolean shared = false;
    private boolean perFork = false;
    private final List<DefaultLocalNodeSpecBuilder> nodeBuilders = new ArrayList<>();
    private final List<User> users = new ArrayList<>();
    private final List<Resource> roleFiles = new ArrayList<>();
    private final List<Supplier<LocalClusterConfigProvider>> lazyConfigProviders = new ArrayList<>();

    public AbstractLocalClusterSpecBuilder() {
        super(null);
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> name(String name) {
        this.name = name;
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> apply(LocalClusterConfigProvider configProvider) {
        configProvider.apply(this);
        return this;
    }

    @Override
    public LocalClusterSpecBuilder<T> apply(Supplier<LocalClusterConfigProvider> configProvider) {
        lazyConfigProviders.add(configProvider);
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> nodes(int nodes) {
        if (nodes < nodeBuilders.size()) {
            throw new IllegalArgumentException(
                "Cannot shrink cluster to " + nodes + ". " + nodeBuilders.size() + " nodes already configured"
            );
        }

        int newNodes = nodes - nodeBuilders.size();
        for (int i = 0; i < newNodes; i++) {
            nodeBuilders.add(new DefaultLocalNodeSpecBuilder(this));
        }

        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> withNode(Consumer<? super LocalNodeSpecBuilder> config) {
        DefaultLocalNodeSpecBuilder builder = new DefaultLocalNodeSpecBuilder(this);
        config.accept(builder);
        nodeBuilders.add(builder);
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> node(int index, Consumer<? super LocalNodeSpecBuilder> config) {
        try {
            DefaultLocalNodeSpecBuilder builder = nodeBuilders.get(index);
            config.accept(builder);
        } catch (IndexOutOfBoundsException e) {
            throw new IllegalArgumentException(
                "No node at index + " + index + " exists. Only " + nodeBuilders.size() + " nodes have been configured"
            );
        }
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> user(String username, String password) {
        this.users.add(new User(username, password));
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> user(String username, String password, String role, boolean operator) {
        this.users.add(new User(username, password, role, operator));
        return this;
    }

    @Override
    public AbstractLocalClusterSpecBuilder<T> rolesFile(Resource rolesFile) {
        this.roleFiles.add(rolesFile);
        return this;
    }

    @Override
    public LocalClusterSpecBuilder<T> shared(Boolean isShared) {
        if (Integer.parseInt(System.getProperty(TESTS_MAX_PARALLEL_FORKS_SYSPROP)) > 1) {
            String taskPath = System.getProperty("tests.task");
            String project = taskPath.substring(0, taskPath.lastIndexOf(':'));
            String taskName = taskPath.substring(taskPath.lastIndexOf(':') + 1);

            throw new IllegalStateException(
                "Parallel test execution is not supported for shared clusters. Configure the build script for project '"
                    + project
                    + "':\n\n"
                    + "tasks.named('"
                    + taskName
                    + "') {\n"
                    + "  maxParallelForks = 1\n"
                    + "}\n\n"
                    + "or, to start one shared cluster in each test JVM fork, use sharedPerFork() instead of shared(true)."
            );
        }
        this.shared = isShared;
        this.perFork = false;
        return this;
    }

    @Override
    public LocalClusterSpecBuilder<T> sharedPerFork() {
        this.shared = true;
        this.perFork = true;
        return this;
    }

    protected LocalClusterSpec buildClusterSpec() {
        // Apply lazily provided configuration
        lazyConfigProviders.forEach(s -> s.get().apply(this));

        String clusterName = this.name == null ? defaultClusterName() : this.name;
        List<User> clusterUsers = users.isEmpty() ? List.of(User.DEFAULT_USER) : users;
        LocalClusterSpec clusterSpec = new LocalClusterSpec(clusterName, clusterUsers, roleFiles, shared);
        List<LocalNodeSpec> nodeSpecs;

        if (nodeBuilders.isEmpty()) {
            // No node-specific configuration so assume a single-node cluster
            nodeSpecs = List.of(new DefaultLocalNodeSpecBuilder(this).build(clusterSpec, 0));
        } else {
            AtomicInteger nodeIndex = new AtomicInteger(0);
            nodeSpecs = nodeBuilders.stream().map(node -> node.build(clusterSpec, nodeIndex.getAndIncrement())).toList();
        }

        clusterSpec.setNodes(nodeSpecs);
        // Decided once for the whole cluster so that all nodes agree. Nodes before 9.4.0 reject the setting, and upgrading only some
        // nodes would leave the cluster with mixed values, so clusters with any such node keep the default. Shared clusters keep the
        // default too, because the suite that happens to start them would decide the value, which a single suite can't reproduce.
        boolean disableBatchIndexing = randomBoolean();
        clusterSpec.setBatchIndexingDisabled(
            disableBatchIndexing
                && shared == false
                && nodeSpecs.stream().allMatch(n -> n.getVersion().onOrAfter(BATCH_INDEXING_SETTING_VERSION))
        );
        clusterSpec.validate();

        return clusterSpec;
    }

    /**
     * A random name, which for a per-fork cluster also names the Gradle worker that owns it, so that the logs and working
     * directories of the clusters of different forks can be told apart.
     */
    private String defaultClusterName() {
        String worker = perFork ? System.getProperty(GRADLE_TEST_WORKER_SYSPROP) : null;
        String prefix = worker == null ? "test-cluster-" : "test-cluster-w" + worker + "-";
        return prefix + randomAsciiAlphanumOfLength(8);
    }

    public static class DefaultLocalNodeSpecBuilder extends AbstractLocalSpecBuilder<LocalNodeSpecBuilder> implements LocalNodeSpecBuilder {
        private String name;
        private boolean unsetName = false;

        protected DefaultLocalNodeSpecBuilder(AbstractLocalSpecBuilder<?> parent) {
            super(parent);
        }

        @Override
        public DefaultLocalNodeSpecBuilder name(String name) {
            if (unsetName) {
                throw new IllegalStateException("Cannot set name when 'withoutName()` has been used");
            }
            this.name = Objects.requireNonNull(
                name,
                "Name cannot be set to null. Consider using '.withoutName()' method if you need node without explicitly set name"
            );
            return this;
        }

        @Override
        public DefaultLocalNodeSpecBuilder withoutName() {
            if (name != null) {
                throw new IllegalStateException("Cannot use 'withoutName()', because name has been set for the node");
            }
            this.unsetName = true;
            return this;
        }

        private String resolveName(LocalClusterSpec cluster, int nodeIndex) {
            if (unsetName) {
                return null;
            }
            return name == null ? cluster.getName() + "-" + nodeIndex : name;
        }

        private LocalNodeSpec build(LocalClusterSpec cluster, int nodeIndex) {

            return new LocalNodeSpec(
                cluster,
                resolveName(cluster, nodeIndex),
                Optional.ofNullable(getVersion()).orElse(Version.CURRENT),
                getSettingsProviders(),
                getSettings(),
                getEnvironmentProviders(),
                getEnvironment(),
                getModules(),
                getPlugins(),
                Optional.ofNullable(getDistributionType()).orElse(DistributionType.INTEG_TEST),
                getFeatures(),
                getKeystoreProviders(),
                getKeystoreSettings(),
                getKeystoreFiles(),
                getKeystorePassword(),
                getExtraConfigFiles(),
                getSystemPropertyProviders(),
                getSystemProperties(),
                getJvmArgs(),
                Optional.ofNullable(getConfigDirSupplier()).map(Supplier::get).orElse(null)
            );
        }
    }
}
