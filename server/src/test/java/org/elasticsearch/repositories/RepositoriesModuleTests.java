/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.env.Environment;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.plugins.RepositoryPlugin;
import org.elasticsearch.plugins.internal.ShardGenerationSizeListener;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RepositoriesModuleTests extends ESTestCase {

    private Environment environment;
    private NamedXContentRegistry contentRegistry;
    private ThreadPool threadPool;
    private List<RepositoryPlugin> repoPlugins = new ArrayList<>();
    private RepositoryPlugin plugin1;
    private RepositoryPlugin plugin2;
    private Repository.Factory factory;
    private TransportService transportService;
    private ClusterService clusterService;
    private RecoverySettings recoverySettings;
    private NodeClient nodeClient;

    @Before
    public void initMocks() throws Exception {
        environment = mock(Environment.class);
        contentRegistry = mock(NamedXContentRegistry.class);
        threadPool = mock(ThreadPool.class);
        transportService = mock(TransportService.class);
        when(transportService.getThreadPool()).thenReturn(threadPool);
        clusterService = mock(ClusterService.class);
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        recoverySettings = mock(RecoverySettings.class);
        plugin1 = mock(RepositoryPlugin.class);
        plugin2 = mock(RepositoryPlugin.class);
        factory = mock(Repository.Factory.class);
        repoPlugins.add(plugin1);
        repoPlugins.add(plugin2);
        when(environment.settings()).thenReturn(Settings.EMPTY);
        nodeClient = mock(NodeClient.class);
    }

    public void testCanRegisterTwoRepositoriesWithDifferentTypes() {
        when(
            plugin1.getRepositories(
                eq(environment),
                eq(contentRegistry),
                eq(clusterService),
                eq(MockBigArrays.NON_RECYCLING_INSTANCE),
                eq(recoverySettings),
                any(RepositoriesMetrics.class),
                any(SnapshotMetrics.class)
            )
        ).thenReturn(Collections.singletonMap("type1", factory));
        when(
            plugin2.getRepositories(
                eq(environment),
                eq(contentRegistry),
                eq(clusterService),
                eq(MockBigArrays.NON_RECYCLING_INSTANCE),
                eq(recoverySettings),
                any(RepositoriesMetrics.class),
                any(SnapshotMetrics.class)
            )
        ).thenReturn(Collections.singletonMap("type2", factory));

        // Would throw
        new RepositoriesModule(
            environment,
            repoPlugins,
            nodeClient,
            threadPool,
            clusterService,
            MockBigArrays.NON_RECYCLING_INSTANCE,
            contentRegistry,
            recoverySettings,
            TelemetryProvider.NOOP,
            ShardGenerationSizeListener.NOOP,
            new FeatureService(List.of())
        );
    }

    public void testCannotRegisterTwoRepositoriesWithSameTypes() {
        when(
            plugin1.getRepositories(
                eq(environment),
                eq(contentRegistry),
                eq(clusterService),
                eq(MockBigArrays.NON_RECYCLING_INSTANCE),
                eq(recoverySettings),
                any(RepositoriesMetrics.class),
                any(SnapshotMetrics.class)
            )
        ).thenReturn(Collections.singletonMap("type1", factory));
        when(
            plugin2.getRepositories(
                eq(environment),
                eq(contentRegistry),
                eq(clusterService),
                eq(MockBigArrays.NON_RECYCLING_INSTANCE),
                eq(recoverySettings),
                any(RepositoriesMetrics.class),
                any(SnapshotMetrics.class)
            )
        ).thenReturn(Collections.singletonMap("type1", factory));

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new RepositoriesModule(
                environment,
                repoPlugins,
                nodeClient,
                threadPool,
                clusterService,
                MockBigArrays.NON_RECYCLING_INSTANCE,
                contentRegistry,
                recoverySettings,
                TelemetryProvider.NOOP,
                ShardGenerationSizeListener.NOOP,
                new FeatureService(List.of())
            )
        );

        assertEquals("Repository type [type1] is already registered", ex.getMessage());
    }

    public void testCannotRegisterTwoInternalRepositoriesWithSameTypes() {
        when(plugin1.getInternalRepositories(environment, contentRegistry, clusterService, recoverySettings)).thenReturn(
            Collections.singletonMap("type1", factory)
        );
        when(plugin2.getInternalRepositories(environment, contentRegistry, clusterService, recoverySettings)).thenReturn(
            Collections.singletonMap("type1", factory)
        );

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new RepositoriesModule(
                environment,
                repoPlugins,
                nodeClient,
                threadPool,
                clusterService,
                MockBigArrays.NON_RECYCLING_INSTANCE,
                contentRegistry,
                recoverySettings,
                TelemetryProvider.NOOP,
                ShardGenerationSizeListener.NOOP,
                new FeatureService(List.of())
            )
        );

        assertEquals("Internal repository type [type1] is already registered", ex.getMessage());
    }

    public void testCannotRegisterNormalAndInternalRepositoriesWithSameTypes() {
        when(
            plugin1.getRepositories(
                eq(environment),
                eq(contentRegistry),
                eq(clusterService),
                eq(MockBigArrays.NON_RECYCLING_INSTANCE),
                eq(recoverySettings),
                any(RepositoriesMetrics.class),
                any(SnapshotMetrics.class)
            )
        ).thenReturn(Collections.singletonMap("type1", factory));
        when(plugin2.getInternalRepositories(environment, contentRegistry, clusterService, recoverySettings)).thenReturn(
            Collections.singletonMap("type1", factory)
        );

        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new RepositoriesModule(
                environment,
                repoPlugins,
                nodeClient,
                threadPool,
                clusterService,
                MockBigArrays.NON_RECYCLING_INSTANCE,
                contentRegistry,
                recoverySettings,
                TelemetryProvider.NOOP,
                ShardGenerationSizeListener.NOOP,
                new FeatureService(List.of())
            )
        );

        assertEquals("Internal repository type [type1] is already registered as a non-internal repository", ex.getMessage());
    }
}
