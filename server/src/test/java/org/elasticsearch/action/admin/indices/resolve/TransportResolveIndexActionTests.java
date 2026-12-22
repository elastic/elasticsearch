/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.resolve;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlock;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterConnectionTests;
import org.elasticsearch.transport.TransportService;
import org.junit.After;

import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.elasticsearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportResolveIndexActionTests extends ESTestCase {

    private final ThreadPool threadPool = new TestThreadPool(getClass().getName());

    @After
    public void closeThreadPool() throws Exception {
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    public void testMetadataReadBlock() throws Exception {
        ClusterService clusterService = createClusterService(threadPool);
        try {
            ClusterBlock block = new ClusterBlock(
                randomInt(),
                "test metadata read block",
                false,
                true,
                false,
                RestStatus.FORBIDDEN,
                EnumSet.of(ClusterBlockLevel.METADATA_READ)
            );
            setState(
                clusterService,
                ClusterState.builder(clusterService.state()).blocks(ClusterBlocks.builder().addGlobalBlock(block)).build()
            );
            ActionFilters actionFilters = mock(ActionFilters.class);
            when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            );
            ResolveIndexAction.TransportAction action = new ResolveIndexAction.TransportAction(
                transportService,
                clusterService,
                actionFilters,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                null,
                CrossProjectModeDecider.NOOP
            );
            PlainActionFuture<ResolveIndexAction.Response> listener = new PlainActionFuture<>();
            ActionTestUtils.execute(action, null, new ResolveIndexAction.Request(new String[] { "test" }), listener);
            var exception = expectThrows(ExecutionException.class, listener::get);
            assertThat(exception.getCause(), org.hamcrest.Matchers.instanceOf(ClusterBlockException.class));
        } finally {
            clusterService.close();
        }
    }

    public void testCCSCompatibilityCheck() throws Exception {
        Settings settings = Settings.builder()
            .put("node.name", TransportResolveIndexActionTests.class.getSimpleName())
            .put(SearchService.CCS_VERSION_CHECK_SETTING.getKey(), "true")
            .build();
        ActionFilters actionFilters = mock(ActionFilters.class);
        when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
        TransportVersion transportVersion = TransportVersionUtils.getNextVersion(TransportVersion.minimumCCSVersion(), true);
        try {
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                transportVersion,
                threadPool
            );

            ResolveIndexAction.Request request = new ResolveIndexAction.Request(new String[] { "test" }) {
                @Override
                public void writeTo(StreamOutput out) throws IOException {
                    super.writeTo(out);
                    if (out.getTransportVersion().supports(transportVersion) == false) {
                        throw new IllegalArgumentException("This request isn't serializable before transport version " + transportVersion);
                    }
                }
            };

            ClusterService clusterService = new ClusterService(
                settings,
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                threadPool,
                null
            );
            ResolveIndexAction.TransportAction action = new ResolveIndexAction.TransportAction(
                transportService,
                clusterService,
                actionFilters,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                null,
                CrossProjectModeDecider.NOOP
            );

            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> action.doExecute(null, request, ActionListener.noop())
            );

            assertThat(ex.getMessage(), containsString("not compatible with version"));
            assertThat(ex.getMessage(), containsString("and the 'search.check_ccs_compatibility' setting is enabled."));
            assertEquals("This request isn't serializable before transport version " + transportVersion, ex.getCause().getMessage());
        } finally {
            assertTrue(ESTestCase.terminate(threadPool));
        }
    }

    public void testModeFilterSkipsRemoteWithoutModeFilterSupport() throws Exception {
        TransportVersion modeFilterVersion = TransportVersion.fromName("resolve_index_mode_filter");
        TransportVersion oldRemoteVersion = TransportVersion.minimumCompatible();
        assumeFalse("every compatible version supports the mode filter", oldRemoteVersion.supports(modeFilterVersion));
        List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
        ClusterService clusterService = createClusterService(threadPool);
        try (
            MockTransportService remote = RemoteClusterConnectionTests.startTransport(
                "old_remote_node",
                knownNodes,
                VersionInformation.CURRENT,
                oldRemoteVersion,
                threadPool
            )
        ) {
            knownNodes.add(remote.getLocalNode());
            Settings settings = Settings.builder()
                .put("cluster.remote.old_remote.seeds", remote.getLocalNode().getAddress().toString())
                .build();
            try (
                MockTransportService local = MockTransportService.createNewService(
                    settings,
                    VersionInformation.CURRENT,
                    TransportVersion.current(),
                    threadPool,
                    null
                )
            ) {
                local.start();
                local.acceptIncomingRequests();
                ActionFilters actionFilters = mock(ActionFilters.class);
                when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
                ResolveIndexAction.TransportAction action = new ResolveIndexAction.TransportAction(
                    local,
                    clusterService,
                    actionFilters,
                    TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                    null,
                    CrossProjectModeDecider.NOOP
                );
                var request = new ResolveIndexAction.Request(
                    new String[] { "old_remote:metrics-*" },
                    IndicesOptions.lenientExpandOpen(),
                    EnumSet.of(IndexMode.TIME_SERIES)
                );
                PlainActionFuture<ResolveIndexAction.Response> future = new PlainActionFuture<>();
                ActionTestUtils.execute(action, null, request, future);
                var response = future.get(10, TimeUnit.SECONDS);
                assertEquals(List.of("old_remote"), response.getSkippedClusters());
                assertThat(response.getDataStreams(), empty());
                assertThat(response.getIndices(), empty());
            }
        } finally {
            clusterService.close();
        }
    }
}
