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
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlock;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.block.ClusterBlocks;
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
import org.elasticsearch.transport.TransportService;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.elasticsearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.Matchers.containsString;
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

    private record Merged(
        List<ResolveIndexAction.ResolvedIndex> indices,
        List<ResolveIndexAction.ResolvedAlias> aliases,
        List<ResolveIndexAction.ResolvedDataStream> dataStreams
    ) {}

    private Merged merge(ResolveIndexAction.Response remote, Set<String> clustersWithoutModeFilter, boolean includeHidden)
        throws Exception {
        var merged = new Merged(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        threadPool.executor(ThreadPool.Names.SEARCH_COORDINATION).execute(() -> {
            try {
                ResolveIndexAction.TransportAction.mergeResults(
                    Map.of("remote", remote),
                    merged.indices(),
                    merged.aliases(),
                    merged.dataStreams(),
                    EnumSet.of(IndexMode.TIME_SERIES),
                    clustersWithoutModeFilter,
                    includeHidden
                );
                done.onResponse(null);
            } catch (Exception e) {
                done.onFailure(e);
            }
        });
        done.get(10, TimeUnit.SECONDS);
        return merged;
    }

    private static ResolveIndexAction.ResolvedIndex hiddenBackingIndex(String name, String dataStream, IndexMode mode) {
        return new ResolveIndexAction.ResolvedIndex(name, new String[0], new String[] { "hidden", "open" }, dataStream, mode);
    }

    public void testRemoteDataStreamKeptWhenRemoteFiltered() throws Exception {
        // a remote that filters by mode returns the data stream without its hidden backing indices
        var dataStream = new ResolveIndexAction.ResolvedDataStream("metrics-1", new String[] { ".ds-metrics-1-000001" }, "@timestamp");
        var merged = merge(new ResolveIndexAction.Response(List.of(), List.of(), List.of(dataStream)), Set.of(), false);
        assertEquals(1, merged.dataStreams().size());
        assertEquals("remote:metrics-1", merged.dataStreams().get(0).getName());
    }

    public void testLegacyRemoteHiddenBackingIndicesDropped() throws Exception {
        var backingIndex = hiddenBackingIndex(".ds-metrics-1-000001", "metrics-1", IndexMode.TIME_SERIES);
        var dataStream = new ResolveIndexAction.ResolvedDataStream("metrics-1", new String[] { backingIndex.getName() }, "@timestamp");
        var response = new ResolveIndexAction.Response(List.of(backingIndex), List.of(), List.of(dataStream));
        var merged = merge(response, Set.of("remote"), false);
        assertEquals(1, merged.dataStreams().size());
        assertEquals("remote:metrics-1", merged.dataStreams().get(0).getName());
        assertEquals(0, merged.indices().size());
    }

    public void testLegacyRemoteHiddenBackingIndicesKeptWhenRequested() throws Exception {
        var backingIndex = hiddenBackingIndex(".ds-metrics-1-000001", "metrics-1", IndexMode.TIME_SERIES);
        var dataStream = new ResolveIndexAction.ResolvedDataStream("metrics-1", new String[] { backingIndex.getName() }, "@timestamp");
        var response = new ResolveIndexAction.Response(List.of(backingIndex), List.of(), List.of(dataStream));
        var merged = merge(response, Set.of("remote"), true);
        assertEquals(1, merged.dataStreams().size());
        assertEquals(1, merged.indices().size());
    }

    public void testLegacyRemoteDataStreamWithOtherModeDropped() throws Exception {
        var backingIndex = hiddenBackingIndex(".ds-logs-1-000001", "logs-1", IndexMode.STANDARD);
        var dataStream = new ResolveIndexAction.ResolvedDataStream("logs-1", new String[] { backingIndex.getName() }, "@timestamp");
        var response = new ResolveIndexAction.Response(List.of(backingIndex), List.of(), List.of(dataStream));
        var merged = merge(response, Set.of("remote"), false);
        assertEquals(0, merged.dataStreams().size());
    }
}
