/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.settings.get;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsFilter;
import org.elasticsearch.common.settings.SettingsModule;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.CapturingTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.junit.After;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static java.util.Collections.emptyList;
import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;

public class GetSettingsActionTests extends ESTestCase {

    private TransportService transportService;
    private ClusterService clusterService;
    private ThreadPool threadPool;
    private SettingsFilter settingsFilter;
    private final String indexName = "test_index";

    private IndexMetadata metadata = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 1)).build();
    private TestTransportGetSettingsAction getSettingsAction;

    class TestTransportGetSettingsAction extends TransportGetSettingsAction {
        TestTransportGetSettingsAction() {
            super(
                GetSettingsActionTests.this.transportService,
                GetSettingsActionTests.this.clusterService,
                GetSettingsActionTests.this.threadPool,
                settingsFilter,
                ActionFilters.EMPTY,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                new Resolver(),
                IndexScopedSettings.DEFAULT_SCOPED_SETTINGS
            );
        }

        @Override
        protected void localClusterStateOperation(
            Task task,
            GetSettingsRequest request,
            ProjectState state,
            ActionListener<GetSettingsResponse> listener
        ) {
            ProjectState stateWithIndex = state.updatedState(project -> project.put(metadata, false)).projectState(state.projectId());
            super.localClusterStateOperation(task, request, stateWithIndex, listener);
        }
    }

    private static Settings statelessSettings(boolean combineUpdates) {
        return Settings.builder()
            .put(IndexSettings.COMBINE_DYNAMIC_MAPPING_UPDATES_BY_DEFAULT_SETTING_NAME, combineUpdates)
            .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true)
            .build();
    }

    private void initServices(Settings nodeSettings) throws Exception {
        settingsFilter = new SettingsModule(Settings.EMPTY, emptyList(), emptyList()).getSettingsFilter();
        threadPool = new TestThreadPool("GetSettingsActionTests");
        clusterService = createClusterService(threadPool, nodeSettings);
        CapturingTransport capturingTransport = new CapturingTransport();
        transportService = capturingTransport.createTransportService(
            clusterService.getSettings(),
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> clusterService.localNode(),
            null,
            Collections.emptySet()
        );
        transportService.start();
        transportService.acceptIncomingRequests();
        getSettingsAction = new GetSettingsActionTests.TestTransportGetSettingsAction();
    }

    @After
    public void closeServices() throws Exception {
        ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
        threadPool = null;
        clusterService.close();
    }

    public void testIncludeDefaults() throws Exception {
        initServices(Settings.EMPTY);
        GetSettingsRequest noDefaultsRequest = new GetSettingsRequest(TEST_REQUEST_TIMEOUT).indices(indexName);
        ActionTestUtils.execute(
            getSettingsAction,
            null,
            noDefaultsRequest,
            ActionTestUtils.assertNoFailureListener(
                noDefaultsResponse -> assertNull(
                    "index.refresh_interval should be null as it was never set",
                    noDefaultsResponse.getSetting(indexName, "index.refresh_interval")
                )
            )
        );

        GetSettingsRequest defaultsRequest = new GetSettingsRequest(TEST_REQUEST_TIMEOUT).indices(indexName).includeDefaults(true);

        ActionTestUtils.execute(
            getSettingsAction,
            null,
            defaultsRequest,
            ActionTestUtils.assertNoFailureListener(
                defaultsResponse -> assertNotNull(
                    "index.refresh_interval should be set as we are including defaults",
                    defaultsResponse.getSetting(indexName, "index.refresh_interval")
                )
            )
        );

    }

    private GetSettingsResponse getWithDefaults(String... names) {
        GetSettingsRequest request = new GetSettingsRequest(TEST_REQUEST_TIMEOUT).indices(indexName).includeDefaults(true).names(names);
        var future = new PlainActionFuture<GetSettingsResponse>();
        ActionTestUtils.execute(getSettingsAction, null, request, future);
        return safeGet(future);
    }

    /** The defaults should match the node's indexing behavior without exposing its internal settings. */
    public void testIncludeNodeDerivedDefaults() throws Exception {
        initServices(statelessSettings(true));
        String key = MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey();
        assertTrue(new IndexSettings(metadata, clusterService.getSettings()).isCombineDynamicMappingUpdates());
        GetSettingsResponse response = getWithDefaults();
        assertEquals("true", response.getIndexToDefaultSettings().get(indexName).get(key));
        assertNull(response.getIndexToSettings().get(indexName).get(key));
        assertNull(response.getSetting(indexName, IndexSettings.COMBINE_DYNAMIC_MAPPING_UPDATES_BY_DEFAULT_SETTING_NAME));
        assertNull(response.getSetting(indexName, DiscoveryNode.STATELESS_ENABLED_SETTING_NAME));
    }

    /** Stateless nodes can disable combining independently of the sequence number default. */
    public void testStatelessWithCombiningDisabled() throws Exception {
        initServices(statelessSettings(false));
        String key = MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey();
        assertFalse(new IndexSettings(metadata, clusterService.getSettings()).isCombineDynamicMappingUpdates());
        assertEquals("false", getWithDefaults(key).getIndexToDefaultSettings().get(indexName).get(key));
    }

    /** An explicit false overrides the enabled node default and belongs only in the explicit settings. */
    public void testExplicitFalseOverridesNodeDefault() throws Exception {
        initServices(statelessSettings(true));
        String key = MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey();
        metadata = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 1).put(key, false)).build();
        assertFalse(new IndexSettings(metadata, clusterService.getSettings()).isCombineDynamicMappingUpdates());
        GetSettingsResponse response = getWithDefaults(key);
        assertEquals("false", response.getIndexToSettings().get(indexName).get(key));
        assertNull(response.getIndexToDefaultSettings().get(indexName).get(key));
    }

    /** The same backported creation version has different columnar defaults on stateful and stateless nodes. */
    public void testStatelessSequenceNumberDefaultWithFiltering() throws Exception {
        initServices(statelessSettings(false));
        Settings.Builder settings = indexSettings(IndexVersions.UPGRADE_TO_LUCENE_10_5_1, 1, 1).put(
            IndexSettings.MODE.getKey(),
            IndexMode.COLUMNAR.getName()
        );
        metadata = IndexMetadata.builder(indexName).settings(settings).build();
        assertTrue(IndexSettings.sequenceNumbersDisabled(metadata.getSettings(), Settings.EMPTY));
        assertFalse(IndexSettings.sequenceNumbersDisabled(metadata.getSettings(), clusterService.getSettings()));
        String key = IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey();
        GetSettingsResponse response = getWithDefaults(key);
        assertEquals("false", response.getIndexToDefaultSettings().get(indexName).get(key));
        assertEquals(1, response.getIndexToDefaultSettings().get(indexName).size());
        assertTrue(response.getIndexToSettings().get(indexName).isEmpty());
    }

    public void testIncludeDefaultsWithFiltering() throws Exception {
        initServices(Settings.EMPTY);
        GetSettingsRequest defaultsRequest = new GetSettingsRequest(TEST_REQUEST_TIMEOUT).indices(indexName)
            .includeDefaults(true)
            .names("index.refresh_interval");
        ActionTestUtils.execute(getSettingsAction, null, defaultsRequest, ActionTestUtils.assertNoFailureListener(defaultsResponse -> {
            assertNotNull(
                "index.refresh_interval should be set as we are including defaults",
                defaultsResponse.getSetting(indexName, "index.refresh_interval")
            );
            assertNull(
                "index.number_of_shards should be null as this query is filtered",
                defaultsResponse.getSetting(indexName, "index.number_of_shards")
            );
            assertNull(
                "index.warmer.enabled should be null as this query is filtered",
                defaultsResponse.getSetting(indexName, "index.warmer.enabled")
            );
        }));
    }

    static class Resolver extends IndexNameExpressionResolver {
        Resolver() {
            super(new ThreadContext(Settings.EMPTY), EmptySystemIndices.INSTANCE, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        }

        @Override
        public String[] concreteIndexNames(ProjectMetadata project, IndicesRequest request) {
            return request.indices();
        }

        @Override
        public Index[] concreteIndices(ProjectMetadata project, IndicesRequest request) {
            Index[] out = new Index[request.indices().length];
            for (int x = 0; x < out.length; x++) {
                out[x] = new Index(request.indices()[x], "_na_");
            }
            return out;
        }
    }
}
