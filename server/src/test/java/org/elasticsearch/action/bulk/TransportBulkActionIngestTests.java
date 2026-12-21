/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.AutoCreateIndex;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStoreSettings;
import org.elasticsearch.cluster.metadata.DataStreamLifecycleSettings;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.dlm.TimeSeriesEligibleWriteWindowLocator;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.ingest.IngestMemoryAccountant;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.MockitoAnnotations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class TransportBulkActionIngestTests extends ESTestCase {

    /**
     * Index for which mock settings contain a default pipeline.
     */
    private static final String WITH_DEFAULT_PIPELINE = "index_with_default_pipeline";
    private static final String WITH_DEFAULT_PIPELINE_ALIAS = "alias_for_index_with_default_pipeline";
    private static final String WITH_FAILURE_STORE_ENABLED = "data-stream-failure-store-enabled";

    private static final Settings SETTINGS = Settings.builder().put(AutoCreateIndex.AUTO_CREATE_INDEX_SETTING.getKey(), true).build();

    private static final Thread DUMMY_WRITE_THREAD = new Thread(ThreadPool.Names.WRITE);
    private FeatureService mockFeatureService;

    private static final ExecutorService writeCoordinationExecutor = new NamedDirectExecutorService("write_coordination");
    private static final ExecutorService systemWriteCoordinationExecutor = new NamedDirectExecutorService("system_write_coordination");

    private final ProjectId projectId = randomProjectIdOrDefault();

    /** Services needed by bulk action */
    TransportService transportService;
    ClusterService clusterService;
    IngestService ingestService;
    ThreadPool threadPool;

    /** Arguments to callbacks we want to capture, but which require generics, so we must use @Captor */
    @Captor
    ArgumentCaptor<Function<String, Boolean>> redirectPredicate;
    @Captor
    ArgumentCaptor<TriConsumer<Integer, String, Exception>> redirectHandler;
    @Captor
    ArgumentCaptor<TriConsumer<Integer, Exception, IndexDocFailureStoreStatus>> failureHandler;
    @Captor
    ArgumentCaptor<IngestMemoryAccountant> memoryAccountant;
    @Captor
    ArgumentCaptor<ActionListener<Void>> listener;
    @Captor
    ArgumentCaptor<TransportResponseHandler<BulkResponse>> remoteResponseHandler;
    @Captor
    ArgumentCaptor<Iterable<DocWriteRequest<?>>> bulkDocsItr;

    /** The indexing pressure that the action accounts to */
    IndexingPressure indexingPressure;

    /** The actual action we want to test, with real indexing mocked */
    TestTransportBulkAction action;

    /** Single item bulk write action that wraps index requests */
    TestSingleItemBulkWriteAction singleItemBulkWriteAction;

    /** True if the next call to the index action should act as an ingest node */
    boolean localIngest;

    /** The nodes that forwarded index requests should be cycled through. */
    DiscoveryNodes nodes;
    DiscoveryNode remoteNode1;
    DiscoveryNode remoteNode2;

    /** A subclass of the real bulk action to allow skipping real bulk indexing, and marking when it would have happened. */
    class TestTransportBulkAction extends TransportBulkAction {
        boolean isExecuted = false; // set when the "real" bulk execution happens

        ActionListener<BulkResponse> executedListener; // the listener that the "real" bulk execution would complete

        boolean needToCheck; // pluggable return value for `needToCheck`

        boolean indexCreated = true; // If set to false, will be set to true by call to createIndex

        TestTransportBulkAction() {
            super(
                TransportBulkActionIngestTests.this.threadPool,
                transportService,
                TransportBulkActionIngestTests.this.clusterService,
                ingestService,
                new NodeClient(Settings.EMPTY, TransportBulkActionIngestTests.this.threadPool, TestProjectResolvers.alwaysThrow()),
                ActionFilters.EMPTY,
                TestIndexNameExpressionResolver.newInstance(),
                TransportBulkActionIngestTests.this.indexingPressure,
                EmptySystemIndices.INSTANCE,
                TestProjectResolvers.singleProject(projectId),
                FailureStoreMetrics.NOOP,
                TimeSeriesRoutingMetrics.NOOP,
                DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                new FeatureService(List.of()) {
                    @Override
                    public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                        return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                    }
                },
                new TimeSeriesEligibleWriteWindowLocator(),
                DataStreamLifecycleSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                BigArrays.NON_RECYCLING_INSTANCE
            );
        }

        @Override
        void executeBulk(
            Task task,
            BulkRequest bulkRequest,
            long startTimeNanos,
            ActionListener<BulkResponse> listener,
            Executor executor,
            AtomicArray<BulkItemResponse> responses
        ) {
            assertTrue(indexCreated);
            isExecuted = true;
            executedListener = listener;
        }

        @Override
        void createIndex(CreateIndexRequest createIndexRequest, ActionListener<CreateIndexResponse> listener) {
            indexCreated = true;
            listener.onResponse(null);
        }
    }

    class TestSingleItemBulkWriteAction extends TransportSingleItemBulkWriteAction<IndexRequest, IndexResponse> {

        TestSingleItemBulkWriteAction(TestTransportBulkAction bulkAction) {
            super(
                TransportIndexAction.NAME,
                TransportBulkActionIngestTests.this.transportService,
                ActionFilters.EMPTY,
                IndexRequest::new,
                bulkAction
            );
        }
    }

    private static final class NamedDirectExecutorService implements ExecutorService {

        private final String name;

        NamedDirectExecutorService(String name) {
            this.name = name;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }

        @Override
        public String toString() {
            return name;
        }

        @Override
        public void shutdown() {
            fail("shutdown not supported");
        }

        @Override
        public List<Runnable> shutdownNow() {
            return fail(null, "shutdown not supported");
        }

        @Override
        public boolean isShutdown() {
            return fail(null, "shutdown not supported");
        }

        @Override
        public boolean isTerminated() {
            return fail(null, "shutdown not supported");
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public Future<?> submit(Runnable task) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) {
            return null;
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks) {
            return fail(null, "shutdown not supported");
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            return fail(null, "shutdown not supported");
        }
    }

    @Before
    public void setupAction() {
        // initialize captors, which must be members to use @Capture because of generics
        threadPool = mock(ThreadPool.class);
        // the action sizes the request context for indexing pressure accounting, which needs a real thread context
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(threadPool.executor(eq(ThreadPool.Names.WRITE_COORDINATION))).thenReturn(writeCoordinationExecutor);
        when(threadPool.executor(eq(ThreadPool.Names.SYSTEM_WRITE_COORDINATION))).thenReturn(systemWriteCoordinationExecutor);
        MockitoAnnotations.openMocks(this);
        // setup services that will be called by action
        transportService = mock(TransportService.class);
        when(transportService.getThreadPool()).thenReturn(threadPool);
        clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(ClusterSettings.createBuiltInClusterSettings());
        localIngest = true;
        // setup nodes for local and remote
        DiscoveryNode localNode = mock(DiscoveryNode.class);
        when(localNode.isIngestNode()).thenAnswer(stub -> localIngest);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        remoteNode1 = mock(DiscoveryNode.class);
        remoteNode2 = mock(DiscoveryNode.class);
        nodes = mock(DiscoveryNodes.class);
        Map<String, DiscoveryNode> ingestNodes = Map.of("node1", remoteNode1, "node2", remoteNode2);
        when(nodes.getIngestNodes()).thenReturn(ingestNodes);
        ClusterState state = mock(ClusterState.class);
        when(state.getNodes()).thenReturn(nodes);
        when(state.projectState(any(ProjectId.class))).thenCallRealMethod();
        mockFeatureService = mock(FeatureService.class);
        when(mockFeatureService.clusterHasFeature(any(), any())).thenReturn(true);
        ProjectMetadata project = ProjectMetadata.builder(projectId)
            .indices(
                Map.of(
                    WITH_DEFAULT_PIPELINE,
                    IndexMetadata.builder(WITH_DEFAULT_PIPELINE)
                        .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default_pipeline").build())
                        .putAlias(AliasMetadata.builder(WITH_DEFAULT_PIPELINE_ALIAS).build())
                        .numberOfShards(1)
                        .numberOfReplicas(1)
                        .build(),
                    ".system",
                    IndexMetadata.builder(".system")
                        .settings(settings(IndexVersion.current()))
                        .system(true)
                        .numberOfShards(1)
                        .numberOfReplicas(0)
                        .build()
                )
            )
            .indexTemplates(
                Map.of(
                    WITH_FAILURE_STORE_ENABLED,
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(WITH_FAILURE_STORE_ENABLED + "*"))
                        .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(true)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
            .build();
        Metadata metadata = Metadata.builder().put(project).build();
        when(state.getMetadata()).thenReturn(metadata);
        when(state.metadata()).thenReturn(metadata);
        when(state.blocks()).thenReturn(mock(ClusterBlocks.class));
        when(state.custom(eq(ProjectStateRegistry.TYPE), any())).thenReturn(
            ProjectStateRegistry.builder().putProjectSettings(projectId, Settings.builder().build()).build()
        );
        when(clusterService.state()).thenReturn(state);
        doAnswer(invocation -> {
            ClusterChangedEvent event = mock(ClusterChangedEvent.class);
            when(event.state()).thenReturn(state);
            ((ClusterStateApplier) invocation.getArguments()[0]).applyClusterState(event);
            return null;
        }).when(clusterService).addStateApplier(any(ClusterStateApplier.class));
        // setup the mocked ingest service for capturing calls
        ingestService = mock(IngestService.class);
        indexingPressure = new IndexingPressure(SETTINGS);
        action = new TestTransportBulkAction();
        singleItemBulkWriteAction = new TestSingleItemBulkWriteAction(action);
        reset(transportService); // call on construction of action
    }

    public void testIngestSkipped() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest = new IndexRequest("index").id("id");
        indexRequest.source(Collections.emptyMap());
        bulkRequest.add(indexRequest);
        ActionTestUtils.execute(action, null, bulkRequest, ActionTestUtils.assertNoFailureListener(response -> {}));
        assertTrue(action.isExecuted);
        verifyNoMoreInteractions(ingestService);
    }

    public void testSingleItemBulkActionIngestSkipped() throws Exception {
        IndexRequest indexRequest = new IndexRequest("index").id("id");
        indexRequest.source(Collections.emptyMap());
        ActionTestUtils.execute(singleItemBulkWriteAction, null, indexRequest, ActionTestUtils.assertNoFailureListener(response -> {}));
        assertTrue(action.isExecuted);
        verifyNoMoreInteractions(ingestService);
    }

    public void testIngestLocal() throws Exception {
        Exception exception = new Exception("fake exception");
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest1 = new IndexRequest("index").id("id");
        indexRequest1.source(Collections.emptyMap());
        indexRequest1.setPipeline("testpipeline");
        IndexRequest indexRequest2 = new IndexRequest("index").id("id");
        indexRequest2.source(Collections.emptyMap());
        indexRequest2.setPipeline("testpipeline");
        IndexRequest indexRequest3 = new IndexRequest("index").id("id");
        indexRequest3.source(Collections.emptyMap());
        indexRequest3.setPipeline("testpipeline");
        bulkRequest.add(indexRequest1);
        bulkRequest.add(indexRequest2);
        bulkRequest.add(indexRequest3);

        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> {
            BulkItemResponse itemResponse = response.iterator().next();
            assertThat(itemResponse.getFailure().getMessage(), containsString("fake exception"));
            responseCalled.set(true);
        }, e -> {
            assertThat(e, sameInstance(exception));
            failureCalled.set(true);
        }));

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            bulkDocsItr.capture(),
            any(),
            redirectPredicate.capture(),
            redirectHandler.capture(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertTrue(failureCalled.get());
        }

        // now check success
        Iterator<DocWriteRequest<?>> req = bulkDocsItr.getValue().iterator();
        // have an exception for our one index request
        failureHandler.getValue().apply(0, exception, IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN);
        indexRequest2.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        // ensure redirects on failure store data stream
        assertTrue(redirectPredicate.getValue().apply(WITH_FAILURE_STORE_ENABLED + "-1"));
        assertNull(redirectPredicate.getValue().apply(WITH_DEFAULT_PIPELINE)); // no redirects for random existing indices
        assertNull(redirectPredicate.getValue().apply("index")); // no redirects for non-existent indices with no templates
        redirectHandler.getValue().apply(2, WITH_FAILURE_STORE_ENABLED + "-1", exception); // exception and redirect for request 3 (slot 2)
        listener.getValue().onResponse(null); // all ingestion completed
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }

    public void testSingleItemBulkActionIngestLocal() throws Exception {
        Exception exception = new Exception("fake exception");
        IndexRequest indexRequest = new IndexRequest("index").id("id");
        indexRequest.source(Collections.emptyMap());
        indexRequest.setPipeline("testpipeline");
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> { responseCalled.set(true); }, e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(1),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertTrue(failureCalled.get());
        }

        // now check success
        indexRequest.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        listener.getValue().onResponse(null);
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }

    public void testIngestSystemLocal() throws Exception {
        Exception exception = new Exception("fake exception");
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest1 = new IndexRequest(".system").id("id");
        indexRequest1.source(Collections.emptyMap());
        indexRequest1.setPipeline("testpipeline");
        IndexRequest indexRequest2 = new IndexRequest(".system").id("id");
        indexRequest2.source(Collections.emptyMap());
        indexRequest2.setPipeline("testpipeline");
        bulkRequest.add(indexRequest1);
        bulkRequest.add(indexRequest2);

        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> {
            BulkItemResponse itemResponse = response.iterator().next();
            assertThat(itemResponse.getFailure().getMessage(), containsString("fake exception"));
            responseCalled.set(true);
        }, e -> {
            assertThat(e, sameInstance(exception));
            failureCalled.set(true);
        }));

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertTrue(failureCalled.get());
        }

        // now check success
        Iterator<DocWriteRequest<?>> req = bulkDocsItr.getValue().iterator();
        // have an exception for our one index request
        failureHandler.getValue().apply(0, exception, IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN);
        indexRequest2.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        listener.getValue().onResponse(null);
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }

    private BulkRequest bulkWithPipelineFor(String index) {
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest = new IndexRequest(index).id("id");
        indexRequest.source(Collections.emptyMap());
        indexRequest.setPipeline("testpipeline");
        bulkRequest.add(indexRequest);
        return bulkRequest;
    }

    private IngestMemoryAccountant captureMemoryAccountant(BulkRequest bulkRequest) {
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            any(),
            any(),
            any(),
            any(),
            any(),
            memoryAccountant.capture(),
            listener.capture()
        );
        return memoryAccountant.getValue();
    }

    /** An amount that no node-level limit allows, whatever the heap of the test JVM */
    private static final long BEYOND_ANY_LIMIT = Long.MAX_VALUE / 4;

    public void testIngestExpansionIsRejectedForUserIndicesButForcedForSystemIndices() throws Exception {
        BulkRequest userBulk = bulkWithPipelineFor("index");
        ActionTestUtils.execute(action, null, userBulk, ActionTestUtils.assertNoFailureListener(response -> {}));
        IngestMemoryAccountant userAccountant = captureMemoryAccountant(userBulk);
        long before = indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes();
        expectThrows(EsRejectedExecutionException.class, () -> userAccountant.add(BEYOND_ANY_LIMIT));
        assertThat(indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes(), equalTo(before));
        assertThat(indexingPressure.stats().getIngestExpansionRejections(), equalTo(1L));

        reset(ingestService);
        BulkRequest systemBulk = bulkWithPipelineFor(".system");
        ActionTestUtils.execute(action, null, systemBulk, ActionTestUtils.assertNoFailureListener(response -> {}));
        IngestMemoryAccountant systemAccountant = captureMemoryAccountant(systemBulk);
        systemAccountant.add(BEYOND_ANY_LIMIT);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(BEYOND_ANY_LIMIT));
        assertThat(indexingPressure.stats().getIngestExpansionRejections(), equalTo(1L));
    }

    public void testIngestExpansionIsMixedBulkNotForced() throws Exception {
        BulkRequest bulkRequest = bulkWithPipelineFor(".system");
        IndexRequest userRequest = new IndexRequest("index").id("id");
        userRequest.source(Collections.emptyMap());
        userRequest.setPipeline("testpipeline");
        bulkRequest.add(userRequest);
        ActionTestUtils.execute(action, null, bulkRequest, ActionTestUtils.assertNoFailureListener(response -> {}));
        IngestMemoryAccountant accountant = captureMemoryAccountant(bulkRequest);
        expectThrows(EsRejectedExecutionException.class, () -> accountant.add(BEYOND_ANY_LIMIT));
    }

    public void testIngestExpansionIsTrackedWhenBulkIsAlreadyAccountedFor() throws Exception {
        // the incremental bulk handler owns the charge for the wire size and the action gets a no-op releasable for it
        BulkRequest bulkRequest = bulkWithPipelineFor("index");
        bulkRequest.incrementalState(new BulkRequest.IncrementalState(Map.of(), true));
        ActionTestUtils.execute(action, null, bulkRequest, ActionTestUtils.assertNoFailureListener(response -> {}));
        IngestMemoryAccountant accountant = captureMemoryAccountant(bulkRequest);
        assertThat(indexingPressure.stats().getCurrentCoordinatingBytes(), equalTo(0L));
        accountant.add(1024);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(1024L));
        expectThrows(EsRejectedExecutionException.class, () -> accountant.add(BEYOND_ANY_LIMIT));
    }

    public void testIngestExpansionIsHeldUntilBulkCompletes() throws Exception {
        BulkRequest bulkRequest = bulkWithPipelineFor("index");
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionTestUtils.assertNoFailureListener(response -> responseCalled.set(true)));
        IngestMemoryAccountant accountant = captureMemoryAccountant(bulkRequest);
        accountant.add(1024);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(1024L));

        // every document finished its pipeline and the shard phase starts, which is when the expanded sources are retained the longest
        bulkRequest.requests().forEach(r -> TransportBulkAction.getIndexWriteRequest(r).setPipeline(IngestService.NOOP_PIPELINE_NAME));
        listener.getValue().onResponse(null);
        assertTrue(action.isExecuted);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(1024L));

        action.executedListener.onResponse(new BulkResponse(new BulkItemResponse[0], 0));
        assertTrue(responseCalled.get());
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(0L));
        assertThat(indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes(), equalTo(0L));
    }

    public void testIngestExpansionIsHeldUntilIngestFinishesWhenBulkFailsEarly() throws Exception {
        BulkRequest bulkRequest = bulkWithPipelineFor("index");
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> fail("should have failed"), e -> {
            failureCalled.set(true);
        }));
        IngestMemoryAccountant accountant = captureMemoryAccountant(bulkRequest);
        accountant.add(1024);

        // the bulk fails while documents are still in their pipelines, they stay charged as they still hold their sources
        listener.getValue().onFailure(new Exception("fake exception"));
        assertTrue(failureCalled.get());
        assertThat(indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes(), equalTo(1024L));
        accountant.add(1024);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(2048L));

        // and are released once the ingest service reports that they all finished
        TransportBulkAction.getIndexWriteRequest(bulkRequest.requests().get(0)).setPipeline(IngestService.NOOP_PIPELINE_NAME);
        listener.getValue().onResponse(null);
        assertThat(indexingPressure.stats().getCurrentIngestExpansionBytes(), equalTo(0L));
        assertThat(indexingPressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes(), equalTo(0L));
    }

    /**
     * The ingest service may fail a bulk while documents are still in their pipelines, and it says that it is done once the
     * last of them is through. The bulk has failed by then, and whoever sent it has been told so and may send it again, so
     * it must not go on to be executed.
     */
    public void testBulkThatFailedInIngestIsNotExecutedOnceIngestIsDone() throws Exception {
        BulkRequest bulkRequest = bulkWithPipelineFor("index");
        List<Exception> failures = new ArrayList<>();
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> fail("the bulk failed"), failures::add));
        captureMemoryAccountant(bulkRequest);

        Exception exception = new Exception("fake exception");
        listener.getValue().onFailure(exception);
        assertEquals(List.of(exception), failures);

        // as the ingest service leaves the request of a document that is through its pipelines
        TransportBulkAction.getIndexWriteRequest(bulkRequest.requests().get(0)).setPipeline(IngestService.NOOP_PIPELINE_NAME);
        listener.getValue().onResponse(null);
        assertFalse("executed a bulk that had failed", action.isExecuted);
        assertEquals(List.of(exception), failures);
    }

    /**
     * The ingest service may also say that it is done before it fails the bulk, when what failed it came after the last
     * document was through its pipelines. The bulk is being executed by then and answers for itself, so it is not failed
     * as well.
     */
    public void testBulkThatIsExecutedIsNotFailedByIngestAfterwards() throws Exception {
        BulkRequest bulkRequest = bulkWithPipelineFor("index");
        List<Exception> failures = new ArrayList<>();
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> responseCalled.set(true), failures::add));
        captureMemoryAccountant(bulkRequest);

        // as the ingest service leaves the request of a document that is through its pipelines
        TransportBulkAction.getIndexWriteRequest(bulkRequest.requests().get(0)).setPipeline(IngestService.NOOP_PIPELINE_NAME);
        listener.getValue().onResponse(null);
        assertTrue(action.isExecuted);

        listener.getValue().onFailure(new Exception("fake exception"));
        assertEquals("failed a bulk that was being executed", List.of(), failures);

        action.executedListener.onResponse(new BulkResponse(new BulkItemResponse[0], 0));
        assertTrue(responseCalled.get());
        assertEquals(List.of(), failures);
    }

    public void testIngestForward() throws Exception {
        localIngest = false;
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest = new IndexRequest("index").id("id");
        indexRequest.source(Collections.emptyMap());
        indexRequest.setPipeline("testpipeline");
        bulkRequest.add(indexRequest);
        BulkResponse bulkResponse = mock(BulkResponse.class);
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        ActionListener<BulkResponse> listener = ActionTestUtils.assertNoFailureListener(response -> {
            responseCalled.set(true);
            assertSame(bulkResponse, response);
        });
        ActionTestUtils.execute(action, null, bulkRequest, listener);

        // should not have executed ingest locally
        verify(ingestService, never()).executeBulkRequest(eq(projectId), anyInt(), any(), any(), any(), any(), any(), any(), any());
        // but instead should have sent to a remote node with the transport service
        ArgumentCaptor<DiscoveryNode> node = ArgumentCaptor.forClass(DiscoveryNode.class);
        verify(transportService).sendRequest(node.capture(), eq(TransportBulkAction.NAME), any(), remoteResponseHandler.capture());
        boolean usedNode1 = node.getValue() == remoteNode1; // make sure we used one of the nodes
        if (usedNode1 == false) {
            assertSame(remoteNode2, node.getValue());
        }
        assertFalse(action.isExecuted); // no local index execution
        assertFalse(responseCalled.get()); // listener not called yet

        remoteResponseHandler.getValue().handleResponse(bulkResponse); // call the listener for the remote node
        assertTrue(responseCalled.get()); // now the listener we passed should have been delegated to by the remote listener
        assertFalse(action.isExecuted); // still no local index execution

        // now make sure ingest nodes are rotated through with a subsequent request
        reset(transportService);
        ActionTestUtils.execute(action, null, bulkRequest, listener);
        verify(transportService).sendRequest(node.capture(), eq(TransportBulkAction.NAME), any(), remoteResponseHandler.capture());
        if (usedNode1) {
            assertSame(remoteNode2, node.getValue());
        } else {
            assertSame(remoteNode1, node.getValue());
        }
    }

    public void testSingleItemBulkActionIngestForward() throws Exception {
        localIngest = false;
        IndexRequest indexRequest = new IndexRequest("index").id("id");
        indexRequest.source(Collections.emptyMap());
        indexRequest.setPipeline("testpipeline");
        IndexResponse indexResponse = mock(IndexResponse.class);
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        ActionListener<IndexResponse> listener = ActionTestUtils.assertNoFailureListener(response -> {
            responseCalled.set(true);
            assertSame(indexResponse, response);
        });
        ActionTestUtils.execute(singleItemBulkWriteAction, null, indexRequest, listener);

        // should not have executed ingest locally
        verify(ingestService, never()).executeBulkRequest(eq(projectId), anyInt(), any(), any(), any(), any(), any(), any(), any());
        // but instead should have sent to a remote node with the transport service
        ArgumentCaptor<DiscoveryNode> node = ArgumentCaptor.forClass(DiscoveryNode.class);
        verify(transportService).sendRequest(node.capture(), eq(TransportBulkAction.NAME), any(), remoteResponseHandler.capture());
        boolean usedNode1 = node.getValue() == remoteNode1; // make sure we used one of the nodes
        if (usedNode1 == false) {
            assertSame(remoteNode2, node.getValue());
        }
        assertFalse(action.isExecuted); // no local index execution
        assertFalse(responseCalled.get()); // listener not called yet

        BulkItemResponse itemResponse = BulkItemResponse.success(0, DocWriteRequest.OpType.CREATE, indexResponse);
        BulkItemResponse[] bulkItemResponses = new BulkItemResponse[1];
        bulkItemResponses[0] = itemResponse;
        remoteResponseHandler.getValue().handleResponse(new BulkResponse(bulkItemResponses, 0)); // call the listener for the remote node
        assertTrue(responseCalled.get()); // now the listener we passed should have been delegated to by the remote listener
        assertFalse(action.isExecuted); // still no local index execution

        // now make sure ingest nodes are rotated through with a subsequent request
        reset(transportService);
        ActionTestUtils.execute(singleItemBulkWriteAction, null, indexRequest, listener);
        verify(transportService).sendRequest(node.capture(), eq(TransportBulkAction.NAME), any(), remoteResponseHandler.capture());
        if (usedNode1) {
            assertSame(remoteNode2, node.getValue());
        } else {
            assertSame(remoteNode1, node.getValue());
        }
    }

    public void testUseDefaultPipeline() throws Exception {
        validateDefaultPipeline(new IndexRequest(WITH_DEFAULT_PIPELINE).id("id"));
    }

    public void testUseDefaultPipelineWithAlias() throws Exception {
        validateDefaultPipeline(new IndexRequest(WITH_DEFAULT_PIPELINE_ALIAS).id("id"));
    }

    public void testUseDefaultPipelineWithBulkUpsert() throws Exception {
        String indexRequestName = randomFrom(new String[] { null, WITH_DEFAULT_PIPELINE, WITH_DEFAULT_PIPELINE_ALIAS });
        validatePipelineWithBulkUpsert(indexRequestName, WITH_DEFAULT_PIPELINE);
    }

    public void testUseDefaultPipelineWithBulkUpsertWithAlias() throws Exception {
        String indexRequestName = randomFrom(new String[] { null, WITH_DEFAULT_PIPELINE, WITH_DEFAULT_PIPELINE_ALIAS });
        validatePipelineWithBulkUpsert(indexRequestName, WITH_DEFAULT_PIPELINE_ALIAS);
    }

    public void testBulkUpsertsDoNotReusePipelinesForDifferentIndices() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest firstUpsert = new IndexRequest().id("id1").source(Collections.emptyMap());
        IndexRequest secondUpsert = new IndexRequest().id("id2").source(Collections.emptyMap());
        bulkRequest.add(new UpdateRequest(WITH_DEFAULT_PIPELINE_ALIAS, "id1").doc(firstUpsert).docAsUpsert(true));
        bulkRequest.add(new UpdateRequest("index_without_pipeline", "id2").doc(secondUpsert).docAsUpsert(true));

        ActionTestUtils.execute(action, null, bulkRequest, ActionTestUtils.assertNoFailureListener(response -> {}));

        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        assertEquals("default_pipeline", firstUpsert.getPipeline());
        assertEquals(IngestService.NOOP_PIPELINE_NAME, secondUpsert.getPipeline());
    }

    private void validatePipelineWithBulkUpsert(@Nullable String indexRequestIndexName, String updateRequestIndexName) throws Exception {
        Exception exception = new Exception("fake exception");
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest1 = new IndexRequest(indexRequestIndexName).id("id1").source(Collections.emptyMap());
        IndexRequest indexRequest2 = new IndexRequest(indexRequestIndexName).id("id2").source(Collections.emptyMap());
        IndexRequest indexRequest3 = new IndexRequest(indexRequestIndexName).id("id3").source(Collections.emptyMap());
        UpdateRequest upsertRequest = new UpdateRequest(updateRequestIndexName, "id1").upsert(indexRequest1).script(mockScript("1"));
        UpdateRequest docAsUpsertRequest = new UpdateRequest(updateRequestIndexName, "id2").doc(indexRequest2).docAsUpsert(true);
        // this test only covers the mechanics that scripted bulk upserts will execute a default pipeline. However, in practice scripted
        // bulk upserts with a default pipeline are a bit surprising since the script executes AFTER the pipeline.
        UpdateRequest scriptedUpsert = new UpdateRequest(updateRequestIndexName, "id2").upsert(indexRequest3)
            .script(mockScript("1"))
            .scriptedUpsert(true);
        bulkRequest.add(upsertRequest).add(docAsUpsertRequest).add(scriptedUpsert);

        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        assertNull(indexRequest1.getPipeline());
        assertNull(indexRequest2.getPipeline());
        assertNull(indexRequest3.getPipeline());
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> {
            BulkItemResponse itemResponse = response.iterator().next();
            assertThat(itemResponse.getFailure().getMessage(), containsString("fake exception"));
            responseCalled.set(true);
        }, e -> {
            assertThat(e, sameInstance(exception));
            failureCalled.set(true);
        }));

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        assertEquals(indexRequest1.getPipeline(), "default_pipeline");
        assertEquals(indexRequest2.getPipeline(), "default_pipeline");
        assertEquals(indexRequest3.getPipeline(), "default_pipeline");
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertTrue(failureCalled.get());
        }

        // now check success of the transport bulk action
        indexRequest1.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        indexRequest2.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        indexRequest3.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        listener.getValue().onResponse(null);
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }

    public void testDoExecuteCalledTwiceCorrectly() throws Exception {
        Exception exception = new Exception("fake exception");
        IndexRequest indexRequest = new IndexRequest("missing_index").id("id");
        indexRequest.setPipeline("testpipeline");
        indexRequest.source(Collections.emptyMap());
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        action.needToCheck = true;
        action.indexCreated = false;
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> responseCalled.set(true), e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(action.indexCreated); // no index yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(1),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertFalse(action.indexCreated); // still no index yet, the ingest node failed.
            assertTrue(failureCalled.get());
        }

        // now check success
        indexRequest.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        listener.getValue().onResponse(null);
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertEquals(failed == false, action.indexCreated); // the index is created since we skipped the ingest node path
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }

    public void testNotFindDefaultPipelineFromTemplateMatches() {
        Exception exception = new Exception("fake exception");
        IndexRequest indexRequest = new IndexRequest("missing_index").id("id");
        indexRequest.source(Collections.emptyMap());
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> responseCalled.set(true), e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );
        assertEquals(IngestService.NOOP_PIPELINE_NAME, indexRequest.getPipeline());
        verifyNoMoreInteractions(ingestService);

    }

    public void testFindDefaultPipelineFromTemplateMatch() {
        Exception exception = new Exception("fake exception");
        ClusterState state = clusterService.state();

        Map<String, IndexTemplateMetadata> templateMetadata = new HashMap<>();
        templateMetadata.put(
            "template1",
            IndexTemplateMetadata.builder("template1")
                .patterns(Arrays.asList("missing_index"))
                .order(1)
                .settings(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "pipeline1").build())
                .build()
        );
        templateMetadata.put(
            "template2",
            IndexTemplateMetadata.builder("template2")
                .patterns(Arrays.asList("missing_*"))
                .order(2)
                .settings(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "pipeline2").build())
                .build()
        );
        templateMetadata.put("template3", IndexTemplateMetadata.builder("template3").patterns(Arrays.asList("missing*")).order(3).build());
        templateMetadata.put(
            "template4",
            IndexTemplateMetadata.builder("template4")
                .patterns(Arrays.asList("nope"))
                .order(4)
                .settings(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "pipeline4").build())
                .build()
        );

        Metadata metadata = Metadata.builder().put(ProjectMetadata.builder(projectId).templates(templateMetadata)).build();
        when(state.metadata()).thenReturn(metadata);
        when(state.getMetadata()).thenReturn(metadata);

        IndexRequest indexRequest = new IndexRequest("missing_index").id("id");
        indexRequest.source(Collections.emptyMap());
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> responseCalled.set(true), e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );

        assertEquals("pipeline2", indexRequest.getPipeline());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(1),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
    }

    public void testFindDefaultPipelineFromV2TemplateMatch() {
        Exception exception = new Exception("fake exception");

        ComposableIndexTemplate t1 = ComposableIndexTemplate.builder()
            .indexPatterns(Collections.singletonList("missing_*"))
            .template(new Template(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "pipeline2").build(), null, null))
            .build();

        ClusterState state = clusterService.state();
        Metadata metadata = Metadata.builder().put(ProjectMetadata.builder(projectId).put("my-template", t1)).build();
        when(state.metadata()).thenReturn(metadata);
        when(state.getMetadata()).thenReturn(metadata);

        IndexRequest indexRequest = new IndexRequest("missing_index").id("id");
        indexRequest.source(Collections.emptyMap());
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> responseCalled.set(true), e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );

        assertEquals("pipeline2", indexRequest.getPipeline());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(1),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
    }

    public void testIngestCallbackExceptionHandled() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        IndexRequest indexRequest1 = new IndexRequest("index");
        indexRequest1.source(Collections.emptyMap());
        indexRequest1.setPipeline("testpipeline");
        bulkRequest.add(indexRequest1);

        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        ActionTestUtils.execute(action, null, bulkRequest, ActionListener.wrap(response -> { responseCalled.set(true); }, e -> {
            failureCalled.set(true);
        }));

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(bulkRequest.numberOfActions()),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        indexRequest1.autoGenerateId();
        listener.getValue().onResponse(null);

        // check failure passed through to the listener
        assertFalse(action.isExecuted);
        assertFalse(responseCalled.get());
        assertTrue(failureCalled.get());
    }

    private void validateDefaultPipeline(IndexRequest indexRequest) {
        Exception exception = new Exception("fake exception");
        indexRequest.source(Collections.emptyMap());
        AtomicBoolean responseCalled = new AtomicBoolean(false);
        AtomicBoolean failureCalled = new AtomicBoolean(false);
        assertNull(indexRequest.getPipeline());
        ActionTestUtils.execute(
            singleItemBulkWriteAction,
            null,
            indexRequest,
            ActionListener.wrap(response -> { responseCalled.set(true); }, e -> {
                assertThat(e, sameInstance(exception));
                failureCalled.set(true);
            })
        );

        // check failure works, and passes through to the listener
        assertFalse(action.isExecuted); // haven't executed yet
        assertFalse(responseCalled.get());
        assertFalse(failureCalled.get());
        verify(ingestService).executeBulkRequest(
            eq(projectId),
            eq(1),
            bulkDocsItr.capture(),
            any(),
            any(),
            any(),
            failureHandler.capture(),
            any(),
            listener.capture()
        );
        assertEquals(indexRequest.getPipeline(), "default_pipeline");
        // the ingest service may fail the bulk, which passes through to the listener
        final boolean failed = randomBoolean();
        if (failed) {
            listener.getValue().onFailure(exception);
            assertTrue(failureCalled.get());
        }

        // now check success
        indexRequest.setPipeline(IngestService.NOOP_PIPELINE_NAME); // this is done by the real pipeline execution service when processing
        listener.getValue().onResponse(null);
        // a bulk that failed is not executed once its documents are through their pipelines
        assertEquals(failed == false, action.isExecuted);
        assertEquals(failed, failureCalled.get()); // success alone must not report a failure
        assertFalse(responseCalled.get()); // listener would only be called by real index action, not our mocked one
        verifyNoMoreInteractions(transportService);
    }
}
