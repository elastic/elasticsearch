/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexResponse;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.bulk.TransportBulkActionTookTests.Resolver;
import org.elasticsearch.action.datastreams.PastTimeSeriesIndexCreationAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStoreSettings;
import org.elasticsearch.cluster.metadata.DataStreamLifecycleSettings;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexAbstraction.ConcreteIndex;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.GlobalRoutingTableTestHelper;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.dlm.TimeSeriesEligibleWriteWindowLocator;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.indices.SystemIndexDescriptorUtils;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.VersionUtils;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.transport.CapturingTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPoolStats;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.elasticsearch.action.bulk.TransportBulkAction.prohibitCustomRoutingOnDataStream;
import static org.elasticsearch.action.bulk.TransportBulkAction.requireSliceRoutingWhenEnabled;
import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportBulkActionTests extends ESTestCase {

    private static final String PAST_TSDB_INDEX_CREATION_FAILURE = "past-tsdb-index-creation-failure";

    private final ClusterSettings clusterSettings = ClusterSettings.createBuiltInClusterSettings();

    /** Services needed by bulk action */
    private TransportService transportService;
    private ClusterService clusterService;
    private TestThreadPool threadPool;

    private TestTransportBulkAction bulkAction;
    // the bytes most recently reserved for a coordinating operation, see RecordingIndexingPressure
    private final AtomicLong lastCoordinatingOperationBytes = new AtomicLong(-1);
    private FeatureService mockFeatureService;
    private AtomicReference<ProjectId> activeProjectId = new AtomicReference<>();

    /**
     * A real {@link IndexingPressure} that additionally records the bytes most recently reserved for a coordinating operation, so
     * tests can assert what the bulk action accounts for without altering the accounting itself.
     */
    private class RecordingIndexingPressure extends IndexingPressure {
        RecordingIndexingPressure() {
            super(Settings.EMPTY);
        }

        @Override
        public Coordinating markCoordinatingOperationStarted(int operations, long bytes, boolean forceExecution) {
            lastCoordinatingOperationBytes.set(bytes);
            return super.markCoordinatingOperationStarted(operations, bytes, forceExecution);
        }
    }

    class TestTransportBulkAction extends TransportBulkAction {

        volatile Exception failIndexCreationException;
        volatile Exception failDataStreamRolloverException;
        volatile Exception failFailureStoreRolloverException;
        // past time series index creation requests sent to the master, failed with PAST_TSDB_INDEX_CREATION_FAILURE
        final List<PastTimeSeriesIndexCreationAction.Request> pastTimeSeriesIndexCreationRequests = new CopyOnWriteArrayList<>();
        boolean indexCreated = false; // set when the "real" index is created
        Runnable beforeIndexCreation = null;

        TestTransportBulkAction(IndexingPressure indexingPressure) {
            super(
                TransportBulkActionTests.this.threadPool,
                transportService,
                TransportBulkActionTests.this.clusterService,
                null,
                new NodeClient(Settings.EMPTY, TransportBulkActionTests.this.threadPool, TestProjectResolvers.alwaysThrow()),
                ActionFilters.EMPTY,
                new Resolver(),
                indexingPressure,
                new SystemIndices(
                    List.of(
                        new SystemIndices.Feature(
                            "plugin",
                            "test feature",
                            List.of(SystemIndexDescriptorUtils.createUnmanaged(".transport_bulk_tests_system*", ""))
                        )
                    )
                ),
                new ProjectResolver() {
                    @Override
                    public <E extends Exception> void executeOnProject(ProjectId projectId, CheckedRunnable<E> body) throws E {
                        throw new UnsupportedOperationException("");
                    }

                    @Override
                    public ProjectId getProjectId() {
                        return activeProjectId.get();
                    }
                },
                TransportBulkActionTests.this.threadPool::relativeTimeInNanos,
                FailureStoreMetrics.NOOP,
                TimeSeriesRoutingMetrics.NOOP,
                DataStreamFailureStoreSettings.create(clusterSettings),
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
        void createIndex(CreateIndexRequest createIndexRequest, ActionListener<CreateIndexResponse> listener) {
            indexCreated = true;
            if (beforeIndexCreation != null) {
                beforeIndexCreation.run();
            }
            if (failIndexCreationException != null) {
                listener.onFailure(failIndexCreationException);
            } else {
                listener.onResponse(null);
            }
        }

        @Override
        void createPastTimeSeriesIndex(
            PastTimeSeriesIndexCreationAction.Request request,
            ActionListener<PastTimeSeriesIndexCreationAction.Response> listener
        ) {
            pastTimeSeriesIndexCreationRequests.add(request);
            listener.onFailure(new ElasticsearchException(PAST_TSDB_INDEX_CREATION_FAILURE));
        }

        @Override
        void rollOver(RolloverRequest rolloverRequest, ActionListener<RolloverResponse> listener) {
            String selectorString = IndexNameExpressionResolver.splitSelectorExpression(rolloverRequest.getRolloverTarget()).v2();
            boolean isFailureStoreRollover = IndexComponentSelector.FAILURES.getKey().equals(selectorString);
            if (failDataStreamRolloverException != null && isFailureStoreRollover == false) {
                listener.onFailure(failDataStreamRolloverException);
            } else if (failFailureStoreRolloverException != null && isFailureStoreRollover) {
                listener.onFailure(failFailureStoreRolloverException);
            } else {
                listener.onResponse(
                    new RolloverResponse(null, null, Map.of(), rolloverRequest.isDryRun(), true, true, true, rolloverRequest.isLazy())
                );
            }
        }
    }

    @Before
    public void initServices() throws Exception {
        threadPool = new TestThreadPool(getClass().getName());
        DiscoveryNode discoveryNode = DiscoveryNodeUtils.builder("node")
            .version(
                VersionUtils.randomCompatibleVersion(Version.CURRENT),
                IndexVersions.MINIMUM_COMPATIBLE,
                IndexVersionUtils.randomCompatibleVersion()
            )
            .build();
        clusterService = createClusterService(threadPool, discoveryNode);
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
        mockFeatureService = mock(FeatureService.class);
        when(mockFeatureService.clusterHasFeature(any(), any())).thenReturn(true);
        activeProjectId.set(Metadata.DEFAULT_PROJECT_ID);
        bulkAction = new TestTransportBulkAction(new RecordingIndexingPressure());
    }

    @After
    public void closeServices() throws Exception {
        ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
        threadPool = null;
        clusterService.close();
    }

    public void testDeleteNonExistingDocDoesNotCreateIndex() throws Exception {
        BulkRequest bulkRequest = new BulkRequest().add(new DeleteRequest("index").id("id"));

        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);

        BulkResponse response = future.actionGet();
        assertFalse(bulkAction.indexCreated);
        BulkItemResponse[] bulkResponses = response.getItems();
        assertEquals(bulkResponses.length, 1);
        assertTrue(bulkResponses[0].isFailed());
        assertTrue(bulkResponses[0].getFailure().getCause() instanceof IndexNotFoundException);
        assertEquals("index", bulkResponses[0].getFailure().getIndex());
    }

    public void testDeleteNonExistingDocExternalVersionCreatesIndex() throws Exception {
        BulkRequest bulkRequest = new BulkRequest().add(new DeleteRequest("index").id("id").versionType(VersionType.EXTERNAL).version(0));

        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
        future.actionGet();
        assertTrue(bulkAction.indexCreated);
    }

    public void testDeleteNonExistingDocExternalGteVersionCreatesIndex() throws Exception {
        BulkRequest bulkRequest = new BulkRequest().add(
            new DeleteRequest("index2").id("id").versionType(VersionType.EXTERNAL_GTE).version(0)
        );

        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
        future.actionGet();
        assertTrue(bulkAction.indexCreated);
    }

    public void testProhibitAppendWritesInBackingIndices() throws Exception {
        String dataStreamName = "logs-foobar";
        final var dataStream = DataStreamTestHelper.newInstance(dataStreamName, DataStreamTestHelper.randomNonEmptyIndexInstances());
        final String backingIndexName = dataStream.getWriteIndex().getName();
        final var backingIndexMetadata = indexMetadata(backingIndexName).build();
        final var backingIndex = new ConcreteIndex(backingIndexMetadata, dataStream);
        Function<Index, IndexMetadata> metadataProvider = idx -> backingIndexMetadata;

        // Testing create op against backing index fails:
        IndexRequest invalidRequest1 = new IndexRequest(backingIndexName).opType(DocWriteRequest.OpType.CREATE);
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(invalidRequest1, backingIndex, metadataProvider, Settings.EMPTY)
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "index request with op_type=create targeting backing indices is disallowed, "
                    + "target corresponding data stream [logs-foobar] instead"
            )
        );

        // Testing index op against backing index fails:
        IndexRequest invalidRequest2 = new IndexRequest(backingIndexName).opType(DocWriteRequest.OpType.INDEX);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(invalidRequest2, backingIndex, metadataProvider, Settings.EMPTY)
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "index request with op_type=index and no if_primary_term and if_seq_no set "
                    + "targeting backing indices is disallowed, target corresponding data stream [logs-foobar] instead"
            )
        );

        // Testing valid writes ops against a backing index:
        DocWriteRequest<?> validRequest = new IndexRequest(backingIndexName).opType(DocWriteRequest.OpType.INDEX)
            .setIfSeqNo(1)
            .setIfPrimaryTerm(1);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, backingIndex, metadataProvider, Settings.EMPTY);
        validRequest = new DeleteRequest(backingIndexName);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, backingIndex, metadataProvider, Settings.EMPTY);
        validRequest = new UpdateRequest(backingIndexName, "_id");
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, backingIndex, metadataProvider, Settings.EMPTY);

        // Testing append only write via ds name
        validRequest = new IndexRequest(dataStreamName).opType(DocWriteRequest.OpType.CREATE);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, dataStream, idx -> null, Settings.EMPTY);

        validRequest = new IndexRequest(dataStreamName).opType(DocWriteRequest.OpType.INDEX);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, dataStream, idx -> null, Settings.EMPTY);

        // Append only for a backing index that doesn't exist is allowed:
        validRequest = new IndexRequest(DataStream.getDefaultBackingIndexName("logs-barbaz", 1)).opType(DocWriteRequest.OpType.CREATE);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, null, idx -> null, Settings.EMPTY);

        // Some other index names:
        validRequest = new IndexRequest("my-index").opType(DocWriteRequest.OpType.CREATE);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, null, idx -> null, Settings.EMPTY);
        validRequest = new IndexRequest("foobar").opType(DocWriteRequest.OpType.CREATE);
        TransportBulkAction.prohibitAppendWritesInBackingIndices(validRequest, null, idx -> null, Settings.EMPTY);
    }

    /**
     * Index requests with an explicit id may target a backing index with sequence numbers disabled. A columnar backing index created by
     * 9.5.2 or later has the setting disabled only through its default, which depends on whether the node is stateless, so the node
     * settings have to take part in the decision.
     */
    public void testExplicitIdOnColumnarBackingIndexCreatedOn95() {
        String dataStreamName = "logs-columnar";
        final var dataStream = DataStreamTestHelper.newInstance(dataStreamName, DataStreamTestHelper.randomNonEmptyIndexInstances());
        final String backingIndexName = dataStream.getWriteIndex().getName();
        final String columnarMode = randomFrom("columnar", "logsdb_columnar");
        final DocWriteRequest<?> request = new IndexRequest(backingIndexName).id("id").opType(DocWriteRequest.OpType.INDEX);

        // IndexMetadata caches the result, so each node type needs its own instance.
        final var statefulMetadata = columnarBackingIndexMetadata(backingIndexName, columnarMode);
        final var statefulIndex = new ConcreteIndex(statefulMetadata, dataStream);
        // a stateful 9.5 index has sequence numbers disabled through the default of the setting, although it is not stored
        TransportBulkAction.prohibitAppendWritesInBackingIndices(request, statefulIndex, idx -> statefulMetadata, Settings.EMPTY);

        // stateless has the gate, so the same version keeps sequence numbers, and OCC is required again
        Settings stateless = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        final var statelessMetadata = columnarBackingIndexMetadata(backingIndexName, columnarMode);
        final var statelessIndex = new ConcreteIndex(statelessMetadata, dataStream);
        expectThrows(
            IllegalArgumentException.class,
            () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(request, statelessIndex, idx -> statelessMetadata, stateless)
        );
    }

    private static IndexMetadata columnarBackingIndexMetadata(String indexName, String columnarMode) {
        return IndexMetadata.builder(indexName)
            .settings(settings(IndexVersions.UPGRADE_TO_LUCENE_10_5_1).put(IndexSettings.MODE.getKey(), columnarMode))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
    }

    public void testRequireSliceRoutingWhenSliceEnabled() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new IndexRequest("idx").id("1");
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata)
        );
        assertThat(exception.getMessage(), containsString("[_slice] is required when [index.slice.enabled] is true"));
    }

    public void testRequireSliceRoutingWhenSliceEnabledAndRoutingProvided() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new IndexRequest("idx").id("1").routing("s1");
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata)
        );
        assertThat(exception.getMessage(), containsString("[routing] is not allowed when [index.slice.enabled] is true"));
        assertThat(exception.getMessage(), containsString("use [_slice] instead"));
    }

    public void testRequireSliceRoutingWhenSliceEnabledAndSliceProvided() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new IndexRequest("idx").id("1").routing("s1").setRoutingFromSlice(true);
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata);
    }

    public void testSliceProvenanceRejectedWhenSliceSettingDisabled() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new IndexRequest("idx").id("1").routing("s1").setRoutingFromSlice(true);
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), false))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata)
        );
        assertThat(exception.getMessage(), containsString("[_slice] is not allowed when [index.slice.enabled] is false"));
    }

    public void testRoutingAllowedWhenSliceSettingDisabledAndNoSliceProvenance() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new IndexRequest("idx").id("1").routing("s1").setRoutingFromSlice(false);
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), false))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata);
    }

    public void testDeleteSliceProvenanceRejectedWhenSliceSettingDisabled() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new DeleteRequest("idx").id("1").routing("s1").setRoutingFromSlice(true);
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), false))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata)
        );
        assertThat(exception.getMessage(), containsString("[_slice] is not allowed when [index.slice.enabled] is false"));
    }

    public void testDeleteRoutingAllowedWhenSliceSettingDisabledAndNoSliceProvenance() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        var request = new DeleteRequest("idx").id("1").routing("s1").setRoutingFromSlice(false);
        var indexAbstraction = mock(IndexAbstraction.class);
        var writeIndex = new Index("idx-000001", "uuid");
        when(indexAbstraction.getWriteIndex()).thenReturn(writeIndex);
        var indexMetadata = IndexMetadata.builder(writeIndex.getName())
            .settings(settings(IndexVersion.current()).put(IndexSettings.SLICE_ENABLED.getKey(), false))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        requireSliceRoutingWhenEnabled(request, indexAbstraction, idx -> indexMetadata);
    }

    public void testProhibitAppendWritesInBackingIndicesSkippedForSeqNoDisabled() throws Exception {
        String dataStreamName = "logs-foobar";
        Index seqNoDisabledIdx = new Index(DataStream.getDefaultBackingIndexName(dataStreamName, 1), IndexMetadata.INDEX_UUID_NA_VALUE);
        Index seqNoEnabledIdx = new Index(DataStream.getDefaultBackingIndexName(dataStreamName, 2), IndexMetadata.INDEX_UUID_NA_VALUE);
        final var seqNoDisabledMetadata = indexMetadata(seqNoDisabledIdx.getName()).settings(
            settings(IndexVersions.TIME_SERIES_DISABLE_SEQUENCE_NUMBERS_DEFAULT).put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), true)
                .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY)
        ).numberOfShards(1).numberOfReplicas(1).build();
        final var seqNoEnabledMetadata = indexMetadata(seqNoEnabledIdx.getName()).build();
        Function<Index, IndexMetadata> metadataProvider = Map.of(
            seqNoDisabledIdx,
            seqNoDisabledMetadata,
            seqNoEnabledIdx,
            seqNoEnabledMetadata
        )::get;

        boolean targetHasSeqNoDisabled = randomBoolean();
        final Index targetIdx;
        final List<Index> backingIndices;
        if (targetHasSeqNoDisabled) {
            targetIdx = seqNoDisabledIdx;
            backingIndices = randomBoolean() ? List.of(seqNoDisabledIdx) : List.of(seqNoDisabledIdx, seqNoEnabledIdx);
        } else {
            targetIdx = seqNoEnabledIdx;
            backingIndices = List.of(seqNoDisabledIdx, seqNoEnabledIdx);
        }

        final var dataStream = DataStreamTestHelper.newInstance(dataStreamName, backingIndices);
        final var targetBackingIndex = new ConcreteIndex(metadataProvider.apply(targetIdx), dataStream);
        final var targetBackingIndexName = targetIdx.getName();

        IndexRequest request = new IndexRequest(targetBackingIndexName).id("doc-1").opType(DocWriteRequest.OpType.INDEX);
        if (targetHasSeqNoDisabled) {
            // INDEX with an id is allowed for indices with seq_no_disabled=true:
            TransportBulkAction.prohibitAppendWritesInBackingIndices(request, targetBackingIndex, metadataProvider, Settings.EMPTY);
        } else {
            // INDEX with an id is not allowed for indices with seq_no_disabled=false:
            Exception e = expectThrows(
                IllegalArgumentException.class,
                () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(
                    request,
                    targetBackingIndex,
                    metadataProvider,
                    Settings.EMPTY
                )
            );
            assertThat(
                e.getMessage(),
                containsString(
                    "index request with op_type=index and no if_primary_term and if_seq_no set targeting backing indices is disallowed"
                )
            );
        }

        // CREATE is still rejected:
        IndexRequest noIdCreate = new IndexRequest(targetBackingIndexName).opType(DocWriteRequest.OpType.CREATE);
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(noIdCreate, targetBackingIndex, metadataProvider, Settings.EMPTY)
        );
        assertThat(e.getMessage(), containsString("op_type=create targeting backing indices is disallowed"));

        // INDEX without an id is still rejected:
        IndexRequest noIdIndex = new IndexRequest(targetBackingIndexName).opType(DocWriteRequest.OpType.INDEX);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportBulkAction.prohibitAppendWritesInBackingIndices(noIdIndex, targetBackingIndex, metadataProvider, Settings.EMPTY)
        );
        assertThat(e.getMessage(), containsString("op_type=index and no if_primary_term and if_seq_no set targeting backing indices"));
    }

    public void testProhibitCustomRoutingOnDataStream() throws Exception {
        String dataStreamName = "logs-foobar";
        final var dataStream = DataStreamTestHelper.newInstance(dataStreamName, DataStreamTestHelper.randomNonEmptyIndexInstances());
        final var backingIndexName = dataStream.getWriteIndex().getName();
        final var backingIndex = new ConcreteIndex(indexMetadata(backingIndexName).build(), dataStream);

        // custom routing requests against the data stream are prohibited
        DocWriteRequest<?> writeRequestAgainstDataStream = new IndexRequest(dataStreamName).opType(DocWriteRequest.OpType.INDEX)
            .routing("custom");
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> prohibitCustomRoutingOnDataStream(writeRequestAgainstDataStream, dataStream)
        );
        assertThat(
            exception.getMessage(),
            is(
                "index request targeting data stream [logs-foobar] specifies a custom routing "
                    + "but the [allow_custom_routing] setting was not enabled in the data stream's template."
            )
        );

        // test custom routing is allowed when the index request targets the backing index
        DocWriteRequest<?> writeRequestAgainstIndex = new IndexRequest(backingIndexName).opType(DocWriteRequest.OpType.INDEX)
            .routing("custom");
        prohibitCustomRoutingOnDataStream(writeRequestAgainstIndex, backingIndex);
    }

    public void testOnlySystem() throws IOException {
        SortedMap<String, IndexAbstraction> indicesLookup = new TreeMap<>();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        indicesLookup.put(
            ".foo",
            new ConcreteIndex(IndexMetadata.builder(".foo").settings(settings).system(true).numberOfShards(1).numberOfReplicas(0).build())
        );
        indicesLookup.put(
            ".bar",
            new ConcreteIndex(IndexMetadata.builder(".bar").settings(settings).system(true).numberOfShards(1).numberOfReplicas(0).build())
        );
        SystemIndices systemIndices = new SystemIndices(
            List.of(new SystemIndices.Feature("plugin", "test feature", List.of(SystemIndexDescriptorUtils.createUnmanaged(".test*", ""))))
        );
        List<String> onlySystem = List.of(".foo", ".bar");
        assertTrue(TransportBulkAction.isOnlySystem(buildBulkRequest(onlySystem), indicesLookup, systemIndices));
        /* Test forwarded bulk requests (that are serialized then deserialized) */
        assertTrue(TransportBulkAction.isOnlySystem(buildBulkStreamRequest(onlySystem), indicesLookup, systemIndices));

        onlySystem = List.of(".foo", ".bar", ".test");
        assertTrue(TransportBulkAction.isOnlySystem(buildBulkRequest(onlySystem), indicesLookup, systemIndices));
        /* Test forwarded bulk requests (that are serialized then deserialized) */
        assertTrue(TransportBulkAction.isOnlySystem(buildBulkStreamRequest(onlySystem), indicesLookup, systemIndices));

        List<String> nonSystem = List.of("foo", "bar");
        assertFalse(TransportBulkAction.isOnlySystem(buildBulkRequest(nonSystem), indicesLookup, systemIndices));
        /* Test forwarded bulk requests (that are serialized then deserialized) */
        assertFalse(TransportBulkAction.isOnlySystem(buildBulkStreamRequest(nonSystem), indicesLookup, systemIndices));

        List<String> mixed = List.of(".foo", ".test", "other");
        assertFalse(TransportBulkAction.isOnlySystem(buildBulkRequest(mixed), indicesLookup, systemIndices));
        /* Test forwarded bulk requests (that are serialized then deserialized) */
        assertFalse(TransportBulkAction.isOnlySystem(buildBulkStreamRequest(mixed), indicesLookup, systemIndices));
    }

    private void blockWriteCoordinationThreadPool(CountDownLatch blockingLatch) {
        assertThat(blockingLatch.getCount(), greaterThan(0L));
        final var executor = threadPool.executor(ThreadPool.Names.WRITE_COORDINATION);
        // Add tasks repeatedly until we get an EsRejectedExecutionException which indicates that the threadpool and its queue are full.
        expectThrows(EsRejectedExecutionException.class, () -> {
            // noinspection InfiniteLoopStatement
            while (true) {
                executor.execute(() -> safeAwait(blockingLatch));
            }
        });
    }

    public void testDispatchesToWriteCoordinationThreadPool() throws Exception {
        BulkRequest bulkRequest = new BulkRequest().add(new IndexRequest("index").id("id").source(Collections.emptyMap()));
        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ThreadPoolStats.Stats stats = threadPool.stats()
            .stats()
            .stream()
            .filter(s -> s.name().equals(ThreadPool.Names.WRITE_COORDINATION))
            .findAny()
            .get();
        assertThat(stats.completed(), equalTo(0L));
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
        future.actionGet();

        assertBusy(() -> {
            // Will increment twice because it will dispatch on the first coordination attempt. And then dispatch a second time after the
            // index is created.
            assertThat(
                threadPool.stats()
                    .stats()
                    .stream()
                    .filter(s -> s.name().equals(ThreadPool.Names.WRITE_COORDINATION))
                    .findAny()
                    .get()
                    .completed(),
                equalTo(2L)
            );
        });
    }

    public void testSystemWriteDispatchesToSystemWriteCoordinationThreadPool() throws Exception {
        BulkRequest bulkRequest = new BulkRequest().add(
            new IndexRequest(".transport_bulk_tests_system_1").id("id").source(Collections.emptyMap())
        );
        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ThreadPoolStats.Stats stats = threadPool.stats()
            .stats()
            .stream()
            .filter(s -> s.name().equals(ThreadPool.Names.SYSTEM_WRITE_COORDINATION))
            .findAny()
            .get();
        assertThat(stats.completed(), equalTo(0L));
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
        future.actionGet();

        assertBusy(() -> {
            // Will increment twice because it will dispatch on the first coordination attempt. And then dispatch a second time after the
            // index is created.
            assertThat(
                threadPool.stats()
                    .stats()
                    .stream()
                    .filter(s -> s.name().equals(ThreadPool.Names.SYSTEM_WRITE_COORDINATION))
                    .findAny()
                    .get()
                    .completed(),
                equalTo(2L)
            );
        });
    }

    public void testRejectCoordination() {
        BulkRequest bulkRequest = new BulkRequest().add(new IndexRequest("index").id("id").source(Collections.emptyMap()));

        final var blockingLatch = new CountDownLatch(1);
        try {
            blockWriteCoordinationThreadPool(blockingLatch);
            PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
            ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
            expectThrows(EsRejectedExecutionException.class, future);
        } finally {
            blockingLatch.countDown();
        }
    }

    /**
     * The request context (headers and accountable transient values such as the security authentication) is retained for as long
     * as the bulk request is in flight, so the coordinating operation must reserve it in addition to the request payload.
     */
    public void testRequestContextBytesAreAccountedInCoordinatingOperation() throws Exception {
        final BulkRequest bulkRequest = new BulkRequest().add(new DeleteRequest("index").id("id"));
        // captured up front because the bulk action releases the items of a processed request
        final long payloadBytes = bulkRequest.ramBytesUsed();
        final String headerValue = randomAlphaOfLengthBetween(1024, 8192);
        final long accountableBytes = randomLongBetween(1024, 1 << 20);

        final ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("large-header", headerValue);
            threadContext.putTransient("accountable", (Accountable) () -> accountableBytes);
            final long contextBytes = threadContext.estimatedRequestContextBytes();
            PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
            ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
            future.actionGet();
            assertThat(lastCoordinatingOperationBytes.get(), equalTo(payloadBytes + contextBytes));
        }
    }

    public void testPreBuiltBatchReleasedOnCoordinationRejection() {
        BulkRequestTests.CloseCountingBatch batch = new BulkRequestTests.CloseCountingBatch();
        BulkRequest bulkRequest = preBuiltBatchBulkRequest(batch, null);

        final var blockingLatch = new CountDownLatch(1);
        try {
            blockWriteCoordinationThreadPool(blockingLatch);
            safeAwaitFailure(
                EsRejectedExecutionException.class,
                BulkResponse.class,
                l -> ActionTestUtils.execute(bulkAction, null, bulkRequest, l)
            );
        } finally {
            blockingLatch.countDown();
        }
        assertThat(batch.closeCount.get(), equalTo(1));
    }

    public void testPreBuiltBatchReleasedOnClusterBlock() {
        ClusterServiceUtils.setState(
            clusterService,
            ClusterState.builder(clusterService.state()).blocks(ClusterBlocks.builder().addGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK))
        );
        BulkRequestTests.CloseCountingBatch batch = new BulkRequestTests.CloseCountingBatch();
        BulkRequest bulkRequest = preBuiltBatchBulkRequest(batch, null);

        safeAwaitFailure(ClusterBlockException.class, BulkResponse.class, l -> ActionTestUtils.execute(bulkAction, null, bulkRequest, l));
        assertThat(batch.closeCount.get(), equalTo(1));
    }

    public void testPreBuiltBatchReleasedWhenRouterRejects() {
        // the kill switch defaults to the feature flag state, so turn it off to make batch indexing unsupported
        clusterService.getClusterSettings()
            .applySettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false).build());
        BulkRequestTests.CloseCountingBatch batch = new BulkRequestTests.CloseCountingBatch();
        BulkRequest bulkRequest = preBuiltBatchBulkRequest(batch, null);

        var e = safeAwaitFailure(
            IllegalStateException.class,
            BulkResponse.class,
            l -> ActionTestUtils.execute(bulkAction, null, bulkRequest, l)
        );
        assertThat(e.getMessage(), containsString("batch indexing is not supported"));
        assertThat(batch.closeCount.get(), equalTo(1));
    }

    public void testPreBuiltBatchRejectedWithPipelines() {
        BulkRequestTests.CloseCountingBatch batch = new BulkRequestTests.CloseCountingBatch();
        BulkRequest bulkRequest = preBuiltBatchBulkRequest(batch, "pipeline");

        var e = safeAwaitFailure(
            IllegalArgumentException.class,
            BulkResponse.class,
            l -> ActionTestUtils.execute(bulkAction, null, bulkRequest, l)
        );
        assertThat(e.getMessage(), containsString("cannot run ingest pipelines"));
        assertThat(batch.closeCount.get(), equalTo(1));
    }

    private static BulkRequest preBuiltBatchBulkRequest(BulkRequestTests.CloseCountingBatch batch, String pipeline) {
        IndexRequest indexRequest = new IndexRequest("index").id("id").setPipeline(pipeline);
        indexRequest.indexSource().setSourceRow(batch, 0, XContentType.JSON);
        BulkRequest bulkRequest = new BulkRequest().add(indexRequest);
        bulkRequest.setPreBuiltBatches(Map.of("index", batch));
        return bulkRequest;
    }

    public void testRejectionAfterCreateIndexIsPropagated() {
        BulkRequest bulkRequest = new BulkRequest().add(new IndexRequest("index").id("id").source(Collections.emptyMap()));

        bulkAction.failIndexCreationException = randomBoolean() ? new ResourceAlreadyExistsException("index already exists") : null;
        final var blockingLatch = new CountDownLatch(1);
        try {
            bulkAction.beforeIndexCreation = () -> blockWriteCoordinationThreadPool(blockingLatch);
            PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
            ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
            expectThrows(EsRejectedExecutionException.class, future);
            assertTrue(bulkAction.indexCreated);
        } finally {
            blockingLatch.countDown();
        }
    }

    public void testResolveFailureStoreFromMetadata() throws Exception {
        String dataStreamWithFailureStoreEnabled = "test-data-stream-failure-enabled";
        String dataStreamWithFailureStoreDefault = "test-data-stream-failure-default";
        String dataStreamWithFailureStoreDisabled = "test-data-stream-failure-disabled";
        long testTime = randomMillisUpToYear9999();

        IndexMetadata backingIndex1 = DataStreamTestHelper.createFirstBackingIndex(dataStreamWithFailureStoreEnabled, testTime).build();
        IndexMetadata backingIndex2 = DataStreamTestHelper.createFirstBackingIndex(dataStreamWithFailureStoreDefault, testTime).build();
        IndexMetadata backingIndex3 = DataStreamTestHelper.createFirstBackingIndex(dataStreamWithFailureStoreDisabled, testTime).build();
        IndexMetadata failureStoreIndex1 = DataStreamTestHelper.createFirstFailureStore(dataStreamWithFailureStoreEnabled, testTime)
            .build();

        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .dataStreams(
                Map.of(
                    dataStreamWithFailureStoreEnabled,
                    DataStreamTestHelper.newInstance(
                        dataStreamWithFailureStoreEnabled,
                        List.of(backingIndex1.getIndex()),
                        1L,
                        Map.of(),
                        false,
                        null,
                        List.of(),
                        DataStreamOptions.FAILURE_STORE_ENABLED
                    ),
                    dataStreamWithFailureStoreDefault,
                    DataStreamTestHelper.newInstance(
                        dataStreamWithFailureStoreDefault,
                        List.of(backingIndex2.getIndex()),
                        1L,
                        Map.of(),
                        false,
                        null,
                        List.of(),
                        DataStreamOptions.EMPTY
                    ),
                    dataStreamWithFailureStoreDisabled,
                    DataStreamTestHelper.newInstance(
                        dataStreamWithFailureStoreDisabled,
                        List.of(backingIndex3.getIndex()),
                        1L,
                        Map.of(),
                        false,
                        null,
                        List.of(),
                        DataStreamOptions.FAILURE_STORE_DISABLED
                    )
                ),
                Map.of()
            )
            .indices(
                Map.of(
                    backingIndex1.getIndex().getName(),
                    backingIndex1,
                    backingIndex2.getIndex().getName(),
                    backingIndex2,
                    backingIndex3.getIndex().getName(),
                    backingIndex3,
                    failureStoreIndex1.getIndex().getName(),
                    failureStoreIndex1
                )
            )
            .build();

        // Data stream with failure store should store failures
        assertThat(bulkAction.resolveFailureInternal(dataStreamWithFailureStoreEnabled, projectMetadata, testTime), is(true));
        // Data stream with the default failure store options should not...
        assertThat(bulkAction.resolveFailureInternal(dataStreamWithFailureStoreDefault, projectMetadata, testTime), is(false));
        // ...unless we change the cluster setting to enable it that way.
        clusterSettings.applySettings(
            Settings.builder()
                .put(DataStreamFailureStoreSettings.DATA_STREAM_FAILURE_STORED_ENABLED_SETTING.getKey(), dataStreamWithFailureStoreDefault)
                .build()
        );
        assertThat(bulkAction.resolveFailureInternal(dataStreamWithFailureStoreDefault, projectMetadata, testTime), is(true));
        // Data stream with failure store explicitly disabled should not store failures even if it matches the cluster setting
        clusterSettings.applySettings(
            Settings.builder()
                .put(DataStreamFailureStoreSettings.DATA_STREAM_FAILURE_STORED_ENABLED_SETTING.getKey(), dataStreamWithFailureStoreDisabled)
                .build()
        );
        assertThat(bulkAction.resolveFailureInternal(dataStreamWithFailureStoreDisabled, projectMetadata, testTime), is(false));
        // An index should not be considered for failure storage
        assertThat(bulkAction.resolveFailureInternal(backingIndex1.getIndex().getName(), projectMetadata, testTime), is(nullValue()));
        // even if that index is itself a failure store
        assertThat(bulkAction.resolveFailureInternal(failureStoreIndex1.getIndex().getName(), projectMetadata, testTime), is(nullValue()));
    }

    public void testResolveFailureStoreFromTemplate() throws Exception {
        String dsTemplateWithFailureStoreEnabled = "test-data-stream-failure-enabled";
        String dsTemplateWithFailureStoreDefault = "test-data-stream-failure-default";
        String dsTemplateWithFailureStoreDisabled = "test-data-stream-failure-disabled";
        String indexTemplate = "test-index";
        long testTime = randomMillisUpToYear9999();

        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .indexTemplates(
                Map.of(
                    dsTemplateWithFailureStoreEnabled,
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dsTemplateWithFailureStoreEnabled + "-*"))
                        .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(true)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build(),
                    dsTemplateWithFailureStoreDefault,
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dsTemplateWithFailureStoreDefault + "-*"))
                        .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(null)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build(),
                    dsTemplateWithFailureStoreDisabled,
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dsTemplateWithFailureStoreDisabled + "-*"))
                        .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(false)))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build(),
                    indexTemplate,
                    ComposableIndexTemplate.builder().indexPatterns(List.of(indexTemplate + "-*")).build()
                )
            )
            .build();

        // Data stream with failure store should store failures
        assertThat(bulkAction.resolveFailureInternal(dsTemplateWithFailureStoreEnabled + "-1", projectMetadata, testTime), is(true));
        // Same if date math is used
        assertThat(
            bulkAction.resolveFailureInternal("<" + dsTemplateWithFailureStoreEnabled + "-{now}>", projectMetadata, testTime),
            is(true)
        );
        // Data stream with the default failure store options should not...
        assertThat(bulkAction.resolveFailureInternal(dsTemplateWithFailureStoreDefault + "-1", projectMetadata, testTime), is(false));
        assertThat(
            bulkAction.resolveFailureInternal("<" + dsTemplateWithFailureStoreDefault + "-{now}>", projectMetadata, testTime),
            is(false)
        );
        // ...unless we change the cluster setting to enable it that way.
        clusterSettings.applySettings(
            Settings.builder()
                .put(
                    DataStreamFailureStoreSettings.DATA_STREAM_FAILURE_STORED_ENABLED_SETTING.getKey(),
                    dsTemplateWithFailureStoreDefault + "*"
                )
                .build()
        );
        assertThat(bulkAction.resolveFailureInternal(dsTemplateWithFailureStoreDefault + "-1", projectMetadata, testTime), is(true));
        assertThat(
            bulkAction.resolveFailureInternal("<" + dsTemplateWithFailureStoreDefault + "-{now}>", projectMetadata, testTime),
            is(true)
        );
        // Data stream with failure store explicitly disabled should not store failures even if it matches the cluster setting
        clusterSettings.applySettings(
            Settings.builder()
                .put(
                    DataStreamFailureStoreSettings.DATA_STREAM_FAILURE_STORED_ENABLED_SETTING.getKey(),
                    dsTemplateWithFailureStoreDisabled + "*"
                )
                .build()
        );
        assertThat(bulkAction.resolveFailureInternal(dsTemplateWithFailureStoreDisabled + "-1", projectMetadata, testTime), is(false));
        assertThat(
            bulkAction.resolveFailureInternal("<" + dsTemplateWithFailureStoreDisabled + "-{now}>", projectMetadata, testTime),
            is(false)
        );
        // An index template should not be considered for failure storage
        assertThat(bulkAction.resolveFailureInternal(indexTemplate + "-1", projectMetadata, testTime), is(nullValue()));
    }

    /**
     * This test asserts that any failing prerequisite action that fails (i.e. index creation or data stream/failure store rollover)
     * results in a failed response.
     */
    public void testFailuresDuringPrerequisiteActions() throws InterruptedException {
        // One request for testing a failure during index creation.
        BulkRequest bulkRequest = new BulkRequest().add(new IndexRequest("index").source(Map.of()))
            // One request for testing a failure during data stream rollover.
            .add(new IndexRequest("data-stream").source(Map.of()))
            // One request for testing a failure during failure store rollover.
            .add(new IndexRequest("failure-store").source(Map.of()).setWriteToFailureStore(true));

        // Construct a cluster state that contains the required data streams.
        // using a single, non-default project
        final ClusterState oldState = clusterService.state();
        final ProjectId projectId = randomUniqueProjectId();
        final Metadata metadata = Metadata.builder(oldState.metadata())
            .removeProject(Metadata.DEFAULT_PROJECT_ID)
            .put(
                ProjectMetadata.builder(projectId)
                    .put(indexMetadata(".ds-data-stream-01"))
                    .put(indexMetadata(".ds-failure-store-01"))
                    .put(indexMetadata(".fs-failure-store-01"))
                    .put(
                        DataStream.builder(
                            "data-stream",
                            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(new Index(".ds-data-stream-01", randomUUID())))
                                .setRolloverOnWrite(true)
                                .build()
                        ).build()
                    )
                    .put(
                        DataStream.builder("failure-store", List.of(new Index(".ds-failure-store-01", randomUUID())))
                            .setFailureIndices(
                                DataStream.DataStreamIndices.failureIndicesBuilder(List.of(new Index(".fs-failure-store-01", randomUUID())))
                                    .setRolloverOnWrite(true)
                                    .build()
                            )
                            .build()
                    )
            )
            .build();
        final ClusterState clusterState = ClusterState.builder(oldState)
            .metadata(metadata)
            .routingTable(GlobalRoutingTableTestHelper.buildRoutingTable(metadata, RoutingTable.Builder::addAsNew))
            .build();

        // Apply the cluster state.
        CountDownLatch latch = new CountDownLatch(1);
        clusterService.getClusterApplierService()
            .onNewClusterState("set-state", () -> clusterState, ActionListener.running(latch::countDown));
        // And wait for it to be applied.
        latch.await(10L, TimeUnit.SECONDS);

        activeProjectId.set(projectId);
        // Set the exceptions that the transport action should encounter.
        bulkAction.failIndexCreationException = new IndexNotFoundException("index");
        bulkAction.failDataStreamRolloverException = new RuntimeException("data-stream-rollover-exception");
        bulkAction.failFailureStoreRolloverException = new RuntimeException("failure-store-rollover-exception");

        // Execute the action and get the response.
        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
        BulkResponse response = future.actionGet();
        assertEquals(3, response.getItems().length);

        var indexFailure = response.getItems()[0];
        assertTrue(indexFailure.isFailed());
        assertTrue(indexFailure.getFailure().getCause() instanceof IndexNotFoundException);
        assertNull(bulkRequest.requests.get(0));

        var dataStreamFailure = response.getItems()[1];
        assertTrue(dataStreamFailure.isFailed());
        assertEquals("data-stream-rollover-exception", dataStreamFailure.getFailure().getCause().getMessage());
        assertNull(bulkRequest.requests.get(1));

        var failureStoreFailure = response.getItems()[2];
        assertTrue(failureStoreFailure.isFailed());
        assertEquals("failure-store-rollover-exception", failureStoreFailure.getFailure().getCause().getMessage());
        assertNull(bulkRequest.requests.get(2));
    }

    /**
     * The write index of a time series data stream ends before the request start time. Only uncovered timestamps older than the write
     * index are sent to the master for past backing index creation; uncovered timestamps after the write index fail during the bulk
     * operation because no backing index accepts them.
     */
    public void testPastTsdbIndexCreationSkipsTimestampsAfterLaggingWriteIndex() throws InterruptedException {
        String dataStreamName = "my-tsdb";
        // Document timestamps are compared at second precision, see DataStream#getCanonicalTimestampBound
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant writeIndexStart = now.minus(5, ChronoUnit.DAYS);
        Instant writeIndexEnd = now.minus(2, ChronoUnit.DAYS);
        Instant historical = writeIndexStart.minus(randomIntBetween(1, 23), ChronoUnit.HOURS);
        Instant recent = randomFrom(writeIndexEnd, writeIndexEnd.plus(randomIntBetween(1, 23), ChronoUnit.HOURS));

        final ClusterState oldState = clusterService.state();
        final ProjectId projectId = randomUniqueProjectId();
        final Metadata metadata = Metadata.builder(oldState.metadata())
            .put(
                DataStreamTestHelper.getProjectWithDataStream(
                    projectId,
                    dataStreamName,
                    List.of(Tuple.tuple(writeIndexStart, writeIndexEnd))
                )
            )
            .build();
        final ClusterState clusterState = ClusterState.builder(oldState)
            .metadata(metadata)
            .routingTable(GlobalRoutingTableTestHelper.buildRoutingTable(metadata, RoutingTable.Builder::addAsNew))
            .build();
        CountDownLatch latch = new CountDownLatch(1);
        clusterService.getClusterApplierService()
            .onNewClusterState("set-state", () -> clusterState, ActionListener.running(latch::countDown));
        assertTrue(latch.await(10L, TimeUnit.SECONDS));
        activeProjectId.set(projectId);
        clusterService.getClusterSettings()
            .applySettings(Settings.builder().put(TransportBulkAction.PAST_TSDB_INDEX_CREATION_ENABLED_SETTING.getKey(), true).build());

        // Only the historical timestamp is sent to the master
        {
            BulkRequest bulkRequest = new BulkRequest().add(timeSeriesCreateRequest(dataStreamName, historical))
                .add(timeSeriesCreateRequest(dataStreamName, recent));
            PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
            ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
            BulkResponse response = future.actionGet();
            assertThat(bulkAction.pastTimeSeriesIndexCreationRequests.size(), equalTo(1));
            PastTimeSeriesIndexCreationAction.Request request = bulkAction.pastTimeSeriesIndexCreationRequests.getFirst();
            assertThat(request.dataStreamName(), equalTo(dataStreamName));
            assertThat(List.copyOf(request.timestamps()), equalTo(List.of(historical)));

            assertThat(response.getItems().length, equalTo(2));
            assertTrue(response.getItems()[0].isFailed());
            assertThat(response.getItems()[0].getFailure().getCause().getMessage(), equalTo(PAST_TSDB_INDEX_CREATION_FAILURE));
            assertTrue(response.getItems()[1].isFailed());
            assertThat(
                response.getItems()[1].getFailure().getCause().getMessage(),
                containsString("is outside of ranges of currently writable indices")
            );
        }

        // No request is sent to the master when no timestamp is older than the write index
        {
            bulkAction.pastTimeSeriesIndexCreationRequests.clear();
            BulkRequest bulkRequest = new BulkRequest().add(timeSeriesCreateRequest(dataStreamName, recent));
            PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
            ActionTestUtils.execute(bulkAction, null, bulkRequest, future);
            BulkResponse response = future.actionGet();
            assertThat(bulkAction.pastTimeSeriesIndexCreationRequests, empty());
            assertThat(response.getItems().length, equalTo(1));
            assertTrue(response.getItems()[0].isFailed());
            assertThat(
                response.getItems()[0].getFailure().getCause().getMessage(),
                containsString("is outside of ranges of currently writable indices")
            );
        }
    }

    private static IndexRequest timeSeriesCreateRequest(String dataStreamName, Instant timestamp) {
        return new IndexRequest(dataStreamName).opType(DocWriteRequest.OpType.CREATE)
            .source(Map.of("@timestamp", timestamp.toString(), "uid", randomAlphaOfLength(8)));
    }

    private BulkRequest buildBulkRequest(List<String> indices) {
        BulkRequest request = new BulkRequest();
        for (String index : indices) {
            final DocWriteRequest<?> subRequest = switch (randomIntBetween(1, 3)) {
                case 1 -> new IndexRequest(index);
                case 2 -> new DeleteRequest(index).id("0");
                case 3 -> new UpdateRequest(index, "0");
                default -> throw new IllegalStateException("only have 3 cases");
            };
            request.add(subRequest);
        }
        return request;
    }

    private BulkRequest buildBulkStreamRequest(List<String> indices) throws IOException {
        BulkRequest request = buildBulkRequest(indices);
        BytesStreamOutput out = new BytesStreamOutput();
        request.writeTo(out);
        StreamInput streamInput = out.bytes().streamInput();
        return (new BulkRequest(streamInput));
    }

    private static IndexMetadata.Builder indexMetadata(String index) {
        return IndexMetadata.builder(index).settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1);
    }
}
