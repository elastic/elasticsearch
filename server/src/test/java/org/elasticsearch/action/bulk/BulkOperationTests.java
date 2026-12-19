/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.indices.rollover.LazyRolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.coordination.NoMasterBlockService;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStoreSettings;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.MetadataIndexStateService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.MockBytesRefRecycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.stats.IndexingPressureStats;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.RandomObjects;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BulkOperationTests extends ESTestCase {

    private final long millis = randomMillisUpToYear9999();
    private final String indexName = "my_index";
    private final String dataStreamName = "my_data_stream";
    private final String fsDataStreamName = "my_failure_store_data_stream";
    private final String fsRolloverDataStreamName = "my_failure_store_to_be_rolled_over_data_stream";
    private final String fsBySettingsDataStreamName = "my_failure_store_enabled_by_setting_data_stream";

    /** Backing index settings (as {@link DataStreamTestHelper} builds them) that opt in to x-content batch encoding. */
    private static Settings.Builder batchIndexingBackingSettings() {
        return settings(IndexVersion.current()).put("index.hidden", true).put(IndexSettings.BATCH_INDEXING.getKey(), true);
    }

    private final IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
        .settings(
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                // x-content batch encoding is per-index; opt in so the batch-mode tests exercise it
                .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                .build()
        )
        .build();
    private final IndexMetadata ds1BackingIndex1 = DataStreamTestHelper.createBackingIndex(dataStreamName, 1, millis)
        .settings(batchIndexingBackingSettings())
        .numberOfShards(2)
        .numberOfReplicas(1)
        .build();
    private final IndexMetadata ds1BackingIndex2 = DataStreamTestHelper.createBackingIndex(dataStreamName, 2, millis + 1)
        .settings(batchIndexingBackingSettings())
        .numberOfShards(2)
        .numberOfReplicas(1)
        .build();
    private final IndexMetadata ds2BackingIndex1 = DataStreamTestHelper.createBackingIndex(fsDataStreamName, 1, millis)
        .settings(batchIndexingBackingSettings())
        .numberOfShards(2)
        .numberOfReplicas(1)
        .build();
    private final IndexMetadata ds2FailureStore1 = DataStreamTestHelper.createFailureStore(fsDataStreamName, 1, millis)
        .numberOfShards(1)
        .build();
    private final IndexMetadata ds3BackingIndex1 = DataStreamTestHelper.createBackingIndex(fsRolloverDataStreamName, 1, millis)
        .settings(batchIndexingBackingSettings())
        .numberOfShards(2)
        .numberOfReplicas(1)
        .build();
    private final IndexMetadata ds3FailureStore1 = DataStreamTestHelper.createFailureStore(fsRolloverDataStreamName, 1, millis)
        .numberOfShards(1)
        .build();
    private final IndexMetadata ds3FailureStore2 = DataStreamTestHelper.createFailureStore(fsRolloverDataStreamName, 2, millis)
        .numberOfShards(1)
        .build();
    private final IndexMetadata ds4BackingIndex1 = DataStreamTestHelper.createBackingIndex(fsBySettingsDataStreamName, 1, millis)
        .settings(batchIndexingBackingSettings())
        .numberOfShards(2)
        .numberOfReplicas(1)
        .build();
    private final IndexMetadata ds4FailureStore1 = DataStreamTestHelper.createFailureStore(fsBySettingsDataStreamName, 1, millis)
        .numberOfShards(1)
        .build();

    private final DataStream dataStream1 = DataStreamTestHelper.newInstance(
        dataStreamName,
        List.of(ds1BackingIndex1.getIndex(), ds1BackingIndex2.getIndex())
    );
    private final DataStream dataStream2 = DataStreamTestHelper.newInstance(
        fsDataStreamName,
        List.of(ds2BackingIndex1.getIndex()),
        List.of(ds2FailureStore1.getIndex())
    );
    private final DataStream dataStream3 = DataStream.builder(fsRolloverDataStreamName, List.of(ds3BackingIndex1.getIndex()))
        .setGeneration(1)
        .setDataStreamOptions(DataStreamOptions.FAILURE_STORE_ENABLED)
        .setFailureIndices(
            DataStream.DataStreamIndices.failureIndicesBuilder(List.of(ds3FailureStore1.getIndex())).setRolloverOnWrite(true).build()
        )
        .build();
    private final DataStream dataStream4 = DataStream.builder(fsBySettingsDataStreamName, List.of(ds4BackingIndex1.getIndex()))
        .setGeneration(1)
        .setDataStreamOptions(DataStreamOptions.EMPTY)
        .setFailureIndices(DataStream.DataStreamIndices.failureIndicesBuilder(List.of(ds4FailureStore1.getIndex())).build())
        .build();

    private final ProjectId projectId = randomProjectIdOrDefault();
    private final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
        .putProjectMetadata(
            ProjectMetadata.builder(projectId)
                .indexTemplates(
                    Map.of(
                        "ds-template",
                        ComposableIndexTemplate.builder()
                            .indexPatterns(List.of(dataStreamName))
                            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                            .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(false)))
                            .build(),
                        "ds-template-with-failure-store",
                        ComposableIndexTemplate.builder()
                            .indexPatterns(List.of(fsDataStreamName, fsRolloverDataStreamName))
                            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                            .template(Template.builder().dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(true)))
                            .build()
                    )
                )
                .indices(
                    Map.of(
                        indexName,
                        indexMetadata,
                        ds1BackingIndex1.getIndex().getName(),
                        ds1BackingIndex1,
                        ds1BackingIndex2.getIndex().getName(),
                        ds1BackingIndex2,
                        ds2BackingIndex1.getIndex().getName(),
                        ds2BackingIndex1,
                        ds2FailureStore1.getIndex().getName(),
                        ds2FailureStore1,
                        ds3BackingIndex1.getIndex().getName(),
                        ds3BackingIndex1,
                        ds3FailureStore1.getIndex().getName(),
                        ds3FailureStore1,
                        ds4BackingIndex1.getIndex().getName(),
                        ds4BackingIndex1,
                        ds4FailureStore1.getIndex().getName(),
                        ds4FailureStore1
                    )
                )
                .dataStreams(
                    Map.of(
                        dataStreamName,
                        dataStream1,
                        fsDataStreamName,
                        dataStream2,
                        fsRolloverDataStreamName,
                        dataStream3,
                        fsBySettingsDataStreamName,
                        dataStream4
                    ),
                    Map.of()
                )
                .build()
        )
        .build();

    private final AtomicInteger obtainedBatchPages = new AtomicInteger();
    private final MockBytesRefRecycler recycler = new MockBytesRefRecycler() {
        @Override
        public V<BytesRef> obtain() {
            obtainedBatchPages.incrementAndGet();
            return super.obtain();
        }
    };

    private TestThreadPool threadPool;
    private final IndexingPressure indexingPressure = new IndexingPressure(Settings.EMPTY);
    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final TimeSeriesRoutingMetrics timeSeriesRoutingMetrics = new TimeSeriesRoutingMetrics(meterRegistry);

    @Before
    public void setupThreadpool() {
        threadPool = new TestThreadPool(getClass().getName());
        threadPool.getThreadContext().putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, projectId.id());
    }

    @After
    public void tearDownThreadpool() {
        terminate(threadPool);
    }

    /** Fails the test if a batch page is still held after it. */
    @After
    public void assertBatchPagesReleased() {
        recycler.close();
    }

    /**
     * A document whose {@code @timestamp} falls outside all backing index time ranges of a TSDB data stream with a failure store enabled
     * should be redirected to the failure store during pre-routing, exercising the {@code catch (DataStream.TimestampError)} path in
     * {@code groupRequestsByShards}. Out-of-bounds timestamps are counted even when the documents are redirected successfully.
     */
    public void testTsdbTimestampErrorDuringRoutingRedirectsToFailureStore() throws Exception {
        assertTsdbTimestampRoutingMetrics(true);
    }

    public void testTsdbTimestampErrorDuringRoutingWithFailureStoreDisabled() throws Exception {
        assertTsdbTimestampRoutingMetrics(false);
    }

    private void assertTsdbTimestampRoutingMetrics(boolean failureStoreEnabled) throws Exception {
        Instant firstStart = Instant.parse("2020-01-01T00:00:00Z");
        Instant firstEnd = Instant.parse("2021-01-01T00:00:00Z");
        Instant secondStart = Instant.parse("2022-01-01T00:00:00Z");
        Instant secondEnd = Instant.parse("2023-01-01T00:00:00Z");
        String tsdbStreamName = "my_tsdb_stream";

        ProjectMetadata project = DataStreamTestHelper.getProjectWithDataStream(
            projectId,
            tsdbStreamName,
            List.of(Tuple.tuple(firstStart, firstEnd), Tuple.tuple(secondStart, secondEnd))
        );
        IndexMetadata tsdbFailureStore = DataStreamTestHelper.createFailureStore(tsdbStreamName, 1, millis).numberOfShards(1).build();

        DataStream tsdbDataStream = project.dataStreams()
            .get(tsdbStreamName)
            .copy()
            .setDataStreamOptions(failureStoreEnabled ? DataStreamOptions.FAILURE_STORE_ENABLED : DataStreamOptions.FAILURE_STORE_DISABLED)
            .setFailureIndices(DataStream.DataStreamIndices.failureIndicesBuilder(List.of(tsdbFailureStore.getIndex())).build())
            .build();

        ClusterState tsdbState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(project).put(tsdbFailureStore, false).put(tsdbDataStream))
            .build();

        List<String> timestamps = List.of(
            secondEnd.toString(),
            "2100-01-01T00:00:00Z",
            "2019-01-01T00:00:00Z",
            firstEnd.toString(),
            "invalid"
        );
        BulkRequest bulkRequest = new BulkRequest();
        for (String timestamp : timestamps) {
            bulkRequest.add(new IndexRequest(tsdbStreamName).opType(DocWriteRequest.OpType.CREATE).source(Map.of("@timestamp", timestamp)));
        }

        NodeClient client = getNodeClient((request, listener) -> {
            for (BulkItemRequest item : request.items()) {
                Map<?, ?> error = (Map<?, ?>) ((IndexRequest) item.request()).sourceAsMap().get("error");
                assertThat(error.get("type"), equalTo("timestamp_error"));
            }
            acceptAllShardWrites().accept(request, listener);
        });
        BulkResponse response = safeAwait(l -> newBulkOperation(client, bulkRequest, tsdbState, mockObserver(tsdbState), l).run());

        assertThat(response.hasFailures(), is(failureStoreEnabled == false));
        assertThat(response.getItems().length, equalTo(timestamps.size()));
        String expectedIndex = failureStoreEnabled ? tsdbFailureStore.getIndex().getName() : tsdbStreamName;
        IndexDocFailureStoreStatus expectedStatus = failureStoreEnabled
            ? IndexDocFailureStoreStatus.USED
            : IndexDocFailureStoreStatus.NOT_ENABLED;
        for (BulkItemResponse item : response.getItems()) {
            assertThat(item.getIndex(), equalTo(expectedIndex));
            assertThat(item.getFailureStoreStatus(), equalTo(expectedStatus));
            if (failureStoreEnabled == false) {
                assertThat(ElasticsearchException.getExceptionName(item.getFailure().getCause()), equalTo("timestamp_error"));
            }
        }
        String reason = "es_data_stream_timestamp_out_of_bounds_reason";
        assertThat(
            meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, TimeSeriesRoutingMetrics.TIMESTAMP_OUT_OF_BOUNDS),
            contains(
                new Measurement(1L, Map.of(reason, "beyond_end_time_in_past"), false),
                new Measurement(1L, Map.of(reason, "beyond_end_time_in_future"), false),
                new Measurement(1L, Map.of(reason, "before_earliest_range"), false),
                new Measurement(1L, Map.of(reason, "between_ranges"), false)
            )
        );
    }

    /**
     * Same scenario as {@link #testTsdbTimestampErrorDuringRoutingRedirectsToFailureStore}, but with the x-content batch path active.
     * The {@code TimestampError} is thrown from {@code getConcreteWriteIndex} before {@code BatchModeRouter.route} is reached, so both
     * paths exercise the same {@code catch (DataStream.TimestampError)} block and produce identical behavior.
     */
    public void testTsdbTimestampErrorDuringRoutingRedirectsToFailureStoreBatchMode() throws Exception {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        Instant start = Instant.parse("2020-01-01T00:00:00Z");
        Instant end = Instant.parse("2021-01-01T00:00:00Z");
        String tsdbStreamName = "my_tsdb_stream_batch";

        IndexMetadata tsdbBackingIndex = DataStreamTestHelper.createIndexMetadata(
            DataStream.getDefaultBackingIndexName(tsdbStreamName, 1, start.toEpochMilli()),
            true,
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                .put("index.routing_path", "uid")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(start))
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(end))
                .build(),
            0
        );
        IndexMetadata tsdbFailureStore = DataStreamTestHelper.createFailureStore(tsdbStreamName, 1, millis).numberOfShards(1).build();

        DataStream tsdbDataStream = DataStream.builder(tsdbStreamName, List.of(tsdbBackingIndex.getIndex()))
            .setGeneration(1)
            .setIndexMode(IndexMode.TIME_SERIES)
            .setDataStreamOptions(DataStreamOptions.FAILURE_STORE_ENABLED)
            .setFailureIndices(DataStream.DataStreamIndices.failureIndicesBuilder(List.of(tsdbFailureStore.getIndex())).build())
            .build();

        ClusterState tsdbState = ClusterState.builder(ClusterName.DEFAULT)
            .putCompatibilityVersions("node", TransportVersion.current(), Map.of())
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .indices(
                        Map.of(
                            tsdbBackingIndex.getIndex().getName(),
                            tsdbBackingIndex,
                            tsdbFailureStore.getIndex().getName(),
                            tsdbFailureStore
                        )
                    )
                    .dataStreams(Map.of(tsdbStreamName, tsdbDataStream), Map.of())
                    .build()
            )
            .build();

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(tsdbStreamName).opType(DocWriteRequest.OpType.CREATE).source(Map.of("@timestamp", "2025-01-01T00:00:00Z"))
        );

        BatchIndexingEnabled batchEnabled = new BatchIndexingEnabled(
            ClusterSettings.createBuiltInClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true).build())
        );
        NodeClient client = getNodeClient(acceptAllShardWrites());
        BulkResponse response = safeAwait(
            l -> newBulkOperation(
                tsdbState,
                client,
                bulkRequest,
                new AtomicArray<>(bulkRequest.numberOfActions()),
                mockObserver(tsdbState),
                l,
                new FailureStoreDocumentConverter(),
                DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                true,
                batchEnabled
            ).run()
        );

        assertThat(response.hasFailures(), is(false));
        BulkItemResponse redirectedItem = Arrays.stream(response.getItems())
            .filter(item -> item.getIndex().equals(tsdbFailureStore.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find item redirected to the failure store"));
        assertThat(redirectedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    /** An inline JSON bulk encodes a batch per shard and releases all of them once every shard accepts. */
    public void testInlineBatchesReleasedWhenAllShardsAccept() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /**
     * The coordinating node keeps the elements of a mapped float vector in 4-byte FLOAT children only once every node reads them:
     * while a node of an older transport version that does support batch indexing is in the cluster, the shard batch keeps them in
     * 8-byte DOUBLE children.
     */
    public void testFloatVectorElementsNeedEveryNode() {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        IndexMetadata vectorIndex = IndexMetadata.builder("vector_index")
            .settings(
                settings(IndexVersion.current()).put(IndexSettings.BATCH_INDEXING.getKey(), true)
                    .put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true)
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping("""
                {"_doc":{"properties":{"vec":{"type":"dense_vector","dims":3}}}}""")
            .build();
        BatchIndexingEnabled batchEnabled = new BatchIndexingEnabled(
            ClusterSettings.createBuiltInClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true).build())
        );
        for (boolean everyNodeReadsFloats : new boolean[] { true, false }) {
            TransportVersion otherNode = everyNodeReadsFloats
                ? TransportVersion.current()
                : TransportVersionUtils.getPreviousVersion(BulkBatchEncoders.ESCF_FLOAT_ARRAY_COLUMN);
            assertTrue(otherNode.supports(BulkShardRequest.BULK_SHARD_ESCF_BATCH));
            ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
                .putCompatibilityVersions("node", TransportVersion.current(), Map.of())
                .putCompatibilityVersions("other-node", otherNode, Map.of())
                .putProjectMetadata(ProjectMetadata.builder(projectId).put(vectorIndex, false).build())
                .build();
            BulkRequest bulkRequest = new BulkRequest();
            bulkRequest.add(new IndexRequest("vector_index").id("1").source("{\"vec\":[0.1,0.2,0.3]}", XContentType.JSON));
            List<Byte> elementKinds = Collections.synchronizedList(new ArrayList<>());
            NodeClient client = getNodeClient((request, listener) -> {
                assertNotNull("the bulk is batch-indexed", request.getBulkShardBatch());
                EscfBatch batch = (EscfBatch) request.getBulkShardBatch().getBatch();
                for (int c = 0; c < batch.schema().leafCount(); c++) {
                    if (batch.schema().getFullPath(c).equals("vec")) {
                        elementKinds.add(batch.column(c).leafValueKind());
                    }
                }
                acceptAllShardWrites().accept(request, listener);
            });
            BulkResponse response = safeAwait(
                l -> newBulkOperation(
                    state,
                    client,
                    bulkRequest,
                    new AtomicArray<>(bulkRequest.numberOfActions()),
                    mockObserver(state),
                    l,
                    new FailureStoreDocumentConverter(),
                    DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                    true,
                    batchEnabled
                ).run()
            );
            assertFalse(response.hasFailures());
            byte expected = everyNodeReadsFloats ? EscfColumnKind.FLOAT : EscfColumnKind.DOUBLE;
            assertEquals("every node reads floats: " + everyNodeReadsFloats, List.of(expected), elementKinds);
        }
    }

    /** A pre-built batch is scattered into per-shard batches, and both it and the shard batches are released. */
    public void testPreBuiltBatchReleasedWhenAllShardsAccept() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(true, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /**
     * A bulk that holds a pre-built batch carries on when the {@code indices.batch_indexing} setting has been turned off since its
     * producer built the batch: the batch is scattered and sent to the shards as it would be with the setting on, and released.
     */
    public void testPreBuiltBatchIsIndexedWhenSettingIsOff() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(true, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState, batchIndexingSetting(false));
        assertThat(scenario.toString(), result.failure(), nullValue());
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /**
     * The setting is still what decides whether the items of a bulk without a pre-built batch are converted into batches, so with
     * it turned off they are sent to the shards as they are.
     */
    public void testXContentBulkIsNotBatchedWhenSettingIsOff() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        BulkRequest bulkRequest = xContentBatchRequest(scenario);
        NodeClient client = getNodeClient((request, listener) -> {
            assertNull("the bulk is not batch-indexed", request.getBulkShardBatch());
            acceptAllShardWrites().accept(request, listener);
        });

        BulkResponse response = safeAwait(
            l -> newBatchBulkOperation(clusterState, client, bulkRequest, batchIndexingSetting(false), l).run()
        );

        assertThat(response.getItems().length, equalTo(scenario.docCount()));
        assertFalse(response.hasFailures());
    }

    /**
     * A node that is too old to receive a batch is what still fails a bulk that holds a pre-built batch, as the batch cannot be sent
     * to it. The bulk keeps the batch, for the caller to release.
     */
    public void testPreBuiltBatchIsRejectedWhenANodeCannotReceiveBatches() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(true, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        BulkRequest bulkRequest = providedBatchRequest(scenario);
        TransportVersion tooOld = TransportVersionUtils.getPreviousVersion(BulkShardRequest.BULK_SHARD_ESCF_BATCH);
        ClusterState mixedVersionState = ClusterState.builder(clusterState).putCompatibilityVersions("old-node", tooOld, Map.of()).build();
        NodeClient client = getNodeClient((request, listener) -> fail("the bulk should not be dispatched"));
        try {
            var e = expectThrows(
                IllegalStateException.class,
                () -> newBatchBulkOperation(mixedVersionState, client, bulkRequest, batchIndexingSetting(true), ActionListener.noop())
            );
            assertThat(e.getMessage(), containsString("too old to receive them"));
            assertTrue("the bulk still holds the batch", bulkRequest.hasPreBuiltBatches());
        } finally {
            bulkRequest.releasePreBuiltBatches();
        }
        assertThat(recycler.activePageCount(), equalTo(0));
    }

    /** A failed shard request releases its batch, and its items fail. */
    public void testBatchReleasedWhenShardFails() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, indexName, ShardOutcome.FAIL, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /** Items of a failed shard are redirected to the failure store in a second pass, which carries no batches. */
    public void testBatchReleasedBeforeFailureStoreRedirect() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, fsDataStreamName, ShardOutcome.FAIL, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /** A short-circuited shard never receives its batch, which is released without being dispatched. */
    public void testUndispatchedBatchReleasedOnShortCircuit() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, indexName, ShardOutcome.SHORT_CIRCUIT, ShardOutcome.ACCEPT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), equalTo(dispatchedShards(scenario)));
        assertExpectedBatchItems(scenario, result.response());
    }

    /** With every shard short-circuited nothing is dispatched, and the redirect pass starts from inside the first pass. */
    public void testBatchesReleasedWhenAllShardsShortCircuit() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(false, fsDataStreamName, ShardOutcome.SHORT_CIRCUIT, ShardOutcome.SHORT_CIRCUIT);
        BatchResult result = runBatchBulk(scenario, clusterState);
        assertThat(scenario.toString(), result.batchShards(), empty());
        assertExpectedBatchItems(scenario, result.response());
    }

    /** A blocked cluster fails the bulk before dispatch and releases the pre-built batch. */
    public void testPreBuiltBatchReleasedOnBlockedCluster() throws IOException {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BatchScenario scenario = batchScenario(true, indexName, ShardOutcome.ACCEPT, ShardOutcome.ACCEPT);
        ClusterState blocked = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK))
            .build();
        BatchResult result = runBatchBulk(scenario, blocked);
        assertThat(scenario.toString(), result.failure(), instanceOf(ClusterBlockException.class));
        assertThat(scenario.toString(), result.batchShards(), empty());
    }

    /**
     * With the batch path active, every shard request of the initial pass fails synchronously (as it does for a write-blocked
     * backing index), so the failure-store redirect pass starts before the batch encoders are closed. The redirect pass must not
     * try to build batches again: its items are new requests carrying inline source.
     */
    public void testSynchronousShardFailureRedirectsToFailureStoreBatchMode() throws Exception {
        assumeTrue("batch indexing requires the batch_indexing feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // A state without nodes reports the minimum compatible transport version, which predates batch support and silently turns the
        // batch path off, so advertise a node at the current version.
        ClusterState batchCapableState = ClusterState.builder(clusterState)
            .putCompatibilityVersions("node", TransportVersion.current(), Map.of())
            .build();

        // Completes the listener on the calling thread, so the shard requests are done before the bulk operation finishes issuing them.
        AtomicBoolean initialPassWasBatched = new AtomicBoolean();
        BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> failBackingIndexSynchronously = (request, listener) -> {
            if (request.shardId().getIndex().equals(ds2BackingIndex1.getIndex())) {
                initialPassWasBatched.set(request.getBulkShardBatch() != null);
                listener.onFailure(new MapperException("test"));
            } else {
                acceptAllShardWrites().accept(request, listener);
            }
        };
        BatchIndexingEnabled batchEnabled = new BatchIndexingEnabled(
            ClusterSettings.createBuiltInClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true).build())
        );
        NodeClient client = getNodeClient(failBackingIndexSynchronously);

        BulkResponse response = safeAwait(
            l -> newBulkOperation(
                batchCapableState,
                client,
                bulkRequest,
                new AtomicArray<>(bulkRequest.numberOfActions()),
                mockObserver(batchCapableState),
                l,
                new FailureStoreDocumentConverter(),
                DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                true,
                batchEnabled
            ).run()
        );

        assertTrue("the initial pass should have sent its documents as a batch", initialPassWasBatched.get());
        assertThat(response.hasFailures(), is(false));
        assertThat(response.getItems().length, equalTo(2));
        for (BulkItemResponse item : response.getItems()) {
            assertThat(item.getIndex(), equalTo(ds2FailureStore1.getIndex().getName()));
            assertThat(item.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
        }
    }

    /**
     * If a bulk operation begins and the cluster is experiencing a non-retryable block, the bulk operation should fail
     */
    public void testClusterBlockedFailsBulk() {
        NodeClient client = getNodeClient(assertNoClientInteraction());

        // Not retryable
        ClusterState state = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK).build())
            .build();

        // Make sure we don't wait at all
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(state);
        when(observer.isTimedOut()).thenReturn(false);
        doThrow(new AssertionError("Should not wait")).when(observer).waitForNextChange(any());

        assertThat(
            safeAwaitFailure(BulkResponse.class, l -> newBulkOperation(client, new BulkRequest(), state, observer, l).run()),
            instanceOf(ClusterBlockException.class)
        );
    }

    /**
     * If a bulk operation times out while waiting for cluster blocks to be cleared, it should fail the request.
     */
    public void testTimeoutOnRetryableClusterBlockedFailsBulk() {
        NodeClient client = getNodeClient(assertNoClientInteraction());

        // Retryable
        final ClusterState state = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build())
            .build();

        // Always return cluster state, first observation: return same cluster state, second observation: time out, ensure no further wait
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(state);
        when(observer.isTimedOut()).thenReturn(false, true);
        doAnswer((i) -> {
            // Returning same state or timing out will result in one more attempt.
            if (randomBoolean()) {
                i.getArgument(0, ClusterStateObserver.Listener.class).onNewClusterState(state);
            } else {
                i.getArgument(0, ClusterStateObserver.Listener.class).onTimeout(null);
            }
            return null;
        }).doThrow(new AssertionError("Should not wait")).when(observer).waitForNextChange(any());

        assertThat(
            safeAwaitFailure(BulkResponse.class, l -> newBulkOperation(client, new BulkRequest(), state, observer, l).run()),
            instanceOf(ClusterBlockException.class)
        );

        verify(observer, times(2)).isTimedOut();
        verify(observer, times(1)).waitForNextChange(any());
    }

    /**
     * If the cluster service closes while a bulk operation is waiting for cluster blocks to be cleared, it should fail the request.
     */
    public void testNodeClosedOnRetryableClusterBlockedFailsBulk() {
        NodeClient client = getNodeClient(assertNoClientInteraction());

        // Retryable
        final ClusterState state = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build())
            .build();

        // Always return cluster state, first observation: signal cluster service closed, ensure no further wait
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(state);
        when(observer.isTimedOut()).thenReturn(false);
        doAnswer((i) -> {
            i.getArgument(0, ClusterStateObserver.Listener.class).onClusterServiceClose();
            return null;
        }).doThrow(new AssertionError("Should not wait")).when(observer).waitForNextChange(any());

        assertThat(
            safeAwaitFailure(BulkResponse.class, l -> newBulkOperation(client, new BulkRequest(), state, observer, l).run()),
            instanceOf(NodeClosedException.class)
        );
        verify(observer, times(1)).isTimedOut();
        verify(observer, times(1)).waitForNextChange(any());
    }

    /**
     * A bulk operation to an index should succeed if all of its shard level requests succeed
     */
    public void testBulkToIndex() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(indexName).id("1").source(Map.of("key", "val")));
        bulkRequest.add(new IndexRequest(indexName).id("3").source(Map.of("key", "val")));

        NodeClient client = getNodeClient(acceptAllShardWrites());

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(false));
    }

    /**
     * A bulk operation to an index should partially succeed if only some of its shard level requests fail
     */
    public void testBulkToIndexFailingEntireShard() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(indexName).id("1").source(Map.of("key", "val")));
        bulkRequest.add(new IndexRequest(indexName).id("3").source(Map.of("key", "val")));

        NodeClient client = getNodeClient(
            shardSpecificResponse(Map.of(new ShardId(indexMetadata.getIndex(), 0), failWithException(() -> new MapperException("test"))))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find failed item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("test")));
    }

    /**
     * A bulk operation to a data stream should succeed if all of its shard level requests succeed
     */
    public void testBulkToDataStream() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(dataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(dataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(acceptAllShardWrites());

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(false));
    }

    /**
     * A bulk operation to a data stream should partially succeed if only some of its shard level requests fail
     */
    public void testBulkToDataStreamFailingEntireShard() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(dataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(dataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(
            shardSpecificResponse(Map.of(new ShardId(ds1BackingIndex2.getIndex(), 0), failWithException(() -> new MapperException("test"))))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find failed item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("test")));
    }

    /**
     * A bulk operation to a data stream with a failure store enabled should redirect any shard level failures to the failure store.
     */
    public void testFailingEntireShardRedirectsToFailureStore() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(
            shardSpecificResponse(Map.of(new ShardId(ds2BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("test"))))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(false));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(item -> item.getIndex().equals(ds2FailureStore1.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem, is(notNullValue()));
        // Ensure the status in the successful response gets through
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    /**
     * A bulk operation to a data stream with a failure store enabled should redirect any documents that fail at a shard level to the
     * failure store.
     */
    public void testFailingDocumentRedirectsToFailureStore() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> new MapperException("test")))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(false));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(item -> item.getIndex().equals(ds2FailureStore1.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getIndex(), is(notNullValue()));
        // Ensure the status in the successful response gets through
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    /**
     * A bulk operation to a data stream with a failure store enabled should NOT redirect any documents that fail at a shard level to the
     * failure store if the failure store node feature is not on every node in the cluster
     */
    public void testFailingDocumentIgnoredByFailureStoreWhenFeatureIsDisabled() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> new MapperException("test")))
        );

        BulkResponse bulkItemResponses = safeAwait(
            l -> newBulkOperation(
                clusterState,
                client,
                bulkRequest,
                new AtomicArray<>(bulkRequest.numberOfActions()),
                mockObserver(clusterState),
                l,
                new FailureStoreDocumentConverter(),
                DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
                false
            ).run()
        );
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("test")));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN));
    }

    public static final class BulkOperation429Exception extends ElasticsearchException {
        public BulkOperation429Exception(String msg) {
            super(msg);
        }

        @Override
        public RestStatus status() {
            return RestStatus.TOO_MANY_REQUESTS;
        }
    }

    /**
     * A bulk operation to a data stream with a failure store enabled should NOT redirect any documents that fail at a shard level to the
     * failure store if the exception thrown is of an invalid type (backpressure, version conflict, etc.)
     */
    public void testFailingDocumentIgnoredByFailureStoreWhenInvalidException() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        final Exception expectedException = randomFrom(
            new VersionConflictEngineException(new ShardId(ds2BackingIndex1.getIndex(), 0), "3", "test"),
            new EsRejectedExecutionException("test"),
            new CircuitBreakingException("test", randomFrom(CircuitBreaker.Durability.values())),
            new ClusterBlockException(Set.of(NoMasterBlockService.NO_MASTER_BLOCK_WRITES)),
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)),
            new BulkOperation429Exception("test")
        );

        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> expectedException))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find failed item"));
        assertThat(failedItem.getFailure().getCause(), is(equalTo(expectedException)));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN));
    }

    /**
     * Non-retryable cluster blocks such as an index write block are a permanent condition of the target index and not backpressure, so
     * the affected documents must be redirected to the failure store. This also holds when the exception mixes a permanent block with a
     * backpressure block, because retrying cannot succeed while the permanent block remains.
     */
    public void testFailingDocumentRedirectsToFailureStoreOnNonRetryableClusterBlock() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        final ClusterBlockException blockException = randomFrom(
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK)),
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_BLOCK)),
            new ClusterBlockException(Set.of(MetadataIndexStateService.INDEX_CLOSED_BLOCK)),
            new ClusterBlockException(Set.of(MetadataIndexStateService.createIndexClosingBlock())),
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK, IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)),
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_WRITE_BLOCK, NoMasterBlockService.NO_MASTER_BLOCK_WRITES))
        );

        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> blockException))
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(false));
        BulkItemResponse redirectedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(item -> item.getIndex().equals(ds2FailureStore1.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(redirectedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    public void testFailingDocumentRedirectsToFailureStoreWhenEnabledByClusterSetting() {
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(fsBySettingsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE)
        );

        NodeClient client = getNodeClient(
            thatFailsDocuments(
                Map.of(new IndexAndId(ds4BackingIndex1.getIndex().getName(), "1"), () -> new MapperException("mapping go boom"))
            )
        );
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings = DataStreamFailureStoreSettings.create(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder()
                    .put(DataStreamFailureStoreSettings.DATA_STREAM_FAILURE_STORED_ENABLED_SETTING.getKey(), fsBySettingsDataStreamName)
                    .build()
            )
        );

        // Without the cluster setting, this bulk request should fail:
        BulkResponse bulkItemResponsesWithoutClusterSetting = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponsesWithoutClusterSetting.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponsesWithoutClusterSetting.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("mapping go boom")));

        // With a cluster setting to enable the failure store for this data stream, the same request should be redirected:
        BulkResponse bulkItemResponsesUsingClusterSetting = safeAwait(
            l -> newBulkOperation(
                clusterState,
                client,
                bulkRequest,
                new AtomicArray<>(bulkRequest.numberOfActions()),
                mockObserver(clusterState),
                l,
                new FailureStoreDocumentConverter(),
                dataStreamFailureStoreSettings,
                true
            ).run()
        );
        assertThat(bulkItemResponsesUsingClusterSetting.hasFailures(), is(false));
        BulkItemResponse redirectedItem = Arrays.stream(bulkItemResponsesUsingClusterSetting.getItems())
            .filter(item -> item.getIndex().equals(ds4FailureStore1.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(redirectedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    /**
     * Failure stores are not replicated by CCR, so a failing document written to a follower data stream must not be redirected, even if
     * the failure store is enabled and the stream has no failure indices. The bulk must complete with the original failure.
     */
    public void testFailingDocumentOnReplicatedDataStreamWithFailureStoreEnabledCompletesBulk() {
        String followerName = "follower-data-stream";
        IndexMetadata backingIndex = DataStreamTestHelper.createBackingIndex(followerName, 1, millis).numberOfShards(1).build();
        DataStream followerStream = DataStream.builder(followerName, List.of(backingIndex.getIndex()))
            .setGeneration(1)
            .setReplicated(true)
            .setDataStreamOptions(DataStreamOptions.FAILURE_STORE_ENABLED)
            .build();
        ClusterState followerState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .indices(Map.of(backingIndex.getIndex().getName(), backingIndex))
                    .dataStreams(Map.of(followerName, followerStream), Map.of())
                    .build()
            )
            .build();

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(followerName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(backingIndex.getIndex().getName(), "1"), () -> new MapperException("mapping go boom")))
        );

        BulkResponse response = safeAwait(l -> newBulkOperation(client, bulkRequest, followerState, mockObserver(followerState), l).run());

        assertThat(response.hasFailures(), is(true));
        BulkItemResponse failedItem = response.getItems()[0];
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.NOT_ENABLED));
    }

    /**
     * If a redirected document cannot be resolved to a failure index, the item must fail instead of leaving the bulk incomplete.
     */
    public void testRedirectToFailureStoreWithoutFailureIndicesFailsItem() {
        String streamName = "no-failure-indices-data-stream";
        IndexMetadata backingIndex = DataStreamTestHelper.createBackingIndex(streamName, 1, millis).numberOfShards(1).build();
        DataStream stream = DataStream.builder(streamName, List.of(backingIndex.getIndex()))
            .setGeneration(1)
            .setDataStreamOptions(DataStreamOptions.FAILURE_STORE_ENABLED)
            .build();
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .indices(Map.of(backingIndex.getIndex().getName(), backingIndex))
                    .dataStreams(Map.of(streamName, stream), Map.of())
                    .build()
            )
            .build();

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(streamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(backingIndex.getIndex().getName(), "1"), () -> new MapperException("mapping go boom")))
        );

        BulkResponse response = safeAwait(l -> newBulkOperation(client, bulkRequest, state, mockObserver(state), l).run());

        assertThat(response.hasFailures(), is(true));
        BulkItemResponse failedItem = response.getItems()[0];
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
    }

    /**
     * A bulk operation to a data stream with a failure store enabled may still partially fail if the redirected documents experience
     * a shard-level failure while writing to the failure store indices.
     */
    public void testFailureStoreShardFailureRejectsDocument() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // Mock client that rejects all shard requests on the first shard in the backing index, and all requests to the only shard of
        // the failure store index.
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(
                    new ShardId(ds2BackingIndex1.getIndex(), 0),
                    failWithException(() -> new MapperException("root cause")),
                    new ShardId(ds2FailureStore1.getIndex(), 0),
                    failWithException(() -> new MapperException("failure store test failure"))
                )
            )
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("root cause")));
        assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
        assertThat(failedItem.getFailure().getFailureStoreCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getFailureStoreCause().getMessage(), is(equalTo("failure store test failure")));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
    }

    /**
     * When a whole shard bulk fails, every item shares the same cause. Each item's failure store failure must be recorded on that item
     * alone rather than on the shared cause, otherwise the response grows quadratically with the number of items.
     */
    public void testFailureStoreFailuresAreNotAddedToSharedShardFailure() throws Exception {
        int itemCount = between(2, 20);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < itemCount; i++) {
            bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        }
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(
                    new ShardId(ds2BackingIndex1.getIndex(), 0),
                    failWithException(() -> new MapperException("root cause")),
                    new ShardId(ds2FailureStore1.getIndex(), 0),
                    failWithException(() -> new MapperException("failure store test failure"))
                )
            )
        );

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());
        BulkItemResponse[] items = bulkItemResponses.getItems();
        assertThat(items.length, equalTo(itemCount));
        Exception sharedCause = items[0].getFailure().getCause();
        for (BulkItemResponse item : items) {
            assertThat(item.getFailure().getCause(), is(sameInstance(sharedCause)));
            assertThat(item.getFailure().getFailureStoreCause().getMessage(), is(equalTo("failure store test failure")));
            assertThat(item.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
        }
        assertThat(sharedCause.getSuppressed(), emptyArray());
    }

    /**
     * {@link NodeClient#executeAndReturnTask} throws rather than notifying the listener when it cannot start a shard request at all, so the
     * ref acquired for that request is never released. On the redirect round the throw escapes into a
     * {@link org.elasticsearch.action.support.RefCountingRunnable} delegate, which logs and swallows it once assertions are disabled,
     * leaving the bulk operation to hang and its task registered forever.
     */
    public void testShardRequestDispatchFailureDuringRedirectCompletesBulk() throws Exception {
        // Requests that go to two separate shards, the second of which is redirected to the failure store
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // The three failures NodeClient#executeLocally documents as escaping instead of reaching the listener
        RuntimeException dispatchFailure = randomFrom(
            new TaskCancelledException("parent task was cancelled [request timed out after [2m]]"),
            new IllegalArgumentException("Request exceeded the maximum size of task headers [16kb]"),
            new IllegalStateException("failed to find action [indices:data/write/bulk[s]] to execute")
        );
        BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> onBackingIndexWrite = thatFailsDocuments(
            Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> new MapperException("root cause"))
        );
        NodeClient client = new NoOpNodeClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            public <Request extends ActionRequest, Response extends ActionResponse> Task executeAndReturnTask(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (TransportShardBulkAction.TYPE.equals(action) == false) {
                    fail("Unexpected client call to " + action.name());
                }
                BulkShardRequest shardRequest = (BulkShardRequest) request;
                if (shardRequest.shardId().getIndex().equals(ds2FailureStore1.getIndex())) {
                    throw dispatchFailure;
                }
                onBackingIndexWrite.accept(shardRequest, ActionListener.notifyOnce((ActionListener<BulkShardResponse>) listener));
                return null;
            }

            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                try {
                    executeAndReturnTask(action, request, listener);
                } catch (TaskCancelledException | IllegalArgumentException | IllegalStateException e) {
                    listener.onFailure(e);
                }
            }
        };

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, l).run());

        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("root cause")));
        assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
        assertThat(failedItem.getFailure().getFailureStoreCause(), is(sameInstance(dispatchFailure)));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
    }

    /**
     * A document that fails at the shard level will be converted into a failure document if an applicable failure store is present.
     * In the unlikely case that the failure document cannot be created, the document will not be redirected to the failure store and
     * instead will simply report its original failure in the response, with the conversion failure present as its failure store cause.
     */
    public void testFailedDocumentCanNotBeConvertedFails() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        NodeClient client = getNodeClient(
            thatFailsDocuments(Map.of(new IndexAndId(ds2BackingIndex1.getIndex().getName(), "3"), () -> new MapperException("root cause")))
        );
        // Testing that we handle exceptions including IOExceptions and other exceptions:
        List<Exception> transformFailures = List.of(
            new IOException("Could not serialize json"),
            new XContentParseException("[1:337] Duplicate field 'foo'")
        );
        for (Exception transformFailure : transformFailures) {
            // Mock a failure store document converter that always fails
            FailureStoreDocumentConverter mockConverter = mock(FailureStoreDocumentConverter.class);
            when(mockConverter.transformFailedRequest(any(), any(), any(), any())).thenThrow(transformFailure);

            BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, mockConverter, l).run());

            assertThat(bulkItemResponses.hasFailures(), is(true));
            BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
                .filter(BulkItemResponse::isFailed)
                .findFirst()
                .orElseThrow(() -> new AssertionError("Could not find redirected item"));
            assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
            assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("root cause")));
            assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
            assertThat(failedItem.getFailure().getFailureStoreCause(), is(instanceOf(transformFailure.getClass())));
            assertThat(failedItem.getFailure().getFailureStoreCause().getMessage(), is(equalTo(transformFailure.getMessage())));
            assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
        }
    }

    /**
     * A bulk operation to a data stream with a failure store enabled could still succeed if the cluster is experiencing a
     * retryable block when the redirected documents would be sent to the shard-level action. If the cluster state observer
     * returns an unblocked cluster, the redirection of failure documents should proceed and not return early.
     */
    public void testRetryableBlockAcceptsFailureStoreDocument() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // We want to make sure that going async during the write operation won't cause correctness
        // issues, so use a real executor for the test
        ExecutorService writeExecutor = threadPool.executor(ThreadPool.Names.WRITE);

        // Create a pair of countdown latches to synchronize our test code and the write operation we're testing:
        // One to notify the test that the write operation has been reached, and one for the test to signal that
        // the write operation should proceed
        CountDownLatch readyToPerformFailureStoreWrite = new CountDownLatch(1);
        CountDownLatch beginFailureStoreWrite = new CountDownLatch(1);

        // A mock client that:
        // 1) Rejects an entire shard level request for the backing index and
        // 2) When the followup write is submitted for the failure store, will go async and wait until the above latch is counted down
        // before accepting the request.
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(
                    new ShardId(ds2BackingIndex1.getIndex(), 0),
                    failWithException(() -> new MapperException("root cause")),
                    new ShardId(ds2FailureStore1.getIndex(), 0),
                    goAsyncAndWait(writeExecutor, readyToPerformFailureStoreWrite, beginFailureStoreWrite, acceptAllShardWrites())
                )
            )
        );

        // Create a new cluster state that has a retryable cluster block on it
        ClusterState blockedState = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build())
            .build();

        // Cluster state observer logic:
        // First time we will return the normal cluster state (before normal writes) which skips any further interactions,
        // Second time we will return a blocked cluster state (before the redirects) causing us to start observing the cluster
        // Then, when waiting for next state change, we will emulate the observer receiving an unblocked state to continue the processing
        // Finally, third time we will return the normal cluster state again since the cluster will be "unblocked" after waiting
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(clusterState).thenReturn(blockedState).thenReturn(clusterState);
        when(observer.isTimedOut()).thenReturn(false);
        doAnswer(invocation -> {
            ClusterStateObserver.Listener l = invocation.getArgument(0);
            l.onNewClusterState(clusterState);
            return null;
        }).when(observer).waitForNextChange(any());

        final SubscribableListener<BulkResponse> responseListener = SubscribableListener.newForked(
            l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run()
        );

        // The operation will attempt to write the documents in the request, receive a failure, wait for a stable cluster state, and then
        // redirect the failed documents to the failure store. Wait for that failure store write to start:
        if (readyToPerformFailureStoreWrite.await(30, TimeUnit.SECONDS) == false) {
            // we're going to fail the test, but be a good citizen and unblock the other thread first
            beginFailureStoreWrite.countDown();
            fail("timed out waiting for failure store write operation to begin");
        }

        // Check to make sure there is no response yet
        if (responseListener.isDone()) {
            // we're going to fail the test, but be a good citizen and unblock the other thread first
            beginFailureStoreWrite.countDown();
            fail("bulk operation completed prematurely");
        }

        // Operation is still correctly in flight. Allow the write operation to continue
        beginFailureStoreWrite.countDown();

        // Await final result and verify
        BulkResponse bulkItemResponses = safeAwait(responseListener);
        assertThat(bulkItemResponses.hasFailures(), is(false));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(item -> item.getIndex().equals(ds2FailureStore1.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem, is(notNullValue()));
        // Ensure the status in the successful response gets through
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));

        verify(observer, times(1)).isTimedOut();
        verify(observer, times(1)).waitForNextChange(any());
    }

    /**
     * A bulk operation to a data stream with a failure store enabled may still partially fail if the cluster is experiencing a
     * non-retryable block when the redirected documents would be sent to the shard-level action.
     */
    public void testBlockedClusterRejectsFailureStoreDocument() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // Mock client that rejects all shard requests on the first shard in the backing index, and all requests to the only shard of
        // the failure store index.
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(new ShardId(ds2BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("root cause")))
            )
        );

        // Create a new cluster state that has a non-retryable cluster block on it
        ClusterState blockedState = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(IndexMetadata.INDEX_READ_ONLY_BLOCK).build())
            .build();

        // First time we will return the normal cluster state (before normal writes) which skips any further interactions,
        // Second time we will return a blocked cluster state (before the redirects) causing us to start observing the cluster
        // Finally, we will simulate the observer timing out causing the redirects to fail.
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(clusterState).thenReturn(blockedState);
        when(observer.isTimedOut()).thenReturn(false);
        doThrow(new AssertionError("Should not wait on non retryable block")).when(observer).waitForNextChange(any());

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("root cause")));
        assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
        assertThat(failedItem.getFailure().getFailureStoreCause(), is(instanceOf(ClusterBlockException.class)));
        assertThat(
            failedItem.getFailure().getFailureStoreCause().getMessage(),
            is(equalTo("blocked by: [FORBIDDEN/5/index read-only (api)];"))
        );
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));

        verify(observer, times(0)).isTimedOut();
        verify(observer, times(0)).waitForNextChange(any());
    }

    /**
     * A bulk operation to a data stream with a failure store enabled may still partially fail if the cluster times out while waiting for a
     * retryable block to clear when the redirected documents would be sent to the shard-level action.
     */
    public void testOperationTimeoutRejectsFailureStoreDocument() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // Mock client that rejects all shard requests on the first shard in the backing index, and all requests to the only shard of
        // the failure store index.
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(new ShardId(ds2BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("root cause")))
            )
        );

        // Create a new cluster state that has a retryable cluster block on it
        ClusterState blockedState = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build())
            .build();

        // First time we will return the normal cluster state (before normal writes) which skips any further interactions,
        // Second time we will return a blocked cluster state (before the redirects) causing us to start observing the cluster
        // Finally, we will simulate the observer timing out causing the redirects to fail.
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(clusterState).thenReturn(blockedState);
        when(observer.isTimedOut()).thenReturn(false, true);
        doAnswer((i) -> {
            // Returning same state or timing out will result in one more attempt.
            if (randomBoolean()) {
                i.getArgument(0, ClusterStateObserver.Listener.class).onNewClusterState(blockedState);
            } else {
                i.getArgument(0, ClusterStateObserver.Listener.class).onTimeout(null);
            }
            return null;
        }).doThrow(new AssertionError("Should not wait any longer")).when(observer).waitForNextChange(any());

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run());
        assertThat(bulkItemResponses.hasFailures(), is(true));
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("root cause")));
        assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
        assertThat(failedItem.getFailure().getFailureStoreCause(), is(instanceOf(ClusterBlockException.class)));
        assertThat(
            failedItem.getFailure().getFailureStoreCause().getMessage(),
            is(equalTo("blocked by: [SERVICE_UNAVAILABLE/2/no master];"))
        );
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));

        verify(observer, times(2)).isTimedOut();
        verify(observer, times(1)).waitForNextChange(any());
    }

    /**
     * A bulk operation to a data stream with a failure store enabled may completely fail if the cluster service closes out while waiting
     * for a retryable block to clear when the redirected documents would be sent to the shard-level action.
     */
    public void testNodeClosureRejectsFailureStoreDocument() {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));
        bulkRequest.add(new IndexRequest(fsDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE));

        // Mock client that rejects all shard requests on the first shard in the backing index, and all requests to the only shard of
        // the failure store index.
        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(new ShardId(ds2BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("root cause")))
            )
        );

        // Create a new cluster state that has a retryable cluster block on it
        ClusterState blockedState = ClusterState.builder(clusterState)
            .blocks(ClusterBlocks.builder().addGlobalBlock(NoMasterBlockService.NO_MASTER_BLOCK_WRITES).build())
            .build();

        // First time we will return the normal cluster state (before normal writes) which skips any further interactions,
        // Second time we will return a blocked cluster state (before the redirects) causing us to start observing the cluster
        // Finally, we will simulate the node closing causing the redirects to fail.
        ClusterStateObserver observer = mock(ClusterStateObserver.class);
        when(observer.setAndGetObservedState()).thenReturn(clusterState).thenReturn(blockedState);
        when(observer.isTimedOut()).thenReturn(false, true);
        doAnswer((i) -> {
            i.getArgument(0, ClusterStateObserver.Listener.class).onClusterServiceClose();
            return null;
        }).doThrow(new AssertionError("Should not wait any longer")).when(observer).waitForNextChange(any());

        assertThat(
            safeAwaitFailure(BulkResponse.class, l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run()),
            instanceOf(NodeClosedException.class)
        );

        verify(observer, times(1)).isTimedOut();
        verify(observer, times(1)).waitForNextChange(any());
    }

    /**
     * When a bulk operation needs to redirect some documents that failed on the shard level, and that failure store is marked for lazy
     * rollover, it first needs to roll over the failure store and then redirect the failure to the <i>new</i> failure index.
     */
    public void testLazilyRollingOverFailureStore() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(fsRolloverDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE)
        );
        bulkRequest.add(
            new IndexRequest(fsRolloverDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE)
        );

        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(new ShardId(ds3BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("test")))
            ),
            (rolloverRequest, actionListener) -> actionListener.onResponse(
                new RolloverResponse(
                    ds3FailureStore1.getIndex().getName(),
                    ds3FailureStore2.getIndex().getName(),
                    Map.of(),
                    false,
                    true,
                    true,
                    true,
                    false
                )
            )
        );

        DataStream rolledOverDataStream = dataStream3.copy()
            .setFailureIndices(
                dataStream3.getFailureComponent()
                    .copy()
                    .setIndices(List.of(ds3FailureStore1.getIndex(), ds3FailureStore2.getIndex()))
                    .build()
            )
            .build();
        ProjectMetadata metadata = ProjectMetadata.builder(clusterState.metadata().getProject(projectId))
            .indices(Map.of(ds3FailureStore2.getIndex().getName(), ds3FailureStore2))
            .put(rolledOverDataStream)
            .build();
        ClusterState rolledOverState = ClusterState.builder(clusterState).putProjectMetadata(metadata).build();
        ClusterStateObserver observer = mockObserver(clusterState, clusterState, rolledOverState);

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run());
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(item -> item.getIndex().equals(ds3FailureStore2.getIndex().getName()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem, is(notNullValue()));
        // Ensure the status in the successful response gets through
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
    }

    /**
     * When a bulk operation faces a failure while trying to roll over a failure store that was marked for lazy rollover, the exception
     * should be added to the list of suppressed causes in the <code>BulkItemResponse</code>.
     */
    public void testFailureWhileRollingOverFailureStore() throws Exception {
        // Requests that go to two separate shards
        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(fsRolloverDataStreamName).id("1").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE)
        );
        bulkRequest.add(
            new IndexRequest(fsRolloverDataStreamName).id("3").source(Map.of("key", "val")).opType(DocWriteRequest.OpType.CREATE)
        );

        NodeClient client = getNodeClient(
            shardSpecificResponse(
                Map.of(new ShardId(ds3BackingIndex1.getIndex(), 0), failWithException(() -> new MapperException("test")))
            ),
            ((rolloverRequest, actionListener) -> actionListener.onFailure(new Exception("rollover failed")))
        );

        DataStream rolledOverDataStream = dataStream3.copy()
            .setFailureIndices(
                dataStream3.getFailureComponent()
                    .copy()
                    .setIndices(List.of(ds3FailureStore1.getIndex(), ds3FailureStore2.getIndex()))
                    .build()
            )
            .build();
        ProjectMetadata metadata = ProjectMetadata.builder(clusterState.metadata().getProject(projectId))
            .indices(Map.of(ds3FailureStore2.getIndex().getName(), ds3FailureStore2))
            .put(rolledOverDataStream)
            .build();
        ClusterState rolledOverState = ClusterState.builder(clusterState).putProjectMetadata(metadata).build();
        ClusterStateObserver observer = mockObserver(clusterState, clusterState, rolledOverState);

        BulkResponse bulkItemResponses = safeAwait(l -> newBulkOperation(client, bulkRequest, clusterState, observer, l).run());
        BulkItemResponse failedItem = Arrays.stream(bulkItemResponses.getItems())
            .filter(BulkItemResponse::isFailed)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Could not find redirected item"));
        assertThat(failedItem.getFailure().getCause(), is(instanceOf(MapperException.class)));
        assertThat(failedItem.getFailure().getCause().getMessage(), is(equalTo("test")));
        assertThat(failedItem.getFailure().getCause().getSuppressed(), emptyArray());
        assertThat(failedItem.getFailure().getFailureStoreCause(), is(instanceOf(Exception.class)));
        assertThat(failedItem.getFailure().getFailureStoreCause().getMessage(), is(equalTo("rollover failed")));
        assertThat(failedItem.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.FAILED));
    }

    /**
     * Throws an assertion error with the given message if the client operation executes
     */
    private static BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> assertNoClientInteraction() {
        return (r, l) -> fail("Should not have executed shard action on blocked cluster");
    }

    /** What the mock shard action does with a shard request. */
    private enum ShardOutcome {
        ACCEPT,
        FAIL,
        SHORT_CIRCUIT
    }

    /** One batch bulk: its batch mode, target, size, the outcome of each write shard, and the longest {@code message} value. */
    private record BatchScenario(
        boolean providedBatch,
        String target,
        int docCount,
        Map<ShardId, ShardOutcome> outcomes,
        int maxMessageLength
    ) {}

    /** How a batch bulk completed, and which shards received a batch. */
    private record BatchResult(BulkResponse response, Exception failure, Set<ShardId> batchShards) {}

    /** A scenario with random documents whose ids route to both write shards of {@code target}. */
    private BatchScenario batchScenario(boolean providedBatch, String target, ShardOutcome shard0, ShardOutcome shard1) {
        IndexMetadata writeIndex = batchWriteIndex(target);
        int docCount = randomIntBetween(10, 40);
        IndexRouting routing = IndexRouting.fromIndexMetadata(writeIndex);
        Set<Integer> routedShards = new HashSet<>();
        for (int i = 0; i < docCount; i++) {
            routedShards.add(routing.indexShard(new IndexRequest(target).id(Integer.toString(i))));
        }
        assertThat("documents route to both shards", routedShards, equalTo(Set.of(0, 1)));
        return new BatchScenario(
            providedBatch,
            target,
            docCount,
            Map.of(new ShardId(writeIndex.getIndex(), 0), shard0, new ShardId(writeIndex.getIndex(), 1), shard1),
            randomFrom(64, PageCacheRecycler.BYTE_PAGE_SIZE)
        );
    }

    /**
     * Runs the scenario's bulk against shards that behave as its outcomes say, and checks that the listener completes once, the bulk
     * took batch pages and released all of them, and every dispatched write shard received a batch. Each sent batch counts once as
     * coordinating bytes, short-circuited batches count too, and the count is back to 0 once the bulk completes.
     */
    private BatchResult runBatchBulk(BatchScenario scenario, ClusterState state) throws IOException {
        return runBatchBulk(scenario, state, batchIndexingSetting(true));
    }

    /** As {@link #runBatchBulk(BatchScenario, ClusterState)}, with the {@code indices.batch_indexing} setting as given. */
    private BatchResult runBatchBulk(BatchScenario scenario, ClusterState state, BatchIndexingEnabled batchIndexingEnabled)
        throws IOException {
        BulkRequest bulkRequest = scenario.providedBatch() ? providedBatchRequest(scenario) : xContentBatchRequest(scenario);
        Map<ShardId, Exception> shortCircuited = new HashMap<>();
        scenario.outcomes().forEach((shardId, outcome) -> {
            if (outcome == ShardOutcome.SHORT_CIRCUIT) {
                shortCircuited.put(shardId, new MapperException("short-circuited " + shardId));
            }
        });
        bulkRequest.incrementalState(new BulkRequest.IncrementalState(shortCircuited, false));
        Set<ShardId> batchShards = ConcurrentCollections.newConcurrentSet();
        long totalCoordinatingBytesBefore = indexingPressure.stats().getTotalCoordinatingBytes();
        long totalCoordinatingRequestsBefore = indexingPressure.stats().getTotalCoordinatingRequests();
        AtomicLong sentBatchBytes = new AtomicLong();
        NodeClient client = getNodeClient((request, listener) -> {
            if (request.getBulkShardBatch() != null) {
                batchShards.add(request.shardId());
                sentBatchBytes.addAndGet(request.getBulkShardBatch().getBatch().ramBytesUsed());
            }
            if (scenario.outcomes().get(request.shardId()) == ShardOutcome.FAIL) {
                listener.onFailure(new MapperException("failed " + request.shardId()));
            } else {
                acceptAllShardWrites().accept(request, listener);
            }
        });

        AtomicInteger completions = new AtomicInteger();
        AtomicReference<BulkResponse> response = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);
        newBatchBulkOperation(state, client, bulkRequest, batchIndexingEnabled, ActionListener.runAfter(ActionListener.wrap(r -> {
            completions.incrementAndGet();
            response.set(r);
        }, e -> {
            completions.incrementAndGet();
            failure.set(e);
        }), completed::countDown)).run();

        safeAwait(completed);
        assertThat(scenario.toString(), completions.get(), equalTo(1));
        assertThat(scenario + " took no batch pages", obtainedBatchPages.get(), greaterThan(0));
        assertThat(scenario + " still holds batch pages", recycler.activePageCount(), equalTo(0));
        IndexingPressureStats pressure = indexingPressure.stats();
        long chargedBytes = pressure.getTotalCoordinatingBytes() - totalCoordinatingBytesBefore;
        if (shortCircuited.isEmpty()) {
            assertThat(scenario + " counted other bytes than the sent batches", chargedBytes, equalTo(sentBatchBytes.get()));
        } else {
            assertThat(scenario + " did not count the short-circuited batches", chargedBytes, greaterThan(sentBatchBytes.get()));
        }
        assertThat(scenario + " still counts batch bytes", pressure.getCurrentCoordinatingBytes(), equalTo(0L));
        assertThat(
            scenario + " counted batches as coordinating requests",
            pressure.getTotalCoordinatingRequests(),
            equalTo(totalCoordinatingRequestsBefore)
        );
        return new BatchResult(response.get(), failure.get(), batchShards);
    }

    /** The write shards that the scenario lets the bulk dispatch to. */
    private static Set<ShardId> dispatchedShards(BatchScenario scenario) {
        return scenario.outcomes()
            .entrySet()
            .stream()
            .filter(e -> e.getValue() != ShardOutcome.SHORT_CIRCUIT)
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    }

    /** The index that receives writes for {@code target}. */
    private IndexMetadata batchWriteIndex(String target) {
        return target.equals(indexName) ? indexMetadata : ds2BackingIndex1;
    }

    /**
     * JSON sources for the scenario: a shared {@code message} column that spans several pages when {@code maxMessageLength} is a page,
     * and a random nested payload that adds sparse columns.
     */
    private static List<BytesReference> batchDocs(BatchScenario scenario) throws IOException {
        List<BytesReference> docs = new ArrayList<>(scenario.docCount());
        for (int i = 0; i < scenario.docCount(); i++) {
            BytesReference payload = RandomObjects.randomSource(random(), XContentType.JSON);
            try (XContentBuilder builder = JsonXContent.contentBuilder()) {
                builder.startObject();
                builder.field("message", randomAlphaOfLength(randomIntBetween(0, scenario.maxMessageLength())));
                builder.rawField("payload", payload.streamInput(), XContentType.JSON);
                builder.endObject();
                docs.add(BytesReference.bytes(builder));
            }
        }
        return docs;
    }

    /** A bulk of inline JSON documents, which the coordinating node encodes into batches. */
    private static BulkRequest xContentBatchRequest(BatchScenario scenario) throws IOException {
        List<BytesReference> docs = batchDocs(scenario);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < scenario.docCount(); i++) {
            bulkRequest.add(
                new IndexRequest(scenario.target()).id(Integer.toString(i))
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(docs.get(i), XContentType.JSON)
            );
        }
        return bulkRequest;
    }

    /** A bulk whose items reference rows of a pre-built batch on the test recycler. */
    private BulkRequest providedBatchRequest(BatchScenario scenario) throws IOException {
        List<BytesReference> docs = batchDocs(scenario);
        EscfBatch batch;
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (BytesReference doc : docs) {
                encoder.parseToScratch(doc, XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < scenario.docCount(); i++) {
            IndexRequest request = new IndexRequest(scenario.target()).id(Integer.toString(i)).opType(DocWriteRequest.OpType.CREATE);
            request.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(request);
        }
        bulkRequest.setPreBuiltBatches(Map.of(scenario.target(), batch));
        return bulkRequest;
    }

    /** Checks each item against its shard's outcome: indexed, redirected to the failure store, or failed. */
    private void assertExpectedBatchItems(BatchScenario scenario, BulkResponse response) {
        IndexMetadata writeIndex = batchWriteIndex(scenario.target());
        IndexRouting routing = IndexRouting.fromIndexMetadata(writeIndex);
        assertThat(scenario.toString(), response.getItems().length, equalTo(scenario.docCount()));
        for (int i = 0; i < scenario.docCount(); i++) {
            BulkItemResponse item = response.getItems()[i];
            ShardId shardId = new ShardId(
                writeIndex.getIndex(),
                routing.indexShard(new IndexRequest(scenario.target()).id(Integer.toString(i)))
            );
            ShardOutcome outcome = scenario.outcomes().get(shardId);
            String message = scenario + " item " + i + " on " + shardId + " (" + outcome + ")";
            if (outcome == ShardOutcome.ACCEPT) {
                assertFalse(message, item.isFailed());
                assertThat(message, item.getIndex(), equalTo(writeIndex.getIndex().getName()));
            } else if (scenario.target().equals(fsDataStreamName)) {
                assertFalse(message, item.isFailed());
                assertThat(message, item.getIndex(), equalTo(ds2FailureStore1.getIndex().getName()));
                assertThat(message, item.getFailureStoreStatus(), equalTo(IndexDocFailureStoreStatus.USED));
            } else {
                assertTrue(message, item.isFailed());
            }
        }
    }

    /** A bulk operation with batch indexing enabled on a cluster state whose nodes support batch shard requests. */
    private BulkOperation newBatchBulkOperation(
        ClusterState state,
        NodeClient client,
        BulkRequest request,
        BatchIndexingEnabled batchIndexingEnabled,
        ActionListener<BulkResponse> listener
    ) {
        ClusterState batchCapableState = ClusterState.builder(state)
            .putCompatibilityVersions("node", TransportVersion.current(), Map.of())
            .build();
        return newBulkOperation(
            batchCapableState,
            client,
            request,
            new AtomicArray<>(request.numberOfActions()),
            mockObserver(batchCapableState),
            listener,
            new FailureStoreDocumentConverter(),
            DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
            true,
            batchIndexingEnabled
        );
    }

    /** The {@code indices.batch_indexing} cluster setting, turned on or off. */
    private static BatchIndexingEnabled batchIndexingSetting(boolean enabled) {
        return new BatchIndexingEnabled(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), enabled).build()
            )
        );
    }

    /**
     * Accepts all write operations from the given request object when it is encountered in the mock shard bulk action
     */
    private static BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> acceptAllShardWrites() {
        return (BulkShardRequest request, ActionListener<BulkShardResponse> listener) -> listener.onResponse(
            new BulkShardResponse(
                request.shardId(),
                Arrays.stream(request.items()).map(item -> requestToResponse(request.shardId(), item)).toArray(BulkItemResponse[]::new)
            )
        );
    }

    /**
     * When the request is received, it is marked as failed with an exception created by the supplier
     */
    private BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> failWithException(Supplier<Exception> exceptionSupplier) {
        return (BulkShardRequest request, ActionListener<BulkShardResponse> listener) -> { listener.onFailure(exceptionSupplier.get()); };
    }

    /**
     * Maps an entire shard id to a consumer when it is encountered in the mock shard bulk action
     */
    private BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> shardSpecificResponse(
        Map<ShardId, BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>>> shardsToResponders
    ) {
        return (BulkShardRequest request, ActionListener<BulkShardResponse> listener) -> {
            if (shardsToResponders.containsKey(request.shardId())) {
                shardsToResponders.get(request.shardId()).accept(request, listener);
            } else {
                acceptAllShardWrites().accept(request, listener);
            }
        };
    }

    /**
     * When the consumer is called, it goes async on the given executor. It will signal that it has reached the operation by counting down
     * the readyLatch, then wait on the provided continueLatch before executing the delegate consumer.
     */
    private BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> goAsyncAndWait(
        Executor executor,
        CountDownLatch readyLatch,
        CountDownLatch continueLatch,
        BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> delegate
    ) {
        return (final BulkShardRequest request, final ActionListener<BulkShardResponse> listener) -> {
            executor.execute(() -> {
                try {
                    readyLatch.countDown();
                    if (continueLatch.await(30, TimeUnit.SECONDS) == false) {
                        listener.onFailure(new RuntimeException("Timeout in client operation waiting for test to signal a continuation"));
                    }
                } catch (InterruptedException e) {
                    listener.onFailure(new RuntimeException(e));
                }
                delegate.accept(request, listener);
            });
        };
    }

    /**
     * Index name / id tuple
     */
    private record IndexAndId(String indexName, String id) {}

    /**
     * Maps a document to an exception to thrown when it is encountered in the mock shard bulk action
     */
    private BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> thatFailsDocuments(
        Map<IndexAndId, Supplier<Exception>> documentsToFail
    ) {
        return (BulkShardRequest request, ActionListener<BulkShardResponse> listener) -> {
            listener.onResponse(new BulkShardResponse(request.shardId(), Arrays.stream(request.items()).map(item -> {
                IndexAndId key = new IndexAndId(request.index(), item.request().id());
                if (documentsToFail.containsKey(key)) {
                    return requestToFailedResponse(item, documentsToFail.get(key).get());
                } else {
                    return requestToResponse(request.shardId(), item);
                }
            }).toArray(BulkItemResponse[]::new)));
        };
    }

    /**
     * Create a shard-level result given a bulk item
     */
    private static BulkItemResponse requestToResponse(ShardId shardId, BulkItemRequest itemRequest) {
        var failureStatus = itemRequest.request() instanceof IndexRequest ir && ir.isWriteToFailureStore()
            ? IndexDocFailureStoreStatus.USED
            : IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
        return BulkItemResponse.success(itemRequest.id(), itemRequest.request().opType(), switch (itemRequest.request().opType()) {
            case INDEX, CREATE -> new IndexResponse(shardId, itemRequest.request().id(), 1, 1, 1, true, null, failureStatus);
            case UPDATE -> new UpdateResponse(shardId, itemRequest.request().id(), 1, 1, 1, DocWriteResponse.Result.UPDATED);
            case DELETE -> new DeleteResponse(shardId, itemRequest.request().id(), 1, 1, 1, true);
        });
    }

    /**
     * Create a shard-level failure given a bulk item
     */
    private static BulkItemResponse requestToFailedResponse(BulkItemRequest itemRequest, Exception reason) {
        return BulkItemResponse.failure(
            itemRequest.id(),
            itemRequest.request().opType(),
            new BulkItemResponse.Failure(itemRequest.index(), itemRequest.request().id(), reason)
        );
    }

    /**
     * Create a client that redirects expected actions to the provided function and fails if an unexpected operation happens.
     *
     * @param onShardAction Called when TransportShardBulkAction is executed.
     * @return A node client for the test.
     */
    private NodeClient getNodeClient(BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> onShardAction) {
        return getNodeClient(onShardAction, null);
    }

    /**
     * Create a client that redirects expected actions to the provided function and fails if an unexpected operation happens.
     *
     * @param onShardAction Called when TransportShardBulkAction is executed.
     * @return A node client for the test.
     */
    private NodeClient getNodeClient(
        BiConsumer<BulkShardRequest, ActionListener<BulkShardResponse>> onShardAction,
        BiConsumer<RolloverRequest, ActionListener<RolloverResponse>> onRolloverAction
    ) {
        return new NoOpNodeClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (TransportShardBulkAction.TYPE.equals(action)) {
                    ActionListener<BulkShardResponse> notifyOnceListener = ActionListener.notifyOnce(
                        (ActionListener<BulkShardResponse>) listener
                    );
                    try {
                        onShardAction.accept((BulkShardRequest) request, notifyOnceListener);
                    } catch (Exception responseException) {
                        notifyOnceListener.onFailure(responseException);
                    }
                } else if (LazyRolloverAction.INSTANCE.equals(action)) {
                    ActionListener<RolloverResponse> notifyOnceListener = ActionListener.notifyOnce(
                        (ActionListener<RolloverResponse>) listener
                    );
                    try {
                        onRolloverAction.accept((RolloverRequest) request, notifyOnceListener);
                    } catch (Exception responseException) {
                        notifyOnceListener.onFailure(responseException);
                    }
                } else if (TransportShardBulkAction.TYPE.equals(action)) {
                    try {
                        executeAndReturnTask(action, request, listener);
                    } catch (TaskCancelledException | IllegalArgumentException | IllegalStateException e) {
                        listener.onFailure(e);
                    }
                } else {
                    fail("Unexpected client call to " + action.name());
                }
            }
        };
    }

    private BulkOperation newBulkOperation(NodeClient client, BulkRequest request, ActionListener<BulkResponse> listener) {
        return newBulkOperation(
            clusterState,
            client,
            request,
            new AtomicArray<>(request.numberOfActions()),
            mockObserver(clusterState),
            listener,
            new FailureStoreDocumentConverter()
        );
    }

    private BulkOperation newBulkOperation(
        NodeClient client,
        BulkRequest request,
        FailureStoreDocumentConverter failureStoreDocumentConverter,
        ActionListener<BulkResponse> listener
    ) {
        return newBulkOperation(
            clusterState,
            client,
            request,
            new AtomicArray<>(request.numberOfActions()),
            mockObserver(clusterState),
            listener,
            failureStoreDocumentConverter
        );
    }

    private BulkOperation newBulkOperation(
        NodeClient client,
        BulkRequest request,
        ClusterState state,
        ClusterStateObserver observer,
        ActionListener<BulkResponse> listener
    ) {
        return newBulkOperation(
            state,
            client,
            request,
            new AtomicArray<>(request.numberOfActions()),
            observer,
            listener,
            new FailureStoreDocumentConverter()
        );
    }

    private BulkOperation newBulkOperation(
        ClusterState state,
        NodeClient client,
        BulkRequest request,
        AtomicArray<BulkItemResponse> existingResponses,
        ClusterStateObserver observer,
        ActionListener<BulkResponse> listener,
        FailureStoreDocumentConverter failureStoreDocumentConverter
    ) {
        return newBulkOperation(
            state,
            client,
            request,
            existingResponses,
            observer,
            listener,
            failureStoreDocumentConverter,
            DataStreamFailureStoreSettings.create(ClusterSettings.createBuiltInClusterSettings()),
            true
        );
    }

    private BulkOperation newBulkOperation(
        ClusterState state,
        NodeClient client,
        BulkRequest request,
        AtomicArray<BulkItemResponse> existingResponses,
        ClusterStateObserver observer,
        ActionListener<BulkResponse> listener,
        FailureStoreDocumentConverter failureStoreDocumentConverter,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        boolean failureStoreNodeFeatureEnabled
    ) {
        return newBulkOperation(
            state,
            client,
            request,
            existingResponses,
            observer,
            listener,
            failureStoreDocumentConverter,
            dataStreamFailureStoreSettings,
            failureStoreNodeFeatureEnabled,
            new BatchIndexingEnabled(ClusterSettings.createBuiltInClusterSettings())
        );
    }

    private BulkOperation newBulkOperation(
        ClusterState state,
        NodeClient client,
        BulkRequest request,
        AtomicArray<BulkItemResponse> existingResponses,
        ClusterStateObserver observer,
        ActionListener<BulkResponse> listener,
        FailureStoreDocumentConverter failureStoreDocumentConverter,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        boolean failureStoreNodeFeatureEnabled,
        BatchIndexingEnabled batchIndexingEnabled
    ) {
        // Time provision
        long timeZero = TimeUnit.MILLISECONDS.toNanos(randomMillisUpToYear9999() - TimeUnit.DAYS.toMillis(1));
        long duration = TimeUnit.SECONDS.toNanos(randomLongBetween(1, 60));
        long endTime = timeZero + duration;

        // Expressions
        ThreadContext ctx = threadPool.getThreadContext();
        IndexNameExpressionResolver indexNameExpressionResolver = TestIndexNameExpressionResolver.newInstance(ctx);

        // Mocks
        final DiscoveryNode mockNode = mock(DiscoveryNode.class);
        when(mockNode.getId()).thenReturn(randomAlphaOfLength(10));
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(state);
        when(clusterService.localNode()).thenReturn(mockNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);

        return new BulkOperation(
            null,
            threadPool,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            clusterService,
            request,
            client,
            existingResponses,
            indexNameExpressionResolver,
            TestProjectResolvers.usingRequestHeader(ctx),
            () -> endTime,
            timeZero,
            listener,
            observer,
            failureStoreDocumentConverter,
            FailureStoreMetrics.NOOP,
            timeSeriesRoutingMetrics,
            dataStreamFailureStoreSettings,
            failureStoreNodeFeatureEnabled,
            batchIndexingEnabled,
            recycler,
            indexingPressure
        );
    }

    /**
     * A default mock cluster state observer that simply returns the state
     */
    private ClusterStateObserver mockObserver(ClusterState state, ClusterState... states) {
        ClusterStateObserver mockObserver = mock(ClusterStateObserver.class);
        when(mockObserver.setAndGetObservedState()).thenReturn(state, states);
        when(mockObserver.isTimedOut()).thenReturn(false);
        return mockObserver;
    }
}
