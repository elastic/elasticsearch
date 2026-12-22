/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.IndicesAdminClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndexDescriptorUtils;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksService;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.downsample.DownsampleShardIndexerStatus;
import org.elasticsearch.xpack.core.downsample.DownsampleShardPersistentTaskState;
import org.elasticsearch.xpack.core.ilm.LifecycleSettings;
import org.hamcrest.Matchers;
import org.junit.After;
import org.junit.Before;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class TransportDownsampleActionTests extends ESTestCase {

    @Mock
    private ClusterService clusterService;
    @Mock(answer = Answers.RETURNS_DEEP_STUBS)
    private Client client;
    @Mock
    private ThreadPool threadPool;
    @Mock
    private DownsampleMetrics downsampleMetrics;
    @Mock
    private PersistentTasksService persistentTaskService;
    @Mock
    private IndicesService indicesService;
    @Mock
    private MasterServiceTaskQueue<TransportDownsampleAction.DownsampleClusterStateUpdateTask> taskQueue;
    @Mock
    private MapperService mapperService;

    private static final String TEMPLATE_MAPPING = """
        {
          "_doc": {
            %s
            "properties": {
              "attributes.host": {
                "type": "keyword",
                "time_series_dimension": true
              },
              "metrics.cpu_usage": {
                "type": "double",
                "time_series_metric": "counter"
              }
            }
          }
        }""";

    private static final String NO_METADATA_MAPPING = String.format(Locale.ROOT, TEMPLATE_MAPPING, "");
    private static final String OTHER_METADATA_MAPPING = String.format(
        Locale.ROOT,
        TEMPLATE_MAPPING,
        "\"_meta\":{\"downsample.forcemerge.enabled\":100},"
    );
    private static final String FORCE_MERGE_ENABLED_MAPPING = String.format(
        Locale.ROOT,
        TEMPLATE_MAPPING,
        "\"_meta\":{\"downsample.forcemerge.enabled\":true},"
    );
    private static final String FORCE_MERGE_DISABLED_MAPPING = String.format(
        Locale.ROOT,
        TEMPLATE_MAPPING,
        "\"_meta\":{\"downsample.forcemerge.enabled\":false},"
    );

    private static final String SYSTEM_INDEX_PATTERN = ".test-system-*";

    private TransportDownsampleAction action;

    private AutoCloseable mocks;
    private String sourceIndex;
    private String targetIndex;
    private String sourceIndexUuid;
    private int primaryShards;
    private int replicaShards;
    private Task task;
    private IndicesAdminClient indicesAdminClient;

    @Before
    public void setUp() throws Exception {
        super.setUp();
        mocks = MockitoAnnotations.openMocks(this);
        action = new TransportDownsampleAction(
            client,
            indicesService,
            clusterService,
            mock(TransportService.class),
            threadPool,
            mock(MetadataCreateIndexService.class),
            ActionFilters.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            persistentTaskService,
            downsampleMetrics,
            new SystemIndices(
                List.of(
                    new SystemIndices.Feature(
                        "test-feature",
                        "a feature that owns a system index",
                        List.of(SystemIndexDescriptorUtils.createUnmanaged(SYSTEM_INDEX_PATTERN, "a system index"))
                    )
                )
            ),
            taskQueue,
            System::currentTimeMillis
        );
        indicesAdminClient = client.admin().indices();
        sourceIndex = "source-index";
        sourceIndexUuid = randomUUID();
        targetIndex = "downsample-index";
        primaryShards = randomIntBetween(1, 5);
        replicaShards = randomIntBetween(0, 3);
        task = new Task(1, "type", "action", "description", null, null);

        // Initialise mocks for thread pool and cluster service
        var threadContext = new ThreadContext(Settings.EMPTY);
        when(threadPool.getThreadContext()).thenReturn(threadContext);
        when(clusterService.localNode()).thenReturn(DiscoveryNode.createLocal(Settings.EMPTY, buildNewFakeTransportAddress(), "node_name"));
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);

        // Mock refresh & force merge requests
        Answer<Void> mockBroadcastResponse = invocation -> {
            @SuppressWarnings("unchecked")
            var listener = (ActionListener<BroadcastResponse>) invocation.getArgument(1, ActionListener.class);
            listener.onResponse(new BroadcastResponse(primaryShards, primaryShards, 0, List.of()));
            return null;
        };
        doAnswer(mockBroadcastResponse).when(indicesAdminClient).refresh(any(), any());
        doAnswer(mockBroadcastResponse).when(indicesAdminClient).forceMerge(any(), any());
        doAnswer(invocation -> {
            var updateTask = invocation.getArgument(1, TransportDownsampleAction.DownsampleClusterStateUpdateTask.class);
            updateTask.listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(taskQueue).submitTask(startsWith("create-downsample-index"), any(), any());
        when(indicesService.createIndexMapperServiceForValidation(any())).thenReturn(mapperService);
        MappedFieldType timestampFieldMock = mock(MappedFieldType.class);
        when(timestampFieldMock.meta()).thenReturn(Map.of());
        when(mapperService.fieldType(any())).thenReturn(timestampFieldMock);
        when(mapperService.mappingLookup()).thenReturn(MappingLookup.EMPTY);
    }

    @After
    public void tearDown() throws Exception {
        super.tearDown();
        mocks.close();
    }

    public void testDownsamplingWithForceMerge() throws IOException {
        String mapping = switch (randomIntBetween(0, 2)) {
            case 0 -> NO_METADATA_MAPPING;
            case 1 -> OTHER_METADATA_MAPPING;
            default -> FORCE_MERGE_ENABLED_MAPPING;
        };
        downsample(mapping);
        verify(indicesAdminClient).forceMerge(any(), any());
    }

    public void testDownsamplingSkipsForceMerge() throws IOException {
        downsample(FORCE_MERGE_DISABLED_MAPPING);
        verify(indicesAdminClient, never()).forceMerge(any(), any());
    }

    private void downsample(String mapping) throws IOException {
        mockGetMapping(mapping);
        mockMergedMapping(mapping);

        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards)))
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        Function<Integer, Answer<Void>> mockPersistentTask = i -> invocation -> {
            ActionListener<PersistentTasksCustomMetadata.PersistentTask<?>> listener = invocation.getArgument(i);
            PersistentTasksCustomMetadata.PersistentTask<?> task = mock(PersistentTasksCustomMetadata.PersistentTask.class);
            when(task.getId()).thenReturn(randomAlphaOfLength(10));
            DownsampleShardPersistentTaskState runningTaskState = new DownsampleShardPersistentTaskState(
                DownsampleShardIndexerStatus.COMPLETED,
                null
            );
            when(task.getState()).thenReturn(runningTaskState);
            listener.onResponse(task);
            return null;
        };
        doAnswer(mockPersistentTask.apply(4)).when(persistentTaskService).sendStartRequest(anyString(), anyString(), any(), any(), any());
        doAnswer(mockPersistentTask.apply(3)).when(persistentTaskService).waitForPersistentTaskCondition(anyString(), any(), any(), any());
        doAnswer(invocation -> {
            var listener = invocation.getArgument(1, TransportDownsampleAction.UpdateDownsampleIndexSettingsActionListener.class);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(indicesAdminClient).updateSettings(any(), any());
        assertSuccessfulUpdateDownsampleStatus(clusterState);

        PlainActionFuture<AcknowledgedResponse> listener = new PlainActionFuture<>();
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                targetIndex,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        safeGet(listener);
        verify(downsampleMetrics).recordOperation(anyLong(), eq(DownsampleMetrics.ActionStatus.SUCCESS));
    }

    public void testDownsamplingForceMergeWithShortCircuitAfterCreation() {
        String mapping = switch (randomIntBetween(0, 3)) {
            case 0 -> NO_METADATA_MAPPING;
            case 1 -> OTHER_METADATA_MAPPING;
            case 2 -> FORCE_MERGE_ENABLED_MAPPING;
            default -> FORCE_MERGE_DISABLED_MAPPING;
        };
        mockGetMapping(mapping);

        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(
                Metadata.builder()
                    .put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards))
                    .put(createTargetIndexMetadata(targetIndex, primaryShards, replicaShards))
            )
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();
        assertSuccessfulUpdateDownsampleStatus(clusterState);

        PlainActionFuture<AcknowledgedResponse> listener = new PlainActionFuture<>();
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                targetIndex,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        safeGet(listener);
        verify(downsampleMetrics).recordOperation(anyLong(), eq(DownsampleMetrics.ActionStatus.SUCCESS));
        verify(indicesAdminClient).forceMerge(any(), any());
    }

    public void testDownsamplingForceMergeWithShortCircuitDuringCreation() throws IOException {
        String mapping = switch (randomIntBetween(0, 2)) {
            case 0 -> NO_METADATA_MAPPING;
            case 1 -> OTHER_METADATA_MAPPING;
            default -> FORCE_MERGE_ENABLED_MAPPING;
        };
        downsampleWithShortCircuitDuringCreation(mapping);
        verify(indicesAdminClient).forceMerge(any(), any());
    }

    public void testDownsamplingSkipsForceMergeWithShortCircuitDuringCreation() throws IOException {
        downsampleWithShortCircuitDuringCreation(FORCE_MERGE_DISABLED_MAPPING);
        verify(indicesAdminClient, never()).forceMerge(any(), any());
    }

    public void downsampleWithShortCircuitDuringCreation(String mapping) throws IOException {
        mockGetMapping(mapping);
        mockMergedMapping(mapping);

        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards)))
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        doAnswer(invocation -> {
            var updateTask = invocation.getArgument(1, TransportDownsampleAction.DownsampleClusterStateUpdateTask.class);
            updateTask.listener.onFailure(new ResourceAlreadyExistsException(targetIndex));
            return null;
        }).when(taskQueue).submitTask(startsWith("create-downsample-index"), any(), any());
        when(clusterService.state()).thenReturn(
            ClusterState.builder(clusterState)
                .metadata(
                    Metadata.builder(clusterState.getMetadata()).put(createTargetIndexMetadata(targetIndex, primaryShards, replicaShards))
                )
                .build()
        );
        assertSuccessfulUpdateDownsampleStatus(clusterService.state());

        PlainActionFuture<AcknowledgedResponse> listener = new PlainActionFuture<>();
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                targetIndex,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        safeGet(listener);
        verify(downsampleMetrics).recordOperation(anyLong(), eq(DownsampleMetrics.ActionStatus.SUCCESS));
    }

    public void testDownsamplingFailsWhenTargetIndexIsOfAnotherSource() throws InterruptedException {
        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(
                Metadata.builder()
                    .put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards))
                    .put(
                        IndexMetadata.builder(targetIndex)
                            .settings(
                                indexSettings(IndexVersion.current(), primaryShards, replicaShards).put(
                                    IndexSettings.MODE.getKey(),
                                    IndexMode.TIME_SERIES.getName()
                                )
                                    .put("index.routing_path", "dimensions")
                                    .put("index.time_series.start_time", "2021-01-01T00:00:00Z")
                                    .put("index.time_series.end_time", "2022-01-01T00:00:00Z")
                                    .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY, sourceIndex)
                                    .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, randomUUID())
                                    .put(
                                        IndexMetadata.INDEX_DOWNSAMPLE_STATUS_KEY,
                                        randomFrom(IndexMetadata.DownsampleTaskStatus.STARTED, IndexMetadata.DownsampleTaskStatus.SUCCESS)
                                    )
                            )
                    )
            )
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        CountDownLatch completedRequest = new CountDownLatch(1);
        AtomicReference<String> errorMessage = new AtomicReference<>();
        ActionListener<AcknowledgedResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(AcknowledgedResponse acknowledgedResponse) {
                fail("Downsampling a target of a different source index shouldn't succeed.");
            }

            @Override
            public void onFailure(Exception e) {
                errorMessage.set(e.getMessage());
                completedRequest.countDown();
            }
        };
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                targetIndex,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        completedRequest.await(30, TimeUnit.SECONDS);
        assertThat(errorMessage.get(), notNullValue());
        assertThat(
            errorMessage.get(),
            containsString(
                "Choose a different target name, if this is not triggered by a lifecycle,"
                    + " or delete the existing target index before retrying downsampling"
            )
        );
    }

    public void testDownsamplingFailsWhenCompletedTargetHasNoProvenance() throws InterruptedException {
        var metadata = Metadata.builder()
            .put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards))
            .put(
                IndexMetadata.builder(targetIndex)
                    .settings(
                        indexSettings(IndexVersion.current(), primaryShards, replicaShards).put(
                            IndexMetadata.INDEX_DOWNSAMPLE_STATUS_KEY,
                            IndexMetadata.DownsampleTaskStatus.SUCCESS
                        ).put(IndexMetadata.SETTING_INDEX_UUID, randomUUID())
                    )
            )
            .build();

        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(metadata)
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        CountDownLatch completedRequest = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<AcknowledgedResponse> response = new AtomicReference<>();
        ActionListener<AcknowledgedResponse> listener = ActionListener.wrap(r -> {
            response.set(r);
            completedRequest.countDown();
        }, e -> {
            failure.set(e);
            completedRequest.countDown();
        });
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                targetIndex,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        assertTrue("the request did not complete", completedRequest.await(30, TimeUnit.SECONDS));
        assertThat("a target without provenance must not be acknowledged as a completed downsampling", response.get(), nullValue());
        assertThat(failure.get(), notNullValue());
    }

    public void testDownsamplingFailsWhenTargetIsSystemName() {
        String systemTarget = ".test-system-" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards)))
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        PlainActionFuture<AcknowledgedResponse> listener = new PlainActionFuture<>();
        action.masterOperation(
            task,
            new DownsampleAction.Request(
                ESTestCase.TEST_REQUEST_TIMEOUT,
                sourceIndex,
                systemTarget,
                TimeValue.timeValueHours(1),
                new DownsampleConfig(new DateHistogramInterval("5m"))
            ),
            clusterState,
            listener
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, listener::actionGet);
        assertThat(e.getMessage(), containsString("Downsampling into [" + systemTarget + "] is not allowed"));
        // Nothing has been done for the request: no index is created and no mapping is read.
        verifyNoInteractions(taskQueue, indicesAdminClient);
    }

    public void testDownsamplingWhenTargetIndexGetsDeleted() throws IOException {
        String mapping = switch (randomIntBetween(0, 2)) {
            case 0 -> NO_METADATA_MAPPING;
            case 1 -> OTHER_METADATA_MAPPING;
            default -> FORCE_MERGE_ENABLED_MAPPING;
        };
        mockGetMapping(mapping);
        mockMergedMapping(mapping);

        var clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(createSourceIndexMetadata(sourceIndex, primaryShards, replicaShards)))
            .blocks(ClusterBlocks.builder().addIndexBlock(sourceIndex, IndexMetadata.INDEX_WRITE_BLOCK))
            .build();

        Function<Integer, Answer<Void>> mockPersistentTask = i -> invocation -> {
            ActionListener<PersistentTasksCustomMetadata.PersistentTask<?>> listener = invocation.getArgument(i);
            PersistentTasksCustomMetadata.PersistentTask<?> task = mock(PersistentTasksCustomMetadata.PersistentTask.class);
            when(task.getId()).thenReturn(randomAlphaOfLength(10));
            DownsampleShardPersistentTaskState runningTaskState = new DownsampleShardPersistentTaskState(
                DownsampleShardIndexerStatus.COMPLETED,
                null
            );
            when(task.getState()).thenReturn(runningTaskState);
            listener.onResponse(task);
            return null;
        };
        doAnswer(mockPersistentTask.apply(4)).when(persistentTaskService).sendStartRequest(anyString(), anyString(), any(), any(), any());
        doAnswer(mockPersistentTask.apply(3)).when(persistentTaskService).waitForPersistentTaskCondition(anyString(), any(), any(), any());
        doAnswer(invocation -> {
            var listener = invocation.getArgument(1, TransportDownsampleAction.UpdateDownsampleIndexSettingsActionListener.class);
            listener.onResponse(AcknowledgedResponse.TRUE);
            return null;
        }).when(indicesAdminClient).updateSettings(any(), any());

        doAnswer(invocation -> {
            var updateTask = invocation.getArgument(1, TransportDownsampleAction.DownsampleClusterStateUpdateTask.class);
            ClusterStateTaskExecutorUtils.executeHandlingResults(
                clusterState,
                TransportDownsampleAction.STATE_UPDATE_TASK_EXECUTOR,
                List.of(updateTask),
                task1 -> {},
                TransportDownsampleAction.DownsampleClusterStateUpdateTask::onFailure
            );
            return null;
        }).when(taskQueue).submitTask(startsWith("update-downsample-metadata"), any(), any());
        IllegalStateException error = safeAwaitFailure(
            IllegalStateException.class,
            AcknowledgedResponse.class,
            listener -> action.masterOperation(
                task,
                new DownsampleAction.Request(
                    ESTestCase.TEST_REQUEST_TIMEOUT,
                    sourceIndex,
                    targetIndex,
                    TimeValue.timeValueHours(1),
                    new DownsampleConfig(new DateHistogramInterval("5m"))
                ),
                clusterState,
                listener
            )
        );
        assertThat(
            error.getMessage(),
            Matchers.startsWith("Failed to update downsample status because [" + targetIndex + "] does not exist")
        );
        verify(downsampleMetrics, never()).recordOperation(anyLong(), eq(DownsampleMetrics.ActionStatus.SUCCESS));
        verify(downsampleMetrics).recordOperation(anyLong(), eq(DownsampleMetrics.ActionStatus.FAILED));
        verify(indicesAdminClient).refresh(any(), any());
        verify(indicesAdminClient, never()).flush(any(), any());
        verify(indicesAdminClient, never()).forceMerge(any(), any());
    }

    private void mockGetMapping(String mapping) {
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            var listener = (ActionListener<GetMappingsResponse>) invocation.getArgument(1, ActionListener.class);
            listener.onResponse(
                new GetMappingsResponse(
                    Map.of(sourceIndex, new MappingMetadata("_doc", XContentHelper.convertToMap(JsonXContent.jsonXContent, mapping, true)))
                )
            );
            return null;
        }).when(indicesAdminClient).getMappings(any(), any());
    }

    @SuppressWarnings("unchecked")
    public void testDownsamplingMapping() throws IOException {
        Map<String, Object> sourceMapping = Map.of(
            "runtime",
            Map.of(
                "day_of_week",
                Map.of(
                    "type",
                    "keyword",
                    "script",
                    Map.of("source", "emit(doc['@timestamp'].value.dayOfWeekEnum.getDisplayName(TextStyle.FULL, Locale.ENGLISH))")
                )
            ),
            "properties",
            Map.of(
                "@timestamp",
                Map.of("type", "date", "format", "strict_date_optional_time||epoch_millis"),
                "timestamp",
                Map.of("type", "alias"),
                "dimension",
                Map.of("type", "keyword", "time_series_dimension", true),
                "counter",
                Map.of("type", "long", "time_series_metric", "counter"),
                "gauge",
                Map.of("type", "double", "time_series_metric", "gauge")
            )
        );
        String downsampledMappingStr = TransportDownsampleAction.createDownsampleIndexMapping(
            new DownsampleConfig(new DateHistogramInterval("1h")),
            sourceMapping
        );
        Map<String, Object> downsampledMapping = XContentHelper.convertToMap(
            new CompressedXContent(downsampledMappingStr).compressedReference(),
            true,
            XContentType.JSON
        ).v2();
        assertThat(downsampledMapping.containsKey("runtime"), equalTo(true));
        Map<String, Object> downsampledRuntime = (Map<String, Object>) downsampledMapping.get("runtime");
        assertThat(downsampledRuntime.containsKey("day_of_week"), equalTo(true));
        assertThat(((Map<String, Object>) downsampledRuntime.get("day_of_week")).get("type"), equalTo("keyword"));
        assertThat(downsampledMapping.containsKey("properties"), equalTo(true));
        Map<String, Object> downsampledProperties = (Map<String, Object>) downsampledMapping.get("properties");
        assertThat(downsampledProperties.containsKey("timestamp"), equalTo(true));
        assertThat(((Map<String, Object>) downsampledProperties.get("timestamp")).get("type"), equalTo("alias"));
        assertThat(downsampledProperties.containsKey("@timestamp"), equalTo(true));
        Map<String, Object> timestamp = (Map<String, Object>) downsampledProperties.get("@timestamp");
        assertThat(timestamp.get("type"), equalTo("date"));
        assertThat(timestamp.get("format"), equalTo("strict_date_optional_time||epoch_millis"));
        assertThat(timestamp.containsKey("meta"), equalTo(true));
        assertThat(downsampledProperties.containsKey("dimension"), equalTo(true));
        Map<String, Object> dimension = (Map<String, Object>) downsampledProperties.get("dimension");
        assertThat(dimension.get("type"), equalTo("keyword"));
        assertThat(dimension.get("time_series_dimension"), equalTo(true));
        assertThat(downsampledProperties.containsKey("counter"), equalTo(true));
        Map<String, Object> counter = (Map<String, Object>) downsampledProperties.get("counter");
        assertThat(counter.get("type"), equalTo("long"));
        assertThat(counter.get("time_series_metric"), equalTo("counter"));
        assertThat(downsampledProperties.containsKey("gauge"), equalTo(true));
        Map<String, Object> gauge = (Map<String, Object>) downsampledProperties.get("gauge");
        assertThat(gauge.get("type"), equalTo("aggregate_metric_double"));
        assertThat(gauge.get("default_metric"), equalTo("max"));
        assertThat((List<String>) gauge.get("metrics"), containsInAnyOrder("max", "min", "sum", "value_count"));
        assertThat(gauge.get("time_series_metric"), equalTo("gauge"));
    }

    private void mockMergedMapping(String mapping) throws IOException {
        DocumentMapper documentMapper = mock(DocumentMapper.class);
        when(documentMapper.mappingSource()).thenReturn(CompressedXContent.fromJSON(mapping));
        when(mapperService.merge(anyString(), any(CompressedXContent.class), any())).thenReturn(documentMapper);
    }

    private IndexMetadata.Builder createSourceIndexMetadata(String sourceIndex, int primaryShards, int replicaShards) {
        return IndexMetadata.builder(sourceIndex)
            .settings(
                indexSettings(IndexVersion.current(), primaryShards, replicaShards).put(
                    IndexMetadata.SETTING_INDEX_UUID,
                    sourceIndex.equals(this.sourceIndex) ? sourceIndexUuid : randomUUID()
                )
                    .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                    .put("index.routing_path", "dimensions")
                    .put(IndexMetadata.SETTING_BLOCKS_WRITE, true)
                    .put("index.time_series.start_time", "2021-01-01T00:00:00Z")
                    .put("index.time_series.end_time", "2022-01-01T00:00:00Z")
            );
    }

    private IndexMetadata.Builder createTargetIndexMetadata(String targetIndex, int primaryShards, int replicaShards) {
        return IndexMetadata.builder(targetIndex)
            .settings(
                indexSettings(IndexVersion.current(), primaryShards, replicaShards).put(
                    IndexSettings.MODE.getKey(),
                    IndexMode.TIME_SERIES.getName()
                )
                    .put("index.routing_path", "dimensions")
                    .put(IndexMetadata.INDEX_DOWNSAMPLE_STATUS.getKey(), IndexMetadata.DownsampleTaskStatus.STARTED)
                    // A genuine downsample target always records its source, see the provenance check in the downsample action.
                    .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY, sourceIndex)
                    .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, sourceIndexUuid)
                    .put(IndexMetadata.SETTING_BLOCKS_WRITE, true)
            );

    }

    public void testCopyIndexMetadata() {
        // GIVEN
        final List<String> tiers = List.of(DataTier.DATA_HOT, DataTier.DATA_WARM, DataTier.DATA_COLD, DataTier.DATA_CONTENT);
        final IndexMetadata source = new IndexMetadata.Builder(randomAlphaOfLength(10)).settings(
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, randomIntBetween(1, 5))
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, randomIntBetween(1, 3))
                .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, UUID.randomUUID().toString())
                .put(IndexSettings.DEFAULT_PIPELINE.getKey(), randomAlphaOfLength(15))
                .put(IndexSettings.FINAL_PIPELINE.getKey(), randomAlphaOfLength(11))
                .put(IndexMetadata.INDEX_BLOCKS_WRITE_SETTING.getKey(), randomBoolean())
                .put(DataTier.TIER_PREFERENCE_SETTING.getKey(), randomFrom(tiers))
                .put(IndexMetadata.SETTING_INDEX_PROVIDED_NAME, randomAlphaOfLength(20))
                .put(IndexMetadata.SETTING_CREATION_DATE, System.currentTimeMillis())
        ).build();
        final IndexMetadata target = new IndexMetadata.Builder(randomAlphaOfLength(10)).settings(
            Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 6)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 4)
                .put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, UUID.randomUUID().toString())
                .put(IndexSettings.DEFAULT_PIPELINE.getKey(), randomAlphaOfLength(15))
                .put(IndexSettings.FINAL_PIPELINE.getKey(), randomAlphaOfLength(11))
                .put(IndexMetadata.INDEX_BLOCKS_WRITE_SETTING.getKey(), randomBoolean())
                .put(DataTier.TIER_PREFERENCE_SETTING.getKey(), randomFrom(tiers))
                .put(IndexMetadata.SETTING_CREATION_DATE, System.currentTimeMillis())
        ).build();
        final IndexScopedSettings indexScopedSettings = new IndexScopedSettings(
            Settings.EMPTY,
            IndexScopedSettings.BUILT_IN_INDEX_SETTINGS
        );

        // WHEN
        final Settings indexMetadata = TransportDownsampleAction.copyIndexMetadata(source, target, indexScopedSettings)
            .build()
            .getSettings();

        // THEN
        assertTargetSettings(target, indexMetadata);
        assertSourceSettings(source, indexMetadata);
        assertEquals(IndexMetadata.INDEX_UUID_NA_VALUE, indexMetadata.get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY));
        assertFalse(LifecycleSettings.LIFECYCLE_NAME_SETTING.exists(indexMetadata));
    }

    private static void assertSourceSettings(final IndexMetadata indexMetadata, final Settings settings) {
        assertEquals(indexMetadata.getIndex().getName(), settings.get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY));
        assertEquals(
            indexMetadata.getSettings().get(DataTier.TIER_PREFERENCE_SETTING.getKey()),
            settings.get(DataTier.TIER_PREFERENCE_SETTING.getKey())
        );
        assertEquals(indexMetadata.getSettings().get(IndexMetadata.LIFECYCLE_NAME), settings.get(IndexMetadata.LIFECYCLE_NAME));
        // NOTE: setting only in source (not forbidden, not to override): expect source setting is used
        assertEquals(
            indexMetadata.getSettings().get(IndexMetadata.SETTING_INDEX_PROVIDED_NAME),
            settings.get(IndexMetadata.SETTING_INDEX_PROVIDED_NAME)
        );
    }

    private static void assertTargetSettings(final IndexMetadata indexMetadata, final Settings settings) {
        assertEquals(
            indexMetadata.getSettings().get(IndexMetadata.SETTING_NUMBER_OF_SHARDS),
            settings.get(IndexMetadata.SETTING_NUMBER_OF_SHARDS)
        );
        assertEquals(
            indexMetadata.getSettings().get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS),
            settings.get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS)
        );
        assertEquals(
            indexMetadata.getSettings().get(IndexSettings.FINAL_PIPELINE.getKey()),
            settings.get(IndexSettings.FINAL_PIPELINE.getKey())
        );
        assertEquals(
            indexMetadata.getSettings().get(IndexSettings.DEFAULT_PIPELINE.getKey()),
            settings.get(IndexSettings.DEFAULT_PIPELINE.getKey())
        );
        assertEquals(
            indexMetadata.getSettings().get(IndexMetadata.INDEX_BLOCKS_WRITE_SETTING.getKey()),
            settings.get(IndexMetadata.INDEX_BLOCKS_WRITE_SETTING.getKey())
        );
        assertEquals(indexMetadata.getSettings().get(LifecycleSettings.LIFECYCLE_NAME), settings.get(LifecycleSettings.LIFECYCLE_NAME));
        // NOTE: setting both in source and target (not forbidden, not to override): expect target setting is used
        assertEquals(
            indexMetadata.getSettings().get(IndexMetadata.SETTING_CREATION_DATE),
            settings.get(IndexMetadata.SETTING_CREATION_DATE)
        );
    }

    public void testGetSupportedMetrics() {
        TimeSeriesParams.MetricType metricType = TimeSeriesParams.MetricType.GAUGE;
        Map<String, Object> fieldProperties = Map.of(
            "type",
            "aggregate_metric_double",
            "metrics",
            List.of("max", "sum"),
            "default_metric",
            "sum"
        );

        var supported = TransportDownsampleAction.getSupportedMetrics(metricType, fieldProperties);
        assertThat(supported.defaultMetric(), is("sum"));
        assertThat(supported.supportedMetrics(), is(List.of("max", "sum")));

        fieldProperties = Map.of("type", "integer");
        supported = TransportDownsampleAction.getSupportedMetrics(metricType, fieldProperties);
        assertThat(supported.defaultMetric(), is("max"));
        assertThat(supported.supportedMetrics(), is(List.of(metricType.supportedAggs())));
    }

    private void assertSuccessfulUpdateDownsampleStatus(ClusterState clusterState) {
        var metadata = Metadata.builder(clusterState.metadata())
            .put(createSourceIndexMetadata(targetIndex, primaryShards, replicaShards))
            .build();

        var updatedClusterState = ClusterState.builder(clusterState).metadata(metadata).build();
        doAnswer(invocation -> {
            var updateTask = invocation.getArgument(1, TransportDownsampleAction.DownsampleClusterStateUpdateTask.class);
            ClusterStateTaskExecutorUtils.executeAndAssertSuccessful(
                updatedClusterState,
                TransportDownsampleAction.STATE_UPDATE_TASK_EXECUTOR,
                List.of(updateTask)
            );
            return null;
        }).when(taskQueue).submitTask(startsWith("update-downsample-metadata"), any(), any());
    }
}
