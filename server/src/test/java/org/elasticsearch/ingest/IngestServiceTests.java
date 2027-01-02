/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.cluster.node.info.NodesInfoResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.FailureStoreMetrics;
import org.elasticsearch.action.bulk.IndexDocFailureStoreStatus;
import org.elasticsearch.action.bulk.SimulateBulkRequest;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.ingest.DeletePipelineRequest;
import org.elasticsearch.action.ingest.PutPipelineRequest;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.AcknowledgedRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.Requests;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.coordination.NoMasterBlockService;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.plugins.IngestPlugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.MockScriptEngine;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptModule;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.script.TemplateScript;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.cbor.CborXContent;
import org.junit.Before;
import org.mockito.ArgumentMatcher;
import org.mockito.invocation.InvocationOnMock;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.metadata.Metadata.DEFAULT_PROJECT_ID;
import static org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils.executeAndAssertSuccessful;
import static org.elasticsearch.core.Tuple.tuple;
import static org.elasticsearch.ingest.ConfigurationUtils.newConfigurationException;
import static org.elasticsearch.ingest.IngestPipelineTestUtils.putJsonPipelineRequest;
import static org.elasticsearch.ingest.IngestService.NOOP_PIPELINE_NAME;
import static org.elasticsearch.ingest.IngestService.hasPipeline;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class IngestServiceTests extends ESTestCase {

    private static final IngestPlugin DUMMY_PLUGIN = new IngestPlugin() {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            return Map.of("foo", (factories, tag, description, config, projectId) -> null);
        }
    };

    private ThreadPool threadPool;

    @Before
    public void setup() {
        threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.executor(anyString())).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    public void testIngestPlugin() {
        Client client = mock(Client.class);
        IngestService ingestService = new IngestService(
            mock(ClusterService.class),
            threadPool,
            null,
            null,
            null,
            List.of(DUMMY_PLUGIN),
            client,
            null,
            UserAgentParserRegistry.NOOP,
            IpLocationService.NOOP,
            FailureStoreMetrics.NOOP,
            TestProjectResolvers.alwaysThrow(),
            new FeatureService(List.of()) {
                @Override
                public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                    return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                }
            },
            EmptySystemIndices.INSTANCE
        );
        Map<String, Processor.Factory> factories = ingestService.getProcessorFactories();
        assertTrue(factories.containsKey("foo"));
        assertEquals(1, factories.size());
    }

    public void testIngestPluginDuplicate() {
        Client client = mock(Client.class);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new IngestService(
                mock(ClusterService.class),
                threadPool,
                null,
                null,
                null,
                List.of(DUMMY_PLUGIN, DUMMY_PLUGIN),
                client,
                null,
                UserAgentParserRegistry.NOOP,
                IpLocationService.NOOP,
                FailureStoreMetrics.NOOP,
                TestProjectResolvers.alwaysThrow(),
                new FeatureService(List.of()) {
                    @Override
                    public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                        return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                    }
                },
                EmptySystemIndices.INSTANCE
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("already registered"));
    }

    public void testExecuteIndexPipelineDoesNotExist() {
        Client client = mock(Client.class);
        IngestService ingestService = new IngestService(
            mock(ClusterService.class),
            threadPool,
            null,
            null,
            null,
            List.of(DUMMY_PLUGIN),
            client,
            null,
            UserAgentParserRegistry.NOOP,
            IpLocationService.NOOP,
            FailureStoreMetrics.NOOP,
            TestProjectResolvers.alwaysThrow(),
            new FeatureService(List.of()) {
                @Override
                public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                    return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                }
            },
            EmptySystemIndices.INSTANCE
        );
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;

        final SetOnce<Boolean> failure = new SetOnce<>();
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = (slot, e, status) -> {
            failure.set(true);
            assertThat(slot, equalTo(0));
            assertThat(e, instanceOf(IllegalArgumentException.class));
            assertThat(e.getMessage(), equalTo("pipeline with id [_id] does not exist"));
            assertThat(status, equalTo(fsStatus));
        };

        // This is due to a quirk of IngestService. It uses a cluster state from the most recent cluster change event:
        ProjectId projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, clusterState));

        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        assertTrue(failure.get());
        verify(listener, times(1)).onResponse(null);
    }

    public void testUpdatePipelines() {
        IngestService ingestService = createWithProcessors();
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState previousClusterState = clusterState;
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.pipelines().size(), is(0));

        PipelineConfiguration pipeline = new PipelineConfiguration("_id", new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}"""), XContentType.JSON);
        IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id", pipeline));
        clusterState = ClusterState.builder(clusterState)
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.pipelines().get(projectId).size(), is(1));

        Pipeline p = ingestService.getPipeline(projectId, "_id");
        assertThat(p.getId(), equalTo("_id"));
        assertThat(p.getDescription(), nullValue());
        assertThat(p.getProcessors().size(), equalTo(1));
        assertThat(p.getProcessors().get(0).getType(), equalTo("set"));
    }

    public void testInnerUpdatePipelines() {
        IngestService ingestService = createWithProcessors();
        assertThat(ingestService.pipelines().size(), is(0));

        PipelineConfiguration pipeline1 = new PipelineConfiguration("_id1", new BytesArray("{\"processors\": []}"), XContentType.JSON);
        IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id1", pipeline1));

        var projectId = randomProjectIdOrDefault();
        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId).size(), is(1));
        {
            Pipeline p1 = ingestService.getPipeline(projectId, "_id1");
            assertThat(p1.getId(), equalTo("_id1"));
            assertThat(p1.getProcessors().size(), equalTo(0));
        }

        PipelineConfiguration pipeline2 = new PipelineConfiguration("_id2", new BytesArray("{\"processors\": []}"), XContentType.JSON);
        ingestMetadata = new IngestMetadata(Map.of("_id1", pipeline1, "_id2", pipeline2));

        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId).size(), is(2));
        {
            Pipeline p1 = ingestService.getPipeline(projectId, "_id1");
            assertThat(p1.getId(), equalTo("_id1"));
            assertThat(p1.getProcessors().size(), equalTo(0));
            Pipeline p2 = ingestService.getPipeline(projectId, "_id2");
            assertThat(p2.getId(), equalTo("_id2"));
            assertThat(p2.getProcessors().size(), equalTo(0));
        }

        PipelineConfiguration pipeline3 = new PipelineConfiguration("_id3", new BytesArray("{\"processors\": []}"), XContentType.JSON);
        ingestMetadata = new IngestMetadata(Map.of("_id1", pipeline1, "_id2", pipeline2, "_id3", pipeline3));

        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId).size(), is(3));
        {
            Pipeline p1 = ingestService.getPipeline(projectId, "_id1");
            assertThat(p1.getId(), equalTo("_id1"));
            assertThat(p1.getProcessors().size(), equalTo(0));
            Pipeline p2 = ingestService.getPipeline(projectId, "_id2");
            assertThat(p2.getId(), equalTo("_id2"));
            assertThat(p2.getProcessors().size(), equalTo(0));
            Pipeline p3 = ingestService.getPipeline(projectId, "_id3");
            assertThat(p3.getId(), equalTo("_id3"));
            assertThat(p3.getProcessors().size(), equalTo(0));
        }

        ingestMetadata = new IngestMetadata(Map.of("_id1", pipeline1, "_id3", pipeline3));

        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId).size(), is(2));
        {
            Pipeline p1 = ingestService.getPipeline(projectId, "_id1");
            assertThat(p1.getId(), equalTo("_id1"));
            assertThat(p1.getProcessors().size(), equalTo(0));
            Pipeline p3 = ingestService.getPipeline(projectId, "_id3");
            assertThat(p3.getId(), equalTo("_id3"));
            assertThat(p3.getProcessors().size(), equalTo(0));
        }

        pipeline3 = new PipelineConfiguration("_id3", new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}"""), XContentType.JSON);
        ingestMetadata = new IngestMetadata(Map.of("_id1", pipeline1, "_id3", pipeline3));

        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId).size(), is(2));
        {
            Pipeline p1 = ingestService.getPipeline(projectId, "_id1");
            assertThat(p1.getId(), equalTo("_id1"));
            assertThat(p1.getProcessors().size(), equalTo(0));
            Pipeline p3 = ingestService.getPipeline(projectId, "_id3");
            assertThat(p3.getId(), equalTo("_id3"));
            assertThat(p3.getProcessors().size(), equalTo(1));
            assertThat(p3.getProcessors().get(0).getType(), equalTo("set"));
        }

        // Perform an update with no changes:
        Map<String, IngestService.PipelineHolder> pipelines = ingestService.pipelines().get(projectId);
        ingestService.innerUpdatePipelines(projectId, ingestMetadata);
        assertThat(ingestService.pipelines().get(projectId), sameInstance(pipelines));
    }

    public void testInnerUpdatePipelinesValidation() {
        Map<String, Processor.Factory> processors = new HashMap<>();
        processors.put("fail_validation", (factories, tag, description, config, projectId) -> {
            // ordinary validation issues happen at processor construction time
            throw newConfigurationException("fail_validation", tag, "no_property_name", "validation failure reason");
        });
        processors.put("fail_extra_validation", (factories, tag, description, config, projectId) -> {
            // 'extra validation' issues happen post- processor construction time
            return new FakeProcessor("fail_extra_validation", tag, description, ingestDocument -> {}) {
                @Override
                public void extraValidation() throws Exception {
                    throw newConfigurationException("fail_extra_validation", tag, "no_property_name", "extra validation failure reason");
                }
            };
        });

        {
            // a processor that fails ordinary validation (i.e. the processor factory throws an exception while constructing it)
            // will result in a placeholder pipeline being substituted

            IngestService ingestService = createWithProcessors(processors);
            PipelineConfiguration config = new PipelineConfiguration("_id", new BytesArray("""
                {"processors": [{"fail_validation" : {}}]}"""), XContentType.JSON);
            IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id", config));
            var projectId = randomProjectIdOrDefault();
            ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
            ClusterState previousClusterState = clusterState;
            clusterState = ClusterState.builder(clusterState)
                .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
                .build();
            ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

            Pipeline pipeline = ingestService.getPipeline(projectId, "_id");
            assertThat(
                pipeline.getDescription(),
                equalTo("this is a place holder pipeline, because pipeline with id [_id] could not be loaded")
            );
        }

        {
            // a processor that fails extra validation (i.e. an exception is throw from `extraValidation`)
            // will be processed just fine -- extraValidation is for rest/transport validation, not for when
            // a processor is being created from a processor factory

            IngestService ingestService = createWithProcessors(processors);
            PipelineConfiguration config = new PipelineConfiguration("_id", new BytesArray("""
                {"processors": [{"fail_extra_validation" : {}}]}"""), XContentType.JSON);
            IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id", config));
            var projectId = randomProjectIdOrDefault();
            ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
            ClusterState previousClusterState = clusterState;
            clusterState = ClusterState.builder(clusterState)
                .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
                .build();
            ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

            Pipeline pipeline = ingestService.getPipeline(projectId, "_id");
            assertThat(pipeline.getDescription(), nullValue());
            assertThat(pipeline.getProcessors().size(), equalTo(1));
            Processor processor = pipeline.getProcessors().get(0);
            assertThat(processor.getType(), equalTo("fail_extra_validation"));
        }
    }

    public void testDelete() {
        IngestService ingestService = createWithProcessors();
        PipelineConfiguration config = new PipelineConfiguration("_id", new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}"""), XContentType.JSON);
        IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id", config));
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState previousClusterState = clusterState;
        clusterState = ClusterState.builder(clusterState)
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "_id"), notNullValue());

        // Delete pipeline:
        DeletePipelineRequest deleteRequest = new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "_id");
        previousClusterState = clusterState;
        clusterState = executeDelete(projectId, deleteRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "_id"), nullValue());

        // Delete not existing pipeline:
        ClusterState finalClusterState = clusterState;
        assertThat(
            expectThrows(ResourceNotFoundException.class, () -> executeFailingDelete(projectId, deleteRequest, finalClusterState))
                .getMessage(),
            equalTo("pipeline [_id] is missing")
        );
    }

    public void testValidateNoIngestInfo() throws Exception {
        IngestService ingestService = createWithProcessors();
        PutPipelineRequest putRequest = putJsonPipelineRequest("pipeline-id", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");

        var projectId = randomProjectIdOrDefault();
        var pipelineConfig = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();
        Exception e = expectThrows(
            IllegalStateException.class,
            () -> ingestService.validatePipeline(Map.of(), projectId, putRequest.getId(), pipelineConfig)
        );
        assertEquals("Ingest info is empty", e.getMessage());

        DiscoveryNode discoveryNode = DiscoveryNodeUtils.create("_node_id", buildNewFakeTransportAddress(), Map.of(), Set.of());
        IngestInfo ingestInfo = new IngestInfo(List.of(new ProcessorInfo("set")));
        ingestService.validatePipeline(Map.of(discoveryNode, ingestInfo), projectId, putRequest.getId(), pipelineConfig);
    }

    public void testValidateNotInUse() {
        String pipeline = "pipeline";
        Map<String, IndexMetadata> indices = new HashMap<>();
        int defaultIndicesCount = randomIntBetween(0, 4);
        List<String> defaultIndices = new ArrayList<>();
        for (int i = 0; i < defaultIndicesCount; i++) {
            String indexName = "index" + i;
            defaultIndices.add(indexName);
            IndexMetadata.Builder builder = IndexMetadata.builder(indexName);
            Settings.Builder settingsBuilder = settings(IndexVersion.current());
            settingsBuilder.put(IndexSettings.DEFAULT_PIPELINE.getKey(), pipeline);
            builder.settings(settingsBuilder);
            IndexMetadata indexMetadata = builder.settings(settingsBuilder).numberOfShards(1).numberOfReplicas(1).build();
            indices.put(indexName, indexMetadata);
        }

        int finalIndicesCount = randomIntBetween(defaultIndicesCount > 0 ? 0 : 1, 4);
        List<String> finalIndices = new ArrayList<>();
        for (int i = defaultIndicesCount; i < (finalIndicesCount + defaultIndicesCount); i++) {
            String indexName = "index" + i;
            finalIndices.add(indexName);
            IndexMetadata.Builder builder = IndexMetadata.builder(indexName);
            Settings.Builder settingsBuilder = settings(IndexVersion.current());
            settingsBuilder.put(IndexSettings.FINAL_PIPELINE.getKey(), pipeline);
            builder.settings(settingsBuilder);
            IndexMetadata indexMetadata = builder.settings(settingsBuilder).numberOfShards(1).numberOfReplicas(1).build();
            indices.put(indexName, indexMetadata);
        }

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> IngestService.validateNotInUse(pipeline, indices.values())
        );

        if (defaultIndices.size() > 0) {
            assertThat(
                e.getMessage(),
                containsString(
                    String.format(
                        Locale.ROOT,
                        "default pipeline for %s index(es) including [%s]",
                        defaultIndices.size(),
                        defaultIndices.stream().sorted().limit(3).collect(Collectors.joining(","))
                    )
                )
            );
        }

        if (defaultIndices.size() > 0 && finalIndices.size() > 0) {
            assertThat(e.getMessage(), containsString(" and "));
        }

        if (finalIndices.size() > 0) {
            assertThat(
                e.getMessage(),
                containsString(
                    String.format(
                        Locale.ROOT,
                        "final pipeline for %s index(es) including [%s]",
                        finalIndices.size(),
                        finalIndices.stream().sorted().limit(3).collect(Collectors.joining(","))
                    )
                )
            );
        }
    }

    public void testValidatePipelineSizeWithinLimits() {
        IngestService ingestService = createWithProcessors();
        var projectId = applyClusterStateWithPipelines(ingestService, Map.of());
        PutPipelineRequest request = putJsonPipelineRequest("_id", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        // Generous limits: nothing should be rejected.
        validateSize(ingestService, projectId, request, 100, ByteSizeValue.ofKb(64), ByteSizeValue.ofMb(1));
    }

    public void testValidatePipelineExceedsMaxPipelineSize() {
        IngestService ingestService = createWithProcessors();
        var projectId = applyClusterStateWithPipelines(ingestService, Map.of());
        PutPipelineRequest request = putJsonPipelineRequest("_id", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        long size = new PipelineConfiguration("_id", request.getSource(), request.getXContentType()).serializedSizeInBytes();

        // Exactly at the limit is allowed.
        validateSize(ingestService, projectId, request, 100, ByteSizeValue.ofBytes(size), ByteSizeValue.ofMb(1));

        // One byte under the pipeline's size is rejected.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> validateSize(ingestService, projectId, request, 100, ByteSizeValue.ofBytes(size - 1), ByteSizeValue.ofMb(1))
        );
        assertThat(e.getMessage(), containsString("ingest.pipeline.max_pipeline_size"));
    }

    public void testValidatePipelineExceedsMaxPipelines() {
        IngestService ingestService = createWithProcessors();
        Map<String, PipelineConfiguration> existing = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            existing.put("existing_" + i, getTestPipelineConfiguration("existing_" + i));
        }
        var projectId = applyClusterStateWithPipelines(ingestService, existing);

        PutPipelineRequest newPipeline = putJsonPipelineRequest("_new", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> validateSize(ingestService, projectId, newPipeline, 3, ByteSizeValue.ofKb(64), ByteSizeValue.ofMb(1))
        );
        assertThat(e.getMessage(), containsString("ingest.pipeline.max_pipelines"));

        // Updating an already-existing pipeline does not increase the count, so the limit does not apply to it.
        PutPipelineRequest updateExisting = putJsonPipelineRequest("existing_0", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        validateSize(ingestService, projectId, updateExisting, 3, ByteSizeValue.ofKb(64), ByteSizeValue.ofMb(1));
    }

    public void testValidatePipelineExceedsMaxTotalMetadataSize() {
        IngestService ingestService = createWithProcessors();
        PipelineConfiguration existing = getTestPipelineConfiguration("existing");
        var projectId = applyClusterStateWithPipelines(ingestService, Map.of("existing", existing));

        PutPipelineRequest request = putJsonPipelineRequest("_new", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        long newSize = new PipelineConfiguration("_new", request.getSource(), request.getXContentType()).serializedSizeInBytes();
        long total = existing.serializedSizeInBytes() + newSize;

        // Exactly at the aggregate limit is allowed.
        validateSize(ingestService, projectId, request, 100, ByteSizeValue.ofMb(1), ByteSizeValue.ofBytes(total));

        // One byte under the aggregate is rejected.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> validateSize(ingestService, projectId, request, 100, ByteSizeValue.ofMb(1), ByteSizeValue.ofBytes(total - 1))
        );
        assertThat(e.getMessage(), containsString("ingest.pipeline.max_total_metadata_size"));
    }

    public void testValidatePipelineAggregateExcludesReplacedPipeline() {
        IngestService ingestService = createWithProcessors();
        // A large existing pipeline that will be replaced by a small one.
        PipelineConfiguration existing = new PipelineConfiguration(
            "_id",
            new BytesArray(String.format(Locale.ROOT, """
                {"description": "%s", "processors": [{"set" : {"field": "_field", "value": "_value"}}]}""", "x".repeat(2048))),
            XContentType.JSON
        );
        var projectId = applyClusterStateWithPipelines(ingestService, Map.of("_id", existing));

        PutPipelineRequest replacement = putJsonPipelineRequest("_id", """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        long newSize = new PipelineConfiguration("_id", replacement.getSource(), replacement.getXContentType()).serializedSizeInBytes();
        assertThat(newSize, lessThan(existing.serializedSizeInBytes()));

        // The aggregate counts only the replacement, not the (larger) pipeline it supersedes: a limit equal to the new size passes even
        // though the old pipeline alone was larger.
        validateSize(ingestService, projectId, replacement, 100, ByteSizeValue.ofMb(1), ByteSizeValue.ofBytes(newSize));
    }

    /**
     * A cluster can end up above the aggregate limit without ever violating it -- the limit may be lowered, or the cluster may be upgraded
     * into a limit that did not exist before. When that happens the operator still has to be able to edit their way back under it, so an
     * update that does not grow the aggregate is allowed even though the aggregate is already over the limit. Only updates that would push
     * it further over are rejected.
     */
    public void testValidatePipelineAllowsShrinkingWhenAlreadyOverMaxTotalMetadataSize() {
        IngestService ingestService = createWithProcessors();
        PipelineConfiguration big = new PipelineConfiguration("big", new BytesArray(pipelineJson(2048)), XContentType.JSON);
        PipelineConfiguration other = new PipelineConfiguration("other", new BytesArray(pipelineJson(2048)), XContentType.JSON);
        var projectId = applyClusterStateWithPipelines(ingestService, Map.of("big", big, "other", other));

        // A limit well below what is already stored, i.e. the cluster is already over the aggregate limit.
        long currentTotal = big.serializedSizeInBytes() + other.serializedSizeInBytes();
        ByteSizeValue maxTotalSize = ByteSizeValue.ofBytes(currentTotal / 2);
        assertThat(currentTotal, greaterThan(maxTotalSize.getBytes()));

        // Replacing a pipeline with a smaller definition shrinks the aggregate, so it is allowed even though the result is still over the
        // limit. Without this the operator would be locked out of the very edit that fixes the problem.
        PutPipelineRequest shrink = putJsonPipelineRequest("big", pipelineJson(0));
        assertThat(
            new PipelineConfiguration("big", shrink.getSource(), shrink.getXContentType()).serializedSizeInBytes(),
            lessThan(big.serializedSizeInBytes())
        );
        validateSize(ingestService, projectId, shrink, 100, ByteSizeValue.ofMb(1), maxTotalSize);

        // Replacing it with a definition of exactly the same size leaves the aggregate unchanged, so that is allowed too.
        PutPipelineRequest sameSize = putJsonPipelineRequest("big", pipelineJson(2048));
        validateSize(ingestService, projectId, sameSize, 100, ByteSizeValue.ofMb(1), maxTotalSize);

        // But growing a pipeline while over the limit pushes the aggregate further over, and is still rejected.
        PutPipelineRequest grow = putJsonPipelineRequest("big", pipelineJson(4096));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> validateSize(ingestService, projectId, grow, 100, ByteSizeValue.ofMb(1), maxTotalSize)
        );
        assertThat(e.getMessage(), containsString("ingest.pipeline.max_total_metadata_size"));

        // As is adding a brand new pipeline, however small.
        PutPipelineRequest create = putJsonPipelineRequest("_new", pipelineJson(0));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> validateSize(ingestService, projectId, create, 100, ByteSizeValue.ofMb(1), maxTotalSize)
        );
        assertThat(e.getMessage(), containsString("ingest.pipeline.max_total_metadata_size"));
    }

    /**
     * The pre-check on the put path runs against the last applied cluster state, so a burst of concurrent puts can all pass it before any
     * of them is applied. The limits must therefore also be enforced inside the cluster state update, where each task in a batch sees the
     * result of the one before it. Submitting both puts in a single batch is exactly the shape such a burst takes by the time it reaches
     * the master, so this reproduces the race deterministically.
     */
    public void testMaxPipelinesIsEnforcedAcrossPutsInTheSameBatch() throws Exception {
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        // Room for exactly one pipeline, and both requests were validated against the empty state.
        var limits = new IngestSettings.PipelineLimits(1, ByteSizeValue.ofMb(1), ByteSizeValue.ofMb(1));
        List<IngestService.PipelineClusterStateUpdateTask> tasks = List.of(
            putTaskWithLimits(projectId, putJsonPipelineRequest("first", pipelineJson(0)), limits),
            putTaskWithLimits(projectId, putJsonPipelineRequest("second", pipelineJson(0)), limits)
        );

        List<Exception> failures = new ArrayList<>();
        ClusterState result = ClusterStateTaskExecutorUtils.executeHandlingResults(
            clusterState,
            IngestService.PIPELINE_TASK_EXECUTOR,
            tasks,
            task -> {},
            (task, e) -> failures.add(e)
        );

        // The second task sees the first task's pipeline, so only one of the two is stored.
        assertThat(failures.size(), equalTo(1));
        assertThat(failures.get(0).getMessage(), containsString("ingest.pipeline.max_pipelines"));
        IngestMetadata ingestMetadata = result.metadata().getProject(projectId).custom(IngestMetadata.TYPE);
        assertThat(ingestMetadata.getPipelines().keySet(), containsInAnyOrder("first"));
    }

    /**
     * As {@link #testMaxPipelinesIsEnforcedAcrossPutsInTheSameBatch}, but for the aggregate size limit -- the one an attacker would push on
     * to grow the cluster state, since it is the only limit that bounds total heap.
     */
    public void testMaxTotalMetadataSizeIsEnforcedAcrossPutsInTheSameBatch() throws Exception {
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        // An aggregate limit with room for one padded pipeline but not two.
        long oneSize = new PipelineConfiguration("first", new BytesArray(pipelineJson(2048)), XContentType.JSON).serializedSizeInBytes();
        var limits = new IngestSettings.PipelineLimits(100, ByteSizeValue.ofMb(1), ByteSizeValue.ofBytes(oneSize + 512));
        List<IngestService.PipelineClusterStateUpdateTask> tasks = List.of(
            putTaskWithLimits(projectId, putJsonPipelineRequest("first", pipelineJson(2048)), limits),
            putTaskWithLimits(projectId, putJsonPipelineRequest("second", pipelineJson(2048)), limits)
        );

        List<Exception> failures = new ArrayList<>();
        ClusterState result = ClusterStateTaskExecutorUtils.executeHandlingResults(
            clusterState,
            IngestService.PIPELINE_TASK_EXECUTOR,
            tasks,
            task -> {},
            (task, e) -> failures.add(e)
        );

        assertThat(failures.size(), equalTo(1));
        assertThat(failures.get(0).getMessage(), containsString("ingest.pipeline.max_total_metadata_size"));
        IngestMetadata ingestMetadata = result.metadata().getProject(projectId).custom(IngestMetadata.TYPE);
        assertThat(ingestMetadata.getPipelines().keySet(), containsInAnyOrder("first"));
    }

    /**
     * Pipelines applied from file-based state are operator-managed, so they are exempt from the limits -- they must not be able to wedge
     * cluster bootstrap. This exercises the constructor and the direct {@code execute} call that
     * {@link org.elasticsearch.action.ingest.ReservedPipelineAction} uses.
     */
    public void testReservedPipelinesAreExemptFromLimits() {
        var projectId = randomProjectIdOrDefault();
        Map<String, PipelineConfiguration> existing = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            existing.put(
                "existing_" + i,
                new PipelineConfiguration("existing_" + i, new BytesArray(pipelineJson(2048)), XContentType.JSON)
            );
        }

        var task = new IngestService.PutPipelineClusterStateUpdateTask(projectId, putJsonPipelineRequest("reserved", pipelineJson(2048)));
        IngestMetadata result = task.execute(new IngestMetadata(existing), List.of());

        // Stored despite counts and sizes that would have failed a limited task.
        assertThat(result.getPipelines().keySet(), hasItem("reserved"));
    }

    private static IngestService.PutPipelineClusterStateUpdateTask putTaskWithLimits(
        ProjectId projectId,
        PutPipelineRequest request,
        IngestSettings.PipelineLimits limits
    ) {
        return new IngestService.PutPipelineClusterStateUpdateTask(
            projectId,
            ActionTestUtils.assertNoFailureListener(t -> {}),
            request,
            limits
        );
    }

    /**
     * Runs the put path's size pre-check for a request, measuring the pipeline exactly the way {@link IngestService#putPipeline} does:
     * off the raw parsed config map, before anything has had a chance to consume it.
     */
    private static void validateSize(
        IngestService ingestService,
        ProjectId projectId,
        PutPipelineRequest request,
        int maxPipelines,
        ByteSizeValue maxPipelineSize,
        ByteSizeValue maxTotalSize
    ) {
        Map<String, Object> config = XContentHelper.convertToMap(request.getSource(), false, request.getXContentType()).v2();
        ingestService.validatePipelineLimits(
            projectId,
            request.getId(),
            PipelineConfiguration.serializedSizeInBytes(request.getId(), config),
            new IngestSettings.PipelineLimits(maxPipelines, maxPipelineSize, maxTotalSize)
        );
    }

    /**
     * A minimal pipeline definition, padded out to an arbitrary size by the length of its description.
     */
    private static String pipelineJson(int descriptionLength) {
        return String.format(Locale.ROOT, """
            {"description": "%s", "processors": [{"set" : {"field": "_field", "value": "_value"}}]}""", "x".repeat(descriptionLength));
    }

    private static ProjectId applyClusterStateWithPipelines(IngestService ingestService, Map<String, PipelineConfiguration> pipelines) {
        var projectId = randomProjectIdOrDefault();
        ClusterState previousClusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState clusterState = ClusterState.builder(previousClusterState)
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, new IngestMetadata(pipelines)).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        return projectId;
    }

    private static PipelineConfiguration getTestPipelineConfiguration(String id) {
        return new PipelineConfiguration(id, new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}"""), XContentType.JSON);
    }

    public void testGetProcessorsInPipeline() throws Exception {
        IngestService ingestService = createWithProcessors();
        String id = "_id";
        var projectId = randomProjectIdOrDefault();
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty

        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", """
            {
              "processors": [
                {
                  "set": {
                    "field": "_field",
                    "value": "_value",
                    "tag": "tag1"
                  }
                },
                {
                  "remove": {
                    "field": "_field",
                    "tag": "tag2"
                  }
                }
              ]
            }""");
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, notNullValue());

        assertThat(ingestService.getProcessorsInPipeline(projectId, id, Processor.class).size(), equalTo(3));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, WrappingProcessorImpl.class).size(), equalTo(1));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, WrappingProcessor.class).size(), equalTo(1));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, FakeProcessor.class).size(), equalTo(2));

        assertThat(ingestService.getProcessorsInPipeline(projectId, id, ConditionalProcessor.class).size(), equalTo(0));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ingestService.getProcessorsInPipeline(projectId, "fakeID", Processor.class)
        );
        assertThat("pipeline with id [fakeID] does not exist in project [" + projectId + "]", equalTo(e.getMessage()));
    }

    public void testGetPipelineWithProcessorType() throws Exception {
        IngestService ingestService = createWithProcessors();
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;

        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", """
            {
              "processors": [
                {
                  "set": {
                    "field": "_field",
                    "value": "_value",
                    "tag": "tag1"
                  }
                },
                {
                  "remove": {
                    "field": "_field",
                    "tag": "tag2"
                  }
                }
              ]
            }""");
        clusterState = executePut(projectId, putRequest1, clusterState);
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", """
            {"processors": [{"set" : {"field": "_field", "value": "_value", "tag": "tag2"}}]}""");
        clusterState = executePut(projectId, putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        assertThat(
            ingestService.getPipelineWithProcessorType(projectId, FakeProcessor.class, processor -> true),
            containsInAnyOrder("_id1", "_id2")
        );
        assertThat(ingestService.getPipelineWithProcessorType(projectId, FakeProcessor.class, processor -> false), emptyIterable());
        assertThat(
            ingestService.getPipelineWithProcessorType(projectId, WrappingProcessorImpl.class, processor -> true),
            containsInAnyOrder("_id1")
        );
    }

    public void testReloadPipeline() throws Exception {
        boolean[] externalProperty = new boolean[] { false };

        Map<String, Processor.Factory> processorFactories = new HashMap<>();
        processorFactories.put("set", (factories, tag, description, config, projectId) -> {
            String field = (String) config.remove("field");
            String value = (String) config.remove("value");
            if (externalProperty[0]) {
                return new FakeProcessor("set", tag, description, (ingestDocument) -> ingestDocument.setFieldValue(field, value));
            } else {
                return new AbstractProcessor(tag, description) {
                    @Override
                    public IngestDocument execute(IngestDocument ingestDocument) throws Exception {
                        throw new RuntimeException("reload me");
                    }

                    @Override
                    public String getType() {
                        return "set";
                    }
                };
            }
        });

        IngestService ingestService = createWithProcessors(processorFactories);
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;

        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", """
            {"processors": [{"set" : {"field": "_field", "value": "_value", "tag": "tag1"}}]}""");
        clusterState = executePut(projectId, putRequest1, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        {
            Exception[] exceptionHolder = new Exception[1];
            IngestDocument ingestDocument = RandomDocumentPicks.randomIngestDocument(random(), new HashMap<>());
            ingestService.getPipeline(projectId, "_id1").execute(ingestDocument, (ingestDocument1, e) -> exceptionHolder[0] = e);
            assertThat(exceptionHolder[0], notNullValue());
            assertThat(exceptionHolder[0].getMessage(), containsString("reload me"));
            assertThat(ingestDocument.getSource().get("_field"), nullValue());
        }

        externalProperty[0] = true;
        ingestService.reloadPipeline(projectId, "_id1");

        {
            Exception[] holder = new Exception[1];
            IngestDocument ingestDocument = RandomDocumentPicks.randomIngestDocument(random(), new HashMap<>());
            ingestService.getPipeline(projectId, "_id1").execute(ingestDocument, (ingestDocument1, e) -> holder[0] = e);
            assertThat(holder[0], nullValue());
            assertThat(ingestDocument.getSource().get("_field"), equalTo("_value"));
        }
    }

    public void testGetProcessorsInPipelineComplexConditional() throws Exception {
        LongSupplier relativeTimeProvider = mock(LongSupplier.class);
        String scriptName = "conditionalScript";
        ScriptService scriptService = new ScriptService(
            Settings.builder().build(),
            Map.of(Script.DEFAULT_SCRIPT_LANG, new MockScriptEngine(Script.DEFAULT_SCRIPT_LANG, Map.of(scriptName, ctx -> {
                ctx.get("_type");
                return true;
            }), Map.of())),
            new HashMap<>(ScriptModule.CORE_CONTEXTS),
            () -> 1L,
            TestProjectResolvers.singleProject(randomProjectIdOrDefault())
        );

        Map<String, Processor.Factory> processors = new HashMap<>();
        processors.put("complexSet", (factories, tag, description, config, projectId) -> {
            String field = (String) config.remove("field");
            String value = (String) config.remove("value");

            return new ConditionalProcessor(
                randomAlphaOfLength(10),
                null,
                new Script(ScriptType.INLINE, Script.DEFAULT_SCRIPT_LANG, scriptName, Map.of()),
                scriptService,
                new ConditionalProcessor(
                    randomAlphaOfLength(10) + "-nested",
                    null,
                    new Script(ScriptType.INLINE, Script.DEFAULT_SCRIPT_LANG, scriptName, Map.of()),
                    scriptService,
                    new FakeProcessor("complexSet", tag, description, (ingestDocument) -> ingestDocument.setFieldValue(field, value))
                )
            );
        });

        IngestService ingestService = createWithProcessors(processors);
        String id = "_id";
        var projectId = randomProjectIdOrDefault();
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty

        PutPipelineRequest putRequest = putJsonPipelineRequest(id, """
            {"processors": [{"complexSet" : {"field": "_field", "value": "_value"}}]}""");
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, notNullValue());

        assertThat(ingestService.getProcessorsInPipeline(projectId, id, Processor.class).size(), equalTo(3));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, WrappingProcessor.class).size(), equalTo(2));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, FakeProcessor.class).size(), equalTo(1));
        assertThat(ingestService.getProcessorsInPipeline(projectId, id, ConditionalProcessor.class).size(), equalTo(2));

        assertThat(ingestService.getProcessorsInPipeline(projectId, id, WrappingProcessorImpl.class).size(), equalTo(0));
    }

    public void testCrud() throws Exception {
        IngestService ingestService = createWithProcessors();
        String id = "_id";
        var projectId = randomProjectIdOrDefault();
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty

        PutPipelineRequest putRequest = putJsonPipelineRequest(id, """
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getId(), equalTo(id));
        assertThat(pipeline.getDescription(), nullValue());
        assertThat(pipeline.getProcessors().size(), equalTo(1));
        assertThat(pipeline.getProcessors().get(0).getType(), equalTo("set"));

        DeletePipelineRequest deleteRequest = new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, id);
        previousClusterState = clusterState;
        clusterState = executeDelete(projectId, deleteRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
    }

    public void testPut() {
        IngestService ingestService = createWithProcessors();
        String id = "_id";
        var projectId = randomProjectIdOrDefault();
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty

        // add a new pipeline:
        PutPipelineRequest putRequest = putJsonPipelineRequest(id, "{\"processors\": []}");
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getId(), equalTo(id));
        assertThat(pipeline.getDescription(), nullValue());
        assertThat(pipeline.getProcessors().size(), equalTo(0));

        // overwrite existing pipeline:
        putRequest = putJsonPipelineRequest(id, """
            {"processors": [], "description": "_description"}""");
        previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getId(), equalTo(id));
        assertThat(pipeline.getDescription(), equalTo("_description"));
        assertThat(pipeline.getProcessors().size(), equalTo(0));
    }

    public void testPutWithTracking() {
        final IngestService ingestService = createWithProcessors(Map.of());
        final String id = "_id";
        final ProjectId projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty
        final AtomicInteger instantSourceInvocationCounter = new AtomicInteger();
        final InstantSource instantSource = () -> Instant.ofEpochMilli(instantSourceInvocationCounter.getAndIncrement());

        // add a new pipeline:
        PutPipelineRequest putRequest = putJsonPipelineRequest(id, "{\"processors\": []}");
        ClusterState previousClusterState = clusterState;
        clusterState = executePutWithInstantSource(projectId, putRequest, clusterState, instantSource);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline.getCreatedDateMillis().orElseThrow(), is(0L));
        assertThat(pipeline.getModifiedDateMillis().orElseThrow(), is(0L));

        // overwrite existing pipeline:
        putRequest = putJsonPipelineRequest(id, """
            {"processors": [], "description": "_description"}""");
        previousClusterState = clusterState;
        clusterState = executePutWithInstantSource(projectId, putRequest, clusterState, instantSource);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline.getCreatedDateMillis().orElseThrow(), is(0L));
        assertThat(pipeline.getModifiedDateMillis().orElseThrow(), is(1L));
    }

    public void testPutWithTrackingExistingPipelineWithoutCreatedAtOnlyHasModifiedAt() {
        final IngestService ingestService = createWithProcessors();
        final String id = "_id";
        final ProjectId projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .putCustom(
                        IngestMetadata.TYPE,
                        new IngestMetadata(
                            Map.of(id, new PipelineConfiguration(id, Map.of("description", "existing_processor_description")))
                        )
                    )
                    .build()
            )
            .build(); // Start empty
        final AtomicInteger instantSourceInvocationCounter = new AtomicInteger();
        final InstantSource instantSource = () -> Instant.ofEpochMilli(instantSourceInvocationCounter.getAndIncrement());

        // update existing pipeline which doesn't have `created_date`
        PutPipelineRequest putRequest = putJsonPipelineRequest(id, "{\"processors\": []}");
        ClusterState previousClusterState = clusterState;
        clusterState = executePutWithInstantSource(projectId, putRequest, clusterState, instantSource);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertTrue(pipeline.getCreatedDateMillis().isEmpty());
        assertThat(pipeline.getModifiedDateMillis().orElseThrow(), is(0L));
    }

    public void testPutWithErrorResponse() throws IllegalAccessException {
        IngestService ingestService = createWithProcessors();
        String id = "_id";
        var projectId = randomProjectIdOrDefault();
        Pipeline pipeline = ingestService.getPipeline(projectId, id);
        assertThat(pipeline, nullValue());
        ClusterState previousClusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty

        PutPipelineRequest putRequest = putJsonPipelineRequest(id, "{\"description\": \"empty processors\"}");
        ClusterState clusterState = executePut(projectId, putRequest, previousClusterState);
        MockLog.assertThatLogger(
            () -> ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState)),
            IngestService.class,
            new MockLog.SeenEventExpectation(
                "test1",
                IngestService.class.getCanonicalName(),
                Level.WARN,
                "failed to update ingest pipelines"
            )
        );
        pipeline = ingestService.getPipeline(projectId, id);
        assertNotNull(pipeline);
        assertThat(pipeline.getId(), equalTo("_id"));
        assertThat(
            pipeline.getDescription(),
            equalTo("this is a place holder pipeline, because pipeline with" + " id [_id] could not be loaded")
        );
        assertThat(pipeline.getProcessors().size(), equalTo(1));
        assertNull(pipeline.getProcessors().get(0).getTag());
        assertThat(pipeline.getProcessors().get(0).getType(), equalTo("unknown"));
    }

    public void testDeleteUsingWildcard() {
        IngestService ingestService = createWithProcessors();
        HashMap<String, PipelineConfiguration> pipelines = new HashMap<>();
        BytesArray definition = new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        pipelines.put("p1", new PipelineConfiguration("p1", definition, XContentType.JSON));
        pipelines.put("p2", new PipelineConfiguration("p2", definition, XContentType.JSON));
        pipelines.put("q1", new PipelineConfiguration("q1", definition, XContentType.JSON));
        IngestMetadata ingestMetadata = new IngestMetadata(pipelines);
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState previousClusterState = clusterState;
        var projectId = randomProjectIdOrDefault();
        clusterState = ClusterState.builder(clusterState)
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "p1"), notNullValue());
        assertThat(ingestService.getPipeline(projectId, "p2"), notNullValue());
        assertThat(ingestService.getPipeline(projectId, "q1"), notNullValue());

        // Delete pipeline matching wildcard
        DeletePipelineRequest deleteRequest = new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "p*");
        previousClusterState = clusterState;
        clusterState = executeDelete(projectId, deleteRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "p1"), nullValue());
        assertThat(ingestService.getPipeline(projectId, "p2"), nullValue());
        assertThat(ingestService.getPipeline(projectId, "q1"), notNullValue());

        // Exception if we used name which does not exist
        ClusterState finalClusterState = clusterState;
        assertThat(
            expectThrows(
                ResourceNotFoundException.class,
                () -> executeFailingDelete(
                    projectId,
                    new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "unknown"),
                    finalClusterState
                )
            ).getMessage(),
            equalTo("pipeline [unknown] is missing")
        );

        // match all wildcard works on last remaining pipeline
        DeletePipelineRequest matchAllDeleteRequest = new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "*");
        previousClusterState = clusterState;
        clusterState = executeDelete(projectId, matchAllDeleteRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "p1"), nullValue());
        assertThat(ingestService.getPipeline(projectId, "p2"), nullValue());
        assertThat(ingestService.getPipeline(projectId, "q1"), nullValue());

        // match all wildcard does not throw exception if none match
        executeDelete(projectId, matchAllDeleteRequest, clusterState);
    }

    public void testDeleteWithExistingUnmatchedPipelines() {
        IngestService ingestService = createWithProcessors();
        HashMap<String, PipelineConfiguration> pipelines = new HashMap<>();
        BytesArray definition = new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}""");
        pipelines.put("p1", new PipelineConfiguration("p1", definition, XContentType.JSON));
        IngestMetadata ingestMetadata = new IngestMetadata(pipelines);
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState previousClusterState = clusterState;
        var projectId = randomProjectIdOrDefault();
        clusterState = ClusterState.builder(clusterState)
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "p1"), notNullValue());

        ClusterState finalClusterState = clusterState;
        assertThat(
            expectThrows(
                ResourceNotFoundException.class,
                () -> executeFailingDelete(
                    projectId,
                    new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "z*"),
                    finalClusterState
                )
            ).getMessage(),
            equalTo("pipeline [z*] is missing")
        );
    }

    public void testDeleteWithIndexUsePipeline() {
        IngestService ingestService = createWithProcessors();
        PipelineConfiguration config = new PipelineConfiguration("_id", new BytesArray("""
            {"processors": [{"set" : {"field": "_field", "value": "_value"}}]}"""), XContentType.JSON);
        IngestMetadata ingestMetadata = new IngestMetadata(Map.of("_id", config));
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        for (int i = 0; i < randomIntBetween(2, 10); i++) {
            builder.put(
                IndexMetadata.builder("test" + i).settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(1).build(),
                true
            );
        }
        builder.putCustom(IngestMetadata.TYPE, ingestMetadata);
        ProjectMetadata project = builder.build();

        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build();
        ClusterState previousClusterState = clusterState;
        clusterState = ClusterState.builder(clusterState).putProjectMetadata(project).build();
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "_id"), notNullValue());

        DeletePipelineRequest deleteRequest = new DeletePipelineRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "_id");

        {
            // delete pipeline which is in used of default_pipeline
            IndexMetadata indexMetadata = IndexMetadata.builder("pipeline-index")
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "_id"))
                .numberOfShards(1)
                .numberOfReplicas(1)
                .build();
            ClusterState finalClusterState = ClusterState.builder(clusterState)
                .putProjectMetadata(ProjectMetadata.builder(project).put(indexMetadata, true).build())
                .build();
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> executeFailingDelete(projectId, deleteRequest, finalClusterState)
            );
            assertThat(e.getMessage(), containsString("default pipeline for 1 index(es) including [pipeline-index]"));
        }

        {
            // delete pipeline which is in used of final_pipeline
            IndexMetadata indexMetadata = IndexMetadata.builder("pipeline-index")
                .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "_id"))
                .numberOfShards(1)
                .numberOfReplicas(1)
                .build();
            ClusterState finalClusterState = ClusterState.builder(clusterState)
                .putProjectMetadata(ProjectMetadata.builder(project).put(indexMetadata, true).build())
                .build();
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> executeFailingDelete(projectId, deleteRequest, finalClusterState)
            );
            assertThat(e.getMessage(), containsString("final pipeline for 1 index(es) including [pipeline-index]"));
        }

        // Delete pipeline:
        previousClusterState = clusterState;
        clusterState = executeDelete(projectId, deleteRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "_id"), nullValue());
    }

    public void testGetPipelines() {
        Map<String, PipelineConfiguration> configs = new HashMap<>();
        configs.put("_id1", new PipelineConfiguration("_id1", new BytesArray("{\"processors\": []}"), XContentType.JSON));
        configs.put("_id2", new PipelineConfiguration("_id2", new BytesArray("{\"processors\": []}"), XContentType.JSON));

        assertThat(IngestService.innerGetPipelines(null, "_id1").isEmpty(), is(true));

        IngestMetadata ingestMetadata = new IngestMetadata(configs);
        List<PipelineConfiguration> pipelines = IngestService.innerGetPipelines(ingestMetadata, "_id1");
        assertThat(pipelines.size(), equalTo(1));
        assertThat(pipelines.get(0).getId(), equalTo("_id1"));

        pipelines = IngestService.innerGetPipelines(ingestMetadata, "_id1", "_id2");
        assertThat(pipelines.size(), equalTo(2));
        assertThat(pipelines.get(0).getId(), equalTo("_id1"));
        assertThat(pipelines.get(1).getId(), equalTo("_id2"));

        pipelines = IngestService.innerGetPipelines(ingestMetadata, "_id*");
        pipelines.sort(Comparator.comparing(PipelineConfiguration::getId));
        assertThat(pipelines.size(), equalTo(2));
        assertThat(pipelines.get(0).getId(), equalTo("_id1"));
        assertThat(pipelines.get(1).getId(), equalTo("_id2"));

        // get all variants: (no IDs or '*')
        pipelines = IngestService.innerGetPipelines(ingestMetadata);
        pipelines.sort(Comparator.comparing(PipelineConfiguration::getId));
        assertThat(pipelines.size(), equalTo(2));
        assertThat(pipelines.get(0).getId(), equalTo("_id1"));
        assertThat(pipelines.get(1).getId(), equalTo("_id2"));

        pipelines = IngestService.innerGetPipelines(ingestMetadata, "*");
        pipelines.sort(Comparator.comparing(PipelineConfiguration::getId));
        assertThat(pipelines.size(), equalTo(2));
        assertThat(pipelines.get(0).getId(), equalTo("_id1"));
        assertThat(pipelines.get(1).getId(), equalTo("_id2"));
    }

    public void testValidateProcessorTypeOnAllNodes() throws Exception {
        IngestService ingestService = createWithProcessors();
        var projectId = randomProjectIdOrDefault();
        PutPipelineRequest putRequest = putJsonPipelineRequest("pipeline-id", """
            {
              "processors": [
                {
                  "set": {
                    "field": "_field",
                    "value": "_value",
                    "tag": "tag1"
                  }
                },
                {
                  "remove": {
                    "field": "_field",
                    "tag": "tag2"
                  }
                }
              ]
            }""");
        var pipelineConfig = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();

        DiscoveryNode node1 = DiscoveryNodeUtils.create("_node_id1", buildNewFakeTransportAddress(), Map.of(), Set.of());
        DiscoveryNode node2 = DiscoveryNodeUtils.create("_node_id2", buildNewFakeTransportAddress(), Map.of(), Set.of());
        Map<DiscoveryNode, IngestInfo> ingestInfos = new HashMap<>();
        ingestInfos.put(node1, new IngestInfo(List.of(new ProcessorInfo("set"), new ProcessorInfo("remove"))));
        ingestInfos.put(node2, new IngestInfo(List.of(new ProcessorInfo("set"))));

        ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> ingestService.validatePipeline(ingestInfos, projectId, putRequest.getId(), pipelineConfig)
        );
        assertEquals("Processor type [remove] is not installed on node [" + node2 + "]", e.getMessage());
        assertEquals("remove", e.getMetadata("es.processor_type").get(0));
        assertEquals("tag2", e.getMetadata("es.processor_tag").get(0));

        var pipelineConfig2 = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();
        ingestInfos.put(node2, new IngestInfo(List.of(new ProcessorInfo("set"), new ProcessorInfo("remove"))));
        ingestService.validatePipeline(ingestInfos, projectId, putRequest.getId(), pipelineConfig2);
    }

    public void testValidateConfigurationExceptions() {
        IngestService ingestService = createWithProcessors(Map.of("fail_validation", (factories, tag, description, config, projectId) -> {
            // ordinary validation issues happen at processor construction time
            throw newConfigurationException("fail_validation", tag, "no_property_name", "validation failure reason");
        }));
        var projectId = randomProjectIdOrDefault();
        PutPipelineRequest putRequest = putJsonPipelineRequest("pipeline-id", """
            {
              "processors": [
                {
                  "fail_validation": {
                  }
                }
              ]
            }""");
        var pipelineConfig = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();

        // other validation actually consults this map, but this validation does not. however, it must not be empty.
        DiscoveryNode node1 = DiscoveryNodeUtils.create("_node_id1", buildNewFakeTransportAddress(), Map.of(), Set.of());
        Map<DiscoveryNode, IngestInfo> ingestInfos = new HashMap<>();
        ingestInfos.put(node1, new IngestInfo(List.of()));

        ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> ingestService.validatePipeline(ingestInfos, projectId, putRequest.getId(), pipelineConfig)
        );
        assertEquals("[no_property_name] validation failure reason", e.getMessage());
        assertEquals("fail_validation", e.getMetadata("es.processor_type").get(0));
    }

    public void testValidateExtraValidationConfigurationExceptions() {
        IngestService ingestService = createWithProcessors(
            Map.of("fail_extra_validation", (factories, tag, description, config, projectId) -> {
                // 'extra validation' issues happen post- processor construction time
                return new FakeProcessor("fail_extra_validation", tag, description, ingestDocument -> {}) {
                    @Override
                    public void extraValidation() throws Exception {
                        throw newConfigurationException(
                            "fail_extra_validation",
                            tag,
                            "no_property_name",
                            "extra validation failure reason"
                        );
                    }
                };
            })
        );
        var projectId = randomProjectIdOrDefault();
        PutPipelineRequest putRequest = putJsonPipelineRequest("pipeline-id", """
            {
              "processors": [
                {
                  "fail_extra_validation": {
                  }
                }
              ]
            }""");
        var pipelineConfig = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();

        // other validation actually consults this map, but this validation does not. however, it must not be empty.
        DiscoveryNode node1 = DiscoveryNodeUtils.create("_node_id1", buildNewFakeTransportAddress(), Map.of(), Set.of());
        Map<DiscoveryNode, IngestInfo> ingestInfos = new HashMap<>();
        ingestInfos.put(node1, new IngestInfo(List.of()));

        ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> ingestService.validatePipeline(ingestInfos, projectId, putRequest.getId(), pipelineConfig)
        );
        assertEquals("[no_property_name] extra validation failure reason", e.getMessage());
        assertEquals("fail_extra_validation", e.getMetadata("es.processor_type").get(0));
    }

    public void testValidatePipelineName() throws Exception {
        var projectId = randomProjectIdOrDefault();
        IngestService ingestService = createWithProcessors();
        for (Character badChar : List.of('\\', '/', '*', '?', '"', '<', '>', '|', ' ', ',')) {
            PutPipelineRequest putRequest = new PutPipelineRequest(
                TimeValue.timeValueSeconds(10),
                AcknowledgedRequest.DEFAULT_ACK_TIMEOUT,
                "_id",
                new BytesArray("""
                    {"description":"test processor","processors":[{"set":{"field":"_field","value":"_value"}}]}"""),
                XContentType.JSON
            );
            var pipelineConfig = XContentHelper.convertToMap(putRequest.getSource(), false, putRequest.getXContentType()).v2();
            DiscoveryNode node1 = DiscoveryNodeUtils.create("_node_id1", buildNewFakeTransportAddress(), Map.of(), Set.of());
            Map<DiscoveryNode, IngestInfo> ingestInfos = new HashMap<>();
            ingestInfos.put(node1, new IngestInfo(List.of(new ProcessorInfo("set"))));
            final String name = randomAlphaOfLength(5) + badChar + randomAlphaOfLength(5);
            ingestService.validatePipeline(ingestInfos, projectId, name, pipelineConfig);
            assertWarnings(
                "Pipeline name ["
                    + name
                    + "] will be disallowed in a future version for the following reason: must not contain the following characters"
                    + " [' ','\"','*',',','/','<','>','?','\\','|']"
            );
        }
    }

    public void testExecuteIndexPipelineExistsButFailedParsing() {
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> new AbstractProcessor("mock", "description") {
                @Override
                public IngestDocument execute(IngestDocument ingestDocument) {
                    throw new IllegalStateException("error");
                }

                @Override
                public String getType() {
                    return null;
                }
            })
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        String id = "_id";
        PutPipelineRequest putRequest = putJsonPipelineRequest(id, "{\"processors\": [{\"mock\" : {}}]}");
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final SetOnce<Boolean> failure = new SetOnce<>();

        BulkRequest bulkRequest = new BulkRequest();
        final IndexRequest indexRequest1 = new IndexRequest("_index").id("_id1")
            .source(Map.of())
            .setPipeline("_none")
            .setFinalPipeline("_none");
        bulkRequest.add(indexRequest1);
        IndexRequest indexRequest2 = new IndexRequest("_index").id("_id2").source(Map.of()).setPipeline(id).setFinalPipeline("_none");
        bulkRequest.add(indexRequest2);

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;

        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = (slot, e, status) -> {
            assertThat(e.getCause(), instanceOf(IllegalStateException.class));
            assertThat(e.getCause().getMessage(), equalTo("error"));
            failure.set(true);
            assertThat(slot, equalTo(1));
            assertThat(status, equalTo(fsStatus));
        };

        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        ingestService.executeBulkRequest(
            projectId,
            bulkRequest.numberOfActions(),
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        assertTrue(failure.get());
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteBulkPipelineDoesNotExist() {
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> mockCompoundProcessor())
        );

        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        BulkRequest bulkRequest = new BulkRequest();

        IndexRequest indexRequest1 = new IndexRequest("_index").id("_id1").source(Map.of()).setPipeline("_none").setFinalPipeline("_none");
        bulkRequest.add(indexRequest1);
        IndexRequest indexRequest2 = new IndexRequest("_index").id("_id2").source(Map.of()).setPipeline("_id").setFinalPipeline("_none");
        bulkRequest.add(indexRequest2);
        IndexRequest indexRequest3 = new IndexRequest("_index").id("_id3")
            .source(Map.of())
            .setPipeline("does_not_exist")
            .setFinalPipeline("_none");
        bulkRequest.add(indexRequest3);
        @SuppressWarnings("unchecked")
        TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;

        ingestService.executeBulkRequest(
            projectId,
            bulkRequest.numberOfActions(),
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(failureHandler, times(1)).apply(
            argThat(item -> item == 2),
            argThat(iae -> "pipeline with id [does_not_exist] does not exist".equals(iae.getMessage())),
            argThat(fsStatus::equals)
        );
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteSuccess() {
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> mockCompoundProcessor())
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
    }

    /**
     * The source that the pipelines left of a document goes to the writer of the caller, on a request that still holds the
     * source that it came with, and what the writer makes of it is the source of the request from there on. The writer is
     * not asked for a document that was dropped or that failed.
     */
    public void testExecuteWithSourceWriter() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("added", ingestDocument.getFieldValue("original", String.class) + "!")
                ),
                "drop",
                (factories, tag, description, config, projectId) -> new AbstractProcessor(tag, description) {
                    @Override
                    public IngestDocument execute(IngestDocument ingestDocument) {
                        return null;
                    }

                    @Override
                    public String getType() {
                        return "drop";
                    }
                },
                "fail",
                (factories, tag, description, config, projectId) -> new FakeProcessor("fail", tag, description, ingestDocument -> {
                    throw new IllegalStateException("failing");
                })
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("set", "{\"processors\": [{\"set\" : {}}]}"), clusterState);
        clusterState = executePut(projectId, putJsonPipelineRequest("drop", "{\"processors\": [{\"drop\" : {}}]}"), clusterState);
        clusterState = executePut(projectId, putJsonPipelineRequest("fail", "{\"processors\": [{\"fail\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        final IndexRequest kept = new IndexRequest("_index").id("kept")
            .source(Map.of("original", "a"))
            .setPipeline("set")
            .setFinalPipeline("_none");
        final IndexRequest dropped = new IndexRequest("_index").id("dropped")
            .source(Map.of("original", "b"))
            .setPipeline("drop")
            .setFinalPipeline("_none");
        final IndexRequest failed = new IndexRequest("_index").id("failed")
            .source(Map.of("original", "c"))
            .setPipeline("fail")
            .setFinalPipeline("_none");
        final IndexRequest unpiped = new IndexRequest("_index").id("unpiped")
            .source(Map.of("original", "d"))
            .setPipeline("_none")
            .setFinalPipeline("_none");

        final List<String> written = new ArrayList<>();
        final List<Integer> droppedSlots = new ArrayList<>();
        final List<Integer> failedSlots = new ArrayList<>();
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            4,
            List.of(kept, dropped, failed, unpiped),
            droppedSlots::add,
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (slot, e, status) -> failedSlots.add(slot),
            IngestMemoryAccountant.NOOP,
            (request, source) -> {
                written.add(request.id());
                assertEquals("the request holds its original source", Map.of("original", "a"), request.sourceAsMap());
                assertEquals(Map.of("original", "a", "added", "a!"), source);
                request.source(Map.of("written", "by the writer"));
                return request.indexSource().byteLength();
            },
            listener
        );
        verify(listener, times(1)).onResponse(null);
        assertEquals(List.of("kept"), written);
        assertEquals(List.of(1), droppedSlots);
        assertEquals(List.of(2), failedSlots);
        assertEquals(Map.of("written", "by the writer"), kept.sourceAsMap());
        assertEquals(Map.of("original", "d"), unpiped.sourceAsMap());
    }

    /**
     * A writer that cannot write the source of a document fails that document, as a source that cannot be serialized does, and the
     * request is given the source that it had, even if the writer had set another before it failed.
     */
    public void testExecuteWithFailingSourceWriter() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("added", "b")
                )
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("_id", "{\"processors\": [{\"set\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of("original", "a"))
            .setPipeline("_id")
            .setFinalPipeline("_none");
        final List<Exception> failures = new ArrayList<>();
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> fail("Should not be dropping documents"),
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (slot, e, status) -> failures.add(e),
            IngestMemoryAccountant.NOOP,
            (request, source) -> {
                // fails after it has set a source, which the request must not be left with
                request.source(Map.of("partial", "write"));
                throw new IllegalArgumentException("cannot write");
            },
            listener
        );
        verify(listener, times(1)).onResponse(null);
        assertEquals(1, failures.size());
        assertEquals("cannot write", ExceptionsHelper.unwrapCause(failures.getFirst()).getMessage());
        assertEquals(Map.of("original", "a"), indexRequest.sourceAsMap());
    }

    /**
     * The growth of the source that a writer left, by the size that the writer returns, is what is charged to the memory
     * accountant, and if that is rejected the document fails and the request is given its original source again.
     */
    public void testExecuteWithSourceWriterRejectedByMemoryAccountant() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("added", "b")
                )
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("_id", "{\"processors\": [{\"set\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of("original", "a"))
            .setPipeline("_id")
            .setFinalPipeline("_none");
        final long originalLength = indexRequest.indexSource().byteLength();
        final String padding = "x".repeat(100);
        final List<Long> charged = new ArrayList<>();
        final List<Exception> failures = new ArrayList<>();
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> fail("Should not be dropping documents"),
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (slot, e, status) -> failures.add(e),
            bytes -> {
                charged.add(bytes);
                throw new EsRejectedExecutionException("rejected");
            },
            (request, source) -> request.source(Map.of("padding", padding)).indexSource().byteLength(),
            listener
        );
        verify(listener, times(1)).onResponse(null);
        final long writtenLength = new IndexRequest("_index").source(Map.of("padding", padding)).indexSource().byteLength();
        assertEquals(List.of(writtenLength - originalLength), charged);
        assertEquals(1, failures.size());
        assertThat(failures.getFirst(), instanceOf(EsRejectedExecutionException.class));
        assertEquals(Map.of("original", "a"), indexRequest.sourceAsMap());
        assertEquals(originalLength, indexRequest.indexSource().byteLength());
    }

    /**
     * The size that a writer returns is what the document is taken to occupy, whatever the request holds: a writer may keep the
     * source elsewhere and leave the request as it was. Only growth over the original source is charged.
     */
    public void testExecuteChargesTheSizeThatTheSourceWriterReturns() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("added", "b")
                )
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("_id", "{\"processors\": [{\"set\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final long originalLength = new IndexRequest("_index").source(Map.of("original", "a")).indexSource().byteLength();
        for (long reported : new long[] { originalLength + 1234, originalLength, originalLength - 1, 0 }) {
            // a request of its own each time: one that has been through its pipelines does not run them again
            final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
                .source(Map.of("original", "a"))
                .setPipeline("_id")
                .setFinalPipeline("_none");
            final List<Long> charged = new ArrayList<>();
            final AtomicInteger written = new AtomicInteger();
            @SuppressWarnings("unchecked")
            final ActionListener<Void> listener = mock(ActionListener.class);
            ingestService.executeBulkRequest(
                projectId,
                1,
                List.of(indexRequest),
                indexReq -> fail("Should not be dropping documents"),
                (s) -> false,
                (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
                (slot, e, status) -> fail("Should not be failing documents"),
                charged::add,
                // keeps the source elsewhere, as a writer that encodes it into a batch does
                (request, source) -> {
                    written.incrementAndGet();
                    return reported;
                },
                listener
            );
            verify(listener, times(1)).onResponse(null);
            assertEquals(1, written.get());
            assertEquals(reported > originalLength ? List.of(reported - originalLength) : List.of(), charged);
            assertEquals(Map.of("original", "a"), indexRequest.sourceAsMap());
        }
    }

    /**
     * The bytes that a pipeline is said to have produced come from the size that the writer returns, like the memory that is
     * charged for the document does. A writer may keep the source elsewhere and leave the request as it was, and the size of the
     * request would then only say how large the document was before its pipelines ran.
     */
    public void testStatsCountTheSizeThatTheSourceWriterReturns() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("added", "b")
                )
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("_id", "{\"processors\": [{\"set\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of("original", "a"))
            .setPipeline("_id")
            .setFinalPipeline("_none");
        final long ingested = indexRequest.ramBytesUsed();
        final long originalLength = indexRequest.indexSource().byteLength();
        final long reported = randomFrom(0L, originalLength - 1, originalLength + 1234);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> fail("Should not be dropping documents"),
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (slot, e, status) -> fail("Should not be failing documents"),
            bytes -> {},
            // keeps the source elsewhere, as a writer that encodes it into a batch does
            (request, source) -> reported,
            listener
        );
        verify(listener, times(1)).onResponse(null);
        assertEquals(originalLength, indexRequest.indexSource().byteLength());
        assertPipelineStats(
            ingestService.stats().pipelineStats(),
            projectId,
            "_id",
            1,
            0,
            0,
            ingested,
            ingested - originalLength + reported
        );
    }

    public void testExecuteSelfReferenceFailures() {
        Processor.Factory selfRefProcessor = (factories, tag, description, config, projectId) -> {
            boolean ingestMetadata = Boolean.TRUE.equals(config.remove("ingest_metadata"));
            return new FakeProcessor("self_ref", tag, description, ingestDocument -> {
                Map<String, Object> selfReference = new HashMap<>();
                selfReference.put("self", selfReference);
                if (ingestMetadata) {
                    ingestDocument.getIngestMetadata().put("self", selfReference);
                } else {
                    ingestDocument.setFieldValue("self", selfReference);
                }
                ingestDocument.doNoSelfReferencesCheck(true);
            });
        };
        IngestService ingestService = createWithProcessors(Map.of("self_ref", selfRefProcessor));
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(
            projectId,
            putJsonPipelineRequest("source_self_ref", "{\"processors\": [{\"self_ref\" : {}}]}"),
            clusterState
        );
        clusterState = executePut(
            projectId,
            putJsonPipelineRequest("ingest_metadata_self_ref", "{\"processors\": [{\"self_ref\" : {\"ingest_metadata\": true}}]}"),
            clusterState
        );
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest("_index").id("_id1").source(Map.of()).setPipeline("source_self_ref").setFinalPipeline("_none"));
        bulkRequest.add(
            new IndexRequest("_index").id("_id2").source(Map.of()).setPipeline("ingest_metadata_self_ref").setFinalPipeline("_none")
        );
        boolean[] failures = new boolean[2];
        List<String> expectedMessages = List.of(
            "Iterable object is self-referencing itself (source document)",
            "Iterable object is self-referencing itself (ingest metadata)"
        );
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = (slot, e, status) -> {
            failures[slot] = true;
            assertThat(e, instanceOf(IngestPipelineException.class));
            assertThat(e.getCause(), instanceOf(IllegalArgumentException.class));
            assertThat(e.getCause().getCause(), instanceOf(IllegalArgumentException.class));
            assertThat(e.getCause().getCause().getMessage(), equalTo(expectedMessages.get(slot)));
            assertThat(status, equalTo(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN));
        };
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            bulkRequest.numberOfActions(),
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> null,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        assertTrue(failures[0]);
        assertTrue(failures[1]);
        verify(listener, times(1)).onResponse(null);
    }

    /**
     * A pipeline processor runs another pipeline and, when that pipeline only has synchronous processors, calls its handler back on the
     * calling thread. If writing the finished document back onto the index request then fails (here because the document holds a value
     * that cannot be serialized), the document must fail exactly once, and no processor or pipeline may have its metrics finished twice.
     */
    public void testSourceWriteFailureAfterInlinePipelineProcessor() throws Exception {
        // the pipeline processor resolves the pipeline to call through IngestService#getPipeline(String), which needs a project resolver
        // that the IngestService used by these tests does not have, so a mock answers with the real pipeline instead
        final Pipeline[] pipelineToReturn = new Pipeline[1];
        final IngestService pipelineIngestService = mock(IngestService.class);
        when(pipelineIngestService.getPipeline(anyString())).thenAnswer(inv -> pipelineToReturn[0]);
        IngestService ingestService = createWithProcessors(
            Map.of(
                "pipeline",
                (factories, tag, description, config, projectId) -> new PipelineProcessor(
                    tag,
                    description,
                    (params) -> new TemplateScript(params) {
                        @Override
                        public String execute() {
                            return "inner";
                        }
                    },
                    false,
                    pipelineIngestService
                ),
                "unwritable",
                // a Character, as a script could produce with charAt, has no XContent writer
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "unwritable",
                    tag,
                    description,
                    ingestDocument -> ingestDocument.setFieldValue("char", 'x')
                )
            )
        );
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putJsonPipelineRequest("outer", "{\"processors\": [{\"pipeline\" : {}}]}"), clusterState);
        clusterState = executePut(projectId, putJsonPipelineRequest("inner", "{\"processors\": [{\"unwritable\" : {}}]}"), clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        pipelineToReturn[0] = ingestService.getPipeline(projectId, "inner");

        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("outer")
            .setFinalPipeline("_none");
        final AtomicInteger failureCount = new AtomicInteger();
        final AtomicInteger completionCount = new AtomicInteger();
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> null,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (slot, e, status) -> {
                failureCount.incrementAndGet();
                assertThat(e, instanceOf(IllegalArgumentException.class));
                assertThat(e.getMessage(), containsString("cannot write xcontent for unknown value of type class java.lang.Character"));
            },
            IngestMemoryAccountant.NOOP,
            ActionListener.running(completionCount::incrementAndGet)
        );
        assertThat(failureCount.get(), equalTo(1));
        assertThat(completionCount.get(), equalTo(1));

        // every metric is finished exactly once, and no processor or pipeline counts the failure as its own
        final IngestStats ingestStats = ingestService.stats();
        assertStats(ingestStats.totalStats(), 1, 1, 0);
        assertStats(getPipeline(ingestStats.pipelineStats(), projectId, "outer").stats(), 1, 0, 0);
        assertStats(getPipeline(ingestStats.pipelineStats(), projectId, "inner").stats(), 1, 0, 0);
        assertProcessorStats(0, ingestStats, projectId, "outer", 1, 0, 0);
        assertProcessorStats(0, ingestStats, projectId, "inner", 1, 0, 0);
    }

    public void testDynamicTemplates() throws Exception {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    "",
                    "",
                    (ingestDocument) -> ingestDocument.setFieldValue("_dynamic_templates", Map.of("foo", "bar", "foo.bar", "baz"))
                )
            )
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"set\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        CountDownLatch latch = new CountDownLatch(1);
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = (v, e, s) -> {
            throw new AssertionError("must never fail", e);
        };
        final ActionListener<Void> listener = ActionListener.running(latch::countDown);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        latch.await();
        assertThat(indexRequest.getDynamicTemplates(), equalTo(Map.of("foo", "bar", "foo.bar", "baz")));
    }

    public void testExecuteEmptyPipeline() throws Exception {
        IngestService ingestService = createWithProcessors(Map.of());
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", """
            {"processors": [], "description": "_description"}""");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecutePropagateAllMetadataUpdates() throws Exception {
        final CompoundProcessor processor = mockCompoundProcessor();
        IngestService ingestService = createWithProcessors(Map.of("mock", (factories, tag, description, config, projectId) -> processor));
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final long newVersion = randomLong();
        final String versionType = randomFrom("internal", "external", "external_gt", "external_gte");
        final long ifSeqNo = randomNonNegativeLong();
        final long ifPrimaryTerm = randomNonNegativeLong();
        doAnswer((InvocationOnMock invocationOnMock) -> {
            IngestDocument ingestDocument = (IngestDocument) invocationOnMock.getArguments()[0];
            for (IngestDocument.Metadata metadata : IngestDocument.Metadata.values()) {
                if (metadata == IngestDocument.Metadata.VERSION) {
                    ingestDocument.setFieldValue(metadata.getFieldName(), newVersion);
                } else if (metadata == IngestDocument.Metadata.VERSION_TYPE) {
                    ingestDocument.setFieldValue(metadata.getFieldName(), versionType);
                } else if (metadata == IngestDocument.Metadata.IF_SEQ_NO) {
                    ingestDocument.setFieldValue(metadata.getFieldName(), ifSeqNo);
                } else if (metadata == IngestDocument.Metadata.IF_PRIMARY_TERM) {
                    ingestDocument.setFieldValue(metadata.getFieldName(), ifPrimaryTerm);
                } else if (metadata == IngestDocument.Metadata.DYNAMIC_TEMPLATES) {
                    ingestDocument.setFieldValue(metadata.getFieldName(), Map.of("foo", "bar"));
                } else if (metadata == IngestDocument.Metadata.TYPE) {
                    // can't update _type
                } else {
                    ingestDocument.setFieldValue(metadata.getFieldName(), "update" + metadata.getFieldName());
                }
            }

            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer<IngestDocument, Exception>) invocationOnMock.getArguments()[1];
            handler.accept(ingestDocument, null);
            return null;
        }).when(processor).execute(any(), any());
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(any(), any());
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
        assertThat(indexRequest.index(), equalTo("update_index"));
        assertThat(indexRequest.id(), equalTo("update_id"));
        assertThat(indexRequest.routing(), equalTo("update_routing"));
        assertThat(indexRequest.version(), equalTo(newVersion));
        assertThat(indexRequest.versionType(), equalTo(VersionType.fromString(versionType)));
        assertThat(indexRequest.ifSeqNo(), equalTo(ifSeqNo));
        assertThat(indexRequest.ifPrimaryTerm(), equalTo(ifPrimaryTerm));
    }

    public void testExecuteFailure() throws Exception {
        final CompoundProcessor processor = mockCompoundProcessor();
        IngestService ingestService = createWithProcessors(
            Map.of(
                "mock",
                (factories, tag, description, config, projectId) -> processor,
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor("set", "", "", (ingestDocument) -> fail())
            )
        );
        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        // given that set -> fail() above, it's a failure if a document executes against this pipeline
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"set\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest1, clusterState);
        clusterState = executePut(projectId, putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id1")
            .setFinalPipeline("_id2");
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verify(failureHandler, times(1)).apply(eq(0), any(RuntimeException.class), eq(fsStatus));
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteSuccessWithOnFailure() throws Exception {
        final Processor processor = mock(Processor.class);
        when(processor.getType()).thenReturn("mock_processor_type");
        when(processor.getTag()).thenReturn("mock_processor_tag");
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(null, new RuntimeException());
            return null;
        }).when(processor).execute(eqIndexTypeId(Map.of()), any());

        final Processor onFailureProcessor = mock(Processor.class);
        doAnswer(args -> {
            IngestDocument ingestDocument = (IngestDocument) args.getArguments()[0];
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(ingestDocument, null);
            return null;
        }).when(onFailureProcessor).execute(eqIndexTypeId(Map.of()), any());

        final CompoundProcessor compoundProcessor = new CompoundProcessor(
            false,
            List.of(processor),
            List.of(new CompoundProcessor(onFailureProcessor))
        );
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> compoundProcessor)
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteFailureWithNestedOnFailure() throws Exception {
        final Processor processor = mock(Processor.class);
        when(processor.isAsync()).thenReturn(true);
        final Processor onFailureProcessor = mock(Processor.class);
        when(onFailureProcessor.isAsync()).thenReturn(true);
        final Processor onFailureOnFailureProcessor = mock(Processor.class);
        when(onFailureOnFailureProcessor.isAsync()).thenReturn(true);
        final List<Processor> processors = List.of(onFailureProcessor);
        final List<Processor> onFailureProcessors = List.of(onFailureOnFailureProcessor);
        final CompoundProcessor compoundProcessor = new CompoundProcessor(
            false,
            List.of(processor),
            List.of(new CompoundProcessor(false, processors, onFailureProcessors))
        );
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> compoundProcessor)
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        doThrow(new RuntimeException()).when(onFailureOnFailureProcessor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        doThrow(new RuntimeException()).when(onFailureProcessor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;

        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verify(failureHandler, times(1)).apply(eq(0), any(RuntimeException.class), eq(fsStatus));
        verify(listener, times(1)).onResponse(null);
    }

    public void testBulkRequestExecutionWithFailures() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        String pipelineId = "_id";

        int numRequest = scaledRandomIntBetween(8, 64);
        int numIndexRequests = 0;
        for (int i = 0; i < numRequest; i++) {
            DocWriteRequest<?> request;
            if (randomBoolean()) {
                if (randomBoolean()) {
                    request = new DeleteRequest("_index", "_id");
                } else {
                    request = new UpdateRequest("_index", "_id");
                }
            } else {
                IndexRequest indexRequest = new IndexRequest("_index").id("_id").setPipeline(pipelineId).setFinalPipeline("_none");
                indexRequest.source(Requests.INDEX_CONTENT_TYPE, "field1", "value1");
                request = indexRequest;
                numIndexRequests++;
            }
            bulkRequest.add(request);
        }

        CompoundProcessor processor = mock(CompoundProcessor.class);
        when(processor.isAsync()).thenReturn(true);
        when(processor.getProcessors()).thenReturn(List.of(mock(Processor.class)));
        Exception error = new RuntimeException();
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(null, error);
            return null;
        }).when(processor).execute(any(), any());
        IngestService ingestService = createWithProcessors(Map.of("mock", (factories, tag, description, config, projectId) -> processor));
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        @SuppressWarnings("unchecked")
        TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> requestItemErrorHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        Boolean noRedirect = randomBoolean() ? false : null;
        IndexDocFailureStoreStatus fsStatus = noRedirect == null
            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
            : IndexDocFailureStoreStatus.NOT_ENABLED;

        ingestService.executeBulkRequest(
            projectId,
            numRequest,
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> noRedirect,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            requestItemErrorHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        verify(requestItemErrorHandler, times(numIndexRequests)).apply(anyInt(), argThat(e -> e.getCause().equals(error)), eq(fsStatus));
        verify(listener, times(1)).onResponse(null);
    }

    public void testBulkRequestExecutionWithInvalidJsonDocument() throws Exception {
        // Test that when a document with invalid JSON (e.g., duplicate keys) is in a bulk request with a pipeline,
        // the invalid document fails gracefully without causing the entire bulk request to fail.
        BulkRequest bulkRequest = new BulkRequest();
        String pipelineId = "_id";

        // Valid document that should succeed
        IndexRequest validRequest = new IndexRequest("_index").id("valid").setPipeline(pipelineId).setFinalPipeline("_none");
        validRequest.source(Requests.INDEX_CONTENT_TYPE, "field1", "value1");
        validRequest.setListExecutedPipelines(true);
        bulkRequest.add(validRequest);

        // Invalid document with missing closing brace
        String invalidJson = "{\"invalid\":\"json\"";
        IndexRequest invalidRequest = new IndexRequest("_index").id("invalid").setPipeline(pipelineId).setFinalPipeline("_none");
        invalidRequest.source(new BytesArray(invalidJson), XContentType.JSON);
        bulkRequest.add(invalidRequest);

        // Another valid document that should succeed
        IndexRequest validRequest2 = new IndexRequest("_index").id("valid2").setPipeline(pipelineId).setFinalPipeline("_none");
        validRequest2.source(Requests.INDEX_CONTENT_TYPE, "field2", "value2");
        validRequest2.setListExecutedPipelines(true);
        bulkRequest.add(validRequest2);

        // Invalid document with duplicated keys
        String invalidJson2 = "{\"@timestamp\":\"2024-06-01T00:00:00Z\",\"@timestamp\":\"2024-06-01T00:00:00Z\"}";
        IndexRequest invalidRequest2 = new IndexRequest("_index").id("invalid").setPipeline(pipelineId).setFinalPipeline("_none");
        invalidRequest2.source(new BytesArray(invalidJson2), XContentType.JSON);
        bulkRequest.add(invalidRequest2);

        final Processor processor = mock(Processor.class);
        when(processor.getType()).thenReturn("mock");
        when(processor.getTag()).thenReturn("mockTag");
        doAnswer(args -> {
            BiConsumer<IngestDocument, Exception> handler = args.getArgument(1);
            handler.accept(RandomDocumentPicks.randomIngestDocument(random()), null);
            return null;
        }).when(processor).execute(any(), any());

        IngestService ingestService = createWithProcessors(Map.of("mock", (factories, tag, description, config, projectId) -> processor));
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> requestItemErrorHandler = mock();
        final ActionListener<Void> listener = mock();

        ingestService.executeBulkRequest(
            projectId,
            4,
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not redirect to failure store"),
            requestItemErrorHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        // The invalid documents should fail with a parsing error
        verify(requestItemErrorHandler).apply(
            eq(1), // slot 1 is the invalid document
            argThat(e -> e instanceof XContentParseException),
            eq(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN)
        );
        verify(requestItemErrorHandler).apply(
            eq(3), // slot 3 is the other invalid document
            argThat(e -> e instanceof XContentParseException),
            eq(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN)
        );

        // The bulk listener should still be called with success
        verify(listener).onResponse(null);
        assertStats(ingestService.stats().totalStats(), 4, 2, 0);
        // Verify that the valid documents were processed (they should have their pipelines executed)
        assertThat(validRequest.getExecutedPipelines(), equalTo(List.of(pipelineId)));
        assertThat(validRequest2.getExecutedPipelines(), equalTo(List.of(pipelineId)));
    }

    public void testRerouteUsesDestinationTemplatePipelines() throws Exception {
        String systemStream = ".events-system";
        var descriptor = new SystemDataStreamDescriptor(
            systemStream,
            "system events",
            SystemDataStreamDescriptor.Type.EXTERNAL_UNMANAGED,
            null,
            Map.of(),
            List.of("test"),
            "test",
            null
        );
        var systemIndices = new SystemIndices(List.of(new SystemIndices.Feature("test", "test feature", List.of(), List.of(descriptor))));
        IngestService ingestService = createWithProcessors(
            Map.of(
                "route",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "route",
                    tag,
                    description,
                    doc -> doc.reroute(doc.getFieldValue("destination", String.class))
                )
            ),
            DataStream.DATA_STREAM_FAILURE_STORE_FEATURE::equals,
            FailureStoreMetrics.NOOP,
            systemIndices
        );
        var projectId = randomProjectIdOrDefault();
        var templateSettings = Settings.builder().put(IndexSettings.FINAL_PIPELINE.getKey(), "events-final").build();
        var project = ProjectMetadata.builder(projectId)
            .put(
                "events",
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of("events-*", ".events-*"))
                    .priority(100L)
                    .template(new Template(templateSettings, null, null))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                    .build()
            )
            .put(
                "system-events",
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of(systemStream))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                    .build()
            );
        var initialState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(project).build();
        var missing = executePut(projectId, putJsonPipelineRequest("route", "{\"processors\":[{\"route\":{}}]}"), initialState);
        missing = executePut(projectId, putJsonPipelineRequest("events-final", "{\"processors\":[]}"), missing);
        var backing = IndexMetadata.builder(DataStream.getDefaultBackingIndexName(systemStream, 1))
            .settings(settings(IndexVersion.current()).put(IndexMetadata.INDEX_HIDDEN_SETTING.getKey(), true))
            .system(true)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        var stream = DataStream.builder(
            systemStream,
            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backing.getIndex())).setRolloverOnWrite(true).build()
        ).setGeneration(1).setSystem(true).setHidden(true).build();
        var lazy = ClusterState.builder(missing)
            .putProjectMetadata(ProjectMetadata.builder(missing.metadata().getProject(projectId)).put(backing, false).put(stream))
            .build();

        for (var state : List.of(missing, lazy)) {
            ingestService.applyClusterState(new ClusterChangedEvent("test", state, initialState));
            var simulated = new SimulateIngestService(ingestService, new SimulateBulkRequest(Map.of(), Map.of(), Map.of(), Map.of(), null));
            for (var service : List.of(ingestService, simulated)) {
                var regularRequest = requestToReroute("events-app");
                var systemRequest = requestToReroute(systemStream);
                var listener = new PlainActionFuture<Void>();
                service.executeBulkRequest(
                    projectId,
                    2,
                    List.of(regularRequest, systemRequest),
                    slot -> fail("document was dropped"),
                    index -> null,
                    (slot, index, error) -> fail(error),
                    (slot, error, status) -> fail(error),
                    IngestMemoryAccountant.NOOP,
                    listener
                );
                listener.actionGet();
                assertEquals(List.of("route", "events-final"), regularRequest.getExecutedPipelines());
                assertEquals(systemStream, systemRequest.index());
                assertEquals(List.of("route"), systemRequest.getExecutedPipelines());
            }
        }
    }

    private static IndexRequest requestToReroute(String destination) {
        var request = new IndexRequest("source").source(Map.of("destination", destination))
            .setPipeline("route")
            .setFinalPipeline(NOOP_PIPELINE_NAME);
        request.setListExecutedPipelines(true);
        return request;
    }

    public void testExecuteFailureRedirection() throws Exception {
        final CompoundProcessor processor = mockCompoundProcessor();
        IngestService ingestService = createWithProcessors(
            Map.of(
                "mock",
                (factories, tag, description, config, projectId) -> processor,
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor("set", "", "", (ingestDocument) -> fail())
            )
        );
        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        // given that set -> fail() above, it's a failure if a document executes against this pipeline
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"set\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest1, clusterState);
        clusterState = executePut(projectId, putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id1")
            .setFinalPipeline("_id2");
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        final Function<String, Boolean> redirectCheck = (idx) -> indexRequest.index().equals(idx);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, String, Exception> redirectHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            redirectCheck,
            redirectHandler,
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verify(redirectHandler, times(1)).apply(eq(0), eq(indexRequest.index()), any(RuntimeException.class));
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
    }

    public void testFailureRedirectionWithoutNodeFeatureEnabled() throws Exception {
        final CompoundProcessor processor = mockCompoundProcessor();
        IngestService ingestService = createWithProcessors(
            Map.of(
                "mock",
                (factories, tag, description, config, projectId) -> processor,
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor("set", "", "", (ingestDocument) -> fail())
            ),
            Predicates.never()
        );
        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        // given that set -> fail() above, it's a failure if a document executes against this pipeline
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"set\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest1, clusterState);
        clusterState = executePut(projectId, putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id1")
            .setFinalPipeline("_id2");
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        final Function<String, Boolean> redirectCheck = (idx) -> indexRequest.index().equals(idx);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, String, Exception> redirectHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            redirectCheck,
            redirectHandler,
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verifyNoInteractions(redirectHandler);
        verify(failureHandler, times(1)).apply(
            eq(0),
            any(RuntimeException.class),
            eq(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN)
        );
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteFailureStatusOnFailureWithoutRedirection() throws Exception {
        final CompoundProcessor processor = mockCompoundProcessor();
        IngestService ingestService = createWithProcessors(
            Map.of(
                "mock",
                (factories, tag, description, config, projectId) -> processor,
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor("set", "", "", (ingestDocument) -> fail())
            )
        );
        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        // given that set -> fail() above, it's a failure if a document executes against this pipeline
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"set\" : {}}]}");
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).build(); // Start empty
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(putRequest1, clusterState);
        clusterState = executePut(putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id1")
            .setFinalPipeline("_id2");
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        final Function<String, Boolean> redirectCheck = (idx) -> indexRequest.index().equals(idx) ? false : null;
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, String, Exception> redirectHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            DEFAULT_PROJECT_ID,
            1,
            List.of(indexRequest),
            indexReq -> {},
            redirectCheck,
            redirectHandler,
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verifyNoInteractions(redirectHandler);
        verify(failureHandler, times(1)).apply(eq(0), any(RuntimeException.class), eq(IndexDocFailureStoreStatus.NOT_ENABLED));
        verify(listener, times(1)).onResponse(null);
    }

    public void testExecuteFailureRedirectionWithNestedOnFailure() throws Exception {
        final Processor processor = mock(Processor.class);
        when(processor.isAsync()).thenReturn(true);
        final Processor onFailureProcessor = mock(Processor.class);
        when(onFailureProcessor.isAsync()).thenReturn(true);
        final Processor onFailureOnFailureProcessor = mock(Processor.class);
        when(onFailureOnFailureProcessor.isAsync()).thenReturn(true);
        final List<Processor> processors = List.of(onFailureProcessor);
        final List<Processor> onFailureProcessors = List.of(onFailureOnFailureProcessor);
        final CompoundProcessor compoundProcessor = new CompoundProcessor(
            false,
            List.of(processor),
            List.of(new CompoundProcessor(false, processors, onFailureProcessors))
        );
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> compoundProcessor)
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        final IndexRequest indexRequest = new IndexRequest("_index").id("_id")
            .source(Map.of())
            .setPipeline("_id")
            .setFinalPipeline("_none");
        doThrow(new RuntimeException()).when(onFailureOnFailureProcessor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        doThrow(new RuntimeException()).when(onFailureProcessor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        doThrow(new RuntimeException()).when(processor)
            .execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        final Function<String, Boolean> redirectCheck = (idx) -> indexRequest.index().equals(idx);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, String, Exception> redirectHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            1,
            List.of(indexRequest),
            indexReq -> {},
            redirectCheck,
            redirectHandler,
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verify(processor).execute(eqIndexTypeId(indexRequest.version(), indexRequest.versionType(), Map.of()), any());
        verify(redirectHandler, times(1)).apply(eq(0), eq(indexRequest.index()), any(RuntimeException.class));
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
    }

    public void testBulkRequestExecutionWithRedirectedFailures() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        String pipelineId = "_id";

        int numRequest = scaledRandomIntBetween(8, 64);
        int numIndexRequests = 0;
        for (int i = 0; i < numRequest; i++) {
            DocWriteRequest<?> request;
            if (randomBoolean()) {
                if (randomBoolean()) {
                    request = new DeleteRequest("_index", "_id");
                } else {
                    request = new UpdateRequest("_index", "_id");
                }
            } else {
                IndexRequest indexRequest = new IndexRequest("_index").id("_id").setPipeline(pipelineId).setFinalPipeline("_none");
                indexRequest.source(Requests.INDEX_CONTENT_TYPE, "field1", "value1");
                request = indexRequest;
                numIndexRequests++;
            }
            bulkRequest.add(request);
        }

        CompoundProcessor processor = mock(CompoundProcessor.class);
        when(processor.isAsync()).thenReturn(true);
        when(processor.getProcessors()).thenReturn(List.of(mock(Processor.class)));
        Exception error = new RuntimeException();
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(null, error);
            return null;
        }).when(processor).execute(any(), any());
        IngestService ingestService = createWithProcessors(Map.of("mock", (factories, tag, description, config, projectId) -> processor));
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        @SuppressWarnings("unchecked")
        TriConsumer<Integer, String, Exception> requestItemRedirectHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> requestItemErrorHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            numRequest,
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> true,
            requestItemRedirectHandler,
            requestItemErrorHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        verify(requestItemRedirectHandler, times(numIndexRequests)).apply(anyInt(), anyString(), argThat(e -> e.getCause().equals(error)));
        verifyNoInteractions(requestItemErrorHandler);
        verify(listener, times(1)).onResponse(null);
    }

    public void testBulkRequestExecution() throws Exception {
        BulkRequest bulkRequest = new BulkRequest();
        String pipelineId = "_id";

        // Test to make sure that ingest respects content types other than the default index content type
        XContentType xContentType = randomFrom(
            Arrays.stream(XContentType.values()).filter(t -> Requests.INDEX_CONTENT_TYPE.equals(t) == false).toList()
        );

        logger.info("Using [{}], not randomly determined default [{}]", xContentType, Requests.INDEX_CONTENT_TYPE);
        int numRequest = scaledRandomIntBetween(8, 64);
        List<Boolean> executedPipelinesExpected = new ArrayList<>();
        for (int i = 0; i < numRequest; i++) {
            IndexRequest indexRequest = new IndexRequest("_index").id("_id").setPipeline(pipelineId).setFinalPipeline("_none");
            indexRequest.source(xContentType, "field1", "value1");
            boolean shouldListExecutedPiplines = randomBoolean();
            executedPipelinesExpected.add(shouldListExecutedPiplines);
            indexRequest.setListExecutedPipelines(shouldListExecutedPiplines);
            bulkRequest.add(indexRequest);
        }

        final Processor processor = mock(Processor.class);
        when(processor.getType()).thenReturn("mock");
        when(processor.getTag()).thenReturn("mockTag");
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(RandomDocumentPicks.randomIngestDocument(random()), null);
            return null;
        }).when(processor).execute(any(), any());
        Map<String, Processor.Factory> map = Maps.newMapWithExpectedSize(2);
        map.put("mock", (factories, tag, description, config, projectId) -> processor);

        IngestService ingestService = createWithProcessors(map);
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", """
            {"processors": [{"mock": {}}], "description": "_description"}""");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        @SuppressWarnings("unchecked")
        TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> requestItemErrorHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        ingestService.executeBulkRequest(
            projectId,
            numRequest,
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            requestItemErrorHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );

        verifyNoInteractions(requestItemErrorHandler);
        verify(listener, times(1)).onResponse(null);
        for (int i = 0; i < bulkRequest.requests().size(); i++) {
            DocWriteRequest<?> docWriteRequest = bulkRequest.requests().get(i);
            IndexRequest indexRequest = TransportBulkAction.getIndexWriteRequest(docWriteRequest);
            assertThat(indexRequest, notNullValue());
            assertThat(indexRequest.getContentType(), equalTo(xContentType.canonical()));
            if (executedPipelinesExpected.get(i)) {
                assertThat(indexRequest.getExecutedPipelines(), equalTo(List.of(pipelineId)));
            } else if (indexRequest.getListExecutedPipelines()) {
                assertThat(indexRequest.getExecutedPipelines(), equalTo(List.of()));
            } else {
                assertThat(indexRequest.getExecutedPipelines(), nullValue());
            }
        }
    }

    public void testIngestAndPipelineStats() throws Exception {
        final Processor processor = mock(Processor.class);
        when(processor.getType()).thenReturn("mock");
        when(processor.getTag()).thenReturn("mockTag");
        when(processor.isAsync()).thenReturn(true);

        // avoid returning null and dropping the document
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(RandomDocumentPicks.randomIngestDocument(random()), null);
            return null;
        }).when(processor).execute(any(IngestDocument.class), any());

        // mock up an ingest service for returning a pipeline, this is used by the pipeline processor
        final Pipeline[] pipelineToReturn = new Pipeline[1];
        final IngestService pipelineIngestService = mock(IngestService.class);
        when(pipelineIngestService.getPipeline(anyString())).thenAnswer(inv -> pipelineToReturn[0]);

        IngestService ingestService = createWithProcessors(
            Map.of(
                "pipeline",
                (factories, tag, description, config, projectId) -> new PipelineProcessor(
                    tag,
                    description,
                    (params) -> new TemplateScript(params) {
                        @Override
                        public String execute() {
                            return "_id3";
                        } // this pipeline processor will always execute the '_id3' processor
                    },
                    false,
                    pipelineIngestService
                ),
                "mock",
                (factories, tag, description, config, projectId) -> processor
            )
        );

        {
            // all zeroes since nothing has executed
            final IngestStats ingestStats = ingestService.stats();
            assertThat(ingestStats.pipelineStats().size(), equalTo(0));
            assertStats(ingestStats.totalStats(), 0, 0, 0);
        }

        // put some pipelines, and now there are pipeline and processor stats, too
        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        // n.b. this 'pipeline' processor will always run the '_id3' pipeline, see the mocking/plumbing above and below
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"pipeline\" : {}}]}");
        PutPipelineRequest putRequest3 = putJsonPipelineRequest("_id3", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId1 = randomProjectIdOrDefault();
        var projectId2 = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId1).build())
            .build();
        if (projectId2.equals(projectId1) == false) {
            clusterState = ClusterState.builder(clusterState).putProjectMetadata(ProjectMetadata.builder(projectId2).build()).build();
        }
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId1, putRequest1, clusterState);
        clusterState = executePut(projectId1, putRequest2, clusterState);
        clusterState = executePut(projectId2, putRequest3, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        // hook up the mock ingest service to return pipeline3 when asked by the pipeline processor
        pipelineToReturn[0] = ingestService.getPipeline(projectId2, "_id3");

        {
            final IngestStats ingestStats = ingestService.stats();
            assertThat(ingestStats.pipelineStats().size(), equalTo(3));

            // total
            assertStats(ingestStats.totalStats(), 0, 0, 0);
            // pipeline
            assertPipelineStats(ingestStats.pipelineStats(), projectId1, "_id1", 0, 0, 0, 0, 0);
            assertPipelineStats(ingestStats.pipelineStats(), projectId1, "_id2", 0, 0, 0, 0, 0);
            assertPipelineStats(ingestStats.pipelineStats(), projectId2, "_id3", 0, 0, 0, 0, 0);
            // processor
            assertProcessorStats(0, ingestStats, projectId1, "_id1", 0, 0, 0);
            assertProcessorStats(0, ingestStats, projectId1, "_id2", 0, 0, 0);
            assertProcessorStats(0, ingestStats, projectId2, "_id3", 0, 0, 0);
        }

        // put a single document through ingest processing
        final IndexRequest indexRequest = new IndexRequest("_index");
        indexRequest.setPipeline("_id1").setFinalPipeline("_id2");
        indexRequest.source(randomAlphaOfLength(10), randomAlphaOfLength(10));
        var startSize = indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId1,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (integer, e, status) -> {},
            IngestMemoryAccountant.NOOP,
            ActionListener.noop()
        );

        {
            final IngestStats ingestStats = ingestService.stats();
            assertThat(ingestStats.pipelineStats().size(), equalTo(3));

            // total
            assertStats(ingestStats.totalStats(), 1, 0, 0);
            // pipeline
            assertPipelineStats(ingestStats.pipelineStats(), projectId1, "_id1", 1, 0, 0, startSize, indexRequest.ramBytesUsed());
            assertPipelineStats(ingestStats.pipelineStats(), projectId1, "_id2", 1, 0, 0, 0, 0);
            assertPipelineStats(ingestStats.pipelineStats(), projectId2, "_id3", 1, 0, 0, 0, 0);
            // processor
            assertProcessorStats(0, ingestStats, projectId1, "_id1", 1, 0, 0);
            assertProcessorStats(0, ingestStats, projectId1, "_id2", 1, 0, 0);
            assertProcessorStats(0, ingestStats, projectId2, "_id3", 1, 0, 0);
        }
    }

    public void testStats() throws Exception {
        final Processor processor = mock(Processor.class);
        final Processor processorFailure = mock(Processor.class);
        when(processor.getType()).thenReturn("mock");
        when(processor.getTag()).thenReturn("mockTag");
        when(processor.isAsync()).thenReturn(true);
        when(processorFailure.isAsync()).thenReturn(true);
        when(processorFailure.getType()).thenReturn("failure-mock");
        // avoid returning null and dropping the document
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(RandomDocumentPicks.randomIngestDocument(random()), null);
            return null;
        }).when(processor).execute(any(IngestDocument.class), any());
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept(null, new RuntimeException("error"));
            return null;
        }).when(processorFailure).execute(any(IngestDocument.class), any());
        Map<String, Processor.Factory> map = Maps.newMapWithExpectedSize(2);
        map.put("mock", (factories, tag, description, config, projectId) -> processor);
        map.put("failure-mock", (factories, tag, description, config, projectId) -> processorFailure);
        map.put("drop", new DropProcessor.Factory());
        IngestService ingestService = createWithProcessors(map);

        final IngestStats initialStats = ingestService.stats();
        assertThat(initialStats.pipelineStats().size(), equalTo(0));
        assertStats(initialStats.totalStats(), 0, 0, 0);

        PutPipelineRequest putRequest = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId1 = randomProjectIdOrDefault();
        var projectId2 = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId1).build())
            .build();
        if (projectId2.equals(projectId1) == false) {
            clusterState = ClusterState.builder(clusterState).putProjectMetadata(ProjectMetadata.builder(projectId2).build()).build();
        }
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId1, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        putRequest = putJsonPipelineRequest("_id2", "{\"processors\": [{\"mock\" : {}}]}");
        previousClusterState = clusterState;
        clusterState = executePut(projectId2, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);

        final IndexRequest indexRequest = new IndexRequest("_index");
        indexRequest.setPipeline("_id1").setFinalPipeline("_none");
        indexRequest.source(randomAlphaOfLength(10), randomAlphaOfLength(10));
        var startSize1 = indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId1,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        final IngestStats afterFirstRequestStats = ingestService.stats();
        var endSize1 = indexRequest.ramBytesUsed();
        assertThat(afterFirstRequestStats.pipelineStats().size(), equalTo(2));

        afterFirstRequestStats.processorStats().get(projectId1).get("_id1").forEach(p -> assertEquals(p.name(), "mock:mockTag"));
        afterFirstRequestStats.processorStats().get(projectId2).get("_id2").forEach(p -> assertEquals(p.name(), "mock:mockTag"));

        // total
        assertStats(afterFirstRequestStats.totalStats(), 1, 0, 0);
        // pipeline
        assertPipelineStats(afterFirstRequestStats.pipelineStats(), projectId1, "_id1", 1, 0, 0, startSize1, endSize1);
        assertPipelineStats(afterFirstRequestStats.pipelineStats(), projectId2, "_id2", 0, 0, 0, 0, 0);
        // processor
        assertProcessorStats(0, afterFirstRequestStats, projectId1, "_id1", 1, 0, 0);
        assertProcessorStats(0, afterFirstRequestStats, projectId2, "_id2", 0, 0, 0);

        indexRequest.setPipeline("_id2");
        var startSize2 = indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId2,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        final IngestStats afterSecondRequestStats = ingestService.stats();
        var endSize2 = indexRequest.ramBytesUsed();
        assertThat(afterSecondRequestStats.pipelineStats().size(), equalTo(2));
        // total
        assertStats(afterSecondRequestStats.totalStats(), 2, 0, 0);
        // pipeline
        assertPipelineStats(afterSecondRequestStats.pipelineStats(), projectId1, "_id1", 1, 0, 0, startSize1, endSize1);
        assertPipelineStats(afterSecondRequestStats.pipelineStats(), projectId2, "_id2", 1, 0, 0, startSize2, endSize2);
        // processor
        assertProcessorStats(0, afterSecondRequestStats, projectId1, "_id1", 1, 0, 0);
        assertProcessorStats(0, afterSecondRequestStats, projectId2, "_id2", 1, 0, 0);

        // update cluster state and ensure that new stats are added to old stats
        putRequest = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}, {\"mock\" : {}}]}");
        previousClusterState = clusterState;
        clusterState = executePut(projectId1, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        indexRequest.setPipeline("_id1");
        startSize1 += indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId1,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        final IngestStats afterThirdRequestStats = ingestService.stats();
        endSize1 += indexRequest.ramBytesUsed();
        assertThat(afterThirdRequestStats.pipelineStats().size(), equalTo(2));
        // total
        assertStats(afterThirdRequestStats.totalStats(), 3, 0, 0);
        // pipeline
        assertPipelineStats(afterThirdRequestStats.pipelineStats(), projectId1, "_id1", 2, 0, 0, startSize1, endSize1);
        assertPipelineStats(afterThirdRequestStats.pipelineStats(), projectId2, "_id2", 1, 0, 0, startSize2, endSize2);
        // The number of processors for the "id1" pipeline changed, so the per-processor metrics are not carried forward. This is
        // due to the parallel array's used to identify which metrics to carry forward. Without unique ids or semantic equals for each
        // processor, parallel arrays are the best option for of carrying forward metrics between pipeline changes. However, in some cases,
        // like this one it may not be readily obvious why the metrics were not carried forward.
        assertProcessorStats(0, afterThirdRequestStats, projectId1, "_id1", 1, 0, 0);
        assertProcessorStats(1, afterThirdRequestStats, projectId1, "_id1", 1, 0, 0);
        assertProcessorStats(0, afterThirdRequestStats, projectId2, "_id2", 1, 0, 0);

        // test a failure, and that the processor stats are added from the old stats
        putRequest = putJsonPipelineRequest("_id1", """
            {"processors": [{"failure-mock" : { "on_failure": [{"mock" : {}}]}}, {"mock" : {}}]}""");
        previousClusterState = clusterState;
        clusterState = executePut(projectId1, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        indexRequest.setPipeline("_id1");
        startSize1 += indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId1,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        final IngestStats afterForthRequestStats = ingestService.stats();
        endSize1 += indexRequest.ramBytesUsed();
        assertThat(afterForthRequestStats.pipelineStats().size(), equalTo(2));
        // total
        assertStats(afterForthRequestStats.totalStats(), 4, 0, 0);
        // pipeline
        assertPipelineStats(afterForthRequestStats.pipelineStats(), projectId1, "_id1", 3, 0, 0, startSize1, endSize1);
        assertPipelineStats(afterForthRequestStats.pipelineStats(), projectId2, "_id2", 1, 0, 0, startSize2, endSize2);
        // processor
        assertProcessorStats(0, afterForthRequestStats, projectId1, "_id1", 1, 1, 0); // not carried forward since type changed
        assertProcessorStats(1, afterForthRequestStats, projectId1, "_id1", 2, 0, 0); // carried forward and added from old stats
        assertProcessorStats(0, afterForthRequestStats, projectId2, "_id2", 1, 0, 0);

        // test with drop processor
        putRequest = putJsonPipelineRequest("_id3", "{\"processors\": [{\"drop\" : {}}]}");
        previousClusterState = clusterState;
        clusterState = executePut(projectId1, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        indexRequest.setPipeline("_id3");
        long startSize3 = indexRequest.ramBytesUsed();
        ingestService.executeBulkRequest(
            projectId1,
            1,
            List.of(indexRequest),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        final IngestStats afterFifthRequestStats = ingestService.stats();
        assertThat(afterFifthRequestStats.pipelineStats().size(), equalTo(3));
        // total
        assertStats(afterFifthRequestStats.totalStats(), 5, 0, 0);
        // pipeline
        assertPipelineStats(afterFifthRequestStats.pipelineStats(), projectId1, "_id1", 3, 0, 0, startSize1, endSize1);
        assertPipelineStats(afterFifthRequestStats.pipelineStats(), projectId2, "_id2", 1, 0, 0, startSize2, endSize2);
        assertPipelineStats(afterFifthRequestStats.pipelineStats(), projectId1, "_id3", 1, 0, 0, startSize3, 0);
        // processor
        assertProcessorStats(0, afterFifthRequestStats, projectId1, "_id1", 1, 1, 0);
        assertProcessorStats(1, afterFifthRequestStats, projectId1, "_id1", 2, 0, 0);
        assertProcessorStats(0, afterFifthRequestStats, projectId2, "_id2", 1, 0, 0);
    }

    public void testStatName() {
        Processor processor = mock(Processor.class);
        String name = randomAlphaOfLength(10);
        when(processor.getType()).thenReturn(name);
        assertThat(IngestService.getProcessorName(processor), sameInstance(name));
        String tag = randomAlphaOfLength(10);
        when(processor.getTag()).thenReturn(tag);
        assertThat(IngestService.getProcessorName(processor), equalTo(name + ":" + tag));

        ConditionalProcessor conditionalProcessor = mock(ConditionalProcessor.class);
        when(conditionalProcessor.getInnerProcessor()).thenReturn(processor);
        assertThat(IngestService.getProcessorName(conditionalProcessor), equalTo(name + ":" + tag));

        PipelineProcessor pipelineProcessor = mock(PipelineProcessor.class);
        String pipelineName = randomAlphaOfLength(10);
        when(pipelineProcessor.getPipelineTemplate()).thenReturn(new TestTemplateService.MockTemplateScript.Factory(pipelineName));
        name = PipelineProcessor.TYPE;
        when(pipelineProcessor.getType()).thenReturn(name);
        assertThat(IngestService.getProcessorName(pipelineProcessor), equalTo(name + ":" + pipelineName));
        when(pipelineProcessor.getTag()).thenReturn(tag);
        assertThat(IngestService.getProcessorName(pipelineProcessor), equalTo(name + ":" + pipelineName + ":" + tag));
    }

    public void testExecuteWithDrop() {
        Map<String, Processor.Factory> factories = new HashMap<>();
        factories.put("drop", new DropProcessor.Factory());
        factories.put("mock", (processorFactories, tag, description, config, projectId) -> new Processor() {
            @Override
            public IngestDocument execute(final IngestDocument ingestDocument) {
                throw new AssertionError("Document should have been dropped but reached this processor");
            }

            @Override
            public String getType() {
                return null;
            }

            @Override
            public String getTag() {
                return null;
            }

            @Override
            public String getDescription() {
                return null;
            }
        });
        IngestService ingestService = createWithProcessors(factories);
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"drop\" : {}}, {\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        BulkRequest bulkRequest = new BulkRequest();
        final IndexRequest indexRequest1 = new IndexRequest("_index").id("_id1")
            .source(Map.of())
            .setPipeline("_none")
            .setFinalPipeline("_none");
        bulkRequest.add(indexRequest1);

        IndexRequest indexRequest2 = new IndexRequest("_index").id("_id2").source(Map.of()).setPipeline("_id").setFinalPipeline("_none");
        bulkRequest.add(indexRequest2);

        @SuppressWarnings("unchecked")
        final TriConsumer<Integer, Exception, IndexDocFailureStoreStatus> failureHandler = mock(TriConsumer.class);
        @SuppressWarnings("unchecked")
        final ActionListener<Void> listener = mock(ActionListener.class);
        @SuppressWarnings("unchecked")
        final IntConsumer dropHandler = mock(IntConsumer.class);
        ingestService.executeBulkRequest(
            projectId,
            bulkRequest.numberOfActions(),
            bulkRequest.requests(),
            dropHandler,
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            failureHandler,
            IngestMemoryAccountant.NOOP,
            listener
        );
        verifyNoInteractions(failureHandler);
        verify(listener, times(1)).onResponse(null);
        verify(dropHandler, times(1)).accept(1);
    }

    public void testIngestClusterStateListeners_orderOfExecution() {
        final AtomicInteger counter = new AtomicInteger(0);

        // Ingest cluster state listener state should be invoked first:
        Consumer<ClusterState> ingestClusterStateListener = clusterState -> { assertThat(counter.compareAndSet(0, 1), is(true)); };

        // Processor factory should be invoked secondly after ingest cluster state listener:
        IngestPlugin testPlugin = new IngestPlugin() {
            @Override
            public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
                return Map.of("test", (factories, tag, description, config, projectId) -> {
                    assertThat(counter.compareAndSet(1, 2), is(true));
                    return new FakeProcessor("test", tag, description, ingestDocument -> {});
                });
            }
        };

        // Create ingest service:
        Client client = mock(Client.class);
        IngestService ingestService = new IngestService(
            mock(ClusterService.class),
            threadPool,
            null,
            null,
            null,
            List.of(testPlugin),
            client,
            null,
            UserAgentParserRegistry.NOOP,
            IpLocationService.NOOP,
            FailureStoreMetrics.NOOP,
            TestProjectResolvers.alwaysThrow(),
            new FeatureService(List.of()) {
                @Override
                public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                    return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                }
            },
            EmptySystemIndices.INSTANCE
        );
        ingestService.addIngestClusterStateListener(ingestClusterStateListener);

        // Create pipeline and apply the resulting cluster state, which should update the counter in the right order:
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"test\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build(); // Start empty
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        // Sanity check that counter has been updated twice:
        assertThat(counter.get(), equalTo(2));
    }

    public void testCBORParsing() throws Exception {
        AtomicReference<Object> reference = new AtomicReference<>();
        Consumer<IngestDocument> executor = doc -> reference.set(doc.getFieldValue("data", byte[].class));
        final IngestService ingestService = createWithProcessors(
            Map.of("foo", (factories, tag, description, config, projectId) -> new FakeProcessor("foo", tag, description, executor))
        );

        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"foo\" : {}}]}");
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        assertThat(ingestService.getPipeline(projectId, "_id"), notNullValue());

        try (XContentBuilder builder = CborXContent.contentBuilder()) {
            builder.startObject();
            builder.field("data", "This is my data".getBytes(StandardCharsets.UTF_8));
            builder.endObject();

            IndexRequest indexRequest = new IndexRequest("_index").id("_doc-id")
                .source(builder)
                .setPipeline("_id")
                .setFinalPipeline("_none");

            ingestService.executeBulkRequest(
                projectId,
                1,
                List.of(indexRequest),
                indexReq -> {},
                (s) -> false,
                (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
                (integer, e, status) -> {},
                IngestMemoryAccountant.NOOP,
                ActionListener.noop()
            );
        }

        assertThat(reference.get(), is(instanceOf(byte[].class)));
    }

    public void testSetsRawTimestamp() {
        IngestService ingestService = createWithProcessors(
            Map.of(
                "mock",
                (factories, tag, description, config, projectId) -> mockCompoundProcessor(),
                "set",
                (factories, tag, description, config, projectId) -> new FakeProcessor(
                    "set",
                    tag,
                    description,
                    // just always set the timestamp field to 100
                    (ingestDocument) -> ingestDocument.setFieldValue(DataStream.TIMESTAMP_FIELD_NAME, 100)
                )
            )
        );

        PutPipelineRequest putRequest1 = putJsonPipelineRequest("_id1", "{\"processors\": [{\"mock\" : {}}]}");
        PutPipelineRequest putRequest2 = putJsonPipelineRequest("_id2", "{\"processors\": [{\"set\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest1, clusterState);
        clusterState = executePut(projectId, putRequest2, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));

        // feed a document with no timestamp through four scenarios
        Map<String, Object> doc1 = Map.of("foo", "bar");

        // neither a request nor a final pipeline
        IndexRequest indexRequest1 = new IndexRequest("idx").setPipeline("_none").setFinalPipeline("_none").source(doc1);
        // just a request pipeline
        IndexRequest indexRequest2 = new IndexRequest("idx").setPipeline("_id1").setFinalPipeline("_none").source(doc1);
        // just a final pipeline
        IndexRequest indexRequest3 = new IndexRequest("idx").setPipeline("_none").setFinalPipeline("_id2").source(doc1);
        // both a request and a final pipeline
        IndexRequest indexRequest4 = new IndexRequest("idx").setPipeline("_id1").setFinalPipeline("_id2").source(doc1);

        // feed a document with a timestamp through four scenarios
        Map<String, Object> doc2 = Map.of(DataStream.TIMESTAMP_FIELD_NAME, 10);

        // neither a request nor a final pipeline
        IndexRequest indexRequest5 = new IndexRequest("idx").setPipeline("_none").setFinalPipeline("_none").source(doc2);
        // just a request pipeline
        IndexRequest indexRequest6 = new IndexRequest("idx").setPipeline("_id1").setFinalPipeline("_none").source(doc2);
        // just a final pipeline
        IndexRequest indexRequest7 = new IndexRequest("idx").setPipeline("_none").setFinalPipeline("_id2").source(doc2);
        // both a request and a final pipeline
        IndexRequest indexRequest8 = new IndexRequest("idx").setPipeline("_id1").setFinalPipeline("_id2").source(doc2);

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(indexRequest1);
        bulkRequest.add(indexRequest2);
        bulkRequest.add(indexRequest3);
        bulkRequest.add(indexRequest4);
        bulkRequest.add(indexRequest5);
        bulkRequest.add(indexRequest6);
        bulkRequest.add(indexRequest7);
        bulkRequest.add(indexRequest8);
        ingestService.executeBulkRequest(
            projectId,
            8,
            bulkRequest.requests(),
            indexReq -> {},
            (s) -> false,
            (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
            (integer, e, status) -> {},
            IngestMemoryAccountant.NOOP,
            ActionListener.noop()
        );

        assertThat(indexRequest1.getRawTimestamp(), nullValue());
        assertThat(indexRequest2.getRawTimestamp(), nullValue());
        assertThat(indexRequest3.getRawTimestamp(), equalTo(100));
        assertThat(indexRequest4.getRawTimestamp(), equalTo(100));
        assertThat(indexRequest5.getRawTimestamp(), nullValue());
        assertThat(indexRequest6.getRawTimestamp(), equalTo(10));
        assertThat(indexRequest7.getRawTimestamp(), equalTo(100));
        assertThat(indexRequest8.getRawTimestamp(), equalTo(100));
    }

    public void testUpdateIndexRequestWithPipelinesShouldShortCircuitExecution() {
        var mockedRequest = mock(DocWriteRequest.class);
        var mockedIndexRequest = mock(IndexRequest.class);
        var mockedMetadata = mock(ProjectMetadata.class);

        when(mockedIndexRequest.isPipelineResolved()).thenReturn(true);

        IngestService.resolvePipelinesAndUpdateIndexRequest(mockedRequest, mockedIndexRequest, mockedMetadata);

        verify(mockedIndexRequest, times(1)).isPipelineResolved();
        verifyNoMoreInteractions(mockedIndexRequest);
        verifyNoInteractions(mockedRequest, mockedMetadata);
    }

    public void testHasPipeline() {
        var indexRequest = new IndexRequest("idx").isPipelineResolved(true);

        indexRequest.setPipeline(NOOP_PIPELINE_NAME).setFinalPipeline(NOOP_PIPELINE_NAME);
        assertFalse(hasPipeline(indexRequest));

        indexRequest.setPipeline("some-pipeline").setFinalPipeline(NOOP_PIPELINE_NAME);
        assertTrue(hasPipeline(indexRequest));

        indexRequest.setPipeline(NOOP_PIPELINE_NAME).setFinalPipeline("some-final-pipeline");
        assertTrue(hasPipeline(indexRequest));

        indexRequest.setPipeline("some-pipeline").setFinalPipeline("some-final-pipeline");
        assertTrue(hasPipeline(indexRequest));
    }

    public void testResolveRequiredOrDefaultPipelineDefaultPipeline() {
        IndexMetadata.Builder builder = IndexMetadata.builder("idx")
            .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default-pipeline"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("alias").writeIndex(true).build());
        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();

        // index name matches with IDM:
        IndexRequest indexRequest = new IndexRequest("idx");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("default-pipeline"));

        // alias name matches with IDM:
        indexRequest = new IndexRequest("alias");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("default-pipeline"));

        // index name matches with ITMD:
        IndexTemplateMetadata.Builder templateBuilder = IndexTemplateMetadata.builder("name1")
            .patterns(List.of("id*"))
            .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default-pipeline"));
        projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(templateBuilder).build();
        indexRequest = new IndexRequest("idx");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("default-pipeline"));
    }

    public void testResolveFinalPipeline() {
        IndexMetadata.Builder builder = IndexMetadata.builder("idx")
            .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "final-pipeline"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("alias").writeIndex(true).build());
        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();

        // index name matches with IDM:
        IndexRequest indexRequest = new IndexRequest("idx");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("_none"));
        assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));

        // alias name matches with IDM:
        indexRequest = new IndexRequest("alias");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("_none"));
        assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));

        // index name matches with ITMD:
        IndexTemplateMetadata.Builder templateBuilder = IndexTemplateMetadata.builder("name1")
            .patterns(List.of("id*"))
            .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "final-pipeline"));
        projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(templateBuilder).build();
        indexRequest = new IndexRequest("idx");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("_none"));
        assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));
    }

    public void testResolveFinalPipelineWithDateMathExpression() {
        final long epochMillis = randomLongBetween(1, System.currentTimeMillis());
        final DateFormatter dateFormatter = DateFormatter.forPattern("uuuu.MM.dd");
        IndexMetadata.Builder builder = IndexMetadata.builder("idx-" + dateFormatter.formatMillis(epochMillis))
            .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "final-pipeline"))
            .numberOfShards(1)
            .numberOfReplicas(0);
        Metadata metadata = Metadata.builder().put(builder).build();

        // index name matches with IDM:
        IndexRequest indexRequest = new IndexRequest("<idx-{now/d}>");
        IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, metadata.getProject(), epochMillis);
        assertTrue(hasPipeline(indexRequest));
        assertTrue(indexRequest.isPipelineResolved());
        assertThat(indexRequest.getPipeline(), equalTo("_none"));
        assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));
    }

    public void testResolveRequestOrDefaultPipelineAndFinalPipeline() {
        // no pipeline:
        {
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).build();
            IndexRequest indexRequest = new IndexRequest("idx");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertFalse(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo(NOOP_PIPELINE_NAME));
        }

        // request pipeline:
        {
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("request-pipeline");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("request-pipeline"));
        }

        // request pipeline with default pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default-pipeline"))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("request-pipeline");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("request-pipeline"));
        }

        // request pipeline with final pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "final-pipeline"))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("request-pipeline");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("request-pipeline"));
            assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));
        }
    }

    public void testRolloverOnWrite() {
        {   // false if not data stream
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()))
                .numberOfShards(1)
                .numberOfReplicas(0);
            Metadata metadata = Metadata.builder().put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("request-pipeline");
            assertFalse(IngestService.isRolloverOnWrite(metadata.getProject(), indexRequest));
        }

        {   // false if not rollover on write
            var backingIndex = ".ds-data-stream-01";
            var indexUUID = randomUUID();

            var dataStream = DataStream.builder(
                "no-rollover-data-stream",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(new Index(backingIndex, indexUUID)))
                    .setRolloverOnWrite(false)
                    .build()
            ).build();

            Metadata metadata = Metadata.builder().dataStreams(Map.of(dataStream.getName(), dataStream), Map.of()).build();

            IndexRequest indexRequest = new IndexRequest("no-rollover-data-stream");
            assertFalse(IngestService.isRolloverOnWrite(metadata.getProject(), indexRequest));
        }

        {   // true if rollover on write
            var backingIndex = ".ds-data-stream-01";
            var indexUUID = randomUUID();

            var dataStream = DataStream.builder(
                "rollover-data-stream",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(new Index(backingIndex, indexUUID)))
                    .setRolloverOnWrite(true)
                    .build()
            ).build();

            Metadata metadata = Metadata.builder().dataStreams(Map.of(dataStream.getName(), dataStream), Map.of()).build();

            IndexRequest indexRequest = new IndexRequest("rollover-data-stream");
            assertTrue(IngestService.isRolloverOnWrite(metadata.getProject(), indexRequest));
        }
    }

    public void testResolveFromTemplateIfRolloverOnWrite() {
        {   // if rolloverOnWrite is false, get pipeline from metadata
            var backingIndex = ".ds-data-stream-01";
            var indexUUID = randomUUID();

            var dataStream = DataStream.builder(
                "no-rollover-data-stream",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(new Index(backingIndex, indexUUID)))
                    .setRolloverOnWrite(false)
                    .build()
            ).build();

            IndexMetadata indexMetadata = IndexMetadata.builder(backingIndex)
                .settings(
                    settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "metadata-pipeline")
                        .put(IndexMetadata.SETTING_INDEX_UUID, indexUUID)
                )
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();

            Metadata metadata = Metadata.builder()
                .indices(Map.of(backingIndex, indexMetadata))
                .dataStreams(Map.of(dataStream.getName(), dataStream), Map.of())
                .build();

            IndexRequest indexRequest = new IndexRequest("no-rollover-data-stream");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, metadata.getProject());
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("metadata-pipeline"));
        }

        {   // if rolloverOnWrite is true, get pipeline from template
            var backingIndex = ".ds-data-stream-01";
            var indexUUID = randomUUID();

            var dataStream = DataStream.builder(
                "rollover-data-stream",
                DataStream.DataStreamIndices.backingIndicesBuilder(List.of(new Index(backingIndex, indexUUID)))
                    .setRolloverOnWrite(true)
                    .build()
            ).build();

            IndexMetadata indexMetadata = IndexMetadata.builder(backingIndex)
                .settings(
                    settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "metadata-pipeline")
                        .put(IndexMetadata.SETTING_INDEX_UUID, indexUUID)
                )
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();

            IndexTemplateMetadata.Builder templateBuilder = IndexTemplateMetadata.builder("name1")
                .patterns(List.of("rollover*"))
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "template-pipeline"));

            Metadata metadata = Metadata.builder()
                .put(templateBuilder)
                .indices(Map.of(backingIndex, indexMetadata))
                .dataStreams(Map.of(dataStream.getName(), dataStream), Map.of())
                .build();

            IndexRequest indexRequest = new IndexRequest("rollover-data-stream");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, metadata.getProject());
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("template-pipeline"));
        }
    }

    public void testSetPipelineOnRequest() {
        {
            // with request pipeline
            var indexRequest = new IndexRequest("idx").setPipeline("request");
            var pipelines = new IngestService.Pipelines("default", "final");
            IngestService.setPipelineOnRequest(indexRequest, pipelines);
            assertTrue(indexRequest.isPipelineResolved());
            assertEquals(indexRequest.getPipeline(), "request");
            assertEquals(indexRequest.getFinalPipeline(), "final");
        }
        {
            // no request pipeline
            var indexRequest = new IndexRequest("idx");
            var pipelines = new IngestService.Pipelines("default", "final");
            IngestService.setPipelineOnRequest(indexRequest, pipelines);
            assertTrue(indexRequest.isPipelineResolved());
            assertEquals(indexRequest.getPipeline(), "default");
            assertEquals(indexRequest.getFinalPipeline(), "final");
        }
    }

    public void testUpdatingRandomPipelineWithoutChangesIsNoOp() throws Exception {
        var randomMap = randomMap(10, 50, IngestServiceTests::randomMapEntry);

        XContentBuilder x = XContentBuilder.builder(XContentType.JSON.xContent()).startObject().field("processors", randomMap).endObject();

        OutputStream os = x.getOutputStream();
        x.generator().close();
        testUpdatingPipeline(os.toString());
    }

    public void testUpdatingPipelineWithoutChangesIsNoOp() throws Exception {
        var value = randomAlphaOfLength(5);
        var pipelineString = Strings.format("""
            {"processors": [{"set" : {"field": "_field", "value": "%s"}}]}
            """, value);
        testUpdatingPipeline(pipelineString);
    }

    private void testUpdatingPipeline(String pipelineString) throws Exception {
        var pipelineId = randomAlphaOfLength(5);
        var existingPipeline = new PipelineConfiguration(pipelineId, new BytesArray(pipelineString), XContentType.JSON);
        var clusterState = ClusterState.builder(new ClusterName("test"))
            .metadata(Metadata.builder().putCustom(IngestMetadata.TYPE, new IngestMetadata(Map.of(pipelineId, existingPipeline))).build())
            .build();

        Client client = mock(Client.class);
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);

        var consumer = new Consumer<ActionListener<NodesInfoResponse>>() {
            final AtomicLong executionCount = new AtomicLong(0);

            @Override
            public void accept(ActionListener<NodesInfoResponse> nodesInfoResponseActionListener) {
                executionCount.incrementAndGet();
            }

            public long getExecutionCount() {
                return executionCount.get();
            }
        };

        IngestService ingestService = new IngestService(
            clusterService,
            threadPool,
            null,
            null,
            null,
            List.of(DUMMY_PLUGIN),
            client,
            null,
            UserAgentParserRegistry.NOOP,
            IpLocationService.NOOP,
            FailureStoreMetrics.NOOP,
            TestProjectResolvers.alwaysThrow(),
            new FeatureService(List.of()) {
                @Override
                public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                    return DataStream.DATA_STREAM_FAILURE_STORE_FEATURE.equals(feature);
                }
            },
            EmptySystemIndices.INSTANCE,
            consumer
        );
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, clusterState));

        CountDownLatch latch = new CountDownLatch(1);
        var listener = new ActionListener<AcknowledgedResponse>() {
            final AtomicLong successCount = new AtomicLong(0);
            final AtomicLong failureCount = new AtomicLong(0);

            @Override
            public void onResponse(AcknowledgedResponse acknowledgedResponse) {
                successCount.incrementAndGet();
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failureCount.incrementAndGet();
                latch.countDown();
            }

            public long getSuccessCount() {
                return successCount.get();
            }

            public long getFailureCount() {
                return failureCount.get();
            }
        };

        var request = putJsonPipelineRequest(pipelineId, pipelineString);
        ingestService.putPipeline(clusterState.metadata().getProject().id(), request, listener);
        latch.await();

        assertThat(consumer.getExecutionCount(), equalTo(0L));
        assertThat(listener.getSuccessCount(), equalTo(1L));
        assertThat(listener.getFailureCount(), equalTo(0L));
    }

    public void testPutPipelineWithVersionedUpdateWithoutExistingPipeline() {
        var pipelineId = randomAlphaOfLength(5);
        var clusterState = ClusterState.EMPTY_STATE;

        final Integer version = randomInt();
        var pipelineString = "{\"version\": " + version + ", \"processors\": []}";
        var request = new PutPipelineRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            pipelineId,
            new BytesArray(pipelineString),
            XContentType.JSON,
            version
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> executeFailingPut(request, clusterState));
        assertThat(
            e.getMessage(),
            equalTo(
                String.format(
                    Locale.ROOT,
                    "version conflict, required version [%s] for pipeline [%s] but no pipeline was found",
                    version,
                    pipelineId
                )
            )
        );
    }

    public void testPutPipelineWithVersionedUpdateDoesNotMatchExistingPipeline() {
        var pipelineId = randomAlphaOfLength(5);
        final Integer version = randomInt();
        var pipelineString = "{\"version\": " + version + ", \"processors\": []}";
        var existingPipeline = new PipelineConfiguration(pipelineId, new BytesArray(pipelineString), XContentType.JSON);
        var clusterState = ClusterState.builder(new ClusterName("test"))
            .metadata(Metadata.builder().putCustom(IngestMetadata.TYPE, new IngestMetadata(Map.of(pipelineId, existingPipeline))).build())
            .build();

        final Integer requestedVersion = randomValueOtherThan(version, ESTestCase::randomInt);
        var request = new PutPipelineRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            pipelineId,
            new BytesArray(pipelineString),
            XContentType.JSON,
            requestedVersion
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> executeFailingPut(request, clusterState));
        assertThat(
            e.getMessage(),
            equalTo(
                String.format(
                    Locale.ROOT,
                    "version conflict, required version [%s] for pipeline [%s] but current version is [%s]",
                    requestedVersion,
                    pipelineId,
                    version
                )
            )
        );
    }

    public void testPutPipelineWithVersionedUpdateSpecifiesSameVersion() throws Exception {
        var pipelineId = randomAlphaOfLength(5);
        final Integer version = randomInt();
        var pipelineString = "{\"version\": " + version + ", \"processors\": []}";
        var existingPipeline = new PipelineConfiguration(pipelineId, new BytesArray(pipelineString), XContentType.JSON);
        var clusterState = ClusterState.builder(new ClusterName("test"))
            .metadata(Metadata.builder().putCustom(IngestMetadata.TYPE, new IngestMetadata(Map.of(pipelineId, existingPipeline))).build())
            .build();

        var request = new PutPipelineRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            pipelineId,
            new BytesArray(pipelineString),
            XContentType.JSON,
            version
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> executeFailingPut(request, clusterState));
        assertThat(e.getMessage(), equalTo(Strings.format("cannot update pipeline [%s] with the same version [%s]", pipelineId, version)));
    }

    public void testPutPipelineWithVersionedUpdateSpecifiesValidVersion() throws Exception {
        var pipelineId = randomAlphaOfLength(5);
        final Integer existingVersion = randomInt();
        var pipelineString = "{\"version\": " + existingVersion + ", \"processors\": []}";
        var existingPipeline = new PipelineConfiguration(pipelineId, new BytesArray(pipelineString), XContentType.JSON);
        var projectId = randomProjectIdOrDefault();
        var ingestMetadata = new IngestMetadata(Map.of(pipelineId, existingPipeline));
        var clusterState = ClusterState.builder(new ClusterName("test"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();

        final int specifiedVersion = randomValueOtherThan(existingVersion, ESTestCase::randomInt);
        var updatedPipelineString = "{\"version\": " + specifiedVersion + ", \"processors\": []}";
        var request = new PutPipelineRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            pipelineId,
            new BytesArray(updatedPipelineString),
            XContentType.JSON,
            existingVersion
        );
        var updatedState = executePut(projectId, request, clusterState);

        var updatedConfig = ((IngestMetadata) updatedState.metadata().getProject(projectId).custom(IngestMetadata.TYPE)).getPipelines()
            .get(pipelineId);
        assertThat(updatedConfig, notNullValue());
        assertThat(updatedConfig.getVersion(), equalTo(specifiedVersion));
    }

    public void testPutPipelineWithVersionedUpdateIncrementsVersion() throws Exception {
        var pipelineId = randomAlphaOfLength(5);
        final Integer existingVersion = randomInt();
        var pipelineString = "{\"version\": " + existingVersion + ", \"processors\": []}";
        var existingPipeline = new PipelineConfiguration(pipelineId, new BytesArray(pipelineString), XContentType.JSON);
        var projectId = randomProjectIdOrDefault();
        var ingestMetadata = new IngestMetadata(Map.of(pipelineId, existingPipeline));
        var clusterState = ClusterState.builder(new ClusterName("test"))
            .putProjectMetadata(ProjectMetadata.builder(projectId).putCustom(IngestMetadata.TYPE, ingestMetadata).build())
            .build();

        var updatedPipelineString = "{\"processors\": []}";
        var request = new PutPipelineRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            pipelineId,
            new BytesArray(updatedPipelineString),
            XContentType.JSON,
            existingVersion
        );
        var updatedState = executePut(projectId, request, clusterState);

        var updatedConfig = ((IngestMetadata) updatedState.metadata().getProject(projectId).custom(IngestMetadata.TYPE)).getPipelines()
            .get(pipelineId);
        assertThat(updatedConfig, notNullValue());
        assertThat(updatedConfig.getVersion(), equalTo(existingVersion + 1));
    }

    public void testResolvePipelinesWithNonePipeline() {
        // _none request pipeline:
        {
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline(NOOP_PIPELINE_NAME);
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertFalse(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo(NOOP_PIPELINE_NAME));
        }

        // _none default pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), NOOP_PIPELINE_NAME))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertFalse(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo(NOOP_PIPELINE_NAME));
        }

        // _none default pipeline with request pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), NOOP_PIPELINE_NAME))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("pipeline1");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("pipeline1"));
        }

        // _none request pipeline with default pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default-pipeline"))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline(NOOP_PIPELINE_NAME);
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertFalse(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo(NOOP_PIPELINE_NAME));
        }

        // _none request pipeline with final pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), "final-pipeline"))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline(NOOP_PIPELINE_NAME);
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo(NOOP_PIPELINE_NAME));
            assertThat(indexRequest.getFinalPipeline(), equalTo("final-pipeline"));
        }

        // _none final pipeline:
        {
            IndexMetadata.Builder builder = IndexMetadata.builder("idx")
                .settings(settings(IndexVersion.current()).put(IndexSettings.FINAL_PIPELINE.getKey(), NOOP_PIPELINE_NAME))
                .numberOfShards(1)
                .numberOfReplicas(0);
            ProjectMetadata projectMetadata = ProjectMetadata.builder(randomUniqueProjectId()).put(builder).build();
            IndexRequest indexRequest = new IndexRequest("idx").setPipeline("pipeline1");
            IngestService.resolvePipelinesAndUpdateIndexRequest(indexRequest, indexRequest, projectMetadata);
            assertTrue(hasPipeline(indexRequest));
            assertTrue(indexRequest.isPipelineResolved());
            assertThat(indexRequest.getPipeline(), equalTo("pipeline1"));
            assertThat(indexRequest.getFinalPipeline(), equalTo(NOOP_PIPELINE_NAME));
        }
    }

    private static Tuple<String, Object> randomMapEntry() {
        return tuple(randomAlphaOfLength(5), randomObject());
    }

    private static Object randomObject() {
        return randomFrom(
            random(),
            ESTestCase::randomLong,
            () -> generateRandomStringArray(10, 5, true),
            () -> randomMap(3, 5, IngestServiceTests::randomMapEntry),
            () -> randomAlphaOfLength(5),
            ESTestCase::randomTimeValue,
            ESTestCase::randomDouble
        );
    }

    private IngestDocument eqIndexTypeId(final Map<String, Object> source) {
        return argThat(new IngestDocumentMatcher("_index", "_type", "_id", -3L, VersionType.INTERNAL, source));
    }

    private IngestDocument eqIndexTypeId(final long version, final VersionType versionType, final Map<String, Object> source) {
        return argThat(new IngestDocumentMatcher("_index", "_type", "_id", version, versionType, source));
    }

    private static IngestService createWithProcessors() {
        Map<String, Processor.Factory> processors = new HashMap<>();
        processors.put("set", (factories, tag, description, config, projectId) -> {
            String field = (String) config.remove("field");
            String value = (String) config.remove("value");
            return new FakeProcessor("set", tag, description, (ingestDocument) -> ingestDocument.setFieldValue(field, value));
        });
        processors.put("remove", (factories, tag, description, config, projectId) -> {
            String field = (String) config.remove("field");
            return new WrappingProcessorImpl("remove", tag, description, (ingestDocument -> ingestDocument.removeField(field))) {};
        });
        return createWithProcessors(processors);
    }

    private static IngestService createWithProcessors(Map<String, Processor.Factory> processors) {
        return createWithProcessors(processors, DataStream.DATA_STREAM_FAILURE_STORE_FEATURE::equals);
    }

    private static IngestService createWithProcessors(Map<String, Processor.Factory> processors, Predicate<NodeFeature> featureTest) {
        return createWithProcessors(processors, featureTest, FailureStoreMetrics.NOOP);
    }

    private static IngestService createWithProcessors(
        Map<String, Processor.Factory> processors,
        Predicate<NodeFeature> featureTest,
        FailureStoreMetrics failureStoreMetrics
    ) {
        return createWithProcessors(processors, featureTest, failureStoreMetrics, EmptySystemIndices.INSTANCE);
    }

    private static IngestService createWithProcessors(
        Map<String, Processor.Factory> processors,
        Predicate<NodeFeature> featureTest,
        FailureStoreMetrics failureStoreMetrics,
        SystemIndices systemIndices
    ) {
        Client client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.executor(anyString())).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        IngestService ingestService = new IngestService(
            mock(ClusterService.class),
            threadPool,
            null,
            null,
            null,
            List.of(new IngestPlugin() {
                @Override
                public Map<String, Processor.Factory> getProcessors(final Processor.Parameters parameters) {
                    return processors;
                }
            }),
            client,
            null,
            UserAgentParserRegistry.NOOP,
            IpLocationService.NOOP,
            failureStoreMetrics,
            TestProjectResolvers.alwaysThrow(),
            new FeatureService(List.of()) {
                @Override
                public boolean clusterHasFeature(ClusterState state, NodeFeature feature) {
                    return featureTest.test(feature);
                }
            },
            systemIndices
        );
        if (randomBoolean()) {
            /*
             * Testing the copy constructor directly is difficult because there is no equals() method in IngestService, but there is a lot
             * of private internal state. Here we use the copy constructor half the time in all of the unit tests, with the assumption that
             * if none of our tests observe any difference then the copy constructor is working as expected.
             */
            return new IngestService(ingestService);
        } else {
            return ingestService;
        }
    }

    private CompoundProcessor mockCompoundProcessor() {
        CompoundProcessor processor = mock(CompoundProcessor.class);
        doAnswer(args -> true).when(processor).isAsync();
        doAnswer(args -> {
            @SuppressWarnings("unchecked")
            BiConsumer<IngestDocument, Exception> handler = (BiConsumer) args.getArguments()[1];
            handler.accept((IngestDocument) args.getArguments()[0], null);
            return null;
        }).when(processor).execute(any(), any());
        return processor;
    }

    private class IngestDocumentMatcher implements ArgumentMatcher<IngestDocument> {

        private final IngestDocument ingestDocument;

        IngestDocumentMatcher(String index, String type, String id, long version, VersionType versionType, Map<String, Object> source) {
            this.ingestDocument = new IngestDocument(index, id, version, null, versionType, source);
        }

        @Override
        public boolean matches(IngestDocument other) {
            // ingest metadata and IngestCtxMap will not be the same (timestamp differs every time)
            return Objects.equals(ingestDocument.getSource(), other.getSource())
                && Objects.equals(ingestDocument.getMetadata().getMap(), other.getMetadata().getMap());
        }
    }

    private void assertProcessorStats(
        int processor,
        IngestStats stats,
        ProjectId projectId,
        String pipelineId,
        long count,
        long failed,
        long time
    ) {
        assertStats(stats.processorStats().get(projectId).get(pipelineId).get(processor).stats(), count, failed, time);
    }

    private void assertPipelineStats(
        List<IngestStats.PipelineStat> pipelineStats,
        ProjectId projectId,
        String pipelineId,
        long count,
        long failed,
        long time,
        long ingested,
        long produced
    ) {
        var pipeline = getPipeline(pipelineStats, projectId, pipelineId);
        assertStats(pipeline.stats(), count, failed, time);
        assertByteStats(pipeline.byteStats(), ingested, produced);
    }

    private void assertStats(IngestStats.Stats stats, long count, long failed, long time) {
        assertThat(stats.ingestCount(), equalTo(count));
        assertThat(stats.ingestCurrent(), equalTo(0L));
        assertThat(stats.ingestFailedCount(), equalTo(failed));
        assertThat(stats.ingestTimeInMillis(), greaterThanOrEqualTo(time));
    }

    private void assertByteStats(IngestStats.ByteStats byteStats, long ingested, long produced) {
        assertThat(byteStats.bytesIngested(), equalTo(ingested));
        assertThat(byteStats.bytesProduced(), equalTo(produced));
    }

    private IngestStats.PipelineStat getPipeline(List<IngestStats.PipelineStat> pipelineStats, ProjectId projectId, String id) {
        return pipelineStats.stream().filter(p1 -> p1.projectId().equals(projectId) && p1.pipelineId().equals(id)).findFirst().orElse(null);
    }

    private static List<IngestService.PipelineClusterStateUpdateTask> oneTask(ProjectId projectId, DeletePipelineRequest request) {
        return List.of(
            new IngestService.DeletePipelineClusterStateUpdateTask(projectId, ActionTestUtils.assertNoFailureListener(t -> {}), request)
        );
    }

    private static ClusterState executeDelete(ProjectId projectId, DeletePipelineRequest request, ClusterState clusterState) {
        try {
            return executeAndAssertSuccessful(clusterState, IngestService.PIPELINE_TASK_EXECUTOR, oneTask(projectId, request));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static void executeFailingDelete(ProjectId projectId, DeletePipelineRequest request, ClusterState clusterState)
        throws Exception {
        ClusterStateTaskExecutorUtils.executeAndThrowFirstFailure(
            clusterState,
            IngestService.PIPELINE_TASK_EXECUTOR,
            oneTask(projectId, request)
        );
    }

    private static List<IngestService.PipelineClusterStateUpdateTask> oneTask(ProjectId projectId, PutPipelineRequest request) {
        return oneTaskWithInstantSource(projectId, request, Instant::now);
    }

    private static List<IngestService.PipelineClusterStateUpdateTask> oneTaskWithInstantSource(
        final ProjectId projectId,
        final PutPipelineRequest request,
        final InstantSource instantSource
    ) {
        return List.of(
            new IngestService.PutPipelineClusterStateUpdateTask(
                projectId,
                ActionTestUtils.assertNoFailureListener(t -> {}),
                request,
                null, // these tests are not exercising the pipeline limits
                instantSource
            )
        );
    }

    private static ClusterState executePut(PutPipelineRequest request, ClusterState clusterState) {
        return executePut(DEFAULT_PROJECT_ID, request, clusterState);
    }

    private static ClusterState executePut(ProjectId projectId, PutPipelineRequest request, ClusterState clusterState) {
        return executePutWithInstantSource(projectId, request, clusterState, Instant::now);
    }

    private static ClusterState executePutWithInstantSource(
        final ProjectId projectId,
        final PutPipelineRequest request,
        final ClusterState clusterState,
        final InstantSource instantSource
    ) {
        try {
            return executeAndAssertSuccessful(
                clusterState,
                IngestService.PIPELINE_TASK_EXECUTOR,
                oneTaskWithInstantSource(projectId, request, instantSource)
            );
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static void executeFailingPut(PutPipelineRequest request, ClusterState clusterState) throws Exception {
        ClusterStateTaskExecutorUtils.executeAndThrowFirstFailure(
            clusterState,
            IngestService.PIPELINE_TASK_EXECUTOR,
            oneTask(DEFAULT_PROJECT_ID, request)
        );
    }

    /**
     * An ingest service with a pipeline "_id" that runs a single processor, and the project it is set up in.
     */
    private record ServiceAndProject(IngestService service, ProjectId projectId) {}

    private ServiceAndProject ingestServiceWithProcessor(Processor processor) {
        return ingestServiceWithProcessor(processor, FailureStoreMetrics.NOOP);
    }

    private ServiceAndProject ingestServiceWithProcessor(Processor processor, FailureStoreMetrics failureStoreMetrics) {
        IngestService ingestService = createWithProcessors(
            Map.of("mock", (factories, tag, description, config, projectId) -> processor),
            DataStream.DATA_STREAM_FAILURE_STORE_FEATURE::equals,
            failureStoreMetrics
        );
        PutPipelineRequest putRequest = putJsonPipelineRequest("_id", "{\"processors\": [{\"mock\" : {}}]}");
        var projectId = randomProjectIdOrDefault();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterState previousClusterState = clusterState;
        clusterState = executePut(projectId, putRequest, clusterState);
        ingestService.applyClusterState(new ClusterChangedEvent("", clusterState, previousClusterState));
        return new ServiceAndProject(ingestService, projectId);
    }

    /**
     * A processor that adds a field to every document, completing on the calling thread or, as the enrich processor does, on another one.
     */
    private static Processor fieldAddingProcessor(int fieldLength, boolean async) {
        return new AbstractProcessor("tag", null) {
            @Override
            public String getType() {
                return "mock";
            }

            @Override
            public boolean isAsync() {
                // the two argument execute is only called for async processors, which is how the enrich processor completes
                return true;
            }

            @Override
            public void execute(IngestDocument document, BiConsumer<IngestDocument, Exception> handler) {
                document.setFieldValue("added", "x".repeat(fieldLength));
                if (async) {
                    new Thread(() -> handler.accept(document, null)).start();
                } else {
                    handler.accept(document, null);
                }
            }
        };
    }

    private static BulkRequest bulkOfSmallDocuments(int size) {
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < size; i++) {
            bulkRequest.add(
                new IndexRequest("_index").id("_id" + i)
                    .source(XContentType.JSON, "field", "value" + i)
                    .setPipeline("_id")
                    .setFinalPipeline("_none")
            );
        }
        return bulkRequest;
    }

    public void testGrowthOfSourceIsChargedToAccountant() throws Exception {
        final boolean async = randomBoolean();
        final int fieldLength = randomIntBetween(1, 1000);
        final int size = randomIntBetween(1, 20);
        var setup = ingestServiceWithProcessor(fieldAddingProcessor(fieldLength, async));
        BulkRequest bulkRequest = bulkOfSmallDocuments(size);
        final long[] originalLengths = new long[size];
        for (int i = 0; i < size; i++) {
            originalLengths[i] = ((IndexRequest) bulkRequest.requests().get(i)).source().length();
        }

        final AtomicLong charged = new AtomicLong();
        final PlainActionFuture<Void> done = new PlainActionFuture<>();
        setup.service()
            .executeBulkRequest(
                setup.projectId(),
                size,
                bulkRequest.requests(),
                slot -> fail("nothing is dropped"),
                s -> false,
                (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
                (slot, e, status) -> fail(e),
                charged::addAndGet,
                done
            );
        done.get(10, TimeUnit.SECONDS);

        long expected = 0;
        for (int i = 0; i < size; i++) {
            long newLength = ((IndexRequest) bulkRequest.requests().get(i)).source().length();
            assertThat(newLength, greaterThan(originalLengths[i]));
            expected += newLength - originalLengths[i];
        }
        assertThat(charged.get(), equalTo(expected));
    }

    public void testShrinkingSourceIsNotCharged() throws Exception {
        var setup = ingestServiceWithProcessor(new TestProcessor(document -> document.removeField("field")));
        BulkRequest bulkRequest = bulkOfSmallDocuments(randomIntBetween(1, 10));

        final PlainActionFuture<Void> done = new PlainActionFuture<>();
        setup.service()
            .executeBulkRequest(
                setup.projectId(),
                bulkRequest.numberOfActions(),
                bulkRequest.requests(),
                slot -> fail("nothing is dropped"),
                s -> false,
                (slot, targetIndex, e) -> fail("Should not be redirecting failures"),
                (slot, e, status) -> fail(e),
                bytes -> fail("the sources shrank, but [" + bytes + "] was charged"),
                done
            );
        done.get(10, TimeUnit.SECONDS);
    }

    public void testRejectedGrowthFailsTheDocumentAndRestoresItsSource() throws Exception {
        final boolean async = randomBoolean();
        // a rejection must fail the item whether or not the failure store is enabled, a redirected one would be reported as a success
        final Boolean failureStoreResolution = randomFrom(true, false, null);
        final int size = randomIntBetween(2, 20);
        final int rejectedCharge = randomIntBetween(1, size);
        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        var setup = ingestServiceWithProcessor(
            fieldAddingProcessor(randomIntBetween(10, 100), async),
            new FailureStoreMetrics(meterRegistry)
        );
        BulkRequest bulkRequest = bulkOfSmallDocuments(size);
        final BytesReference[] originalSources = new BytesReference[size];
        for (int i = 0; i < size; i++) {
            originalSources[i] = ((IndexRequest) bulkRequest.requests().get(i)).source();
        }

        final AtomicInteger charges = new AtomicInteger();
        final Map<Integer, Exception> failures = new ConcurrentHashMap<>();
        final List<IndexDocFailureStoreStatus> failureStatuses = new CopyOnWriteArrayList<>();
        final PlainActionFuture<Void> done = new PlainActionFuture<>();
        setup.service()
            .executeBulkRequest(
                setup.projectId(),
                size,
                bulkRequest.requests(),
                slot -> fail("nothing is dropped"),
                s -> failureStoreResolution,
                (slot, targetIndex, e) -> fail("Rejections must not be redirected to the failure store"),
                (slot, e, status) -> {
                    failures.put(slot, e);
                    failureStatuses.add(status);
                },
                bytes -> {
                    // documents may complete in any order when async, so reject whichever one is charged at the chosen position
                    if (charges.incrementAndGet() == rejectedCharge) {
                        throw new EsRejectedExecutionException("out of memory budget", false);
                    }
                },
                done
            );
        done.get(10, TimeUnit.SECONDS);

        assertThat(charges.get(), equalTo(size));
        assertThat(failures.size(), equalTo(1));
        final int failedSlot = failures.keySet().iterator().next();
        final Exception failure = failures.get(failedSlot);
        assertThat(ExceptionsHelper.unwrapCause(failure), instanceOf(EsRejectedExecutionException.class));
        assertThat(ExceptionsHelper.status(failure), equalTo(RestStatus.TOO_MANY_REQUESTS));
        if (failureStoreResolution == null) {
            assertThat(failureStatuses, equalTo(List.of(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN)));
            assertFailureStoreMetrics(meterRegistry, 0, 0, 0);
        } else {
            assertThat(
                failureStatuses,
                equalTo(
                    List.of(
                        failureStoreResolution
                            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
                            : IndexDocFailureStoreStatus.NOT_ENABLED
                    )
                )
            );
            // only the rejected document is counted here, the others are counted once they are indexed
            assertFailureStoreMetrics(meterRegistry, 1, 0, 1);
        }
        for (int i = 0; i < size; i++) {
            IndexRequest request = (IndexRequest) bulkRequest.requests().get(i);
            if (i == failedSlot) {
                assertThat(request.source(), equalTo(originalSources[i]));
            } else {
                assertThat(request.source().length(), greaterThan(originalSources[i].length()));
            }
        }
    }

    public void testCapacityFailuresAreNotRedirectedToFailureStore() throws Exception {
        final RuntimeException capacityFailure = randomFrom(
            new EsRejectedExecutionException("queue is full", false),
            new CircuitBreakingException("too much", CircuitBreaker.Durability.TRANSIENT),
            new ElasticsearchStatusException("busy", RestStatus.TOO_MANY_REQUESTS),
            // only 429 blocks, such as the flood-stage one
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK))
        );
        assertFailureStoreRedirection(maybeWrapped(capacityFailure), false);
    }

    public void testOtherFailuresAreStillRedirectedToFailureStore() throws Exception {
        final RuntimeException otherFailure = randomFrom(
            new IllegalStateException("error"),
            new ElasticsearchException("boom"),
            new ElasticsearchStatusException("unavailable", RestStatus.SERVICE_UNAVAILABLE),
            // conflicts and retryable blocks are not about capacity, unlike at the shard level these are redirected
            new VersionConflictEngineException(new ShardId("index", "_na_", 0), "[id]", "version conflict"),
            new ClusterBlockException(Set.of(NoMasterBlockService.NO_MASTER_BLOCK_ALL))
        );
        assertFailureStoreRedirection(maybeWrapped(otherFailure), true);
    }

    /**
     * Wraps the failure as remote calls do. The pipeline additionally wraps any processor failure in an {@link IngestProcessorException}.
     */
    private static RuntimeException maybeWrapped(RuntimeException failure) {
        return randomBoolean() ? failure : new RemoteTransportException("remote", failure);
    }

    /**
     * Fails a single document in its pipeline, and checks whether it is redirected to the failure store if that is enabled, which status
     * it fails with otherwise, and that each outcome is reflected in the failure store metrics.
     */
    private void assertFailureStoreRedirection(RuntimeException processorFailure, boolean redirectIfEnabled) throws Exception {
        // true if the failure store is enabled, false if the target is a data stream without it, null if it is not a data stream
        final Boolean failureStoreResolution = randomFrom(true, false, null);
        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        var setup = ingestServiceWithProcessor(
            new TestProcessor("tag", "mock", null, processorFailure),
            new FailureStoreMetrics(meterRegistry)
        );
        BulkRequest bulkRequest = bulkOfSmallDocuments(1);

        final AtomicInteger redirected = new AtomicInteger();
        final List<IndexDocFailureStoreStatus> failureStatuses = new CopyOnWriteArrayList<>();
        final PlainActionFuture<Void> done = new PlainActionFuture<>();
        setup.service()
            .executeBulkRequest(
                setup.projectId(),
                1,
                bulkRequest.requests(),
                slot -> fail("nothing is dropped"),
                s -> failureStoreResolution,
                (slot, targetIndex, e) -> redirected.incrementAndGet(),
                (slot, e, status) -> failureStatuses.add(status),
                IngestMemoryAccountant.NOOP,
                done
            );
        done.get(10, TimeUnit.SECONDS);

        if (failureStoreResolution == null) {
            assertThat(redirected.get(), equalTo(0));
            assertThat(failureStatuses, equalTo(List.of(IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN)));
            assertFailureStoreMetrics(meterRegistry, 0, 0, 0);
        } else if (failureStoreResolution && redirectIfEnabled) {
            assertThat(redirected.get(), equalTo(1));
            assertThat(failureStatuses, empty());
            // the total is counted once the failure document is indexed
            assertFailureStoreMetrics(meterRegistry, 0, 1, 0);
        } else {
            assertThat(redirected.get(), equalTo(0));
            assertThat(
                failureStatuses,
                equalTo(
                    List.of(
                        failureStoreResolution
                            ? IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN
                            : IndexDocFailureStoreStatus.NOT_ENABLED
                    )
                )
            );
            // the document is neither indexed nor stored in the failure store, so it is rejected
            assertFailureStoreMetrics(meterRegistry, 1, 0, 1);
        }
    }

    private static void assertFailureStoreMetrics(RecordingMeterRegistry meterRegistry, long total, long failureStore, long rejected) {
        assertThat(measuredFailureStoreMetric(meterRegistry, FailureStoreMetrics.METRIC_TOTAL), equalTo(total));
        assertThat(measuredFailureStoreMetric(meterRegistry, FailureStoreMetrics.METRIC_FAILURE_STORE), equalTo(failureStore));
        assertThat(measuredFailureStoreMetric(meterRegistry, FailureStoreMetrics.METRIC_REJECTED), equalTo(rejected));
        for (Measurement measurement : meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, FailureStoreMetrics.METRIC_REJECTED)) {
            assertThat(measurement.attributes().get("error_location"), equalTo(FailureStoreMetrics.ErrorLocation.PIPELINE.name()));
            assertThat(measurement.attributes().get("failure_store"), equalTo(false));
        }
    }

    private static long measuredFailureStoreMetric(RecordingMeterRegistry meterRegistry, String metric) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, metric)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
    }
}
