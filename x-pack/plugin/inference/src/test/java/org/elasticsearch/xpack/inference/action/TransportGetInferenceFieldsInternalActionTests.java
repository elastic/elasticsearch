/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.inference.EndpointClusterState;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction;
import org.elasticsearch.xpack.core.inference.results.EmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.ml.inference.results.ErrorInferenceResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.inference.queries.MockInferenceClient;
import org.elasticsearch.xpack.inference.queries.MockInferenceGenerator;
import org.junit.After;
import org.junit.Before;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class TransportGetInferenceFieldsInternalActionTests extends ESTestCase {
    private ThreadPool threadPool;

    @Before
    public void setupThreadPool() {
        threadPool = createThreadPool();
    }

    @After
    public void shutdownThreadPool() throws Exception {
        terminate(threadPool);
    }

    public void testNoMatchingRemoteIndicesSkipsResolutionAndInference() {
        var clusterService = mock(ClusterService.class);
        var inferenceClient = mock(Client.class);
        try (
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            )
        ) {
            var action = new TransportGetInferenceFieldsInternalAction(
                transportService,
                mock(ActionFilters.class),
                clusterService,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                TestIndexNameExpressionResolver.newInstance(),
                inferenceClient
            );
            var request = new GetInferenceFieldsInternalAction.Request(
                new String[] { "missing*:index" },
                Map.of("field", 1.0f),
                false,
                false,
                new InferenceStringGroup("input"),
                null
            );
            var future = new PlainActionFuture<GetInferenceFieldsInternalAction.Response>();
            action.doExecute(mock(Task.class), request, ActionListener.assertOnce(future));

            var response = future.actionGet(TEST_REQUEST_TIMEOUT);
            assertTrue(response.getInferenceFieldsMap().isEmpty());
            assertTrue(response.getInferenceResultsMap().isEmpty());
            verifyNoInteractions(clusterService, inferenceClient);
        }
    }

    public void testCombineMultipleFloatEmbeddings() throws Exception {
        final String inferenceId = randomAlphaOfLength(8);
        var multipleEmbeddings = new GenericDenseEmbeddingFloatResults(
            List.of(
                new EmbeddingFloatResults.Embedding(new float[] { 1.0f, 0.0f }),
                new EmbeddingFloatResults.Embedding(new float[] { 0.0f, 1.0f })
            )
        );

        CheckedBiConsumer<SimilarityMeasure, Double, Exception> assertCombined = (similarity, expectedValue) -> {
            EndpointClusterState endpoint = new EndpointClusterState(
                null,
                TaskType.EMBEDDING,
                2,
                similarity,
                DenseVectorFieldMapper.ElementType.FLOAT
            );

            GetInferenceFieldsInternalAction.Response response = execute(inferenceId, endpoint, multipleEmbeddings).actionGet(
                TEST_REQUEST_TIMEOUT
            );

            InferenceResults inferenceResults = response.getInferenceResultsMap().get(inferenceId);
            assertThat(inferenceResults, instanceOf(MlDenseEmbeddingResults.class));
            assertArrayEquals(
                new double[] { expectedValue, expectedValue },
                ((MlDenseEmbeddingResults) inferenceResults).getInference(),
                1e-6
            );
        };

        // dot_product requires unit vectors, so the average is re-normalized
        assertCombined.accept(SimilarityMeasure.DOT_PRODUCT, 1.0 / Math.sqrt(2.0));
        assertCombined.accept(randomFrom(EnumSet.complementOf(EnumSet.of(SimilarityMeasure.DOT_PRODUCT))), 0.5);
    }

    public void testCombineMultipleNonFloatEmbeddings() {
        final String inferenceId = randomAlphaOfLength(8);
        var multipleByteEmbeddings = new GenericDenseEmbeddingByteResults(
            List.of(new EmbeddingByteResults.Embedding(new byte[] { 1, 2 }), new EmbeddingByteResults.Embedding(new byte[] { 3, 4 }))
        );

        EndpointClusterState endpoint = new EndpointClusterState(
            null,
            TaskType.EMBEDDING,
            2,
            randomFrom(SimilarityMeasure.values()),
            DenseVectorFieldMapper.ElementType.BYTE
        );

        // The failure is returned as data, so that the coordinating cluster raises it, and does not fail the action
        GetInferenceFieldsInternalAction.Response response = execute(inferenceId, endpoint, multipleByteEmbeddings).actionGet(
            TEST_REQUEST_TIMEOUT
        );

        InferenceResults inferenceResults = response.getInferenceResultsMap().get(inferenceId);
        assertThat(inferenceResults, instanceOf(ErrorInferenceResults.class));
        Exception error = ((ErrorInferenceResults) inferenceResults).getException();
        assertThat(error, instanceOf(IllegalArgumentException.class));
        assertThat(
            error.getMessage(),
            equalTo(
                "2 embeddings of type ["
                    + GenericDenseEmbeddingByteResults.NAME
                    + "] were returned for a single query input by inference ID ["
                    + inferenceId
                    + "]. Combining multiple embeddings is only supported for dense float embeddings."
            )
        );
    }

    /**
     * Runs the action for a request that targets a random index with one inference field using the given endpoint, where the endpoint
     * responds to every request with the given results.
     */
    private PlainActionFuture<GetInferenceFieldsInternalAction.Response> execute(
        String inferenceId,
        EndpointClusterState endpoint,
        InferenceServiceResults results
    ) {
        final String index = randomAlphaOfLength(8);
        final String field = randomAlphaOfLength(8);

        IndexMetadata indexMetadata = IndexMetadata.builder(index)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_INDEX_UUID, randomAlphaOfLength(10))
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putInferenceField(new InferenceFieldMetadata(field, inferenceId, new String[] { field }, null))
            .build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(indexMetadata, false).build())
            .build();
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);

        // The input does not affect the canned results
        Map<String, EndpointClusterState> endpoints = Map.of(inferenceId, endpoint);
        MockInferenceGenerator generator = new MockInferenceGenerator(endpoints) {
            @Override
            public InferenceServiceResults generateServiceResults(String requestedInferenceId, String input) {
                assertThat(requestedInferenceId, equalTo(inferenceId));
                return results;
            }
        };

        // The action uses the transport service to register its handler, so each action needs its own
        try (
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            )
        ) {
            TransportGetInferenceFieldsInternalAction action = new TransportGetInferenceFieldsInternalAction(
                transportService,
                mock(ActionFilters.class),
                clusterService,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                TestIndexNameExpressionResolver.newInstance(),
                new MockInferenceClient(threadPool, endpoints, Map.of(), generator)
            );

            var request = new GetInferenceFieldsInternalAction.Request(
                new String[] { index },
                Map.of(field, 1.0f),
                false,
                false,
                new InferenceStringGroup(randomAlphaOfLength(10)),
                null
            );

            PlainActionFuture<GetInferenceFieldsInternalAction.Response> future = new PlainActionFuture<>();
            action.doExecute(mock(Task.class), request, future);

            // The mock inference client responds synchronously, so the future is already complete and the service can be closed
            assertTrue(future.isDone());
            return future;
        }
    }
}
