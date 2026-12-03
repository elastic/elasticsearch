/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.vectors;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.MinimalServiceSettings;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.inference.results.EmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.SparseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.inference.queries.MockInferenceClient;
import org.elasticsearch.xpack.inference.queries.MockInferenceGenerator;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class EmbeddingQueryVectorBuilderFailureTests extends ESTestCase {
    private ThreadPool threadPool;

    @Before
    public void setupThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void shutdownThreadPool() {
        threadPool.shutdownNow();
    }

    public void testEmptyResults_ThrowsIllegalStateException() {
        var emptyResults = new GenericDenseEmbeddingFloatResults(List.of());

        var future = buildVectorWithResults(randomAlphaOfLength(8), emptyResults);
        var exception = expectThrows(IllegalStateException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(exception.getMessage(), equalTo("the query embedding response contains no results"));
    }

    public void testMultipleNonFloatResults_ThrowsIllegalArgumentException() {
        String inferenceId = randomAlphaOfLength(8);
        var multipleResults = new GenericDenseEmbeddingByteResults(
            List.of(new EmbeddingByteResults.Embedding(new byte[] { 1 }), new EmbeddingByteResults.Embedding(new byte[] { 2 }))
        );

        var future = buildVectorWithResults(inferenceId, multipleResults);
        var exception = expectThrows(IllegalArgumentException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(
            exception.getMessage(),
            equalTo(
                "2 embeddings of type ["
                    + GenericDenseEmbeddingByteResults.NAME
                    + "] were returned for a single query input by inference ID ["
                    + inferenceId
                    + "]. Combining multiple embeddings is only supported for dense float embeddings."
            )
        );
    }

    public void testReceivingSparseEmbeddingResults_ThrowsIllegalStateException() {
        var sparseResults = new SparseEmbeddingResults(
            List.of(new SparseEmbeddingResults.Embedding(List.of(new WeightedToken("token", 0.1f)), false))
        );

        var future = buildVectorWithResults(randomAlphaOfLength(8), sparseResults);
        var exception = expectThrows(IllegalStateException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(
            exception.getMessage(),
            equalTo(
                "expected inference results to be of type ["
                    + MlDenseEmbeddingResults.NAME
                    + "], received ["
                    + TextExpansionResults.NAME
                    + "]"
            )
        );
    }

    public void testDifferingEmbeddingDimensions_ThrowsIllegalStateException() {
        String inferenceId = randomAlphaOfLength(8);
        var differingDimensions = new GenericDenseEmbeddingFloatResults(
            List.of(
                new EmbeddingFloatResults.Embedding(new float[] { 1.0f, 0.0f }),
                new EmbeddingFloatResults.Embedding(new float[] { 1.0f, 0.0f, 0.0f })
            )
        );

        var future = buildVectorWithResults(inferenceId, differingDimensions);
        var exception = expectThrows(IllegalStateException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(
            exception.getMessage(),
            equalTo("Embeddings returned by inference ID [" + inferenceId + "] have differing dimensions [2] and [3]")
        );
    }

    /**
     * Runs {@link EmbeddingQueryVectorBuilder#buildVector} against an embedding endpoint that responds to every request with the given
     * results.
     */
    private PlainActionFuture<float[]> buildVectorWithResults(String inferenceId, InferenceServiceResults results) {
        Map<String, MinimalServiceSettings> endpoints = Map.of(
            inferenceId,
            new MinimalServiceSettings(
                null,
                TaskType.EMBEDDING,
                2,
                randomFrom(SimilarityMeasure.values()),
                DenseVectorFieldMapper.ElementType.FLOAT
            )
        );

        // The input does not affect the canned results
        MockInferenceGenerator generator = new MockInferenceGenerator(endpoints) {
            @Override
            public InferenceServiceResults generateServiceResults(String inferenceId, String input) {
                return results;
            }
        };

        var client = new MockInferenceClient(threadPool, endpoints, Map.of(), generator);
        var builder = new EmbeddingQueryVectorBuilder(inferenceId, new InferenceStringGroup(randomAlphaOfLength(10)), null);

        PlainActionFuture<float[]> future = new PlainActionFuture<>();
        builder.buildVector(client, future);
        return future;
    }
}
