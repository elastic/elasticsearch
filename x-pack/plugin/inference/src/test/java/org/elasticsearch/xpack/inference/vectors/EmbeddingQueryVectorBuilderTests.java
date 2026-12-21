/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.vectors;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.EndpointClusterState;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.InferenceStringGroupTests;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.test.AbstractQueryVectorBuilderTestCase;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.inference.InferencePlugin;
import org.elasticsearch.xpack.inference.queries.MockInferenceClient;
import org.elasticsearch.xpack.inference.queries.MockInferenceGenerator;

import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest.TIMEOUT_NOT_DETERMINED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.core.IsInstanceOf.instanceOf;

public class EmbeddingQueryVectorBuilderTests extends AbstractQueryVectorBuilderTestCase<EmbeddingQueryVectorBuilder> {

    @Override
    protected List<SearchPlugin> additionalPlugins() {
        return List.of(new InferencePlugin(Settings.EMPTY));
    }

    @Override
    protected void doAssertClientRequest(ActionRequest request, EmbeddingQueryVectorBuilder builder) {
        assertThat(request, instanceOf(EmbeddingAction.Request.class));
        EmbeddingAction.Request embeddingRequest = (EmbeddingAction.Request) request;

        assertEquals(builder.getInferenceId(), embeddingRequest.getInferenceEntityId());
        assertEquals(TaskType.ANY, embeddingRequest.getTaskType());
        assertThat(embeddingRequest.getEmbeddingRequest().inputs(), hasSize(1));

        int expectedInputSize = builder.getInput().inferenceStrings().size();
        assertThat(embeddingRequest.getEmbeddingRequest().inputs().getFirst().inferenceStrings(), hasSize(expectedInputSize));

        TimeValue expectedTimeout = builder.getTimeout() != null ? builder.getTimeout() : TIMEOUT_NOT_DETERMINED;
        assertEquals(expectedTimeout, embeddingRequest.getTimeout());
    }

    @Override
    protected ActionResponse createResponse(float[] array, EmbeddingQueryVectorBuilder builder) {
        return new InferenceAction.Response(new GenericDenseEmbeddingFloatResults(List.of(new EmbeddingFloatResults.Embedding(array))));
    }

    @Override
    protected Writeable.Reader<EmbeddingQueryVectorBuilder> instanceReader() {
        return EmbeddingQueryVectorBuilder::new;
    }

    @Override
    protected EmbeddingQueryVectorBuilder createTestInstance() {
        TimeValue timeout = randomBoolean() ? TimeValue.timeValueMillis(randomLongBetween(1, 60000)) : null;
        return new EmbeddingQueryVectorBuilder(randomAlphaOfLength(10), InferenceStringGroupTests.createRandom(), timeout);
    }

    @Override
    protected EmbeddingQueryVectorBuilder mutateInstance(EmbeddingQueryVectorBuilder instance) throws IOException {
        String inferenceId = instance.getInferenceId();
        InferenceStringGroup input = instance.getInput();
        TimeValue timeout = instance.getTimeout();

        switch (randomIntBetween(0, 2)) {
            case 0 -> inferenceId = randomValueOtherThan(instance.getInferenceId(), () -> randomAlphaOfLength(10));
            case 1 -> input = randomValueOtherThan(instance.getInput(), InferenceStringGroupTests::createRandom);
            case 2 -> timeout = timeout == null ? TimeValue.timeValueMillis(randomLongBetween(1, 60000)) : null;
            default -> throw new AssertionError("Unexpected value");
        }

        return new EmbeddingQueryVectorBuilder(inferenceId, input, timeout);
    }

    @Override
    protected EmbeddingQueryVectorBuilder doParseInstance(XContentParser parser) throws IOException {
        return EmbeddingQueryVectorBuilder.fromXContent(parser);
    }

    /**
     * An entry that is not an object, such as a string, must be rejected wherever it is in the array. In particular it must not be
     * skipped when it is followed by an object.
     */
    public void testParser_withNonObjectEntryInInputArray_throws() throws IOException {
        var nonObjectEntry = randomFrom("\"some text\"", "1", "true", "null", "[\"nested\"]");
        var object = "{\"type\": \"text\", \"value\": \"some text\"}";
        var input = randomFrom(
            List.of(nonObjectEntry),
            List.of(nonObjectEntry, object),
            List.of(object, nonObjectEntry),
            List.of(object, nonObjectEntry, object)
        );
        var requestJson = Strings.format("""
            {
                "inference_id": "my-endpoint",
                "input": [%s]
            }
            """, String.join(", ", input));
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> EmbeddingQueryVectorBuilder.fromXContent(parser));
            assertThat(exception.getMessage(), containsString("[embedding] failed to parse field [input]"));
            assertThat(exception.getCause().getMessage(), containsString("Expected an object with [type] and [value] but found"));
        }
    }

    /**
     * Verify that {@link EmbeddingQueryVectorBuilder} combines multiple float embeddings returned by the inference service by averaging
     * them.
     */
    public void testVectorFetchWithAveraging() {
        try (var threadPool = createThreadPool()) {
            BiConsumer<SimilarityMeasure, float[]> assertBuiltVector = (similarity, expected) -> {
                String randomInferenceId = randomAlphaOfLength(8);
                Map<String, EndpointClusterState> endpoints = Map.of(
                    randomInferenceId,
                    new EndpointClusterState(null, TaskType.EMBEDDING, 2, similarity, DenseVectorFieldMapper.ElementType.FLOAT)
                );

                // The input does not affect dense results, so return the same embeddings for every input
                MockInferenceGenerator generator = new MockInferenceGenerator(endpoints) {
                    @Override
                    public InferenceServiceResults generateServiceResults(String inferenceId, String input) {
                        assertEquals(randomInferenceId, inferenceId);
                        return new GenericDenseEmbeddingFloatResults(
                            List.of(
                                new EmbeddingFloatResults.Embedding(new float[] { 1.0f, 0.0f }),
                                new EmbeddingFloatResults.Embedding(new float[] { 0.0f, 1.0f })
                            )
                        );
                    }
                };

                var client = new MockInferenceClient(threadPool, endpoints, Map.of(), generator);
                var builder = new EmbeddingQueryVectorBuilder(randomInferenceId, new InferenceStringGroup(randomAlphaOfLength(10)), null);

                PlainActionFuture<float[]> future = new PlainActionFuture<>();
                builder.buildVector(client, future);

                assertArrayEquals(expected, future.actionGet(TEST_REQUEST_TIMEOUT), 1e-6f);
            };

            float unitComponent = (float) (1.0 / Math.sqrt(2.0));
            assertBuiltVector.accept(SimilarityMeasure.DOT_PRODUCT, new float[] { unitComponent, unitComponent });
            assertBuiltVector.accept(
                randomFrom(EnumSet.complementOf(EnumSet.of(SimilarityMeasure.DOT_PRODUCT))),
                new float[] { 0.5f, 0.5f }
            );
        }
    }
}
