/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.ResponseListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.results.DecisionResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.DocumentExtractionResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.RankedDocsResults;
import org.elasticsearch.xpack.core.inference.results.SparseEmbeddingResults;
import org.elasticsearch.xpack.inference.external.response.streaming.ServerSentEvent;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class InferenceBaseRestTest extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .plugin("inference-service-test")
        .user("x_pack_rest_user", "x-pack-test-password")
        .build();

    @ClassRule
    public static MlModelServer mlModelServer = new MlModelServer();

    @Before
    public void setMlModelRepository() throws IOException {
        assertOK(mlModelServer.setMlModelRepository(adminClient()));
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        String token = basicAuthHeaderValue("x_pack_rest_user", new SecureString("x-pack-test-password".toCharArray()));
        return Settings.builder()
            .put(ThreadContext.PREFIX + ".Authorization", token)
            .put(CLIENT_SOCKET_TIMEOUT, "120s")  // Long timeout for model download
            .build();
    }

    static String mockSparseServiceModelConfig() {
        return mockSparseServiceModelConfig(null);
    }

    static String mockSparseServiceModelConfig(@Nullable TaskType taskTypeInBody) {
        var taskType = taskTypeInBody == null ? "" : "\"task_type\": \"" + taskTypeInBody + "\",";
        return Strings.format("""
            {
              %s
              "service": "test_service",
              "service_settings": {
                "model": "my_model",
                "hidden_field": "my_hidden_value",
                "api_key": "abc64"
              },
              "task_settings": {
                "temperature": 3
              }
            }
            """, taskType);
    }

    static String updateConfig(@Nullable TaskType taskTypeInBody, String apiKey, int temperature) {
        var taskType = taskTypeInBody == null ? "" : "\"task_type\": \"" + taskTypeInBody + "\",";
        return Strings.format("""
            {
              %s
              "service_settings": {
                "api_key": "%s"
              },
              "task_settings": {
                "temperature": %d
              }
            }
            """, taskType, apiKey, temperature);
    }

    static String updateConfigWithFailedValidationFlag(TaskType taskType) {
        return Strings.format("""
            {
              "task_type": "%s",
              "service_settings": {
                "api_key": "some_new_api_key"
              },
              "task_settings": {
                "should_fail_validation": true
              }
            }
            """, taskType);
    }

    static String mockCompletionServiceModelConfig(@Nullable TaskType taskTypeInBody, String service) {
        var taskType = taskTypeInBody == null ? "" : "\"task_type\": \"" + taskTypeInBody + "\",";
        return Strings.format("""
            {
              %s
              "service": "%s",
              "service_settings": {
                "model": "my_model",
                "api_key": "abc64"
              },
              "task_settings": {
                "temperature": 3
              }
            }
            """, taskType, service);
    }

    static String mockSparseServiceModelConfig(@Nullable TaskType taskTypeInBody, boolean shouldReturnHiddenField) {
        var taskType = taskTypeInBody == null ? "" : "\"task_type\": \"" + taskTypeInBody + "\",";
        return Strings.format("""
            {
              %s
              "service": "test_service",
              "service_settings": {
                "model": "my_model",
                "hidden_field": "my_hidden_value",
                "should_return_hidden_field": %s,
                "api_key": "abc64"
              },
              "task_settings": {
                "temperature": 3
              }
            }
            """, taskType, shouldReturnHiddenField);
    }

    static String mockTextEmbeddingServiceModelConfig() {
        return """
            {
              "task_type": "text_embedding",
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_dense_vector_model",
                "api_key": "abc64",
                "dimensions": 246
              },
              "task_settings": {
              }
            }
            """;
    }

    static String mockTextEmbeddingServiceModelConfig(int dimensions) {
        return Strings.format("""
            {
              "task_type": "text_embedding",
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_dense_vector_model",
                "api_key": "abc64",
                "dimensions": %s
              },
              "task_settings": {
              }
            }
            """, dimensions);
    }

    static String mockTextEmbeddingServiceModelConfig_NoDimensions() {
        return Strings.format("""
            {
              "task_type": "text_embedding",
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_dense_vector_model",
                "api_key": "abc64"
              },
              "task_settings": {
              }
            }
            """);
    }

    static String mockRerankServiceModelConfig() {
        return """
            {
              "service": "test_reranking_service",
              "service_settings": {
                 "model_id": "my_model",
                 "api_key": "abc64"
              },
              "task_settings": {
              }
            }
            """;
    }

    static String mockDecisionServiceModelConfig() {
        return """
            {
              "service": "test_decision_service",
              "service_settings": {
                 "model_id": "my_model",
                 "api_key": "abc64"
              },
              "task_settings": {
                "questions": {
                  "is_complaint": {
                    "type": "predicate",
                    "instructions": "Is the customer complaining?"
                  },
                  "team": {
                    "type": "choice",
                    "instructions": "Which team should handle this?",
                    "choices": {
                      "billing": "Charges, refunds, invoices",
                      "shipping": "Delivery status, delays, lost packages",
                      "other": null
                    }
                  }
                }
              }
            }
            """;
    }

    static String mockDocumentExtractionServiceModelConfig() {
        return """
            {
              "service": "test_document_extraction_service",
              "service_settings": {
                 "model_id": "my_model",
                 "api_key": "abc64"
              },
              "task_settings": {
              }
            }
            """;
    }

    static String mockEmbeddingServiceModelConfig() {
        return mockEmbeddingServiceModelConfig(246);
    }

    static String mockEmbeddingServiceModelConfig(int dimensions) {
        return Strings.format("""
            {
              "task_type": "embedding",
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_dense_vector_model",
                "api_key": "abc64",
                "dimensions": %s
              },
              "task_settings": {
              }
            }
            """, dimensions);
    }

    static String mockEmbeddingServiceModelConfig_NoDimensions() {
        return Strings.format("""
            {
              "task_type": "embedding",
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_dense_vector_model",
                "api_key": "abc64"
              },
              "task_settings": {
              }
            }
            """);
    }

    static void deleteModel(String modelId) throws IOException {
        var request = new Request("DELETE", "_inference/" + modelId);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
    }

    static Response deleteModel(String modelId, String queryParams) throws IOException {
        var request = new Request("DELETE", "_inference/" + modelId + "?" + queryParams);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return response;
    }

    static void deleteModel(String modelId, TaskType taskType) throws IOException {
        var request = new Request("DELETE", Strings.format("_inference/%s/%s", taskType, modelId));
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
    }

    protected void putSemanticText(String endpointId, String indexName) throws IOException {
        var request = new Request("PUT", Strings.format("%s", indexName));
        String body = Strings.format("""
            {
                "mappings": {
                "properties": {
                    "inference_field": {
                        "type": "semantic_text",
                            "inference_id": "%s"
                    }
                }
                }
            }
            """, endpointId);
        request.setJsonEntity(body);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
    }

    protected void putSemanticText(String endpointId, String searchEndpointId, String indexName) throws IOException {
        var request = new Request("PUT", Strings.format("%s", indexName));
        String body = Strings.format("""
            {
                "mappings": {
                "properties": {
                    "inference_field": {
                        "type": "semantic_text",
                            "inference_id": "%s",
                            "search_inference_id": "%s"
                    }
                }
                }
            }
            """, endpointId, searchEndpointId);
        request.setJsonEntity(body);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
    }

    static Map<String, Object> putModel(String modelId, String modelConfig, TaskType taskType) throws IOException {
        String endpoint = Strings.format("_inference/%s/%s?error_trace", taskType, modelId);
        return putRequest(endpoint, modelConfig);
    }

    static Map<String, Object> updateEndpoint(String inferenceID, String modelConfig, TaskType taskType) throws IOException {
        String endpoint = Strings.format("_inference/%s/%s/_update", taskType, inferenceID);
        return putRequest(endpoint, modelConfig);
    }

    static Map<String, Object> updateEndpoint(String inferenceID, String modelConfig) throws IOException {
        String endpoint = Strings.format("_inference/%s/_update", inferenceID);
        return putRequest(endpoint, modelConfig);
    }

    protected Map<String, Object> putPipeline(String pipelineId, String modelId) throws IOException {
        String endpoint = Strings.format("_ingest/pipeline/%s", pipelineId);
        String body = """
            {
              "description": "Test pipeline",
              "processors": [
                {
                  "inference": {
                    "model_id": "%s"
                  }
                }
              ]
            }
            """.formatted(modelId);
        return putRequest(endpoint, body);
    }

    protected void deletePipeline(String pipelineId) throws IOException {
        var request = new Request("DELETE", Strings.format("_ingest/pipeline/%s", pipelineId));
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
    }

    /**
     * Task type should be in modelConfig
     */
    static Map<String, Object> putModel(String modelId, String modelConfig) throws IOException {
        String endpoint = Strings.format("_inference/%s", modelId);
        return putRequest(endpoint, modelConfig);
    }

    static Map<String, Object> putRequest(String endpoint, String body) throws IOException {
        var request = new Request("PUT", endpoint);
        request.setJsonEntity(body);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    Map<String, Object> postRequest(String endpoint, String body) throws IOException {
        var request = new Request("POST", endpoint);
        request.setJsonEntity(body);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    protected Map<String, Object> putE5TrainedModels() throws IOException {
        return putE5TrainedModels(".multilingual-e5-small");
    }

    protected Map<String, Object> putE5TrainedModels(String deploymentId) throws IOException {
        var request = new Request("PUT", Strings.format("_ml/trained_models/%s?wait_for_completion=true", deploymentId));

        String body = """
                {
                    "input": {
                    "field_names": ["text_field"]
                    }
                }
            """;

        request.setJsonEntity(body);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    protected Map<String, Object> deployE5TrainedModels() throws IOException {
        return deployE5TrainedModels(".multilingual-e5-small");
    }

    protected Map<String, Object> deployE5TrainedModels(String deploymentId) throws IOException {
        var request = new Request("POST", Strings.format("_ml/trained_models/%s/deployment/_start?wait_for=fully_allocated", deploymentId));

        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> getModel(String modelId) throws IOException {
        var endpoint = Strings.format("_inference/%s?error_trace", modelId);
        return ((List<Map<String, Object>>) getInternalAsMap(endpoint).get("endpoints")).get(0);
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> getModels(String modelId, TaskType taskType) throws IOException {
        var endpoint = Strings.format("_inference/%s/%s", taskType, modelId);
        return (List<Map<String, Object>>) getInternalAsMap(endpoint).get("endpoints");
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> getAllModels() throws IOException {
        return (List<Map<String, Object>>) getInternalAsMap("_inference/_all").get("endpoints");
    }

    /**
     * Ensure that the internal inference indices shards have been initialized.
     */
    public static void initInferenceIndices() throws Exception {
        assertBusy(() -> {
            try {
                var request = new Request("GET", "_inference/_all");
                client().performRequest(request);
            } catch (ResponseException e) {
                // Translate the exception to an AssertionError so assertBusy can retry it
                fail();
            }
        });
    }

    private static Map<String, Object> getInternalAsMap(String endpoint) throws IOException {
        var request = new Request("GET", endpoint);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    protected static Map<String, Object> getTrainedModelStats(String modelId) throws IOException {
        var request = new Request("GET", "/_ml/trained_models/" + modelId + "/_stats");
        return entityAsMap(client().performRequest(request));
    }

    protected Map<String, Object> infer(String modelId, List<String> input) throws IOException {
        var endpoint = Strings.format("_inference/%s", modelId);
        return inferInternal(endpoint, input, null, Map.of());
    }

    protected Map<String, Object> rerankInfer(String modelId, List<String> input, String query) throws IOException {
        var endpoint = Strings.format("_inference/%s", modelId);
        return inferInternal(endpoint, input, query, Map.of());
    }

    protected Deque<ServerSentEvent> streamInferOnMockService(
        String modelId,
        TaskType taskType,
        List<String> input,
        @Nullable Consumer<Response> responseConsumerCallback
    ) throws Exception {
        var endpoint = Strings.format("_inference/%s/%s/_stream", taskType, modelId);
        return callAsync(endpoint, input, responseConsumerCallback);
    }

    protected Deque<ServerSentEvent> unifiedCompletionInferOnMockService(
        String modelId,
        TaskType taskType,
        List<String> input,
        @Nullable Consumer<Response> responseConsumerCallback
    ) throws Exception {
        var endpoint = Strings.format("_inference/%s/%s/_stream", taskType, modelId);
        return callAsyncUnified(endpoint, input, "user", responseConsumerCallback);
    }

    protected Deque<ServerSentEvent> unifiedCompletionTemplateInferOnMockService(
        String modelId,
        String templateId,
        int templateVersion,
        Map<String, Object> variables
    ) throws Exception {
        var endpoint = Strings.format("_inference/%s/%s/_stream", TaskType.CHAT_COMPLETION, modelId);
        var request = new Request("POST", endpoint);
        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        builder.startObject();
        builder.startObject("template");
        builder.field("id", templateId);
        builder.field("version", templateVersion);
        builder.field("variables", variables);
        builder.endObject();
        builder.endObject();
        request.setJsonEntity(org.elasticsearch.common.Strings.toString(builder));
        return execAsyncCall(request, null);
    }

    protected Map<String, Object> embedding(String modelId, List<InferenceString> input) throws IOException {
        var endpoint = Strings.format("_inference/embedding/%s", modelId);
        var request = new Request("POST", endpoint);
        request.setJsonEntity(jsonBodyEmbedding(input));
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    private Deque<ServerSentEvent> callAsync(String endpoint, List<String> input, @Nullable Consumer<Response> responseConsumerCallback)
        throws Exception {
        var request = new Request("POST", endpoint);
        request.setJsonEntity(jsonBody(input, null));

        return execAsyncCall(request, responseConsumerCallback);
    }

    private Deque<ServerSentEvent> execAsyncCall(Request request, @Nullable Consumer<Response> responseConsumerCallback) throws Exception {
        var responseConsumer = new AsyncInferenceResponseConsumer();
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setHttpAsyncResponseConsumerFactory(() -> responseConsumer).build());
        var latch = new CountDownLatch(1);
        client().performRequestAsync(request, new ResponseListener() {
            @Override
            public void onSuccess(Response response) {
                if (responseConsumerCallback != null) {
                    responseConsumerCallback.accept(response);
                }
                latch.countDown();
            }

            @Override
            public void onFailure(Exception exception) {
                latch.countDown();
            }
        });
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        return responseConsumer.events();
    }

    private Deque<ServerSentEvent> callAsyncUnified(
        String endpoint,
        List<String> input,
        String role,
        @Nullable Consumer<Response> responseConsumerCallback
    ) throws Exception {
        var request = new Request("POST", endpoint);

        request.setJsonEntity(createUnifiedJsonBody(input, role));
        return execAsyncCall(request, responseConsumerCallback);
    }

    private String createUnifiedJsonBody(List<String> input, String role) throws IOException {
        var messages = input.stream().map(i -> Map.of("content", i, "role", role)).toList();
        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        builder.startObject();
        builder.field("messages", messages);
        builder.endObject();
        return org.elasticsearch.common.Strings.toString(builder);
    }

    protected Map<String, Object> infer(String modelId, TaskType taskType, List<String> input) throws IOException {
        var endpoint = Strings.format("_inference/%s/%s", taskType, modelId);
        return inferInternal(endpoint, input, null, Map.of());
    }

    protected Map<String, Object> infer(String modelId, TaskType taskType, List<String> input, Map<String, String> queryParameters)
        throws IOException {
        var endpoint = Strings.format("_inference/%s/%s?error_trace", taskType, modelId);
        return inferInternal(endpoint, input, null, queryParameters);
    }

    protected Map<String, Object> infer(
        String modelId,
        TaskType taskType,
        List<String> input,
        String query,
        Map<String, String> queryParameters
    ) throws IOException {
        var endpoint = Strings.format("_inference/%s/%s?error_trace", taskType, modelId);
        return inferInternal(endpoint, input, query, queryParameters);
    }

    protected Request createInferenceRequest(
        String endpoint,
        List<String> input,
        @Nullable String query,
        Map<String, String> queryParameters
    ) {
        var request = new Request("POST", endpoint);
        request.setJsonEntity(jsonBody(input, query));
        if (queryParameters.isEmpty() == false) {
            request.addParameters(queryParameters);
        }
        return request;
    }

    private Map<String, Object> inferInternal(
        String endpoint,
        List<String> input,
        @Nullable String query,
        Map<String, String> queryParameters
    ) throws IOException {
        var request = createInferenceRequest(endpoint, input, query, queryParameters);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    private String jsonBody(List<String> input, @Nullable String query) {
        final StringBuilder bodyBuilder = new StringBuilder("{");

        if (query != null) {
            bodyBuilder.append("\"query\":\"").append(query).append("\",");
        }

        bodyBuilder.append("\"input\": [");
        for (var in : input) {
            bodyBuilder.append('"').append(in).append('"').append(',');
        }
        // remove last comma
        bodyBuilder.deleteCharAt(bodyBuilder.length() - 1);
        bodyBuilder.append("]}");
        return bodyBuilder.toString();
    }

    private String jsonBodyEmbedding(List<InferenceString> inputs) {
        final StringBuilder bodyBuilder = new StringBuilder("{\"input\": [");
        String contents = inputs.stream().map(s -> Strings.format("""
            {"content": {"type": "%s", "format": "%s", "value": "%s"}}
            """, s.dataType(), s.dataFormat(), s.value())).collect(Collectors.joining(","));
        bodyBuilder.append(contents);
        bodyBuilder.append("]}");
        return bodyBuilder.toString();
    }

    protected Map<String, Object> decisionInfer(String modelId, Object input) throws IOException {
        return decisionInfer(modelId, input, null);
    }

    /**
     * @param input        The {@code input} of the request in any of its forms: a string, or a map for a content object or for several
     *                     parts
     * @param taskSettings The {@code task_settings} of the request, or {@code null} to omit them
     */
    protected Map<String, Object> decisionInfer(String modelId, Object input, @Nullable Map<String, Object> taskSettings)
        throws IOException {
        var endpoint = Strings.format("_inference/decision/%s", modelId);
        var request = new Request("POST", endpoint);
        try (var body = XContentFactory.jsonBuilder()) {
            body.startObject().field("input", input);
            if (taskSettings != null) {
                body.field("task_settings", taskSettings);
            }
            request.setJsonEntity(Strings.toString(body.endObject()));
        }
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    protected Map<String, Object> documentExtractionInfer(String modelId, List<InferenceString> input) throws IOException {
        return documentExtractionInfer(modelId, input, null);
    }

    protected Map<String, Object> documentExtractionInfer(String modelId, List<InferenceString> input, @Nullable String outputFormat)
        throws IOException {
        var endpoint = Strings.format("_inference/document_extraction/%s", modelId);
        var request = new Request("POST", endpoint);
        request.setJsonEntity(jsonBodyDocumentExtraction(input, outputFormat));
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    private String jsonBodyDocumentExtraction(List<InferenceString> inputs, @Nullable String outputFormat) {
        final StringBuilder bodyBuilder = new StringBuilder("{\"input\": [");
        String contents = inputs.stream().map(s -> Strings.format("""
            {"content": {"type": "%s", "format": "%s", "value": "%s"}}
            """, s.dataType(), s.dataFormat(), s.value())).collect(Collectors.joining(","));
        bodyBuilder.append(contents);
        bodyBuilder.append("]");
        if (outputFormat != null) {
            bodyBuilder.append(", \"task_settings\": {\"output_format\": \"").append(outputFormat).append("\"}");
        }
        bodyBuilder.append("}");
        return bodyBuilder.toString();
    }

    @SuppressWarnings("unchecked")
    protected void assertNonEmptyInferenceResults(Map<String, Object> resultMap, int expectedNumberOfResults, TaskType taskType) {
        switch (taskType) {
            case RERANK -> {
                var results = (List<Map<String, Object>>) resultMap.get(RankedDocsResults.RERANK);
                assertThat(results, hasSize(expectedNumberOfResults));
            }
            case SPARSE_EMBEDDING -> {
                var results = (List<Map<String, Object>>) resultMap.get(SparseEmbeddingResults.SPARSE_EMBEDDING);
                assertThat(results, hasSize(expectedNumberOfResults));
            }
            case TEXT_EMBEDDING -> {
                var results = (List<Map<String, Object>>) resultMap.get(DenseEmbeddingFloatResults.TEXT_EMBEDDING);
                assertThat(results, hasSize(expectedNumberOfResults));
            }
            case EMBEDDING -> {
                var results = (List<Map<String, Object>>) resultMap.get(GenericDenseEmbeddingFloatResults.EMBEDDINGS);
                assertThat(results, hasSize(expectedNumberOfResults));
            }
            case DECISION -> {
                var decision = (Map<String, Object>) resultMap.get(DecisionResults.DECISION);
                var answers = (Map<String, Object>) decision.get(DecisionResults.ANSWERS);
                assertThat(answers, aMapWithSize(expectedNumberOfResults));
            }
            case DOCUMENT_EXTRACTION -> {
                var results = (List<Map<String, Object>>) resultMap.get(DocumentExtractionResults.DOCUMENT_EXTRACTION);
                assertThat(results, hasSize(expectedNumberOfResults));
            }
            default -> fail("test with task type [" + taskType + "] are not supported yet");
        }
    }

    public static void assertStatusOkOrCreated(Response response) throws IOException {
        int statusCode = response.getStatusLine().getStatusCode();
        // Once EntityUtils.toString(entity) is called the entity cannot be reused.
        // Avoid that call with check here.
        if (statusCode == 200 || statusCode == 201) {
            return;
        }

        String responseStr = EntityUtils.toString(response.getEntity());
        assertThat(responseStr, response.getStatusLine().getStatusCode(), anyOf(equalTo(200), equalTo(201)));
    }

    protected Map<String, Object> getTrainedModel(String inferenceEntityId) throws IOException {
        var endpoint = Strings.format("_ml/trained_models/%s/_stats", inferenceEntityId);
        var request = new Request("GET", endpoint);
        var response = client().performRequest(request);
        assertStatusOkOrCreated(response);
        return entityAsMap(response);
    }

    @SuppressWarnings("unchecked")
    protected Map<String, Map<String, Object>> getMinimalConfigs() throws IOException {
        var endpoint = "_cluster/state?filter_path=metadata.model_registry";
        var request = new Request("GET", endpoint);
        var response = client().performRequest(request);
        assertOK(response);
        return (Map<String, Map<String, Object>>) XContentMapValues.extractValue("metadata.model_registry.models", entityAsMap(response));
    }
}
