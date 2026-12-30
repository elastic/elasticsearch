/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.elastic.response;

import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.Strings;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.StatusHeuristic;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.completion.Reasoning;
import org.elasticsearch.inference.metadata.EndpointMetadata;
import org.elasticsearch.inference.metadata.EndpointMetadata.Display;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.chunking.SentenceBoundaryChunkingSettings;
import org.elasticsearch.xpack.core.inference.chunking.WordBoundaryChunkingSettings;
import org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceService;
import org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceServiceComponents;
import org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceServiceModel;
import org.elasticsearch.xpack.inference.services.elastic.authorization.ElasticInferenceServiceAuthorizationModel;
import org.elasticsearch.xpack.inference.services.elastic.compatibility.CompletionCompatibilityService;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceChatCompletionTaskSettings;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceCompletionModel;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceCompletionServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.denseembeddings.ElasticInferenceServiceDenseEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.elastic.denseembeddings.ElasticInferenceServiceDenseEmbeddingsServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.rerank.ElasticInferenceServiceRerankModel;
import org.elasticsearch.xpack.inference.services.elastic.rerank.ElasticInferenceServiceRerankServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.sparseembeddings.ElasticInferenceServiceSparseEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.elastic.sparseembeddings.ElasticInferenceServiceSparseEmbeddingsServiceSettings;
import org.elasticsearch.xpack.inference.services.settings.ImmutableEmptyTaskSettings;

import java.io.IOException;
import java.time.LocalDate;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.inference.completion.Reasoning.ReasoningEffort;
import static org.elasticsearch.inference.completion.Reasoning.ReasoningSummary;
import static org.elasticsearch.xpack.inference.services.elastic.authorization.EndpointSchemaMigration.ENDPOINT_SCHEMA_VERSION;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ElasticInferenceServiceAuthorizationResponseEntityTests extends ESTestCase {

    // rainbow-sprinkles
    public static final String RAINBOW_SPRINKLES_ENDPOINT_ID = ".rainbow-sprinkles-elastic";
    public static final String RAINBOW_SPRINKLES_MODEL_NAME = "rainbow-sprinkles";
    public static final String EIS_CHAT_PATH = "chat";

    // gp-llm-v2
    public static final String GP_LLM_V2_CHAT_COMPLETION_ENDPOINT_ID = ".gp-llm-v2-chat_completion";
    public static final String GP_LLM_V2_COMPLETION_ENDPOINT_ID = ".gp-llm-v2-completion";
    public static final String GP_LLM_V2_MODEL_NAME = "gp-llm-v2";

    // elser-2
    public static final String ELSER_V2_ENDPOINT_ID = ".elser-2-elastic";
    public static final String ELSER_V2_MODEL_NAME = "elser_model_2";
    public static final String EIS_SPARSE_PATH = "embed/text/sparse";

    // jina-embeddings-v3
    public static final String JINA_EMBED_V3_ENDPOINT_ID = ".jina-embeddings-v3";
    public static final String JINA_EMBED_V3_MODEL_NAME = "jina-embeddings-v3";
    public static final String EIS_TEXT_EMBED_PATH = "embed/text/dense";

    // jina-embeddings-v5-text-small
    public static final String JINA_EMBED_V5_ENDPOINT_ID = ".jina-embeddings-v5-text-small";
    public static final String JINA_EMBED_V5_MODEL_NAME = "jina-embeddings-v5-text-small";

    // multimodal embedding
    public static final String JINA_CLIP_V2_ENDPOINT_ID = ".jina-clip-v2";
    public static final String JINA_CLIP_V2_MODEL_NAME = "jina-clip-v2";
    public static final String EIS_MULTIMODAL_EMBED_PATH = "embed/dense";

    // rerank-v1
    public static final String RERANK_V1_ENDPOINT_ID = ".jina-reranker-v2";
    public static final String RERANK_V1_MODEL_NAME = "jina-reranker-v2";
    public static final String EIS_RERANK_PATH = "rerank";
    public static final String EIS_DECIDE_PATH = "decide";

    // document extraction
    public static final String EIS_DOCUMENT_EXTRACTION_PATH = "document_extraction";

    public record EisAuthorizationResponse(
        String responseJson,
        ElasticInferenceServiceAuthorizationResponseEntity responseEntity,
        List<ElasticInferenceServiceModel> expectedEndpoints,
        Set<String> inferenceIds
    ) {}

    public static final String EIS_EMPTY_RESPONSE = """
        {
          "inference_endpoints": [],
          "removed_endpoints": []
        }
        """;

    public static final String EIS_RAINBOW_SPRINKLES_RESPONSE = """
        {
          "inference_endpoints": [
            {
              "id": ".rainbow-sprinkles-elastic",
              "model_name": "rainbow-sprinkles",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "chat_completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "end_of_life_date": "2024-05-02",
              "display": {
                "name": "Rainbow Sprinkles",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint123"
            }
          ]
        }
        """;

    // Same as EIS_RAINBOW_SPRINKLES_RESPONSE but with a reasoning configuration. The unknown field inside
    // "reasoning" exercises Reasoning.LENIENT_PARSER, which the Configuration parser uses for this field -
    // it should be silently ignored rather than causing a parse failure.
    public static final String EIS_RAINBOW_SPRINKLES_REASONING_RESPONSE = """
        {
          "inference_endpoints": [
            {
              "id": ".rainbow-sprinkles-elastic",
              "model_name": "rainbow-sprinkles",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "chat_completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "end_of_life_date": "2024-05-02",
              "configuration": {
                "reasoning": {
                  "effort": "medium",
                  "summary": "detailed",
                  "unknown_field": "ignored"
                }
              },
              "display": {
                "name": "Rainbow Sprinkles",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint123"
            }
          ]
        }
        """;

    // Same as EIS_RAINBOW_SPRINKLES_RESPONSE but with a model_identity block to exercise ModelIdentity parsing.
    public static final String EIS_RAINBOW_SPRINKLES_WITH_MODEL_IDENTITY_RESPONSE = """
        {
          "inference_endpoints": [
            {
              "id": ".rainbow-sprinkles-elastic",
              "model_name": "rainbow-sprinkles",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "chat_completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "end_of_life_date": "2024-05-02",
              "model_identity": {
                "creator": "elastic",
                "family": "rainbow-sprinkles",
                "tier": "rainbow_tier",
                "version": "rainbow_version"
              },
              "display": {
                "name": "Rainbow Sprinkles",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint123"
            }
          ]
        }
        """;

    public static final String EIS_JINA_TEXT_EMBED_RESPONSE = """
        {
          "inference_endpoints": [
            {
              "id": ".jina-embeddings-v3",
              "model_name": "jina-embeddings-v3",
              "task_types": {
                "eis": "embed/text/dense",
                "elasticsearch": "text_embedding"
              },
              "status": "beta",
              "properties": [
                "multilingual",
                "open-weights"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "similarity": "cosine",
                "dimensions": 1024,
                "element_type": "float",
                "chunking_settings": {
                  "strategy": "word",
                  "max_chunk_size": 500,
                  "overlap": 2
                }
              },
              "display": {
                "name": "Jina Embeddings V3",
                "model_creator": "Jina"
              },
              "fingerprint": "fingerprint456"
            }
          ]
        }
        """;

    public static final String EIS_ELSER_RESPONSE = """
        {
          "inference_endpoints": [
            {
              "id": ".elser-2-elastic",
              "model_name": "elser_model_2",
              "task_types": {
                "eis": "embed/text/sparse",
                "elasticsearch": "sparse_embedding"
              },
              "status": "preview",
              "properties": [
                "english"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "chunking_settings": {
                  "strategy": "sentence",
                  "max_chunk_size": 250,
                  "sentence_overlap": 1
                }
              },
              "display": {
                "name": "ELSER v2",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint789"
            }
          ]
        }
        """;

    public static String EIS_AUTHORIZATION_RESPONSE_V2 = """
        {
          "inference_endpoints": [
            {
              "id": ".rainbow-sprinkles-elastic",
              "model_name": "rainbow-sprinkles",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "chat_completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "end_of_life_date": "2024-05-02",
              "display": {
                "name": "Rainbow Sprinkles",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint123"
            },
            {
              "id": ".gp-llm-v2-chat_completion",
              "model_name": "gp-llm-v2",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "chat_completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "display": {
                "name": "Gp Llm V2 Chat Completion",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint234"
            },
            {
              "id": ".gp-llm-v2-completion",
              "model_name": "gp-llm-v2",
              "task_types": {
                "eis": "chat",
                "elasticsearch": "completion"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "display": {
                "name": "Gp Llm V2 Completion",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint345"
            },
            {
              "id": ".elser-2-elastic",
              "model_name": "elser_model_2",
              "task_types": {
                "eis": "embed/text/sparse",
                "elasticsearch": "sparse_embedding"
              },
              "status": "preview",
              "properties": [
                "english"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "chunking_settings": {
                  "strategy": "sentence",
                  "max_chunk_size": 250,
                  "sentence_overlap": 1
                }
              },
              "display": {
                "name": "ELSER v2",
                "model_creator": "Elastic"
              },
              "fingerprint": "fingerprint789"
            },
            {
              "id": ".jina-embeddings-v3",
              "model_name": "jina-embeddings-v3",
              "task_types": {
                "eis": "embed/text/dense",
                "elasticsearch": "text_embedding"
              },
              "status": "beta",
              "properties": [
                "multilingual",
                "open-weights"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "similarity": "cosine",
                "dimensions": 1024,
                "element_type": "float",
                "chunking_settings": {
                  "strategy": "word",
                  "max_chunk_size": 500,
                  "overlap": 2
                }
              },
              "display": {
                "name": "Jina Embeddings V3",
                "model_creator": "Jina"
              },
              "fingerprint": "fingerprint456"
            },
            {
              "id": ".jina-embeddings-v5-text-small",
              "model_name": "jina-embeddings-v5-text-small",
              "task_types": {
                "eis": "embed/text/dense",
                "elasticsearch": "text_embedding"
              },
              "status": "ga",
              "properties": [
                "multilingual"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "similarity": "cosine",
                "dimensions": 1024,
                "element_type": "float",
                "chunking_settings": {
                  "strategy": "sentence",
                  "max_chunk_size": 250,
                  "sentence_overlap": 1
                }
              },
              "display": {
                "name": "Jina Embeddings V5 Text Small",
                "model_creator": "Jina"
              },
              "fingerprint": "fingerprintV5"
            },
            {
              "id": ".jina-clip-v2",
              "model_name": "jina-clip-v2",
              "task_types": {
                "eis": "embed/dense",
                "elasticsearch": "embedding"
              },
              "status": "beta",
              "properties": [
                "multilingual",
                "multimodal",
                "open-weights"
              ],
              "release_date": "2024-05-01",
              "configuration": {
                "similarity": "cosine",
                "dimensions": 1024,
                "element_type": "float",
                "chunking_settings": {
                  "strategy": "word",
                  "max_chunk_size": 500,
                  "overlap": 2
                }
              },
              "display": {
                "name": "Jina Clip V2",
                "model_creator": "Jina"
              },
              "fingerprint": "fingerprint_clip_v2"
            },
            {
              "id": ".jina-reranker-v2",
              "model_name": "jina-reranker-v2",
              "task_types": {
                "eis": "rerank",
                "elasticsearch": "rerank"
              },
              "status": "preview",
              "properties": [],
              "release_date": "2024-05-01",
              "display": {
                "name": "Jina Reranker V2",
                "model_creator": "Jina"
              },
              "fingerprint": "fingerprint567"
            }
          ],
          "removed_endpoints": ["removed-endpoint-1", "removed-endpoint-2"]
        }
        """;

    private static final String RELEASE_DATE_STRING = "2024-05-01";
    private static final String END_OF_LIFE_DATE_STRING = "2024-05-02";
    private static final Display RAINBOW_SPRINKLES_DISPLAY = new Display("Rainbow Sprinkles", "Elastic");
    private static final String RAINBOW_SPRINKLES_FINGERPRINT = "fingerprint123";
    private static final Display GP_LLM_V2_CHAT_COMPLETION_DISPLAY = new Display("Gp Llm V2 Chat Completion", "Elastic");
    private static final String GP_LLM_V2_CHAT_COMPLETION_FINGERPRINT = "fingerprint234";
    private static final Display GP_LLM_V2_COMPLETION_DISPLAY = new Display("Gp Llm V2 Completion", "Elastic");
    private static final String GP_LLM_V2_COMPLETION_FINGERPRINT = "fingerprint345";
    private static final Display ELSER_V2_DISPLAY = new Display("ELSER v2", "Elastic");
    private static final String ELSER_V2_FINGERPRINT = "fingerprint789";
    private static final Display JINA_EMBED_V3_DISPLAY = new Display("Jina Embeddings V3", "Jina");
    private static final String JINA_EMBED_V3_FINGERPRINT = "fingerprint456";
    private static final Display JINA_EMBED_V5_DISPLAY = new Display("Jina Embeddings V5 Text Small", "Jina");
    private static final String JINA_EMBED_V5_FINGERPRINT = "fingerprintV5";
    private static final Display JINA_CLIP_V2_DISPLAY = new Display("Jina Clip V2", "Jina");
    private static final String JINA_CLIP_V2_FINGERPRINT = "fingerprint_clip_v2";
    private static final Display RERANK_V1_DISPLAY = new Display("Jina Reranker V2", "Jina");
    private static final String RERANK_V1_FINGERPRINT = "fingerprint567";
    private static final LocalDate RELEASE_DATE_PARSED = LocalDate.parse(RELEASE_DATE_STRING);
    private static final LocalDate END_OF_LIFE_DATE_PARSED = LocalDate.parse(END_OF_LIFE_DATE_STRING);
    private static final Reasoning MEDIUM_DETAILED_REASONING = new Reasoning(ReasoningEffort.MEDIUM, ReasoningSummary.DETAILED, null, null);

    public static EisAuthorizationResponse getEisElserAuthorizationResponse(String url) {
        var authorizedEndpoints = List.of(createElserAuthorizedEndpoint());

        var inferenceIds = authorizedEndpoints.stream()
            .map(ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint::id)
            .collect(Collectors.toSet());

        return new EisAuthorizationResponse(
            EIS_ELSER_RESPONSE,
            new ElasticInferenceServiceAuthorizationResponseEntity(authorizedEndpoints, Set.of()),
            List.of(createElserExpectedEndpoint(url)),
            inferenceIds
        );
    }

    private static ElasticInferenceServiceModel createElserExpectedEndpoint(String url) {
        return new ElasticInferenceServiceSparseEmbeddingsModel(
            ELSER_V2_ENDPOINT_ID,
            TaskType.SPARSE_EMBEDDING,
            new ElasticInferenceServiceSparseEmbeddingsServiceSettings(ELSER_V2_MODEL_NAME, null, null),
            new ElasticInferenceServiceComponents(url),
            new SentenceBoundaryChunkingSettings(250, 1),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(List.of("english"), StatusHeuristic.fromString("preview"), RELEASE_DATE_PARSED, null),
                new EndpointMetadata.Internal(ELSER_V2_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                ELSER_V2_DISPLAY,
                List.of(),
                false
            )
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createElserAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            ELSER_V2_ENDPOINT_ID,
            ELSER_V2_MODEL_NAME,
            createTaskTypeObject(EIS_SPARSE_PATH, "sparse_embedding"),
            "preview",
            List.of("english"),
            RELEASE_DATE_STRING,
            null,
            new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                null,
                null,
                null,
                Map.of("strategy", "sentence", "max_chunk_size", 250, "sentence_overlap", 1),
                null
            ),
            ELSER_V2_DISPLAY,
            null,
            ELSER_V2_FINGERPRINT,
            List.of(),
            false
        );
    }

    public static ElasticInferenceServiceAuthorizationResponseEntity.TaskTypeObject createTaskTypeObject(
        String eisTaskType,
        String elasticsearchTaskType
    ) {
        return new ElasticInferenceServiceAuthorizationResponseEntity.TaskTypeObject(eisTaskType, elasticsearchTaskType);
    }

    public static EisAuthorizationResponse getEisAuthorizationResponseWithMultipleEndpoints(String url) {
        var authorizedEndpoints = List.of(
            createRainbowSprinklesAuthorizedEndpoint(),
            createGpLlmV2ChatCompletionAuthorizedEndpoint(),
            createGpLlmV2CompletionAuthorizedEndpoint(),
            createElserAuthorizedEndpoint(),
            createJinaTextEmbedAuthorizedEndpoint(),
            createJinaV5TextEmbedAuthorizedEndpoint(),
            createJinaMultimodalEmbedAuthorizedEndpoint(),
            createRerankV1AuthorizedEndpoint()
        );

        var inferenceIds = authorizedEndpoints.stream()
            .map(ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint::id)
            .collect(Collectors.toSet());

        return new EisAuthorizationResponse(
            EIS_AUTHORIZATION_RESPONSE_V2,
            new ElasticInferenceServiceAuthorizationResponseEntity(authorizedEndpoints, Set.of("removed-endpoint-1", "removed-endpoint-2")),
            List.of(
                createRainbowSprinklesExpectedEndpoint(url),
                createGpLlmV2ChatCompletionExpectedEndpoint(url),
                createGpLlmV2CompletionExpectedEndpoint(url),
                createElserExpectedEndpoint(url),
                createJinaExpectedTextEmbeddingEndpoint(url),
                createJinaV5ExpectedTextEmbeddingEndpoint(url),
                createJinaExpectedMultimodalEmbeddingEndpoint(url),
                createRerankV1ExpectedEndpoint(url)
            ),
            inferenceIds
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createRainbowSprinklesAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            RAINBOW_SPRINKLES_ENDPOINT_ID,
            RAINBOW_SPRINKLES_MODEL_NAME,
            createTaskTypeObject(EIS_CHAT_PATH, "chat_completion"),
            "ga",
            List.of("multilingual"),
            RELEASE_DATE_STRING,
            END_OF_LIFE_DATE_STRING,
            null,
            RAINBOW_SPRINKLES_DISPLAY,
            null,
            RAINBOW_SPRINKLES_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createGpLlmV2ChatCompletionExpectedEndpoint(String url) {
        return new ElasticInferenceServiceCompletionModel(
            GP_LLM_V2_CHAT_COMPLETION_ENDPOINT_ID,
            TaskType.CHAT_COMPLETION,
            new ElasticInferenceServiceCompletionServiceSettings(GP_LLM_V2_MODEL_NAME),
            new ElasticInferenceServiceComponents(url),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(List.of("multilingual"), StatusHeuristic.fromString("ga"), RELEASE_DATE_PARSED, null),
                new EndpointMetadata.Internal(GP_LLM_V2_CHAT_COMPLETION_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                GP_LLM_V2_CHAT_COMPLETION_DISPLAY,
                List.of(),
                false
            ),
            ElasticInferenceServiceChatCompletionTaskSettings.EMPTY
        );
    }

    private static ElasticInferenceServiceModel createGpLlmV2CompletionExpectedEndpoint(String url) {
        return new ElasticInferenceServiceCompletionModel(
            GP_LLM_V2_COMPLETION_ENDPOINT_ID,
            TaskType.COMPLETION,
            new ElasticInferenceServiceCompletionServiceSettings(GP_LLM_V2_MODEL_NAME),
            new ElasticInferenceServiceComponents(url),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(List.of("multilingual"), StatusHeuristic.fromString("ga"), RELEASE_DATE_PARSED, null),
                new EndpointMetadata.Internal(GP_LLM_V2_COMPLETION_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                GP_LLM_V2_COMPLETION_DISPLAY,
                List.of(),
                false
            ),
            ImmutableEmptyTaskSettings.INSTANCE
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createGpLlmV2ChatCompletionAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            GP_LLM_V2_CHAT_COMPLETION_ENDPOINT_ID,
            GP_LLM_V2_MODEL_NAME,
            createTaskTypeObject(EIS_CHAT_PATH, "chat_completion"),
            "ga",
            List.of("multilingual"),
            RELEASE_DATE_STRING,
            null,
            null,
            GP_LLM_V2_CHAT_COMPLETION_DISPLAY,
            null,
            GP_LLM_V2_CHAT_COMPLETION_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createGpLlmV2CompletionAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            GP_LLM_V2_COMPLETION_ENDPOINT_ID,
            GP_LLM_V2_MODEL_NAME,
            createTaskTypeObject(EIS_CHAT_PATH, "completion"),
            "ga",
            List.of("multilingual"),
            RELEASE_DATE_STRING,
            null,
            null,
            GP_LLM_V2_COMPLETION_DISPLAY,
            null,
            GP_LLM_V2_COMPLETION_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createRainbowSprinklesExpectedEndpoint(String url) {
        return new ElasticInferenceServiceCompletionModel(
            RAINBOW_SPRINKLES_ENDPOINT_ID,
            TaskType.CHAT_COMPLETION,
            new ElasticInferenceServiceCompletionServiceSettings(RAINBOW_SPRINKLES_MODEL_NAME),
            new ElasticInferenceServiceComponents(url),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(
                    List.of("multilingual"),
                    StatusHeuristic.fromString("ga"),
                    RELEASE_DATE_PARSED,
                    END_OF_LIFE_DATE_PARSED
                ),
                new EndpointMetadata.Internal(RAINBOW_SPRINKLES_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                RAINBOW_SPRINKLES_DISPLAY,
                List.of(),
                false
            ),
            ElasticInferenceServiceChatCompletionTaskSettings.EMPTY
        );
    }

    public static EisAuthorizationResponse getEisRainbowSprinklesAuthorizationResponse(String url) {
        var authorizedEndpoints = List.of(createRainbowSprinklesAuthorizedEndpoint());

        var inferenceIds = authorizedEndpoints.stream()
            .map(ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint::id)
            .collect(Collectors.toSet());

        return new EisAuthorizationResponse(
            EIS_RAINBOW_SPRINKLES_RESPONSE,
            new ElasticInferenceServiceAuthorizationResponseEntity(authorizedEndpoints, Set.of()),
            List.of(createRainbowSprinklesExpectedEndpoint(url)),
            inferenceIds
        );
    }

    private static
        ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint
        createRainbowSprinklesReasoningAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            RAINBOW_SPRINKLES_ENDPOINT_ID,
            RAINBOW_SPRINKLES_MODEL_NAME,
            createTaskTypeObject(EIS_CHAT_PATH, "chat_completion"),
            "ga",
            List.of("multilingual"),
            RELEASE_DATE_STRING,
            END_OF_LIFE_DATE_STRING,
            new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(null, null, null, null, MEDIUM_DETAILED_REASONING),
            RAINBOW_SPRINKLES_DISPLAY,
            null,
            RAINBOW_SPRINKLES_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createRainbowSprinklesReasoningExpectedEndpoint(String url) {
        return new ElasticInferenceServiceCompletionModel(
            RAINBOW_SPRINKLES_ENDPOINT_ID,
            TaskType.CHAT_COMPLETION,
            new ElasticInferenceServiceCompletionServiceSettings(RAINBOW_SPRINKLES_MODEL_NAME),
            new ElasticInferenceServiceComponents(url),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(
                    List.of("multilingual"),
                    StatusHeuristic.fromString("ga"),
                    RELEASE_DATE_PARSED,
                    END_OF_LIFE_DATE_PARSED
                ),
                new EndpointMetadata.Internal(RAINBOW_SPRINKLES_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                RAINBOW_SPRINKLES_DISPLAY,
                List.of(),
                false
            ),
            new ElasticInferenceServiceChatCompletionTaskSettings(MEDIUM_DETAILED_REASONING)
        );
    }

    /**
     * Same as {@link #getEisRainbowSprinklesAuthorizationResponse(String)} except the authorized endpoint's
     * configuration includes a reasoning block, so the resulting chat completion endpoint is expected to
     * carry {@link ElasticInferenceServiceChatCompletionTaskSettings} populated with {@link Reasoning}
     * instead of {@link ImmutableEmptyTaskSettings}.
     */
    public static EisAuthorizationResponse getEisChatCompletionWithReasoningAuthorizationResponse(String url) {
        var authorizedEndpoints = List.of(createRainbowSprinklesReasoningAuthorizedEndpoint());

        var inferenceIds = authorizedEndpoints.stream()
            .map(ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint::id)
            .collect(Collectors.toSet());

        return new EisAuthorizationResponse(
            EIS_RAINBOW_SPRINKLES_REASONING_RESPONSE,
            new ElasticInferenceServiceAuthorizationResponseEntity(authorizedEndpoints, Set.of()),
            List.of(createRainbowSprinklesReasoningExpectedEndpoint(url)),
            inferenceIds
        );
    }

    public static EisAuthorizationResponse getEisJinaTextEmbedAuthorizationResponse(String url) {
        var authorizedEndpoints = List.of(createJinaTextEmbedAuthorizedEndpoint());

        var inferenceIds = authorizedEndpoints.stream()
            .map(ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint::id)
            .collect(Collectors.toSet());

        return new EisAuthorizationResponse(
            EIS_JINA_TEXT_EMBED_RESPONSE,
            new ElasticInferenceServiceAuthorizationResponseEntity(authorizedEndpoints, Set.of()),
            List.of(createJinaExpectedTextEmbeddingEndpoint(url)),
            inferenceIds
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createJinaTextEmbedAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            JINA_EMBED_V3_ENDPOINT_ID,
            JINA_EMBED_V3_MODEL_NAME,
            createTaskTypeObject(EIS_TEXT_EMBED_PATH, "text_embedding"),
            "beta",
            List.of("multilingual", "open-weights"),
            RELEASE_DATE_STRING,
            null,
            new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                "cosine",
                1024,
                "float",
                Map.of("strategy", "word", "max_chunk_size", 500, "overlap", 2),
                null
            ),
            JINA_EMBED_V3_DISPLAY,
            null,
            JINA_EMBED_V3_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createJinaExpectedTextEmbeddingEndpoint(String url) {
        return new ElasticInferenceServiceDenseEmbeddingsModel(
            JINA_EMBED_V3_ENDPOINT_ID,
            TaskType.TEXT_EMBEDDING,
            new ElasticInferenceServiceDenseEmbeddingsServiceSettings(JINA_EMBED_V3_MODEL_NAME, SimilarityMeasure.COSINE, 1024, null),
            new ElasticInferenceServiceComponents(url),
            new WordBoundaryChunkingSettings(500, 2),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(
                    List.of("multilingual", "open-weights"),
                    StatusHeuristic.fromString("beta"),
                    RELEASE_DATE_PARSED,
                    null
                ),
                new EndpointMetadata.Internal(JINA_EMBED_V3_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                JINA_EMBED_V3_DISPLAY,
                List.of(),
                false
            )
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createJinaV5TextEmbedAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            JINA_EMBED_V5_ENDPOINT_ID,
            JINA_EMBED_V5_MODEL_NAME,
            createTaskTypeObject(EIS_TEXT_EMBED_PATH, "text_embedding"),
            "ga",
            List.of("multilingual"),
            RELEASE_DATE_STRING,
            null,
            new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                "cosine",
                1024,
                "float",
                Map.of("strategy", "sentence", "max_chunk_size", 250, "sentence_overlap", 1),
                null
            ),
            JINA_EMBED_V5_DISPLAY,
            null,
            JINA_EMBED_V5_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createJinaV5ExpectedTextEmbeddingEndpoint(String url) {
        return new ElasticInferenceServiceDenseEmbeddingsModel(
            JINA_EMBED_V5_ENDPOINT_ID,
            TaskType.TEXT_EMBEDDING,
            new ElasticInferenceServiceDenseEmbeddingsServiceSettings(JINA_EMBED_V5_MODEL_NAME, SimilarityMeasure.COSINE, 1024, null),
            new ElasticInferenceServiceComponents(url),
            new SentenceBoundaryChunkingSettings(250, 1),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(List.of("multilingual"), StatusHeuristic.fromString("ga"), RELEASE_DATE_PARSED, null),
                new EndpointMetadata.Internal(JINA_EMBED_V5_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                JINA_EMBED_V5_DISPLAY,
                List.of(),
                false
            )
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createJinaMultimodalEmbedAuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            JINA_CLIP_V2_ENDPOINT_ID,
            JINA_CLIP_V2_MODEL_NAME,
            createTaskTypeObject(EIS_MULTIMODAL_EMBED_PATH, "embedding"),
            "beta",
            List.of("multilingual", "multimodal", "open-weights"),
            RELEASE_DATE_STRING,
            null,
            new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                "cosine",
                1024,
                "float",
                Map.of("strategy", "word", "max_chunk_size", 500, "overlap", 2),
                null
            ),
            JINA_CLIP_V2_DISPLAY,
            null,
            JINA_CLIP_V2_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceModel createJinaExpectedMultimodalEmbeddingEndpoint(String url) {
        return new ElasticInferenceServiceDenseEmbeddingsModel(
            JINA_CLIP_V2_ENDPOINT_ID,
            TaskType.EMBEDDING,
            new ElasticInferenceServiceDenseEmbeddingsServiceSettings(JINA_CLIP_V2_MODEL_NAME, SimilarityMeasure.COSINE, 1024, null),
            new ElasticInferenceServiceComponents(url),
            new WordBoundaryChunkingSettings(500, 2),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(
                    List.of("multilingual", "multimodal", "open-weights"),
                    StatusHeuristic.fromString("beta"),
                    LocalDate.parse(RELEASE_DATE_STRING),
                    null
                ),
                new EndpointMetadata.Internal(JINA_CLIP_V2_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                JINA_CLIP_V2_DISPLAY,
                List.of(),
                false
            )
        );
    }

    private static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createRerankV1AuthorizedEndpoint() {
        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            RERANK_V1_ENDPOINT_ID,
            RERANK_V1_MODEL_NAME,
            createTaskTypeObject(EIS_RERANK_PATH, "rerank"),
            "preview",
            List.of(),
            RELEASE_DATE_STRING,
            null,
            null,
            RERANK_V1_DISPLAY,
            null,
            RERANK_V1_FINGERPRINT,
            List.of(),
            false
        );
    }

    private static ElasticInferenceServiceRerankModel createRerankV1ExpectedEndpoint(String url) {
        return new ElasticInferenceServiceRerankModel(
            RERANK_V1_ENDPOINT_ID,
            TaskType.RERANK,
            new ElasticInferenceServiceRerankServiceSettings(RERANK_V1_MODEL_NAME),
            new ElasticInferenceServiceComponents(url),
            new EndpointMetadata(
                EndpointMetadata.ModelIdentity.EMPTY_INSTANCE,
                new EndpointMetadata.Heuristics(List.of(), StatusHeuristic.fromString("preview"), RELEASE_DATE_PARSED, null),
                new EndpointMetadata.Internal(RERANK_V1_FINGERPRINT, ENDPOINT_SCHEMA_VERSION),
                RERANK_V1_DISPLAY,
                List.of(),
                false
            )
        );
    }

    public static ElasticInferenceServiceAuthorizationResponseEntity createResponse() {
        return new ElasticInferenceServiceAuthorizationResponseEntity(
            randomList(
                1,
                5,
                () -> createAuthorizedEndpoint(randomFrom(ElasticInferenceService.IMPLEMENTED_TASK_TYPES), () -> randomAlphaOfLength(10))
            ),
            Set.of()
        );
    }

    public static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createInvalidTaskTypeAuthorizedEndpoint() {
        var id = randomAlphaOfLength(10);
        var name = randomAlphaOfLength(10);
        var status = randomFrom("ga", "beta", "preview");
        var display = new Display("Test Connector Name", "Test Model Creator");
        var fingerprint = "fingerprint" + randomAlphaOfLength(5);

        return new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
            id,
            name,
            createTaskTypeObject("invalid/task/type", TaskType.ANY.toString()),
            status,
            null,
            "",
            "",
            null,
            display,
            null,
            fingerprint,
            List.of(),
            false
        );
    }

    public static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createAuthorizedEndpoint(
        TaskType taskType,
        Supplier<String> fingerprintSupplier
    ) {
        return createAuthorizedEndpoint(randomAlphaOfLength(10), taskType, fingerprintSupplier);
    }

    public static ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint createAuthorizedEndpoint(
        String id,
        TaskType taskType,
        Supplier<String> fingerprintSupplier
    ) {
        var name = randomAlphaOfLength(10);
        var status = randomFrom("ga", "beta", "preview");

        return switch (taskType) {
            case CHAT_COMPLETION -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_CHAT_PATH, TaskType.CHAT_COMPLETION.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                null,
                null,
                new Display("Chat Completion Connector", "ChatCompletion Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case SPARSE_EMBEDDING -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_SPARSE_PATH, TaskType.SPARSE_EMBEDDING.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                null,
                null,
                new Display("Sparse Embedding Connector", "Sparse Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case TEXT_EMBEDDING -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_TEXT_EMBED_PATH, TaskType.TEXT_EMBEDDING.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                "",
                new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                    randomFrom(SimilarityMeasure.values()).toString(),
                    randomInt(),
                    DenseVectorFieldMapper.ElementType.FLOAT.toString(),
                    null,
                    null
                ),
                new Display("Text Embedding Connector", "Text Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case EMBEDDING -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_MULTIMODAL_EMBED_PATH, TaskType.EMBEDDING.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                null,
                new ElasticInferenceServiceAuthorizationResponseEntity.Configuration(
                    randomFrom(SimilarityMeasure.values()).toString(),
                    randomInt(),
                    DenseVectorFieldMapper.ElementType.FLOAT.toString(),
                    null,
                    null
                ),
                new Display("Embedding Connector", "Embedding Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case RERANK -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_RERANK_PATH, TaskType.RERANK.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                null,
                null,
                new Display("Rerank Connector", "Rerank Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case COMPLETION -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_CHAT_PATH, TaskType.COMPLETION.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                END_OF_LIFE_DATE_STRING,
                null,
                new Display("Completion Connector", "Completion Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            case DECISION -> new ElasticInferenceServiceAuthorizationResponseEntity.AuthorizedEndpoint(
                id,
                name,
                createTaskTypeObject(EIS_DECIDE_PATH, TaskType.DECISION.toString()),
                status,
                null,
                RELEASE_DATE_STRING,
                null,
                null,
                new Display("Decision Connector", "Decision Creator"),
                null,
                fingerprintSupplier.get(),
                List.of(),
                false
            );
            default -> throw new IllegalArgumentException("Unsupported task type: " + taskType);
        };
    }

    public void testParseAllFields() throws IOException {
        var url = "http://example.com/authorize";
        var responseData = getEisAuthorizationResponseWithMultipleEndpoints(url);
        var entity = parse(responseData.responseJson);

        assertThat(entity, is(responseData.responseEntity()));

        var authModel = ElasticInferenceServiceAuthorizationModel.of(
            responseData.responseEntity(),
            url,
            createFullyUpgradedCompletionCompatibilityService()
        );
        assertThat(authModel.getEndpointIds(), containsInAnyOrder(responseData.inferenceIds().toArray(String[]::new)));

        assertThat(
            authModel.getTaskTypes(),
            is(
                EnumSet.of(
                    TaskType.CHAT_COMPLETION,
                    TaskType.SPARSE_EMBEDDING,
                    TaskType.TEXT_EMBEDDING,
                    TaskType.EMBEDDING,
                    TaskType.RERANK,
                    TaskType.COMPLETION
                )
            )
        );
        assertThat(
            authModel.getEndpoints(responseData.inferenceIds()),
            containsInAnyOrder(responseData.expectedEndpoints().toArray(ElasticInferenceServiceModel[]::new))
        );
        assertThat(authModel.getRemovedEndpoints(), containsInAnyOrder("removed-endpoint-1", "removed-endpoint-2"));
    }

    public void testParse_GivenReasoningConfiguration() throws IOException {
        var url = "http://example.com/authorize";
        var responseData = getEisChatCompletionWithReasoningAuthorizationResponse(url);
        var entity = parse(responseData.responseJson());

        // The unknown field inside "reasoning" in EIS_RAINBOW_SPRINKLES_REASONING_RESPONSE is dropped by
        // Reasoning.LENIENT_PARSER, so the parsed entity still equals the expected entity built without it.
        assertThat(entity, is(responseData.responseEntity()));

        var authModel = ElasticInferenceServiceAuthorizationModel.of(
            responseData.responseEntity(),
            url,
            createFullyUpgradedCompletionCompatibilityService()
        );
        assertThat(
            authModel.getEndpoints(responseData.inferenceIds()),
            containsInAnyOrder(responseData.expectedEndpoints().toArray(ElasticInferenceServiceModel[]::new))
        );
    }

    public void testParse_GivenReasoningWithUnknownEffort_IgnoresReasoning() throws IOException {
        var response = parse(Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-endpoint",
                  "model_name": "test-model",
                  "task_types": {
                    "eis": "chat",
                    "elasticsearch": "chat_completion"
                  },
                  "status": "ga",
                  "release_date": "2024-05-01",
                  "configuration": {
                    "reasoning": {
                      "effort": "super-high"
                    },
                    "similarity": "%s"
                  }
                }
              ]
            }
            """, SimilarityMeasure.COSINE));

        assertThat(response.authorizedEndpoints().size(), is(1));
        var configuration = response.authorizedEndpoints().get(0).configuration();
        assertNotNull(configuration);
        assertNull(configuration.reasoning());
        // Confirms the outer parser stayed correctly positioned after the reasoning parse failure and
        // continued parsing the sibling configuration field.
        assertThat(configuration.similarity(), is(SimilarityMeasure.COSINE.toString()));
    }

    public void testParse_GivenReasoningWithUnknownSummary_IgnoresReasoning() throws IOException {
        var response = parse(Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-endpoint",
                  "model_name": "test-model",
                  "task_types": {
                    "eis": "chat",
                    "elasticsearch": "chat_completion"
                  },
                  "status": "ga",
                  "release_date": "2024-05-01",
                  "configuration": {
                    "reasoning": {
                      "effort": "medium",
                      "summary": "verbose"
                    },
                    "similarity": "%s"
                  }
                }
              ]
            }
            """, SimilarityMeasure.COSINE));

        assertThat(response.authorizedEndpoints().size(), is(1));
        var configuration = response.authorizedEndpoints().get(0).configuration();
        assertNotNull(configuration);
        assertNull(configuration.reasoning());
        assertThat(configuration.similarity(), is(SimilarityMeasure.COSINE.toString()));
    }

    public void testParse_GivenReasoningEnabledFalseWithoutEffort_IgnoresReasoning() throws IOException {
        var response = parse(Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-endpoint",
                  "model_name": "test-model",
                  "task_types": {
                    "eis": "chat",
                    "elasticsearch": "chat_completion"
                  },
                  "status": "ga",
                  "release_date": "2024-05-01",
                  "configuration": {
                    "reasoning": {
                      "enabled": false
                    },
                    "similarity": "%s"
                  }
                }
              ]
            }
            """, SimilarityMeasure.COSINE));

        assertThat(response.authorizedEndpoints().size(), is(1));
        var configuration = response.authorizedEndpoints().get(0).configuration();
        assertNotNull(configuration);
        assertNull(configuration.reasoning());
        assertThat(configuration.similarity(), is(SimilarityMeasure.COSINE.toString()));
    }

    public void testParse_GivenEmptyReasoning_IgnoresReasoning() throws IOException {
        var response = parse(Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-endpoint",
                  "model_name": "test-model",
                  "task_types": {
                    "eis": "chat",
                    "elasticsearch": "chat_completion"
                  },
                  "status": "ga",
                  "release_date": "2024-05-01",
                  "configuration": {
                    "reasoning": {},
                    "similarity": "%s"
                  }
                }
              ]
            }
            """, SimilarityMeasure.COSINE));

        assertThat(response.authorizedEndpoints().size(), is(1));
        var configuration = response.authorizedEndpoints().get(0).configuration();
        assertNotNull(configuration);
        assertNull(configuration.reasoning());
        assertThat(configuration.similarity(), is(SimilarityMeasure.COSINE.toString()));
    }

    public void testParseEmptyResponse() throws IOException {
        ElasticInferenceServiceAuthorizationResponseEntity response = parse(EIS_EMPTY_RESPONSE);
        assertThat(response.authorizedEndpoints(), is(empty()));
        assertThat(response.removedEndpoints(), is(empty()));
    }

    public void testParse_GivenRemovedEndpointsFieldIsMissing() throws IOException {
        ElasticInferenceServiceAuthorizationResponseEntity response = parse("""
            {
                "inference_endpoints": []
            }
            """);
        assertThat(response.authorizedEndpoints(), is(empty()));
        assertThat(response.removedEndpoints(), is(empty()));
    }

    public void testParse_GivenRemovedEndpointsContainDuplicates() throws IOException {
        ElasticInferenceServiceAuthorizationResponseEntity response = parse("""
            {
                "inference_endpoints": [],
                "removed_endpoints": ["endpoint-1", "endpoint-1", "endpoint-2"]
            }
            """);
        assertThat(response.authorizedEndpoints(), is(empty()));
        assertThat(response.removedEndpoints(), containsInAnyOrder("endpoint-1", "endpoint-2"));
    }

    public void testParse_ParsesRegionsAndDeniedByRegionPolicy() throws IOException {
        var response = parse("""
            {
              "inference_endpoints": [
                {
                  "id": "test-endpoint",
                  "model_name": "test-model",
                  "task_types": {
                    "eis": "chat",
                    "elasticsearch": "chat_completion"
                  },
                  "status": "ga",
                  "release_date": "2024-05-01",
                  "regions": [
                    {
                      "csp": "aws",
                      "region": "us-east-1",
                      "geo": "us",
                      "region_display_name": "US East (N. Virginia)"
                    },
                    {
                      "csp": "gcp",
                      "region": "europe-west1",
                      "geo": "eu"
                    }
                  ],
                  "denied_by_region_policy": true
                }
              ]
            }
            """);

        assertThat(response.authorizedEndpoints().size(), is(1));
        var endpoint = response.authorizedEndpoints().get(0);
        assertThat(
            endpoint.regions(),
            is(
                List.of(
                    new EndpointMetadata.EndpointRegion("aws", "us-east-1", "us", "US East (N. Virginia)"),
                    new EndpointMetadata.EndpointRegion("gcp", "europe-west1", "eu", null)
                )
            )
        );
        assertTrue(endpoint.deniedByRegionPolicy());
    }

    public void testParse_ParsesModelIdentity() throws IOException {
        var response = parse(EIS_RAINBOW_SPRINKLES_WITH_MODEL_IDENTITY_RESPONSE);

        assertThat(response.authorizedEndpoints().size(), is(1));
        assertThat(
            response.authorizedEndpoints().get(0).modelIdentity(),
            is(new EndpointMetadata.ModelIdentity("elastic", "rainbow-sprinkles", "rainbow_tier", "rainbow_version"))
        );
    }

    public void testParse_ParsesCapabilities() throws IOException {
        var json = Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-model",
                  "model_name": "test-model",
                  "task_types": { "eis": "%s", "elasticsearch": "chat_completion" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "reasoning": {
                      "supported_effort_levels": ["high", "medium", "low", "none"],
                      "default_effort_level": "medium"
                    },
                    "context_window": {
                      "max_input_tokens": 1050000,
                      "max_output_tokens": 128000
                    }
                  }
                }
              ]
            }
            """, EIS_CHAT_PATH);

        var response = parse(json);
        var capabilities = response.authorizedEndpoints().get(0).capabilities();

        assertThat(
            capabilities.reasoning().supportedEffortLevels(),
            is(List.of(ReasoningEffort.HIGH, ReasoningEffort.MEDIUM, ReasoningEffort.LOW, ReasoningEffort.NONE))
        );
        assertThat(capabilities.reasoning().defaultEffortLevel(), is(ReasoningEffort.MEDIUM));
        assertThat(capabilities.contextWindow().maxInputTokens(), is(1050000));
        assertThat(capabilities.contextWindow().maxOutputTokens(), is(128000));
    }

    public void testParse_ParsesRerankCapability() throws IOException {
        var json = Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "listwise-model",
                  "model_name": "listwise-model",
                  "task_types": { "eis": "%s", "elasticsearch": "rerank" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "rerank": { "scoring": "listwise" }
                  }
                },
                {
                  "id": "pointwise-model",
                  "model_name": "pointwise-model",
                  "task_types": { "eis": "%s", "elasticsearch": "rerank" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "rerank": { "scoring": "pointwise" }
                  }
                },
                {
                  "id": "future-model",
                  "model_name": "future-model",
                  "task_types": { "eis": "%s", "elasticsearch": "rerank" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "rerank": { "scoring": "tournament" }
                  }
                }
              ]
            }
            """, EIS_RERANK_PATH, EIS_RERANK_PATH, EIS_RERANK_PATH);

        var response = parse(json);
        assertThat(response.authorizedEndpoints().size(), is(3));

        assertThat(
            response.authorizedEndpoints().get(0).capabilities().rerank(),
            is(new EndpointMetadata.RerankCapability(EndpointMetadata.RerankScoring.LISTWISE))
        );
        assertThat(
            response.authorizedEndpoints().get(1).capabilities().rerank(),
            is(new EndpointMetadata.RerankCapability(EndpointMetadata.RerankScoring.POINTWISE))
        );
        // A scoring this node does not know about is kept as unknown rather than dropped
        assertThat(
            response.authorizedEndpoints().get(2).capabilities().rerank(),
            is(new EndpointMetadata.RerankCapability(EndpointMetadata.RerankScoring.UNKNOWN))
        );
    }

    public void testParse_ParsesTemplatesCapability() throws IOException {
        var json = Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "template-required-model",
                  "model_name": "template-required-model",
                  "task_types": { "eis": "%s", "elasticsearch": "chat_completion" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "templates": { "policy": "required" }
                  }
                },
                {
                  "id": "future-model",
                  "model_name": "future-model",
                  "task_types": { "eis": "%s", "elasticsearch": "chat_completion" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "templates": { "policy": "optional" }
                  }
                }
              ]
            }
            """, EIS_CHAT_PATH, EIS_CHAT_PATH);

        var response = parse(json);
        assertThat(response.authorizedEndpoints().size(), is(2));

        var templateRequiredCapabilities = response.authorizedEndpoints().get(0).capabilities();
        assertThat(
            templateRequiredCapabilities.templates(),
            is(new EndpointMetadata.TemplatesCapability(EndpointMetadata.TemplatePolicy.REQUIRED))
        );
        assertThat(templateRequiredCapabilities.reasoning(), nullValue());

        // A policy this node does not know about is dropped rather than failing the response
        assertThat(response.authorizedEndpoints().get(1).capabilities(), is(EndpointMetadata.Capabilities.EMPTY_INSTANCE));
    }

    public void testParse_CapabilitiesWithUnknownEffortLevel_FiltersUnknownValues() throws IOException {
        var json = Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-model",
                  "model_name": "test-model",
                  "task_types": { "eis": "%s", "elasticsearch": "chat_completion" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {
                    "reasoning": {
                      "supported_effort_levels": ["max", "high"],
                      "default_effort_level": "max"
                    }
                  }
                }
              ]
            }
            """, EIS_CHAT_PATH);

        var response = parse(json);
        assertThat(response.authorizedEndpoints().size(), is(1));

        var capabilities = response.authorizedEndpoints().get(0).capabilities();
        assertThat(capabilities.reasoning().supportedEffortLevels(), is(List.of(ReasoningEffort.HIGH)));
        assertThat(capabilities.reasoning().defaultEffortLevel(), nullValue());
    }

    public void testParse_EmptyCapabilitiesObject_YieldsEmptyInstance() throws IOException {
        var json = Strings.format("""
            {
              "inference_endpoints": [
                {
                  "id": "test-model",
                  "model_name": "test-model",
                  "task_types": { "eis": "%s", "elasticsearch": "chat_completion" },
                  "status": "ga",
                  "release_date": "2025-01-01",
                  "regions": [],
                  "capabilities": {}
                }
              ]
            }
            """, EIS_CHAT_PATH);

        var response = parse(json);
        assertThat(response.authorizedEndpoints().get(0).capabilities(), is(EndpointMetadata.Capabilities.EMPTY_INSTANCE));
    }

    private ElasticInferenceServiceAuthorizationResponseEntity parse(String json) throws IOException {
        try (var parser = createParser(JsonXContent.jsonXContent, json)) {
            return ElasticInferenceServiceAuthorizationResponseEntity.PARSER.apply(parser, null);
        }
    }

    // The expected endpoints in this class are built with ImmutableEmptyTaskSettings, so a fully-upgraded
    // feature service is used to match that when building an authorization model from a parsed response.
    private static CompletionCompatibilityService createFullyUpgradedCompletionCompatibilityService() {
        var clusterService = mock(ClusterService.class);
        var featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        return new CompletionCompatibilityService(clusterService, featureService);
    }
}
