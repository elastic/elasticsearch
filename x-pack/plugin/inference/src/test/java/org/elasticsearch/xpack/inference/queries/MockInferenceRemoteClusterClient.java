/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.RemoteClusterActionType;
import org.elasticsearch.client.internal.RemoteClusterClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.MinimalServiceSettings;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV;
import static org.mockito.Mockito.when;

public class MockInferenceRemoteClusterClient implements RemoteClusterClient {
    public record RemoteIndexConfig(String indexName, Map<String, String> inferenceFields) {}

    public record RemoteClusterConfig(
        Map<String, MinimalServiceSettings> inferenceEndpoints,
        List<RemoteIndexConfig> indexConfigs,
        TransportVersion transportVersion
    ) {}

    private final Transport.Connection connection;
    private final Map<String, Map<String, InferenceFieldMetadata>> clusterInferenceFieldsMap;
    private final MockInferenceGenerator inferenceGenerator;

    public MockInferenceRemoteClusterClient(RemoteClusterConfig remoteClusterConfig) {
        this(remoteClusterConfig, new MockInferenceGenerator(remoteClusterConfig.inferenceEndpoints()));
    }

    public MockInferenceRemoteClusterClient(RemoteClusterConfig remoteClusterConfig, MockInferenceGenerator inferenceGenerator) {
        this.connection = createMockConnection(remoteClusterConfig.transportVersion());
        this.clusterInferenceFieldsMap = createClusterInferenceFieldsMap(remoteClusterConfig.indexConfigs());
        this.inferenceGenerator = inferenceGenerator;
    }

    @Override
    public <Request extends ActionRequest, Response extends TransportResponse> void execute(
        Transport.Connection connection,
        RemoteClusterActionType<Response> action,
        Request request,
        ActionListener<Response> listener
    ) {
        if (action.equals(GetInferenceFieldsInternalAction.REMOTE_TYPE)
            && request instanceof GetInferenceFieldsInternalAction.Request getInferenceFieldsRequest) {

            @SuppressWarnings("unchecked")
            ActionListener<GetInferenceFieldsInternalAction.Response> actionListener = (ActionListener<
                GetInferenceFieldsInternalAction.Response>) listener;

            if (connection.getTransportVersion().supports(GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV) == false) {
                actionListener.onFailure(
                    new IllegalStateException("Mock remote cluster does not support GetInferenceFieldsInternalAction")
                );
                return;
            }

            final String[] indices = getInferenceFieldsRequest.indices();
            final Map<String, Float> fields = getInferenceFieldsRequest.fields();
            final boolean resolveWildcards = getInferenceFieldsRequest.resolveWildcards();
            final boolean useDefaultFields = getInferenceFieldsRequest.useDefaultFields();
            final InferenceStringGroup input = getInferenceFieldsRequest.input();

            try {
                var inferenceFieldsMap = getInferenceFieldsMap(indices, fields, resolveWildcards, useDefaultFields);
                var inferenceResultsMap = getInferenceResultsMap(inferenceFieldsMap, input);
                actionListener.onResponse(new GetInferenceFieldsInternalAction.Response(inferenceFieldsMap, inferenceResultsMap));
            } catch (Exception e) {
                actionListener.onFailure(e);
            }
        } else {
            listener.onFailure(new IllegalStateException("Unsupported action type"));
        }
    }

    @Override
    public <Request extends ActionRequest> void getConnection(Request request, ActionListener<Transport.Connection> listener) {
        listener.onResponse(connection);
    }

    private Map<String, List<GetInferenceFieldsInternalAction.ExtendedInferenceFieldMetadata>> getInferenceFieldsMap(
        String[] indices,
        Map<String, Float> fields,
        boolean resolveWildcards,
        boolean useDefaultFields
    ) {
        Map<String, Float> effectiveFields = fields;
        if (effectiveFields.isEmpty() && useDefaultFields) {
            effectiveFields = Map.of("*", 1.0f);
        }

        Map<String, List<GetInferenceFieldsInternalAction.ExtendedInferenceFieldMetadata>> inferenceFieldsMap = new HashMap<>(
            indices.length
        );
        for (String index : indices) {
            var inferenceFieldsMetadataMap = clusterInferenceFieldsMap.get(index);
            if (inferenceFieldsMetadataMap == null) {
                continue;
            }

            var matchingInferenceFieldsMap = IndexMetadata.getMatchingInferenceFields(
                inferenceFieldsMetadataMap,
                effectiveFields,
                resolveWildcards
            );
            List<GetInferenceFieldsInternalAction.ExtendedInferenceFieldMetadata> eifm = matchingInferenceFieldsMap.entrySet()
                .stream()
                .map(e -> new GetInferenceFieldsInternalAction.ExtendedInferenceFieldMetadata(e.getKey(), e.getValue()))
                .toList();

            inferenceFieldsMap.put(index, eifm);
        }

        return inferenceFieldsMap;
    }

    private Map<String, InferenceResults> getInferenceResultsMap(
        Map<String, List<GetInferenceFieldsInternalAction.ExtendedInferenceFieldMetadata>> inferenceFieldsMap,
        @Nullable InferenceStringGroup input
    ) {
        if (input == null) {
            return Map.of();
        }

        // Extract a string key from the input for the mock generator. For text, use the text value directly.
        // For non-text (e.g. images), use "dataType:value" to produce a deterministic but distinct key.
        InferenceString firstString = input.inferenceStrings().getFirst();
        String inputKey = firstString.isText() ? firstString.value() : firstString.dataType() + ":" + firstString.value();
        if (inputKey.isBlank()) {
            return Map.of();
        }

        Set<String> inferenceIds = inferenceFieldsMap.values()
            .stream()
            .flatMap(List::stream)
            .map(eifm -> eifm.inferenceFieldMetadata().getSearchInferenceId())
            .collect(Collectors.toSet());

        Map<String, InferenceResults> inferenceResultsMap = new HashMap<>(inferenceIds.size());
        inferenceIds.forEach(inferenceId -> {
            InferenceResults inferenceResults = inferenceGenerator.generate(inferenceId, inputKey);
            inferenceResultsMap.put(inferenceId, inferenceResults);
        });

        return inferenceResultsMap;
    }

    private static Transport.Connection createMockConnection(TransportVersion transportVersion) {
        Transport.Connection connection = Mockito.mock(Transport.Connection.class);
        when(connection.getTransportVersion()).thenReturn(transportVersion);
        return connection;
    }

    private static Map<String, Map<String, InferenceFieldMetadata>> createClusterInferenceFieldsMap(List<RemoteIndexConfig> indexConfigs) {
        Map<String, Map<String, InferenceFieldMetadata>> clusterInferenceFieldsMap = new HashMap<>();
        for (RemoteIndexConfig indexConfig : indexConfigs) {
            Map<String, InferenceFieldMetadata> inferenceFieldMetadataMap = new HashMap<>();
            indexConfig.inferenceFields().forEach((fieldName, inferenceId) -> {
                InferenceFieldMetadata inferenceFieldMetadata = new InferenceFieldMetadata(
                    fieldName,
                    inferenceId,
                    new String[] { fieldName },
                    null
                );
                inferenceFieldMetadataMap.put(fieldName, inferenceFieldMetadata);
            });
            clusterInferenceFieldsMap.put(indexConfig.indexName(), inferenceFieldMetadataMap);
        }

        return clusterInferenceFieldsMap;
    }
}
