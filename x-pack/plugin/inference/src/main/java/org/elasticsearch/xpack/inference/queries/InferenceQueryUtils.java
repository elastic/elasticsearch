/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.apache.lucene.util.SetOnce;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.support.GroupedActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.RemoteClusterClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryRewriteAsyncAction;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.QueryRewriteRemoteAsyncAction;
import org.elasticsearch.index.search.QueryParserHelper;
import org.elasticsearch.inference.EmbeddingRequest;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.ml.inference.results.ErrorInferenceResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.ml.inference.results.WarningInferenceResults;
import org.elasticsearch.xpack.inference.InferenceException;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.elasticsearch.index.IndexSettings.DEFAULT_FIELD_SETTING;
import static org.elasticsearch.xpack.core.ClientHelper.ML_ORIGIN;
import static org.elasticsearch.xpack.core.ClientHelper.executeAsyncWithOrigin;
import static org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest.TIMEOUT_NOT_DETERMINED;
import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV;
import static org.elasticsearch.xpack.core.inference.action.GetInferenceFieldsInternalAction.GET_INFERENCE_FIELDS_EMBEDDING_INPUT_TV;

public final class InferenceQueryUtils {
    /**
     * <p>
     * Inference info aggregated across queried local and remote indices.
     * </p>
     * <p>
     * When {@link QueryRewriteContext#isCcsMinimizeRoundTrips()} is {@code true}, this info will only contain values derived from the
     * local cluster.
     * </p>
     * <p>
     * When {@link QueryRewriteContext#isCcsMinimizeRoundTrips()} is {@code false} and {@link InferenceInfoRequest#alwaysSkipRemotes()} is
     * {@code false}, this info will contain values aggregated across all queried local and remote indices.
     * If {@link InferenceInfoRequest#alwaysSkipRemotes()} is {@code true}, then only {@code minTransportVersion} will be aggregated
     * across all queried local and remote clusters, and the rest of the info provided will only contain values derived from the local
     * cluster.
     * </p>
     *
     * @param inferenceFieldCount The number of inference fields queried across all concrete indices
     * @param indexCount The number of concrete indices queried
     * @param inferenceResultsMap The inference results map
     * @param minTransportVersion The global min transport version
     */
    public record InferenceInfo(
        int inferenceFieldCount,
        int indexCount,
        Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap,
        TransportVersion minTransportVersion
    ) {}

    /**
     * <p>
     * Inference info request args.
     * </p>
     * <p>
     * If {@code query} is {@code null}, then no additional inference results will be generated.
     * </p>
     * <p>
     * If {@code useDefaultFields} is true and {@code fields} is empty, then the field pattern map will be derived
     * from the value of {@link IndexSettings#DEFAULT_FIELD_SETTING} for the index.
     * </p>
     *
     * @param fields The field pattern map, where the key is the field pattern and the value is the pattern weight.
     * @param input The query input. A plain-text query should be wrapped as {@code new InferenceStringGroup(queryText)}.
     *              A non-text input (e.g. an image) should be passed as the appropriate {@link InferenceStringGroup}.
     *              If {@code null}, no additional inference results will be generated.
     * @param inferenceResultsMap The current inference results map
     * @param resolveWildcards If {@code true}, wildcards in field patterns will be resolved. Otherwise, only explicit
     *                         field name matches will be used.
     * @param useDefaultFields If {@code true}, default fields will be used if {@code fields} is empty.
     * @param alwaysSkipRemotes If {@code true}, roundtrips to remote clusters will always be skipped
     */
    public record InferenceInfoRequest(
        Map<String, Float> fields,
        @Nullable InferenceStringGroup input,
        @Nullable Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap,
        boolean resolveWildcards,
        boolean useDefaultFields,
        boolean alwaysSkipRemotes
    ) {
        private InferenceInfoRequest withoutRuntimeFields(Set<String> runtimeFields) {
            if (runtimeFields.isEmpty() || resolveWildcards || Collections.disjoint(fields.keySet(), runtimeFields)) {
                return this;
            }
            Map<String, Float> mappedFields = new HashMap<>(fields);
            mappedFields.keySet().removeAll(runtimeFields);
            // These were explicit fields. Removing the last one must not cause default-field expansion on another cluster.
            return new InferenceInfoRequest(
                mappedFields,
                mappedFields.isEmpty() ? null : input,
                inferenceResultsMap,
                false,
                false,
                alwaysSkipRemotes
            );
        }
    }

    private InferenceQueryUtils() {}

    /**
     * <p>
     * Get inference info for the queried local and remote indices.
     * </p>
     * <p>
     * Gets the inference info for the indices resolved in {@link QueryRewriteContext#getResolvedIndices()}. If
     * {@link QueryRewriteContext#isCcsMinimizeRoundTrips()} is {@code false}, a roundtrip to remote cluster(s) is
     * performed to get inference info for them. Otherwise, inference info is gathered only for local indices.
     * </p>
     * <p>
     * Inference info is returned in the form of an {@link InferenceInfo} listener. The listener is called by this
     * method once all requested inference info has been gathered and aggregated into a single {@link InferenceInfo}
     * instance.
     * </p>
     * <p>
     * If {@link InferenceInfoRequest#alwaysSkipRemotes()} is {@code true}, then no roundtrips to remote cluster(s)
     * will be performed, regardless of the value of {@link QueryRewriteContext#isCcsMinimizeRoundTrips()}. In this
     * case, the returned {@link InferenceInfo} may be incomplete, as it will only contain info for local indices.
     * This can be useful when calling the method with a-priori knowledge that remote cluster inference info is not
     * necessary.
     * </p>
     * <p>
     * NOTE: {@link InferenceInfo#minTransportVersion()} is an exception to the above statement. Min transport versions
     * for remote clusters will always be gathered when {@link QueryRewriteContext#isCcsMinimizeRoundTrips()} is
     * {@code false}. This can be determined using only the connection(s) to the remote cluster(s), so no roundtrip is
     * necessary.
     * </p>
     *
     * @param queryRewriteContext The query rewrite context
     * @param inferenceInfoRequest The inference info request args
     * @param inferenceInfoListener The inference info listener
     */
    public static void getInferenceInfo(
        QueryRewriteContext queryRewriteContext,
        InferenceInfoRequest inferenceInfoRequest,
        ActionListener<InferenceInfo> inferenceInfoListener
    ) {
        ResolvedIndices resolvedIndices = queryRewriteContext.getResolvedIndices();
        if (resolvedIndices == null) {
            throw new IllegalArgumentException("queryRewriteContext must provide resolved indices");
        }
        inferenceInfoRequest = inferenceInfoRequest.withoutRuntimeFields(queryRewriteContext.requestRuntimeFields());

        SetOnce<InferenceInfo> localInferenceInfoSupplier = new SetOnce<>();
        SetOnce<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> remoteInferenceInfoSupplier =
            new SetOnce<>();

        try (var refs = new RefCountingListener(inferenceInfoListener.delegateFailureAndWrap((l, v) -> {
            l.onResponse(combineLocalAndRemoteInferenceInfo(localInferenceInfoSupplier.get(), remoteInferenceInfoSupplier.get()));
        }))) {
            ActionListener<InferenceInfo> localInferenceInfoListener = refs.acquire(localInferenceInfoSupplier::set);
            getLocalInferenceInfo(queryRewriteContext, inferenceInfoRequest, localInferenceInfoListener);

            if (resolvedIndices.getRemoteClusterIndices().isEmpty() == false && minimizesRoundTrips(queryRewriteContext) == false) {
                ActionListener<
                    Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> remoteInferenceInfoListener = refs
                        .acquire(remoteInferenceInfoSupplier::set);

                if (inferenceInfoRequest.alwaysSkipRemotes() == false) {
                    getRemoteInferenceInfo(queryRewriteContext, inferenceInfoRequest, remoteInferenceInfoListener);
                } else {
                    // Even if we are skipping remotes, we still need to collect the remote cluster transport versions
                    // for downstream validation. This only requires opening a connection to the remote cluster,
                    // which in most cases should already exist.
                    getRemoteTransportVersion(queryRewriteContext, remoteInferenceInfoListener);
                }
            }
        }
    }

    public static InferenceInfo getResultFromFuture(PlainActionFuture<InferenceInfo> future) {
        if (future.isDone() == false) {
            return null;
        }

        try {
            return future.result();
        } catch (ExecutionException e) {
            throw new InferenceException("Unable to get inference information", e.getCause());
        }
    }

    public static Map<String, Float> getDefaultFields(Settings settings) {
        List<String> defaultFieldsList = settings.getAsList(DEFAULT_FIELD_SETTING.getKey(), DEFAULT_FIELD_SETTING.getDefault(settings));
        return QueryParserHelper.parseFieldsAndWeights(defaultFieldsList);
    }

    public static void ccsMinimizeRoundTripsFalseSupportCheck(
        QueryRewriteContext queryRewriteContext,
        InferenceInfo inferenceInfo,
        String queryName
    ) {
        ResolvedIndices resolvedIndices = queryRewriteContext.getResolvedIndices();
        if (inferenceInfo.minTransportVersion().supports(GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV) == false
            && inferenceInfo.inferenceFieldCount() > 0
            && resolvedIndices.getRemoteClusterIndices().isEmpty() == false
            && minimizesRoundTrips(queryRewriteContext) == false) {

            // Only mention the search parameter to a caller that has one. ES|QL always resolves inference across
            // clusters and exposes no such option, so telling it about [ccs_minimize_roundtrips] sends it looking
            // for a setting it cannot change.
            String remedy = queryRewriteContext.isCcsMinimizeRoundTrips() == null
                ? ""
                : " Alternatively, set [ccs_minimize_roundtrips] to true.";

            throw new IllegalArgumentException(
                "One or more remote clusters do not support "
                    + queryName
                    + " against a ["
                    + SemanticTextFieldMapper.CONTENT_TYPE
                    + "] field in cross-cluster search. Please update all clusters to at least "
                    + GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV.toReleaseVersion()
                    + "."
                    + remedy
            );
        }
    }

    /**
     * Combines the embeddings returned for a single query input (e.g. one per PDF page) into one by averaging them,
     * re-normalizing to unit length for {@code dot_product}. Single-entry results are returned as is. Errors are
     * returned wrapped in {@code ErrorInferenceResults}.
     */
    public static InferenceResults combineQueryEmbeddings(
        InferenceServiceResults inferenceServiceResults,
        @Nullable SimilarityMeasure similarity,
        String inferenceId
    ) {
        if (inferenceServiceResults instanceof EmbeddingFloatResults floatResults && floatResults.embeddings().size() > 1) {
            return combineFloatEmbeddings(floatResults.embeddings(), similarity, inferenceId);
        }

        List<? extends InferenceResults> resultsList = inferenceServiceResults.transformToCoordinationFormat();
        if (resultsList.isEmpty()) {
            return new ErrorInferenceResults(
                new IllegalArgumentException("No query inference results retrieved for inference ID [" + inferenceId + "]")
            );
        } else if (resultsList.size() == 1) {
            return resultsList.getFirst();
        }

        return new ErrorInferenceResults(
            new IllegalArgumentException(
                resultsList.size()
                    + " embeddings of type ["
                    + inferenceServiceResults.getWriteableName()
                    + "] were returned for a single query input by inference ID ["
                    + inferenceId
                    + "]. Combining multiple embeddings is only supported for dense float embeddings."
            )
        );
    }

    private static InferenceResults combineFloatEmbeddings(
        List<EmbeddingFloatResults.Embedding> embeddings,
        @Nullable SimilarityMeasure similarity,
        String inferenceId
    ) {
        int dimensions = embeddings.getFirst().values().length;
        for (EmbeddingFloatResults.Embedding embedding : embeddings) {
            // merge() sizes its result from the first operand and does not validate the other
            if (embedding.values().length != dimensions) {
                return new ErrorInferenceResults(
                    new IllegalStateException(
                        "Embeddings returned by inference ID ["
                            + inferenceId
                            + "] have differing dimensions ["
                            + dimensions
                            + "] and ["
                            + embedding.values().length
                            + "]"
                    )
                );
            }
        }

        try {
            EmbeddingFloatResults.Embedding merged = embeddings.stream().reduce(EmbeddingFloatResults.Embedding::merge).orElseThrow();
            float[] values = merged.values();
            float squaredMagnitude = VectorUtil.dotProduct(values, values);

            // l2_norm fields accept a zero query vector; the other similarities reject it, so explain why it happened
            if (squaredMagnitude == 0f && similarity != SimilarityMeasure.L2_NORM) {
                return new ErrorInferenceResults(
                    new IllegalArgumentException(
                        "The "
                            + embeddings.size()
                            + " embeddings returned by inference ID ["
                            + inferenceId
                            + "] for a single query input cancel out to a zero vector and cannot be combined into a query vector"
                    )
                );
            }

            if (similarity == SimilarityMeasure.DOT_PRODUCT) {
                // Normalizes in place (merge() returns a fresh array)
                float magnitude = (float) Math.sqrt(squaredMagnitude);
                for (int i = 0; i < values.length; i++) {
                    values[i] /= magnitude;
                }
            }
            return new GenericDenseEmbeddingFloatResults(List.of(merged)).transformToCoordinationFormat().getFirst();
        } catch (Exception e) {
            return new ErrorInferenceResults(
                new IllegalStateException(
                    "Failed to combine [" + embeddings.size() + "] embeddings returned by inference ID [" + inferenceId + "]",
                    e
                )
            );
        }
    }

    /**
     * null-safe version of {@link QueryRewriteContext#isCcsMinimizeRoundTrips()}, where unset means not minimizing
     */
    private static boolean minimizesRoundTrips(QueryRewriteContext queryRewriteContext) {
        final Boolean isMinimized = queryRewriteContext.isCcsMinimizeRoundTrips();
        return isMinimized != null && isMinimized;
    }

    private static void getLocalInferenceInfo(
        QueryRewriteContext queryRewriteContext,
        InferenceInfoRequest inferenceInfoRequest,
        ActionListener<InferenceInfo> localInferenceInfoListener
    ) {
        ResolvedIndices resolvedIndices = queryRewriteContext.getResolvedIndices();
        InferenceStringGroup input = inferenceInfoRequest.input();
        var inferenceResultsMap = inferenceInfoRequest.inferenceResultsMap();
        int indexCount = resolvedIndices.getConcreteLocalIndicesMetadata().size();

        if (Boolean.FALSE.equals(queryRewriteContext.getHasAnyLocalInferenceFields())) {
            localInferenceInfoListener.onResponse(
                new InferenceInfo(
                    0,
                    indexCount,
                    inferenceResultsMap != null ? inferenceResultsMap : Map.of(),
                    queryRewriteContext.getMinTransportVersion()
                )
            );
            return;
        }

        LocalInferenceFieldsInfo localInferenceFieldsInfo = getLocalInferenceFields(
            queryRewriteContext,
            resolvedIndices,
            inferenceInfoRequest.fields(),
            inferenceInfoRequest.resolveWildcards(),
            inferenceInfoRequest.useDefaultFields()
        );
        assert indexCount == localInferenceFieldsInfo.indexCount();
        int inferenceFieldCount = localInferenceFieldsInfo.inferenceFieldCount();

        if (inferenceFieldCount == 0 || input == null) {
            // Skip local inference result generation if:
            // - No inference fields were queried
            // - No input is available
            localInferenceInfoListener.onResponse(
                new InferenceInfo(
                    inferenceFieldCount,
                    indexCount,
                    inferenceResultsMap != null ? inferenceResultsMap : Map.of(),
                    queryRewriteContext.getMinTransportVersion()
                )
            );
            return;
        }

        final Set<FullyQualifiedInferenceId> localInferenceIds = getLocalInferenceIds(
            localInferenceFieldsInfo.inferenceFieldMap(),
            queryRewriteContext.getLocalClusterAlias()
        );
        final int finalInferenceFieldCount = inferenceFieldCount;
        getLocalInferenceResults(
            queryRewriteContext,
            input,
            localInferenceIds,
            inferenceResultsMap,
            localInferenceInfoListener.delegateFailureAndWrap((l, m) -> {
                InferenceInfo inferenceInfo = new InferenceInfo(
                    finalInferenceFieldCount,
                    indexCount,
                    m,
                    queryRewriteContext.getMinTransportVersion()
                );
                l.onResponse(inferenceInfo);
            })
        );
    }

    private static void getRemoteInferenceInfo(
        QueryRewriteContext queryRewriteContext,
        InferenceInfoRequest inferenceInfoRequest,
        ActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> remoteInferenceInfoListener
    ) {
        var remoteIndices = queryRewriteContext.getResolvedIndices().getRemoteClusterIndices();
        GroupedActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> gal =
            createRemoteInferenceInfoGroupedActionListener(remoteIndices.size(), remoteInferenceInfoListener);

        InferenceStringGroup input = inferenceInfoRequest.input();

        for (var entry : remoteIndices.entrySet()) {
            String clusterAlias = entry.getKey();
            OriginalIndices originalIndices = entry.getValue();

            GetInferenceFieldsInternalAction.Request request = new GetInferenceFieldsInternalAction.Request(
                originalIndices.indices(),
                inferenceInfoRequest.fields(),
                inferenceInfoRequest.resolveWildcards(),
                inferenceInfoRequest.useDefaultFields(),
                input,
                indicesOptionsForInferenceFieldsLookup(originalIndices.indicesOptions())
            );

            queryRewriteContext.registerUniqueAsyncAction(new RemoteInferenceInfoAsyncAction(clusterAlias, request), gal::onResponse);
        }
    }

    /**
     * A missing index has no inference fields, so this lookup must not fail on one. The search itself still reports the missing index,
     * and that is where {@code skip_unavailable} applies.
     */
    private static IndicesOptions indicesOptionsForInferenceFieldsLookup(IndicesOptions indicesOptions) {
        return IndicesOptions.builder(indicesOptions)
            .concreteTargetOptions(IndicesOptions.ConcreteTargetOptions.ALLOW_UNAVAILABLE_TARGETS)
            .wildcardOptions(IndicesOptions.WildcardOptions.builder(indicesOptions.wildcardOptions()).allowEmptyExpressions(true))
            .build();
    }

    private static void getRemoteTransportVersion(
        QueryRewriteContext queryRewriteContext,
        ActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> remoteInferenceInfoListener
    ) {
        var remoteIndices = queryRewriteContext.getResolvedIndices().getRemoteClusterIndices();
        GroupedActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> gal =
            createRemoteInferenceInfoGroupedActionListener(remoteIndices.size(), remoteInferenceInfoListener);

        for (var entry : remoteIndices.entrySet()) {
            String clusterAlias = entry.getKey();
            queryRewriteContext.registerUniqueAsyncAction(new RemoteTransportVersionAsyncAction(clusterAlias), gal::onResponse);
        }
    }

    private static InferenceInfo combineLocalAndRemoteInferenceInfo(
        InferenceInfo localInferenceInfo,
        Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>> remoteInferenceInfo
    ) {
        int totalInferenceFieldCount = localInferenceInfo.inferenceFieldCount;
        int totalIndexCount = localInferenceInfo.indexCount;
        Map<FullyQualifiedInferenceId, InferenceResults> completeInferenceResultsMap = new HashMap<>(
            localInferenceInfo.inferenceResultsMap
        );
        TransportVersion minTransportVersion = localInferenceInfo.minTransportVersion;

        if (remoteInferenceInfo != null) {
            for (var entry : remoteInferenceInfo.entrySet()) {
                String clusterAlias = entry.getKey();
                TransportVersion transportVersion = entry.getValue().v2();
                var response = entry.getValue().v1();
                var inferenceFieldsMap = response.getInferenceFieldsMap();
                var inferenceResultsMap = response.getInferenceResultsMap()
                    .entrySet()
                    .stream()
                    .collect(Collectors.toMap(e -> new FullyQualifiedInferenceId(clusterAlias, e.getKey()), Map.Entry::getValue));

                totalIndexCount += inferenceFieldsMap.size();
                for (var value : inferenceFieldsMap.values()) {
                    totalInferenceFieldCount += value.size();
                }

                completeInferenceResultsMap.putAll(inferenceResultsMap);
                minTransportVersion = TransportVersion.min(minTransportVersion, transportVersion);
            }
        }

        return new InferenceInfo(totalInferenceFieldCount, totalIndexCount, completeInferenceResultsMap, minTransportVersion);
    }

    private record LocalInferenceFieldsInfo(
        Map<String, Set<InferenceFieldMetadata>> inferenceFieldMap,
        int inferenceFieldCount,
        int indexCount
    ) {}

    private static LocalInferenceFieldsInfo getLocalInferenceFields(
        QueryRewriteContext queryRewriteContext,
        ResolvedIndices resolvedIndices,
        Map<String, Float> fields,
        boolean resolveWildcards,
        boolean useDefaultFields
    ) {
        Map<String, Set<InferenceFieldMetadata>> inferenceFieldMap = new HashMap<>();
        int inferenceFieldCount = 0;
        boolean hasAnyLocalInferenceFields = false;

        Collection<IndexMetadata> indexMetadataCollection = resolvedIndices.getConcreteLocalIndicesMetadata().values();
        for (IndexMetadata indexMetadata : indexMetadataCollection) {
            if (indexMetadata.getInferenceFields().isEmpty()) {
                continue;
            }
            hasAnyLocalInferenceFields = true;
            final Map<InferenceFieldMetadata, Float> matchingInferenceFieldMap = indexMetadata.getMatchingInferenceFields(
                fields,
                resolveWildcards,
                useDefaultFields
            );

            Set<InferenceFieldMetadata> inferenceFieldMetadataSet = matchingInferenceFieldMap.keySet();
            if (inferenceFieldMetadataSet.isEmpty() == false) {
                inferenceFieldMap.put(indexMetadata.getIndex().getName(), inferenceFieldMetadataSet);
                inferenceFieldCount += inferenceFieldMetadataSet.size();
            }
        }
        queryRewriteContext.setHasAnyLocalInferenceFields(hasAnyLocalInferenceFields);

        return new LocalInferenceFieldsInfo(inferenceFieldMap, inferenceFieldCount, indexMetadataCollection.size());
    }

    private static Set<FullyQualifiedInferenceId> getLocalInferenceIds(
        Map<String, Set<InferenceFieldMetadata>> localInferenceFields,
        String clusterAlias
    ) {
        return localInferenceFields.values()
            .stream()
            .flatMap(Collection::stream)
            .map(ifm -> new FullyQualifiedInferenceId(clusterAlias, ifm.getSearchInferenceId()))
            .collect(Collectors.toSet());
    }

    private static void getLocalInferenceResults(
        QueryRewriteContext queryRewriteContext,
        InferenceStringGroup input,
        Set<FullyQualifiedInferenceId> fullyQualifiedInferenceIds,
        @Nullable Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap,
        ActionListener<Map<FullyQualifiedInferenceId, InferenceResults>> inferenceResultsMapListener

    ) {
        List<String> inferenceIds = new ArrayList<>(fullyQualifiedInferenceIds.size());
        for (FullyQualifiedInferenceId fullyQualifiedInferenceId : fullyQualifiedInferenceIds) {
            if (inferenceResultsMap == null || inferenceResultsMap.containsKey(fullyQualifiedInferenceId) == false) {
                if (fullyQualifiedInferenceId.clusterAlias().equals(queryRewriteContext.getLocalClusterAlias()) == false) {
                    // Catch if we are missing inference results that should have been generated on another cluster
                    throw new IllegalStateException(
                        "Cannot get inference results for inference endpoint ["
                            + fullyQualifiedInferenceId
                            + "] on cluster ["
                            + queryRewriteContext.getLocalClusterAlias()
                            + "]"
                    );
                }

                inferenceIds.add(fullyQualifiedInferenceId.inferenceId());
            }
        }

        if (inferenceIds.isEmpty() == false) {
            var grouped = createLocalInferenceGroupedActionListener(inferenceResultsMapListener, inferenceIds.size());
            for (String inferenceId : inferenceIds) {
                queryRewriteContext.registerUniqueAsyncAction(
                    new LocalInferenceAsyncAction(input, inferenceId, queryRewriteContext.getLocalClusterAlias()),
                    grouped::onResponse
                );
            }
        } else {
            // Inference results map already contains all necessary inference results
            inferenceResultsMapListener.onResponse(inferenceResultsMap != null ? inferenceResultsMap : Map.of());
        }
    }

    private static GroupedActionListener<Tuple<FullyQualifiedInferenceId, InferenceResults>> createLocalInferenceGroupedActionListener(
        ActionListener<Map<FullyQualifiedInferenceId, InferenceResults>> inferenceResultsMapListener,
        int inferenceRequestCount
    ) {
        return new GroupedActionListener<>(inferenceRequestCount, inferenceResultsMapListener.delegateFailureAndWrap((l, responses) -> {
            Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap = new HashMap<>(responses.size());
            responses.forEach(r -> inferenceResultsMap.put(r.v1(), r.v2()));
            l.onResponse(inferenceResultsMap);
        }));
    }

    private static
        GroupedActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>>
        createRemoteInferenceInfoGroupedActionListener(
            int remoteClusterCount,
            ActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> remoteInferenceInfoListener
        ) {

        return new GroupedActionListener<>(remoteClusterCount, remoteInferenceInfoListener.delegateFailureAndWrap((l, c) -> {
            Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>> remoteInferenceInfoMap = new HashMap<>(
                c.size()
            );
            c.forEach(remoteInferenceInfoMap::putAll);
            l.onResponse(remoteInferenceInfoMap);
        }));
    }

    private static InferenceResults validateAndConvertInferenceResults(
        InferenceServiceResults inferenceServiceResults,
        @Nullable SimilarityMeasure similarity,
        String inferenceId
    ) {
        InferenceResults inferenceResults = combineQueryEmbeddings(inferenceServiceResults, similarity, inferenceId);
        if (inferenceResults instanceof TextExpansionResults == false
            && inferenceResults instanceof MlDenseEmbeddingResults == false
            && inferenceResults instanceof ErrorInferenceResults == false
            && inferenceResults instanceof WarningInferenceResults == false) {
            return new ErrorInferenceResults(
                new IllegalArgumentException(
                    "Expected query inference results to be of type ["
                        + TextExpansionResults.NAME
                        + "] or ["
                        + MlDenseEmbeddingResults.NAME
                        + "], got ["
                        + inferenceResults.getWriteableName()
                        + "]. Has the inference endpoint ["
                        + inferenceId
                        + "] configuration changed?"
                )
            );
        }

        return inferenceResults;
    }

    /**
     * Dispatches an inference request for a single query input based on task type.
     * Validates input constraints and builds the appropriate action request.
     */
    public static void executeInferenceForTaskType(
        Client client,
        InferenceStringGroup input,
        String inferenceId,
        TaskType taskType,
        @Nullable TimeValue timeout,
        ActionListener<InferenceAction.Response> listener
    ) {
        switch (taskType) {
            case TEXT_EMBEDDING, SPARSE_EMBEDDING -> {
                if (input.containsNonTextEntry()) {
                    listener.onFailure(
                        new IllegalArgumentException(
                            "Non-text input is not supported for ["
                                + taskType
                                + "] inference endpoints for inference_id ["
                                + inferenceId
                                + "]"
                        )
                    );
                    return;
                }
                if (input.containsMultipleInferenceStrings()) {
                    listener.onFailure(
                        new IllegalArgumentException(
                            "Multiple text inputs are not supported for ["
                                + taskType
                                + "] inference endpoints for inference_id ["
                                + inferenceId
                                + "]"
                        )
                    );
                    return;
                }
                executeAsyncWithOrigin(
                    client,
                    ML_ORIGIN,
                    InferenceAction.INSTANCE,
                    new InferenceAction.Request(
                        taskType,
                        inferenceId,
                        List.of(input.textValue()),
                        Map.of(),
                        InputType.INTERNAL_SEARCH,
                        timeout,
                        false
                    ),
                    listener
                );
            }
            case EMBEDDING -> executeAsyncWithOrigin(
                client,
                ML_ORIGIN,
                EmbeddingAction.INSTANCE,
                new EmbeddingAction.Request(
                    inferenceId,
                    taskType,
                    new EmbeddingRequest(List.of(input), InputType.INTERNAL_SEARCH, Map.of()),
                    timeout
                ),
                listener
            );
            default -> listener.onFailure(
                new IllegalArgumentException("The [" + taskType + "] task type is not supported on inference fields")
            );
        }
    }

    private static final class LocalInferenceAsyncAction extends QueryRewriteAsyncAction<
        Tuple<FullyQualifiedInferenceId, InferenceResults>,
        LocalInferenceAsyncAction> {

        private final InferenceStringGroup input;
        private final String inferenceId;
        private final String clusterAlias;

        private LocalInferenceAsyncAction(InferenceStringGroup input, String inferenceId, String clusterAlias) {
            this.input = input;
            this.inferenceId = inferenceId;
            this.clusterAlias = clusterAlias;
        }

        @Override
        protected void execute(Client client, ActionListener<Tuple<FullyQualifiedInferenceId, InferenceResults>> listener) {
            executeAsyncWithOrigin(
                client,
                ML_ORIGIN,
                GetInferenceModelAction.INSTANCE,
                new GetInferenceModelAction.Request(inferenceId, TaskType.ANY),
                listener.delegateFailureAndWrap((l, response) -> {
                    var endpoints = response.getEndpoints();
                    if (endpoints.size() != 1) {
                        throw new IllegalStateException(
                            endpoints.size() + " inference endpoints found for inference ID [" + inferenceId + "]"
                        );
                    }
                    executeInferenceRequest(endpoints.getFirst(), client, l);
                })
            );
        }

        @Override
        public int doHashCode() {
            return Objects.hash(input, inferenceId, clusterAlias);
        }

        @Override
        public boolean doEquals(LocalInferenceAsyncAction other) {
            return Objects.equals(input, other.input)
                && Objects.equals(inferenceId, other.inferenceId)
                && Objects.equals(clusterAlias, other.clusterAlias);
        }

        private void executeInferenceRequest(
            ModelConfigurations endpoint,
            Client client,
            ActionListener<Tuple<FullyQualifiedInferenceId, InferenceResults>> listener
        ) {
            FullyQualifiedInferenceId fullyQualifiedInferenceId = new FullyQualifiedInferenceId(clusterAlias, inferenceId);

            ActionListener<InferenceAction.Response> responseListener = listener.delegateFailureAndWrap((l, response) -> {
                InferenceResults inferenceResults = validateAndConvertInferenceResults(
                    response.getResults(),
                    endpoint.getServiceSettings().similarity(),
                    fullyQualifiedInferenceId.inferenceId()
                );
                l.onResponse(Tuple.tuple(fullyQualifiedInferenceId, inferenceResults));
            });

            executeInferenceForTaskType(client, input, inferenceId, endpoint.getTaskType(), TIMEOUT_NOT_DETERMINED, responseListener);
        }
    }

    private static final class RemoteInferenceInfoAsyncAction extends QueryRewriteRemoteAsyncAction<
        Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>,
        RemoteInferenceInfoAsyncAction> {

        private final GetInferenceFieldsInternalAction.Request request;

        private RemoteInferenceInfoAsyncAction(String clusterAlias, GetInferenceFieldsInternalAction.Request request) {
            super(clusterAlias);
            this.request = request;
        }

        @Override
        protected void execute(
            RemoteClusterClient client,
            ThreadContext threadContext,
            ActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> listener
        ) {
            final String clusterAlias = getClusterAlias();
            client.getConnection(request, listener.delegateFailureAndWrap((l1, connection) -> {
                TransportVersion transportVersion = connection.getTransportVersion();
                if (transportVersion.supports(GET_INFERENCE_FIELDS_ACTION_AS_INDICES_ACTION_TV) == false) {
                    // Assume that no remote inference fields are queried. We must do this because we cannot throw an error here
                    // without breaking BwC for interception-eligible queries (ex: match/knn/sparse_vector) that don't need to be
                    // intercepted. We track the transport version in the response so that more thorough error checking can be
                    // performed with the complete output of getInferenceInfo (i.e. complete local and remote inference info).
                    l1.onResponse(
                        Map.of(
                            clusterAlias,
                            Tuple.tuple(new GetInferenceFieldsInternalAction.Response(Map.of(), Map.of()), transportVersion)
                        )
                    );
                } else {
                    InferenceStringGroup input = request.input();
                    if (transportVersion.supports(GET_INFERENCE_FIELDS_EMBEDDING_INPUT_TV) == false
                        && (input != null && (input.containsNonTextEntry() || input.containsMultipleInferenceStrings()))) {
                        l1.onFailure(
                            new IllegalArgumentException(
                                "Cannot send non-text or multiple inputs to remote cluster ["
                                    + clusterAlias
                                    + "] that does not support it. "
                                    + "Please update the remote cluster to at least "
                                    + GET_INFERENCE_FIELDS_EMBEDDING_INPUT_TV.toReleaseVersion()
                            )
                        );
                    } else {
                        client.execute(
                            connection,
                            GetInferenceFieldsInternalAction.REMOTE_TYPE,
                            request,
                            l1.delegateFailureAndWrap((l2, resp) -> {
                                l2.onResponse(Map.of(clusterAlias, Tuple.tuple(resp, transportVersion)));
                            })
                        );
                    }
                }
            }));
        }

        @Override
        public int doHashCode() {
            return Objects.hashCode(request);
        }

        @Override
        public boolean doEquals(RemoteInferenceInfoAsyncAction other) {
            return Objects.equals(request, other.request);
        }
    }

    private static final class RemoteTransportVersionAsyncAction extends QueryRewriteRemoteAsyncAction<
        Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>,
        RemoteTransportVersionAsyncAction> {

        private RemoteTransportVersionAsyncAction(String clusterAlias) {
            super(clusterAlias);
        }

        @Override
        protected void execute(
            RemoteClusterClient client,
            ThreadContext threadContext,
            ActionListener<Map<String, Tuple<GetInferenceFieldsInternalAction.Response, TransportVersion>>> listener
        ) {
            final String clusterAlias = getClusterAlias();
            client.getConnection(null, listener.delegateFailureAndWrap((l, c) -> {
                l.onResponse(
                    Map.of(
                        clusterAlias,
                        Tuple.tuple(new GetInferenceFieldsInternalAction.Response(Map.of(), Map.of()), c.getTransportVersion())
                    )
                );
            }));
        }

        @Override
        public int doHashCode() {
            // This unique async action doesn't have any member variables (besides cluster alias, which is handled by
            // QueryRewriteRemoteAsyncAction), so all instances are equal
            return 0;
        }

        @Override
        public boolean doEquals(RemoteTransportVersionAsyncAction other) {
            // This unique async action doesn't have any member variables (besides cluster alias, which is handled by
            // QueryRewriteRemoteAsyncAction), so all instances are equal
            return true;
        }
    }
}
