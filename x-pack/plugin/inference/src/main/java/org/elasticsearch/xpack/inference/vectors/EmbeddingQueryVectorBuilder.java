/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.vectors;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.inference.EmbeddingRequest;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.search.vectors.QueryVectorBuilder;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.ml.inference.results.ErrorInferenceResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.inference.queries.InferenceQueryUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.elasticsearch.xcontent.ObjectParser.ValueType.OBJECT_ARRAY_OR_STRING;
import static org.elasticsearch.xpack.core.ClientHelper.INFERENCE_ORIGIN;
import static org.elasticsearch.xpack.core.ClientHelper.executeAsyncWithOrigin;

public class EmbeddingQueryVectorBuilder implements QueryVectorBuilder {
    public static final String NAME = "embedding";

    public static final ParseField INFERENCE_ID_FIELD = new ParseField("inference_id");
    public static final ParseField INPUT_FIELD = new ParseField("input");
    public static final ParseField TIMEOUT_FIELD = new ParseField("timeout");

    public static final NodeFeature EMBEDDING_QUERY_VECTOR_BUILDER_FEATURE = new NodeFeature("embedding_query_vector_builder");

    public static final ConstructingObjectParser<EmbeddingQueryVectorBuilder, Void> PARSER = new ConstructingObjectParser<>(
        NAME,
        args -> new EmbeddingQueryVectorBuilder(
            (String) args[0],
            (InferenceStringGroup) args[1],
            args[2] == null ? null : TimeValue.parseTimeValue((String) args[2], TIMEOUT_FIELD.getPreferredName())
        )
    );

    static {
        PARSER.declareString(optionalConstructorArg(), INFERENCE_ID_FIELD);
        PARSER.declareField(constructorArg(), (p, c) -> parseInput(p), INPUT_FIELD, OBJECT_ARRAY_OR_STRING);
        PARSER.declareString(optionalConstructorArg(), TIMEOUT_FIELD);
    }

    public static EmbeddingQueryVectorBuilder fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    private static InferenceStringGroup parseInput(XContentParser parser) throws IOException {
        var token = parser.currentToken();
        if (token == XContentParser.Token.VALUE_STRING) {
            return new InferenceStringGroup(parser.text());
        } else if (token == XContentParser.Token.START_OBJECT) {
            return new InferenceStringGroup(InferenceString.PARSER.apply(parser, null));
        } else if (token == XContentParser.Token.START_ARRAY) {
            List<InferenceString> inferenceStrings = new ArrayList<>();
            while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
                inferenceStrings.add(InferenceString.PARSER.apply(parser, null));
            }

            if (inferenceStrings.isEmpty()) {
                throw new XContentParseException(
                    parser.getTokenLocation(),
                    "Must provide at least one value in " + INPUT_FIELD.getPreferredName()
                );
            }

            return new InferenceStringGroup(inferenceStrings);
        }
        throw new XContentParseException(parser.getTokenLocation(), "Unsupported token [" + token + "]");
    }

    private static final TransportVersion EMBEDDING_QUERY_VECTOR_BUILDER_TV = TransportVersion.fromName("embedding_query_vector_builder");

    private final String inferenceId;
    private final InferenceStringGroup input;
    private final TimeValue timeout;

    public EmbeddingQueryVectorBuilder(@Nullable String inferenceId, InferenceStringGroup input, @Nullable TimeValue timeout) {
        this.inferenceId = inferenceId;
        this.input = Objects.requireNonNull(input);
        this.timeout = timeout;
    }

    public EmbeddingQueryVectorBuilder(StreamInput in) throws IOException {
        this.inferenceId = in.readOptionalString();
        this.input = new InferenceStringGroup(in);
        this.timeout = in.readOptionalTimeValue();
    }

    @Override
    public void buildVector(Client client, ActionListener<float[]> listener) {
        if (inferenceId == null) {
            listener.onFailure(new IllegalArgumentException("[inference_id] must be specified"));
            return;
        }

        var embeddingRequest = new EmbeddingRequest(List.of(input), InputType.SEARCH, null);
        var request = new EmbeddingAction.Request(inferenceId, TaskType.ANY, embeddingRequest, timeout);
        executeAsyncWithOrigin(
            client,
            INFERENCE_ORIGIN,
            EmbeddingAction.INSTANCE,
            request,
            listener.delegateFailureAndWrap((l, response) -> handleEmbeddingResponse(client, l, response))
        );
    }

    private void handleEmbeddingResponse(Client client, ActionListener<float[]> listener, InferenceAction.Response response) {
        InferenceServiceResults results = response.getResults();
        List<? extends InferenceResults> inferenceResults = results.transformToCoordinationFormat();
        if (inferenceResults.isEmpty()) {
            listener.onFailure(new IllegalStateException("the query embedding response contains no results"));
        } else if (inferenceResults.size() > 1) {
            // Multiple embeddings for one input (e.g. one per PDF page) are averaged; the similarity is needed to know whether to
            // re-normalize, so it is only looked up in this case.
            if (results instanceof EmbeddingFloatResults == false) {
                listener.onFailure(
                    new IllegalArgumentException(
                        inferenceResults.size()
                            + " embeddings were returned for a single query input. Combining multiple embeddings is only supported for"
                            + " float embeddings."
                    )
                );
                return;
            }

            executeAsyncWithOrigin(
                client,
                INFERENCE_ORIGIN,
                GetInferenceModelAction.INSTANCE,
                new GetInferenceModelAction.Request(inferenceId, TaskType.ANY),
                listener.delegateFailureAndWrap((l, modelResponse) -> {
                    var endpoints = modelResponse.getEndpoints();
                    if (endpoints.size() != 1) {
                        throw new IllegalStateException(
                            endpoints.size() + " inference endpoints found for inference ID [" + inferenceId + "]"
                        );
                    }

                    SimilarityMeasure similarity = endpoints.getFirst().getServiceSettings().similarity();
                    handleSingleResult(l, InferenceQueryUtils.combineQueryEmbeddings(results, similarity, inferenceId));
                })
            );
        } else {
            handleSingleResult(listener, inferenceResults.getFirst());
        }
    }

    private static void handleSingleResult(ActionListener<float[]> listener, InferenceResults inferenceResult) {
        if (inferenceResult instanceof MlDenseEmbeddingResults mlDenseEmbeddingResults) {
            listener.onResponse(mlDenseEmbeddingResults.getInferenceAsFloat());
        } else if (inferenceResult instanceof ErrorInferenceResults errorResults) {
            listener.onFailure(errorResults.getException());
        } else {
            listener.onFailure(
                new IllegalStateException(
                    "expected inference results to be of type ["
                        + MlDenseEmbeddingResults.NAME
                        + "], received ["
                        + inferenceResult.getWriteableName()
                        + "]"
                )
            );
        }
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return EMBEDDING_QUERY_VECTOR_BUILDER_TV;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(inferenceId);
        out.writeWriteable(input);
        out.writeOptionalTimeValue(timeout);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        if (inferenceId != null) {
            builder.field(INFERENCE_ID_FIELD.getPreferredName(), inferenceId);
        }
        builder.xContentList(INPUT_FIELD.getPreferredName(), input.inferenceStrings());
        if (timeout != null) {
            builder.field(TIMEOUT_FIELD.getPreferredName(), timeout.getStringRep());
        }
        builder.endObject();
        return builder;
    }

    public String getInferenceId() {
        return inferenceId;
    }

    public InferenceStringGroup getInput() {
        return input;
    }

    public TimeValue getTimeout() {
        return timeout;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        EmbeddingQueryVectorBuilder that = (EmbeddingQueryVectorBuilder) o;
        return Objects.equals(inferenceId, that.inferenceId) && Objects.equals(input, that.input) && Objects.equals(timeout, that.timeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(inferenceId, input, timeout);
    }
}
