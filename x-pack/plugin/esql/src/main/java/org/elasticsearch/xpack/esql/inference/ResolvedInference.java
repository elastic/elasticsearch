/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;

import java.io.IOException;

/**
 * What {@code ES|QL} learned about an inference endpoint when it resolved the endpoint's ID.
 *
 * @param rerankScoring how the endpoint's reranker scores documents, or {@code null} when the endpoint doesn't say
 */
public record ResolvedInference(
    String inferenceId,
    TaskType taskType,
    @Nullable SimilarityMeasure similarity,
    @Nullable RerankScoring rerankScoring
) implements Writeable {

    public static final TransportVersion ESQL_RESOLVED_INFERENCE_CONTAINS_SIMILARITY = TransportVersion.fromName(
        "esql_resolved_inference_contains_similarity"
    );

    public ResolvedInference(String inferenceId, TaskType taskType) {
        this(inferenceId, taskType, null, null);
    }

    public ResolvedInference(String inferenceId, TaskType taskType, @Nullable SimilarityMeasure similarity) {
        this(inferenceId, taskType, similarity, null);
    }

    public ResolvedInference(StreamInput in) throws IOException {
        this(
            in.readString(),
            TaskType.valueOf(in.readString()),
            in.getTransportVersion().supports(ESQL_RESOLVED_INFERENCE_CONTAINS_SIMILARITY)
                ? in.readOptionalEnum(SimilarityMeasure.class)
                : null,
            in.getTransportVersion().supports(InferencePlan.ESQL_RERANK_SCORING) ? in.readOptionalEnum(RerankScoring.class) : null
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(inferenceId);
        out.writeString(taskType.name());
        if (out.getTransportVersion().supports(ESQL_RESOLVED_INFERENCE_CONTAINS_SIMILARITY)) {
            out.writeOptionalEnum(similarity);
        }
        if (out.getTransportVersion().supports(InferencePlan.ESQL_RERANK_SCORING)) {
            out.writeOptionalEnum(rerankScoring);
        }
    }
}
