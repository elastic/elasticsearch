/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.InterceptedQueryBuilderWrapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.inference.InferenceResults;

/**
 * Reads the query embedding out of a {@code match} query that the coordinator rewrote for {@code semantic_text} fields. Callers
 * without a search context, such as ES|QL, need the embedding itself rather than the Lucene query built from it. The class lives in
 * this package to pick the results with the DSL's own package-private lookup, {@code SemanticQueryBuilder.findInferenceResults}.
 */
public final class SemanticMatchResults {

    private SemanticMatchResults() {}

    /**
     * Find the inference results the rewritten {@code match} query holds for a cluster and inference endpoint.
     *
     * @param rewritten the query after the coordinator rewrote it, possibly wrapped in an {@link InterceptedQueryBuilderWrapper}
     * @param clusterAlias the cluster alias, or {@code null} for the local cluster
     * @param inferenceId the inference endpoint the field searches with
     * @throws IllegalStateException if {@code rewritten} is not an {@link InterceptedInferenceMatchQueryBuilder}, or holds no inference
     *                               results for the cluster and endpoint
     */
    public static InferenceResults find(QueryBuilder rewritten, @Nullable String clusterAlias, String inferenceId) {
        QueryBuilder unwrapped = rewritten instanceof InterceptedQueryBuilderWrapper wrapper ? wrapper.query() : rewritten;
        if (unwrapped instanceof InterceptedInferenceMatchQueryBuilder match) {
            if (match.inferenceResultsMap == null) {
                throw new IllegalStateException("No inference results set on the [" + match.getWriteableName() + "] query");
            }
            InferenceResults results = SemanticQueryBuilder.findInferenceResults(match.inferenceResultsMap, clusterAlias, inferenceId);
            if (results == null) {
                throw new IllegalStateException(
                    "No inference results set for inference ID [" + inferenceId + "] and cluster alias [" + clusterAlias + "]"
                );
            }
            return results;
        }
        throw new IllegalStateException("Expected a rewritten semantic match query, got [" + unwrapped.getClass().getName() + "]");
    }
}
