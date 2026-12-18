/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.index.query.InterceptedQueryBuilderWrapper;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.containsString;

public class SemanticMatchResultsTests extends ESTestCase {
    private static final String INFERENCE_ID = "endpoint";

    public void testFindInUnwrappedBuilder() {
        InferenceResults results = randomResults();
        QueryBuilder rewritten = rewrittenMatch(Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, INFERENCE_ID), results));

        assertSame(results, SemanticMatchResults.find(rewritten, null, INFERENCE_ID));
        assertSame(results, SemanticMatchResults.find(rewritten, LOCAL_CLUSTER_GROUP_KEY, INFERENCE_ID));
    }

    public void testFindInWrappedBuilder() {
        InferenceResults results = randomResults();
        QueryBuilder rewritten = new InterceptedQueryBuilderWrapper(
            rewrittenMatch(Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, INFERENCE_ID), results))
        );

        assertSame(results, SemanticMatchResults.find(rewritten, null, INFERENCE_ID));
    }

    public void testPlaceholderEntryWins() {
        InferenceResults placeholder = randomResults();
        QueryBuilder rewritten = rewrittenMatch(SemanticQueryBuilder.buildSingleResultInferenceResultsMap(placeholder));

        assertSame(placeholder, SemanticMatchResults.find(rewritten, null, INFERENCE_ID));
        assertSame(placeholder, SemanticMatchResults.find(rewritten, "remote", "other_endpoint"));
    }

    public void testSelectsByClusterAndEndpoint() {
        InferenceResults localFirst = randomResults();
        InferenceResults localSecond = randomResults();
        InferenceResults remote = randomResults();
        QueryBuilder rewritten = rewrittenMatch(
            Map.of(
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, INFERENCE_ID),
                localFirst,
                new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, "second"),
                localSecond,
                new FullyQualifiedInferenceId("remote", INFERENCE_ID),
                remote
            )
        );

        assertSame(localFirst, SemanticMatchResults.find(rewritten, null, INFERENCE_ID));
        assertSame(localSecond, SemanticMatchResults.find(rewritten, null, "second"));
        assertSame(remote, SemanticMatchResults.find(rewritten, "remote", INFERENCE_ID));
        IllegalStateException missing = expectThrows(
            IllegalStateException.class,
            () -> SemanticMatchResults.find(rewritten, "remote", "second")
        );
        assertThat(missing.getMessage(), containsString("[second]"));
        assertThat(missing.getMessage(), containsString("[remote]"));
    }

    public void testNoResultsMapThrows() {
        QueryBuilder rewritten = new InterceptedInferenceMatchQueryBuilder(new MatchQueryBuilder("field", "query"));

        expectThrows(IllegalStateException.class, () -> SemanticMatchResults.find(rewritten, null, INFERENCE_ID));
    }

    public void testUnexpectedBuilderThrows() {
        QueryBuilder notRewritten = new MatchQueryBuilder("field", "query");

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> SemanticMatchResults.find(notRewritten, null, INFERENCE_ID)
        );
        assertThat(e.getMessage(), containsString(MatchQueryBuilder.class.getName()));

        IllegalStateException wrapped = expectThrows(
            IllegalStateException.class,
            () -> SemanticMatchResults.find(new InterceptedQueryBuilderWrapper(notRewritten), null, INFERENCE_ID)
        );
        assertThat(wrapped.getMessage(), containsString(MatchQueryBuilder.class.getName()));
    }

    private static QueryBuilder rewrittenMatch(Map<FullyQualifiedInferenceId, InferenceResults> inferenceResultsMap) {
        return new InterceptedInferenceMatchQueryBuilder(new MatchQueryBuilder("field", "query"), inferenceResultsMap);
    }

    private static InferenceResults randomResults() {
        return new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken(randomAlphaOfLength(5), randomFloat() + 0.1f)),
            false
        );
    }
}
