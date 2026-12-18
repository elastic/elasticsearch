/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket.terms;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.test.ESIntegTestCase;

import static org.elasticsearch.search.aggregations.AggregationBuilders.terms;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * A terms aggregation charges the request breaker while it compiles the regex of its include, and a string filter keeps its compiled
 * pattern charged until the search ends. None of that may stay on the breaker once the search is over.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class IncludeExcludeRegexCircuitBreakerIT extends ESIntegTestCase {

    private static final String INDEX = "test_terms";

    public void testSearchesReleaseWhatTheirRegexCharged() throws Exception {
        // The test cluster can make a node's request breaker a noop one, which charges nothing.
        String node = internalCluster().startNode(Settings.builder().put("indices.breaker.request.type", "memory"));
        assertAcked(prepareCreate(INDEX).setSettings(indexSettings(1, 0)).setMapping("str", "type=keyword"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(prepareIndex(INDEX).setSource("str", "apple"));
        bulk.add(prepareIndex(INDEX).setSource("str", "banana"));
        assertNoFailures(bulk.get());

        assertBuckets(termsIncluding("x?{300}"), 0);
        assertBuckets(termsIncluding(".{0,10000}"), 2);
        // Only a string filter keeps its compiled pattern after the build.
        assertBuckets(termsIncluding("a.*").executionHint("map"), 1);

        // A response holds the charge for its aggregations until it is released, which can be after the client has it.
        assertBusy(() -> assertThat(getRequestBreakerUsed(node), equalTo(0L)));
    }

    private static long getRequestBreakerUsed(String node) {
        return internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST).getUsed();
    }

    private static TermsAggregationBuilder termsIncluding(String regex) {
        return terms("terms_agg").field("str").includeExclude(new IncludeExclude(regex, null, null, null));
    }

    private static void assertBuckets(TermsAggregationBuilder terms, int expected) {
        assertNoFailuresAndResponse(
            prepareSearch(INDEX).setSize(0).addAggregation(terms),
            response -> assertThat(response.getAggregations().<StringTerms>get("terms_agg").getBuckets(), hasSize(expected))
        );
    }
}
