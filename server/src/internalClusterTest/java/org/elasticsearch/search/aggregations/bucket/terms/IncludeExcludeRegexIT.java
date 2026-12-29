/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket.terms;

import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.containsString;

public class IncludeExcludeRegexIT extends ESIntegTestCase {

    @Override
    protected boolean addMockHttpTransport() {
        return false; // the pattern has to arrive over HTTP
    }

    /**
     * Lucene parses nested groups recursively, so a deep pattern overflows the stack. Over HTTP the pattern is parsed on
     * the HTTP thread; built in Java, it reaches a shard on another node on a transport thread. An uncaught overflow on
     * either is fatal to the node.
     */
    public void testDeeplyNestedRegexIsAClientError() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        assertAcked(prepareCreate("test").setSettings(indexSettings(2, 0)).setMapping("k", "type=keyword"));
        for (int i = 0; i < 10; i++) {
            prepareIndex("test").setId(Integer.toString(i)).setSource("k", "a" + i).get();
        }
        refresh("test");

        String regex = "(".repeat(20_000) + "a" + ")".repeat(20_000);
        for (String clause : List.of("include", "exclude")) {
            Request request = new Request("POST", "/test/_search");
            request.setJsonEntity("{\"size\":0,\"aggs\":{\"t\":{\"terms\":{\"field\":\"k\",\"" + clause + "\":\"" + regex + "\"}}}}");
            ResponseException e = expectThrows(ResponseException.class, () -> getRestClient().performRequest(request));
            assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
            assertThat(e.getMessage(), containsString("The regex used in the [" + clause + "] of an aggregation is too deeply nested"));
        }
        for (IncludeExclude includeExclude : List.of(
            new IncludeExclude(regex, null, null, null),
            new IncludeExclude(null, regex, null, null)
        )) {
            SearchPhaseExecutionException e = expectThrows(
                SearchPhaseExecutionException.class,
                prepareSearch("test").setSize(0).addAggregation(new TermsAggregationBuilder("t").field("k").includeExclude(includeExclude))
            );
            assertEquals(RestStatus.BAD_REQUEST, e.status());
            assertEquals(2, e.shardFailures().length);
            for (ShardSearchFailure failure : e.shardFailures()) {
                assertThat(failure.reason(), containsString("of an aggregation is too deeply nested"));
            }
        }
        assertHitCount(prepareSearch("test"), 10);
    }
}
