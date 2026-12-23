/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest;

import org.elasticsearch.action.admin.cluster.node.usage.NodeUsage;
import org.elasticsearch.action.admin.cluster.node.usage.NodesUsageRequest;
import org.elasticsearch.action.admin.cluster.node.usage.NodesUsageResponse;
import org.elasticsearch.action.admin.cluster.node.usage.TransportNodesUsageAction;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.test.ESIntegTestCase;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that requests to a handler that tracks its callers are counted by origin and client on the node that served them.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2)
public class RestCallerUsageIT extends ESIntegTestCase {

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    public void testSearchRequestsAreCountedByOriginAndClientAcrossNodes() throws IOException {
        search("Grafana/13.3.2 (linux; amd64)", null, 1);
        search("curl/8.7.1", "fleet", -1);

        assertThat(sum("rest_origins", "no_origin", "total"), equalTo(1L));
        assertThat(sum("rest_origins", "no_origin", "failed"), equalTo(0L));
        assertThat(sum("rest_origins", "fleet", "total"), equalTo(1L));
        assertThat(sum("rest_origins", "fleet", "failed"), equalTo(1L));
        assertThat(sum("direct_clients", "grafana", "total"), equalTo(1L));
        assertThat(sum("direct_clients", "curl", "failed"), equalTo(1L));
    }

    private void search(String userAgent, String origin, int size) throws IOException {
        Request request = new Request("GET", "/_search");
        request.addParameter("size", Integer.toString(size));
        RequestOptions.Builder options = request.getOptions().toBuilder().addHeader("User-Agent", userAgent);
        if (origin != null) {
            options.addHeader("X-elastic-product-origin", origin);
        }
        request.setOptions(options);
        try {
            getRestClient().performRequest(request);
            assertThat(size > 0, equalTo(true));
        } catch (ResponseException e) {
            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        }
    }

    @SuppressWarnings("unchecked")
    private long sum(String breakdown, String label, String counter) {
        NodesUsageResponse response = client().execute(TransportNodesUsageAction.TYPE, new NodesUsageRequest().restActions(true))
            .actionGet();
        long sum = 0;
        for (NodeUsage nodeUsage : response.getNodes()) {
            Map<String, Object> handler = (Map<String, Object>) nodeUsage.getRestCallerUsage().get("search_action");
            if (handler != null) {
                Map<String, Object> counts = (Map<String, Object>) ((Map<String, Object>) handler.get(breakdown)).get(label);
                if (counts != null) {
                    sum += (Long) counts.get(counter);
                }
            }
        }
        return sum;
    }
}
