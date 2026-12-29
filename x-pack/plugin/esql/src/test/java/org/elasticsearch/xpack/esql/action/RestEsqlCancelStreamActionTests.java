/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentType;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/** Cancellation addresses one stored stream. It neither accepts query options nor starts a new query. */
public class RestEsqlCancelStreamActionTests extends ESTestCase {

    public void testRoute() {
        RestEsqlCancelStreamAction handler = new RestEsqlCancelStreamAction();
        assertThat(handler.routes(), hasSize(1));
        assertThat(handler.routes().getFirst().getMethod(), equalTo(RestRequest.Method.POST));
        assertThat(handler.routes().getFirst().getPath(), equalTo("/_query/stream/{id}/cancel"));
    }

    public void testRejectsBodyAndParametersBeforeDispatch() {
        assertRejected(request().withContent(new BytesArray("{}"), XContentType.JSON).build(), "does not support having a body");
        for (String option : new String[] { "keep_alive", "wait_for_completion", "force", "max_rows" }) {
            assertRejected(request().withParams(Map.of("id", "the-id", option, "1")).build(), "unrecognized parameter: [" + option + "]");
        }
    }

    private static FakeRestRequest.Builder request() {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(RestRequest.Method.POST)
            .withPath("/_query/stream/the-id/cancel")
            .withParams(Map.of("id", "the-id"));
    }

    private static void assertRejected(RestRequest request, String message) {
        expectThrows(
            IllegalArgumentException.class,
            containsString(message),
            () -> new RestEsqlCancelStreamAction().handleRequest(request, new FakeRestChannel(request, true), null)
        );
    }
}
