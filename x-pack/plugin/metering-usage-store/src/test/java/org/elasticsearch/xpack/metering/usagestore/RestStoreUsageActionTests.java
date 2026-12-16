/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class RestStoreUsageActionTests extends RestActionTestCase {

    private static final Instant NOW = Instant.parse("2027-03-10T12:00:00Z");

    private final RestStoreUsageAction handler = new RestStoreUsageAction(Clock.fixed(NOW, ZoneOffset.UTC));

    public void testAValidBatchIsCreatedWithAnEmptyBody() throws Exception {
        AtomicReference<StoreUsageAction.Request> written = new AtomicReference<>();
        verifyingClient.setExecuteVerifier((action, request) -> {
            assertThat(action, sameInstance(StoreUsageAction.INSTANCE));
            assertThat(request, instanceOf(StoreUsageAction.Request.class));
            written.set((StoreUsageAction.Request) request);
            return ActionResponse.Empty.INSTANCE;
        });
        FakeRestChannel channel = handle("""
            [{"id": "id-1", "usage_timestamp": "2027-03-10T11:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "quantity": 3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]""");
        assertThat(channel.capturedResponse().status(), equalTo(RestStatus.CREATED));
        assertThat(channel.capturedResponse().content().length(), equalTo(0));
        assertThat(written.get().records(), contains(new UsageRecord("workflows", "id-1", Instant.parse("2027-03-10T11:00:00Z"), 3)));
    }

    /** The client is not called: by default the verifying client fails any call. */
    public void testAnInvalidBatchIsABadRequestAndWritesNothing() {
        Exception e = expectThrows(Exception.class, () -> handle("""
            [{"id": "id-1", "usage_timestamp": "2027-03-10T11:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "quantity": -3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]"""));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testMalformedJsonIsABadRequest() {
        Exception e = expectThrows(Exception.class, () -> handle("[{\"id\": "));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testAMissingBodyIsABadRequest() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/_metering/usage")
            .build();
        Exception e = expectThrows(
            Exception.class,
            () -> handler.handleRequest(request, new FakeRestChannel(request, true), verifyingClient)
        );
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    private FakeRestChannel handle(String body) throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/_metering/usage")
            .withContent(new BytesArray(body), XContentType.JSON)
            .build();
        FakeRestChannel channel = new FakeRestChannel(request, true);
        handler.handleRequest(request, channel, verifyingClient);
        return channel;
    }
}
