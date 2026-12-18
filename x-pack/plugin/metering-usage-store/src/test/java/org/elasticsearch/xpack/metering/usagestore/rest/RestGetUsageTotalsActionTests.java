/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class RestGetUsageTotalsActionTests extends RestActionTestCase {

    private final RestGetUsageTotalsAction handler = new RestGetUsageTotalsAction();

    /** The request the handler passed on. The client answers as the action does: the range and no instance groups. */
    private final AtomicReference<GetUsageTotalsAction.Request> read = new AtomicReference<>();

    private void answerWithEmptyTotals() {
        verifyingClient.setExecuteVerifier((action, request) -> {
            assertThat(action, sameInstance(GetUsageTotalsAction.INSTANCE));
            assertThat(request, instanceOf(GetUsageTotalsAction.Request.class));
            GetUsageTotalsAction.Request totalsRequest = (GetUsageTotalsAction.Request) request;
            read.set(totalsRequest);
            return new GetUsageTotalsAction.Response("own-uuid", totalsRequest.since(), totalsRequest.until(), Map.of());
        });
    }

    public void testWithoutARangeAllUsageIsRead() throws Exception {
        answerWithEmptyTotals();
        FakeRestChannel channel = handle(Map.of());
        assertThat(read.get().since(), nullValue());
        assertThat(read.get().until(), nullValue());
        assertThat(channel.capturedResponse().status(), equalTo(RestStatus.OK));
        assertThat(channel.capturedResponse().content().utf8ToString(), equalTo("""
            {"cluster_uuid":"own-uuid","since":null,"until":null,"instance_groups":{}}"""));
    }

    public void testTheRangeIsPassedOnAndEchoed() throws Exception {
        answerWithEmptyTotals();
        FakeRestChannel channel = handle(Map.of("since", "2027-01-01", "until", "2028-01-01"));
        assertThat(read.get().since(), equalTo(LocalDate.of(2027, 1, 1)));
        assertThat(read.get().until(), equalTo(LocalDate.of(2028, 1, 1)));
        assertThat(channel.capturedResponse().status(), equalTo(RestStatus.OK));
        assertThat(channel.capturedResponse().content().utf8ToString(), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01","until":"2028-01-01","instance_groups":{}}"""));
    }

    public void testEitherEndOfTheRangeIsOptional() throws Exception {
        answerWithEmptyTotals();
        handle(Map.of("since", "2027-01-01"));
        assertThat(read.get().since(), equalTo(LocalDate.of(2027, 1, 1)));
        assertThat(read.get().until(), nullValue());

        handle(Map.of("until", "2028-02-29"));
        assertThat(read.get().since(), nullValue());
        assertThat(read.get().until(), equalTo(LocalDate.of(2028, 2, 29)));
    }

    /** A day and nothing finer. The client is not called: by default the verifying client fails any call. */
    public void testAMalformedDateIsABadRequest() {
        List<String> malformed = List.of(
            "",
            "2027-01-01T00:00:00Z",
            "2027-01-01Z",
            "2027-1-1",
            "27-01-01",
            "+2027-01-01",
            "20270101",
            "2027/01/01",
            "2027-01",
            "2027-02-29",
            "2027-13-01",
            " 2027-01-01",
            "1798761600000",
            "now-1y"
        );
        for (String param : List.of("since", "until")) {
            for (String value : malformed) {
                Exception e = expectThrows(IllegalArgumentException.class, () -> handle(Map.of(param, value)));
                assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
                assertThat(e.getMessage(), equalTo("[" + param + "] must be an RFC 3339 full-date such as [2027-01-01]"));
            }
        }
    }

    /** The request validates the range, not the handler: an empty range is passed on as it is. */
    public void testTheRangeIsNotValidatedHere() throws Exception {
        answerWithEmptyTotals();
        handle(Map.of("since", "2027-01-02", "until", "2027-01-01"));
        assertThat(read.get().since(), equalTo(LocalDate.of(2027, 1, 2)));
        assertThat(read.get().until(), equalTo(LocalDate.of(2027, 1, 1)));
        assertThat(read.get().validate(), notNullValue());
    }

    private FakeRestChannel handle(Map<String, String> params) throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_metering/usage/_totals")
            .withParams(params)
            .build();
        FakeRestChannel channel = new FakeRestChannel(request, true);
        handler.handleRequest(request, channel, verifyingClient);
        return channel;
    }
}
