/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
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
        FakeRestChannel channel = handle(Map.of("since", "2027-01-01T00:00:00Z", "until", "2028-01-01T00:00:00Z"));
        assertThat(read.get().since(), equalTo(Instant.parse("2027-01-01T00:00:00Z")));
        assertThat(read.get().until(), equalTo(Instant.parse("2028-01-01T00:00:00Z")));
        assertThat(channel.capturedResponse().status(), equalTo(RestStatus.OK));
        assertThat(channel.capturedResponse().content().utf8ToString(), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01T00:00:00Z","until":"2028-01-01T00:00:00Z","instance_groups":{}}"""));
    }

    public void testEitherEndOfTheRangeIsOptional() throws Exception {
        answerWithEmptyTotals();
        handle(Map.of("since", "2027-01-01T00:00:00Z"));
        assertThat(read.get().since(), equalTo(Instant.parse("2027-01-01T00:00:00Z")));
        assertThat(read.get().until(), nullValue());

        handle(Map.of("until", "2028-01-01T00:00:00Z"));
        assertThat(read.get().since(), nullValue());
        assertThat(read.get().until(), equalTo(Instant.parse("2028-01-01T00:00:00Z")));
    }

    /** The range is echoed as the instants it names, not as it was written. */
    public void testAnOffsetIsEchoedInUtc() throws Exception {
        answerWithEmptyTotals();
        FakeRestChannel channel = handle(Map.of("since", "2027-01-01T01:00:00+01:00", "until", "2027-12-31T22:30:00.5-01:30"));
        assertThat(channel.capturedResponse().content().utf8ToString(), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01T00:00:00Z","until":"2028-01-01T00:00:00.500Z","instance_groups":{}}"""));
    }

    /** Parsed like the timestamps of the write API. The client is not called: by default the verifying client fails any call. */
    public void testAMalformedTimestampIsABadRequest() {
        List<String> malformed = List.of(
            "",
            "2027-01-01",
            "2027-01-01T00:00:00",
            "2027-01-01t00:00:00z",
            "2027-01-01 00:00:00Z",
            "2027-02-30T00:00:00Z",
            "1798761600000",
            "now-1y"
        );
        for (String param : List.of("since", "until")) {
            for (String value : malformed) {
                Exception e = expectThrows(IllegalArgumentException.class, () -> handle(Map.of(param, value)));
                assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
                assertThat(e.getMessage(), containsString("[" + param + "] must be an RFC 3339 date-time"));
            }
        }
    }

    /** The range is {@code [since, until)}: an {@code until} at or before {@code since} names no usage at all. */
    public void testUntilMustBeAfterSince() {
        for (String until : List.of("2027-01-01T00:00:00Z", "2026-12-31T23:59:59.999999999Z", "2027-01-01T01:00:00+01:00")) {
            Exception e = expectThrows(
                IllegalArgumentException.class,
                () -> handle(Map.of("since", "2027-01-01T00:00:00Z", "until", until))
            );
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
            assertThat(e.getMessage(), equalTo("[until] must be after [since]"));
        }
    }

    public void testTheSmallestRangeIsValid() throws Exception {
        answerWithEmptyTotals();
        handle(Map.of("since", "2027-01-01T00:00:00Z", "until", "2027-01-01T00:00:00.000000001Z"));
        assertThat(read.get().since(), equalTo(Instant.parse("2027-01-01T00:00:00Z")));
        assertThat(read.get().until(), equalTo(Instant.parse("2027-01-01T00:00:00.000000001Z")));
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
