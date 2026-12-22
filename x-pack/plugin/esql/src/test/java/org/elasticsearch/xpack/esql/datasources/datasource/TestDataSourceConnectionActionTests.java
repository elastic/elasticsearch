/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.datasource;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Unit tests for {@link TestDataSourceConnectionAction.Response} XContent,
 * {@link TestDataSourceNodeAction.NodeResponse} wire format, and
 * {@link TransportTestDataSourceConnectionAction#aggregate}.
 */
public class TestDataSourceConnectionActionTests extends ESTestCase {

    // ---- Response.toXContent ----

    public void testResponseXContentIsEmptyObject() throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder();
        TestDataSourceConnectionAction.Response.INSTANCE.toXContent(builder, null);
        assertEquals("{}", Strings.toString(builder));
    }

    // ---- NodeResponse wire round-trip ----

    public void testNodeResponseRoundTripSuccess() throws IOException {
        assertRoundTrip(new TestDataSourceNodeAction.NodeResponse((String) null));
    }

    public void testNodeResponseRoundTripFailure() throws IOException {
        assertRoundTrip(new TestDataSourceNodeAction.NodeResponse("connection refused"));
    }

    /**
     * A pre-simplification node sends byte 2 for "untestable". It is read in full, so the stream has no leftover bytes
     * (the transport layer asserts on those), and reported as a failure rather than guessed to be a success.
     */
    public void testNodeResponseReadsFormerUntestableStatusAsFailure() throws IOException {
        for (String reason : new String[] { null, "bucket-scoped credentials" }) {
            BytesStreamOutput out = new BytesStreamOutput();
            out.writeByte((byte) 2);
            out.writeOptionalString(reason);
            StreamInput in = out.bytes().streamInput();
            TestDataSourceNodeAction.NodeResponse response = new TestDataSourceNodeAction.NodeResponse(in);
            assertEquals(0, in.available());
            assertEquals(TransportTestDataSourceConnectionAction.NODE_DID_NOT_RESPOND, response.failure);
        }
    }

    public void testNodeResponseRejectsUnknownStatus() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeByte((byte) 3);
        IOException e = expectThrows(IOException.class, () -> new TestDataSourceNodeAction.NodeResponse(out.bytes().streamInput()));
        assertThat(e.getMessage(), containsString("Unknown test connection status byte: 3"));
    }

    private static void assertRoundTrip(TestDataSourceNodeAction.NodeResponse original) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        original.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        TestDataSourceNodeAction.NodeResponse copy = new TestDataSourceNodeAction.NodeResponse(in);
        assertEquals(0, in.available());
        assertEquals(original.failure, copy.failure);
    }

    // ---- NodeRequest wire round-trip ----

    public void testNodeRequestRoundTrip() throws IOException {
        TestDataSourceNodeAction.NodeRequest original = new TestDataSourceNodeAction.NodeRequest(
            "s3",
            Map.of("access_key", "AKIAIOSFODNN7EXAMPLE", "auth", "static_credentials")
        );
        BytesStreamOutput out = new BytesStreamOutput();
        original.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        TestDataSourceNodeAction.NodeRequest copy = new TestDataSourceNodeAction.NodeRequest(in);
        assertEquals(0, in.available());
        assertEquals(original.type, copy.type);
        assertEquals(original.rawSettings, copy.rawSettings);
    }

    // ---- aggregate() ----

    public void testAggregateAllSuccess() {
        PlainActionFuture<TestDataSourceConnectionAction.Response> future = new PlainActionFuture<>();
        TransportTestDataSourceConnectionAction.aggregate(resultsOf(null, null, null), future);
        assertSame(TestDataSourceConnectionAction.Response.INSTANCE, safeGet(future));
    }

    public void testAggregateAnyFailureFailsWithBadRequest() {
        PlainActionFuture<TestDataSourceConnectionAction.Response> future = new PlainActionFuture<>();
        TransportTestDataSourceConnectionAction.aggregate(resultsOf(null, "auth error", null), future);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, future::actionGet);
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertEquals("auth error", e.getMessage());
    }

    public void testAggregateFirstFailureMessagePreserved() {
        PlainActionFuture<TestDataSourceConnectionAction.Response> future = new PlainActionFuture<>();
        TransportTestDataSourceConnectionAction.aggregate(resultsOf("first error", "second error"), future);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, future::actionGet);
        assertEquals("first error", e.getMessage());
    }

    /** A node that did not answer (timeout, old node, registry mismatch) fails the call with the fixed generic message. */
    public void testAggregateNodeThatDidNotRespondFails() {
        PlainActionFuture<TestDataSourceConnectionAction.Response> future = new PlainActionFuture<>();
        TransportTestDataSourceConnectionAction.aggregate(
            resultsOf(null, TransportTestDataSourceConnectionAction.NODE_DID_NOT_RESPOND),
            future
        );
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, future::actionGet);
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertEquals(TransportTestDataSourceConnectionAction.NODE_DID_NOT_RESPOND, e.getMessage());
    }

    /** The coordinator strips {@code region} from probe settings (except for s3) before fanning out.
     *  The NodeRequest wire format must accept a map without it; this round-trip verifies that path. */
    public void testNodeRequestRoundTripWithRegionStripped() throws IOException {
        // Simulate what the coordinator does: copy rawSettings and remove "region" before constructing the NodeRequest.
        Map<String, Object> rawSettings = new HashMap<>();
        rawSettings.put("auth", "static_credentials");
        rawSettings.put("access_key", "AKIAIOSFODNN7EXAMPLE");
        rawSettings.put("region", "us-east-1");
        rawSettings.remove("region"); // coordinator strips region before fanning out

        TestDataSourceNodeAction.NodeRequest original = new TestDataSourceNodeAction.NodeRequest("s3", rawSettings);
        BytesStreamOutput out = new BytesStreamOutput();
        original.writeTo(out);
        StreamInput in = out.bytes().streamInput();
        TestDataSourceNodeAction.NodeRequest copy = new TestDataSourceNodeAction.NodeRequest(in);

        assertFalse("region must not appear in the probe settings", copy.rawSettings.containsKey("region"));
        assertEquals("s3", copy.type);
    }

    public void testProbeSettingsKeepRegionForS3Only() {
        Map<String, Object> raw = Map.of("auth", "static_credentials", "region", "us-gov-west-1");
        assertEquals(raw, TransportTestDataSourceConnectionAction.probeSettings("s3", raw));
        assertEquals(Map.of("auth", "static_credentials"), TransportTestDataSourceConnectionAction.probeSettings("gcs", raw));
    }

    /** Builds per-node outcomes: a {@code null} value is a successful node, a string is that node's failure message. */
    private static AtomicArray<TransportTestDataSourceConnectionAction.NodeResult> resultsOf(String... failures) {
        AtomicArray<TransportTestDataSourceConnectionAction.NodeResult> arr = new AtomicArray<>(failures.length);
        for (int i = 0; i < failures.length; i++) {
            arr.set(i, new TransportTestDataSourceConnectionAction.NodeResult(failures[i]));
        }
        return arr;
    }
}
