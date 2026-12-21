/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.core.Strings;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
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
              "usage": {"type": "workflows", "quantity": 3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}},
             {"id": "id-2", "usage_timestamp": "2027-03-10T11:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "sub_type": "managed", "quantity": 2},
              "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]""");
        assertThat(channel.capturedResponse().status(), equalTo(RestStatus.CREATED));
        assertThat(channel.capturedResponse().content().length(), equalTo(0));
        Instant usageTimestamp = Instant.parse("2027-03-10T11:00:00Z");
        // the sub-type is passed through unchanged, a record without one stays without one (null, not "")
        assertThat(
            written.get().records(),
            contains(
                new StoreUsageAction.UsageRecord("workflows", null, "workflows\u001Fid-1", usageTimestamp, 3),
                new StoreUsageAction.UsageRecord("workflows", "managed", "workflows\u001Fid-2", usageTimestamp, 2)
            )
        );
    }

    /** The client is not called: by default the verifying client fails any call. */
    public void testAnInvalidBatchIsABadRequestAndWritesNothing() {
        Exception e = expectThrows(Exception.class, () -> handle("""
            [{"id": "id-1", "usage_timestamp": "2027-03-10T11:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "quantity": -3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]"""));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testARecordFailingValidationIsABadRequestAndWritesNothing() {
        Exception e = expectThrows(Exception.class, () -> handle("""
            [{"id": "id-1", "usage_timestamp": "2000-01-01T00:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "quantity": 3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}]"""));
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

    public void testAValidRecordIsReturnedWithItsIdNamespaced() {
        assertThat(
            validate(record("workflows", "id-1")),
            equalTo(new StoreUsageAction.UsageRecord("workflows", null, "workflows\u001Fid-1", NOW, 3))
        );
    }

    public void testAnyPrintableAsciiIsAccepted() {
        char[] chars = new char[between(1, 100)];
        for (int i = 0; i < chars.length; i++) {
            chars[i] = (char) between(0x20, 0x7E);
        }
        String value = new String(chars);
        assertThat(
            validate(record(value, value, value)),
            equalTo(new StoreUsageAction.UsageRecord(value, value, value + "\u001F" + value, NOW, 3))
        );
    }

    public void testIdIsPrefixedWithTheType() {
        // even if the id already carries its type
        assertThat(validate(record("workflows", "workflows:abc")).id(), equalTo("workflows\u001Fworkflows:abc"));
    }

    public void testDistinctTypesAndIdsNeverShareAnId() {
        // an id carrying its type as prefix is a different record than the bare id
        assertNotEquals(validatedId("wf", "wf:x"), validatedId("wf", "x"));
        // a colon may sit in the type or the id
        assertNotEquals(validatedId("a:b", "c"), validatedId("a", "b:c"));
    }

    public void testIdTooLong() {
        // "workflows" and the separator take 10 of the 512 characters
        assertThat(validate(record("workflows", "a".repeat(502))), notNullValue());
        assertInvalid(
            record("workflows", "a".repeat(503)),
            "usage record [0]: [id] id must not exceed 512 characters including its type prefix"
        );
    }

    public void testTypeLongerThanATermIsRejected() {
        // a type that fits a term still makes the prefixed id too long
        assertInvalid(
            record("a".repeat(32766), "id-1"),
            "usage record [0]: [id] id must not exceed 512 characters including its type prefix"
        );
        assertInvalid(record("a".repeat(32767), "id-1"), "usage record [0]: [usage.type] type must not exceed 32766 characters");
    }

    public void testSubTypeLongerThanATermIsRejected() {
        assertThat(validate(record("workflows", "s".repeat(32766), "id-1")), notNullValue());
        assertInvalid(
            record("workflows", "s".repeat(32767), "id-1"),
            "usage record [0]: [usage.sub_type] sub_type must not exceed 32766 characters"
        );
    }

    /** The parser never passes an empty sub-type, but the validator covers it all the same. */
    public void testEmptySubTypeIsRejected() {
        assertInvalid(record("workflows", "", "id-1"), "usage record [0]: [usage.sub_type] sub_type must not be empty if present");
    }

    public void testOnlyPrintableAsciiIsAccepted() {
        String invalidId = "usage record [0]: [id] id must be printable ASCII";
        String invalidType = "usage record [0]: [usage.type] type must be printable ASCII";
        String invalidSubType = "usage record [0]: [usage.sub_type] sub_type must be printable ASCII";
        assertThat(validate(record("workflows:sub", " !~sub:/", " !~id-1:/")), notNullValue());
        assertInvalid(record("workflows", "id-€"), invalidId);
        assertInvalid(record("workflows-€", "id-1"), invalidType);
        assertInvalid(record("workflows", "managed-€", "id-1"), invalidSubType);
        // control characters and unpaired surrogates, as JSON escapes can produce them
        assertInvalid(record("workflows", "id-\ud83d"), invalidId);
        assertInvalid(record("workflows", "id-\u0000"), invalidId);
        assertInvalid(record("workflows\ude00", "id-1"), invalidType);
        assertInvalid(record("workflows", "managed\ude00", "id-1"), invalidSubType);
        assertInvalid(record("workflows", "managed\u0000", "id-1"), invalidSubType);
        // the separator of type and id in the document id
        assertInvalid(record("workflows", "id-\u001F"), invalidId);
        assertInvalid(record("workflows\u001Fsub", "id-1"), invalidType);
        assertInvalid(record("workflows", "managed\u001F", "id-1"), invalidSubType);
    }

    public void testUsageTimestampMustBeNearTheCurrentTime() {
        String message = "usage record [0]: [usage_timestamp] must not be more than 7 days before or 1 day after [" + NOW + "]";
        Instant earliest = NOW.minus(Duration.ofDays(7));
        Instant latest = NOW.plus(Duration.ofDays(1));
        for (Instant accepted : List.of(earliest, latest)) {
            assertThat(validate(new StoreUsageAction.UsageRecord("workflows", null, "id-1", accepted, 3)), notNullValue());
        }
        for (Instant rejected : List.of(earliest.minusNanos(1), latest.plusNanos(1), Instant.EPOCH)) {
            assertInvalid(new StoreUsageAction.UsageRecord("workflows", null, "id-1", rejected, 3), message);
        }
    }

    /** Records are validated as they are parsed: the message holds the position of the record in the batch. */
    public void testOneInvalidRecordFailsTheBatch() {
        String record = """
            {"id": "%s", "usage_timestamp": "2027-03-10T11:00:00Z", "creation_timestamp": "2027-03-10T11:00:01Z",
              "usage": {"type": "workflows", "quantity": 3}, "source": {"id": "kibana-1", "instance_group_id": "cluster-1"}}""";
        String body = "["
            + String.join(",", Strings.format(record, "id-1"), Strings.format(record, "id-€"), Strings.format(record, "id-3"))
            + "]";
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> handle(body));
        assertThat(e.getMessage(), equalTo("usage record [1]: [id] id must be printable ASCII"));
    }

    private static StoreUsageAction.UsageRecord record(String type, String id) {
        return record(type, null, id);
    }

    private static StoreUsageAction.UsageRecord record(String type, String subType, String id) {
        return new StoreUsageAction.UsageRecord(type, subType, id, NOW, 3);
    }

    private static StoreUsageAction.UsageRecord validate(StoreUsageAction.UsageRecord record) {
        return new RestStoreUsageAction.RecordValidator(NOW).validate(
            0,
            record.id(),
            record.usageTimestamp(),
            record.type(),
            record.subType(),
            record.quantity()
        );
    }

    private static String validatedId(String type, String id) {
        return validate(record(type, id)).id();
    }

    private static void assertInvalid(StoreUsageAction.UsageRecord record, String message) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(record));
        assertThat(e.getMessage(), equalTo(message));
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
