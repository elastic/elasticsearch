/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.io.IOException;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class UsageRecordsParserTests extends ESTestCase {

    private static final Instant NOW = Instant.parse("2027-03-10T12:00:00Z");

    public void testRequiredFieldsOnly() throws IOException {
        assertThat(parse(List.of(record("id-1"))), contains(parsed("workflows", "id-1", NOW, 3)));
    }

    public void testOptionalFieldsAreDiscarded() throws IOException {
        Map<String, Object> record = record("id-1");
        usage(record).put("metadata", Map.of("workflow_id", "w-1"));
        source(record).put("metadata", Map.of("kibana_version", "9.7.0"));
        source(record).put("account", "account-1");
        source(record).put("provider", "aws");
        source(record).put("region", "us-east-1");
        assertThat(parse(List.of(record)), contains(parsed("workflows", "id-1", NOW, 3)));
    }

    /** As by the Usage API: no field is nullable, optional ones are omitted instead. */
    public void testOptionalFieldsMustNotBeNull() {
        for (String path : List.of(
            "usage.sub_type",
            "usage.metadata",
            "source.metadata",
            "source.account",
            "source.provider",
            "source.region"
        )) {
            Map<String, Object> record = record("id-1");
            put(record, path, null);
            assertInvalid(List.of(record), fieldFailure(path), unsupported(path));
        }
    }

    public void testEachRequiredFieldIsRequired() {
        for (String path : List.of(
            "id",
            "usage_timestamp",
            "creation_timestamp",
            "usage",
            "source",
            "usage.type",
            "usage.quantity",
            "source.id",
            "source.instance_group_id"
        )) {
            Map<String, Object> record = record("id-1");
            remove(record, path);
            assertInvalid(List.of(record), fieldFailure(path), "Required [" + leaf(path) + "]");
        }
    }

    public void testRequiredStringsMustBeNonEmptyStrings() {
        for (String path : List.of("id", "usage.type", "source.id", "source.instance_group_id")) {
            Map<String, Object> record = record("id-1");
            put(record, path, "");
            assertInvalid(List.of(record), fieldFailure(path), "failed to parse field [" + leaf(path) + "]", "must not be empty");
            for (Object notAString : Arrays.asList(1, true, List.of("a"), Map.of("a", "b"), null)) {
                put(record, path, notAString);
                assertInvalid(List.of(record), unsupported(path));
            }
        }
    }

    /** The one optional field that is passed through, not discarded; absent stays absent ({@code null}, never {@code ""}). */
    public void testSubTypeIsOptionalAndPassedThrough() throws IOException {
        Map<String, Object> withSubType = record("id-1");
        usage(withSubType).put("sub_type", "managed");
        assertThat(
            parse(List.of(withSubType, record("id-2"))),
            contains(parsed("workflows", "managed", "id-1", NOW, 3), parsed("workflows", null, "id-2", NOW, 3))
        );
    }

    public void testSubTypeMustBeANonEmptyString() {
        Map<String, Object> record = record("id-1");
        put(record, "usage.sub_type", "");
        assertInvalid(List.of(record), fieldFailure("usage.sub_type"), "failed to parse field [sub_type]", "must not be empty");
        for (Object notAString : Arrays.asList(1, true, List.of("a"), Map.of("a", "b"), null)) {
            put(record, "usage.sub_type", notAString);
            assertInvalid(List.of(record), unsupported("usage.sub_type"));
        }
    }

    public void testOptionalStringsMustBeStrings() {
        for (String path : List.of("source.account", "source.provider", "source.region")) {
            Map<String, Object> record = record("id-1");
            put(record, path, 1);
            assertInvalid(List.of(record), unsupported(path));
        }
    }

    public void testUnknownFieldsAreRejected() {
        for (String path : List.of(
            "exemption",
            "unknown",
            "usage.exemption",
            "usage.period_seconds",
            "usage.cause",
            "source.associated_resources",
            "source.instance_group_type",
            "source.product"
        )) {
            Map<String, Object> record = record("id-1");
            put(record, path, "x");
            assertInvalid(List.of(record), fieldFailure(path), "[" + parserName(path) + "] unknown field [" + leaf(path) + "]");
        }
    }

    public void testMetadataMustHoldStrings() {
        for (String path : List.of("usage.metadata", "source.metadata")) {
            Map<String, Object> record = record("id-1");
            for (Object notAString : List.of(1, true, List.of("a"), Map.of("b", "c"))) {
                put(record, path, Map.of("a", notAString));
                assertInvalid(List.of(record), fieldFailure(path), "[a] must be a string");
            }
            put(record, path, Collections.singletonMap("a", null));
            assertInvalid(List.of(record), fieldFailure(path), "[a] must be a string");
            put(record, path, "a");
            assertInvalid(List.of(record), unsupported(path));
        }
    }

    public void testQuantityIsAnIntegerOfAtLeastZero() throws IOException {
        for (long quantity : new long[] { 0, 1, Integer.MAX_VALUE + 1L, Long.MAX_VALUE }) {
            Map<String, Object> record = record("id-1");
            usage(record).put("quantity", quantity);
            assertThat(parse(List.of(record)), contains(parsed("workflows", "id-1", NOW, quantity)));
        }
        String message = "must be an integer of at least 0 and at most " + Long.MAX_VALUE;
        for (Object invalid : List.of(-1, Long.MIN_VALUE, BigInteger.TWO.pow(63), 1.5, 1.0, "3")) {
            Map<String, Object> record = record("id-1");
            usage(record).put("quantity", invalid);
            assertInvalid(List.of(record), fieldFailure("usage.quantity"), "failed to parse field [quantity]", message);
        }
        assertInvalid("[" + json(record("id-1")).replace("\"quantity\":3", "\"quantity\":1e3") + "]", message);
        Map<String, Object> record = record("id-1");
        usage(record).put("quantity", true);
        assertInvalid(List.of(record), unsupported("usage.quantity"));
    }

    public void testTimestampsAreParsedAsByTheUsageApi() throws IOException {
        Map<String, Object> record = record("id-1");
        record.put("usage_timestamp", "2027-03-10T13:00:00+01:00");
        record.put("creation_timestamp", "2027-03-10T12:00:00.123456789Z");
        assertThat(parse(List.of(record)), contains(parsed("workflows", "id-1", NOW, 3)));
        for (String path : List.of("usage_timestamp", "creation_timestamp")) {
            record = record("id-1");
            record.put(path, "2027-03-10T12:00:00");
            assertInvalid(List.of(record), fieldFailure(path), "must be an RFC 3339 date-time");
            record.put(path, NOW.toEpochMilli());
            assertInvalid(List.of(record), unsupported(path));
        }
    }

    /** Validation is up to {@link RestStoreUsageAction.RecordValidator}. */
    public void testTimestampsAreNotWindowed() throws IOException {
        Map<String, Object> record = record("id-1");
        record.put("usage_timestamp", "2000-01-01T00:00:00Z");
        record.put("creation_timestamp", "2000-01-01T00:00:00Z");
        assertThat(parse(List.of(record)), contains(parsed("workflows", "id-1", Instant.parse("2000-01-01T00:00:00Z"), 3)));
    }

    /** Validation is up to {@link RestStoreUsageAction.RecordValidator}: JSON escapes can produce control characters and surrogates. */
    public void testIdTypeAndSubTypeAreKeptAsSent() throws IOException {
        Map<String, Object> record = record("id-1");
        usage(record).put("sub_type", "managed");
        String json = json(List.of(record)).replace("\"id-1\"", "\"id-\\u0000\"")
            .replace("\"workflows\"", "\"wf-\\ude00\"")
            .replace("\"managed\"", "\"man-\\u001F\"");
        assertThat(parse(json), contains(parsed("wf-\ude00", "man-\u001F", "id-\u0000", NOW, 3)));
    }

    /** Each record is validated once parsed, in order, and replaced by what the validator returns. */
    public void testEachRecordIsValidatedOnceParsed() throws IOException {
        List<Integer> indices = new ArrayList<>();
        String json = json(List.of(record("id-0"), record("id-1"), record("id-2")));
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            List<StoreUsageAction.UsageRecord> records = UsageRecordsParser.parse(
                parser,
                (index, id, usageTimestamp, type, subType, quantity) -> {
                    assertThat(parsed(type, subType, id, usageTimestamp, quantity), equalTo(parsed("workflows", "id-" + index, NOW, 3)));
                    indices.add(index);
                    return parsed("validated", id, NOW, 3);
                }
            );
            assertThat(
                records,
                contains(parsed("validated", "id-0", NOW, 3), parsed("validated", "id-1", NOW, 3), parsed("validated", "id-2", NOW, 3))
            );
        }
        assertThat(indices, contains(0, 1, 2));
    }

    /** The first record the validator rejects fails the batch, and parsing stops there. */
    public void testAValidatorFailureFailsTheBatch() throws IOException {
        List<Integer> indices = new ArrayList<>();
        String json = json(List.of(record("id-0"), record("id-1"), record("id-2")));
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> UsageRecordsParser.parse(parser, (index, id, usageTimestamp, type, subType, quantity) -> {
                    indices.add(index);
                    if (index == 1) {
                        throw new IllegalArgumentException("invalid");
                    }
                    return id;
                })
            );
            assertThat(e.getMessage(), equalTo("invalid"));
        }
        assertThat(indices, contains(0, 1));
    }

    public void testOneInvalidRecordFailsTheBatch() {
        Map<String, Object> invalid = record("id-2");
        usage(invalid).put("quantity", -1);
        assertInvalid(
            List.of(record("id-1"), invalid, record("id-3")),
            "[usage_record] failed to parse field [usage]",
            "must be an integer"
        );
    }

    public void testAtMostOneThousandRecords() throws IOException {
        List<Map<String, Object>> records = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            records.add(record("id-" + i));
        }
        assertThat(parse(records), hasSize(1000));
        records.add(record("id-1000"));
        assertInvalid(records, "a request must not hold more than [1000] usage records");
    }

    public void testAnEmptyBatchIsValid() throws IOException {
        assertThat(parse(List.of()), empty());
    }

    public void testTheBodyMustBeAnArrayOfObjects() {
        assertInvalid(json(record("id-1")), "expecting token of type [START_ARRAY] but found [START_OBJECT]");
        assertInvalid("\"x\"", "expecting token of type [START_ARRAY] but found [VALUE_STRING]");
        assertInvalid("[\"x\"]", "expecting token of type [START_OBJECT] but found [VALUE_STRING]");
        assertInvalid("[[]]", "expecting token of type [START_OBJECT] but found [START_ARRAY]");
        assertInvalid("[\"x\", " + json(record("id-1")) + "]", "expecting token of type [START_OBJECT] but found [VALUE_STRING]");
        assertInvalid("[] []", "unexpected token [START_ARRAY]");
    }

    private static Map<String, Object> record(String id) {
        Map<String, Object> usage = new HashMap<>(Map.of("type", "workflows", "quantity", 3));
        Map<String, Object> source = new HashMap<>(Map.of("id", "kibana-1", "instance_group_id", "cluster-1"));
        return new HashMap<>(
            Map.of("id", id, "usage_timestamp", NOW.toString(), "creation_timestamp", NOW.toString(), "usage", usage, "source", source)
        );
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> usage(Map<String, Object> record) {
        return (Map<String, Object>) record.get("usage");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> source(Map<String, Object> record) {
        return (Map<String, Object>) record.get("source");
    }

    /** Puts a value at a path of at most two levels, such as {@code usage.type}. */
    @SuppressWarnings("unchecked")
    private static void put(Map<String, Object> record, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> parent = parts.length == 1 ? record : (Map<String, Object>) record.get(parts[0]);
        parent.put(parts[parts.length - 1], value);
    }

    @SuppressWarnings("unchecked")
    private static void remove(Map<String, Object> record, String path) {
        String[] parts = path.split("\\.");
        Map<String, Object> parent = parts.length == 1 ? record : (Map<String, Object>) record.get(parts[0]);
        parent.remove(parts[parts.length - 1]);
    }

    private static String json(Object value) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.value(value);
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static List<StoreUsageAction.UsageRecord> parse(List<Map<String, Object>> records) throws IOException {
        return parse(json(records));
    }

    /** The record as the parser builds it, with the id as sent. */
    private static StoreUsageAction.UsageRecord parsed(
        int index,
        String id,
        Instant usageTimestamp,
        String type,
        String subType,
        long quantity
    ) {
        return parsed(type, subType, id, usageTimestamp, quantity);
    }

    private static StoreUsageAction.UsageRecord parsed(String type, String id, Instant usageTimestamp, long quantity) {
        return parsed(type, null, id, usageTimestamp, quantity);
    }

    private static StoreUsageAction.UsageRecord parsed(String type, String subType, String id, Instant usageTimestamp, long quantity) {
        return new StoreUsageAction.UsageRecord(id, usageTimestamp, type, subType, quantity);
    }

    private static List<StoreUsageAction.UsageRecord> parse(String json) throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            return UsageRecordsParser.parse(parser, UsageRecordsParserTests::parsed);
        }
    }

    private static void assertInvalid(List<Map<String, Object>> records, String... messages) {
        assertInvalid(json(records), messages);
    }

    /** Asserts parsing fails as a bad request, with each message somewhere in the chain of causes. */
    private static void assertInvalid(String json, String... messages) {
        Exception e = expectThrows(Exception.class, () -> parse(json));
        assertThat(e, either(instanceOf(IllegalArgumentException.class)).or(instanceOf(ParsingException.class)));
        List<String> chain = new ArrayList<>();
        for (Throwable t = e; t != null; t = t.getCause()) {
            chain.add(t.getMessage());
        }
        for (String message : messages) {
            assertThat(chain, hasItem(containsString(message)));
        }
    }

    /**
     * The failure wrapping a nested field, such as {@code usage.type}. Nothing for a top-level field: the record parser reports it
     * directly, and a missing one as a bare {@code Required [x]}.
     */
    private static String fieldFailure(String path) {
        String[] parts = path.split("\\.");
        return parts.length == 1 ? "" : "[usage_record] failed to parse field [" + parts[0] + "]";
    }

    private static String unsupported(String path) {
        return "[" + parserName(path) + "] " + leaf(path) + " doesn't support values of type";
    }

    private static String parserName(String path) {
        String[] parts = path.split("\\.");
        return parts.length == 1 ? "usage_record" : parts[0];
    }

    private static String leaf(String path) {
        String[] parts = path.split("\\.");
        return parts[parts.length - 1];
    }

    // timestamps as the Usage API takes them: the date-time format of OpenAPI, then Go's RFC 3339 parsing

    public void testTimestampsAccepted() {
        Map<String, Instant> accepted = Map.ofEntries(
            Map.entry("2026-12-14T10:15:30Z", Instant.parse("2026-12-14T10:15:30Z")),
            Map.entry("2026-12-14T10:15:30+00:00", Instant.parse("2026-12-14T10:15:30Z")),
            Map.entry("2026-12-14T10:15:30-00:00", Instant.parse("2026-12-14T10:15:30Z")),
            Map.entry("2026-12-14T10:15:30+01:00", Instant.parse("2026-12-14T09:15:30Z")),
            Map.entry("2026-12-14T10:15:30-05:30", Instant.parse("2026-12-14T15:45:30Z")),
            Map.entry("2026-12-14T23:59:59.999999999+14:00", Instant.parse("2026-12-14T09:59:59.999999999Z")),
            Map.entry("2024-02-29T00:00:00Z", Instant.parse("2024-02-29T00:00:00Z"))
        );
        accepted.forEach((value, expected) -> assertThat(value, UsageRecordsParser.rfc3339Timestamp(value), equalTo(expected)));
    }

    public void testTimestampFractionOfOneToNineDigits() {
        String digits = "123456789";
        for (int length = 1; length <= 9; length++) {
            String fraction = digits.substring(0, length);
            String value = "2026-12-14T10:15:30." + fraction + "Z";
            assertThat(value, UsageRecordsParser.rfc3339Timestamp(value), equalTo(Instant.parse(value)));
        }
        assertTimestampRejected("2026-12-14T10:15:30.1234567890Z");
        assertTimestampRejected("2026-12-14T10:15:30.Z");
        assertTimestampRejected("2026-12-14T10:15:30,5Z");
    }

    public void testTimestampsRejected() {
        List<String> rejected = List.of(
            "",
            // case-sensitive
            "2026-12-14t10:15:30Z",
            "2026-12-14T10:15:30z",
            // incomplete
            "2026-12-14",
            "2026-12-14T10:15Z",
            "2026-12-14T10:15:30",
            "2026-12-14T10:15:30+01",
            "2026-12-14T10:15:30+0100",
            "2026-12-14T10:15:30+1:00",
            // epoch millis
            "1765707330000",
            // field widths
            "26-12-14T10:15:30Z",
            "12026-12-14T10:15:30Z",
            "+2026-12-14T10:15:30Z",
            "2026-1-14T10:15:30Z",
            "2026-12-4T10:15:30Z",
            "2026-12-14T1:15:30Z",
            // invalid dates and times
            "2026-02-30T00:00:00Z",
            "2025-02-29T00:00:00Z",
            "2026-13-01T00:00:00Z",
            "2026-00-01T00:00:00Z",
            "2026-12-00T00:00:00Z",
            "2026-12-14T24:00:00Z",
            "2026-12-14T10:60:00Z",
            "2016-12-31T23:59:60Z",
            // whitespace
            " 2026-12-14T10:15:30Z",
            "2026-12-14T10:15:30Z ",
            "2026-12-14 10:15:30Z",
            "2026-12-14T10:15:30 Z"
        );
        rejected.forEach(UsageRecordsParserTests::assertTimestampRejected);
    }

    private static void assertTimestampRejected(String value) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> UsageRecordsParser.rfc3339Timestamp(value));
        assertThat(value, e.getMessage(), equalTo("must be an RFC 3339 date-time"));
    }
}
