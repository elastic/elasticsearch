/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ObjectParser.ValueType;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.chrono.IsoChronology;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.List;
import java.util.Locale;

import static java.time.temporal.ChronoField.DAY_OF_MONTH;
import static java.time.temporal.ChronoField.HOUR_OF_DAY;
import static java.time.temporal.ChronoField.MINUTE_OF_HOUR;
import static java.time.temporal.ChronoField.MONTH_OF_YEAR;
import static java.time.temporal.ChronoField.NANO_OF_SECOND;
import static java.time.temporal.ChronoField.SECOND_OF_MINUTE;
import static java.time.temporal.ChronoField.YEAR;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.elasticsearch.common.xcontent.XContentParserUtils.parseList;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/**
 * Parses usage records in the Usage API format ({@code POST /api/v1/usage}), as Kibana sends them. Supports a subset of the
 * schema and rejects unknown fields. Strict: any invalid record fails the whole batch.
 */
final class UsageRecordsParser {

    static final int MAX_RECORDS = 1000;

    /** How long Kibana may keep a record pending and retry it. */
    static final Duration MAX_AGE = Duration.ofDays(7);

    /** Clock skew between Kibana and this node. */
    static final Duration MAX_AHEAD = Duration.ofDays(1);

    /** {@code yyyy-MM-ddTHH:mm:ss}, an optional fraction of 1 to 9 digits, then {@code Z} or {@code ±HH:MM}; case-sensitive. */
    private static final DateTimeFormatter FORMATTER = new DateTimeFormatterBuilder().appendValue(YEAR, 4)
        .appendLiteral('-')
        .appendValue(MONTH_OF_YEAR, 2)
        .appendLiteral('-')
        .appendValue(DAY_OF_MONTH, 2)
        .appendLiteral('T')
        .appendValue(HOUR_OF_DAY, 2)
        .appendLiteral(':')
        .appendValue(MINUTE_OF_HOUR, 2)
        .appendLiteral(':')
        .appendValue(SECOND_OF_MINUTE, 2)
        .optionalStart()
        .appendFraction(NANO_OF_SECOND, 1, 9, true)
        .optionalEnd()
        .appendOffset("+HH:MM", "Z")
        .toFormatter(Locale.ROOT)
        .withChronology(IsoChronology.INSTANCE)
        .withResolverStyle(ResolverStyle.STRICT);

    static final String TIMESTAMP_EXAMPLE = "2027-01-01T00:00:00Z";

    private UsageRecordsParser() {}

    /**
     * @throws IllegalArgumentException if the value is not a timestamp as the Usage API takes it: an OpenAPI
     *         {@code date-time}, then Go's RFC 3339 parsing
     */
    static Instant parseTimestamp(String value) {
        try {
            return FORMATTER.parse(value, Instant::from);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("must be an RFC 3339 date-time such as [" + TIMESTAMP_EXAMPLE + "]", e);
        }
    }

    private record Usage(String type, long quantity) {}

    /** The record as parsed: the creation timestamp and the source are validated, then discarded. */
    private record ParsedRecord(String id, Instant usageTimestamp, Usage usage) {}

    private static final ParseField ID = new ParseField("id");
    private static final ParseField METADATA = new ParseField("metadata");

    private static final ConstructingObjectParser<Usage, Void> USAGE_PARSER = new ConstructingObjectParser<>(
        "usage",
        args -> new Usage((String) args[0], (long) args[1])
    );

    /** Nothing of the source is stored: the store stamps the cluster's own UUID as instance group id. */
    private static final ConstructingObjectParser<Object, Void> SOURCE_PARSER = new ConstructingObjectParser<>("source", args -> args);

    private static final ConstructingObjectParser<ParsedRecord, Void> RECORD_PARSER = new ConstructingObjectParser<>(
        "usage_record",
        args -> new ParsedRecord((String) args[0], (Instant) args[1], (Usage) args[3])
    );

    static {
        USAGE_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, new ParseField("type"), ValueType.STRING);
        USAGE_PARSER.declareField(constructorArg(), UsageRecordsParser::quantity, new ParseField("quantity"), ValueType.LONG);
        USAGE_PARSER.declareField((usage, ignored) -> {}, UsageRecordsParser::stringMap, METADATA, ValueType.OBJECT_OR_NULL);

        SOURCE_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, ID, ValueType.STRING);
        SOURCE_PARSER.declareField(
            constructorArg(),
            UsageRecordsParser::nonEmptyString,
            new ParseField("instance_group_id"),
            ValueType.STRING
        );
        SOURCE_PARSER.declareField((source, ignored) -> {}, UsageRecordsParser::stringMap, METADATA, ValueType.OBJECT_OR_NULL);
        SOURCE_PARSER.declareStringOrNull((source, ignored) -> {}, new ParseField("account"));
        SOURCE_PARSER.declareStringOrNull((source, ignored) -> {}, new ParseField("provider"));
        SOURCE_PARSER.declareStringOrNull((source, ignored) -> {}, new ParseField("region"));

        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, ID, ValueType.STRING);
        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::timestamp, new ParseField("usage_timestamp"), ValueType.STRING);
        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::timestamp, new ParseField("creation_timestamp"), ValueType.STRING);
        RECORD_PARSER.declareObject(constructorArg(), USAGE_PARSER, new ParseField("usage"));
        RECORD_PARSER.declareObject(constructorArg(), SOURCE_PARSER, new ParseField("source"));
    }

    /**
     * @param now the current time, usage timestamps must lie between {@link #MAX_AGE} before and {@link #MAX_AHEAD} after it
     * @throws IllegalArgumentException if any record is invalid, often an {@link XContentParseException} with the cause
     * @throws org.elasticsearch.common.ParsingException if the body is not an array of objects
     */
    static List<UsageRecord> parse(XContentParser parser, Instant now) throws IOException {
        parser.nextToken();
        List<UsageRecord> records = parseList(parser, (p, index) -> parseRecord(p, index, now));
        if (parser.nextToken() != null) {
            throw new IllegalArgumentException("the request body must hold nothing but the array of usage records");
        }
        return records;
    }

    private static UsageRecord parseRecord(XContentParser parser, int index, Instant now) throws IOException {
        if (index == MAX_RECORDS) {
            throw new IllegalArgumentException("a request must not hold more than [" + MAX_RECORDS + "] usage records");
        }
        // the object parser would skip anything else and take the next object
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.currentToken(), parser);
        XContentLocation location = parser.getTokenLocation();
        ParsedRecord parsed;
        try {
            parsed = RECORD_PARSER.parse(parser, null);
        } catch (IllegalArgumentException e) {
            // adds the record index, missing fields are reported without
            throw new XContentParseException(location, "failed to parse usage record [" + index + "]", e);
        }
        if (parsed.usageTimestamp().isBefore(now.minus(MAX_AGE)) || parsed.usageTimestamp().isAfter(now.plus(MAX_AHEAD))) {
            throw invalid(
                index,
                "usage_timestamp",
                "must not be more than " + MAX_AGE.toDays() + " days before or " + MAX_AHEAD.toDays() + " day after [" + now + "]"
            );
        }
        UsageRecord record = new UsageRecord(parsed.usage().type(), parsed.id(), parsed.usageTimestamp(), parsed.usage().quantity());
        UsageRecord.Violation violation = record.violation();
        if (violation != null) {
            String field = switch (violation) {
                case EMPTY_ID, ID_TOO_LONG, INVALID_ID -> "id";
                case TYPE_TOO_LONG, INVALID_TYPE -> "usage.type";
            };
            throw invalid(index, field, violation.description());
        }
        return record;
    }

    /** A non-empty string, as the Usage API requires for all required strings. */
    private static String nonEmptyString(XContentParser parser) throws IOException {
        String value = parser.text();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("must not be empty");
        }
        return value;
    }

    private static Instant timestamp(XContentParser parser) throws IOException {
        return parseTimestamp(parser.text());
    }

    /** An integer of at most 64 bits and at least 0: no decimals, not even {@code 1.0}, and no strings, unlike declareLong. */
    private static long quantity(XContentParser parser) throws IOException {
        if (parser.currentToken() == XContentParser.Token.VALUE_NUMBER) {
            XContentParser.NumberType numberType = parser.numberType();
            if (numberType == XContentParser.NumberType.INT || numberType == XContentParser.NumberType.LONG) {
                long value = parser.longValue();
                if (value >= 0) {
                    return value;
                }
            }
        }
        throw new IllegalArgumentException("must be an integer of at least 0 and at most " + Long.MAX_VALUE);
    }

    /** An optional object of string values, nothing else: no numbers, booleans or nested objects. */
    private static Void stringMap(XContentParser parser) throws IOException {
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return null;
        }
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            String key = parser.currentName();
            if (parser.nextToken() != XContentParser.Token.VALUE_STRING) {
                throw new IllegalArgumentException("[" + key + "] must be a string");
            }
        }
        return null;
    }

    private static IllegalArgumentException invalid(int index, String field, String problem) {
        return new IllegalArgumentException("usage record [" + index + "]: [" + field + "] " + problem);
    }
}
