/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ObjectParser.ValueType;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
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
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * Parses usage records in the Usage API format ({@code POST /api/v1/usage}).
 *
 * Supports a subset of the schema and rejects unknown fields.
 * Strict: any malformed or invalid record fails the whole batch.
 */
final class UsageRecordsParser {

    static final int MAX_RECORDS = 1000;

    /** {@code yyyy-MM-ddTHH:mm:ss}, an optional fraction of 1 to 9 digits, then {@code Z} or {@code ±HH:MM}; case-sensitive. */
    private static final DateTimeFormatter RFC_3339_FORMATTER = new DateTimeFormatterBuilder().appendValue(YEAR, 4)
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

    private UsageRecordsParser() {}

    /**
     * @throws IllegalArgumentException if the value is not a timestamp as the Usage API takes it: an OpenAPI
     *         {@code date-time}, then Go's RFC 3339 parsing
     */
    static Instant rfc3339Timestamp(String value) {
        try {
            return RFC_3339_FORMATTER.parse(value, Instant::from);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("must be an RFC 3339 date-time", e);
        }
    }

    private record Usage(String type, @Nullable String subType, long quantity) {}

    private record ParsedRecord(String id, Instant usageTimestamp, Usage usage) {}

    private static final ParseField ID = new ParseField("id");
    private static final ParseField METADATA = new ParseField("metadata");

    private static final ConstructingObjectParser<Usage, Void> USAGE_PARSER = new ConstructingObjectParser<>(
        "usage",
        args -> new Usage((String) args[0], (String) args[1], (long) args[2])
    );

    // Nothing of the source is stored: the store stamps the cluster's own UUID as instance group id.
    private static final ConstructingObjectParser<Object, Void> SOURCE_PARSER = new ConstructingObjectParser<>("source", args -> args);

    private static final ConstructingObjectParser<ParsedRecord, Void> RECORD_PARSER = new ConstructingObjectParser<>(
        "usage_record",
        args -> new ParsedRecord((String) args[0], (Instant) args[1], (Usage) args[3])
    );

    static {
        USAGE_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, new ParseField("type"), ValueType.STRING);
        USAGE_PARSER.declareField(
            optionalConstructorArg(),
            UsageRecordsParser::nonEmptyString,
            new ParseField("sub_type"),
            ValueType.STRING
        );
        USAGE_PARSER.declareField(constructorArg(), UsageRecordsParser::quantity, new ParseField("quantity"), ValueType.LONG);
        USAGE_PARSER.declareField((usage, ignored) -> {}, UsageRecordsParser::stringMap, METADATA, ValueType.OBJECT);

        SOURCE_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, ID, ValueType.STRING);
        SOURCE_PARSER.declareField(
            constructorArg(),
            UsageRecordsParser::nonEmptyString,
            new ParseField("instance_group_id"),
            ValueType.STRING
        );
        SOURCE_PARSER.declareField((source, ignored) -> {}, UsageRecordsParser::stringMap, METADATA, ValueType.OBJECT);
        SOURCE_PARSER.declareString((source, ignored) -> {}, new ParseField("account"));
        SOURCE_PARSER.declareString((source, ignored) -> {}, new ParseField("provider"));
        SOURCE_PARSER.declareString((source, ignored) -> {}, new ParseField("region"));

        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::nonEmptyString, ID, ValueType.STRING);
        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::timestamp, new ParseField("usage_timestamp"), ValueType.STRING);
        RECORD_PARSER.declareField(constructorArg(), UsageRecordsParser::timestamp, new ParseField("creation_timestamp"), ValueType.STRING);
        RECORD_PARSER.declareObject(constructorArg(), USAGE_PARSER, new ParseField("usage"));
        RECORD_PARSER.declareObject(constructorArg(), SOURCE_PARSER, new ParseField("source"));
    }

    @FunctionalInterface
    interface RecordValidator<T> {
        /**
         * @param subType the usage sub-type, or {@code null} if absent
         * @return record of type {@code T}
         * @throws IllegalArgumentException if record is invalid
         */
        T validate(int index, String id, Instant usageTimestamp, String usageType, @Nullable String subType, long quantity);
    }

    static <T> List<T> parse(XContentParser parser, RecordValidator<T> validator) throws IOException {
        parser.nextToken();
        List<T> records = parseList(parser, (p, index) -> parseRecord(p, validator, index));
        if (parser.nextToken() != null) {
            throw new IllegalArgumentException("unexpected token [" + parser.currentToken().name() + "]");
        }
        return records;
    }

    private static <T> T parseRecord(XContentParser parser, RecordValidator<T> validator, int index) throws IOException {
        if (index == MAX_RECORDS) {
            throw new IllegalArgumentException("a request must not hold more than [" + MAX_RECORDS + "] usage records");
        }
        // the object parser would skip anything else and take the next object
        ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.currentToken(), parser);
        ParsedRecord parsed = RECORD_PARSER.parse(parser, null);
        return validator.validate(index, parsed.id, parsed.usageTimestamp, parsed.usage.type, parsed.usage.subType, parsed.usage.quantity);
    }

    private static String nonEmptyString(XContentParser parser) throws IOException {
        String value = parser.text();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("must not be empty");
        }
        return value;
    }

    private static Instant timestamp(XContentParser parser) throws IOException {
        return rfc3339Timestamp(parser.text());
    }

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

    private static Void stringMap(XContentParser parser) throws IOException {
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            String key = parser.currentName();
            if (parser.nextToken() != XContentParser.Token.VALUE_STRING) {
                throw new IllegalArgumentException("[" + key + "] must be a string");
            }
        }
        return null;
    }
}
