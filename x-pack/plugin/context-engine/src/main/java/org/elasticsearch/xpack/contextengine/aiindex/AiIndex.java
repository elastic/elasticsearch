/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.time.Instant;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/**
 * A record in the AI index registry. An {@code id} is unique within a {@code space}. Elasticsearch sets both dates.
 */
public record AiIndex(String id, String space, AiIndexProperties properties, Instant dateCreated, Instant dateModified)
    implements
        Writeable,
        ToXContentObject {

    public static final ParseField ID_FIELD = new ParseField("id");
    public static final ParseField SPACE_FIELD = new ParseField("space");
    public static final ParseField DATE_CREATED_FIELD = new ParseField("date_created");
    public static final ParseField DATE_MODIFIED_FIELD = new ParseField("date_modified");

    /** Separates the space from the id in a document id, so it cannot appear in a space. */
    static final char DOC_ID_SEPARATOR = ':';

    private static final DateFormatter DATE_FORMATTER = DateFormatter.forPattern("strict_date_time");

    private static final ConstructingObjectParser<AiIndex, Void> PARSER = new ConstructingObjectParser<>(
        "ai_index",
        true,
        args -> new AiIndex(
            (String) args[AiIndexProperties.FIELD_COUNT],
            (String) args[AiIndexProperties.FIELD_COUNT + 1],
            AiIndexProperties.fromParserArgs(args),
            parseDate((String) args[AiIndexProperties.FIELD_COUNT + 2]),
            parseDate((String) args[AiIndexProperties.FIELD_COUNT + 3])
        )
    );

    static {
        AiIndexProperties.declareFields(PARSER);
        PARSER.declareString(constructorArg(), ID_FIELD);
        PARSER.declareString(constructorArg(), SPACE_FIELD);
        PARSER.declareString(constructorArg(), DATE_CREATED_FIELD);
        PARSER.declareString(constructorArg(), DATE_MODIFIED_FIELD);
    }

    public static AiIndex fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    public AiIndex(StreamInput in) throws IOException {
        this(in.readString(), in.readString(), new AiIndexProperties(in), in.readInstant(), in.readInstant());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(id);
        out.writeString(space);
        properties.writeTo(out);
        out.writeInstant(dateCreated);
        out.writeInstant(dateModified);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(ID_FIELD.getPreferredName(), id);
        builder.field(SPACE_FIELD.getPreferredName(), space);
        properties.toXContent(builder, params);
        builder.field(DATE_CREATED_FIELD.getPreferredName(), formatDate(dateCreated));
        builder.field(DATE_MODIFIED_FIELD.getPreferredName(), formatDate(dateModified));
        builder.endObject();
        return builder;
    }

    /** The id of the document that holds the record for {@code id} in {@code space}. */
    public static String docId(String id, String space) {
        return space + DOC_ID_SEPARATOR + id;
    }

    /** Checks the identity that every registry request carries. */
    public static ActionRequestValidationException validateIdentity(
        String id,
        String space,
        ActionRequestValidationException validationException
    ) {
        if (Strings.isNullOrEmpty(id)) {
            validationException = addValidationError("[id] cannot be empty", validationException);
        }
        return validateSpace(space, validationException);
    }

    public static ActionRequestValidationException validateSpace(String space, ActionRequestValidationException validationException) {
        if (Strings.isNullOrEmpty(space)) {
            validationException = addValidationError("[space] is required", validationException);
        } else if (space.indexOf(DOC_ID_SEPARATOR) >= 0) {
            validationException = addValidationError("[space] cannot contain [" + DOC_ID_SEPARATOR + "]", validationException);
        }
        return validationException;
    }

    private static Instant parseDate(String date) {
        return Instant.ofEpochMilli(DATE_FORMATTER.parseMillis(date));
    }

    private static String formatDate(Instant date) {
        return DATE_FORMATTER.formatMillis(date.toEpochMilli());
    }
}
