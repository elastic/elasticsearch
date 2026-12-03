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
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/**
 * A typed pointer held by an AI index registry record: its destination, or one of its automations, sources or traces.
 * Elasticsearch only checks that both parts are present. Kibana decides which types are allowed and what a value must name.
 */
public record AiIndexReference(String type, String value) implements Writeable, ToXContentObject {

    public static final ParseField TYPE_FIELD = new ParseField("type");
    public static final ParseField VALUE_FIELD = new ParseField("value");

    static final ConstructingObjectParser<AiIndexReference, Void> PARSER = new ConstructingObjectParser<>(
        "ai_index_reference",
        false,
        args -> new AiIndexReference((String) args[0], (String) args[1])
    );

    static {
        PARSER.declareString(constructorArg(), TYPE_FIELD);
        PARSER.declareString(constructorArg(), VALUE_FIELD);
    }

    public AiIndexReference(StreamInput in) throws IOException {
        this(in.readString(), in.readString());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(type);
        out.writeString(value);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(TYPE_FIELD.getPreferredName(), type);
        builder.field(VALUE_FIELD.getPreferredName(), value);
        builder.endObject();
        return builder;
    }

    ActionRequestValidationException validate(String field, ActionRequestValidationException validationException) {
        if (Strings.isNullOrEmpty(type)) {
            validationException = addValidationError("[" + field + ".type] cannot be empty", validationException);
        }
        if (Strings.isNullOrEmpty(value)) {
            validationException = addValidationError("[" + field + ".value] cannot be empty", validationException);
        }
        return validationException;
    }
}
