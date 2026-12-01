/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * The part of an AI index registry record that the caller supplies, which is also the body of a put request.
 * {@code dreaming} is stored and returned as it was sent because the registry does not index it.
 */
public record AiIndexProperties(
    @Nullable String description,
    boolean managed,
    @Nullable Boolean memoryEnabled,
    AiIndexReference dest,
    List<AiIndexReference> automations,
    List<AiIndexReference> sources,
    List<AiIndexReference> traces,
    @Nullable AiIndexFeedbackAnalysis feedbackAnalysis,
    @Nullable Map<String, Object> dreaming
) implements Writeable, ToXContentFragment {

    public static final ParseField DESCRIPTION_FIELD = new ParseField("description");
    public static final ParseField MANAGED_FIELD = new ParseField("managed");
    public static final ParseField MEMORY_ENABLED_FIELD = new ParseField("memory_enabled");
    public static final ParseField DEST_FIELD = new ParseField("dest");
    public static final ParseField AUTOMATIONS_FIELD = new ParseField("automations");
    public static final ParseField SOURCES_FIELD = new ParseField("sources");
    public static final ParseField TRACES_FIELD = new ParseField("traces");
    public static final ParseField FEEDBACK_ANALYSIS_FIELD = new ParseField("feedback_analysis");
    public static final ParseField DREAMING_FIELD = new ParseField("dreaming");

    /** The number of constructor arguments that {@link #declareFields} adds to a parser. */
    static final int FIELD_COUNT = 9;

    private static final ConstructingObjectParser<AiIndexProperties, Void> PARSER = new ConstructingObjectParser<>(
        "ai_index_properties",
        false,
        AiIndexProperties::fromParserArgs
    );

    static {
        declareFields(PARSER);
    }

    /**
     * Declares the property fields as the first {@link #FIELD_COUNT} constructor arguments of a parser, so that the request
     * body and the stored record are parsed the same way.
     */
    static <T> void declareFields(ConstructingObjectParser<T, Void> parser) {
        parser.declareString(optionalConstructorArg(), DESCRIPTION_FIELD);
        parser.declareBoolean(constructorArg(), MANAGED_FIELD);
        parser.declareBoolean(optionalConstructorArg(), MEMORY_ENABLED_FIELD);
        parser.declareObject(constructorArg(), AiIndexReference.PARSER, DEST_FIELD);
        parser.declareObjectArray(constructorArg(), AiIndexReference.PARSER, AUTOMATIONS_FIELD);
        parser.declareObjectArray(constructorArg(), AiIndexReference.PARSER, SOURCES_FIELD);
        parser.declareObjectArray(constructorArg(), AiIndexReference.PARSER, TRACES_FIELD);
        parser.declareObject(optionalConstructorArg(), AiIndexFeedbackAnalysis.PARSER, FEEDBACK_ANALYSIS_FIELD);
        parser.declareObject(optionalConstructorArg(), (p, c) -> p.map(), DREAMING_FIELD);
    }

    @SuppressWarnings("unchecked")
    static AiIndexProperties fromParserArgs(Object[] args) {
        return new AiIndexProperties(
            (String) args[0],
            (boolean) args[1],
            (Boolean) args[2],
            (AiIndexReference) args[3],
            (List<AiIndexReference>) args[4],
            (List<AiIndexReference>) args[5],
            (List<AiIndexReference>) args[6],
            (AiIndexFeedbackAnalysis) args[7],
            (Map<String, Object>) args[8]
        );
    }

    public static AiIndexProperties fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    public AiIndexProperties(StreamInput in) throws IOException {
        this(
            in.readOptionalString(),
            in.readBoolean(),
            in.readOptionalBoolean(),
            new AiIndexReference(in),
            in.readCollectionAsList(AiIndexReference::new),
            in.readCollectionAsList(AiIndexReference::new),
            in.readCollectionAsList(AiIndexReference::new),
            in.readOptionalWriteable(AiIndexFeedbackAnalysis::new),
            in.readGenericMap()
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(description);
        out.writeBoolean(managed);
        out.writeOptionalBoolean(memoryEnabled);
        dest.writeTo(out);
        out.writeCollection(automations);
        out.writeCollection(sources);
        out.writeCollection(traces);
        out.writeOptionalWriteable(feedbackAnalysis);
        out.writeGenericMap(dreaming);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (description != null) {
            builder.field(DESCRIPTION_FIELD.getPreferredName(), description);
        }
        builder.field(MANAGED_FIELD.getPreferredName(), managed);
        if (memoryEnabled != null) {
            builder.field(MEMORY_ENABLED_FIELD.getPreferredName(), memoryEnabled);
        }
        builder.field(DEST_FIELD.getPreferredName(), dest);
        builder.xContentList(AUTOMATIONS_FIELD.getPreferredName(), automations);
        builder.xContentList(SOURCES_FIELD.getPreferredName(), sources);
        builder.xContentList(TRACES_FIELD.getPreferredName(), traces);
        if (feedbackAnalysis != null) {
            builder.field(FEEDBACK_ANALYSIS_FIELD.getPreferredName(), feedbackAnalysis);
        }
        if (dreaming != null) {
            builder.field(DREAMING_FIELD.getPreferredName(), dreaming);
        }
        return builder;
    }

    /**
     * Checks that the properties are well formed. Whether the values make sense, such as the destination naming an existing
     * index, is for Kibana to decide.
     */
    public ActionRequestValidationException validate(ActionRequestValidationException validationException) {
        validationException = dest.validate(DEST_FIELD.getPreferredName(), validationException);
        validationException = validate(AUTOMATIONS_FIELD, automations, validationException);
        validationException = validate(SOURCES_FIELD, sources, validationException);
        validationException = validate(TRACES_FIELD, traces, validationException);
        return validationException;
    }

    private static ActionRequestValidationException validate(
        ParseField field,
        List<AiIndexReference> references,
        ActionRequestValidationException validationException
    ) {
        for (AiIndexReference reference : references) {
            validationException = reference.validate(field.getPreferredName(), validationException);
        }
        return validationException;
    }
}
