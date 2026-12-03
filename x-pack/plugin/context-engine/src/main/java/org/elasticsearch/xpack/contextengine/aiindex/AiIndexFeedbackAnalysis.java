/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * The feedback analysis settings of an AI index registry record. The fields mirror the registry mappings, which are strict,
 * so an unknown field is rejected when the request is parsed.
 */
public record AiIndexFeedbackAnalysis(
    boolean enabled,
    @Nullable String agentId,
    @Nullable Schedule schedule,
    @Nullable SignalTimeRange signalTimeRange,
    @Nullable String signalFilter,
    @Nullable List<String> allowedActions
) implements Writeable, ToXContentObject {

    public static final ParseField ENABLED_FIELD = new ParseField("enabled");
    public static final ParseField AGENT_ID_FIELD = new ParseField("agent_id");
    public static final ParseField SCHEDULE_FIELD = new ParseField("schedule");
    public static final ParseField INTERVAL_FIELD = new ParseField("interval");
    public static final ParseField SIGNAL_TIME_RANGE_FIELD = new ParseField("signal_time_range");
    public static final ParseField TYPE_FIELD = new ParseField("type");
    public static final ParseField FROM_FIELD = new ParseField("from");
    public static final ParseField SIGNAL_FILTER_FIELD = new ParseField("signal_filter");
    public static final ParseField ALLOWED_ACTIONS_FIELD = new ParseField("allowed_actions");

    public record Schedule(String interval) implements Writeable, ToXContentObject {

        static final ConstructingObjectParser<Schedule, Void> PARSER = new ConstructingObjectParser<>(
            "ai_index_feedback_analysis_schedule",
            false,
            args -> new Schedule((String) args[0])
        );

        static {
            PARSER.declareString(constructorArg(), INTERVAL_FIELD);
        }

        public Schedule(StreamInput in) throws IOException {
            this(in.readString());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(interval);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(INTERVAL_FIELD.getPreferredName(), interval);
            builder.endObject();
            return builder;
        }
    }

    public record SignalTimeRange(String type, String from) implements Writeable, ToXContentObject {

        static final ConstructingObjectParser<SignalTimeRange, Void> PARSER = new ConstructingObjectParser<>(
            "ai_index_feedback_analysis_signal_time_range",
            false,
            args -> new SignalTimeRange((String) args[0], (String) args[1])
        );

        static {
            PARSER.declareString(constructorArg(), TYPE_FIELD);
            PARSER.declareString(constructorArg(), FROM_FIELD);
        }

        public SignalTimeRange(StreamInput in) throws IOException {
            this(in.readString(), in.readString());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(type);
            out.writeString(from);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(TYPE_FIELD.getPreferredName(), type);
            builder.field(FROM_FIELD.getPreferredName(), from);
            builder.endObject();
            return builder;
        }
    }

    @SuppressWarnings("unchecked")
    static final ConstructingObjectParser<AiIndexFeedbackAnalysis, Void> PARSER = new ConstructingObjectParser<>(
        "ai_index_feedback_analysis",
        false,
        args -> new AiIndexFeedbackAnalysis(
            (boolean) args[0],
            (String) args[1],
            (Schedule) args[2],
            (SignalTimeRange) args[3],
            (String) args[4],
            (List<String>) args[5]
        )
    );

    static {
        PARSER.declareBoolean(constructorArg(), ENABLED_FIELD);
        PARSER.declareString(optionalConstructorArg(), AGENT_ID_FIELD);
        PARSER.declareObject(optionalConstructorArg(), Schedule.PARSER, SCHEDULE_FIELD);
        PARSER.declareObject(optionalConstructorArg(), SignalTimeRange.PARSER, SIGNAL_TIME_RANGE_FIELD);
        PARSER.declareString(optionalConstructorArg(), SIGNAL_FILTER_FIELD);
        PARSER.declareStringArray(optionalConstructorArg(), ALLOWED_ACTIONS_FIELD);
    }

    public AiIndexFeedbackAnalysis(StreamInput in) throws IOException {
        this(
            in.readBoolean(),
            in.readOptionalString(),
            in.readOptionalWriteable(Schedule::new),
            in.readOptionalWriteable(SignalTimeRange::new),
            in.readOptionalString(),
            in.readOptionalStringCollectionAsList()
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeBoolean(enabled);
        out.writeOptionalString(agentId);
        out.writeOptionalWriteable(schedule);
        out.writeOptionalWriteable(signalTimeRange);
        out.writeOptionalString(signalFilter);
        out.writeOptionalStringCollection(allowedActions);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(ENABLED_FIELD.getPreferredName(), enabled);
        if (agentId != null) {
            builder.field(AGENT_ID_FIELD.getPreferredName(), agentId);
        }
        if (schedule != null) {
            builder.field(SCHEDULE_FIELD.getPreferredName(), schedule);
        }
        if (signalTimeRange != null) {
            builder.field(SIGNAL_TIME_RANGE_FIELD.getPreferredName(), signalTimeRange);
        }
        if (signalFilter != null) {
            builder.field(SIGNAL_FILTER_FIELD.getPreferredName(), signalFilter);
        }
        if (allowedActions != null) {
            builder.field(ALLOWED_ACTIONS_FIELD.getPreferredName(), allowedActions);
        }
        builder.endObject();
        return builder;
    }
}
