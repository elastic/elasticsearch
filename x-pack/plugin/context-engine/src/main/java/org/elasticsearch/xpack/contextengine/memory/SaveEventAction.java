/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_IDS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.EVENTS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.RESULTS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Stores the events of an agent session, one document per event, and reports one result per event in request order.
 */
public class SaveEventAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/save_event";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    public static final int MAX_EVENTS = 1000;

    public static final String EVENT_ID = "id";
    public static final String EVENT_TURN_ID = "turn_id";
    public static final String EVENT_AT = "event_at";
    public static final String EVENT_SEQ = "seq";
    public static final String EVENT_TYPE = "type";
    public static final String EVENT_CONTENT = "content";
    public static final String EVENT_TOOL_CALLS = "tool_calls";
    public static final String EVENT_TOOL_CALL_ID = "tool_call_id";
    public static final String EVENT_TOOL_NAME = "tool_name";
    public static final String EVENT_STATUS = "status";
    public static final String TOOL_CALL_NAME = "name";

    public static final String TYPE_USER = "user";
    public static final String TYPE_ASSISTANT = "assistant";
    public static final String TYPE_REASONING = "reasoning";
    public static final String TYPE_TOOL = "tool";
    public static final String TYPE_META = "meta";

    private static final Set<String> TOOL_STATUSES = Set.of("successful", "failed");

    private SaveEventAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String userId;
        private final String sessionId;
        private final List<String> aiIndexIds;
        // Each event is kept as it was sent, so fields beyond the documented ones are stored in the raw event.
        private final List<Map<String, Object>> events;
        private RefreshPolicy refreshPolicy = RefreshPolicy.NONE;

        public Request(String space, String userId, String sessionId, @Nullable List<String> aiIndexIds, List<Map<String, Object>> events) {
            this.space = space;
            this.userId = userId;
            this.sessionId = sessionId;
            this.aiIndexIds = aiIndexIds == null ? List.of() : aiIndexIds;
            this.events = events;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.userId = in.readString();
            this.sessionId = in.readString();
            this.aiIndexIds = in.readStringCollectionAsList();
            this.events = in.readCollectionAsList(StreamInput::readGenericMap);
            this.refreshPolicy = RefreshPolicy.readFrom(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(userId);
            out.writeString(sessionId);
            out.writeStringCollection(aiIndexIds);
            out.writeCollection(events, StreamOutput::writeGenericMap);
            refreshPolicy.writeTo(out);
        }

        @Override
        public ActionRequestValidationException validate() {
            ActionRequestValidationException validationException = null;
            if (isBlank(space)) {
                validationException = addValidationError("[space] must not be blank", validationException);
            }
            if (isBlank(userId)) {
                validationException = addValidationError("[user_id] must not be blank", validationException);
            }
            if (isBlank(sessionId)) {
                validationException = addValidationError("[session_id] must not be blank", validationException);
            }
            if (events.isEmpty()) {
                validationException = addValidationError("[events] must have at least one event", validationException);
            } else if (events.size() > MAX_EVENTS) {
                validationException = addValidationError("[events] must not have more than " + MAX_EVENTS + " events", validationException);
            } else {
                for (int i = 0; i < events.size(); i++) {
                    validationException = validateEvent("[events][" + i + "]", events.get(i), validationException);
                }
            }
            return validationException;
        }

        private static ActionRequestValidationException validateEvent(
            String path,
            Map<String, Object> event,
            ActionRequestValidationException e
        ) {
            e = requireText(path, event, EVENT_ID, e);
            e = requireText(path, event, EVENT_TURN_ID, e);
            if (event.get(EVENT_AT) instanceof String eventAt) {
                try {
                    DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis(eventAt);
                } catch (Exception ex) {
                    e = addValidationError(path + "[event_at] must be an ISO 8601 date", e);
                }
            } else {
                e = addValidationError(path + "[event_at] must be an ISO 8601 date", e);
            }
            Object seq = event.get(EVENT_SEQ);
            if (seq != null && ((seq instanceof Integer || seq instanceof Long) && ((Number) seq).longValue() >= 0) == false) {
                e = addValidationError(path + "[seq] must be a non-negative integer", e);
            }
            if (event.get(EVENT_TYPE) instanceof String type) {
                switch (type) {
                    case TYPE_USER -> {
                        if (event.get(EVENT_CONTENT) instanceof String == false) {
                            e = addValidationError(path + "[content] must be a string", e);
                        }
                    }
                    case TYPE_ASSISTANT -> {
                        e = optionalString(path, event, EVENT_CONTENT, e);
                        e = validateToolCalls(path, event.get(EVENT_TOOL_CALLS), e);
                    }
                    case TYPE_REASONING -> e = optionalString(path, event, EVENT_CONTENT, e);
                    case TYPE_TOOL -> {
                        e = requireText(path, event, EVENT_TOOL_CALL_ID, e);
                        e = requireText(path, event, EVENT_TOOL_NAME, e);
                        Object status = event.get(EVENT_STATUS);
                        if (status != null && TOOL_STATUSES.contains(status) == false) {
                            e = addValidationError(path + "[status] must be one of [successful, failed] or null", e);
                        }
                    }
                    case TYPE_META -> {
                    }
                    default -> e = addValidationError(
                        path + "[type] must be one of [user, assistant, reasoning, tool, meta] but was [" + type + "]",
                        e
                    );
                }
            } else {
                e = addValidationError(path + "[type] must be one of [user, assistant, reasoning, tool, meta]", e);
            }
            return e;
        }

        private static ActionRequestValidationException validateToolCalls(
            String path,
            Object toolCalls,
            ActionRequestValidationException e
        ) {
            if (toolCalls == null) {
                return e;
            }
            if (toolCalls instanceof List<?> calls) {
                for (int i = 0; i < calls.size(); i++) {
                    String callPath = path + "[tool_calls][" + i + "]";
                    if (calls.get(i) instanceof Map<?, ?> call) {
                        if ((call.get(EVENT_ID) instanceof String id && isBlank(id) == false) == false) {
                            e = addValidationError(callPath + "[id] must not be blank", e);
                        }
                        if ((call.get(TOOL_CALL_NAME) instanceof String name && isBlank(name) == false) == false) {
                            e = addValidationError(callPath + "[name] must not be blank", e);
                        }
                    } else {
                        e = addValidationError(callPath + " must be an object", e);
                    }
                }
                return e;
            }
            return addValidationError(path + "[tool_calls] must be an array", e);
        }

        private static ActionRequestValidationException requireText(
            String path,
            Map<String, Object> event,
            String field,
            ActionRequestValidationException e
        ) {
            if (event.get(field) instanceof String value && isBlank(value) == false) {
                return e;
            }
            return addValidationError(path + "[" + field + "] must not be blank", e);
        }

        private static ActionRequestValidationException optionalString(
            String path,
            Map<String, Object> event,
            String field,
            ActionRequestValidationException e
        ) {
            Object value = event.get(field);
            return value == null || value instanceof String ? e : addValidationError(path + "[" + field + "] must be a string", e);
        }

        public String space() {
            return space;
        }

        public String userId() {
            return userId;
        }

        public String sessionId() {
            return sessionId;
        }

        public List<String> aiIndexIds() {
            return aiIndexIds;
        }

        public List<Map<String, Object>> events() {
            return events;
        }

        public RefreshPolicy refreshPolicy() {
            return refreshPolicy;
        }

        public Request refreshPolicy(RefreshPolicy refreshPolicy) {
            this.refreshPolicy = refreshPolicy;
            return this;
        }

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<Request, Void> PARSER = new ConstructingObjectParser<>(
            "context_engine_save_event_request",
            false,
            p -> new Request((String) p[0], (String) p[1], (String) p[2], (List<String>) p[3], (List<Map<String, Object>>) p[4])
        );

        static {
            PARSER.declareString(constructorArg(), SPACE);
            PARSER.declareString(constructorArg(), USER_ID);
            PARSER.declareString(constructorArg(), SESSION_ID);
            PARSER.declareStringArray(optionalConstructorArg(), AI_INDEX_IDS);
            PARSER.declareObjectArray(constructorArg(), (p, c) -> p.map(), EVENTS);
        }

        public static Request parse(XContentParser parser) {
            return PARSER.apply(parser, null);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request that = (Request) o;
            return Objects.equals(space, that.space)
                && Objects.equals(userId, that.userId)
                && Objects.equals(sessionId, that.sessionId)
                && Objects.equals(aiIndexIds, that.aiIndexIds)
                && Objects.equals(events, that.events)
                && refreshPolicy == that.refreshPolicy;
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, userId, sessionId, aiIndexIds, events, refreshPolicy);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        private final List<MemoryItemResult> results;

        public Response(List<MemoryItemResult> results) {
            this.results = results;
        }

        public Response(StreamInput in) throws IOException {
            this.results = in.readCollectionAsList(MemoryItemResult::new);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(results);
        }

        public List<MemoryItemResult> results() {
            return results;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.xContentList(RESULTS.getPreferredName(), results);
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            return Objects.equals(results, ((Response) o).results);
        }

        @Override
        public int hashCode() {
            return Objects.hash(results);
        }
    }
}
