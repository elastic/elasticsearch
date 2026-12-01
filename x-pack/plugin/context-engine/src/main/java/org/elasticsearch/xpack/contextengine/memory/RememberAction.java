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
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.AI_INDEX_IDS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ATTRIBUTES;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.CONTENT;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.RESULT;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Stores a session memory, or revises one when the request names the id of an existing memory.
 */
public class RememberAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/remember";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    private RememberAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String userId;
        private final String sessionId;
        @Nullable
        private final String id;
        private final List<String> aiIndexIds;
        private final String content;
        private final Map<String, String> attributes;
        private RefreshPolicy refreshPolicy = RefreshPolicy.NONE;

        public Request(
            String space,
            String userId,
            String sessionId,
            @Nullable String id,
            @Nullable List<String> aiIndexIds,
            String content,
            @Nullable Map<String, String> attributes
        ) {
            this.space = space;
            this.userId = userId;
            this.sessionId = sessionId;
            this.id = id;
            this.aiIndexIds = aiIndexIds == null ? List.of() : aiIndexIds;
            this.content = content;
            this.attributes = attributes == null ? Map.of() : attributes;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.userId = in.readString();
            this.sessionId = in.readString();
            this.id = in.readOptionalString();
            this.aiIndexIds = in.readStringCollectionAsList();
            this.content = in.readString();
            this.attributes = in.readMap(StreamInput::readString);
            this.refreshPolicy = RefreshPolicy.readFrom(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(userId);
            out.writeString(sessionId);
            out.writeOptionalString(id);
            out.writeStringCollection(aiIndexIds);
            out.writeString(content);
            out.writeMap(attributes, StreamOutput::writeString);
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
            if (id != null && isBlank(id)) {
                validationException = addValidationError("[id] must not be blank", validationException);
            }
            if (isBlank(content)) {
                validationException = addValidationError("[content] must not be blank", validationException);
            }
            return validationException;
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

        @Nullable
        public String id() {
            return id;
        }

        public List<String> aiIndexIds() {
            return aiIndexIds;
        }

        public String content() {
            return content;
        }

        public Map<String, String> attributes() {
            return attributes;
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
            "context_engine_remember_request",
            false,
            p -> new Request(
                (String) p[0],
                (String) p[1],
                (String) p[2],
                (String) p[3],
                (List<String>) p[4],
                (String) p[5],
                (Map<String, String>) p[6]
            )
        );

        static {
            PARSER.declareString(constructorArg(), SPACE);
            PARSER.declareString(constructorArg(), USER_ID);
            PARSER.declareString(constructorArg(), SESSION_ID);
            PARSER.declareString(optionalConstructorArg(), ID);
            PARSER.declareStringArray(optionalConstructorArg(), AI_INDEX_IDS);
            PARSER.declareString(constructorArg(), CONTENT);
            PARSER.declareObject(optionalConstructorArg(), (p, c) -> p.mapStrings(), ATTRIBUTES);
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
                && Objects.equals(id, that.id)
                && Objects.equals(aiIndexIds, that.aiIndexIds)
                && Objects.equals(content, that.content)
                && Objects.equals(attributes, that.attributes)
                && refreshPolicy == that.refreshPolicy;
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, userId, sessionId, id, aiIndexIds, content, attributes, refreshPolicy);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        private final String id;
        private final String result;

        public Response(String id, String result) {
            this.id = id;
            this.result = result;
        }

        public Response(StreamInput in) throws IOException {
            this.id = in.readString();
            this.result = in.readString();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(id);
            out.writeString(result);
        }

        public String id() {
            return id;
        }

        public String result() {
            return result;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(ID.getPreferredName(), id);
            builder.field(RESULT.getPreferredName(), result);
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response that = (Response) o;
            return Objects.equals(id, that.id) && Objects.equals(result, that.result);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, result);
        }
    }
}
