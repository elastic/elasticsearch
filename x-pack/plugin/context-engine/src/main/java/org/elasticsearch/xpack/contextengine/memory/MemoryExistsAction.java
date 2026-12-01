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
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Tells whether a user saved a session memory for an AI index in a space. A forgotten memory still counts, and so does a memory whose
 * latest revision no longer lists the AI index.
 */
public class MemoryExistsAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/exists";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    private MemoryExistsAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String userId;
        private final String aiIndexId;

        public Request(String space, String userId, String aiIndexId) {
            this.space = space;
            this.userId = userId;
            this.aiIndexId = aiIndexId;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.userId = in.readString();
            this.aiIndexId = in.readString();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(userId);
            out.writeString(aiIndexId);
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
            if (isBlank(aiIndexId)) {
                validationException = addValidationError("[ai_index_id] must not be blank", validationException);
            }
            return validationException;
        }

        public String space() {
            return space;
        }

        public String userId() {
            return userId;
        }

        public String aiIndexId() {
            return aiIndexId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request that = (Request) o;
            return Objects.equals(space, that.space) && Objects.equals(userId, that.userId) && Objects.equals(aiIndexId, that.aiIndexId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, userId, aiIndexId);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        private final boolean exists;

        public Response(boolean exists) {
            this.exists = exists;
        }

        public Response(StreamInput in) throws IOException {
            this.exists = in.readBoolean();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeBoolean(exists);
        }

        public boolean exists() {
            return exists;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field("exists", exists);
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            return exists == ((Response) o).exists;
        }

        @Override
        public int hashCode() {
            return Objects.hash(exists);
        }
    }
}
