/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Returns the stored session events of one turn across all users of a space, without resent duplicates, in the order the agent created
 * them.
 */
public class GetTurnAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/turn";
    public static final ActionType<MemoryListResponse> INSTANCE = new ActionType<>(NAME);

    public static final int DEFAULT_SIZE = 1000;
    public static final int MAX_SIZE = 10_000;

    private GetTurnAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String aiIndexId;
        private final String sessionId;
        private final String turnId;
        private final int size;

        public Request(String space, String aiIndexId, String sessionId, String turnId, int size) {
            this.space = space;
            this.aiIndexId = aiIndexId;
            this.sessionId = sessionId;
            this.turnId = turnId;
            this.size = size;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.aiIndexId = in.readString();
            this.sessionId = in.readString();
            this.turnId = in.readString();
            this.size = in.readVInt();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(aiIndexId);
            out.writeString(sessionId);
            out.writeString(turnId);
            out.writeVInt(size);
        }

        @Override
        public ActionRequestValidationException validate() {
            ActionRequestValidationException validationException = null;
            if (isBlank(space)) {
                validationException = addValidationError("[space] must not be blank", validationException);
            }
            if (isBlank(aiIndexId)) {
                validationException = addValidationError("[ai_index_id] must not be blank", validationException);
            }
            if (isBlank(sessionId)) {
                validationException = addValidationError("[session_id] must not be blank", validationException);
            }
            if (isBlank(turnId)) {
                validationException = addValidationError("[turn_id] must not be blank", validationException);
            }
            if (size < 1 || size > MAX_SIZE) {
                validationException = addValidationError("[size] must be between 1 and " + MAX_SIZE, validationException);
            }
            return validationException;
        }

        public String space() {
            return space;
        }

        public String aiIndexId() {
            return aiIndexId;
        }

        public String sessionId() {
            return sessionId;
        }

        public String turnId() {
            return turnId;
        }

        public int size() {
            return size;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request that = (Request) o;
            return size == that.size
                && Objects.equals(space, that.space)
                && Objects.equals(aiIndexId, that.aiIndexId)
                && Objects.equals(sessionId, that.sessionId)
                && Objects.equals(turnId, that.turnId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, aiIndexId, sessionId, turnId, size);
        }
    }
}
