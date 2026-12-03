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
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isDate;

/**
 * Lists where the session events of an AI index that were saved in a time window sit, oldest first, across all users of a space.
 */
public class ListEventsAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/events";
    public static final ActionType<MemoryListResponse> INSTANCE = new ActionType<>(NAME);

    public static final int DEFAULT_SIZE = 500;
    public static final int MAX_SIZE = 10_000;

    private ListEventsAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String aiIndexId;
        private final String since;
        private final String until;
        @Nullable
        private final String afterSessionId;
        @Nullable
        private final String afterEventId;
        private final int size;

        public Request(
            String space,
            String aiIndexId,
            String since,
            String until,
            @Nullable String afterSessionId,
            @Nullable String afterEventId,
            int size
        ) {
            this.space = space;
            this.aiIndexId = aiIndexId;
            this.since = since;
            this.until = until;
            this.afterSessionId = afterSessionId;
            this.afterEventId = afterEventId;
            this.size = size;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.aiIndexId = in.readString();
            this.since = in.readString();
            this.until = in.readString();
            this.afterSessionId = in.readOptionalString();
            this.afterEventId = in.readOptionalString();
            this.size = in.readVInt();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(aiIndexId);
            out.writeString(since);
            out.writeString(until);
            out.writeOptionalString(afterSessionId);
            out.writeOptionalString(afterEventId);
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
            if (isDate(since) == false) {
                validationException = addValidationError("[since] must be an ISO 8601 date", validationException);
            }
            if (isDate(until) == false) {
                validationException = addValidationError("[until] must be an ISO 8601 date", validationException);
            }
            if ((afterSessionId == null) != (afterEventId == null)) {
                validationException = addValidationError(
                    "[after_session_id] and [after_event_id] must be set together",
                    validationException
                );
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

        public String since() {
            return since;
        }

        public String until() {
            return until;
        }

        @Nullable
        public String afterSessionId() {
            return afterSessionId;
        }

        @Nullable
        public String afterEventId() {
            return afterEventId;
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
                && Objects.equals(since, that.since)
                && Objects.equals(until, that.until)
                && Objects.equals(afterSessionId, that.afterSessionId)
                && Objects.equals(afterEventId, that.afterEventId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, aiIndexId, since, until, afterSessionId, afterEventId, size);
        }
    }
}
