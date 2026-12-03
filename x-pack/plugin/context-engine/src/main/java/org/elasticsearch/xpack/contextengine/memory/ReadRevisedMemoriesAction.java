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
 * Reads the session memories of an AI index that were remembered or revised since a time, oldest first, across all users of a space.
 */
public class ReadRevisedMemoriesAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/revised";
    public static final ActionType<MemoryListResponse> INSTANCE = new ActionType<>(NAME);

    public static final int DEFAULT_SIZE = 500;
    public static final int MAX_SIZE = 1000;

    private ReadRevisedMemoriesAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String aiIndexId;
        private final String since;
        @Nullable
        private final String after;
        private final int size;

        public Request(String space, String aiIndexId, String since, @Nullable String after, int size) {
            this.space = space;
            this.aiIndexId = aiIndexId;
            this.since = since;
            this.after = after;
            this.size = size;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.aiIndexId = in.readString();
            this.since = in.readString();
            this.after = in.readOptionalString();
            this.size = in.readVInt();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(aiIndexId);
            out.writeString(since);
            out.writeOptionalString(after);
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
            if (after != null && isBlank(after)) {
                validationException = addValidationError("[after] must not be blank", validationException);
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

        @Nullable
        public String after() {
            return after;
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
                && Objects.equals(after, that.after);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, aiIndexId, since, after, size);
        }
    }
}
