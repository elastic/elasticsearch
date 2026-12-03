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
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.IDS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Reads the latest revision of each named session memory of an AI index, across all users of a space, in the order given.
 */
public class GetMemoriesAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/mget";
    public static final ActionType<MemoryListResponse> INSTANCE = new ActionType<>(NAME);

    public static final int MAX_IDS = 200;

    static final ParseField AI_INDEX_ID = new ParseField("ai_index_id");

    private GetMemoriesAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String aiIndexId;
        private final List<String> ids;

        public Request(String space, String aiIndexId, List<String> ids) {
            this.space = space;
            this.aiIndexId = aiIndexId;
            this.ids = ids;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.aiIndexId = in.readString();
            this.ids = in.readStringCollectionAsList();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(aiIndexId);
            out.writeStringCollection(ids);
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
            if (ids.isEmpty()) {
                validationException = addValidationError("[ids] must name at least one memory", validationException);
            } else if (ids.stream().anyMatch(SessionMemoryFields::isBlank)) {
                validationException = addValidationError("[ids] must not contain a blank id", validationException);
            } else if (uniqueIds().size() > MAX_IDS) {
                validationException = addValidationError("[ids] must not name more than " + MAX_IDS + " memories", validationException);
            }
            return validationException;
        }

        public String space() {
            return space;
        }

        public String aiIndexId() {
            return aiIndexId;
        }

        public List<String> ids() {
            return ids;
        }

        /** The requested ids without duplicates, in request order. */
        public List<String> uniqueIds() {
            return List.copyOf(new LinkedHashSet<>(ids));
        }

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<Request, Void> PARSER = new ConstructingObjectParser<>(
            "context_engine_get_memories_request",
            false,
            p -> new Request((String) p[0], (String) p[1], (List<String>) p[2])
        );

        static {
            PARSER.declareString(constructorArg(), SPACE);
            PARSER.declareString(constructorArg(), AI_INDEX_ID);
            PARSER.declareStringArray(constructorArg(), IDS);
        }

        public static Request parse(XContentParser parser) {
            return PARSER.apply(parser, null);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request that = (Request) o;
            return Objects.equals(space, that.space) && Objects.equals(aiIndexId, that.aiIndexId) && Objects.equals(ids, that.ids);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, aiIndexId, ids);
        }
    }
}
