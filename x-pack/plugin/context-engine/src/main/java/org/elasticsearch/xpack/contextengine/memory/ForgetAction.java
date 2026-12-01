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
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.IDS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.RESULTS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Forgets session memories by writing a tombstone for each, and reports one result per unique id in request order.
 */
public class ForgetAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/memory/forget";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    public static final int MAX_IDS = 100;

    private ForgetAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String userId;
        private final List<String> ids;
        private RefreshPolicy refreshPolicy = RefreshPolicy.NONE;

        public Request(String space, String userId, List<String> ids) {
            this.space = space;
            this.userId = userId;
            this.ids = ids;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.userId = in.readString();
            this.ids = in.readStringCollectionAsList();
            this.refreshPolicy = RefreshPolicy.readFrom(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(userId);
            out.writeStringCollection(ids);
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

        public String userId() {
            return userId;
        }

        public List<String> ids() {
            return ids;
        }

        /** The requested ids without duplicates, in request order. */
        public List<String> uniqueIds() {
            return List.copyOf(new LinkedHashSet<>(ids));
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
            "context_engine_forget_request",
            false,
            p -> new Request((String) p[0], (String) p[1], (List<String>) p[2])
        );

        static {
            PARSER.declareString(constructorArg(), SPACE);
            PARSER.declareString(constructorArg(), USER_ID);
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
            return Objects.equals(space, that.space)
                && Objects.equals(userId, that.userId)
                && Objects.equals(ids, that.ids)
                && refreshPolicy == that.refreshPolicy;
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, userId, ids, refreshPolicy);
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
