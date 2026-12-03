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
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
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
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ATTRIBUTES;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.CONTENT;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.RESULTS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SESSION_IDS;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.SPACE;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.USER_ID;
import static org.elasticsearch.xpack.contextengine.memory.SessionMemoryFields.isBlank;

/**
 * Searches session memory, session events and AI indices for context relevant to a query, reranks the candidates of all requested
 * stores together, and returns them most relevant first.
 */
public class RecallAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/recall";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    public static final String SESSION_MEMORY = "session_memory";
    public static final String SESSION_EVENTS = "session_events";
    public static final String AI_INDEX_PREFIX = "ai_index:";

    public static final int MAX_SESSION_IDS = 100;
    public static final int MIN_TOKEN_BUDGET = 1000;
    public static final int MAX_TOKEN_BUDGET = 25000;

    static final ParseField QUERY = new ParseField("query");
    static final ParseField INCLUDE = new ParseField("include");
    static final ParseField TOKEN_BUDGET = new ParseField("token_budget");
    static final ParseField TOOK = new ParseField("took");
    static final ParseField SOURCE = new ParseField("source");
    static final ParseField DATE = new ParseField("date");
    static final ParseField ROLE = new ParseField("role");

    private RecallAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;
        private final String userId;
        private final String query;
        private final List<String> include;
        private final List<String> sessionIds;
        @Nullable
        private final Integer tokenBudget;

        public Request(
            String space,
            String userId,
            String query,
            List<String> include,
            @Nullable List<String> sessionIds,
            @Nullable Integer tokenBudget
        ) {
            this.space = space;
            this.userId = userId;
            this.query = query;
            this.include = include;
            this.sessionIds = sessionIds == null ? List.of() : sessionIds;
            this.tokenBudget = tokenBudget;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readString();
            this.userId = in.readString();
            this.query = in.readString();
            this.include = in.readStringCollectionAsList();
            this.sessionIds = in.readStringCollectionAsList();
            this.tokenBudget = in.readOptionalVInt();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(space);
            out.writeString(userId);
            out.writeString(query);
            out.writeStringCollection(include);
            out.writeStringCollection(sessionIds);
            out.writeOptionalVInt(tokenBudget);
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
            if (isBlank(query)) {
                validationException = addValidationError("[query] must not be blank", validationException);
            }
            if (include.isEmpty()) {
                validationException = addValidationError("[include] must name at least one recall store", validationException);
            }
            for (String entry : include) {
                boolean aiIndex = entry.startsWith(AI_INDEX_PREFIX) && entry.length() > AI_INDEX_PREFIX.length();
                if (aiIndex == false && SESSION_MEMORY.equals(entry) == false && SESSION_EVENTS.equals(entry) == false) {
                    validationException = addValidationError(
                        "[include] entry ["
                            + entry
                            + "] is not a recall store: use session_events, session_memory, ai_index:* or ai_index:<id>",
                        validationException
                    );
                }
            }
            if (sessionIds.stream().anyMatch(SessionMemoryFields::isBlank)) {
                validationException = addValidationError("[session_ids] must not contain a blank id", validationException);
            } else if (Set.copyOf(sessionIds).size() > MAX_SESSION_IDS) {
                validationException = addValidationError(
                    "[session_ids] must not name more than " + MAX_SESSION_IDS + " sessions",
                    validationException
                );
            }
            if (tokenBudget != null && (tokenBudget < MIN_TOKEN_BUDGET || tokenBudget > MAX_TOKEN_BUDGET)) {
                validationException = addValidationError(
                    "[token_budget] must be between " + MIN_TOKEN_BUDGET + " and " + MAX_TOKEN_BUDGET,
                    validationException
                );
            }
            return validationException;
        }

        public String space() {
            return space;
        }

        public String userId() {
            return userId;
        }

        public String query() {
            return query;
        }

        public List<String> include() {
            return include;
        }

        public List<String> sessionIds() {
            return sessionIds;
        }

        @Nullable
        public Integer tokenBudget() {
            return tokenBudget;
        }

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<Request, Void> PARSER = new ConstructingObjectParser<>(
            "context_engine_recall_request",
            false,
            p -> new Request((String) p[0], (String) p[1], (String) p[2], (List<String>) p[3], (List<String>) p[4], (Integer) p[5])
        );

        static {
            PARSER.declareString(constructorArg(), SPACE);
            PARSER.declareString(constructorArg(), USER_ID);
            PARSER.declareString(constructorArg(), QUERY);
            PARSER.declareStringArray(constructorArg(), INCLUDE);
            PARSER.declareStringArray(optionalConstructorArg(), SESSION_IDS);
            PARSER.declareInt(optionalConstructorArg(), TOKEN_BUDGET);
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
                && Objects.equals(query, that.query)
                && Objects.equals(include, that.include)
                && Objects.equals(sessionIds, that.sessionIds)
                && Objects.equals(tokenBudget, that.tokenBudget);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space, userId, query, include, sessionIds, tokenBudget);
        }
    }

    /**
     * One recalled item. {@code source} names the store it came from. A session memory and a session event have a session, only a
     * session event has a role, and a date can be missing only on an AI index document.
     */
    public record Result(
        String id,
        @Nullable String sessionId,
        String source,
        @Nullable String date,
        @Nullable String role,
        String content,
        @Nullable Map<String, Object> attributes
    ) implements Writeable, ToXContentObject {

        public Result(StreamInput in) throws IOException {
            this(
                in.readString(),
                in.readOptionalString(),
                in.readString(),
                in.readOptionalString(),
                in.readOptionalString(),
                in.readString(),
                in.readBoolean() ? in.readGenericMap() : null
            );
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(id);
            out.writeOptionalString(sessionId);
            out.writeString(source);
            out.writeOptionalString(date);
            out.writeOptionalString(role);
            out.writeString(content);
            out.writeBoolean(attributes != null);
            if (attributes != null) {
                out.writeGenericMap(attributes);
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(ID.getPreferredName(), id);
            if (sessionId != null) {
                builder.field(SESSION_ID.getPreferredName(), sessionId);
            }
            builder.field(SOURCE.getPreferredName(), source);
            if (date != null) {
                builder.field(DATE.getPreferredName(), date);
            }
            if (role != null) {
                builder.field(ROLE.getPreferredName(), role);
            }
            builder.field(CONTENT.getPreferredName(), content);
            if (attributes != null) {
                builder.field(ATTRIBUTES.getPreferredName(), attributes);
            }
            builder.endObject();
            return builder;
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        private final long took;
        private final List<Result> results;

        public Response(long took, List<Result> results) {
            this.took = took;
            this.results = results;
        }

        public Response(StreamInput in) throws IOException {
            this.took = in.readVLong();
            this.results = in.readCollectionAsList(Result::new);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(took);
            out.writeCollection(results);
        }

        public long took() {
            return took;
        }

        public List<Result> results() {
            return results;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(TOOK.getPreferredName(), took);
            builder.xContentList(RESULTS.getPreferredName(), results);
            builder.endObject();
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response that = (Response) o;
            return took == that.took && Objects.equals(results, that.results);
        }

        @Override
        public int hashCode() {
            return Objects.hash(took, results);
        }
    }
}
