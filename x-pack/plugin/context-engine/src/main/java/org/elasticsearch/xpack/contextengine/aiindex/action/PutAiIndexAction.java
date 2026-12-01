/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndex;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexProperties;

import java.io.IOException;
import java.util.Objects;

/**
 * Creates or updates a record in the AI index registry.
 */
public class PutAiIndexAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/ai_index/put";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    private PutAiIndexAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String id;
        private final String space;
        private final boolean create;
        private final AiIndexProperties properties;

        public Request(StreamInput in) throws IOException {
            super(in);
            this.id = in.readString();
            this.space = in.readOptionalString();
            this.create = in.readBoolean();
            this.properties = new AiIndexProperties(in);
        }

        public Request(String id, String space, boolean create, AiIndexProperties properties) {
            this.id = id;
            this.space = space;
            this.create = create;
            this.properties = properties;
        }

        @Override
        public ActionRequestValidationException validate() {
            ActionRequestValidationException validationException = AiIndex.validateIdentity(id, space, null);
            return properties.validate(validationException);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(id);
            out.writeOptionalString(space);
            out.writeBoolean(create);
            properties.writeTo(out);
        }

        public String id() {
            return id;
        }

        public String space() {
            return space;
        }

        /** When set, the request fails if the record already exists. */
        public boolean create() {
            return create;
        }

        public AiIndexProperties properties() {
            return properties;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return create == request.create
                && Objects.equals(id, request.id)
                && Objects.equals(space, request.space)
                && Objects.equals(properties, request.properties);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, space, create, properties);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        final DocWriteResponse.Result result;

        public Response(StreamInput in) throws IOException {
            result = DocWriteResponse.Result.readFrom(in);
        }

        public Response(DocWriteResponse.Result result) {
            this.result = result;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            this.result.writeTo(out);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field("result", this.result.getLowercase());
            builder.endObject();
            return builder;
        }

        public RestStatus status() {
            return result == DocWriteResponse.Result.CREATED ? RestStatus.CREATED : RestStatus.OK;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response that = (Response) o;
            return Objects.equals(result, that.result);
        }

        @Override
        public int hashCode() {
            return Objects.hash(result);
        }
    }
}
