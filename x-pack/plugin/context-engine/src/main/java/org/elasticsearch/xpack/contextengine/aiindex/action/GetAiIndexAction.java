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
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndex;

import java.io.IOException;
import java.util.Objects;

/**
 * Returns a record from the AI index registry.
 */
public class GetAiIndexAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/ai_index/get";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    private GetAiIndexAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String id;
        private final String space;

        public Request(StreamInput in) throws IOException {
            super(in);
            this.id = in.readString();
            this.space = in.readOptionalString();
        }

        public Request(String id, String space) {
            this.id = id;
            this.space = space;
        }

        @Override
        public ActionRequestValidationException validate() {
            return AiIndex.validateIdentity(id, space, null);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(id);
            out.writeOptionalString(space);
        }

        public String id() {
            return id;
        }

        public String space() {
            return space;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return Objects.equals(id, request.id) && Objects.equals(space, request.space);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, space);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        private final AiIndex aiIndex;

        public Response(StreamInput in) throws IOException {
            this.aiIndex = new AiIndex(in);
        }

        public Response(AiIndex aiIndex) {
            this.aiIndex = aiIndex;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            aiIndex.writeTo(out);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return aiIndex.toXContent(builder, params);
        }

        public AiIndex aiIndex() {
            return aiIndex;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response response = (Response) o;
            return Objects.equals(aiIndex, response.aiIndex);
        }

        @Override
        public int hashCode() {
            return Objects.hash(aiIndex);
        }
    }
}
