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
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndex;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Lists the records in a space of the AI index registry.
 */
public class ListAiIndicesAction {

    public static final String NAME = "cluster:admin/xpack/context_engine/ai_index/list";
    public static final ActionType<Response> INSTANCE = new ActionType<>(NAME);

    private ListAiIndicesAction() {/* no instances */}

    public static class Request extends UntypedActionRequest {

        private final String space;

        public Request(StreamInput in) throws IOException {
            super(in);
            this.space = in.readOptionalString();
        }

        public Request(String space) {
            this.space = space;
        }

        @Override
        public ActionRequestValidationException validate() {
            return AiIndex.validateSpace(space, null);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeOptionalString(space);
        }

        public String space() {
            return space;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return Objects.equals(space, request.space);
        }

        @Override
        public int hashCode() {
            return Objects.hash(space);
        }
    }

    public static class Response extends ActionResponse implements ToXContentObject {

        public static final ParseField COUNT_FIELD = new ParseField("count");
        public static final ParseField RESULTS_FIELD = new ParseField("results");

        private final List<AiIndex> results;

        public Response(StreamInput in) throws IOException {
            this.results = in.readCollectionAsList(AiIndex::new);
        }

        public Response(List<AiIndex> results) {
            this.results = results;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(results);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(COUNT_FIELD.getPreferredName(), results.size());
            builder.xContentList(RESULTS_FIELD.getPreferredName(), results);
            builder.endObject();
            return builder;
        }

        public List<AiIndex> results() {
            return results;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Response response = (Response) o;
            return Objects.equals(results, response.results);
        }

        @Override
        public int hashCode() {
            return Objects.hash(results);
        }
    }
}
