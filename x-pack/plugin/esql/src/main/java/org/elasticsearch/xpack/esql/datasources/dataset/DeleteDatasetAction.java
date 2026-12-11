/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.master.AcknowledgedRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.esql.EsqlDatasetActionNames;
import org.elasticsearch.xpack.core.security.audit.SecurityConfigChangeRequest;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;

public class DeleteDatasetAction extends ActionType<AcknowledgedResponse> {

    public static final DeleteDatasetAction INSTANCE = new DeleteDatasetAction();
    public static final String NAME = EsqlDatasetActionNames.ESQL_DELETE_DATASET_ACTION_NAME;

    public static final IndicesOptions DEFAULT_INDICES_OPTIONS = IndicesOptions.builder()
        .concreteTargetOptions(IndicesOptions.ConcreteTargetOptions.ERROR_WHEN_UNAVAILABLE_TARGETS)
        .indexAbstractionOptions(IndicesOptions.IndexAbstractionOptions.builder().resolveDatasets(true).build())
        .build();

    private DeleteDatasetAction() {
        super(NAME);
    }

    public static class Request extends AcknowledgedRequest<Request> implements IndicesRequest.Replaceable, SecurityConfigChangeRequest {
        private String[] names;
        /**
         * What the caller sent, as it was sent. Security replaces {@link #names} with the datasets it expanded the request to before
         * the action runs, so a wildcard is no longer visible there. {@code action.destructive_requires_name} is about the wildcard
         * the caller wrote, so it is checked on these. They are also what is sent to the master, which authorizes and expands them
         * again, and what the audit event lists.
         */
        private final String[] requestedNames;
        private ResolvedIndexExpressions resolvedIndexExpressions;

        public Request(TimeValue masterNodeTimeout, TimeValue ackTimeout, String[] names) {
            super(masterNodeTimeout, ackTimeout);
            this.names = Objects.requireNonNull(names, "names cannot be null");
            this.requestedNames = this.names;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.names = in.readStringArray();
            this.requestedNames = this.names;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            // What the caller sent, not what security expanded it to on this node: the master authorizes the request again and
            // expands it again, and a wildcard that was expanded here to concrete names would turn the regular indices it matched
            // into explicit targets there, which are not datasets.
            out.writeStringArray(requestedNames);
        }

        @Override
        public ActionRequestValidationException validate() {
            if (CollectionUtils.isEmpty(names)) {
                return addValidationError("dataset names cannot be empty", null);
            }
            return null;
        }

        public String[] names() {
            return names;
        }

        /** The names as the caller sent them, before security expanded them. See the field. */
        public String[] requestedNames() {
            return requestedNames;
        }

        @Override
        public String[] indices() {
            return names;
        }

        @Override
        public IndicesRequest indices(String... indices) {
            this.names = indices;
            return this;
        }

        @Override
        public IndicesOptions indicesOptions() {
            return DEFAULT_INDICES_OPTIONS;
        }

        @Override
        public boolean includeDataStreams() {
            // Resolution must be able to see co-resident data streams (e.g. Security's entities-metadata-default)
            // in order to distinguish existing non-datasets from genuinely missing or hidden resources.
            return true;
        }

        @Override
        public void setResolvedIndexExpressions(ResolvedIndexExpressions expressions) {
            this.resolvedIndexExpressions = expressions;
        }

        @Override
        public ResolvedIndexExpressions getResolvedIndexExpressions() {
            return this.resolvedIndexExpressions;
        }

        @Override
        public Map<String, Object> auditFields() {
            // As submitted, which is what the audit documentation says: the datasets a wildcard reached are not the request
            return Map.of("names", List.of(requestedNames));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Request request = (Request) o;
            return Arrays.equals(names, request.names);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(names);
        }
    }
}
