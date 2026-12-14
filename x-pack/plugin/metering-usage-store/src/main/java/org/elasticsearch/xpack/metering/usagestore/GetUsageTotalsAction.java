/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Reads the usage totals of the on-prem usage store, on the local node only: the total and the first usage per instance group
 * and usage type, of all time or of a range of usage timestamps.
 */
public class GetUsageTotalsAction extends ActionType<GetUsageTotalsAction.Response> {

    public static final String NAME = "cluster:admin/xpack/metering/usage/totals";
    public static final GetUsageTotalsAction INSTANCE = new GetUsageTotalsAction();

    private GetUsageTotalsAction() {
        super(NAME);
    }

    /**
     * The range of usage timestamps to total: {@code since} is inclusive and {@code until} is exclusive. Each end is optional.
     */
    public static class Request extends ActionRequest {

        @Nullable
        private final Instant since;
        @Nullable
        private final Instant until;

        public Request(@Nullable Instant since, @Nullable Instant until) {
            this.since = since;
            this.until = until;
        }

        @Nullable
        public Instant since() {
            return since;
        }

        @Nullable
        public Instant until() {
            return until;
        }

        /** The REST layer validates the range. */
        @Override
        public ActionRequestValidationException validate() {
            return null;
        }

        @Override
        public void writeTo(StreamOutput out) {
            TransportAction.localOnly();
        }
    }

    /**
     * The totals per instance group id, then per usage type. Names the cluster's own UUID, so that the records of another cluster,
     * which a snapshot restore brings along, stand out. Echoes the range, so that a copied report names its period.
     */
    public static class Response extends ActionResponse implements ToXContentObject {

        private final String clusterUuid;
        @Nullable
        private final Instant since;
        @Nullable
        private final Instant until;
        private final SortedMap<String, SortedMap<String, UsageTotal>> instanceGroups;

        public Response(
            String clusterUuid,
            @Nullable Instant since,
            @Nullable Instant until,
            Map<String, Map<String, UsageTotal>> instanceGroups
        ) {
            this.clusterUuid = Objects.requireNonNull(clusterUuid, "clusterUuid");
            this.since = since;
            this.until = until;
            // sorted, so that the same usage always gives the same report
            SortedMap<String, SortedMap<String, UsageTotal>> sorted = new TreeMap<>();
            instanceGroups.forEach(
                (instanceGroupId, types) -> sorted.put(instanceGroupId, Collections.unmodifiableSortedMap(new TreeMap<>(types)))
            );
            this.instanceGroups = Collections.unmodifiableSortedMap(sorted);
        }

        public String clusterUuid() {
            return clusterUuid;
        }

        @Nullable
        public Instant since() {
            return since;
        }

        @Nullable
        public Instant until() {
            return until;
        }

        public SortedMap<String, SortedMap<String, UsageTotal>> instanceGroups() {
            return instanceGroups;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field("cluster_uuid", clusterUuid);
            // an absent end of the range is null rather than left out
            builder.field("since", since == null ? null : since.toString());
            builder.field("until", until == null ? null : until.toString());
            builder.startObject("instance_groups");
            for (Map.Entry<String, SortedMap<String, UsageTotal>> instanceGroup : instanceGroups.entrySet()) {
                builder.startObject(instanceGroup.getKey());
                for (Map.Entry<String, UsageTotal> type : instanceGroup.getValue().entrySet()) {
                    builder.startObject(type.getKey());
                    builder.field("total", type.getValue().total());
                    builder.field("first_usage", type.getValue().firstUsage().toString());
                    builder.endObject();
                }
                builder.endObject();
            }
            builder.endObject();
            return builder.endObject();
        }

        @Override
        public void writeTo(StreamOutput out) {
            TransportAction.localOnly();
        }
    }
}
