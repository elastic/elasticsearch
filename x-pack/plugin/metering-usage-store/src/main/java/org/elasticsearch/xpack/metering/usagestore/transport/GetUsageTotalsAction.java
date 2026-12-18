/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.transport;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.ValidateActions;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.time.LocalDate;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Reads the usage totals of the on-prem usage store, on the local node only: the total and the first usage per instance group
 * and usage type, of all time or of a range of days.
 */
public class GetUsageTotalsAction extends ActionType<GetUsageTotalsAction.Response> {

    public static final String NAME = "cluster:admin/xpack/metering/usage/totals";
    public static final GetUsageTotalsAction INSTANCE = new GetUsageTotalsAction();

    private GetUsageTotalsAction() {
        super(NAME);
    }

    /**
     * The range of UTC days to total: {@code since} is the first day, and {@code until} is the day after the last. Each end is
     * optional. Days and nothing finer, so that usage can later be compacted per day.
     */
    public static class Request extends ActionRequest {

        @Nullable
        private final LocalDate since;
        @Nullable
        private final LocalDate until;

        public Request(@Nullable LocalDate since, @Nullable LocalDate until) {
            this.since = since;
            this.until = until;
        }

        @Nullable
        public LocalDate since() {
            return since;
        }

        @Nullable
        public LocalDate until() {
            return until;
        }

        /** An {@code until} at or before {@code since} names no day at all. */
        @Override
        public ActionRequestValidationException validate() {
            if (since != null && until != null && until.isAfter(since) == false) {
                return ValidateActions.addValidationError("[until] must be after [since]", null);
            }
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
        private final LocalDate since;
        @Nullable
        private final LocalDate until;
        private final SortedMap<String, SortedMap<String, UsageTotal>> instanceGroups;

        public Response(
            String clusterUuid,
            @Nullable LocalDate since,
            @Nullable LocalDate until,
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
        public LocalDate since() {
            return since;
        }

        @Nullable
        public LocalDate until() {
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

    /**
     * The usage of one type in one instance group.
     *
     * @param total      the sum of all quantities
     * @param firstUsage the UTC day of the earliest usage, not the day recording started. A day and nothing finer, as for the range.
     */
    public record UsageTotal(long total, LocalDate firstUsage) {

        public UsageTotal {
            Objects.requireNonNull(firstUsage, "firstUsage");
        }
    }
}
