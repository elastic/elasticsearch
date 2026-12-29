/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.apache.lucene.index.IndexWriter;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Writes a batch of usage records to the on-prem usage store, on the local node only. On failure, resend the whole batch.
 * <p>
 * Internal callers extend this plugin and must use the {@link #METERING_ORIGIN metering origin}:
 * <pre>{@code
 * Client meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
 * meteringClient.execute(StoreUsageAction.INSTANCE, new StoreUsageAction.Request(records), listener);
 * }</pre>
 */
public class StoreUsageAction extends ActionType<ActionResponse.Empty> {

    public static final String NAME = "indices:data/write/metering/usage";
    public static final StoreUsageAction INSTANCE = new StoreUsageAction();

    /** The origin of internal callers, run as the internal {@code _xpack} user. Repeated in the security plugin's AuthorizationUtils. */
    public static final String METERING_ORIGIN = "metering";

    /**
     * The backing system index of the store, permitted to Kibana but inaccessible to users
     * (pending on elastic/elasticsearch-team#6009).
     */
    public static final String USAGE_INDEX = ".metering-usage";

    private StoreUsageAction() {
        super(NAME);
    }

    public static class Request extends ActionRequest implements IndicesRequest {

        private final List<UsageRecord> records;

        public Request(List<UsageRecord> records) {
            this.records = List.copyOf(Objects.requireNonNull(records, "records"));
        }

        public List<UsageRecord> records() {
            return records;
        }

        @Override
        public String[] indices() {
            return new String[] { USAGE_INDEX };
        }

        @Override
        public IndicesOptions indicesOptions() {
            return IndicesOptions.strictSingleIndexNoExpandForbidClosed();
        }

        /** Internal callers are trusted, see {@link UsageRecord#violation()}. */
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
     * Usage record for persistence.
     *
     * @param id         deduplication id; prefixed with type by the REST api; otherwise obligation of the producer
     * @param timestamp  usage timestamp
     * @param type       usage type
     * @param subType    optional, low cardinality usage sub-type breaking down usage within its type
     * @param quantity   metered quantity
     */
    public record UsageRecord(String id, Instant timestamp, String type, @Nullable String subType, long quantity) {

        /** The longest id. Ids are ASCII: one byte per char. */
        public static final int MAX_ID_LENGTH = IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES;

        /** The longest type and sub-type: a keyword term over Lucene's limit fails the document. Both are ASCII: one byte per char. */
        public static final int MAX_TYPE_LENGTH = IndexWriter.MAX_TERM_LENGTH;

        /** What makes a record unindexable. */
        public enum Violation {
            EMPTY_ID("id must not be empty"),
            ID_TOO_LONG("id must not exceed " + MAX_ID_LENGTH + " characters"),
            TYPE_TOO_LONG("type must not exceed " + MAX_TYPE_LENGTH + " characters"),
            EMPTY_SUB_TYPE("sub_type must not be empty if present"),
            SUB_TYPE_TOO_LONG("sub_type must not exceed " + MAX_TYPE_LENGTH + " characters");

            private final String description;

            Violation(String description) {
                this.description = description;
            }

            public String description() {
                return description;
            }
        }

        public UsageRecord {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(timestamp, "timestamp");
        }

        /**
         * Convenience constructor keeping the previous argument order, for producers built against it.
         *
         * @deprecated use the canonical {@link #UsageRecord(String, Instant, String, String, long)} instead
         */
        @Deprecated
        public UsageRecord(String type, @Nullable String subType, String id, Instant timestamp, long quantity) {
            this(id, timestamp, type, subType, quantity);
        }

        @Nullable
        public Violation violation() {
            assert isAscii(type, true) : "type must be printable ASCII";
            assert subType == null || isAscii(subType, true) : "sub_type must be printable ASCII";
            assert isAscii(id, false) : "id must be ASCII";
            if (id.isEmpty()) {
                return Violation.EMPTY_ID;
            }
            if (type.length() > MAX_TYPE_LENGTH) {
                return Violation.TYPE_TOO_LONG;
            }
            if (subType != null) {
                if (subType.isEmpty()) {
                    return Violation.EMPTY_SUB_TYPE;
                }
                if (subType.length() > MAX_TYPE_LENGTH) {
                    return Violation.SUB_TYPE_TOO_LONG;
                }
            }
            if (id.length() > MAX_ID_LENGTH) {
                return Violation.ID_TOO_LONG;
            }
            return null;
        }

        /**
         * @param printableOnly {@code 0x20} to {@code 0x7E} only if true, otherwise any ASCII including control characters
         */
        public static boolean isAscii(String value, boolean printableOnly) {
            return value.chars().allMatch(c -> printableOnly ? c >= 0x20 && c <= 0x7E : c <= 0x7F);
        }
    }
}
