/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.RestActionListener;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.POST;

/**
 * Accepts usage records in the format of Usage API ({@code POST /api/v1/usage}) and stores the usage permanently.
 *
 * Strict: any invalid record fails the whole batch.
 * Prefixes each id with its type, see {@link #namespacedId}.
 */
public class RestStoreUsageAction extends BaseRestHandler {

    static final Duration MAX_AGE = Duration.ofDays(7);
    static final Duration MAX_AHEAD = Duration.ofDays(1);

    // Separates type and id in namespacedId(): never printable ASCII
    static final char SEPARATOR = '\u001F';

    private final Clock clock;

    public RestStoreUsageAction(Clock clock) {
        this.clock = clock;
    }

    @Override
    public String getName() {
        return "metering_usage_store_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_metering/usage"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        RecordValidator validator = new RecordValidator(clock.instant());
        List<StoreUsageAction.UsageRecord> records;
        try (XContentParser parser = request.contentParser()) {
            records = UsageRecordsParser.parse(parser, validator);
        }
        StoreUsageAction.Request writeRequest = new StoreUsageAction.Request(records);
        return channel -> client.execute(StoreUsageAction.INSTANCE, writeRequest, new RestActionListener<>(channel) {
            @Override
            protected void processResponse(ActionResponse.Empty response) {
                channel.sendResponse(new RestResponse(RestStatus.CREATED, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
    }

    record RecordValidator(Instant now) implements UsageRecordsParser.RecordValidator<StoreUsageAction.UsageRecord> {

        @Override
        public StoreUsageAction.UsageRecord validate(
            int index,
            String id,
            Instant usageTimestamp,
            String usageType,
            @Nullable String subType,
            long quantity
        ) {
            if (usageTimestamp.isBefore(now.minus(MAX_AGE)) || usageTimestamp.isAfter(now.plus(MAX_AHEAD))) {
                throw invalid(
                    index,
                    "usage_timestamp",
                    "must not be more than " + MAX_AGE.toDays() + " days before or " + MAX_AHEAD.toDays() + " day after [" + now + "]"
                );
            }
            if (StoreUsageAction.UsageRecord.isAscii(id, true) == false) {
                throw invalid(index, "id", "id must be printable ASCII");
            }
            if (StoreUsageAction.UsageRecord.isAscii(usageType, true) == false) {
                throw invalid(index, "usage.type", "type must be printable ASCII");
            }
            if (subType != null && StoreUsageAction.UsageRecord.isAscii(subType, true) == false) {
                throw invalid(index, "usage.sub_type", "sub_type must be printable ASCII");
            }
            StoreUsageAction.UsageRecord record = new StoreUsageAction.UsageRecord(
                usageType,
                subType,
                namespacedId(usageType, id),
                usageTimestamp,
                quantity
            );
            StoreUsageAction.UsageRecord.Violation violation = record.violation();
            if (violation != null) {
                throw switch (violation) {
                    case EMPTY_ID -> invalid(index, "id", violation.description());
                    case ID_TOO_LONG -> invalid(index, "id", violation.description() + " including its type prefix");
                    case TYPE_TOO_LONG -> invalid(index, "usage.type", violation.description());
                    case EMPTY_SUB_TYPE, SUB_TYPE_TOO_LONG -> invalid(index, "usage.sub_type", violation.description());
                };
            }
            return record;
        }
    }

    // Isolates the ids of each type: neither type nor id can contain {@link #SEPARATOR}
    static String namespacedId(String type, String id) {
        return type + SEPARATOR + id;
    }

    private static IllegalArgumentException invalid(int index, String field, String problem) {
        return new IllegalArgumentException("usage record [" + index + "]: [" + field + "] " + problem);
    }
}
