/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.RestActionListener;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.time.Clock;
import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.POST;

/**
 * Accepts usage records in the format of Usage API and stores the usage permanently.
 */
public class RestStoreUsageAction extends BaseRestHandler {

    private final Clock clock;

    RestStoreUsageAction(Clock clock) {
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
        List<UsageRecord> records;
        try (XContentParser parser = request.contentParser()) {
            records = UsageRecordsParser.parse(parser, clock.instant());
        }
        StoreUsageAction.Request writeRequest = new StoreUsageAction.Request(records);
        return channel -> client.execute(StoreUsageAction.INSTANCE, writeRequest, new RestActionListener<>(channel) {
            @Override
            protected void processResponse(ActionResponse.Empty response) {
                channel.sendResponse(new RestResponse(RestStatus.CREATED, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
    }
}
