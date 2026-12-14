/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.action.RestToXContentListener;

import java.time.Instant;
import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.GET;

/**
 * Reports the usage totals per instance group and usage type, of all time or of the range {@code [since, until)}.
 */
public class RestGetUsageTotalsAction extends BaseRestHandler {

    static final String SINCE = "since";
    static final String UNTIL = "until";

    @Override
    public String getName() {
        return "metering_usage_totals_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, "/_metering/usage/_totals"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        Instant since = timestampParam(request, SINCE);
        Instant until = timestampParam(request, UNTIL);
        if (since != null && until != null && until.isAfter(since) == false) {
            throw new IllegalArgumentException("[" + UNTIL + "] must be after [" + SINCE + "]");
        }
        GetUsageTotalsAction.Request totalsRequest = new GetUsageTotalsAction.Request(since, until);
        return channel -> client.execute(GetUsageTotalsAction.INSTANCE, totalsRequest, new RestToXContentListener<>(channel));
    }

    /** An optional timestamp, in the format the write API takes. */
    @Nullable
    private static Instant timestampParam(RestRequest request, String name) {
        String value = request.param(name);
        if (value == null) {
            return null;
        }
        try {
            return UsageRecordsParser.parseTimestamp(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("[" + name + "] " + e.getMessage(), e);
        }
    }
}
