/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.rest;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.LocalDate;
import java.time.chrono.IsoChronology;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.List;
import java.util.Locale;

import static java.time.temporal.ChronoField.DAY_OF_MONTH;
import static java.time.temporal.ChronoField.MONTH_OF_YEAR;
import static java.time.temporal.ChronoField.YEAR;
import static org.elasticsearch.rest.RestRequest.Method.GET;

/**
 * Reports the usage totals per instance group and usage type, of all time or of the UTC days {@code [since, until)}.
 */
public class RestGetUsageTotalsAction extends BaseRestHandler {

    static final String SINCE = "since";
    static final String UNTIL = "until";

    /** {@code yyyy-MM-dd}, the RFC 3339 full-date and the OpenAPI {@code date}; the date part of a write timestamp. */
    private static final DateTimeFormatter FORMATTER = new DateTimeFormatterBuilder().appendValue(YEAR, 4)
        .appendLiteral('-')
        .appendValue(MONTH_OF_YEAR, 2)
        .appendLiteral('-')
        .appendValue(DAY_OF_MONTH, 2)
        .toFormatter(Locale.ROOT)
        .withChronology(IsoChronology.INSTANCE)
        .withResolverStyle(ResolverStyle.STRICT);

    static final String DATE_EXAMPLE = "2027-01-01";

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
        // the request validates the range
        GetUsageTotalsAction.Request totalsRequest = new GetUsageTotalsAction.Request(dateParam(request, SINCE), dateParam(request, UNTIL));
        return channel -> client.execute(GetUsageTotalsAction.INSTANCE, totalsRequest, new RestToXContentListener<>(channel));
    }

    /** An optional day. */
    @Nullable
    private static LocalDate dateParam(RestRequest request, String name) {
        String value = request.param(name);
        if (value == null) {
            return null;
        }
        try {
            return FORMATTER.parse(value, LocalDate::from);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("[" + name + "] must be an RFC 3339 full-date such as [" + DATE_EXAMPLE + "]", e);
        }
    }
}
