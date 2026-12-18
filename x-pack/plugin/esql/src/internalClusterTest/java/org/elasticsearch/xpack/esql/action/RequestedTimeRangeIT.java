/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.junit.Before;

import java.time.Duration;
import java.time.Instant;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * The {@code @timestamp} range the query asks for, through its request filter and the filters in the query itself, is kept on the
 * request however the query ends. Requests are executed directly rather than via {@code run()}, which may wrap them in a copy.
 */
public class RequestedTimeRangeIT extends AbstractEsqlIntegTestCase {

    private static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-01-01T01:00:00Z");
    /**
     * Where a filter up to and including {@link #TO} ends. The range query takes a date as all of the unit that it is given to,
     * here the second, so that it matches up to the last millisecond of it.
     */
    private static final Instant TO_INCLUDED = TO.plusMillis(999);

    @Before
    public void createIndex() {
        assertAcked(prepareCreate("logs").setMapping("@timestamp", "type=date"));
        client().prepareIndex("logs").setSource("@timestamp", "2026-01-01T00:30:00Z").get();
        refresh("logs");
        ensureGreen("logs");
    }

    public void testSuccess() {
        // Kibana's nested filter shape.
        var request = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(
            new BoolQueryBuilder().filter(new RangeQueryBuilder("@timestamp").gte(FROM.toString()).lte(TO.toString()))
        );
        client().execute(EsqlQueryAction.INSTANCE, request).actionGet().close();
        RequestedTimeRange range = request.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, TO_INCLUDED, range.now())));
    }

    public void testFailure() {
        var request = syncEsqlQueryRequest("FROM logs | EVAL value = COUNT(*)").filter(
            new RangeQueryBuilder("@timestamp").gte(FROM.toString()).lte(TO.toString())
        );
        expectThrows(VerificationException.class, () -> client().execute(EsqlQueryAction.INSTANCE, request).actionGet());
        RequestedTimeRange range = request.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, TO_INCLUDED, range.now())));
    }

    public void testRelativeRange() {
        var request = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(new RangeQueryBuilder("@timestamp").gte("now-1h").lte("now"));
        client().execute(EsqlQueryAction.INSTANCE, request).actionGet().close();
        // Date math is resolved against the now that is kept with the bounds, so the age of the range is exact.
        RequestedTimeRange range = request.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(range.now().minus(Duration.ofHours(1)), range.now(), range.now())));
    }

    public void testRangeInQuery() {
        // NOW() is resolved against the same now that is kept with the bounds, and a range in the query may have a single bound.
        var request = syncEsqlQueryRequest("FROM logs | WHERE @timestamp >= NOW() - 15 minutes | LIMIT 1");
        client().execute(EsqlQueryAction.INSTANCE, request).actionGet().close();
        RequestedTimeRange range = request.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(range.now().minus(Duration.ofMinutes(15)), null, range.now())));

        // The request filter and the query narrow each other.
        Instant mid = FROM.plus(Duration.ofMinutes(15));
        var narrowed = syncEsqlQueryRequest("FROM logs | WHERE @timestamp >= \"" + mid + "\" | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gte(FROM.toString()).lte(TO.toString())
        );
        client().execute(EsqlQueryAction.INSTANCE, narrowed).actionGet().close();
        range = narrowed.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(mid, TO_INCLUDED, range.now())));
    }

    public void testExclusiveBoundsInQuery() {
        // A bound that the query leaves out is told apart from one that it keeps, and the document on neither is not read.
        var request = syncEsqlQueryRequest("FROM logs | WHERE @timestamp > \"" + FROM + "\" AND @timestamp < \"2026-01-01T00:30:00Z\"");
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, request).actionGet()) {
            assertThat(getValuesList(response).size(), equalTo(0));
        }
        RequestedTimeRange range = request.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, Instant.parse("2026-01-01T00:30:00Z"), range.now(), true, true)));

        var inclusive = syncEsqlQueryRequest("FROM logs | WHERE @timestamp > \"" + FROM + "\" AND @timestamp <= \"2026-01-01T00:30:00Z\"");
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, inclusive).actionGet()) {
            assertThat(getValuesList(response).size(), equalTo(1));
        }
        range = inclusive.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, Instant.parse("2026-01-01T00:30:00Z"), range.now(), true, false)));
    }

    public void testExclusiveBoundsInFilter() {
        var request = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gt(FROM.toString()).lt(TO.toString())
        );
        client().execute(EsqlQueryAction.INSTANCE, request).actionGet().close();
        RequestedTimeRange range = request.requestedTimeRange();
        // After a date that is given to the second is after all of that second, and before it is before all of it
        assertThat(range, equalTo(new RequestedTimeRange(FROM.plusMillis(999), TO, range.now(), true, true)));

        // A date that is given to the millisecond is that millisecond, whichever way it is compared
        var exact = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gt("2026-01-01T00:00:00.000Z").lte("2026-01-01T01:00:00.000Z")
        );
        client().execute(EsqlQueryAction.INSTANCE, exact).actionGet().close();
        range = exact.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, TO, range.now(), true, false)));

        // A date that is rounded is all of the unit that it is rounded to
        var rounded = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gte("2026-01-01T00:30:00Z||/d").lte("2026-01-01T00:30:00Z||/d")
        );
        client().execute(EsqlQueryAction.INSTANCE, rounded).actionGet().close();
        range = rounded.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, Instant.parse("2026-01-01T23:59:59.999Z"), range.now())));

        // The query narrows one bound, the other one stays as the filter has it.
        var narrowed = syncEsqlQueryRequest("FROM logs | WHERE @timestamp >= \"" + FROM + "\" | LIMIT 1").filter(
            new RangeQueryBuilder("@timestamp").gte("2025-01-01T00:00:00Z").lt(TO.toString())
        );
        client().execute(EsqlQueryAction.INSTANCE, narrowed).actionGet().close();
        range = narrowed.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, TO, range.now(), false, true)));
    }

    public void testEmptyRange() {
        // The request filter and the query ask for times that do not overlap: no rows, and no range with its bounds swapped.
        var apart = syncEsqlQueryRequest("FROM logs | WHERE @timestamp >= \"2026-02-01T00:00:00Z\"").filter(
            new RangeQueryBuilder("@timestamp").gte(FROM.toString()).lte(TO.toString())
        );
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, apart).actionGet()) {
            assertThat(getValuesList(response).size(), equalTo(0));
        }
        assertThat(apart.requestedTimeRange(), nullValue());

        // So do two conditions of the query, also when all that they share is a millisecond that one of them leaves out.
        String[] conditions = {
            "@timestamp >= \"2026-01-01T00:45:00Z\" AND @timestamp <= \"2026-01-01T00:15:00Z\"",
            "@timestamp > \"2026-01-01T00:30:00Z\" AND @timestamp <= \"2026-01-01T00:30:00Z\"" };
        for (String condition : conditions) {
            var request = syncEsqlQueryRequest("FROM logs | WHERE " + condition);
            try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, request).actionGet()) {
                assertThat(getValuesList(response).size(), equalTo(0));
            }
            assertThat(condition, request.requestedTimeRange(), nullValue());
        }

        // The millisecond that both keep is a range, and the document on it is read.
        var single = syncEsqlQueryRequest(
            "FROM logs | WHERE @timestamp >= \"2026-01-01T00:30:00Z\" AND @timestamp <= \"2026-01-01T00:30:00Z\""
        );
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, single).actionGet()) {
            assertThat(getValuesList(response).size(), equalTo(1));
        }
        Instant halfPast = Instant.parse("2026-01-01T00:30:00Z");
        RequestedTimeRange range = single.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(halfPast, halfPast, range.now())));

        // An empty side of a disjunction does not stretch the range of the other side.
        var either = syncEsqlQueryRequest(
            "FROM logs | WHERE (" + conditions[0] + ") OR (@timestamp >= \"" + FROM + "\" AND @timestamp <= \"2026-01-01T00:10:00Z\")"
        );
        client().execute(EsqlQueryAction.INSTANCE, either).actionGet().close();
        range = either.requestedTimeRange();
        assertThat(range, equalTo(new RequestedTimeRange(FROM, Instant.parse("2026-01-01T00:10:00Z"), range.now())));
    }

    public void testFailureBeforeAnalysis() {
        // The range is only extracted once the query's now is fixed, after parsing, so that it does not need a now of its own.
        var request = syncEsqlQueryRequest("FROM logs | NOT_A_COMMAND").filter(
            new RangeQueryBuilder("@timestamp").gte(FROM.toString()).lte(TO.toString())
        );
        expectThrows(ParsingException.class, () -> client().execute(EsqlQueryAction.INSTANCE, request).actionGet());
        assertThat(request.requestedTimeRange(), nullValue());
    }

    public void testNoRequestedTimeRange() {
        // A request filter range with only one bound is not interpreted.
        var withoutRange = syncEsqlQueryRequest("FROM logs | LIMIT 1");
        var withLowerBoundOnly = syncEsqlQueryRequest("FROM logs | LIMIT 1").filter(new RangeQueryBuilder("@timestamp").gte("now-1h"));
        for (EsqlQueryRequest request : new EsqlQueryRequest[] { withoutRange, withLowerBoundOnly }) {
            client().execute(EsqlQueryAction.INSTANCE, request).actionGet().close();
            assertThat(request.requestedTimeRange(), nullValue());
        }
    }
}
