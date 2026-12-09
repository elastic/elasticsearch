/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestCase;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.session.MetricsInfoTimeRangeRewriter.QueryTimeRanges;
import org.elasticsearch.xpack.esql.session.QueryTimeRangeExtractor.TimeRange;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class MetricsInfoTimeRangeRewriterTests extends AnalyzerTestCase {
    private static final Instant NOW = Instant.parse("2026-10-29T12:00:00Z");
    private static final TimeValue CAP = TimeValue.timeValueHours(1);
    private static final String WARNING = "METRICS_INFO and TS_INFO are limited to the most recent [1h]";
    private static final List<String> INFO_COMMANDS = List.of("METRICS_INFO", "TS_INFO");
    /**
     * A range of a day, which a cap of an hour narrows if it is on and the plan has an info command.
     */
    private static final QueryBuilder WIDE_RANGE = range(NOW.minus(1, ChronoUnit.DAYS), NOW);

    /**
     * The ranges that each query of {@link #analyze} asks for, by the plan that it was analyzed to.
     */
    private final Map<LogicalPlan, QueryTimeRanges> queryTimeRanges = new IdentityHashMap<>();

    public MetricsInfoTimeRangeRewriterTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testDisabled() {
        for (String command : INFO_COMMANDS) {
            LogicalPlan plan = analyze(k8s(), "TS k8s | " + command);
            assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, TimeValue.MINUS_ONE, WIDE_RANGE, QueryTimeRanges.NONE, NOW));
            assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, TimeValue.ZERO, WIDE_RANGE, QueryTimeRanges.NONE, NOW));

            // No cap has no use for the time range of the query, which is then not read from it
            String query = "TS k8s | WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T05:00:00Z\" | " + command;
            assertThat(queryTimeRanges(query, TimeValue.MINUS_ONE), equalTo(QueryTimeRanges.NONE));
            assertThat(queryTimeRanges(query, TimeValue.ZERO), equalTo(QueryTimeRanges.NONE));
            assertThat(queryTimeRanges(query, CAP), not(equalTo(QueryTimeRanges.NONE)));
        }
    }

    public void testNoRequestedRangeReadsTheMostRecentCap() {
        for (String command : INFO_COMMANDS) {
            LogicalPlan plan = analyze(k8s(), "TS k8s | " + command);
            Instant from = NOW.minus(1, ChronoUnit.HOURS);
            assertLimitedFrom(from, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, null, QueryTimeRanges.NONE, NOW));
            assertWarnings(WARNING);
        }
    }

    public void testRangeWiderThanTheCapIsNarrowedToItsMostRecentPart() {
        for (String command : INFO_COMMANDS) {
            LogicalPlan plan = analyze(k8s(), "TS k8s | " + command);
            QueryBuilder requested = range(NOW.minus(5, ChronoUnit.HOURS), NOW.minus(1, ChronoUnit.HOURS));
            // [max(t1, t2 - cap), t2] where t2 is the end of the requested range, not the start of the query
            assertLimitedFrom(
                NOW.minus(2, ChronoUnit.HOURS),
                MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, requested, QueryTimeRanges.NONE, NOW)
            );
            assertWarnings(WARNING);
        }
    }

    public void testRangeWithinTheCapIsKept() {
        for (String command : INFO_COMMANDS) {
            LogicalPlan plan = analyze(k8s(), "TS k8s | " + command);
            QueryBuilder requested = range(NOW.minus(30, ChronoUnit.MINUTES), NOW);
            assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, requested, QueryTimeRanges.NONE, NOW));
            // a range as wide as the cap is within it too
            QueryBuilder asWideAsTheCap = range(NOW.minus(1, ChronoUnit.HOURS), NOW);
            assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, asWideAsTheCap, QueryTimeRanges.NONE, NOW));
        }
    }

    /**
     * The range query rounds {@code lte} up, so {@code "lte": "2026-10-28"} ends at the end of that day. Reading it as the start of the
     * day would make the range look empty, and so within the cap, although it covers a whole day.
     */
    public void testDateOnlyUpperBoundEndsAtTheEndOfTheDay() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        QueryBuilder requested = QueryBuilders.rangeQuery("@timestamp").gte("2026-10-28").lte("2026-10-28");
        Instant endOfDay = Instant.parse("2026-10-28T23:59:59.999Z");
        assertLimitedFrom(
            endOfDay.minus(1, ChronoUnit.HOURS),
            MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, requested, QueryTimeRanges.NONE, NOW)
        );
        assertWarnings(WARNING);
    }

    /**
     * The range is read with the time zone of the filter, and rounded like the range query rounds it.
     */
    public void testRangeWithTimeZone() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        QueryBuilder requested = QueryBuilders.rangeQuery("@timestamp")
            .gte("2026-10-27T00:00:00")
            .lte("2026-10-28T22:00:00")
            .timeZone("+01:00");
        // the range ends with the second that starts at 2026-10-28T21:00:00Z
        Instant from = Instant.parse("2026-10-28T20:00:00.999Z");
        assertLimitedFrom(from, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, requested, QueryTimeRanges.NONE, NOW));
        assertWarnings(WARNING);

        // a date without a time ends at the end of that day in the time zone, 2024-05-10T22:59:59.999Z
        QueryBuilder dates = QueryBuilders.rangeQuery("@timestamp").gte("2024-05-09").lte("2024-05-10").timeZone("+01:00");
        assertLimitedFrom(
            Instant.parse("2024-05-10T21:59:59.999Z"),
            MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, dates, QueryTimeRanges.NONE, NOW)
        );
        assertWarnings(WARNING);
    }

    /**
     * A filter can set one end with a time zone and the other one without. Both ends count: here they are half an hour
     * apart in the past, which reading only one of them would cap as if it ended now, or started before the cap.
     */
    public void testRangesWithAndWithoutTimeZone() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        QueryBuilder requested = QueryBuilders.boolQuery()
            .filter(QueryBuilders.rangeQuery("@timestamp").gte(Instant.parse("2024-05-10T00:00:00Z").toEpochMilli()))
            .filter(QueryBuilders.rangeQuery("@timestamp").lte("2024-05-10T01:30:00").timeZone("+01:00"));
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, requested, QueryTimeRanges.NONE, NOW));
    }

    /**
     * What can be read of the request filter counts, rather than nothing of it and a cap that ends now. Both filters here
     * select a moment in the past, so capping them as if they ended now would leave nothing.
     */
    public void testRequestFilterIsReadAsFarAsItCanBe() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        // The start is after the end, but only within the same millisecond, which is the one that a date field matches
        QueryBuilder sameMillisecond = QueryBuilders.rangeQuery("@timestamp")
            .gte("2024-05-10T00:00:00.000900Z")
            .lte("2024-05-10T00:00:00.000100Z");
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, sameMillisecond, QueryTimeRanges.NONE, NOW));

        // A clause in a format that only the mapping of the field knows cannot be read, the other one can
        QueryBuilder withUnreadableClause = QueryBuilders.boolQuery()
            .filter(range(Instant.parse("2024-05-10T00:00:00Z"), Instant.parse("2024-05-10T00:30:00Z")))
            .filter(QueryBuilders.rangeQuery("@timestamp").lte("10/05/2024").timeZone("+01:00"));
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, withUnreadableClause, QueryTimeRanges.NONE, NOW));
    }

    /**
     * A start that is later than the end by more than that is no range to go by. The filter either matches nothing, or its
     * dates are in a format of the mapping and were misread: here the end is a {@code basic_date}, read as milliseconds.
     * Taking the range to be empty, and so within the cap, would leave a month uncapped.
     */
    public void testRequestFilterWithStartAfterEndIsNoRange() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        QueryBuilder misread = QueryBuilders.rangeQuery("@timestamp").gte("2026-10-01").lte("20261029");
        assertLimitedFrom(
            NOW.minus(1, ChronoUnit.HOURS),
            MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, misread, QueryTimeRanges.NONE, NOW)
        );
        assertWarnings(WARNING);
    }

    /**
     * The cap of a range that ends later than now is counted back from now. Counted back from the end of a week that has
     * days to go, or from {@code now+2h}, it would leave only time that has no data yet.
     */
    public void testRangeThatEndsLaterThanNowIsCappedFromNow() {
        Instant anHourAgo = NOW.minus(1, ChronoUnit.HOURS);
        for (String command : INFO_COMMANDS) {
            LogicalPlan plan = analyze(k8s(), "TS k8s | " + command);
            QueryBuilder thisWeek = range(NOW.minus(3, ChronoUnit.DAYS), NOW.plus(4, ChronoUnit.DAYS));
            assertLimitedFrom(anHourAgo, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, thisWeek, QueryTimeRanges.NONE, NOW));
            assertWarnings(WARNING);

            QueryBuilder aheadOfNow = QueryBuilders.rangeQuery("@timestamp").gte("now-1d").lte("now+2h");
            assertLimitedFrom(anHourAgo, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, aheadOfNow, QueryTimeRanges.NONE, NOW));
            assertWarnings(WARNING);

            // A range within the cap before now is kept, however far ahead it ends
            QueryBuilder recent = range(NOW.minus(30, ChronoUnit.MINUTES), NOW.plus(4, ChronoUnit.DAYS));
            assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, recent, QueryTimeRanges.NONE, NOW));
        }

        String query = "TS k8s | WHERE @timestamp >= \"2026-10-26T00:00:00Z\" AND @timestamp <= \"2026-11-02T00:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        assertLimitedFrom(anHourAgo, cap(plan, null));
        assertWarnings(WARNING);
    }

    /**
     * A {@code date} field holds timestamps before the epoch too, so a range back then is capped like any other rather than
     * cut off at the epoch, which would leave nothing of it.
     */
    public void testRangeBeforeTheEpoch() {
        for (String command : INFO_COMMANDS) {
            String within = "TS k8s | WHERE @timestamp >= \"1969-07-20T20:00:00Z\" AND @timestamp <= \"1969-07-20T20:30:00Z\" | " + command;
            LogicalPlan plan = analyze(k8s(), within);
            assertSame(plan, cap(plan, null));

            String wider = "TS k8s | WHERE @timestamp >= \"1969-07-20T00:00:00Z\" AND @timestamp <= \"1969-07-20T05:00:00Z\" | " + command;
            plan = analyze(k8s(), wider);
            assertLimitedFrom(Instant.parse("1969-07-20T04:00:00Z"), cap(plan, null));
            assertWarnings(WARNING);

            // the upper end of the filter is rounded up to the end of its second
            QueryBuilder until = QueryBuilders.rangeQuery("@timestamp").lte("1969-07-20T05:00:00Z");
            plan = analyze(k8s(), "TS k8s | " + command);
            assertLimitedFrom(
                Instant.parse("1969-07-20T04:00:00.999Z"),
                MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, until, QueryTimeRanges.NONE, NOW)
            );
            assertWarnings(WARNING);

            // date_nanos holds nothing before the epoch, so there is no bound to add
            LogicalPlan nanos = analyze(analyzer().addK8sDateNanos(), "TS datenanos-k8s | " + command);
            assertSame(nanos, MetricsInfoTimeRangeRewriter.capTimeRange(nanos, CAP, until, QueryTimeRanges.NONE, NOW));
        }
    }

    /**
     * An upper end with a time zone is rounded up too. Read as the start of the day, it is before the start of the
     * {@code WHERE}, and a range that looks empty is not capped although the query reads most of a day.
     */
    public void testWhereAndOneEndWithTimeZone() {
        String query = "TS k8s | WHERE @timestamp >= \"2024-05-10T06:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        QueryBuilder until = QueryBuilders.rangeQuery("@timestamp").lte("2024-05-10").timeZone("+01:00");
        assertLimitedFrom(Instant.parse("2024-05-10T21:59:59.999Z"), cap(plan, until));
        assertWarnings(WARNING);
    }

    /**
     * A {@code WHERE} ahead of the info command asks for a time range just like the request filter does. The range here is far
     * in the past: capping it as if it ended now would leave nothing of it.
     */
    public void testWhereRangeWithinTheCapIsKept() {
        for (String command : INFO_COMMANDS) {
            String query = "TS k8s | WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T00:30:00Z\" | " + command;
            LogicalPlan plan = analyze(k8s(), query);
            assertSame(plan, cap(plan, null));
        }
    }

    public void testWhereRangeWiderThanTheCapIsNarrowedToItsMostRecentPart() {
        for (String command : INFO_COMMANDS) {
            String query = "TS k8s | WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T05:00:00Z\" | " + command;
            LogicalPlan plan = analyze(k8s(), query);
            assertLimitedFrom(Instant.parse("2024-05-10T04:00:00Z"), cap(plan, null));
            assertWarnings(WARNING);
        }
    }

    public void testWhereWithoutAnEndEndsNow() {
        String query = "TS k8s | WHERE @timestamp >= \"2026-10-29T06:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        assertLimitedFrom(NOW.minus(1, ChronoUnit.HOURS), cap(plan, null));
        assertWarnings(WARNING);

        String withinTheCap = "TS k8s | WHERE @timestamp >= \"2026-10-29T11:30:00Z\" | METRICS_INFO";
        plan = analyze(k8s(), withinTheCap);
        assertSame(plan, cap(plan, null));
    }

    public void testWhereWithoutAStartReadsTheCapBeforeItsEnd() {
        String query = "TS k8s | WHERE @timestamp <= \"2024-05-10T05:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        assertLimitedFrom(Instant.parse("2024-05-10T04:00:00Z"), cap(plan, null));
        assertWarnings(WARNING);
    }

    /**
     * Both the request filter and the {@code WHERE} filter the data, so the requested range is the one that both allow.
     */
    public void testWhereAndRequestFilterBothApply() {
        String query = "TS k8s | WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T05:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        QueryBuilder withinTheCap = range(Instant.parse("2024-05-10T02:00:00Z"), Instant.parse("2024-05-10T02:30:00Z"));
        assertSame(plan, cap(plan, withinTheCap));

        QueryBuilder endsEarlier = range(Instant.parse("2024-05-09T00:00:00Z"), Instant.parse("2024-05-10T03:00:00Z"));
        assertLimitedFrom(Instant.parse("2024-05-10T02:00:00Z"), cap(plan, endsEarlier));
        assertWarnings(WARNING);
    }

    /**
     * The request filter and the {@code WHERE} can each carry one end of the time range. Here the range is half an hour in
     * the past: reading either of the two as a range with no other end would cap it as if it ended now, and leave nothing.
     */
    public void testWhereAndRequestFilterEachWithOneEnd() {
        String from = "TS k8s | WHERE @timestamp >= \"2024-05-10T00:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), from);
        QueryBuilder to = QueryBuilders.rangeQuery("@timestamp").lte(Instant.parse("2024-05-10T00:30:00Z").toEpochMilli());
        assertSame(plan, cap(plan, to));

        String until = "TS k8s | WHERE @timestamp <= \"2024-05-10T00:30:00Z\" | METRICS_INFO";
        plan = analyze(k8s(), until);
        QueryBuilder since = QueryBuilders.rangeQuery("@timestamp").gte(Instant.parse("2024-05-10T00:00:00Z").toEpochMilli());
        assertSame(plan, cap(plan, since));
    }

    /**
     * A request filter with one end is read like a {@code WHERE} with one end.
     */
    public void testRequestFilterWithOneEnd() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        QueryBuilder until = QueryBuilders.rangeQuery("@timestamp").lte(Instant.parse("2024-05-10T05:00:00Z").toEpochMilli());
        assertLimitedFrom(
            Instant.parse("2024-05-10T04:00:00Z"),
            MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, until, QueryTimeRanges.NONE, NOW)
        );
        assertWarnings(WARNING);

        QueryBuilder since = QueryBuilders.rangeQuery("@timestamp").gte(NOW.minus(6, ChronoUnit.HOURS).toEpochMilli());
        assertLimitedFrom(
            NOW.minus(1, ChronoUnit.HOURS),
            MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, since, QueryTimeRanges.NONE, NOW)
        );
        assertWarnings(WARNING);

        QueryBuilder withinTheCap = QueryBuilders.rangeQuery("@timestamp").gte(NOW.minus(30, ChronoUnit.MINUTES).toEpochMilli());
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, withinTheCap, QueryTimeRanges.NONE, NOW));
    }

    /**
     * {@code DATE_TRUNC(1 day, @timestamp) < day} leaves that day out, so the most recent part of the range is the end of the
     * day before. Taking the range to end with the day itself would read an hour that no row of the query is in.
     */
    public void testWhereOnTruncatedTimestampEndsBeforeTheBucket() {
        String query = "TS k8s | WHERE DATE_TRUNC(1 day, @timestamp) < \"2024-05-10T00:00:00Z\" | METRICS_INFO";
        LogicalPlan plan = analyze(k8s(), query);
        assertLimitedFrom(Instant.parse("2024-05-09T22:59:59.999Z"), cap(plan, null));
        assertWarnings(WARNING);
    }

    /**
     * Only a {@code WHERE} that filters what the info command reads counts.
     */
    public void testOnlyWhereAheadOfTheInfoCommandCounts() {
        TimeRange range = new TimeRange(
            Instant.parse("2024-05-10T00:00:00Z").toEpochMilli(),
            Instant.parse("2024-05-10T00:30:00Z").toEpochMilli()
        );
        String where = "WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T00:30:00Z\"";
        assertThat(queryTimeRange("TS k8s | " + where + " | FORK (METRICS_INFO) (LIMIT 1)"), equalTo(range));
        assertThat(queryTimeRange("TS k8s | FORK (" + where + " | METRICS_INFO) (LIMIT 1)"), equalTo(range));
        assertThat(queryTimeRange("TS k8s | FORK (METRICS_INFO) (" + where + " | LIMIT 1)"), equalTo(TimeRange.UNBOUNDED));
        assertThat(queryTimeRange("TS k8s | METRICS_INFO"), equalTo(TimeRange.UNBOUNDED));
        assertThat(queryTimeRange("TS k8s | " + where + " | LIMIT 1"), equalTo(TimeRange.UNBOUNDED));
    }

    /**
     * Each info command is capped on the range that it asks for. The branches of a {@code FORK} can read ranges that are days
     * apart: capped on a range that covers both, nothing would be left of the earlier one.
     */
    public void testEachInfoCommandIsCappedOnItsOwnRange() {
        String earlier = "WHERE @timestamp >= \"2024-05-10T00:00:00Z\" AND @timestamp <= \"2024-05-10T00:30:00Z\"";
        String later = "WHERE @timestamp >= \"2024-05-12T00:00:00Z\" AND @timestamp <= \"2024-05-12T00:30:00Z\"";
        String bothWithinTheCap = "TS k8s | FORK (" + earlier + " | METRICS_INFO) (" + later + " | METRICS_INFO)";
        assertThat(queryTimeRanges(bothWithinTheCap, CAP).byCommand().values(), hasSize(2));
        LogicalPlan plan = analyze(k8s(), bothWithinTheCap);
        assertSame(plan, cap(plan, null));

        // Only the command that asks for more than the cap is narrowed, to the most recent part of its own range
        String laterAndWider = "WHERE @timestamp >= \"2024-05-12T00:00:00Z\" AND @timestamp <= \"2024-05-12T05:00:00Z\"";
        String oneWider = "TS k8s | FORK (" + earlier + " | METRICS_INFO) (" + laterAndWider + " | TS_INFO)";
        plan = analyze(k8s(), oneWider);
        LogicalPlan limited = cap(plan, null);
        assertLimitedFrom(Instant.parse("2024-05-12T04:00:00Z"), limited);
        assertTrue(
            "the bound sits under TS_INFO",
            limited.collect(TsInfo.class).getFirst().anyMatch(MetricsInfoTimeRangeRewriterTests::isCap)
        );
        assertFalse(
            "METRICS_INFO is left alone",
            limited.collect(MetricsInfo.class).getFirst().anyMatch(MetricsInfoTimeRangeRewriterTests::isCap)
        );
        assertWarnings(WARNING);

        // A command with no range of its own reads the cap before now, whatever the other one asks for
        String oneWithoutARange = "TS k8s | FORK (" + earlier + " | METRICS_INFO) (TS_INFO)";
        plan = analyze(k8s(), oneWithoutARange);
        limited = cap(plan, null);
        assertLimitedFrom(NOW.minus(1, ChronoUnit.HOURS), limited);
        assertTrue(
            "the bound sits under TS_INFO",
            limited.collect(TsInfo.class).getFirst().anyMatch(MetricsInfoTimeRangeRewriterTests::isCap)
        );
        assertWarnings(WARNING);

        // The request filter narrows the range of each command
        plan = analyze(k8s(), oneWider);
        QueryBuilder until = QueryBuilders.rangeQuery("@timestamp").lte(Instant.parse("2024-05-12T02:00:00Z").toEpochMilli());
        limited = cap(plan, until);
        assertLimitedFrom(Instant.parse("2024-05-12T01:00:00Z"), limited);
        assertFalse(
            "METRICS_INFO is left alone",
            limited.collect(MetricsInfo.class).getFirst().anyMatch(MetricsInfoTimeRangeRewriterTests::isCap)
        );
        assertWarnings(WARNING);
    }

    /**
     * A command of the analyzed plan that the ranges of the query have no entry for goes by the range that covers all of them,
     * which is at least as wide as its own, rather than by no range at all and a cap that ends now.
     */
    public void testCommandThatIsNotFoundGetsTheRangeThatCoversAll() {
        TimeRange earlier = new TimeRange(
            Instant.parse("2024-05-10T00:00:00Z").toEpochMilli(),
            Instant.parse("2024-05-10T00:30:00Z").toEpochMilli()
        );
        TimeRange later = new TimeRange(
            Instant.parse("2024-05-12T00:00:00Z").toEpochMilli(),
            Instant.parse("2024-05-12T00:30:00Z").toEpochMilli()
        );
        QueryTimeRanges ranges = new QueryTimeRanges(Map.of(new NameId(), earlier, new NameId(), later));
        LogicalPlan plan = analyze(k8s(), "TS k8s | METRICS_INFO");
        assertThat(ranges.of(plan.collect(MetricsInfo.class).getFirst()), equalTo(earlier.cover(later)));
        assertLimitedFrom(Instant.parse("2024-05-11T23:30:00Z"), MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, null, ranges, NOW));
        assertWarnings(WARNING);

        assertThat(QueryTimeRanges.NONE.of(plan.collect(MetricsInfo.class).getFirst()), equalTo(TimeRange.UNBOUNDED));
    }

    /**
     * A plan that is built rather than parsed can have the same source on every command. Its info commands are still told
     * apart, as each of them has columns of its own, so that each keeps its range rather than the one that covers both.
     */
    public void testCommandsWithTheSameSourceHaveTheirOwnRange() {
        TimeRange earlier = new TimeRange(
            Instant.parse("2024-05-10T00:00:00Z").toEpochMilli(),
            Instant.parse("2024-05-10T00:30:00Z").toEpochMilli()
        );
        TimeRange later = new TimeRange(
            Instant.parse("2024-05-12T00:00:00Z").toEpochMilli(),
            Instant.parse("2024-05-12T00:30:00Z").toEpochMilli()
        );
        LogicalPlan parsed = TEST_PARSER.parseQuery("""
            TS k8s
            | FORK (WHERE @timestamp >= "2024-05-10T00:00:00Z" AND @timestamp <= "2024-05-10T00:30:00Z" | METRICS_INFO)
                   (WHERE @timestamp >= "2024-05-12T00:00:00Z" AND @timestamp <= "2024-05-12T00:30:00Z" | METRICS_INFO)
            """);
        LogicalPlan built = parsed.transformUp(MetricsInfo.class, info -> new MetricsInfo(Source.EMPTY, info.child()));
        QueryTimeRanges ranges = MetricsInfoTimeRangeRewriter.queryTimeRanges(built, CAP, TEST_CFG, new EsqlFunctionRegistry());
        assertThat(ranges.byCommand().values(), containsInAnyOrder(earlier, later));
        for (MetricsInfo info : built.collect(MetricsInfo.class)) {
            assertThat(ranges.of(info), not(equalTo(earlier.cover(later))));
        }
    }

    /**
     * A command ahead of a {@code FORK} is part of each of its branches, and still one command with one range.
     */
    public void testCommandAheadOfForkHasOneRange() {
        String query = """
            TS k8s
            | WHERE @timestamp >= "2024-05-10T00:00:00Z" AND @timestamp <= "2024-05-10T00:30:00Z"
            | METRICS_INFO
            | FORK (WHERE metric_type == "gauge") (WHERE metric_type == "counter")
            """;
        assertThat(
            queryTimeRanges(query, CAP).byCommand().values(),
            contains(
                new TimeRange(Instant.parse("2024-05-10T00:00:00Z").toEpochMilli(), Instant.parse("2024-05-10T00:30:00Z").toEpochMilli())
            )
        );
        LogicalPlan plan = analyze(k8s(), query);
        assertSame(plan, cap(plan, null));
    }

    public void testOtherCommandsAreNotLimited() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | LIMIT 10");
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, WIDE_RANGE, QueryTimeRanges.NONE, NOW));
        assertSame(plan, MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, null, QueryTimeRanges.NONE, NOW));
    }

    /**
     * Only the relations the info command reads are capped. The other FORK branch reads the same index and keeps its range.
     */
    public void testOnlyTheInfoCommandIsLimited() {
        LogicalPlan plan = analyze(k8s(), "TS k8s | FORK (METRICS_INFO) (LIMIT 1)");
        LogicalPlan limited = MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, null, QueryTimeRanges.NONE, NOW);
        assertLimitedFrom(NOW.minus(1, ChronoUnit.HOURS), limited);
        MetricsInfo metricsInfo = limited.collect(MetricsInfo.class).getFirst();
        assertTrue("the bound sits under the info command", metricsInfo.anyMatch(Filter.class::isInstance));
        assertWarnings(WARNING);
    }

    public void testDateNanosTimestamp() {
        LogicalPlan plan = analyze(analyzer().addK8sDateNanos(), "TS datenanos-k8s | METRICS_INFO");
        LogicalPlan limited = MetricsInfoTimeRangeRewriter.capTimeRange(plan, CAP, null, QueryTimeRanges.NONE, NOW);
        Literal bound = lowerBound(limited);
        assertThat(bound.value(), equalTo(ChronoUnit.NANOS.between(Instant.EPOCH, NOW.minus(1, ChronoUnit.HOURS))));
        assertWarnings(WARNING);
    }

    /**
     * A range between two instants, as the exact epoch millis that the range query uses for a number.
     */
    private static QueryBuilder range(Instant from, Instant to) {
        return QueryBuilders.rangeQuery("@timestamp").gte(from.toEpochMilli()).lte(to.toEpochMilli());
    }

    private TestAnalyzer k8s() {
        return analyzer().addK8s();
    }

    /**
     * Parses the query once, reads the ranges of its info commands from the parsed plan and analyzes that plan, the way that the
     * session does. The ranges are kept for {@link #cap}: a command is found by the ids that parsing gave its columns, which
     * parsing the query again would not give it.
     */
    private LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        LogicalPlan parsed = analyzer.resolveViewsAndInSubqueries(TEST_PARSER.parseQuery(query));
        QueryTimeRanges ranges = MetricsInfoTimeRangeRewriter.queryTimeRanges(parsed, CAP, TEST_CFG, new EsqlFunctionRegistry());
        LogicalPlan plan = analyzer.buildAnalyzer().analyze(parsed);
        // The analyzer warns about the missing LIMIT, which has nothing to do with the time range
        takeResponseWarnings();
        queryTimeRanges.put(plan, ranges);
        return plan;
    }

    /**
     * The time range that a query with one info command asks for with a {@code WHERE}, and no range for a query without one.
     */
    private static TimeRange queryTimeRange(String query) {
        Collection<TimeRange> ranges = queryTimeRanges(query, CAP).byCommand().values();
        assertThat(ranges.size(), lessThanOrEqualTo(1));
        return ranges.stream().findFirst().orElse(TimeRange.UNBOUNDED);
    }

    /**
     * The time range that the query asks for with a {@code WHERE} ahead of each info command, which the session reads from
     * the parsed plan.
     */
    private static QueryTimeRanges queryTimeRanges(String query, TimeValue maxTimeRange) {
        return MetricsInfoTimeRangeRewriter.queryTimeRanges(
            TEST_PARSER.parseQuery(query),
            maxTimeRange,
            TEST_CFG,
            new EsqlFunctionRegistry()
        );
    }

    /**
     * Caps a plan from {@link #analyze} on the ranges that its query asks for with a {@code WHERE}.
     */
    private LogicalPlan cap(LogicalPlan analyzed, QueryBuilder requestFilter) {
        return MetricsInfoTimeRangeRewriter.capTimeRange(analyzed, CAP, requestFilter, queryTimeRanges.get(analyzed), NOW);
    }

    private static void assertLimitedFrom(Instant from, LogicalPlan limited) {
        assertThat(lowerBound(limited).value(), equalTo(from.toEpochMilli()));
    }

    /**
     * Whether this is the bound that the limit adds: a filter with a date for the least {@code @timestamp}, right above the
     * source. A {@code WHERE} of the query can sit there too, with its dates still as they are written in the query.
     */
    private static boolean isCap(LogicalPlan plan) {
        return plan instanceof Filter filter
            && filter.child() instanceof EsRelation
            && filter.condition() instanceof GreaterThanOrEqual condition
            && condition.right() instanceof Literal bound
            && bound.dataType() != DataType.KEYWORD;
    }

    /**
     * The bound that the limit added on {@code @timestamp}, sitting right above the source of the info command.
     */
    private static Literal lowerBound(LogicalPlan limited) {
        List<Filter> filters = limited.collect(Filter.class, MetricsInfoTimeRangeRewriterTests::isCap);
        assertThat(filters, hasSize(1));
        Filter filter = filters.get(0);
        assertThat(filter.condition(), instanceOf(GreaterThanOrEqual.class));
        GreaterThanOrEqual condition = (GreaterThanOrEqual) filter.condition();
        assertThat(((NamedExpression) condition.left()).name(), equalTo(MetadataAttribute.TIMESTAMP_FIELD));
        assertThat(condition.right(), instanceOf(Literal.class));
        return (Literal) condition.right();
    }
}
