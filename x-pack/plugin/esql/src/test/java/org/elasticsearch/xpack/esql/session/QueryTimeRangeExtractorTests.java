/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.RequestedTimeRange;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.BoundSemantics;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.session.QueryTimeRangeExtractor.TimeRange;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;

public class QueryTimeRangeExtractorTests extends ESTestCase {

    private static final long NOW = TEST_CFG.now().toEpochMilli();
    private static final long MINUTES_15 = Duration.ofMinutes(15).toMillis();
    private static final long T1 = Instant.parse("2024-05-01T00:00:00Z").toEpochMilli();
    private static final long T2 = Instant.parse("2024-05-02T00:00:00Z").toEpochMilli();

    public void testNoTimeRange() {
        assertRanges("FROM logs", Map.of("logs", TimeRange.UNBOUNDED));
        assertRanges("FROM logs | WHERE level == \"error\"", Map.of("logs", TimeRange.UNBOUNDED));
        assertRanges("ROW a = 1", Map.of());
        assertThat(
            QueryTimeRangeExtractor.extract(TEST_PARSER.parseQuery("FROM logs | LIMIT 1"), TEST_CFG, new EsqlFunctionRegistry()),
            anEmptyMap()
        );
    }

    public void testComparisons() {
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\"", T1, null);
        assertRange("@timestamp > \"2024-05-01T00:00:00Z\"", TimeRange.from(T1, true));
        assertRange("@timestamp <= \"2024-05-01T00:00:00Z\"", null, T1);
        assertRange("@timestamp < \"2024-05-01T00:00:00Z\"", TimeRange.to(T1, true));
        assertRange("@timestamp == \"2024-05-01T00:00:00Z\"", T1, T1);
        // With the constant on the left the comparison reads the other way around.
        assertRange("\"2024-05-01T00:00:00Z\" <= @timestamp", T1, null);
        assertRange("\"2024-05-01T00:00:00Z\" > @timestamp", TimeRange.to(T1, true));
        assertRange("\"2024-05-01T00:00:00Z\" < @timestamp", TimeRange.from(T1, true));
    }

    /**
     * A comparison that leaves the constant out makes for an exclusive end, unless the constant is some nanoseconds into its
     * millisecond: the millisecond that it is rounded down to is then partly within the range.
     */
    public void testExclusiveEnds() {
        for (String date : new String[] {
            "\"2024-05-01T00:00:00Z\"",
            "\"2024-05-01T00:00:00.000Z\"::datetime",
            "TO_DATETIME(" + T1 + ")",
            "\"2024-05-01T00:00:00Z\"::date_nanos",
            "TO_DATE_NANOS(" + T1 + "000000)",
            "DATE_TRUNC(1 day, \"2024-05-01T13:14:15Z\")",
            "\"2024-05-02T00:00:00Z\" - 1 day" }) {
            assertRange("@timestamp > " + date, TimeRange.from(T1, true));
            assertRange("@timestamp < " + date, TimeRange.to(T1, true));
            assertRange(date + " < @timestamp", TimeRange.from(T1, true));
            assertRange("@timestamp >= " + date, T1, null);
            assertRange("@timestamp <= " + date, null, T1);
        }
        for (String date : new String[] {
            "\"2024-05-01T00:00:00.000000001Z\"",
            "\"2024-05-01T00:00:00.000999999Z\"::date_nanos",
            "TO_DATE_NANOS(" + T1 + "000001)" }) {
            assertRange("@timestamp > " + date, T1, null);
            assertRange("@timestamp < " + date, null, T1);
        }
        assertRange("@timestamp > NOW() - 15 minutes AND @timestamp < NOW()", new TimeRange(NOW - MINUTES_15, NOW, true, true));
        // A date that nanoseconds cannot hold is not known to be a whole millisecond
        assertRange("@timestamp > \"1969-05-01T00:00:00Z\"", Instant.parse("1969-05-01T00:00:00Z").toEpochMilli(), null);
    }

    /** Of two conditions on the same end, the narrower one decides whether a conjunction is exclusive, the wider one a disjunction. */
    public void testExclusiveEndsOfConjunctionsAndDisjunctions() {
        String gt1 = "@timestamp > \"2024-05-01T00:00:00Z\"";
        String gte1 = "@timestamp >= \"2024-05-01T00:00:00Z\"";
        String gt2 = "@timestamp > \"2024-05-02T00:00:00Z\"";
        String gte2 = "@timestamp >= \"2024-05-02T00:00:00Z\"";
        String lt1 = "@timestamp < \"2024-05-01T00:00:00Z\"";
        String lte1 = "@timestamp <= \"2024-05-01T00:00:00Z\"";
        String lt2 = "@timestamp < \"2024-05-02T00:00:00Z\"";
        String lte2 = "@timestamp <= \"2024-05-02T00:00:00Z\"";

        assertRange(gt1 + " AND " + lt2, new TimeRange(T1, T2, true, true));
        assertRange(gt1 + " AND " + lte2, new TimeRange(T1, T2, true, false));
        assertRange(gte1 + " AND " + lt2, new TimeRange(T1, T2, false, true));
        // The same end twice: leaving it out once leaves it out of a conjunction, and keeping it once keeps it in a disjunction.
        assertRange(gt1 + " AND " + gte1, TimeRange.from(T1, true));
        assertRange(gte1 + " AND " + gt1, TimeRange.from(T1, true));
        assertRange(lt2 + " AND " + lte2, TimeRange.to(T2, true));
        assertRange(gt1 + " OR " + gte1, T1, null);
        assertRange(gt1 + " OR " + gt1, TimeRange.from(T1, true));
        assertRange(lt2 + " OR " + lte2, null, T2);
        assertRange(lt2 + " OR " + lt2, TimeRange.to(T2, true));
        // Different ends: the one that the range ends up with says whether it is exclusive.
        assertRange(gt1 + " AND " + gte2, T2, null);
        assertRange(gte1 + " AND " + gt2, TimeRange.from(T2, true));
        assertRange(lt1 + " AND " + lte2, TimeRange.to(T1, true));
        assertRange(lte1 + " AND " + lt2, null, T1);
        assertRange(gt1 + " OR " + gte2, TimeRange.from(T1, true));
        assertRange(gte1 + " OR " + gt2, T1, null);
        assertRange(lt1 + " OR " + lte2, null, T2);
        assertRange(lte1 + " OR " + lt2, TimeRange.to(T2, true));
        assertRange(
            "(" + gt1 + " AND @timestamp < \"2024-05-01T12:00:00Z\") OR (" + gte2 + " AND " + lte2 + ")",
            new TimeRange(T1, T2, true, false)
        );
        // A side that no date is within adds nothing, see testEmptyRanges.
        assertRange("(" + gt1 + " AND " + lt1 + ") OR (" + gte2 + " AND " + lte2 + ")", T2, T2);
        // An end that a disjunction leaves open is not exclusive either.
        assertRange(gt1 + " OR " + lt2, null, null);
        assertThat(new TimeRange(null, null, true, true), equalTo(TimeRange.UNBOUNDED));
        assertThat(TimeRange.from(T1, true).cover(TimeRange.to(T2, true)), equalTo(TimeRange.UNBOUNDED));
        assertThat(TimeRange.from(T1, true).intersect(TimeRange.UNBOUNDED), equalTo(TimeRange.from(T1, true)));
        assertThat(TimeRange.UNBOUNDED.intersect(TimeRange.to(T2, true)), equalTo(TimeRange.to(T2, true)));
    }

    public void testNow() {
        assertRange("@timestamp >= NOW() - 15 minutes AND @timestamp <= NOW()", NOW - MINUTES_15, NOW);
        assertRange("@timestamp >= now() - 15 minutes", NOW - MINUTES_15, null);
        assertRange("@timestamp >= NOW() - 1 hour - 15 minutes", NOW - Duration.ofMinutes(75).toMillis(), null);
        assertRange("@timestamp <= NOW() + 15 minutes", null, NOW + MINUTES_15);
        assertRange("@timestamp <= 15 minutes + NOW()", null, NOW + MINUTES_15);
        assertRange("@timestamp >= NOW() - 1 month", TEST_CFG.now().atZone(ZoneOffset.UTC).minusMonths(1).toInstant().toEpochMilli(), null);
    }

    public void testDateArithmeticOnStrings() {
        assertRange("@timestamp >= \"2024-05-02T00:00:00Z\" - 1 day", T1, null);
    }

    public void testCasts() {
        for (String date : new String[] {
            "\"2024-05-01T00:00:00Z\"::datetime",
            "\"2024-05-01T00:00:00Z\"::date",
            "TO_DATETIME(\"2024-05-01T00:00:00Z\")",
            "to_dt(\"2024-05-01T00:00:00Z\")",
            T1 + "::datetime",
            "TO_DATETIME(" + T1 + ")",
            "\"2024-05-01T00:00:00Z\"::datetime::datetime",
            // Nanoseconds are rounded down to the millisecond.
            "\"2024-05-01T00:00:00.000999999Z\"::date_nanos",
            "TO_DATE_NANOS(\"2024-05-01T00:00:00.000000001Z\")",
            "TO_DATE_NANOS(" + T1 + "000001)",
            "\"2024-05-01T00:00:00Z\"::datetime::date_nanos",
            "(\"2024-05-02T00:00:00Z\"::datetime - 1 day)::date_nanos" }) {
            assertRange("@timestamp >= " + date, T1, null);
            assertRange("@timestamp <= " + date, null, T1);
        }
        assertRange("@timestamp >= NOW()::datetime - 15 minutes", NOW - MINUTES_15, null);
        // Nanoseconds do not go back beyond the epoch.
        assertRange("@timestamp >= TO_DATE_NANOS(-1)", null, null);
    }

    public void testDateTrunc() {
        long today = TEST_CFG.now().atZone(ZoneOffset.UTC).truncatedTo(ChronoUnit.DAYS).toInstant().toEpochMilli();
        assertRange("@timestamp >= DATE_TRUNC(1 day, NOW())", today, null);
        assertRange("@timestamp >= date_trunc(1 day, NOW()) - 1 day", today - Duration.ofDays(1).toMillis(), null);
        assertRange("@timestamp >= DATE_TRUNC(1 day, NOW() - 1 day)", today - Duration.ofDays(1).toMillis(), null);
        assertRange("@timestamp >= DATE_TRUNC(1 day, \"2024-05-01T13:14:15Z\")", T1, null);
        assertRange("@timestamp < DATE_TRUNC(1 hour, \"2024-05-01T00:59:59Z\"::datetime)", TimeRange.to(T1, true));
        assertRange("@timestamp >= DATE_TRUNC(1 month, \"2024-05-17T13:14:15Z\")", T1, null);
        assertRange("@timestamp >= DATE_TRUNC(1 day, TO_DATE_NANOS(\"2024-05-01T13:14:15.123456789Z\"))", T1, null);
    }

    public void testDateParse() {
        assertRange("@timestamp >= DATE_PARSE(\"2024-05-01T00:00:00Z\")", T1, null);
        assertRange("@timestamp >= DATE_PARSE(\"yyyy-MM-dd\", \"2024-05-01\")", T1, null);
        assertRange("@timestamp <= date_parse(\"dd/MM/yyyy HH:mm\", \"02/05/2024 00:00\")", null, T2);
        assertRange("@timestamp >= DATE_PARSE(\"yyyy-MM-dd\", \"2024-05-02\") - 1 day", T1, null);
        assertRange("@timestamp >= DATE_TRUNC(1 month, DATE_PARSE(\"yyyy-MM-dd\", \"2024-05-17\"))", T1, null);
        // Neither a date that does not match the pattern, nor one that is not a constant, nor the options are understood.
        assertRange("@timestamp >= DATE_PARSE(\"yyyy-MM-dd\", \"01/05/2024\")", null, null);
        assertRange("@timestamp >= DATE_PARSE(\"not a pattern\", \"2024-05-01\")", null, null);
        assertRange("@timestamp >= DATE_PARSE(\"yyyy-MM-dd\", other_string)", null, null);
        assertRange("@timestamp >= DATE_PARSE(other_pattern, \"2024-05-01\")", null, null);
        assertRange("@timestamp >= DATE_PARSE(\"yyyy-MM-dd\", \"2024-05-01\", {\"time_zone\": \"Europe/Athens\"})", null, null);
    }

    /**
     * {@code DATE_TRUNC(interval, @timestamp)} is never after {@code @timestamp}, and at most to the end of its bucket before.
     */
    public void testTruncatedTimestamp() {
        long endOfT1Day = T2 - 1;
        long noon = T1 + Duration.ofHours(12).toMillis();
        assertRange("DATE_TRUNC(1 day, @timestamp) == \"2024-05-01T00:00:00Z\"", T1, endOfT1Day);
        assertRange("\"2024-05-01T00:00:00Z\" == date_trunc(1 day, @timestamp)", T1, endOfT1Day);
        assertRange("DATE_TRUNC(1 day, @timestamp) >= \"2024-05-01T00:00:00Z\"", T1, null);
        // A date is never before its truncation, so it is after whatever its truncation is after.
        assertRange("DATE_TRUNC(1 day, @timestamp) > \"2024-05-01T00:00:00Z\"", TimeRange.from(T1, true));
        assertRange("DATE_TRUNC(1 day, @timestamp) > \"2024-05-01T00:00:00.000000001Z\"", T1, null);
        assertRange("\"2024-05-01T12:00:00Z\" < DATE_TRUNC(1 day, @timestamp)", TimeRange.from(noon, true));
        assertRange("DATE_TRUNC(1 day, @timestamp) <= \"2024-05-01T00:00:00Z\"", null, endOfT1Day);
        assertRange("\"2024-05-01T00:00:00Z\" >= DATE_TRUNC(1 day, @timestamp)", null, endOfT1Day);
        // Before the start of a bucket is before the bucket: a date within it truncates to its start, which does not match.
        assertRange("DATE_TRUNC(1 day, @timestamp) < \"2024-05-01T00:00:00Z\"", null, T1 - 1);
        assertRange("\"2024-05-01T00:00:00Z\" > DATE_TRUNC(1 day, @timestamp)", null, T1 - 1);
        assertRange("DATE_TRUNC(1 day, @timestamp) < TO_DATETIME(\"2024-05-01T00:00:00Z\")", null, T1 - 1);
        assertRange("DATE_TRUNC(1 day, @timestamp) < TO_DATE_NANOS(\"2024-05-01T00:00:00Z\")", null, T1 - 1);
        // Not so when the constant is within the bucket, even by a nanosecond: the start of the bucket is before it.
        assertRange("DATE_TRUNC(1 day, @timestamp) < \"2024-05-01T12:00:00Z\"", null, endOfT1Day);
        assertRange("DATE_TRUNC(1 day, @timestamp) < \"2024-05-01T00:00:00.000000001Z\"", null, endOfT1Day);
        assertRange("DATE_TRUNC(1 day, @timestamp) < TO_DATE_NANOS(\"2024-05-01T00:00:00.000000001Z\")", null, endOfT1Day);
        assertRange("\"2024-05-01T00:00:00Z\" <= DATE_TRUNC(1 day, @timestamp)", T1, null);
        // A constant within a bucket: no truncated date equals it, the range just must not be narrower than that.
        assertRange("DATE_TRUNC(1 day, @timestamp) <= \"2024-05-01T12:00:00Z\"", null, endOfT1Day);
        assertRange("DATE_TRUNC(1 day, @timestamp) >= \"2024-05-01T12:00:00Z\"", noon, null);
        assertRange("DATE_TRUNC(1 day, @timestamp) == \"2024-05-01T12:00:00Z\"", noon, endOfT1Day);
        assertRange(
            "DATE_TRUNC(1 month, @timestamp) == \"2024-05-01T00:00:00Z\"",
            T1,
            Instant.parse("2024-06-01T00:00:00Z").toEpochMilli() - 1
        );
        assertRange(
            "DATE_TRUNC(1 hour, @timestamp) >= DATE_TRUNC(1 hour, NOW() - 1 hour) AND level == \"error\"",
            TEST_CFG.now().atZone(ZoneOffset.UTC).truncatedTo(ChronoUnit.HOURS).minusHours(1).toInstant().toEpochMilli(),
            null
        );

        assertRange("DATE_TRUNC(1 day, other_date) == \"2024-05-01T00:00:00Z\"", null, null);
        assertRange("DATE_TRUNC(other_span, @timestamp) == \"2024-05-01T00:00:00Z\"", null, null);
        assertRange("DATE_TRUNC(1 day, @timestamp) == DATE_TRUNC(1 day, other_date)", null, null);
        assertRange("DATE_TRUNC(1 day, @timestamp) != \"2024-05-01T00:00:00Z\"", null, null);
        assertRange("DATE_TRUNC(1 day, DATE_TRUNC(1 hour, @timestamp)) == \"2024-05-01T00:00:00Z\"", null, null);
    }

    public void testTRange() {
        assertRange("TRANGE(15 minutes)", NOW - MINUTES_15, NOW);
        // The start is left out, unless it is some nanoseconds into its millisecond.
        TimeRange afterT1 = new TimeRange(T1, T2, true, false);
        assertRange("TRANGE(\"2024-05-01T00:00:00Z\", \"2024-05-02T00:00:00Z\")", afterT1);
        assertRange("TRANGE(" + T1 + ", " + T2 + ")", afterT1);
        assertRange("TRANGE(TO_DATETIME(\"2024-05-01T00:00:00Z\"), TO_DATETIME(\"2024-05-02T00:00:00Z\"))", afterT1);
        assertRange("TRANGE(TO_DATE_NANOS(\"2024-05-01T00:00:00Z\"), TO_DATE_NANOS(\"2024-05-02T00:00:00Z\"))", afterT1);
        assertRange("TRANGE(\"2024-05-01T00:00:00.000000001Z\", \"2024-05-02T00:00:00.000000001Z\")", T1, T2);
        assertRange("TRANGE(15 minutes) AND level == \"error\"", NOW - MINUTES_15, NOW);
    }

    public void testConjunctions() {
        // Any other condition in a conjunction only narrows the result further.
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\" AND level == \"error\"", T1, null);
        assertRange("level == \"error\" AND (host LIKE \"a*\" AND @timestamp <= \"2024-05-02T00:00:00Z\")", null, T2);
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\" AND @timestamp >= \"2024-05-02T00:00:00Z\"", T2, null);
    }

    public void testDisjunctions() {
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\" OR @timestamp >= \"2024-05-02T00:00:00Z\"", T1, null);
        assertRange(
            "(@timestamp >= \"2024-05-01T00:00:00Z\" AND @timestamp <= \"2024-05-01T00:00:00Z\")"
                + " OR (@timestamp >= \"2024-05-02T00:00:00Z\" AND @timestamp <= \"2024-05-02T00:00:00Z\")",
            T1,
            T2
        );
        // One side open on an end leaves that end open.
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\" OR @timestamp <= \"2024-05-02T00:00:00Z\"", null, null);
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\" OR level == \"error\"", null, null);
    }

    public void testUnsupportedConditions() {
        assertRange("NOT (@timestamp >= \"2024-05-01T00:00:00Z\")", null, null);
        assertRange("@timestamp != \"2024-05-01T00:00:00Z\"", null, null);
        assertRange("@timestamp >= \"not a date\"", null, null);
        assertRange("@timestamp >= other_date", null, null);
        assertRange("@timestamp >= DATE_TRUNC(1 day, other_date)", null, null);
        assertRange("@timestamp >= DATE_TRUNC(other_span, NOW())", null, null);
        assertRange("@timestamp >= other_date::datetime", null, null);
        assertRange("@timestamp >= \"not a date\"::datetime", null, null);
        assertRange("@timestamp >= TO_LONG(\"2024-05-01T00:00:00Z\")", null, null);
        assertRange("@timestamp >= NOW() - other_span", null, null);
        assertRange("other_date >= NOW() - 15 minutes", null, null);
        assertRange("@timestamp IS NOT NULL", null, null);
    }

    public void testSources() {
        TimeRange from = new TimeRange(T1, null);
        String filter = " | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"";
        assertRanges("FROM logs-*" + filter, Map.of("logs-*", from));
        // The patterns of one FROM are resolved together, and so are filtered together.
        assertRanges("FROM logs-*, metrics-*,-metrics-old" + filter, Map.of("logs-*,metrics-*,-metrics-old", from));
        assertRanges("FROM remote:logs-*, *:metrics" + filter, Map.of("remote:logs-*,*:metrics", from));
        assertRanges("FROM <logs-{now/d}>" + filter, Map.of("<logs-{now/d}>", from));
        assertRanges("FROM logs METADATA _id, _index" + filter, Map.of("logs", from));
        assertRanges("TS metrics" + filter, Map.of("metrics", from));
        assertRanges("ROW @timestamp = NOW()" + filter, Map.of());
        assertRanges("SHOW INFO | WHERE version IS NOT NULL", Map.of());
    }

    public void testNestedSubqueries() {
        assertRanges(
            "FROM (FROM (FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\") | WHERE level == \"error\"), "
                + "(FROM metrics, (FROM traces | WHERE @timestamp >= \"2024-05-02T00:00:00Z\" | LIMIT 5) | DROP lost.*) "
                + "| WHERE @timestamp <= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, T2), "metrics", new TimeRange(null, T2), "traces", new TimeRange(T2, null))
        );
        // Whatever the subquery does to its rows after its own filter, that filter still applies to the index.
        assertRanges(
            "FROM (FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | STATS c = COUNT(*) BY @timestamp), metrics "
                + "| WHERE @timestamp <= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, null), "metrics", new TimeRange(null, T2))
        );
        assertRanges(
            "FROM (FROM logs | EVAL @timestamp = other_date), (FROM metrics | RENAME other_date AS @timestamp) "
                + "| WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
            Map.of("logs", TimeRange.UNBOUNDED, "metrics", TimeRange.UNBOUNDED)
        );
        // The same pattern read by a subquery and by the query itself.
        assertRanges(
            "FROM logs, (FROM logs | WHERE @timestamp >= \"2024-05-02T00:00:00Z\") | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, null))
        );
    }

    public void testNestedConditions() {
        String from = "@timestamp >= \"2024-05-01T00:00:00Z\"";
        String to = "@timestamp <= \"2024-05-02T00:00:00Z\"";
        String other = "level == \"error\"";
        assertRange("(" + from + " AND (" + other + " AND (" + to + " AND host IS NOT NULL)))", T1, T2);
        assertRange(from + " AND (" + other + " OR (" + to + " AND " + other + "))", T1, null);
        assertRange("(" + from + " OR " + other + ") AND (" + to + " OR " + other + ")", null, null);
        assertRange("(" + from + " OR " + other + ") AND " + to, null, T2);
        assertRange("(" + from + " AND " + other + ") OR (" + from + " AND " + to + ")", T1, null);
        assertRange("(" + from + " AND " + to + ") OR (" + to + " AND " + from + " AND " + other + ")", T1, T2);
        assertRange(from + " AND NOT (" + to + ")", T1, null);
        assertRange("NOT (" + from + " AND " + to + ") AND " + to, null, T2);
        assertRange("(TRANGE(15 minutes) OR " + from + ") AND " + to, Math.min(T1, NOW - MINUTES_15), T2);
        // Ranges that do not overlap leave an empty range, which no index matches.
        assertRange("@timestamp >= \"2024-05-02T00:00:00Z\" AND @timestamp <= \"2024-05-01T00:00:00Z\"", T2, T1);
    }

    /** A range that no date is within has nothing for a disjunction, or for another read of the pattern, to cover. */
    public void testEmptyRanges() {
        String from = "@timestamp >= \"2024-05-01T00:00:00Z\"";
        String to = "@timestamp <= \"2024-05-02T00:00:00Z\"";
        String before = "@timestamp < \"2024-05-02T00:00:00Z\"";
        // Its ends are later than the other range, which covering them would stretch to the 4th.
        String inverted = "@timestamp >= \"2024-05-05T00:00:00Z\" AND @timestamp <= \"2024-05-04T00:00:00Z\"";
        // A single millisecond that is left out, which covering would put back as the end of the other range.
        String leftOut = "@timestamp > \"2024-05-02T00:00:00Z\" AND @timestamp <= \"2024-05-02T00:00:00Z\"";

        long day = T2 - T1;
        TimeRange invertedRange = new TimeRange(T2 + 3 * day, T2 + 2 * day);
        assertTrue(invertedRange.isEmpty());
        assertRange(inverted, invertedRange);
        TimeRange leftOutRange = new TimeRange(T2, T2, true, false);
        assertTrue(leftOutRange.isEmpty());
        assertRange(leftOut, leftOutRange);
        assertTrue(new TimeRange(T2, T2, false, true).isEmpty());
        assertRange("@timestamp >= \"2024-05-02T00:00:00Z\" AND " + before, new TimeRange(T2, T2, false, true));

        // A single millisecond, an open end and an exclusive end with time ahead of it are not empty.
        assertFalse(new TimeRange(T2, T2).isEmpty());
        assertFalse(new TimeRange(T1, T2, true, true).isEmpty());
        assertFalse(TimeRange.from(T2, true).isEmpty());
        assertFalse(TimeRange.to(T1, true).isEmpty());
        assertFalse(TimeRange.UNBOUNDED.isEmpty());

        assertRange("(" + inverted + ") OR (" + from + " AND " + to + ")", T1, T2);
        assertRange("(" + from + " AND " + to + ") OR (" + inverted + ")", T1, T2);
        assertRange("(" + leftOut + ") OR (" + from + " AND " + before + ")", new TimeRange(T1, T2, false, true));
        // Empty on both sides stays empty, and narrowing an empty range does too.
        assertTrue(invertedRange.cover(leftOutRange).isEmpty());
        assertTrue(leftOutRange.cover(invertedRange).isEmpty());
        assertTrue(invertedRange.intersect(new TimeRange(T1, null)).isEmpty());
        // What is not known to be empty still widens the range.
        assertRange("(" + inverted + ") OR level == \"error\"", null, null);

        // A pattern that is read twice is resolved with the range of the read that can have rows.
        assertRanges(
            "FROM (FROM logs | WHERE " + inverted + "), (FROM logs | WHERE " + from + " AND " + to + ")",
            Map.of("logs", new TimeRange(T1, T2))
        );
    }

    public void testFiltersAcrossCommands() {
        assertRanges(
            "FROM logs | WHERE level == \"error\" | EVAL a = 1 | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | DROP lost.* "
                + "| RENAME level AS severity | SORT @timestamp | WHERE @timestamp <= \"2024-05-02T00:00:00Z\" | KEEP @timestamp "
                + "| LIMIT 10 | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, T2))
        );
        // The filter below the command that resets the range still counts, the one above does not.
        assertRanges(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | EVAL @timestamp = other_date "
                + "| WHERE @timestamp <= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, null))
        );
    }

    public void testConsecutiveFilters() {
        assertRanges(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | WHERE level == \"error\" "
                + "| WHERE @timestamp <= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, T2))
        );
    }

    public void testCommandsThatKeepTheRange() {
        for (String command : new String[] {
            "EVAL a = level",
            "KEEP @timestamp, level",
            "DROP lost.*",
            "RENAME level AS severity",
            "SORT level" }) {
            assertRanges(
                "FROM logs | " + command + " | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
                Map.of("logs", new TimeRange(T1, null))
            );
        }
    }

    /**
     * A filter that comes after one of these commands does not filter the rows of the index: the command either depends on
     * the other rows it reads or may have redefined {@code @timestamp}.
     */
    public void testCommandsThatResetTheRange() {
        for (String command : new String[] {
            "LIMIT 10",
            "SORT level | LIMIT 10",
            "STATS @timestamp = MAX(@timestamp)",
            "INLINE STATS m = MAX(@timestamp)",
            "EVAL @timestamp = other_date",
            "EVAL a = 1, @timestamp = other_date",
            "RENAME other_date AS @timestamp",
            "MV_EXPAND @timestamp",
            "LOOKUP JOIN lookup_index ON level",
            "ENRICH policy ON level",
            "GROK message \"%{WORD:@timestamp}\"",
            "DISSECT message \"%{@timestamp} %{rest}\"" }) {
            assertRanges("FROM logs | " + command + " | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"", Map.of("logs", TimeRange.UNBOUNDED));
        }
    }

    /** The commands that extract columns from a string keep the range, unless they extract the timestamp. */
    public void testExtractingCommandsKeepTheRange() {
        for (String command : new String[] { "GROK message \"%{WORD:level}\"", "DISSECT message \"%{level} %{rest}\"" }) {
            assertRanges(
                "FROM logs | " + command + " | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
                Map.of("logs", new TimeRange(T1, null))
            );
        }
    }

    public void testFilterBelowOtherCommands() {
        assertRanges(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | STATS c = COUNT(*) BY level | SORT c DESC | LIMIT 3",
            Map.of("logs", new TimeRange(T1, null))
        );
    }

    public void testLookupIndexIsLeftAlone() {
        assertRanges(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | LOOKUP JOIN lookup_index ON level",
            Map.of("logs", new TimeRange(T1, null))
        );
    }

    public void testSubqueries() {
        // The filter on the union applies to each branch, on top of the filters of the branch itself.
        assertRanges(
            "FROM logs, (FROM metrics | WHERE @timestamp <= \"2024-05-02T00:00:00Z\"), (FROM traces | STATS BY @timestamp) "
                + "| WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1, null), "metrics", new TimeRange(T1, T2), "traces", TimeRange.UNBOUNDED)
        );
    }

    public void testPatternReadMoreThanOnce() {
        assertRanges(
            "FROM (FROM logs | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"), "
                + "(FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" AND @timestamp <= \"2024-05-02T00:00:00Z\")",
            Map.of("logs", new TimeRange(T1, null))
        );
        assertRanges(
            "FROM (FROM logs | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"), (FROM logs | WHERE level == \"error\")",
            Map.of("logs", TimeRange.UNBOUNDED)
        );
    }

    public void testFork() {
        assertRanges(
            "FROM logs | FORK (WHERE level == \"error\") (WHERE level == \"warn\") | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"",
            Map.of("logs", TimeRange.UNBOUNDED)
        );
        assertRanges(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | FORK (WHERE level == \"error\") (WHERE level == \"warn\")",
            Map.of("logs", new TimeRange(T1, null))
        );
    }

    public void testTimeSeries() {
        assertRanges(
            "TS metrics | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" | STATS MAX(RATE(requests)) BY host",
            Map.of("metrics", new TimeRange(T1, null))
        );
    }

    /**
     * A PromQL query reads the samples between its start and its end, and as far before the start as it looks back for:
     * the range of a range selector, the lookback of an instant selector, a step, and the offsets of its selectors.
     */
    public void testPromql() {
        String ends = "start=\"2024-05-01T00:00:00Z\" end=\"2024-05-02T00:00:00Z\" ";
        long minutes = Duration.ofMinutes(1).toMillis();
        assertPromqlRange("step=1m " + ends + "(avg(foo))", T1 - 5 * minutes, T2);
        assertPromqlRange("step=10m " + ends + "(avg(foo))", T1 - 10 * minutes, T2);
        assertPromqlRange("step=1m " + ends + "(sum(rate(foo[30m])))", T1 - 30 * minutes, T2);
        assertPromqlRange("step=1m " + ends + "(sum(rate(foo[30m])) / sum(rate(bar[2h])))", T1 - 120 * minutes, T2);
        // An instant query, whose start and end are the same.
        assertPromqlRange("time=\"2024-05-01T00:00:00Z\" (avg(foo))", T1 - 5 * minutes, T1);
        assertPromqlRange("time=\"2024-05-01T00:00:00Z\" (foo[30m])", T1 - 30 * minutes, T1);
    }

    public void testPromqlOffsets() {
        String ends = "step=1m start=\"2024-05-01T00:00:00Z\" end=\"2024-05-02T00:00:00Z\" ";
        long minutes = Duration.ofMinutes(1).toMillis();
        // The range covers every selector, so it reaches back for the largest offset and ends with the smallest.
        assertPromqlRange(ends + "(avg(foo offset 1h))", T1 - 65 * minutes, T2);
        assertPromqlRange(ends + "(foo - foo offset 1d)", T1 - (24 * 60 + 5) * minutes, T2);
        assertPromqlRange(ends + "(sum(rate(foo[30m] offset 1h)))", T1 - 90 * minutes, T2);
        assertPromqlRange(ends + "(avg(foo offset -1h))", T1 - 5 * minutes, T2 + 60 * minutes);
    }

    public void testPromqlWithoutRange() {
        String ends = "step=1m start=\"2024-05-01T00:00:00Z\" end=\"2024-05-02T00:00:00Z\" ";
        // Without both ends the range comes from the request filter.
        assertRanges("PROMQL index=metrics step=1m (avg(foo))", Map.of("metrics", TimeRange.UNBOUNDED));
        // A selector evaluated at a fixed time, and a subquery, read samples that the ends do not bound this simply.
        assertRanges("PROMQL index=metrics " + ends + "(avg(foo @ 1714521600))", Map.of("metrics", TimeRange.UNBOUNDED));
        assertRanges("PROMQL index=metrics " + ends + "(avg(foo @ start()))", Map.of("metrics", TimeRange.UNBOUNDED));
        assertRanges("PROMQL index=metrics " + ends + "(max_over_time(rate(foo[5m])[30m:1m]))", Map.of("metrics", TimeRange.UNBOUNDED));
    }

    /** A filter on the output of a PromQL query is not one on the samples that it reads. */
    public void testPromqlWithFilterOnItsOutput() {
        assertRanges(
            "PROMQL index=metrics step=1m start=\"2024-05-01T00:00:00Z\" end=\"2024-05-02T00:00:00Z\" v=(avg(foo)) "
                + "| WHERE step >= \"2024-05-01T12:00:00Z\" AND v > 1",
            Map.of("metrics", new TimeRange(T1 - Duration.ofMinutes(5).toMillis(), T2))
        );
    }

    /** Without a step, it follows from the number of buckets: an hour here, which is more than the lookback. */
    public void testPromqlWithBuckets() {
        assertPromqlRange(
            "start=\"2024-05-01T00:00:00Z\" end=\"2024-05-02T00:00:00Z\" buckets=24 avg(foo)",
            T1 - Duration.ofHours(1).toMillis(),
            T2
        );
    }

    private static void assertPromqlRange(String query, long from, long to) {
        assertRanges("PROMQL index=metrics " + query, Map.of("metrics", new TimeRange(from, to)));
    }

    /** Neither the walk of the plan nor that of a condition is capped: long plans and conditions keep their range. */
    public void testLongPlansAndConditions() {
        String filtered = "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\"";
        assertRanges(filtered + " | EVAL a = 1".repeat(200), Map.of("logs", new TimeRange(T1, null)));
        assertRanges(
            "FROM (" + filtered + "), (FROM logs" + " | EVAL a = 1".repeat(200) + ") | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"",
            Map.of("logs", new TimeRange(T1 + Duration.ofDays(1).toMillis(), null))
        );
        String others = " AND level == \"error\"".repeat(200);
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\"" + others, T1, null);
        assertRange("level == \"error\"" + others + " AND @timestamp >= \"2024-05-01T00:00:00Z\"", T1, null);
        assertRange("@timestamp >= \"2024-05-02T00:00:00Z\" OR (@timestamp >= \"2024-05-01T00:00:00Z\"" + others + ")", T1, null);
        assertRange("@timestamp >= \"2024-05-01T00:00:00Z\"" + " - 1 millisecond + 1 millisecond".repeat(100), T1, null);
    }

    /** The upper end is sent as the exclusive start of the next millisecond, which keeps the nanoseconds within the last one. */
    public void testQuery() {
        assertThat(new TimeRange(T1, T2).toQuery(), equalTo(new RangeQueryBuilder("@timestamp").format("epoch_millis").gte(T1).lt(T2 + 1)));
        assertThat(new TimeRange(T1, null).toQuery(), equalTo(new RangeQueryBuilder("@timestamp").format("epoch_millis").gte(T1)));
        assertThat(new TimeRange(null, T2).toQuery(), equalTo(new RangeQueryBuilder("@timestamp").format("epoch_millis").lt(T2 + 1)));
        // An exclusive upper end is sent as it is. An exclusive lower end is not: gt would leave out all of its millisecond.
        assertThat(
            new TimeRange(T1, T2, true, true).toQuery(),
            equalTo(new RangeQueryBuilder("@timestamp").format("epoch_millis").gte(T1).lt(T2))
        );
        assertThat(TimeRange.from(T1, true).toQuery(), equalTo(new TimeRange(T1, null).toQuery()));
        assertThat(
            TimeRange.to(Long.MAX_VALUE, true).toQuery(),
            equalTo(new RangeQueryBuilder("@timestamp").format("epoch_millis").lt(Long.MAX_VALUE))
        );

        Map<IndexPattern, QueryBuilder> filters = QueryTimeRangeExtractor.extract(
            TEST_PARSER.parseQuery("FROM logs, (FROM metrics | LIMIT 1) | WHERE @timestamp >= \"2024-05-01T00:00:00Z\""),
            TEST_CFG,
            new EsqlFunctionRegistry()
        );
        Map<String, QueryBuilder> byName = new HashMap<>();
        filters.forEach((pattern, filter) -> byName.put(pattern.indexPattern(), filter));
        assertThat(byName, equalTo(Map.of("logs", new RangeQueryBuilder("@timestamp").format("epoch_millis").gte(T1))));
    }

    public void testRequestedTimeRange() {
        Instant now = Instant.ofEpochMilli(NOW);
        Instant t1 = Instant.ofEpochMilli(T1);
        Instant t2 = Instant.ofEpochMilli(T2);
        TimestampBounds filter = new TimestampBounds(t1, t2);
        assertRequestedTimeRange("ROW a = 1", null, null);
        assertRequestedTimeRange("FROM logs", null, null);
        assertRequestedTimeRange("FROM logs", filter, new RequestedTimeRange(t1, t2, now));
        // A range in the query may have a single bound, and is resolved against the same now as the one that is kept with it.
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp >= NOW() - 15 minutes",
            null,
            new RequestedTimeRange(now.minus(Duration.ofMinutes(15)), null, now)
        );
        assertRequestedTimeRange("FROM logs | WHERE @timestamp <= \"2024-05-02T00:00:00Z\"", null, new RequestedTimeRange(null, t2, now));
        // The request filter and the query narrow each other.
        Instant noon = t1.plus(Duration.ofHours(12));
        assertRequestedTimeRange("FROM logs | WHERE @timestamp >= \"" + noon + "\"", filter, new RequestedTimeRange(noon, t2, now));
        // A bound that the query leaves out is exclusive, also when the request filter has the same bound.
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp > \"" + noon + "\"",
            filter,
            new RequestedTimeRange(noon, t2, now, true, false)
        );
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp > \"2024-05-01T00:00:00Z\" AND @timestamp < \"2024-05-02T00:00:00Z\"",
            randomBoolean() ? filter : null,
            new RequestedTimeRange(t1, t2, now, true, true)
        );
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp < \"2024-05-02T00:00:00Z\"",
            null,
            new RequestedTimeRange(null, t2, now, false, true)
        );
        // A bound of the request filter that the query does not narrow stays as the filter has it.
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp > \"2024-04-01T00:00:00Z\" AND @timestamp < \"" + noon + "\"",
            filter,
            new RequestedTimeRange(t1, noon, now, false, true)
        );
        TimestampBounds exclusiveFilter = new TimestampBounds(t1, t2, true, true);
        assertRequestedTimeRange("FROM logs", exclusiveFilter, new RequestedTimeRange(t1, t2, now, true, true));
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" AND @timestamp <= \"2024-05-02T00:00:00Z\"",
            exclusiveFilter,
            new RequestedTimeRange(t1, t2, now, true, true)
        );
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp >= \"" + noon + "\"",
            exclusiveFilter,
            new RequestedTimeRange(noon, t2, now, false, true)
        );
        // An upper bound within a millisecond keeps the start of that millisecond, a lower one is after it either way.
        assertRequestedTimeRange(
            "FROM logs",
            new TimestampBounds(t1.plusNanos(1), t2.plusNanos(1), true, true),
            new RequestedTimeRange(t1, t2, now, true, false)
        );
        assertThat(new RequestedTimeRange(null, null, now, true, true), equalTo(new RequestedTimeRange(null, null, now)));
        // A query that reads several relations asks for the range that covers them all, which is unbounded if one of them is.
        String bounded = "FROM logs | WHERE @timestamp >= \"2024-05-01T00:00:00Z\" AND @timestamp <= \"2024-05-01T12:00:00Z\"";
        assertRequestedTimeRange(
            "FROM (" + bounded + "), (FROM metrics | WHERE @timestamp >= \"" + noon + "\" AND @timestamp <= \"2024-05-02T00:00:00Z\")",
            null,
            new RequestedTimeRange(t1, t2, now)
        );
        assertRequestedTimeRange("FROM (" + bounded + "), metrics", null, null);
        // A range that no date is within is not reported: its lower bound would be after its upper bound.
        String inverted = "@timestamp >= \"2024-05-05T00:00:00Z\" AND @timestamp <= \"2024-05-04T00:00:00Z\"";
        assertRequestedTimeRange("FROM logs | WHERE " + inverted, null, null);
        assertRequestedTimeRange("FROM logs | WHERE @timestamp >= \"2024-06-01T00:00:00Z\"", filter, null);
        assertRequestedTimeRange("FROM logs | WHERE @timestamp <= \"2024-04-01T00:00:00Z\"", filter, null);
        // The query starts on the millisecond that the filter ends on: a range of that millisecond, unless either leaves it out.
        assertRequestedTimeRange("FROM logs | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"", filter, new RequestedTimeRange(t2, t2, now));
        assertRequestedTimeRange("FROM logs | WHERE @timestamp > \"2024-05-02T00:00:00Z\"", filter, null);
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp >= \"2024-05-02T00:00:00Z\"",
            new TimestampBounds(t1, t2, false, true),
            null
        );
        // A relation with an empty range does not widen the range of the ones that can have rows.
        assertRequestedTimeRange(
            "FROM (" + bounded + "), (FROM metrics | WHERE " + inverted + ")",
            null,
            new RequestedTimeRange(t1, noon, now)
        );
        // A request filter beyond the epoch millisecond range does not fail the query.
        assertRequestedTimeRange(
            "ROW a = 1",
            new TimestampBounds(t1, farFuture()),
            new RequestedTimeRange(t1, Instant.ofEpochMilli(Long.MAX_VALUE), now)
        );
        // A bound that is clamped to the furthest millisecond is within the range, whatever the filter says of the bound itself.
        assertRequestedTimeRange(
            "FROM logs",
            new TimestampBounds(Instant.ofEpochMilli(Long.MIN_VALUE).minusSeconds(1), farFuture(), true, true),
            new RequestedTimeRange(Instant.ofEpochMilli(Long.MIN_VALUE), Instant.ofEpochMilli(Long.MAX_VALUE), now)
        );
        // Of several relations, the widest one says whether a bound is exclusive, and all of them when they share it.
        String after = "@timestamp > \"2024-05-01T00:00:00Z\"";
        String until = "@timestamp <= \"2024-05-02T00:00:00Z\"";
        String before = "@timestamp < \"2024-05-02T00:00:00Z\"";
        assertRequestedTimeRange(
            "FROM (FROM logs | WHERE " + after + " AND " + before + "), (FROM metrics | WHERE " + after + " AND " + before + ")",
            null,
            new RequestedTimeRange(t1, t2, now, true, true)
        );
        assertRequestedTimeRange(
            "FROM (FROM logs | WHERE " + after + " AND " + before + "), (FROM metrics | WHERE " + after + " AND " + until + ")",
            null,
            new RequestedTimeRange(t1, t2, now, true, false)
        );
        assertRequestedTimeRange(
            "FROM (FROM logs | WHERE "
                + after
                + " AND "
                + before
                + "), (FROM metrics | WHERE @timestamp >= \""
                + noon
                + "\" AND "
                + until
                + ")",
            null,
            new RequestedTimeRange(t1, t2, now, true, false)
        );
        assertRequestedTimeRange(
            "FROM (FROM logs | WHERE @timestamp >= \""
                + noon
                + "\" AND "
                + before
                + "), (FROM metrics | WHERE "
                + after
                + " AND @timestamp <= \""
                + noon
                + "\")",
            null,
            new RequestedTimeRange(t1, t2, now, true, true)
        );
    }

    /**
     * The bounds of a request filter as the range query matches them: a date stands for all of the unit that it is given or
     * rounded to, so that after it is after the end of that unit.
     */
    public void testRequestedTimeRangeOfRoundedFilter() {
        Instant now = Instant.ofEpochMilli(NOW);
        TimestampBounds days = QueryDslTimestampBoundsExtractor.extractTimestampBounds(
            new RangeQueryBuilder("@timestamp").gt("2024-05-01T12:00:00Z||/d").lt("2024-05-03T12:00:00Z||/d"),
            () -> NOW,
            BoundSemantics.ZONED_RANGE_QUERY
        );
        assertRequestedTimeRange(
            "FROM logs",
            days,
            new RequestedTimeRange(Instant.ofEpochMilli(T2 - 1), Instant.parse("2024-05-03T00:00:00Z"), now, true, true)
        );
        TimestampBounds inclusiveDays = QueryDslTimestampBoundsExtractor.extractTimestampBounds(
            new RangeQueryBuilder("@timestamp").gte("2024-05-01T12:00:00Z||/d").lte("2024-05-01T12:00:00Z||/d"),
            () -> NOW,
            BoundSemantics.ZONED_RANGE_QUERY
        );
        assertRequestedTimeRange(
            "FROM logs",
            inclusiveDays,
            new RequestedTimeRange(Instant.ofEpochMilli(T1), Instant.ofEpochMilli(T2 - 1), now)
        );
        // The query narrows it to the millisecond that the filter starts after, which it keeps and the filter does not.
        assertRequestedTimeRange(
            "FROM logs | WHERE @timestamp >= \"2024-05-01T23:59:59.999Z\"",
            days,
            new RequestedTimeRange(Instant.ofEpochMilli(T2 - 1), Instant.parse("2024-05-03T00:00:00Z"), now, true, true)
        );
    }

    /** Checks {@link TimeRange#intersect} and {@link TimeRange#cover} against the dates that the ranges hold. */
    public void testIntersectAndCoverAgainstMembership() {
        for (int i = 0; i < 2000; i++) {
            TimeRange a = randomRange();
            TimeRange b = randomRange();
            TimeRange both = a.intersect(b);
            TimeRange either = a.cover(b);
            assertThat(b.intersect(a), equalTo(both));
            if (a.isEmpty() && b.isEmpty()) {
                // Either of the two is as good a range of nothing
                assertTrue(either.isEmpty());
                assertTrue(b.cover(a).isEmpty());
            } else {
                assertThat(b.cover(a), equalTo(either));
            }
            if (a.isEmpty() || b.isEmpty()) {
                assertTrue(both.isEmpty());
                assertThat(either, equalTo(a.isEmpty() ? b : a));
            }
            boolean aAny = false;
            boolean bAny = false;
            for (long date = -2; date <= 8; date++) {
                aAny |= holds(a, date);
                bAny |= holds(b, date);
            }
            assertFalse(a.toString(), a.isEmpty() && aAny);
            for (long date = -2; date <= 8; date++) {
                String reason = a + " and " + b + " at " + date;
                assertThat(reason, holds(both, date), equalTo(holds(a, date) && holds(b, date)));
                if (holds(a, date) || holds(b, date)) {
                    assertTrue(reason, holds(either, date));
                } else if (aAny && bAny && holds(either, date)) {
                    // A date that neither range holds is only covered when it is between dates that they hold
                    boolean heldBefore = false;
                    boolean heldAfter = false;
                    for (long other = -2; other <= 8; other++) {
                        heldBefore |= other < date && (holds(a, other) || holds(b, other));
                        heldAfter |= other > date && (holds(a, other) || holds(b, other));
                    }
                    assertTrue(reason, heldBefore && heldAfter);
                }
            }
        }
    }

    private static TimeRange randomRange() {
        return new TimeRange(
            randomBoolean() ? null : Long.valueOf(randomIntBetween(0, 6)),
            randomBoolean() ? null : Long.valueOf(randomIntBetween(0, 6)),
            randomBoolean(),
            randomBoolean()
        );
    }

    private static boolean holds(TimeRange range, long date) {
        boolean afterFrom = range.from() == null || date > range.from() || (date == range.from() && range.fromExclusive() == false);
        boolean beforeTo = range.to() == null || date < range.to() || (date == range.to() && range.toExclusive() == false);
        return afterFrom && beforeTo;
    }

    private static Instant farFuture() {
        return Instant.ofEpochMilli(Long.MAX_VALUE).plusSeconds(1);
    }

    private static void assertRequestedTimeRange(String query, @Nullable TimestampBounds filter, @Nullable RequestedTimeRange expected) {
        RequestedTimeRange actual = QueryTimeRangeExtractor.requestedTimeRange(
            TEST_PARSER.parseQuery(query),
            filter,
            TEST_CFG,
            new EsqlFunctionRegistry()
        );
        assertThat(query, actual, equalTo(expected));
    }

    private static void assertRange(String condition, Long from, Long to) {
        assertRange(condition, new TimeRange(from, to));
    }

    private static void assertRange(String condition, TimeRange expected) {
        assertRanges("FROM logs | WHERE " + condition, Map.of("logs", expected));
    }

    private static void assertRanges(String query, Map<String, TimeRange> expected) {
        Map<String, TimeRange> ranges = new HashMap<>();
        QueryTimeRangeExtractor.ranges(TEST_PARSER.parseQuery(query), TEST_CFG, new EsqlFunctionRegistry())
            .forEach((pattern, range) -> ranges.put(pattern.indexPattern(), range));
        assertThat(query, ranges, equalTo(expected));
    }
}
