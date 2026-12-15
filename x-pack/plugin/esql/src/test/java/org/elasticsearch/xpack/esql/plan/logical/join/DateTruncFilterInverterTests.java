/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.Order.NullsPosition;
import org.elasticsearch.xpack.esql.expression.Order.OrderDirection;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.SourcePruningWalker.WalkResult;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;

import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_DURATION;
import static org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome.EMPTY;
import static org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class DateTruncFilterInverterTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final Configuration UTC = config(ZoneOffset.UTC);

    private static Configuration config(ZoneId zone) {
        return new ConfigurationBuilder(TEST_CFG).setting(QuerySettings.TIME_ZONE, zone).build();
    }

    private static FieldAttribute dateField(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static DateTrunc trunc(Object interval, DataType ivType, Expression field, Configuration cfg) {
        return new DateTrunc(SRC, new Literal(SRC, interval, ivType), field, cfg);
    }

    private static Literal lit(long v, DataType type) {
        return new Literal(SRC, v, type);
    }

    private static long dt(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    private static long ns(String iso) {
        return DateUtils.toLong(Instant.parse(iso));
    }

    private static Constraint vs(DataType type, long... vals) {
        return FilterExpressionInverter.valueSet(type, Arrays.stream(vals).mapToObj(v -> lit(v, type)).toList()).orElseThrow();
    }

    private static Bound b(long v, DataType type, boolean inc) {
        return new Bound(lit(v, type), inc);
    }

    private static RangeBounds rb(DataType type, Bound lo, Bound hi) {
        return new RangeBounds(type, lo, hi);
    }

    private static InversionOutcome halfOpen(Attribute col, long lo, long hi) {
        DataType t = col.dataType();
        return new InversionOutcome.Sound(col, rb(t, b(lo, t, true), b(hi, t, false)));
    }

    public void testWalkerAttachmentAndHullFalsePositive() {
        FieldAttribute ts = dateField("ts", DATETIME);
        DateTrunc expr = trunc(Duration.ofHours(24), TIME_DURATION, ts, UTC);
        LocalRelation leaf = new LocalRelation(SRC, List.of(ts), EmptyLocalSupplier.EMPTY);
        Alias bucket = new Alias(SRC, "bucket", expr);
        Eval eval = new Eval(SRC, leaf, List.of(bucket));
        Alias renamed = new Alias(SRC, "b_renamed", bucket.toAttribute());
        Project project = new Project(SRC, eval, List.of(renamed));
        Filter filter = new Filter(SRC, project, Literal.TRUE);
        OrderBy orderBy = new OrderBy(SRC, filter, List.of(new Order(SRC, renamed.toAttribute(), OrderDirection.ASC, NullsPosition.LAST)));
        Attribute rightKey = new ReferenceAttribute(SRC, "sub_k", DATETIME);
        SemiJoin join = new SemiJoin(
            SRC,
            orderBy,
            new LocalRelation(SRC, List.of(rightKey), EmptyLocalSupplier.EMPTY),
            List.of(renamed.toAttribute()),
            List.of(rightKey)
        );

        long jan1 = dt("2024-01-01T00:00:00Z"), jan5 = dt("2024-01-05T00:00:00Z"), jan6 = dt("2024-01-06T00:00:00Z");
        WalkResult result = SourcePruningWalker.walk(
            join,
            0,
            List.of(lit(jan1, DATETIME), lit(dt("2024-01-03T12:00:00Z"), DATETIME), lit(jan5, DATETIME)),
            FilterExpressionInverter.production()
        );
        assertThat(result, instanceOf(WalkResult.Sound.class));
        assertThat(
            ((WalkResult.Sound) result).conditions(),
            contains(new And(SRC, new GreaterThanOrEqual(SRC, ts, lit(jan1, DATETIME)), new LessThan(SRC, ts, lit(jan6, DATETIME))))
        );

        // Hull keeps gap rows (false positive) without dropping any true match.
        var rounding = DateTrunc.createRounding(Duration.ofHours(24), ZoneOffset.UTC, null, null);
        for (String s : List.of(
            "2023-12-31T23:59:59Z",
            "2024-01-01T12:00:00Z",
            "2024-01-03T12:00:00Z",
            "2024-01-05T18:00:00Z",
            "2024-01-06T00:00:00Z"
        )) {
            long ms = dt(s);
            if (rounding.round(ms) == jan1 || rounding.round(ms) == jan5) {
                assertTrue("True match dropped at " + s, ms >= jan1 && ms < jan6);
            }
        }
        assertTrue(dt("2024-01-03T12:00:00Z") >= jan1 && dt("2024-01-03T12:00:00Z") < jan6);
    }

    public void testTableDrivenBounds() {
        FieldAttribute dtCol = dateField("dt", DATETIME);
        FieldAttribute nsCol = dateField("ns", DATE_NANOS);
        DateTrunc dt24h = trunc(Duration.ofHours(24), TIME_DURATION, dtCol, UTC);
        DateTrunc dtOneDayUtc = trunc(Period.ofDays(1), DATE_PERIOD, dtCol, UTC);
        DateTrunc dtOneDayPlus530 = trunc(Period.ofDays(1), DATE_PERIOD, dtCol, config(ZoneOffset.ofHoursMinutes(5, 30)));
        DateTrunc dtOneDayMinus530 = trunc(Period.ofDays(1), DATE_PERIOD, dtCol, config(ZoneOffset.ofHoursMinutes(-5, -30)));
        DateTrunc dtHourPlus530 = trunc(Duration.ofHours(1), TIME_DURATION, dtCol, config(ZoneOffset.ofHoursMinutes(5, 30)));
        DateTrunc dtSec = trunc(Duration.ofSeconds(1), TIME_DURATION, dtCol, UTC);
        DateTrunc nsDay = trunc(Period.ofDays(1), DATE_PERIOD, nsCol, UTC);
        DateTrunc nsMonth = trunc(Period.ofMonths(1), DATE_PERIOD, nsCol, UTC);
        DateTrunc nsDayPlus530 = trunc(Period.ofDays(1), DATE_PERIOD, nsCol, config(ZoneOffset.ofHoursMinutes(5, 30)));
        DateTrunc nsWeek = trunc(Period.ofWeeks(1), DATE_PERIOD, nsCol, UTC);
        DateTrunc nsYear = trunc(Period.ofYears(1), DATE_PERIOD, nsCol, UTC);

        long d1 = dt("2024-01-01T00:00:00Z"), d2 = dt("2024-01-02T00:00:00Z"), d3 = dt("2024-01-03T00:00:00Z");
        long d4 = dt("2024-01-04T00:00:00Z");
        long dayMs = 86_400_000L;
        long d1Mid = dt("2024-01-01T12:00:00Z"), d2Mid = dt("2024-01-02T12:00:00Z");
        long dt530Start = dt("2024-01-01T00:00:00+05:30"), dt530Mid2 = dt("2024-01-02T12:00:00+05:30"), dt530End = dt(
            "2024-01-03T00:00:00+05:30"
        );
        long dtMinus530Start = dt("2024-01-01T00:00:00-05:30");
        long hrStart = dt("2024-01-01T00:00:00+05:30"), hrMid = dt("2024-01-01T01:30:00+05:30"), hrEnd = dt("2024-01-01T02:00:00+05:30");
        long n1 = ns("2024-01-01T00:00:00Z"), n2 = ns("2024-01-02T00:00:00Z");
        long p530Start = ns("2024-01-01T00:00:00+05:30"), p530Next = ns("2024-01-02T00:00:00+05:30");
        InversionOutcome maxNanosSound = new InversionOutcome.Sound(
            nsCol,
            rb(DATE_NANOS, b(ns("2262-01-01T00:00:00Z"), DATE_NANOS, true), b(DateUtils.MAX_NANOSECOND, DATE_NANOS, true))
        );

        record Case(String name, DateTrunc expr, Constraint in, InversionOutcome expected) {}
        List<Case> cases = List.of(
            // Normal pre-epoch millis (fixed duration), leap-Feb calendar (DATE_NANOS), fixed +05:30 day & two-sided +05:30 1h duration
            new Case(
                "pre-epoch millis",
                dt24h,
                vs(DATETIME, dt("1969-12-31T00:00:00Z")),
                halfOpen(dtCol, dt("1969-12-31T00:00:00Z"), dt("1970-01-01T00:00:00Z"))
            ),
            new Case(
                "leap Feb month nanos",
                nsMonth,
                vs(DATE_NANOS, ns("2024-02-01T00:00:00Z")),
                halfOpen(nsCol, ns("2024-02-01T00:00:00Z"), ns("2024-03-01T00:00:00Z"))
            ),
            new Case("fixed +05:30 day nanos", nsDayPlus530, vs(DATE_NANOS, p530Start), halfOpen(nsCol, p530Start, p530Next)),
            new Case(
                "fixed +05:30 1h range",
                dtHourPlus530,
                rb(DATETIME, b(hrStart, DATETIME, true), b(hrMid, DATETIME, false)),
                halfOpen(dtCol, hrStart, hrEnd)
            ),
            // Guarded calendar Period.ofDays(1) on DATETIME: UTC & +05:30 two-sided ranges, multi-target IN ValueSet, and 1ms-inside M pins
            new Case("1-day UTC range", dtOneDayUtc, rb(DATETIME, b(d1, DATETIME, true), b(d2, DATETIME, true)), halfOpen(dtCol, d1, d3)),
            new Case(
                "1-day +05:30 range",
                dtOneDayPlus530,
                rb(DATETIME, b(dt530Start, DATETIME, true), b(dt530Mid2, DATETIME, false)),
                halfOpen(dtCol, dt530Start, dt530End)
            ),
            new Case("1-day UTC ValueSet", dtOneDayUtc, vs(DATETIME, d1, d3), halfOpen(dtCol, d1, d4)),
            new Case(
                "1-day UTC 1ms inside high M",
                dtOneDayUtc,
                rb(DATETIME, b(d1, DATETIME, true), b(Long.MAX_VALUE - dayMs - 1L, DATETIME, false)),
                halfOpen(dtCol, d1, 9_223_372_036_828_800_000L)
            ),
            new Case(
                "1-day +05:30 1ms inside low M",
                dtOneDayPlus530,
                rb(DATETIME, b(-9_223_372_036_748_575_807L, DATETIME, true), b(dt530Start, DATETIME, false)),
                halfOpen(dtCol, -9_223_372_036_675_800_000L, dt530Start)
            ),
            new Case(
                "1-day -05:30 1ms inside high M",
                dtOneDayMinus530,
                rb(DATETIME, b(dtMinus530Start, DATETIME, true), b(9_223_372_036_748_575_806L, DATETIME, false)),
                halfOpen(dtCol, dtMinus530Start, 9_223_372_036_762_200_000L)
            ),
            new Case(
                "1-day UTC mixed ValueSet 1ms inside M",
                dtOneDayUtc,
                vs(DATETIME, d1, Long.MAX_VALUE - dayMs - 1L),
                halfOpen(dtCol, d1, d2)
            ),
            // Aligned & unaligned endpoints with both inclusivities
            new Case("aligned [d1, d2]", dt24h, rb(DATETIME, b(d1, DATETIME, true), b(d2, DATETIME, true)), halfOpen(dtCol, d1, d3)),
            new Case("aligned (d1, d2)", dt24h, rb(DATETIME, b(d1, DATETIME, false), b(d2, DATETIME, false)), EMPTY),
            new Case("aligned (d1, d3)", dt24h, rb(DATETIME, b(d1, DATETIME, false), b(d3, DATETIME, false)), halfOpen(dtCol, d2, d3)),
            new Case(
                "unaligned [d1Mid, d2Mid)",
                dt24h,
                rb(DATETIME, b(d1Mid, DATETIME, true), b(d2Mid, DATETIME, false)),
                halfOpen(dtCol, d2, d3)
            ),
            new Case(
                "unaligned (d1Mid, d2Mid]",
                dt24h,
                rb(DATETIME, b(d1Mid, DATETIME, false), b(d2Mid, DATETIME, true)),
                halfOpen(dtCol, d2, d3)
            ),
            new Case(
                "unaligned same-day empty",
                dt24h,
                rb(DATETIME, b(d1Mid, DATETIME, true), b(dt("2024-01-01T18:00:00Z"), DATETIME, true)),
                EMPTY
            ),
            // One-sided ranges: upper-only on DATETIME fixed duration (UTC), lower-only on DATE_NANOS calendar
            new Case(
                "open-ended upper nanos calendar",
                nsDay,
                rb(DATE_NANOS, b(n1, DATE_NANOS, false), null),
                new InversionOutcome.Sound(nsCol, rb(DATE_NANOS, b(n2, DATE_NANOS, true), null))
            ),
            new Case(
                "open-ended lower fixed interval",
                dtSec,
                rb(DATETIME, null, b(d1, DATETIME, true)),
                new InversionOutcome.Sound(dtCol, rb(DATETIME, null, b(d1 + 1000L, DATETIME, false)))
            ),
            // DATE_NANOS: first valid bucket, pre-epoch week -> Empty, post-epoch week, MAX_NANOSECOND range & ValueSet, sub-ms unaligned
            new Case("first valid nanos day", nsDay, vs(DATE_NANOS, 0L), halfOpen(nsCol, 0L, ns("1970-01-02T00:00:00Z"))),
            new Case("nanos pre-epoch week empty", nsWeek, vs(DATE_NANOS, ns("1970-01-02T00:00:00Z")), EMPTY),
            new Case(
                "nanos pre-epoch week upper bound",
                nsWeek,
                rb(DATE_NANOS, null, b(ns("1970-01-02T00:00:00Z"), DATE_NANOS, true)),
                new InversionOutcome.Sound(nsCol, rb(DATE_NANOS, null, b(ns("1970-01-05T00:00:00Z"), DATE_NANOS, false)))
            ),
            new Case(
                "nanos pre-epoch week exclusive upper bound",
                nsWeek,
                rb(DATE_NANOS, null, b(0L, DATE_NANOS, false)),
                new InversionOutcome.Sound(nsCol, rb(DATE_NANOS, null, b(ns("1970-01-05T00:00:00Z"), DATE_NANOS, false)))
            ),
            new Case(
                "nanos first post-epoch week",
                nsWeek,
                vs(DATE_NANOS, ns("1970-01-05T00:00:00Z")),
                halfOpen(nsCol, ns("1970-01-05T00:00:00Z"), ns("1970-01-12T00:00:00Z"))
            ),
            new Case("nanos MAX_NANOSECOND ValueSet", nsYear, vs(DATE_NANOS, ns("2262-01-01T00:00:00Z")), maxNanosSound),
            new Case(
                "nanos range including MAX_NANOSECOND",
                nsYear,
                rb(DATE_NANOS, b(ns("2262-01-01T00:00:00Z"), DATE_NANOS, true), b(DateUtils.MAX_NANOSECOND, DATE_NANOS, true)),
                maxNanosSound
            ),
            new Case("nanos unaligned sub-ms empty", nsDay, vs(DATE_NANOS, ns("2024-06-01T00:00:00Z") + 1L), EMPTY)
        );
        for (Case c : cases) {
            assertEquals(c.name(), c.expected(), FilterExpressionInverter.production().invert(c.expr(), c.in()));
        }
    }

    public void testDstRollbackAcrossMidnightDeclined() {
        FieldAttribute ts = dateField("ts", DATETIME);

        // P1 counterexample 1: America/St_Johns 2006-10-28/29 midnight rollback makes 2006-10-29T03:00Z round back to 2006-10-28T02:30Z.
        Configuration stJohns = config(ZoneId.of("America/St_Johns"));
        long target = dt("2006-10-28T02:30:00Z");
        long rolledBackRow = dt("2006-10-29T03:00:00Z");
        assertEquals(target, trunc(Period.ofDays(1), DATE_PERIOD, lit(rolledBackRow, DATETIME), stJohns).fold(FoldContext.small()));
        assertThat(
            FilterExpressionInverter.production().invert(trunc(Period.ofDays(1), DATE_PERIOD, ts, stJohns), vs(DATETIME, target)),
            is(UNSUPPORTED)
        );

        // Other non-fixed-offset DST zones (calendar and fixed intervals) are also declined.
        DateTrunc nyDay = trunc(Duration.ofHours(24), TIME_DURATION, ts, config(ZoneId.of("America/New_York")));
        assertThat(FilterExpressionInverter.production().invert(nyDay, vs(DATETIME, dt("2024-03-10T05:00:00Z"))), is(UNSUPPORTED));
    }

    public void testSignedMillisWrapDeclined() {
        FieldAttribute ts = dateField("ts", DATETIME);

        // P1 counterexample 2: fixed 1s UTC interval wraps Long.MIN_VALUE to 9223372036854774000L.
        long wrapped = (long) trunc(Duration.ofSeconds(1), TIME_DURATION, lit(Long.MIN_VALUE, DATETIME), UTC).fold(FoldContext.small());
        assertEquals(9_223_372_036_854_774_000L, wrapped);
        DateTrunc secTrunc = trunc(Duration.ofSeconds(1), TIME_DURATION, ts, UTC);
        assertThat(FilterExpressionInverter.production().invert(secTrunc, vs(DATETIME, wrapped)), is(UNSUPPORTED));
        assertThat(
            FilterExpressionInverter.production()
                .invert(secTrunc, rb(DATETIME, b(wrapped, DATETIME, true), b(wrapped + 1000L, DATETIME, false))),
            is(UNSUPPORTED)
        );
        assertThat(
            FilterExpressionInverter.production().invert(secTrunc, rb(DATETIME, b(dt("2024-01-01T00:00:00Z"), DATETIME, true), null)),
            is(UNSUPPORTED)
        );
    }

    public void testCalendarDatetimeDeclined() {
        FieldAttribute ts = dateField("ts", DATETIME);
        // R2 P1 counterexample: UTC 1-day calendar rounding wraps Long.MIN_VALUE to 9223372036794351616L via DateUtils.roundFloor.
        long wrappedDay = (long) trunc(Period.ofDays(1), DATE_PERIOD, lit(Long.MIN_VALUE, DATETIME), UTC).fold(FoldContext.small());
        assertEquals(9_223_372_036_794_351_616L, wrappedDay);
        DateTrunc dayUtc = trunc(Period.ofDays(1), DATE_PERIOD, ts, UTC);
        DateTrunc dayPlus530 = trunc(Period.ofDays(1), DATE_PERIOD, ts, config(ZoneOffset.ofHoursMinutes(5, 30)));
        DateTrunc dayMinus530 = trunc(Period.ofDays(1), DATE_PERIOD, ts, config(ZoneOffset.ofHoursMinutes(-5, -30)));
        DateTrunc weekUtc = trunc(Period.ofWeeks(1), DATE_PERIOD, ts, UTC);
        DateTrunc monthUtc = trunc(Period.ofMonths(1), DATE_PERIOD, ts, UTC);
        long jan1 = dt("2024-01-01T00:00:00Z");
        long dayMs = 86_400_000L;
        long plus530Margin = dayMs + 19_800_000L;

        record NegCase(String name, DateTrunc expr, Constraint in) {}
        List<NegCase> cases = List.of(
            new NegCase(
                "1-day bounded covering wrap",
                dayUtc,
                rb(DATETIME, b(jan1, DATETIME, true), b(9_223_372_036_828_800_000L, DATETIME, false))
            ),
            new NegCase("1-day lower-only", dayUtc, rb(DATETIME, b(jan1, DATETIME, true), null)),
            new NegCase("1-day upper-only", dayUtc, rb(DATETIME, null, b(jan1, DATETIME, true))),
            new NegCase(
                "1-day UTC endpoint at M margin",
                dayUtc,
                rb(DATETIME, b(jan1, DATETIME, true), b(Long.MAX_VALUE - dayMs, DATETIME, false))
            ),
            new NegCase(
                "1-day +05:30 endpoint at M margin",
                dayPlus530,
                rb(DATETIME, b(Long.MIN_VALUE + plus530Margin, DATETIME, true), b(jan1, DATETIME, false))
            ),
            new NegCase(
                "1-day -05:30 endpoint at M margin",
                dayMinus530,
                rb(DATETIME, b(jan1, DATETIME, true), b(Long.MAX_VALUE - plus530Margin, DATETIME, false))
            ),
            new NegCase("1-day mixed ValueSet at M margin", dayUtc, vs(DATETIME, jan1, Long.MAX_VALUE - dayMs)),
            new NegCase("1-day ValueSet near Long.MAX_VALUE", dayUtc, vs(DATETIME, jan1, Long.MAX_VALUE - 1000L)),
            new NegCase("week on DATETIME", weekUtc, rb(DATETIME, b(jan1, DATETIME, true), b(jan1 + 7L * dayMs, DATETIME, false))),
            new NegCase("month on DATETIME", monthUtc, vs(DATETIME, jan1))
        );
        for (NegCase c : cases) {
            assertEquals(c.name(), UNSUPPORTED, FilterExpressionInverter.production().invert(c.expr(), c.in()));
        }
    }

    public void testHugeCalendarIntervalBoundaryExceptionDeclined() {
        FieldAttribute nsField = dateField("ns", DATE_NANOS);
        // R2 P2: huge year interval throws DateTimeException in JavaTimeToMidnightRounding.plusYears when advancing pre-1970 startMillis.
        DateTrunc hugeYears = trunc(Period.ofYears(1_000_000_000), DATE_PERIOD, nsField, UTC);
        assertThat(FilterExpressionInverter.production().invert(hugeYears, rb(DATE_NANOS, b(0L, DATE_NANOS, true), null)), is(UNSUPPORTED));
    }

    public void testNegativeGuardsAndDirectChildIdentity() {
        FieldAttribute start = dateField("start", DATETIME);
        ToDatetime toDt = new ToDatetime(SRC, start, UTC);
        DateTrunc truncOverToDt = trunc(Duration.ofHours(24), TIME_DURATION, toDt, UTC);
        Constraint target = vs(DATETIME, dt("2024-01-01T00:00:00Z"));

        // Direct rule returns the exact operand object (direct-child identity).
        StepResult step = DateTruncFilterInverter.INSTANCE.invert(truncOverToDt, target);
        assertThat(step, instanceOf(StepResult.Step.class));
        assertSame(toDt, ((StepResult.Step) step).nextExpression());

        // Negative guards: non-foldable interval, quoted KEYWORD interval, null configuration, non-DateTrunc expression.
        DateTrunc nonFoldable = new DateTrunc(SRC, new ReferenceAttribute(SRC, "iv", DATE_PERIOD), start, UTC);
        DateTrunc quoted = new DateTrunc(SRC, Literal.keyword(SRC, "1 day"), start, UTC);
        DateTrunc nullCfg = trunc(Duration.ofHours(24), TIME_DURATION, start, null);
        assertThat(DateTruncFilterInverter.INSTANCE.invert(nonFoldable, target), is(StepResult.UNSUPPORTED));
        assertThat(DateTruncFilterInverter.INSTANCE.invert(quoted, target), is(StepResult.UNSUPPORTED));
        assertThat(DateTruncFilterInverter.INSTANCE.invert(nullCfg, target), is(StepResult.UNSUPPORTED));
        assertThat(DateTruncFilterInverter.INSTANCE.invert(toDt, target), is(StepResult.UNSUPPORTED));
    }
}
