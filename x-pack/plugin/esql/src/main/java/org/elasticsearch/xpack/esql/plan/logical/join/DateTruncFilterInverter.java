/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Rule;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.time.ZoneId;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;

/**
 * Sound inversion rule for {@link DateTrunc} under {@link ValueSet} and {@link RangeBounds} in fixed-offset zones
 * ({@link java.time.zone.ZoneRules#isFixedOffset()}).
 * <p>
 * Calendar intervals ({@code 1 day}, {@code 1 week}, months, quarters, years) are supported for {@code DATE_NANOS}:
 * its {@code [0, DateUtils.MAX_NANOSECOND]} domain maps via {@link DateUtils#toMilliSeconds} to
 * {@code [0, 9_223_372_036_854]} ms (1970–2262), so {@code offset.utcToLocalTime} ({@code ±18h}) and
 * {@code DateUtils.roundFloor} / calendar {@code DateUtils.round*} cannot wrap signed {@code long}
 * ({@code Rounding.java:992}, {@code DateUtils.java:362-520}).
 * <p>
 * On {@code DATETIME}, only {@code Period.ofDays(1)} is admitted among calendar intervals. Day rounding computes
 * {@code x - r (mod 2^64)} with {@code 0 <= r < D = 86_400_000} ({@code Rounding.java:992},
 * {@code LocalTimeOffset.java:100-114}, {@code DateUtils.java:362-368}), so any wrapped result lands within
 * {@code M = D + |offsetMs|} of a signed edge. Requiring both {@code RangeBounds} endpoints and every endpoint or
 * {@code ValueSet} target in {@code (Long.MIN_VALUE + M, Long.MAX_VALUE - M)} excludes all wrapped outputs and
 * leaves room for the endpoint floor and successor, each at most one day away including the offset conversion. The
 * remaining calendar shapes (week, single/multi-month, quarter, year) are outside this guard; in particular,
 * multi-month {@code DateUtils.roundIntervalMonthOfYear} computes the month index in {@code int} and overflows into
 * the interior ({@code DateUtils.java:439-471}).
 * <p>
 * Fixed-duration intervals on {@code DATETIME} apply a conservative symmetric margin
 * {@code safeRadius = 2 * fixedMs + |offsetMs|} around {@code Long.MIN_VALUE}/{@code Long.MAX_VALUE}, declining
 * targets or endpoints outside {@code (Long.MIN_VALUE + safeRadius, Long.MAX_VALUE - safeRadius)}, all open-ended
 * upward ranges ({@code upper == null}), and open-ended downward ranges ({@code lower == null}) when
 * {@code offsetMs != 0}.
 */
final class DateTruncFilterInverter implements Rule {

    static final DateTruncFilterInverter INSTANCE = new DateTruncFilterInverter();
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final long DAY_MILLIS = 86_400_000L;
    private static final long MAX_NANOS_MILLIS = DateUtils.MAX_NANOSECOND / NANOS_PER_MILLI;

    private DateTruncFilterInverter() {}

    @Override
    public StepResult invert(Expression expression, Constraint constraint) {
        if (!(expression instanceof DateTrunc trunc)) {
            return StepResult.UNSUPPORTED;
        }
        Expression operand = trunc.field();
        DataType type = operand.dataType();
        if ((type != DATETIME && type != DATE_NANOS) || type != constraint.dataType()) {
            return StepResult.UNSUPPORTED;
        }
        if (trunc.configuration() == null || trunc.interval().foldable() == false) {
            return StepResult.UNSUPPORTED;
        }
        ZoneId zone = trunc.zoneId();
        if (zone.getRules().isFixedOffset() == false) {
            return StepResult.UNSUPPORTED;
        }
        Object interval = trunc.interval().fold(FoldContext.small());
        if (!(interval instanceof Period) && !(interval instanceof Duration)) {
            return StepResult.UNSUPPORTED;
        }
        try {
            long fixedMs = interval instanceof Duration d
                ? d.toMillis()
                : (((Period) interval).getDays() > 1 && ((Period) interval).getDays() != 7
                    ? TimeUnit.DAYS.toMillis(((Period) interval).getDays())
                    : 0L);
            boolean isOneDayCalendar = interval instanceof Period p && Period.ofDays(1).equals(p);
            if ((type == DATETIME && fixedMs == 0L && isOneDayCalendar == false) || fixedMs > Long.MAX_VALUE / 4) {
                return StepResult.UNSUPPORTED;
            }
            Rounding.Prepared rounding = DateTrunc.createRounding(interval, zone, null, null);
            long offsetMs = type == DATETIME && (fixedMs > 0L || isOneDayCalendar)
                ? zone.getRules().getOffset(Instant.EPOCH).getTotalSeconds() * 1000L
                : 0L;
            long absOffsetMs = offsetMs < 0L ? -offsetMs : offsetMs;
            long safeRadius = type == DATETIME ? (isOneDayCalendar ? DAY_MILLIS + absOffsetMs : 2L * fixedMs + absOffsetMs) : 0L;
            return switch (constraint) {
                case ValueSet vs -> invertValueSet(trunc.source(), operand, type, rounding, safeRadius, vs);
                case RangeBounds rb -> invertRangeBounds(
                    trunc.source(),
                    operand,
                    type,
                    rounding,
                    safeRadius,
                    offsetMs,
                    isOneDayCalendar,
                    rb
                );
            };
        } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
            // Calendar nextRoundingValue can overflow Year (plusYears) or Instant.toEpochMilli on extreme intervals;
            // pre-1970 truncateToMonths cases are already excluded because multi-month intervals are declined on DATETIME.
            return StepResult.UNSUPPORTED;
        }
    }

    private static StepResult invertValueSet(
        Source src,
        Expression operand,
        DataType type,
        Rounding.Prepared rounding,
        long safeRadius,
        ValueSet vs
    ) {
        long minStart = Long.MAX_VALUE, maxStart = Long.MIN_VALUE;
        boolean anyAligned = false;
        for (Literal lit : vs.values()) {
            long epoch = (long) lit.value();
            long ms = type == DATE_NANOS ? epoch / NANOS_PER_MILLI : epoch;
            if (isUnsafe(ms, safeRadius)) {
                return StepResult.UNSUPPORTED;
            }
            long startMs = rounding.round(ms);
            if (isAligned(epoch, ms, startMs, type)) {
                anyAligned = true;
                minStart = Math.min(minStart, startMs);
                maxStart = Math.max(maxStart, startMs);
            }
        }
        if (anyAligned == false) {
            return StepResult.EMPTY;
        }
        return StepResult.step(
            operand,
            new RangeBounds(type, bound(src, type, minStart, true), upperNextBound(src, type, rounding.nextRoundingValue(maxStart)))
        );
    }

    private static StepResult invertRangeBounds(
        Source src,
        Expression operand,
        DataType type,
        Rounding.Prepared rounding,
        long safeRadius,
        long offsetMs,
        boolean requireBothBounds,
        RangeBounds rb
    ) {
        if (safeRadius > 0L && (rb.upper() == null || (rb.lower() == null && (requireBothBounds || offsetMs != 0L)))) {
            return StepResult.UNSUPPORTED;
        }
        Bound newLower = null;
        if (rb.lower() != null) {
            long epoch = (long) rb.lower().value().value();
            long ms = type == DATE_NANOS ? epoch / NANOS_PER_MILLI : epoch;
            if (isUnsafe(ms, safeRadius)) {
                return StepResult.UNSUPPORTED;
            }
            long startMs = rounding.round(ms);
            boolean advance = (type == DATE_NANOS && startMs < 0L)
                || rb.lower().inclusive() == false
                || isAligned(epoch, ms, startMs, type) == false;
            long lowerMs = advance ? rounding.nextRoundingValue(startMs) : startMs;
            if (type == DATE_NANOS && (lowerMs < 0L || lowerMs > MAX_NANOS_MILLIS)) {
                return StepResult.EMPTY;
            }
            newLower = bound(src, type, lowerMs, true);
        }
        Bound newUpper = null;
        if (rb.upper() != null) {
            long epoch = (long) rb.upper().value().value();
            long ms = type == DATE_NANOS ? epoch / NANOS_PER_MILLI : epoch;
            if (isUnsafe(ms, safeRadius)) {
                return StepResult.UNSUPPORTED;
            }
            long startMs = rounding.round(ms);
            if (rb.upper().inclusive() == false && isAligned(epoch, ms, startMs, type)) {
                if (type == DATE_NANOS && startMs <= 0L) {
                    return StepResult.EMPTY;
                }
                newUpper = bound(src, type, startMs, false);
            } else {
                long nextMs = rounding.nextRoundingValue(startMs);
                if (type == DATE_NANOS && nextMs <= 0L) {
                    return StepResult.EMPTY;
                }
                newUpper = upperNextBound(src, type, nextMs);
            }
        }
        if (newLower != null && newUpper != null) {
            long lo = (long) newLower.value().value(), hi = (long) newUpper.value().value();
            if (newUpper.inclusive() ? lo > hi : lo >= hi) {
                return StepResult.EMPTY;
            }
        }
        return StepResult.step(operand, new RangeBounds(type, newLower, newUpper));
    }

    private static boolean isUnsafe(long ms, long safeRadius) {
        return safeRadius > 0L && (ms <= Long.MIN_VALUE + safeRadius || ms >= Long.MAX_VALUE - safeRadius);
    }

    private static boolean isAligned(long epoch, long ms, long startMs, DataType type) {
        return startMs == ms && (type != DATE_NANOS || epoch % NANOS_PER_MILLI == 0L);
    }

    private static Bound bound(Source src, DataType type, long ms, boolean inc) {
        return new Bound(new Literal(src, type == DATE_NANOS ? ms * NANOS_PER_MILLI : ms, type), inc);
    }

    private static Bound upperNextBound(Source src, DataType type, long nextMs) {
        return type == DATE_NANOS && nextMs > MAX_NANOS_MILLIS
            ? new Bound(new Literal(src, DateUtils.MAX_NANOSECOND, DATE_NANOS), true)
            : bound(src, type, nextMs, false);
    }
}
