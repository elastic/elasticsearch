/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.BoundSemantics;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.OpenTimestampBounds;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.InfoCommandPlanUtils;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.QueryTimeRangeExtractor.TimeRange;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

/**
 * Caps how far back {@code METRICS_INFO} and {@code TS_INFO} read, see {@link EsqlFlags#ESQL_METRICS_INFO_MAX_TIME_RANGE}.
 * These commands read every time series in the requested time range, which is slow when the range is wide or when there is
 * no range at all.
 */
final class MetricsInfoTimeRangeRewriter {

    private MetricsInfoTimeRangeRewriter() {}

    /**
     * The range of {@code @timestamp} that the query itself restricts {@code METRICS_INFO} and {@code TS_INFO} to, with a
     * {@code WHERE} ahead of them. It is the time range that the query asks for, just like the one of the request filter, so
     * that a query reads the same data whichever of the two carries its time range.
     * <p>
     * The range is read from the parsed plan, see {@link QueryTimeRangeExtractor}, which is why it is not found while capping
     * the analyzed plan. A query with more than one of these commands gets the range that covers what each of them asks for.
     * <p>
     * The range is only of use to {@link #capTimeRange}, so the plan is not looked at when {@code maxTimeRange} leaves the
     * cap off.
     */
    static TimeRange queryTimeRange(
        LogicalPlan parsed,
        TimeValue maxTimeRange,
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry
    ) {
        if (isCapped(maxTimeRange) == false) {
            return TimeRange.UNBOUNDED;
        }
        TimeRange covering = null;
        for (LogicalPlan info : parsed.collect(MetricsInfoTimeRangeRewriter::isInfoCommand)) {
            // Only what sits below the command filters the data that it reads
            for (LogicalPlan child : info.children()) {
                for (TimeRange range : QueryTimeRangeExtractor.ranges(child, configuration, functionRegistry).values()) {
                    covering = covering == null ? range : covering.cover(range);
                }
            }
        }
        return covering == null ? TimeRange.UNBOUNDED : covering;
    }

    /**
     * Caps the time range filter of {@code METRICS_INFO} and {@code TS_INFO} to {@code maxTimeRange}, and warns if that narrows
     * the time range.
     *
     * @param queryTimeRange the time range that the query restricts these commands to, see {@link #queryTimeRange}. The
     *                       requested time range is what both this and the range of {@code requestFilter} allow.
     */
    static LogicalPlan capTimeRange(
        LogicalPlan plan,
        TimeValue maxTimeRange,
        @Nullable QueryBuilder requestFilter,
        TimeRange queryTimeRange,
        Instant now
    ) {
        if (isCapped(maxTimeRange) == false || plan.anyMatch(MetricsInfoTimeRangeRewriter::isInfoCommand) == false) {
            return plan;
        }
        return capTimeRange(plan, maxTimeRange, queryTimeRange.intersect(requestedRange(requestFilter, now)), now);
    }

    private static boolean isCapped(TimeValue maxTimeRange) {
        return maxTimeRange.millis() > 0;
    }

    private static boolean isInfoCommand(LogicalPlan plan) {
        return plan instanceof TsInfo || plan instanceof MetricsInfo;
    }

    /**
     * The time range of the request filter. An end that the filter leaves open is open here too, for the {@code WHERE} of the
     * query to set: the two can each carry one end of the time range.
     * <p>
     * The range is the one that the filter matches on the index, with its time zone and with an upper end such as a date
     * without a time rounded up. An end that is read earlier than that moves the cap to before the data that the query reads,
     * or makes the range look empty and so within the cap.
     */
    private static TimeRange requestedRange(@Nullable QueryBuilder requestFilter, Instant now) {
        OpenTimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(
            requestFilter,
            now::toEpochMilli,
            BoundSemantics.ZONED_RANGE_QUERY
        );
        return bounds == null ? TimeRange.UNBOUNDED : TimeRange.of(bounds.start(), bounds.end());
    }

    /**
     * Reads {@code [max(t1, t2 - cap), t2]} of a requested range {@code [t1, t2]}. A range with no end is taken to end now, and
     * one with no start to go back further than the cap.
     * <p>
     * So is a range that ends later than now, such as this week or {@code now+2h}: the cap is counted back from now, and
     * the range still ends where it was asked to. Counted back from an end that is days ahead, the cap would only leave time
     * that has no data yet.
     * <p>
     * The start that the cap leaves can be before the epoch, as a {@code date} field holds such timestamps too: a range
     * back then is capped like any other, rather than cut off at the epoch.
     */
    private static LogicalPlan capTimeRange(LogicalPlan plan, TimeValue maxTimeRange, TimeRange requested, Instant now) {
        long end = requested.to() == null ? now.toEpochMilli() : Math.min(requested.to(), now.toEpochMilli());
        // the cap is positive, so only the subtraction can overflow
        long fromMillis = end >= Long.MIN_VALUE + maxTimeRange.millis() ? end - maxTimeRange.millis() : Long.MIN_VALUE;
        if (requested.from() != null && fromMillis <= requested.from()) {
            return plan;
        }
        Instant from = Instant.ofEpochMilli(fromMillis);
        var rewritten = plan.transformUp(UnaryPlan.class, p -> {
            if (isInfoCommand(p)) {
                LogicalPlan capped = p.child().transformUp(EsRelation.class, r -> capRelation(r, from));
                return capped == p.child() ? p : p.replaceChild(capped);
            }
            return p;
        });
        if (rewritten != plan) {
            rewritten.forEachDown(LogicalPlan.class, LogicalPlan::setAnalyzed);
            HeaderWarning.addWarning(InfoCommandPlanUtils.TIME_RANGE_LIMIT_WARNING_PREFIX + "[{}]", maxTimeRange);
        }
        return rewritten;
    }

    private static LogicalPlan capRelation(EsRelation r, Instant from) {
        if (r.indexMode().isTsdb() == false) {
            return r;
        }
        Attribute timestamp = r.output().stream().filter(a -> MetadataAttribute.TIMESTAMP_FIELD.equals(a.name())).findFirst().orElse(null);
        if (timestamp == null) {
            return r;
        }
        Literal bound = lowerBound(r.source(), timestamp.dataType(), from);
        if (bound == null) {
            return r;
        }
        return new Filter(r.source(), r, new GreaterThanOrEqual(r.source(), timestamp, bound, ZoneOffset.UTC));
    }

    @Nullable
    private static Literal lowerBound(Source source, DataType timestampType, Instant from) {
        if (timestampType == DataType.DATETIME) {
            return Literal.dateTime(source, from);
        }
        if (timestampType == DataType.DATE_NANOS) {
            if (from.isBefore(Instant.EPOCH)) {
                // date_nanos holds nothing before the epoch, so there is nothing to leave out
                return null;
            }
            return new Literal(source, ChronoUnit.NANOS.between(Instant.EPOCH, from), DataType.DATE_NANOS);
        }
        return null;
    }

}
