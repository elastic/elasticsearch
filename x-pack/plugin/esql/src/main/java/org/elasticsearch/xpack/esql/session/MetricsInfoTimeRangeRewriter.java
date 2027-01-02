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
import org.elasticsearch.xpack.esql.core.expression.NameId;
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
import java.util.HashMap;
import java.util.Map;

/**
 * Caps how far back {@code METRICS_INFO} and {@code TS_INFO} read, see {@link EsqlFlags#ESQL_METRICS_INFO_MAX_TIME_RANGE}.
 * These commands read every time series in the requested time range, which is slow when the range is wide or when there is
 * no range at all.
 */
final class MetricsInfoTimeRangeRewriter {

    private MetricsInfoTimeRangeRewriter() {}

    /**
     * The range of {@code @timestamp} that the query itself restricts each {@code METRICS_INFO} and {@code TS_INFO} to, with
     * a {@code WHERE} ahead of it. A command with no such {@code WHERE} has the range with no ends.
     * <p>
     * The ranges are read from the parsed plan and used on the analyzed one, so a command is found by the id of its first
     * column. The command makes its columns when it is parsed and analysis keeps them, and no two commands share an id, also
     * in a plan that is built rather than parsed, where every command has the same source. Each command has a range of its
     * own: two branches of a {@code FORK} can read time ranges that are far apart, and a cap that goes by a range covering
     * both would leave nothing of the earlier one.
     */
    record QueryTimeRanges(Map<NameId, TimeRange> byCommand) {
        /** No range from the query, for a plan with none of these commands or when the cap is off. */
        static final QueryTimeRanges NONE = new QueryTimeRanges(Map.of());

        /**
         * The range of an info command of the analyzed plan. A command that is not found gets the range that covers the ones
         * of all the commands, which is at least as wide as its own.
         */
        TimeRange of(LogicalPlan infoCommand) {
            TimeRange range = byCommand.get(id(infoCommand));
            if (range != null) {
                return range;
            }
            return byCommand.values().stream().reduce(TimeRange::cover).orElse(TimeRange.UNBOUNDED);
        }

        /** What tells an info command apart, in the parsed plan and in the analyzed one: the id of its first column. */
        static NameId id(LogicalPlan infoCommand) {
            return infoCommand.output().getFirst().id();
        }
    }

    /**
     * The range of {@code @timestamp} that the query itself restricts {@code METRICS_INFO} and {@code TS_INFO} to, with a
     * {@code WHERE} ahead of them. It is the time range that the query asks for, just like the one of the request filter, so
     * that a query reads the same data whichever of the two carries its time range.
     * <p>
     * The ranges are read from the parsed plan, see {@link QueryTimeRangeExtractor}, which is why they are not found while
     * capping the analyzed plan.
     * <p>
     * The ranges are only of use to {@link #capTimeRange}, so the plan is not looked at when {@code maxTimeRange} leaves the
     * cap off.
     */
    static QueryTimeRanges queryTimeRanges(
        LogicalPlan parsed,
        TimeValue maxTimeRange,
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry
    ) {
        if (isCapped(maxTimeRange) == false) {
            return QueryTimeRanges.NONE;
        }
        Map<NameId, TimeRange> byCommand = new HashMap<>();
        for (LogicalPlan info : parsed.collect(MetricsInfoTimeRangeRewriter::isInfoCommand)) {
            TimeRange covering = null;
            // Only what sits below the command filters the data that it reads
            for (LogicalPlan child : info.children()) {
                for (TimeRange range : QueryTimeRangeExtractor.ranges(child, configuration, functionRegistry).values()) {
                    covering = covering == null ? range : covering.cover(range);
                }
            }
            // A command ahead of a FORK is in the plan once for each branch
            byCommand.merge(QueryTimeRanges.id(info), covering == null ? TimeRange.UNBOUNDED : covering, TimeRange::cover);
        }
        return byCommand.isEmpty() ? QueryTimeRanges.NONE : new QueryTimeRanges(byCommand);
    }

    /**
     * Caps the time range filter of {@code METRICS_INFO} and {@code TS_INFO} to {@code maxTimeRange}, and warns if that narrows
     * the time range of any of them.
     *
     * @param queryTimeRanges the time range that the query restricts each of these commands to, see {@link #queryTimeRanges}.
     *                        The requested time range of a command is what both this and the range of {@code requestFilter}
     *                        allow.
     */
    static LogicalPlan capTimeRange(
        LogicalPlan plan,
        TimeValue maxTimeRange,
        @Nullable QueryBuilder requestFilter,
        QueryTimeRanges queryTimeRanges,
        Instant now
    ) {
        if (isCapped(maxTimeRange) == false || plan.anyMatch(MetricsInfoTimeRangeRewriter::isInfoCommand) == false) {
            return plan;
        }
        TimeRange requestRange = requestedRange(requestFilter, now);
        var rewritten = plan.transformUp(UnaryPlan.class, p -> {
            if (isInfoCommand(p)) {
                Instant from = cappedStart(maxTimeRange, queryTimeRanges.of(p).intersect(requestRange), now);
                if (from == null) {
                    return p;
                }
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
     * The start of what an info command reads of its requested range, or {@code null} if the range is within the cap.
     * <p>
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
    @Nullable
    private static Instant cappedStart(TimeValue maxTimeRange, TimeRange requested, Instant now) {
        long end = requested.to() == null ? now.toEpochMilli() : Math.min(requested.to(), now.toEpochMilli());
        // the cap is positive, so only the subtraction can overflow
        long fromMillis = end >= Long.MIN_VALUE + maxTimeRange.millis() ? end - maxTimeRange.millis() : Long.MIN_VALUE;
        if (requested.from() != null && fromMillis <= requested.from()) {
            return null;
        }
        return Instant.ofEpochMilli(fromMillis);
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
