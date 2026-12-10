/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.HashSet;
import java.util.Set;

/**
 * Decides whether a time-series aggregation only needs the newest matching document of each time series, so that its source can
 * skip the rest; see {@code TimeSeriesSourceOperator}.
 * <p>
 * {@code LAST_OVER_TIME} per {@code _tsid} only reads the newest value of each series, and dimension values are the same in every
 * document of a series. Grouped by a time bucket too, it only reads the newest value of each bucket of each series. Three things
 * must hold for the newest matching document of each series or bucket to be enough:
 * <ul>
 *     <li>
 *         the aggregation groups by {@code _tsid} alone, or by {@code _tsid} and a time bucket that rounds {@code @timestamp}
 *         down, and computes nothing but {@code LAST_OVER_TIME} and per-series constants;
 *     </li>
 *     <li>
 *         the query requires every {@code LAST_OVER_TIME} field to exist, which {@code IgnoreNullMetrics} usually takes care of,
 *         so the newest matching document has a value for each of them;
 *     </li>
 *     <li>
 *         nothing between the source and the aggregation drops rows, so all filters were pushed down to the query.
 *     </li>
 * </ul>
 */
final class NewestDocPerTsid {
    private NewestDocPerTsid() {}

    /**
     * How the source may skip documents.
     *
     * @param timeBucket rounds timestamps down to the start of their time bucket, if the source needs the newest document of each
     *                   bucket of each series; {@code null} if it needs the newest document of each series
     */
    record Mode(@Nullable Rounding.Prepared timeBucket) {}

    static boolean suffices(TimeSeriesAggregateExec aggregate) {
        return mode(aggregate, FoldContext.small()) != null;
    }

    /**
     * How the source of {@code aggregate} may skip documents, or {@code null} if it needs every matching document.
     */
    @Nullable
    static Mode mode(TimeSeriesAggregateExec aggregate, FoldContext foldContext) {
        if (groupsByTsidAndTimeBucket(aggregate) == false) {
            return null;
        }
        if (aggregate.timeBucket() != null && roundsTimestampDown(aggregate.timeBucket()) == false) {
            return null;
        }
        EsQueryExec source = sourceWithoutDroppingRows(aggregate.child());
        if (source == null) {
            return null;
        }
        Set<String> lastOverTimeFields = new HashSet<>();
        for (NamedExpression ne : aggregate.aggregates()) {
            // Groupings may come back aliased, as a named BUCKET does
            if (Alias.unwrap(ne) instanceof Attribute attribute) {
                if (aggregate.groupings().contains(attribute) == false) {
                    return null;
                }
            } else if (ne instanceof Alias alias && alias.child() instanceof AggregateFunction af) {
                if (af.hasFilter() || af.hasWindow()) {
                    return null;
                }
                switch (af) {
                    case LastOverTime lastOverTime -> {
                        if (lastOverTime.field() instanceof FieldAttribute field
                            && lastOverTime.timestamp() instanceof FieldAttribute timestamp
                            && DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(timestamp.fieldName().string())) {
                            lastOverTimeFields.add(EsPhysicalOperationProviders.getFieldName(field));
                        } else {
                            return null;
                        }
                    }
                    case FirstDocId ignored -> {
                        // Any document of a series identifies it
                    }
                    case DimensionValues ignored when onlyDimensions(af) -> {
                        // Dimensions are the same in every document of a series
                    }
                    case PackDimsAgg ignored when onlyDimensions(af) -> {
                        // Dimensions are the same in every document of a series
                    }
                    case Values ignored when onlyDimensions(af) -> {
                        // Dimensions are the same in every document of a series
                    }
                    default -> {
                        return null;
                    }
                }
            } else {
                return null;
            }
        }
        if (lastOverTimeFields.isEmpty()
            || EsPhysicalOperationProviders.nullsFilteredFieldsAfterSourceQueries(source.queryBuilderAndTags())
                .containsAll(lastOverTimeFields) == false) {
            return null;
        }
        return new Mode(aggregate.timeBucket() == null ? null : aggregate.timeBucket().getDateRounding(foldContext, null, null));
    }

    /**
     * Whether {@code aggregate} groups by {@code _tsid} alone, or by {@code _tsid} and its time bucket, which the first pass of a
     * time-series aggregation always groups by second.
     */
    private static boolean groupsByTsidAndTimeBucket(TimeSeriesAggregateExec aggregate) {
        return aggregate.groupings().size() == (aggregate.timeBucket() == null ? 1 : 2)
            && aggregate.groupings().getFirst() instanceof MetadataAttribute tsid
            && MetadataAttribute.TSID_FIELD.equals(tsid.name());
    }

    /**
     * Whether {@code timeBucket} rounds {@code @timestamp} in millis down to the start of its bucket, which is how the source
     * tells the buckets of a series apart.
     */
    private static boolean roundsTimestampDown(Bucket timeBucket) {
        return timeBucket.field() instanceof FieldAttribute field
            && DataStreamTimestampFieldMapper.DEFAULT_PATH.equals(field.fieldName().string())
            && field.dataType() == DataType.DATETIME
            && timeBucket.roundingConfiguration() == Rounding.RoundingConvention.DOWN;
    }

    private static boolean onlyDimensions(AggregateFunction af) {
        for (Expression field : af.fields()) {
            for (Attribute attribute : field.references()) {
                if (attribute.isDimension() == false) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * The source feeding {@code plan}, if nothing in between drops rows. Only the time-series source uses the result, and it checks
     * that each segment is sorted the time-series way.
     */
    private static EsQueryExec sourceWithoutDroppingRows(PhysicalPlan plan) {
        PhysicalPlan current = plan;
        while (current instanceof FieldExtractExec || current instanceof EvalExec || current instanceof ProjectExec) {
            current = ((UnaryExec) current).child();
        }
        if (current instanceof EsQueryExec source
            && source.limit() == null
            && (source.sorts() == null || source.sorts().isEmpty())
            && source.queryBuilderAndTags().size() == 1
            && source.queryBuilderAndTags().getFirst().tags().isEmpty()) {
            return source;
        }
        return null;
    }
}
