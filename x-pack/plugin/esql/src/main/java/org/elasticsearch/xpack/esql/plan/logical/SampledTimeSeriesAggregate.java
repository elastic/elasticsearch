/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * {@link TimeSeriesAggregate}, whose input is sampled by sampling whole time series with the
 * {@code sampleProbability} (see {@link org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidSample}).
 * The value of each sampled time series stays exact.
 * <p>
 * It's used to approximate a time-series query ({@code TS ... | STATS ...}). The {@link SampledAggregate} after it, which
 * aggregates the time series, corrects its results for this sampling.
 */
public class SampledTimeSeriesAggregate extends TimeSeriesAggregate {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "SampledTimeSeriesAggregate",
        SampledTimeSeriesAggregate::new
    );

    private final Expression sampleProbability;
    private final Expression seed;

    public SampledTimeSeriesAggregate(
        Source source,
        LogicalPlan child,
        List<Expression> groupings,
        List<? extends NamedExpression> aggregates,
        Bucket timeBucket,
        Expression timestamp,
        Origin origin,
        Expression sampleProbability,
        Expression seed,
        boolean singlePass
    ) {
        super(source, child, groupings, aggregates, timeBucket, timestamp, origin, singlePass);
        this.sampleProbability = sampleProbability;
        this.seed = seed;
    }

    /**
     * Returns the given time-series aggregate, with its input sampled by whole time series.
     */
    public static SampledTimeSeriesAggregate of(TimeSeriesAggregate aggregate, Expression sampleProbability, Expression seed) {
        return new SampledTimeSeriesAggregate(
            aggregate.source(),
            aggregate.child(),
            aggregate.groupings(),
            aggregate.aggregates(),
            aggregate.timeBucket(),
            aggregate.timestamp(),
            aggregate.origin(),
            sampleProbability,
            seed,
            aggregate.singlePass()
        );
    }

    private SampledTimeSeriesAggregate(StreamInput in) throws IOException {
        super(in);
        this.sampleProbability = in.readNamedWriteable(Expression.class);
        this.seed = in.readNamedWriteable(Expression.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeNamedWriteable(sampleProbability);
        out.writeNamedWriteable(seed);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<Aggregate> info() {
        // The singlePass flag must be the last property (see TimeSeriesAggregate#nodeProperties).
        return NodeInfo.create(
            this,
            SampledTimeSeriesAggregate::new,
            child(),
            groupings,
            aggregates,
            timeBucket(),
            timestamp(),
            origin(),
            sampleProbability,
            seed,
            singlePass()
        );
    }

    @Override
    public SampledTimeSeriesAggregate replaceChild(LogicalPlan newChild) {
        return new SampledTimeSeriesAggregate(
            source(),
            newChild,
            groupings,
            aggregates,
            timeBucket(),
            timestamp(),
            origin(),
            sampleProbability,
            seed,
            singlePass()
        );
    }

    @Override
    public SampledTimeSeriesAggregate with(
        LogicalPlan child,
        List<Expression> newGroupings,
        List<? extends NamedExpression> newAggregates
    ) {
        return new SampledTimeSeriesAggregate(
            source(),
            child,
            newGroupings,
            newAggregates,
            timeBucket(),
            timestamp(),
            origin(),
            sampleProbability,
            seed,
            singlePass()
        );
    }

    @Override
    public LogicalPlan withTimestamp(Expression newTimestamp) {
        if (newTimestamp.equals(timestamp())) {
            return this;
        }
        return new SampledTimeSeriesAggregate(
            source(),
            child(),
            groupings,
            aggregates,
            timeBucket(),
            newTimestamp,
            origin(),
            sampleProbability,
            seed,
            singlePass()
        );
    }

    @Override
    public SampledTimeSeriesAggregate withSinglePass() {
        return new SampledTimeSeriesAggregate(
            source(),
            child(),
            groupings,
            aggregates,
            timeBucket(),
            timestamp(),
            origin(),
            sampleProbability,
            seed,
            true
        );
    }

    /**
     * Returns this aggregate without sampling its input.
     */
    public TimeSeriesAggregate withoutSampling() {
        return new TimeSeriesAggregate(source(), child(), groupings, aggregates, timeBucket(), timestamp(), origin(), singlePass());
    }

    public Expression sampleProbability() {
        return sampleProbability;
    }

    public Expression seed() {
        return seed;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), sampleProbability, seed);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        SampledTimeSeriesAggregate other = (SampledTimeSeriesAggregate) obj;
        return Objects.equals(sampleProbability, other.sampleProbability) && Objects.equals(seed, other.seed);
    }
}
