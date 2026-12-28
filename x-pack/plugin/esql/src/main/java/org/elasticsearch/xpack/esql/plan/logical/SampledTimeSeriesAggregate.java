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
 * {@link TimeSeriesAggregate}, whose input is sampled: whole time series are sampled with the probability and the seed of
 * the {@link SampledAggregate} after it (see {@code TSID_HASH}), and the points of the sampled time series with the
 * {@code sampleProbability} (see {@code SAMPLE}). It corrects its results for sampling the points, and
 * the {@link SampledAggregate}, which aggregates the time series, corrects its results for sampling the time series.
 * Without sampling points (a {@code sampleProbability} of 1), the value of each sampled time series stays exact.
 * <p>
 * It's used to approximate a time-series query ({@code TS ... | STATS ...}).
 */
public class SampledTimeSeriesAggregate extends TimeSeriesAggregate {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "SampledTimeSeriesAggregate",
        SampledTimeSeriesAggregate::new
    );

    // The seed isn't used yet (always 0).
    private final Expression sampleProbability;
    private final long seed;

    public SampledTimeSeriesAggregate(
        Source source,
        LogicalPlan child,
        List<Expression> groupings,
        List<? extends NamedExpression> aggregates,
        Bucket timeBucket,
        Expression timestamp,
        Origin origin,
        Expression sampleProbability,
        long seed,
        boolean singlePass
    ) {
        super(source, child, groupings, aggregates, timeBucket, timestamp, origin, singlePass);
        this.sampleProbability = sampleProbability;
        this.seed = seed;
    }

    /**
     * Returns the given time-series aggregate, with its input sampled by whole time series, and by points of the sampled
     * time series.
     */
    public static SampledTimeSeriesAggregate of(TimeSeriesAggregate aggregate, Expression sampleProbability, long seed) {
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
        this.seed = in.readLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeNamedWriteable(sampleProbability);
        out.writeLong(seed);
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

    public long seed() {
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
        return Objects.equals(sampleProbability, other.sampleProbability) && seed == other.seed;
    }
}
