/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Physical counterpart of {@link org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate}: a
 * {@link TimeSeriesAggregateExec}, whose input is sampled by sampling whole time series, and their points with the
 * {@code sampleProbability}.
 */
public class SampledTimeSeriesAggregateExec extends TimeSeriesAggregateExec implements IsSampled {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "SampledTimeSeriesAggregateExec",
        SampledTimeSeriesAggregateExec::new
    );

    // The seed isn't used yet (always 0).
    private final Expression sampleProbability;
    private final long seed;

    public SampledTimeSeriesAggregateExec(
        Source source,
        PhysicalPlan child,
        List<? extends Expression> groupings,
        List<? extends NamedExpression> aggregates,
        AggregatorMode mode,
        List<Attribute> intermediateAttributes,
        Integer estimatedRowSize,
        Bucket timeBucket,
        Expression sampleProbability,
        long seed
    ) {
        super(source, child, groupings, aggregates, mode, intermediateAttributes, estimatedRowSize, timeBucket);
        this.sampleProbability = sampleProbability;
        this.seed = seed;
    }

    private SampledTimeSeriesAggregateExec(StreamInput in) throws IOException {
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
    protected NodeInfo<AggregateExec> info() {
        return NodeInfo.create(
            this,
            SampledTimeSeriesAggregateExec::new,
            child(),
            groupings(),
            aggregates(),
            getMode(),
            intermediateAttributes(),
            estimatedRowSize(),
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    @Override
    public SampledTimeSeriesAggregateExec replaceChild(PhysicalPlan newChild) {
        return new SampledTimeSeriesAggregateExec(
            source(),
            newChild,
            groupings(),
            aggregates(),
            getMode(),
            intermediateAttributes(),
            estimatedRowSize(),
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    @Override
    public AggregateExec withAggregates(List<? extends NamedExpression> newAggregates) {
        return new SampledTimeSeriesAggregateExec(
            source(),
            child(),
            groupings(),
            newAggregates,
            getMode(),
            intermediateAttributes(),
            estimatedRowSize(),
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    @Override
    public SampledTimeSeriesAggregateExec withMode(AggregatorMode newMode) {
        return new SampledTimeSeriesAggregateExec(
            source(),
            child(),
            groupings(),
            aggregates(),
            newMode,
            intermediateAttributes(),
            estimatedRowSize(),
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    @Override
    public SampledTimeSeriesAggregateExec withIntermediateAttributes(List<Attribute> newIntermediateAttributes) {
        return new SampledTimeSeriesAggregateExec(
            source(),
            child(),
            groupings(),
            aggregates(),
            getMode(),
            newIntermediateAttributes,
            estimatedRowSize(),
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    @Override
    protected AggregateExec withEstimatedSize(int estimatedRowSize) {
        return new SampledTimeSeriesAggregateExec(
            source(),
            child(),
            groupings(),
            aggregates(),
            getMode(),
            intermediateAttributes(),
            estimatedRowSize,
            timeBucket(),
            sampleProbability,
            seed
        );
    }

    /**
     * Returns this aggregate without sampling its input.
     */
    @Override
    public TimeSeriesAggregateExec withoutSampling() {
        return new TimeSeriesAggregateExec(
            source(),
            child(),
            groupings(),
            aggregates(),
            getMode(),
            intermediateAttributes(),
            estimatedRowSize(),
            timeBucket()
        );
    }

    @Override
    public Expression sampleProbability() {
        return sampleProbability;
    }

    @Override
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
        SampledTimeSeriesAggregateExec other = (SampledTimeSeriesAggregateExec) obj;
        return Objects.equals(sampleProbability, other.sampleProbability) && seed == other.seed;
    }
}
