/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.BucketSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.AggregateSerializationTests;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.plan.logical.AbstractLogicalPlanSerializationTests.randomFieldAttributes;

public class SampledTimeSeriesAggregateExecSerializationTests extends AbstractPhysicalPlanSerializationTests<
    SampledTimeSeriesAggregateExec> {
    @Override
    protected SampledTimeSeriesAggregateExec createTestInstance() {
        return new SampledTimeSeriesAggregateExec(
            randomSource(),
            randomChild(0),
            randomFieldAttributes(0, 5, false),
            AggregateSerializationTests.randomAggregates(),
            randomFrom(AggregatorMode.values()),
            randomFieldAttributes(0, 5, false),
            randomEstimatedRowSize(),
            randomTimeBucket(),
            randomProbability(),
            randomLong()
        );
    }

    @Override
    protected SampledTimeSeriesAggregateExec mutateInstance(SampledTimeSeriesAggregateExec instance) throws IOException {
        PhysicalPlan child = instance.child();
        List<? extends Expression> groupings = instance.groupings();
        List<? extends NamedExpression> aggregates = instance.aggregates();
        AggregatorMode mode = instance.getMode();
        List<Attribute> intermediateAttributes = instance.intermediateAttributes();
        Integer estimatedRowSize = instance.estimatedRowSize();
        Expression sampleProbability = instance.sampleProbability();
        Bucket timeBucket = instance.timeBucket();
        long seed = instance.seed();
        switch (between(0, 8)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            case 1 -> groupings = randomValueOtherThan(groupings, () -> randomFieldAttributes(0, 5, false));
            case 2 -> aggregates = randomValueOtherThan(aggregates, AggregateSerializationTests::randomAggregates);
            case 3 -> mode = randomValueOtherThan(mode, () -> randomFrom(AggregatorMode.values()));
            case 4 -> intermediateAttributes = randomValueOtherThan(intermediateAttributes, () -> randomFieldAttributes(0, 5, false));
            case 5 -> estimatedRowSize = randomValueOtherThan(
                estimatedRowSize,
                AbstractPhysicalPlanSerializationTests::randomEstimatedRowSize
            );
            case 6 -> sampleProbability = randomValueOtherThan(
                sampleProbability,
                SampledTimeSeriesAggregateExecSerializationTests::randomProbability
            );
            case 7 -> seed = randomValueOtherThan(seed, ESTestCase::randomLong);
            case 8 -> timeBucket = randomValueOtherThan(timeBucket, this::randomTimeBucket);
            default -> throw new IllegalStateException();
        }
        return new SampledTimeSeriesAggregateExec(
            instance.source(),
            child,
            groupings,
            aggregates,
            mode,
            intermediateAttributes,
            estimatedRowSize,
            timeBucket,
            sampleProbability,
            seed
        );
    }

    private static Expression randomProbability() {
        return Literal.fromDouble(Source.EMPTY, randomDoubleBetween(0, 1, false));
    }

    private Bucket randomTimeBucket() {
        return randomBoolean() ? null : BucketSerializationTests.createRandomBucket(configuration());
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }
}
