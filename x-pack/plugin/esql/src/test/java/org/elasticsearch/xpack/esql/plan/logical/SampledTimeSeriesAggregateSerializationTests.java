/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.BucketSerializationTests;

import java.io.IOException;
import java.util.List;

public class SampledTimeSeriesAggregateSerializationTests extends AbstractLogicalPlanSerializationTests<SampledTimeSeriesAggregate> {
    @Override
    protected SampledTimeSeriesAggregate createTestInstance() {
        return new SampledTimeSeriesAggregate(
            randomSource(),
            randomChild(0),
            randomGroupings(),
            AggregateSerializationTests.randomAggregates(),
            BucketSerializationTests.createRandomBucket(configuration()),
            AbstractExpressionSerializationTests.randomChild(),
            TimeSeriesAggregate.Origin.TS_COMMAND,
            randomProbability(),
            randomLong(),
            randomBoolean()
        );
    }

    @Override
    protected SampledTimeSeriesAggregate mutateInstance(SampledTimeSeriesAggregate instance) throws IOException {
        LogicalPlan child = instance.child();
        List<Expression> groupings = instance.groupings();
        List<? extends NamedExpression> aggregates = instance.aggregates();
        Bucket timeBucket = instance.timeBucket();
        TimeSeriesAggregate.Origin origin = instance.origin();
        Expression sampleProbability = instance.sampleProbability();
        Expression timestamp = instance.timestamp();
        long seed = instance.seed();
        boolean singlePass = instance.singlePass();
        switch (between(0, 8)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            case 1 -> groupings = randomValueOtherThan(groupings, SampledTimeSeriesAggregateSerializationTests::randomGroupings);
            case 2 -> aggregates = randomValueOtherThan(aggregates, AggregateSerializationTests::randomAggregates);
            case 3 -> timeBucket = randomValueOtherThan(timeBucket, () -> BucketSerializationTests.createRandomBucket(configuration()));
            case 4 -> origin = randomValueOtherThan(origin, () -> randomFrom(TimeSeriesAggregate.Origin.values()));
            case 5 -> sampleProbability = randomValueOtherThan(
                sampleProbability,
                SampledTimeSeriesAggregateSerializationTests::randomProbability
            );
            case 6 -> seed = randomValueOtherThan(seed, ESTestCase::randomLong);
            case 7 -> timestamp = randomValueOtherThan(timestamp, AbstractExpressionSerializationTests::randomChild);
            case 8 -> singlePass = singlePass == false;
            default -> throw new IllegalStateException();
        }
        return new SampledTimeSeriesAggregate(
            instance.source(),
            child,
            groupings,
            aggregates,
            timeBucket,
            timestamp,
            origin,
            sampleProbability,
            seed,
            singlePass
        );
    }

    private static List<Expression> randomGroupings() {
        return randomFieldAttributes(0, 5, false).stream().map(a -> (Expression) a).toList();
    }

    private static Expression randomProbability() {
        return Literal.fromDouble(Source.EMPTY, randomDoubleBetween(0, 1, false));
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }
}
