/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;

public class TsidSampleSerializationTests extends AbstractExpressionSerializationTests<TsidSample> {

    @Override
    protected TsidSample createTestInstance() {
        return new TsidSample(randomSource(), randomChild(), randomChild(), randomChild());
    }

    @Override
    protected TsidSample mutateInstance(TsidSample instance) throws IOException {
        Expression tsid = instance.tsid();
        Expression probability = instance.probability();
        Expression seed = instance.seed();
        switch (between(0, 2)) {
            case 0 -> tsid = randomValueOtherThan(tsid, AbstractExpressionSerializationTests::randomChild);
            case 1 -> probability = randomValueOtherThan(probability, AbstractExpressionSerializationTests::randomChild);
            case 2 -> seed = randomValueOtherThan(seed, AbstractExpressionSerializationTests::randomChild);
            default -> throw new AssertionError("unexpected mutation");
        }
        return new TsidSample(instance.source(), tsid, probability, seed);
    }
}
