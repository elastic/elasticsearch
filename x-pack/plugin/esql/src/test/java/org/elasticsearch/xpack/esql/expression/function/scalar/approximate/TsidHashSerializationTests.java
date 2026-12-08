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

public class TsidHashSerializationTests extends AbstractExpressionSerializationTests<TsidHash> {

    @Override
    protected TsidHash createTestInstance() {
        return new TsidHash(randomSource(), randomChild(), randomChild());
    }

    @Override
    protected TsidHash mutateInstance(TsidHash instance) throws IOException {
        Expression tsid = instance.tsid();
        Expression seed = instance.seed();
        switch (between(0, 1)) {
            case 0 -> tsid = randomValueOtherThan(tsid, AbstractExpressionSerializationTests::randomChild);
            case 1 -> seed = randomValueOtherThan(seed, AbstractExpressionSerializationTests::randomChild);
            default -> throw new AssertionError("unexpected mutation");
        }
        return new TsidHash(instance.source(), tsid, seed);
    }
}
