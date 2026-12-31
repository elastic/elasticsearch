/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;

public class CountDistinctExactSerializationTests extends AbstractExpressionSerializationTests<CountDistinctExact> {
    @Override
    protected CountDistinctExact createTestInstance() {
        Source source = randomSource();
        Expression field = randomChild();
        Expression filter = randomChild();
        Expression window = randomBoolean() ? AggregateFunction.NO_WINDOW : randomChild();
        return new CountDistinctExact(source, field, filter, window);
    }

    @Override
    protected CountDistinctExact mutateInstance(CountDistinctExact instance) throws IOException {
        Source source = randomSource();
        Expression field = instance.field();
        Expression filter = instance.filter();
        Expression window = instance.window();
        switch (randomIntBetween(0, 2)) {
            case 0 -> field = randomValueOtherThan(field, AbstractExpressionSerializationTests::randomChild);
            case 1 -> filter = randomValueOtherThan(filter, AbstractExpressionSerializationTests::randomChild);
            default -> window = randomValueOtherThan(window, () -> randomBoolean() ? AggregateFunction.NO_WINDOW : randomChild());
        }
        return new CountDistinctExact(source, field, filter, window);
    }
}
