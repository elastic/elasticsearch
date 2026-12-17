/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;

public class ChildReadSerializationTests extends AbstractExpressionSerializationTests<ChildRead> {
    @Override
    protected ChildRead createTestInstance() {
        return new ChildRead(randomSource(), randomChild(), randomAlphaOfLength(5), randomType());
    }

    @Override
    protected ChildRead mutateInstance(ChildRead instance) throws IOException {
        Expression map = instance.map();
        String path = instance.path();
        DataType dataType = instance.dataType();
        switch (between(0, 2)) {
            case 0 -> map = randomValueOtherThan(map, AbstractExpressionSerializationTests::randomChild);
            case 1 -> path = randomValueOtherThan(path, () -> randomAlphaOfLength(5));
            case 2 -> dataType = randomValueOtherThan(dataType, ChildReadSerializationTests::randomType);
            default -> throw new AssertionError("unreachable");
        }
        return new ChildRead(instance.source(), map, path, dataType);
    }

    /**
     * A type that this build can write: a type that is under construction is only written by a snapshot build.
     */
    private static DataType randomType() {
        return randomValueOtherThanMany(t -> false == t.supportedVersion().supportedLocally(), () -> randomFrom(DataType.types()));
    }
}
