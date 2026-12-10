/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;

public class MapValueReadSerializationTests extends AbstractExpressionSerializationTests<MapValueRead> {
    @Override
    protected MapValueRead createTestInstance() {
        return new MapValueRead(randomSource(), randomChild(), randomAlphaOfLength(5));
    }

    @Override
    protected MapValueRead mutateInstance(MapValueRead instance) throws IOException {
        Expression map = instance.map();
        String path = instance.path();
        if (randomBoolean()) {
            map = randomValueOtherThan(map, AbstractExpressionSerializationTests::randomChild);
        } else {
            path = randomValueOtherThan(path, () -> randomAlphaOfLength(5));
        }
        return new MapValueRead(instance.source(), map, path);
    }
}
