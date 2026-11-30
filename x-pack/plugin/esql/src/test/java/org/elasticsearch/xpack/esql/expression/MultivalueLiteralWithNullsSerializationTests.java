/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression;

import java.io.IOException;

public class MultivalueLiteralWithNullsSerializationTests extends AbstractExpressionSerializationTests<MultivalueLiteralWithNulls> {
    @Override
    protected MultivalueLiteralWithNulls createTestInstance() {
        return MultivalueLiteralWithNullsTests.randomMultivalueLiteralWithNulls();
    }

    @Override
    protected MultivalueLiteralWithNulls mutateInstance(MultivalueLiteralWithNulls instance) throws IOException {
        return MultivalueLiteralWithNullsTests.mutateLiteral(instance);
    }
}
