/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

/**
 * A predicate that is never {@code null} but gives two values for every child gives {@code null} for a parent with children and
 * {@code false} for one without.
 */
public class NestedPredicateConstantMultivaluedOperatorTests extends NestedPredicateOperatorTestCase {
    @Override
    NestedPredicate predicate() {
        return new NestedPredicate(
            Source.EMPTY,
            "items",
            new Literal(Source.EMPTY, List.of(true, false), DataType.BOOLEAN),
            List.of(),
            List.of(),
            null,
            EsqlTestUtils.TEST_CFG
        );
    }

    @Override
    Boolean expected(int parent) {
        return parent % 4 == 0 ? false : null;
    }
}
