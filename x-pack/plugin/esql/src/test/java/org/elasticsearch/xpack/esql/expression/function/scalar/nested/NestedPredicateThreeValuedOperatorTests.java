/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

/**
 * A {@link NestedPredicate} over {@code items.score > THRESHOLD}, where some children have no score, so their result is {@code null}.
 * A parent is {@code true} when a child is, {@code null} when none is and one is {@code null}, and {@code false} otherwise, which
 * includes a parent without children.
 */
public class NestedPredicateThreeValuedOperatorTests extends NestedPredicateOperatorTestCase {
    private static final ReferenceAttribute SCORE = new ReferenceAttribute(
        Source.EMPTY,
        null,
        "items.score",
        DataType.LONG,
        Nullability.TRUE,
        null,
        false
    );

    @Override
    NestedPredicate predicate() {
        return new NestedPredicate(
            Source.EMPTY,
            "items",
            new GreaterThan(Source.EMPTY, SCORE, new Literal(Source.EMPTY, THRESHOLD, DataType.LONG)),
            List.of(SCORE),
            List.of("score"),
            null,
            EsqlTestUtils.TEST_CFG
        );
    }

    public void testTheParentsCoverEveryOutcome() {
        Set<Boolean> outcomes = new HashSet<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            outcomes.add(expected(parent));
        }
        assertThat(outcomes, equalTo(new HashSet<>(Arrays.asList(true, false, null))));
    }

    @Override
    Boolean expected(int parent) {
        boolean unknown = false;
        for (int child = 0; child < parent % 4; child++) {
            Long score = score(parent, child);
            if (score == null) {
                unknown = true;
            } else if (score > THRESHOLD) {
                return true;
            }
        }
        return unknown ? null : false;
    }
}
