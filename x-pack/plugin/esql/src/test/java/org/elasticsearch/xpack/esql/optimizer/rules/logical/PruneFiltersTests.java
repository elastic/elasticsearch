/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.ONE;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TWO;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.greaterThanOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.lessThanOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.relation;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class PruneFiltersTests extends ESTestCase {
    private static final Literal NULL = new Literal(EMPTY, null, DataType.BOOLEAN);

    public void testOrNullInAConjunctionOfTheConditionIsPruned() {
        FieldAttribute a = getFieldAttribute();
        FieldAttribute b = getFieldAttribute();
        Expression aAboveOne = greaterThanOf(a, ONE);
        Expression bBelowTwo = lessThanOf(b, TWO);

        Filter pruned = prune(new And(EMPTY, aAboveOne, new Or(EMPTY, bBelowTwo, NULL)));

        assertThat(pruned.condition(), equalTo(new And(EMPTY, aAboveOne, bBelowTwo)));
    }

    public void testAndNullInADisjunctionOfTheConditionIsPruned() {
        FieldAttribute a = getFieldAttribute();
        FieldAttribute b = getFieldAttribute();
        Expression bBelowTwo = lessThanOf(b, TWO);

        Filter pruned = prune(new Or(EMPTY, new And(EMPTY, greaterThanOf(a, ONE), NULL), bBelowTwo));

        assertThat(pruned.condition(), equalTo(bBelowTwo));
    }

    public void testOrNullUnderNotIsKept() {
        assertKept(new Not(EMPTY, new Or(EMPTY, greaterThanOf(getFieldAttribute(), ONE), NULL)));
    }

    public void testAndNullUnderNotIsKept() {
        assertKept(new Not(EMPTY, new And(EMPTY, greaterThanOf(getFieldAttribute(), ONE), NULL)));
    }

    public void testOrNullUnderIsNullIsKept() {
        assertKept(new IsNull(EMPTY, new Or(EMPTY, greaterThanOf(getFieldAttribute(), ONE), NULL)));
    }

    public void testOrNullUnderNotInAConjunctionIsKept() {
        Expression negated = new Not(EMPTY, new Or(EMPTY, greaterThanOf(getFieldAttribute(), ONE), NULL));
        assertKept(new And(EMPTY, lessThanOf(getFieldAttribute(), TWO), negated));
    }

    private static void assertKept(Expression condition) {
        assertThat(prune(condition).condition(), equalTo(condition));
    }

    private static Filter prune(Expression condition) {
        LogicalPlan pruned = new PruneFilters().apply(new Filter(EMPTY, relation(), condition));
        assertThat(pruned, instanceOf(Filter.class));
        return (Filter) pruned;
    }
}
