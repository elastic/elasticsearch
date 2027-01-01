/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * How {@link OptionalFilter} is replaced where the golden tests don't reach: inside another expression, and in the session, which they
 * don't run. Where an {@code INNER JOIN} on a subquery puts one, where the optimizer's rules move it, and what it becomes once the
 * subquery has run, are in {@code LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class OptionalFilterTests extends ESTestCase {

    /**
     * One inside another expression of a filter, rather than a conjunct of its own, becomes {@code TRUE}, so the filter still keeps
     * every row it would keep without it.
     */
    public void testReplaceTurnsOneInsideAnotherExpressionIntoTrue() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        IsNotNull userFilter = new IsNotNull(Source.EMPTY, code);
        OptionalFilter optional = new OptionalFilter(Source.EMPTY, codeIsOne(code), new NameId());
        Filter filter = new Filter(Source.EMPTY, relation(code), new Or(Source.EMPTY, optional, userFilter));

        LogicalPlan replaced = OptionalFilter.replace(filter, f -> true, f -> null);

        assertThat(as(replaced, Filter.class).condition(), equalTo(new Or(Source.EMPTY, Literal.TRUE, userFilter)));
    }

    /**
     * The session drops every one left in a plan about to run.
     */
    public void testDropAllDropsEveryOne() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        IsNotNull userFilter = new IsNotNull(Source.EMPTY, code);
        Expression condition = Predicates.combineAnd(
            List.of(
                new OptionalFilter(Source.EMPTY, codeIsOne(code), new NameId()),
                userFilter,
                new OptionalFilter(Source.EMPTY, codeIsOne(code), new NameId())
            )
        );

        LogicalPlan dropped = OptionalFilter.dropAll(new Filter(Source.EMPTY, relation(code), condition));

        assertThat(as(dropped, Filter.class).condition(), equalTo(userFilter));
    }

    /**
     * A plan without any is returned as it is, so the session doesn't take it for a new plan.
     */
    public void testDropAllKeepsPlanWithoutAny() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        Filter filter = new Filter(Source.EMPTY, relation(code), new IsNotNull(Source.EMPTY, code));

        assertThat(OptionalFilter.dropAll(filter), sameInstance(filter));
    }

    private static Equals codeIsOne(ReferenceAttribute code) {
        return new Equals(Source.EMPTY, code, new Literal(Source.EMPTY, 1, DataType.INTEGER));
    }

    private static ReferenceAttribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type);
    }

    private static LocalRelation relation(Attribute... output) {
        return new LocalRelation(Source.EMPTY, List.of(output), EmptyLocalSupplier.EMPTY);
    }
}
