/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Where {@link SubqueryJoinKeys} is put, and how it is replaced. Where the optimizer's rules move it, and what it becomes once the
 * subquery has run, are in {@code LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class SubqueryJoinKeysTests extends ESTestCase {

    public void testAddsOneForEachKeyOfInnerJoin() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        ReferenceAttribute name = attribute("name", DataType.KEYWORD);
        ReferenceAttribute subqueryCode = attribute("code", DataType.INTEGER);
        ReferenceAttribute subqueryName = attribute("name", DataType.KEYWORD);
        LocalRelation left = relation(code, name);
        SubqueryJoin join = join(JoinTypes.INNER, left, List.of(code, name), List.of(subqueryCode, subqueryName));

        Filter filter = as(as(SubqueryJoinKeys.addTo(join), SubqueryJoin.class).left(), Filter.class);

        assertThat(filter.child(), sameInstance(left));
        assertThat(
            Predicates.splitAnd(filter.condition()),
            equalTo(
                List.<Expression>of(
                    new SubqueryJoinKeys(Source.EMPTY, code, subqueryCode.id()),
                    new SubqueryJoinKeys(Source.EMPTY, name, subqueryName.id())
                )
            )
        );
    }

    /**
     * A {@code LEFT OUTER JOIN} keeps the left rows that match nothing.
     */
    public void testAddsNoneToLeftOuterJoin() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        SubqueryJoin join = join(JoinTypes.LEFT, relation(code), List.of(code), List.of(attribute("code", DataType.INTEGER)));

        assertThat(SubqueryJoinKeys.addTo(join), sameInstance(join));
    }

    /**
     * The index can't answer a date key, and an integer key that the join casts to the subquery key's {@code long} is matched as a
     * {@code long}, which the index doesn't store. The keyword key gets one.
     */
    public void testAddsOneOnlyForKeysAnIndexMayAnswer() {
        ReferenceAttribute date = attribute("date", DataType.DATETIME);
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        ReferenceAttribute name = attribute("name", DataType.KEYWORD);
        ReferenceAttribute subqueryName = attribute("name", DataType.KEYWORD);
        SubqueryJoin join = join(
            JoinTypes.INNER,
            relation(date, code, name),
            List.of(date, code, name),
            List.of(attribute("date", DataType.DATETIME), attribute("code", DataType.LONG), subqueryName)
        );

        Filter filter = as(as(SubqueryJoinKeys.addTo(join), SubqueryJoin.class).left(), Filter.class);

        assertThat(filter.condition(), equalTo(new SubqueryJoinKeys(Source.EMPTY, name, subqueryName.id())));
    }

    /**
     * The optimizer applies its rules until the plan stops changing, so a join whose left side holds one, wherever a rule moved it,
     * gets no other.
     */
    public void testAddsNoneOnceLeftSideHoldsOne() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        ReferenceAttribute subqueryCode = attribute("code", DataType.INTEGER);
        Filter moved = new Filter(Source.EMPTY, relation(code), new SubqueryJoinKeys(Source.EMPTY, code, subqueryCode.id()));
        SubqueryJoin join = join(JoinTypes.INNER, new Project(Source.EMPTY, moved, List.of(code)), List.of(code), List.of(subqueryCode));

        assertThat(SubqueryJoinKeys.addTo(join), sameInstance(join));
    }

    /**
     * Once its subquery has run, a join replaces its own, and keeps the other conjuncts of the filter in their order.
     */
    public void testReplaceSwapsOnlyMatchingConjuncts() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        SubqueryJoinKeys own = new SubqueryJoinKeys(Source.EMPTY, code, new NameId());
        SubqueryJoinKeys other = new SubqueryJoinKeys(Source.EMPTY, code, new NameId());
        IsNotNull userFilter = new IsNotNull(Source.EMPTY, code);
        MvIntersects keys = new MvIntersects(Source.EMPTY, code, new Literal(Source.EMPTY, List.of(1, 3), DataType.INTEGER));
        LocalRelation relation = relation(code);
        Filter filter = new Filter(Source.EMPTY, relation, Predicates.combineAnd(List.of(own, userFilter, other)));

        LogicalPlan replaced = SubqueryJoinKeys.replace(filter, k -> k.subqueryKey().equals(own.subqueryKey()), k -> keys);

        Filter replacedFilter = as(replaced, Filter.class);
        assertThat(replacedFilter.child(), sameInstance(relation));
        assertThat(Predicates.splitAnd(replacedFilter.condition()), equalTo(List.<Expression>of(keys, userFilter, other)));
    }

    /**
     * A filter that held only the one replaced with nothing goes too.
     */
    public void testReplaceDropsFilterLeftEmpty() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        LocalRelation relation = relation(code);
        Filter filter = new Filter(Source.EMPTY, relation, new SubqueryJoinKeys(Source.EMPTY, code, new NameId()));

        assertThat(SubqueryJoinKeys.replace(filter, k -> true, k -> null), sameInstance(relation));
    }

    /**
     * One that isn't a conjunct of a filter, as when a rule copies a filter's conjuncts into a command, becomes {@code TRUE}, which
     * keeps every row the command keeps.
     */
    public void testReplaceTurnsOneInsideAnotherExpressionIntoTrue() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        IsNotNull userFilter = new IsNotNull(Source.EMPTY, code);
        SubqueryJoinKeys own = new SubqueryJoinKeys(Source.EMPTY, code, new NameId());
        Filter filter = new Filter(Source.EMPTY, relation(code), new Or(Source.EMPTY, own, userFilter));

        LogicalPlan replaced = SubqueryJoinKeys.replace(filter, k -> true, k -> null);

        assertThat(as(replaced, Filter.class).condition(), equalTo(new Or(Source.EMPTY, Literal.TRUE, userFilter)));
    }

    /**
     * The session drops every one left in a plan about to run, whichever join put it there.
     */
    public void testDropAllDropsThoseOfEveryJoin() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        IsNotNull userFilter = new IsNotNull(Source.EMPTY, code);
        Expression condition = Predicates.combineAnd(
            List.of(
                new SubqueryJoinKeys(Source.EMPTY, code, new NameId()),
                userFilter,
                new SubqueryJoinKeys(Source.EMPTY, code, new NameId())
            )
        );

        LogicalPlan dropped = SubqueryJoinKeys.dropAll(new Filter(Source.EMPTY, relation(code), condition));

        assertThat(as(dropped, Filter.class).condition(), equalTo(userFilter));
    }

    /**
     * A plan without any is returned as it is, so the session doesn't take it for a new plan.
     */
    public void testDropAllKeepsPlanWithoutAny() {
        ReferenceAttribute code = attribute("code", DataType.INTEGER);
        Filter filter = new Filter(Source.EMPTY, relation(code), new IsNotNull(Source.EMPTY, code));

        assertThat(SubqueryJoinKeys.dropAll(filter), sameInstance(filter));
    }

    private static ReferenceAttribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type);
    }

    private static LocalRelation relation(Attribute... output) {
        return new LocalRelation(Source.EMPTY, List.of(output), EmptyLocalSupplier.EMPTY);
    }

    private static SubqueryJoin join(JoinType type, LogicalPlan left, List<Attribute> leftKeys, List<Attribute> subqueryKeys) {
        return new SubqueryJoin(Source.EMPTY, left, relation(subqueryKeys.toArray(Attribute[]::new)), type, leftKeys, subqueryKeys, null);
    }
}
