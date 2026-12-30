/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * A constant collected below a node holds above it only where the node passes the column's values through: a LEFT
 * {@link HashJoin} fills its build side's columns with null for a probe row without a match, and a {@link MergePlan}'s
 * columns carry every branch's values.
 */
public class RuleUtilsFoldableRefsTests extends ESTestCase {

    public void testLeftHashJoinBuildSideIsNotFoldable() {
        Attribute probeKey = new ReferenceAttribute(Source.EMPTY, "probe_key", DataType.INTEGER);
        Attribute buildKey = new ReferenceAttribute(Source.EMPTY, "build_key", DataType.INTEGER);
        Alias probeConstant = new Alias(Source.EMPTY, "p", new Literal(Source.EMPTY, 2, DataType.INTEGER));
        Alias buildConstant = new Alias(Source.EMPTY, "c", new Literal(Source.EMPTY, 1, DataType.INTEGER));
        LogicalPlan probe = new Eval(Source.EMPTY, relation(probeKey), List.of(probeConstant));
        LogicalPlan build = new Eval(Source.EMPTY, relation(buildKey), List.of(buildConstant));
        List<Attribute> added = List.of(buildConstant.toAttribute());

        for (HashJoin.Kind kind : HashJoin.Kind.values()) {
            HashJoin join = new HashJoin(Source.EMPTY, probe, build, List.of(probeKey), List.of(buildKey), added, kind);
            AttributeMap<Expression> foldable = foldable(join);
            // A probe row keeps its own columns whether it has a match or not.
            assertThat(kind.toString(), foldable.get(probeConstant.toAttribute()), notNullValue());
            // Every row of an INNER join has a match, so only there does the build side's constant hold.
            boolean inner = join.config().type() == JoinTypes.INNER;
            assertThat(kind.toString(), foldable.get(buildConstant.toAttribute()), inner ? notNullValue() : nullValue());
        }
    }

    public void testMergeColumnIsNotFoldable() {
        Attribute key = new ReferenceAttribute(Source.EMPTY, "key", DataType.INTEGER);
        Alias one = new Alias(Source.EMPTY, "c", new Literal(Source.EMPTY, 1, DataType.INTEGER));
        Alias two = new Alias(Source.EMPTY, "c", new Literal(Source.EMPTY, 2, DataType.INTEGER));
        // A column the first branch does not have: the merge takes it, and its id, from the second branch.
        Alias other = new Alias(Source.EMPTY, "d", new Literal(Source.EMPTY, 3, DataType.INTEGER));
        LogicalPlan first = new Eval(Source.EMPTY, relation(key), List.of(one));
        LogicalPlan second = new Eval(Source.EMPTY, relation(key), List.of(two, other));
        assertThat(foldable(first).get(one.toAttribute()), notNullValue());
        assertThat(foldable(second).get(other.toAttribute()), notNullValue());

        // The merge's columns share their ids with the columns of the branch that brings them.
        List<LogicalPlan> branches = List.of(first, second);
        List<Attribute> output = List.of(key, one.toAttribute(), other.toAttribute());
        for (MergePlan merge : List.of(new UnionAll(Source.EMPTY, branches, output), new Fork(Source.EMPTY, branches, output))) {
            assertThat(merge.nodeName(), foldable(merge).get(one.toAttribute()), nullValue());
            assertThat(merge.nodeName(), foldable(merge).get(other.toAttribute()), nullValue());

            // Neither is what the plan above derives from them, as the projection of a command's output does.
            Alias renamed = new Alias(Source.EMPTY, "renamed", one.toAttribute());
            Alias above = new Alias(Source.EMPTY, "above", new Literal(Source.EMPTY, 4, DataType.INTEGER));
            AttributeMap<Expression> foldable = foldable(new Eval(Source.EMPTY, merge, List.of(renamed, above)));
            assertThat(merge.nodeName(), foldable.get(renamed.toAttribute()), nullValue());
            assertThat(merge.nodeName(), foldable.get(above.toAttribute()), notNullValue());
        }
    }

    /**
     * A column can be defined again above the node that combines the branches, under the id a constant of one branch has:
     * a PromQL command projects its result under the ids of its output, and {@code absent} gives its constant labels those
     * ids in its own branch, which does not pass them to the merge.
     */
    public void testColumnDefinedAgainIsNotFoldable() {
        Attribute key = new ReferenceAttribute(Source.EMPTY, "key", DataType.INTEGER);
        Alias constant = new Alias(Source.EMPTY, "c", new Literal(Source.EMPTY, 1, DataType.INTEGER));
        LogicalPlan first = new Project(Source.EMPTY, new Eval(Source.EMPTY, relation(key), List.of(constant)), List.of(key));
        LogicalPlan second = relation(key);
        Attribute merged = new ReferenceAttribute(Source.EMPTY, "key", DataType.INTEGER);
        LogicalPlan union = new UnionAll(Source.EMPTY, List.of(first, second), List.of(merged));
        // The merge does not output the constant, so nothing drops it there.
        assertThat(foldable(union).get(constant.toAttribute()), notNullValue());

        // Defined again from the merge's column, it takes the values of every branch.
        Alias again = new Alias(Source.EMPTY, "c", merged, constant.id());
        assertThat(foldable(new Project(Source.EMPTY, union, List.of(again))).get(constant.toAttribute()), nullValue());
        assertThat(foldable(new Eval(Source.EMPTY, union, List.of(again))).get(constant.toAttribute()), nullValue());

        // Defined again as another constant, it is that constant.
        Literal two = new Literal(Source.EMPTY, 2, DataType.INTEGER);
        Alias other = new Alias(Source.EMPTY, "c", two, constant.id());
        assertThat(foldable(new Eval(Source.EMPTY, union, List.of(other))).get(constant.toAttribute()), equalTo(two));
    }

    private static LogicalPlan relation(Attribute attribute) {
        return new LocalRelation(Source.EMPTY, List.of(attribute), EmptyLocalSupplier.EMPTY);
    }

    private static AttributeMap<Expression> foldable(LogicalPlan plan) {
        return RuleUtils.foldableReferencesSkipMVGroupings(plan, unboundLogicalOptimizerContext());
    }
}
