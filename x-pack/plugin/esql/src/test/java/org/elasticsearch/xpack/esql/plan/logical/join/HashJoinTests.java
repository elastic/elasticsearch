/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.session.SubPlans;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit tests for {@link HashJoin}: coordinator hash join ({@link Join} subtype), and it participates in the coordinator phase loop
 * as a {@link SubPlanJoin}. Unlike the SEMI family ({@link AbstractInSubqueryJoin}),
 * its {@link HashJoin#withSubPlanResult} path simply replaces the right child with the materialized {@link LocalRelation} so the mapper can
 * lower the node to {@code HashJoinExec} (+ lookup-ordinal filter for INNER) - it does not rewrite into an {@code IN} list.
 */
public class HashJoinTests extends ESTestCase {

    public void testIsHashJoinWithHashJoinShape() {
        FieldAttribute leftKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute value = getFieldAttribute("v", DataType.LONG);
        HashJoin hashJoin = hashJoin(leftKey, rightKey, value, HashJoin.Kind.PROMQL_ONE_TO_ONE);

        assertThat(hashJoin, instanceOf(Join.class));
        assertThat(hashJoin.config().type(), sameInstance(JoinTypes.INNER));
        assertThat(hashJoin.leftFields(), equalTo(List.of(leftKey)));
        assertThat(hashJoin.rightFields(), equalTo(List.of(rightKey)));
        assertThat(hashJoin.addedFields(), equalTo(List.of(value)));
        assertThat(hashJoin.unique(), is(true));
        // INNER equi-join output: the copied build column(s) plus the (probe) join key, as the physical HashJoinExec produces.
        assertThat(hashJoin.output(), equalTo(List.of(value, leftKey)));
    }

    public void testLeftJoinType() {
        FieldAttribute leftKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute value = getFieldAttribute("v", DataType.LONG);
        HashJoin hashJoin = new HashJoin(
            Source.EMPTY,
            localRelation(List.of(leftKey)),
            localRelation(List.of(rightKey, value)),
            List.of(leftKey),
            List.of(rightKey),
            List.of(value),
            HashJoin.Kind.ESQL_LEFT_OUTER_JOIN
        );
        assertThat(hashJoin.config().type(), sameInstance(JoinTypes.LEFT));
    }

    /**
     * Only the ES|QL join repeats keys, and its kind survives replacing the right side with its materialized result.
     */
    public void testRepeatedKeys() {
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute value = getFieldAttribute("v", DataType.LONG);
        HashJoin plain = hashJoin(getFieldAttribute("k", DataType.LONG), rightKey, value, HashJoin.Kind.PROMQL_MANY_TO_ONE);
        assertThat(plain.repeatedKeys(), is(false));

        HashJoin repeated = new HashJoin(
            Source.EMPTY,
            plain.left(),
            plain.right(),
            plain.leftFields(),
            plain.rightFields(),
            plain.addedFields(),
            HashJoin.Kind.ESQL_LEFT_OUTER_JOIN
        );
        assertThat(repeated, not(equalTo(plain)));

        SubPlans subPlans = SubPlans.of(repeated);
        subPlans.complete(subPlans.next().id(), localRelation(List.of(rightKey, value)), null);
        HashJoin rebuilt = as(subPlans.mainPlan(), HashJoin.class);
        assertThat(rebuilt.kind(), is(HashJoin.Kind.ESQL_LEFT_OUTER_JOIN));
        assertThat(rebuilt.repeatedKeys(), is(true));
    }

    public void testFirstSubPlanFindsHashJoinRight() {
        HashJoin hashJoin = hashJoin(
            getFieldAttribute("k", DataType.LONG),
            getFieldAttribute("k", DataType.LONG),
            null,
            HashJoin.Kind.PROMQL_ONE_TO_ONE
        );

        SubPlans subPlans = SubPlans.of(hashJoin);
        SubPlans.SubPlan subPlan = subPlans.next();
        assertThat(subPlan, notNullValue());
        // The right subquery runs as it is, and a holder named after it takes its place on the join.
        assertThat(subPlan.plan(), sameInstance(hashJoin.right()));
        assertThat(subPlan.kind(), equalTo("hash_join"));
        assertThat(subPlan.isSubqueryJoin(), is(true));
        SubPlanHolder holder = as(as(subPlans.mainPlan(), HashJoin.class).right(), SubPlanHolder.class);
        assertThat(holder.id(), equalTo(subPlan.id()));
        assertThat(holder.output(), equalTo(hashJoin.right().output()));
    }

    /**
     * The session has to know, before it builds the result, whether the result travels to the data nodes with the join.
     */
    public void testSubPlanResultSentToDataNodes() {
        FieldAttribute leftKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        HashJoin onCoordinator = hashJoin(leftKey, rightKey, null, HashJoin.Kind.ESQL_INNER_JOIN);
        SubPlans.SubPlan coordinatorSubPlan = SubPlans.of(onCoordinator).next();
        assertThat(coordinatorSubPlan.resultSentToDataNodes(), is(false));
        assertThat(coordinatorSubPlan.checkCopiedResultSize(), is(false));

        HashJoin onDataNodes = new HashJoin(
            Source.EMPTY,
            onCoordinator.left(),
            onCoordinator.right(),
            onCoordinator.leftFields(),
            onCoordinator.rightFields(),
            onCoordinator.addedFields(),
            HashJoin.Kind.ESQL_INNER_JOIN,
            ExecutesOn.ExecuteLocation.ANY
        );
        SubPlans.SubPlan dataNodeSubPlan = SubPlans.of(onDataNodes).next();
        assertThat(dataNodeSubPlan.resultSentToDataNodes(), is(true));
        assertThat(dataNodeSubPlan.checkCopiedResultSize(), is(true));
    }

    public void testNoSubPlanAfterRightIsMaterialized() {
        FieldAttribute leftKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        LocalRelation materializedRight = localRelation(List.of(rightKey));
        HashJoin hashJoin = new HashJoin(
            Source.EMPTY,
            localRelation(List.of(leftKey)),
            materializedRight,
            List.of(leftKey),
            List.of(rightKey),
            List.of(),
            HashJoin.Kind.PROMQL_MANY_TO_ONE
        );

        SubPlans subPlans = SubPlans.of(hashJoin);
        subPlans.complete(subPlans.next().id(), materializedRight, null);
        assertThat(subPlans.next(), nullValue());
    }

    public void testNewMainPlanReplacesRightWithLocalRelation() {
        FieldAttribute leftKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("k", DataType.LONG);
        FieldAttribute value = getFieldAttribute("v", DataType.LONG);
        HashJoin hashJoin = hashJoin(leftKey, rightKey, value, HashJoin.Kind.PROMQL_ONE_TO_ONE);

        SubPlans subPlans = SubPlans.of(hashJoin);
        SubPlans.SubPlan subPlan = subPlans.next();
        assertThat(subPlan, notNullValue());

        LocalRelation materialized = localRelation(List.of(rightKey, value));
        subPlans.complete(subPlan.id(), materialized, null);
        LogicalPlan newMain = subPlans.mainPlan();

        // Still a HashJoin (not rewritten into a Filter/HashJoin like the SEMI family), now with the materialized build side on its
        // right.
        HashJoin rebuilt = as(newMain, HashJoin.class);
        assertThat(rebuilt.right(), sameInstance(materialized));
        assertThat(rebuilt.left(), sameInstance(hashJoin.left()));
        assertThat(rebuilt.leftFields(), equalTo(hashJoin.leftFields()));
        assertThat(rebuilt.rightFields(), equalTo(hashJoin.rightFields()));
        assertThat(rebuilt.addedFields(), equalTo(hashJoin.addedFields()));
        assertThat(rebuilt.kind(), is(hashJoin.kind()));
    }

    public void testOutputMatchesKeysByIdAcrossNullabilityChange() {
        ReferenceAttribute leftKey = new ReferenceAttribute(Source.EMPTY, null, "k", DataType.INTEGER, Nullability.FALSE, null, false);
        ReferenceAttribute leftKeyNullable = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "k",
            DataType.INTEGER,
            Nullability.TRUE,
            leftKey.id(),
            false
        );
        ReferenceAttribute leftVal = new ReferenceAttribute(Source.EMPTY, null, "lv", DataType.KEYWORD);
        ReferenceAttribute rightKey = new ReferenceAttribute(Source.EMPTY, null, "k", DataType.INTEGER, Nullability.FALSE, null, false);
        ReferenceAttribute rightKeyNullable = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "k",
            DataType.INTEGER,
            Nullability.TRUE,
            rightKey.id(),
            false
        );
        ReferenceAttribute rightVal = new ReferenceAttribute(Source.EMPTY, null, "rv", DataType.KEYWORD);

        HashJoin hashJoin = new HashJoin(
            Source.EMPTY,
            localRelation(List.of(leftKeyNullable, leftVal)),
            localRelation(List.of(rightKeyNullable, rightVal)),
            List.of(leftKey),
            List.of(rightKey),
            List.of(rightVal),
            HashJoin.Kind.ESQL_LEFT_OUTER_JOIN
        );
        assertThat(hashJoin.output(), equalTo(List.of(leftVal, rightVal, leftKey)));

        HashJoinExec hashJoinExec = new HashJoinExec(
            Source.EMPTY,
            new LocalSourceExec(Source.EMPTY, List.of(leftKeyNullable, leftVal), LocalSupplier.of(new Page(0))),
            new LocalSourceExec(Source.EMPTY, List.of(rightKeyNullable, rightVal), LocalSupplier.of(new Page(0))),
            List.of(leftKey),
            List.of(rightKey),
            List.of(rightVal),
            true
        );
        assertThat(hashJoinExec.output(), equalTo(List.of(leftVal, rightVal, leftKey)));
    }

    private static HashJoin hashJoin(FieldAttribute leftKey, FieldAttribute rightKey, FieldAttribute addedValue, HashJoin.Kind kind) {
        List<Attribute> rightOutput = addedValue == null ? List.of(rightKey) : List.of(rightKey, addedValue);
        List<Attribute> added = addedValue == null ? List.of() : List.of(addedValue);
        return new HashJoin(
            Source.EMPTY,
            localRelation(List.of(leftKey)),
            localRelation(rightOutput),
            List.of(leftKey),
            List.of(rightKey),
            added,
            kind
        );
    }

    private static LocalRelation localRelation(List<Attribute> output) {
        return new LocalRelation(Source.EMPTY, output, LocalSupplier.of(new Page(0)));
    }
}
