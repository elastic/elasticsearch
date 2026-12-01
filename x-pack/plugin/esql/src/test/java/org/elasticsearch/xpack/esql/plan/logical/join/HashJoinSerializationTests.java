/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.AbstractLogicalPlanSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelationSerializationTests;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.plan.logical.EsRelationSerializationTests.randomEsRelation;
import static org.hamcrest.Matchers.containsString;

public class HashJoinSerializationTests extends AbstractLogicalPlanSerializationTests<HashJoin> {
    private static final List<HashJoin.Kind> ESQL_KINDS = List.of(HashJoin.Kind.ESQL_LEFT_OUTER_JOIN, HashJoin.Kind.ESQL_INNER_JOIN);

    @Override
    protected HashJoin createTestInstance() {
        int keys = between(1, 3);
        return new HashJoin(
            randomSource(),
            randomChild(0),
            LocalRelationSerializationTests.randomLocalRelation(),
            randomFieldAttributes(keys, keys, false),
            randomFieldAttributes(keys, keys, false),
            randomFieldAttributes(0, 5, false),
            randomFrom(ESQL_KINDS),
            ExecuteLocation.ANY
        );
    }

    @Override
    protected HashJoin mutateInstance(HashJoin instance) throws IOException {
        LogicalPlan left = instance.left();
        LogicalPlan right = instance.right();
        List<Attribute> leftFields = instance.leftFields();
        List<Attribute> rightFields = instance.rightFields();
        List<Attribute> addedFields = instance.addedFields();
        HashJoin.Kind kind = instance.kind();
        switch (between(0, 5)) {
            case 0 -> left = randomValueOtherThan(left, () -> randomChild(0));
            case 1 -> right = randomValueOtherThan(right, LocalRelationSerializationTests::randomLocalRelation);
            case 2 -> leftFields = randomValueOtherThan(leftFields, () -> randomFieldAttributes(1, 3, false));
            case 3 -> rightFields = randomValueOtherThan(rightFields, () -> randomFieldAttributes(1, 3, false));
            case 4 -> addedFields = randomValueOtherThan(addedFields, () -> randomFieldAttributes(0, 5, false));
            case 5 -> kind = randomValueOtherThan(kind, () -> randomFrom(ESQL_KINDS));
            default -> throw new AssertionError("unexpected mutation");
        }
        return new HashJoin(instance.source(), left, right, leftFields, rightFields, addedFields, kind, ExecuteLocation.ANY);
    }

    public void testNotSentToNodeThatCantRunIt() {
        HashJoin hashJoin = createTestInstance();
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> copyInstance(hashJoin, TransportVersionUtils.getPreviousVersion(HashJoin.ESQL_HASH_JOIN_ON_DATA_NODES))
        );
        assertThat(e.getMessage(), containsString("a hash join can't be sent to a node on transport version"));
    }

    public void testCoordinatorJoinNotSent() {
        HashJoin anywhere = createTestInstance();
        HashJoin hashJoin = new HashJoin(
            anywhere.source(),
            anywhere.left(),
            anywhere.right(),
            anywhere.leftFields(),
            anywhere.rightFields(),
            anywhere.addedFields(),
            randomFrom(HashJoin.Kind.values())
        );
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> copyInstance(hashJoin));
        assertThat(e.getMessage(), containsString("a hash join that runs on the coordinator is not sent to other nodes"));
    }

    public void testUnresolvedBuildSideNotSent() {
        HashJoin anywhere = createTestInstance();
        EsRelation subquery = randomEsRelation();
        HashJoin hashJoin = anywhere.replaceChildren(anywhere.left(), subquery);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> copyInstance(hashJoin));
        assertThat(e.getMessage(), containsString("only sent to other nodes once its right side is replaced by its result"));
    }
}
