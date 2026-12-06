/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBigArrayBlock;
import org.elasticsearch.compute.data.LongBigArrayVector;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.AbstractLogicalPlanSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelationSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.session.SessionUtils;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.plan.logical.EsRelationSerializationTests.randomEsRelation;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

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

    /**
     * {@link HashJoin.Kind} goes over the wire by ordinal, so every entry keeps its place and a new one goes at the end. An entry
     * inserted in the middle makes a node of another version read a {@code LEFT OUTER JOIN} as an {@code INNER JOIN}.
     */
    public void testKindOrdinals() {
        assertThat(HashJoin.Kind.PROMQL_ONE_TO_ONE.ordinal(), equalTo(0));
        assertThat(HashJoin.Kind.PROMQL_MANY_TO_ONE.ordinal(), equalTo(1));
        assertThat(HashJoin.Kind.ESQL_LEFT_OUTER_JOIN.ordinal(), equalTo(2));
        assertThat(HashJoin.Kind.ESQL_INNER_JOIN.ordinal(), equalTo(3));
        assertThat(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER.ordinal(), equalTo(4));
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

    /**
     * A build side over {@link BlockFactory#DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE} would be backed by big arrays if built with the
     * query's block factory, and a plan read from the wire can't hold those since nothing closes them.
     */
    public void testLargeBuildSideRoundTripsWithoutBigArrays() throws IOException {
        BlockFactory queryFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
            .build();
        int positions = Math.toIntExact(BlockFactory.DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE.getBytes() / Long.BYTES) + between(1, 1000);
        int firstPage = positions / 2;
        List<Page> pages = List.of(longPage(queryFactory, firstPage), longPage(queryFactory, positions - firstPage));
        Attribute build = new ReferenceAttribute(randomSource(), randomAlphaOfLength(5), DataType.LONG);
        Block[] blocks;
        try {
            blocks = SessionUtils.fromPagesBelowSize(
                List.of(build),
                pages,
                SessionUtils.sendableBlockFactory(queryFactory),
                ByteSizeValue.ofMb(10),
                size -> "too large [" + size + "]"
            );
        } finally {
            Releasables.close(pages);
        }
        HashJoin hashJoin = new HashJoin(
            randomSource(),
            randomChild(0),
            new LocalRelation(randomSource(), List.of(build), LocalSupplier.of(new Page(blocks))),
            randomFieldAttributes(1, 1, false),
            List.of(build),
            List.of(),
            randomFrom(ESQL_KINDS),
            ExecuteLocation.ANY
        );
        try {
            HashJoin copy = copyInstance(hashJoin);
            assertEquals(hashJoin, copy);
            Block copied = ((LocalRelation) copy.right()).supplier().peek().getBlock(0);
            assertThat(copied.getPositionCount(), equalTo(positions));
            assertThat(copied, not(instanceOf(LongBigArrayBlock.class)));
            assertThat(copied.asVector(), not(instanceOf(LongBigArrayVector.class)));
        } finally {
            Releasables.close(blocks);
        }
    }

    private static Page longPage(BlockFactory factory, int positions) {
        try (LongVector.FixedBuilder builder = factory.newLongVectorFixedBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                builder.appendLong(randomLong());
            }
            return new Page(builder.build().asBlock());
        }
    }

    public void testUnresolvedBuildSideNotSent() {
        HashJoin anywhere = createTestInstance();
        EsRelation subquery = randomEsRelation();
        HashJoin hashJoin = anywhere.replaceChildren(anywhere.left(), subquery);
        expectThrows(
            IllegalStateException.class,
            containsString("only sent to other nodes once its right side is replaced by its result"),
            () -> copyInstance(hashJoin)
        );
    }
}
