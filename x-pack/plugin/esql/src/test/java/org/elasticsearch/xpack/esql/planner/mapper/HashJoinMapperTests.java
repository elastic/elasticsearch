/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.DistinctByExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.relation;
import static org.elasticsearch.xpack.esql.planner.mapper.Mapper.JOIN_MARKER_PREFIX;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class HashJoinMapperTests extends ESTestCase {

    public void testMapsHashJoinToLeftHashJoinFilterOnLookupOrdinal() {
        HashJoin hashJoin = hashJoin(HashJoin.Kind.PROMQL_MANY_TO_ONE);
        PhysicalPlan physical = new Mapper().map(new Versioned<>(hashJoin, TransportVersion.current()));

        ProjectExec project = as(physical, ProjectExec.class);
        assertThat(project.projections(), equalTo(hashJoin.output()));

        FilterExec filter = as(project.child(), FilterExec.class);
        IsNotNull isNotNull = as(filter.condition(), IsNotNull.class);
        Attribute ordinal = as(isNotNull.field(), Attribute.class);
        assertThat(ordinal.name(), startsWith(JOIN_MARKER_PREFIX));

        HashJoinExec join = as(filter.child(), HashJoinExec.class);
        assertThat(join.addedFields(), hasItem(sameInstance(ordinal)));
        // The ordinal is emitted by the join itself for the downstream filter...
        assertThat(join.output(), hasItem(sameInstance(ordinal)));
        // ...but is not a build column: the planner binds it to the RowInTableLookup positions channel.
        LocalSourceExec build = as(join.joinData(), LocalSourceExec.class);
        assertThat(build.outputSet().contains(ordinal), equalTo(false));
    }

    public void testMapsUniqueHashJoinGuardsOutputWithDistinctBy() {
        HashJoin hashJoin = hashJoin(HashJoin.Kind.PROMQL_ONE_TO_ONE, new long[] { 10, 10 }, new long[] { 100, 200 });
        PhysicalPlan physical = new Mapper().map(new Versioned<>(hashJoin, TransportVersion.current()));

        ProjectExec project = as(physical, ProjectExec.class);
        DistinctByExec distinctBy = as(project.child(), DistinctByExec.class);
        FilterExec filter = as(distinctBy.child(), FilterExec.class);
        Attribute ordinal = as(as(filter.condition(), IsNotNull.class).field(), Attribute.class);
        assertThat(ordinal.name(), startsWith(JOIN_MARKER_PREFIX));

        // Guard keys on the lookup ordinal alone (unique per build row), not on the join key columns.
        assertThat(distinctBy.key(), sameInstance(ordinal));
        assertThat(distinctBy.failOnDuplicate(), equalTo(true));

        HashJoinExec join = as(filter.child(), HashJoinExec.class);
        assertThat(join.addedFields(), hasItem(sameInstance(ordinal)));
    }

    public void testLeftJoinSkipsMarkerFilter() {
        HashJoin hashJoin = hashJoin(HashJoin.Kind.ESQL_LEFT_OUTER_JOIN, new long[] { 10, 20 }, new long[] { 100, 200 });
        PhysicalPlan physical = new Mapper().map(new Versioned<>(hashJoin, TransportVersion.current()));

        ProjectExec project = as(physical, ProjectExec.class);
        // Left-outer: HashJoinExec directly under Project - no IsNotNull(marker) filter.
        HashJoinExec join = as(project.child(), HashJoinExec.class);
        assertThat(join.addedFields().stream().anyMatch(a -> a.name().startsWith(JOIN_MARKER_PREFIX)), equalTo(true));
    }

    /** The outer PromQL join keeps the probe rows that matched nothing, and like the inner one never repeats a build key. */
    public void testOuterPromqlJoinSkipsMarkerFilter() {
        HashJoin hashJoin = hashJoin(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER);
        HashJoinExec join = as(as(map(hashJoin), ProjectExec.class).child(), HashJoinExec.class);
        assertThat(join.addedFields().stream().anyMatch(a -> a.name().startsWith(JOIN_MARKER_PREFIX)), equalTo(true));
        assertThat(join.repeatedKeys(), equalTo(false));
    }

    public void testInnerJoinFiltersOnMarker() {
        HashJoin hashJoin = hashJoin(HashJoin.Kind.ESQL_INNER_JOIN, new long[] { 10, 20 }, new long[] { 100, 200 });
        PhysicalPlan physical = new Mapper().map(new Versioned<>(hashJoin, TransportVersion.current()));

        ProjectExec project = as(physical, ProjectExec.class);
        FilterExec matched = as(project.child(), FilterExec.class);
        IsNotNull isNotNull = as(matched.condition(), IsNotNull.class);
        HashJoinExec join = as(matched.child(), HashJoinExec.class);
        Attribute marker = as(isNotNull.field(), Attribute.class);
        assertThat(marker.name(), startsWith(JOIN_MARKER_PREFIX));
        assertThat(join.addedFields(), hasItem(sameInstance(marker)));
        assertThat(join.repeatedKeys(), equalTo(true));
    }

    public void testMapsRepeatedKeysToHashJoinExec() {
        HashJoin template = hashJoin(HashJoin.Kind.PROMQL_MANY_TO_ONE, new long[] { 10, 10 }, new long[] { 100, 200 });
        // An INNER PromQL join filters out the probe rows that matched nothing.
        FilterExec matched = as(as(map(template), ProjectExec.class).child(), FilterExec.class);
        assertThat(as(matched.child(), HashJoinExec.class).repeatedKeys(), equalTo(false));

        HashJoin hashJoin = withLeft(template, template.left(), template.leftFields());
        HashJoinExec join = as(as(map(hashJoin), ProjectExec.class).child(), HashJoinExec.class);
        assertThat(join.repeatedKeys(), equalTo(true));
        // Local data on the left needs no exchange.
        as(join.left(), LocalSourceExec.class);
    }

    /**
     * The join runs on the coordinator, so a left side that reads an index comes through an exchange, as for a coordinator
     * {@code LOOKUP JOIN}. PromQL never needs one: its left side is always an aggregation.
     */
    public void testHashJoinOverIndexExchangesTheLeftSide() {
        HashJoin template = hashJoin(HashJoin.Kind.PROMQL_MANY_TO_ONE, new long[] { 10, 10 }, new long[] { 100, 200 });
        FieldAttribute indexKey = getFieldAttribute("k", DataType.LONG);
        EsRelation index = relation().withAttributes(List.of(indexKey));
        HashJoin hashJoin = withLeft(template, index, List.of(indexKey));

        HashJoinExec join = as(as(map(hashJoin), ProjectExec.class).child(), HashJoinExec.class);
        ExchangeExec exchange = as(join.left(), ExchangeExec.class);
        FragmentExec fragment = as(exchange.child(), FragmentExec.class);
        assertThat(fragment.fragment(), sameInstance(index));
        as(join.joinData(), LocalSourceExec.class);
    }

    private static PhysicalPlan map(HashJoin hashJoin) {
        return new Mapper().map(new Versioned<>(hashJoin, TransportVersion.current()));
    }

    /**
     * {@code template} as an ES|QL {@code LEFT OUTER JOIN}, which repeats keys, with the given left side.
     */
    private static HashJoin withLeft(HashJoin template, LogicalPlan left, List<Attribute> leftFields) {
        return new HashJoin(
            Source.EMPTY,
            left,
            template.right(),
            leftFields,
            template.rightFields(),
            template.addedFields(),
            HashJoin.Kind.ESQL_LEFT_OUTER_JOIN
        );
    }

    private static HashJoin hashJoin(HashJoin.Kind kind) {
        return hashJoin(kind, new long[] { 10, 20 }, new long[] { 100, 200 });
    }

    private static HashJoin hashJoin(HashJoin.Kind kind, long[] buildKeys, long[] buildValues) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        ReferenceAttribute probeKey = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);
        LocalRelation probe = new LocalRelation(
            Source.EMPTY,
            List.of(probeKey),
            LocalSupplier.of(new Page(blockFactory.newLongArrayVector(new long[] { 10, 20 }, 2).asBlock()))
        );
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);
        ReferenceAttribute buildValue = new ReferenceAttribute(Source.EMPTY, "bval", DataType.LONG);
        LocalRelation build = new LocalRelation(
            Source.EMPTY,
            List.of(buildKey, buildValue),
            LocalSupplier.of(
                new Page(
                    blockFactory.newLongArrayVector(buildKeys, buildKeys.length).asBlock(),
                    blockFactory.newLongArrayVector(buildValues, buildValues.length).asBlock()
                )
            )
        );
        return new HashJoin(Source.EMPTY, probe, build, List.of(probeKey), List.of(buildKey), List.of(buildValue), kind);
    }
}
