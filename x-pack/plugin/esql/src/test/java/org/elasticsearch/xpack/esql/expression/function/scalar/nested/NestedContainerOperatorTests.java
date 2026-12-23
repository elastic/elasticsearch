/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class NestedContainerOperatorTests extends NestedIndexOperatorTestCase {
    private static final String PATH = "items";
    private static final List<String> NAMES = List.of("price", "note");
    private static final List<DataType> TYPES = List.of(DataType.LONG, DataType.TEXT);

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new NestedContainerPackOperator.Factory(0, PATH, children(), NAMES, TYPES);
    }

    private NestedChildren.Factory children() {
        return NestedChildren.factory(
            shards(),
            PATH,
            NAMES,
            TYPES,
            Collections.nCopies(2, (UnionTypeEsField) null),
            PlannerSettings.DEFAULTS,
            EsqlTestUtils.TEST_CFG
        );
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        List<Integer> parents = new ArrayList<>();
        for (Page page : input) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                parents.add(parent(page, p));
            }
        }
        List<Boolean> hasChildren = new ArrayList<>();
        for (Page page : results) {
            BytesRefBlock container = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                hasChildren.add(container.isNull(p) == false);
            }
        }
        List<Boolean> expected = parents.stream().map(parent -> parent % 4 != 0).toList();
        assertThat(hasChildren, equalTo(expected));
    }

    public void testEachParentHoldsItsChildrenWithTheirNamesAndTypes() throws IOException {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, PARENTS)))
            .run(simple().get(context));
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : packed) {
            BytesRefBlock containers = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                int parent = parent(page, p);
                if (containers.isNull(p)) {
                    actual.add(Arrays.asList(parent, null, null));
                    continue;
                }
                BytesRef container = containers.getBytesRef(containers.getFirstValueIndex(p), new BytesRef());
                try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container)) {
                    assertThat(children.names(), equalTo(NAMES));
                    assertThat(children.types(), equalTo(TYPES));
                    LongBlock prices = children.page().getBlock(0);
                    BytesRefBlock notes = children.page().getBlock(1);
                    for (int c = 0; c < children.page().getPositionCount(); c++) {
                        actual.add(
                            List.of(
                                parent,
                                prices.getLong(prices.getFirstValueIndex(c)),
                                notes.getBytesRef(notes.getFirstValueIndex(c), new BytesRef()).utf8ToString()
                            )
                        );
                    }
                }
            }
            page.releaseBlocks();
        }
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(List.of(parent, price(parent, j), "n" + j));
            }
        }
        assertThat(actual, equalTo(expected));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testWithoutChildFieldsEveryParentIsNull() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, 8)))
            .run(new NestedContainerPackOperator.Factory(0, PATH, null, List.of(), List.of()).get(context));
        for (Page page : packed) {
            BytesRefBlock containers = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertTrue(containers.isNull(p));
            }
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingTripsTheBreakerWithoutLeaking() {
        BlockFactory small = blockFactory(ByteSizeValue.ofBytes(2048));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        Page input = parents(blockFactory(), 0, 200);
        try (Operator operator = simple().get(context)) {
            operator.addInput(input);
            expectThrows(CircuitBreakingException.class, operator::getOutput);
        }
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingAContainerOverTheLimitFailsWithoutLeaking() {
        var context = driverContext();
        Page input = parents(context.blockFactory(), 0, 200);
        try (Operator operator = new NestedContainerPackOperator.Factory(0, PATH, children(), NAMES, TYPES, 1).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("the objects of nested field [items] in one document"));
            assertThat(e.getMessage(), containsString("more than [1] bytes"));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingStopsBeforeEncodingAParentOverTheLimit() {
        var context = driverContext();
        Page input = parents(context.blockFactory(), 3, 1);
        try (Operator operator = new NestedContainerPackOperator.Factory(0, PATH, children(), NAMES, TYPES, 1).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("the objects of nested field [items] in one document use about"));
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingWithACrankyBreakerReleasesEverything() {
        testWithCrankyBlockFactory(factory -> {
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            Page input = parents(blockFactory(), 0, 50);
            try (Operator operator = simple().get(context)) {
                operator.addInput(input);
                Page output = operator.getOutput();
                if (output != null) {
                    output.releaseBlocks();
                }
            }
        });
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedContainerPackOperator[columns=2]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("NestedContainerPackOperator[columns=2]");
    }
}
