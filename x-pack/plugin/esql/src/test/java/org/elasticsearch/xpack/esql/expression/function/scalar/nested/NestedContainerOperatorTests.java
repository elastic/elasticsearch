/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema.Child;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;

public class NestedContainerOperatorTests extends NestedIndexOperatorTestCase {
    private static final String PATH = "items";
    private static final CollectionSchema SCHEMA = CollectionSchema.of(Child.of("price", DataType.LONG), Child.of("note", DataType.TEXT));

    @Override
    protected boolean childrenHaveParts() {
        return true;
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new NestedContainerPackOperator.Factory(0, children(), SCHEMA);
    }

    private NestedChildren.Factory children() {
        return children(SCHEMA, PlannerSettings.DEFAULTS);
    }

    private NestedChildren.Factory children(CollectionSchema schema, PlannerSettings settings) {
        return NestedChildren.factory(
            shards(),
            PATH,
            schema.children().stream().map(Child::name).toList(),
            schema.children().stream().map(Child::type).toList(),
            Collections.nCopies(schema.children().size(), (UnionTypeEsField) null),
            settings,
            EsqlTestUtils.TEST_CFG
        );
    }

    private Operator.OperatorFactory withOutputPageBytes(long outputPageBytes) {
        return new NestedContainerPackOperator.Factory(0, children(), SCHEMA, outputPageBytes);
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

    public void testEachParentHoldsItsChildrenOfTheSchema() throws IOException {
        assertEachParentHoldsItsChildren(simple());
    }

    public void testChildrenTheReaderGivesInManyPagesArePackedTogether() throws IOException {
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        assertEachParentHoldsItsChildren(new NestedContainerPackOperator.Factory(0, children(SCHEMA, oneChildPerReadPage), SCHEMA));
    }

    public void testOutputPagesOfBoundedBytesHoldEveryParent() throws IOException {
        assertEachParentHoldsItsChildren(withOutputPageBytes(between(1, 2_000)));
    }

    public void testAnOutputPageEndsOnceItsContainersReachTheTarget() {
        var context = driverContext();
        long outputPageBytes = between(1, 2_000);
        List<Page> packed = pack(context, withOutputPageBytes(outputPageBytes), 0, PARENTS);
        assertThat(packed.size(), greaterThan(1));
        int rows = 0;
        for (int i = 0; i < packed.size(); i++) {
            Page page = packed.get(i);
            BytesRefBlock containers = page.getBlock(1);
            long beforeTheLast = 0;
            for (int p = 0; p < page.getPositionCount() - 1; p++) {
                beforeTheLast += containerBytes(containers, p);
            }
            assertThat(beforeTheLast, lessThan(outputPageBytes));
            if (i < packed.size() - 1) {
                assertThat(beforeTheLast + containerBytes(containers, page.getPositionCount() - 1), greaterThanOrEqualTo(outputPageBytes));
            }
            rows += page.getPositionCount();
        }
        assertThat(rows, equalTo(PARENTS));
        packed.forEach(Page::releaseBlocks);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testANonPositiveOutputPageTargetIsRejected() {
        long outputPageBytes = randomLongBetween(Long.MIN_VALUE, 0);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> withOutputPageBytes(outputPageBytes));
        assertThat(e.getMessage(), equalTo("outputPageBytes must be positive but was [" + outputPageBytes + "]"));
    }

    public void testClosingBetweenOutputPagesReleasesEverything() {
        var context = driverContext();
        try (Operator operator = withOutputPageBytes(1).get(context)) {
            operator.addInput(parents(context.blockFactory(), 0, 200));
            operator.getOutput().releaseBlocks();
            operator.getOutput().releaseBlocks();
            assertThat(operator.needsInput(), equalTo(false));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** A child whose fields are all null is an object, so its parent differs from one without children. */
    public void testAChildWithoutValuesIsStillAnObject() throws IOException {
        var context = driverContext();
        CollectionSchema schema = CollectionSchema.of(Child.of("score", DataType.LONG));
        var factory = new NestedContainerPackOperator.Factory(0, children(schema, PlannerSettings.DEFAULTS), schema);
        int parent = 9;
        assertThat(parent % 4, equalTo(1));
        assertNull(score(parent, 0));
        // Alone, and in a page with a parent without children
        for (int start : new int[] { parent, parent - 1 }) {
            List<Page> packed = pack(context, factory, start, parent - start + 1);
            BytesRefBlock containers = packed.getFirst().getBlock(1);
            int position = parent - start;
            BytesRef container = containers.getBytesRef(containers.getFirstValueIndex(position), new BytesRef());
            assertThat(containers.isNull(position), equalTo(false));
            try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container, schema)) {
                assertThat(children.page().getPositionCount(), equalTo(1));
                assertTrue(children.page().getBlock(0).isNull(0));
            }
            if (position > 0) {
                assertTrue(containers.isNull(0));
            }
            packed.forEach(Page::releaseBlocks);
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private List<Page> pack(DriverContext context, Operator.OperatorFactory factory, int start, int count) {
        return new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), start, count)))
            .run(factory.get(context));
    }

    private static int containerBytes(BytesRefBlock containers, int position) {
        return containers.isNull(position) ? 0 : containers.getBytesRef(containers.getFirstValueIndex(position), new BytesRef()).length;
    }

    private void assertEachParentHoldsItsChildren(Operator.OperatorFactory factory) throws IOException {
        var context = driverContext();
        List<Page> packed = pack(context, factory, 0, PARENTS);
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
                try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container, SCHEMA)) {
                    assertThat(children.schema(), equalTo(SCHEMA));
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

    public void testMultivaluedChildFieldsKeepEveryValue() throws IOException {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            for (int j = 0; j < parent % 4; j++) {
                List<BytesRef> tags = tags(parent, j).stream().map(BytesRef::new).toList();
                Object tagsValue = switch (tags.size()) {
                    case 0 -> null;
                    case 1 -> tags.getFirst();
                    default -> tags;
                };
                expected.add(Arrays.asList(parent, price(parent, j), tagsValue));
            }
        }
        assertThat(
            packedObjects(CollectionSchema.of(Child.of("price", DataType.LONG), Child.of("tags", DataType.KEYWORD))),
            equalTo(expected)
        );
    }

    public void testAChildOfAnUnsupportedTypeIsPackedAsNulls() throws IOException {
        assertSecondFieldIsNull(CollectionSchema.of(Child.of("price", DataType.LONG), Child.of("note", DataType.UNSUPPORTED)));
    }

    /** The nested objects of a child are not packed yet: the child holds null in every object. */
    public void testANestedChildIsPackedAsNulls() throws IOException {
        CollectionSchema parts = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));
        assertSecondFieldIsNull(CollectionSchema.of(Child.of("price", DataType.LONG), Child.nested("parts", parts)));
    }

    private void assertSecondFieldIsNull(CollectionSchema schema) throws IOException {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            for (int j = 0; j < parent % 4; j++) {
                expected.add(Arrays.asList(parent, price(parent, j), null));
            }
        }
        assertThat(packedObjects(schema), equalTo(expected));
    }

    /**
     * Packs every parent with the child fields of {@code schema} and decodes each container: one list per object, its parent
     * followed by the value of each field.
     */
    private List<List<Object>> packedObjects(CollectionSchema schema) throws IOException {
        var context = driverContext();
        var factory = new NestedContainerPackOperator.Factory(0, children(schema, PlannerSettings.DEFAULTS), schema);
        List<List<Object>> objects = new ArrayList<>();
        for (Page page : pack(context, factory, 0, PARENTS)) {
            BytesRefBlock containers = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                if (containers.isNull(p)) {
                    continue;
                }
                BytesRef container = containers.getBytesRef(containers.getFirstValueIndex(p), new BytesRef());
                try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container, schema)) {
                    assertThat(children.schema(), equalTo(schema));
                    for (int c = 0; c < children.page().getPositionCount(); c++) {
                        List<Object> object = new ArrayList<>();
                        object.add(parent(page, p));
                        for (int f = 0; f < schema.children().size(); f++) {
                            object.add(BlockUtils.toJavaObject(children.page().getBlock(f), c));
                        }
                        objects.add(object);
                    }
                }
            }
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
        return objects;
    }

    public void testWithoutChildFieldsEveryParentIsNull() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, 8)))
            .run(new NestedContainerPackOperator.Factory(0, null, CollectionSchema.of()).get(context));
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

    /** {@code NESTED_EXPAND} gives a parent once per nested object, so its positions follow each other. */
    public void testConsecutivePositionsOfOneParentShareOneContainer() {
        var context = driverContext();
        int[] parents = { 9, 9, 9, 8, 8, 10, 10, 9 };
        assertThat(8 % 4, equalTo(0));
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), parents)))
            .run(simple().get(context));
        assertThat(packed, hasSize(1));
        BytesRefBlock containers = packed.getFirst().getBlock(1);
        OrdinalBytesRefBlock ordinals = containers.asOrdinals();
        assertThat(ordinals, notNullValue());
        assertThat(ordinals.getDictionaryVector().getPositionCount(), equalTo(3));
        for (int p = 0; p < parents.length; p++) {
            List<Page> alone = pack(context, simple(), parents[p], 1);
            BytesRefBlock expected = alone.getFirst().getBlock(1);
            assertThat(containers.isNull(p), equalTo(expected.isNull(0)));
            if (expected.isNull(0) == false) {
                assertThat(containers.getBytesRef(p, new BytesRef()), equalTo(expected.getBytesRef(0, new BytesRef())));
            }
            alone.forEach(Page::releaseBlocks);
        }
        packed.forEach(Page::releaseBlocks);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testAParentWithoutChildrenAtEveryPositionIsAColumnOfNulls() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), 8, 8, 4)))
            .run(simple().get(context));
        Block containers = packed.getFirst().getBlock(1);
        assertTrue(containers.areAllValuesNull());
        assertThat(containers.getPositionCount(), equalTo(3));
        packed.forEach(Page::releaseBlocks);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** A run of one parent stays on one page however many bytes the page already holds. */
    public void testARunOfOneParentIsNotSplitBetweenPages() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), 9, 9, 9, 10, 10, 11)))
            .run(withOutputPageBytes(1).get(context));
        assertThat(packed.stream().map(Page::getPositionCount).toList(), equalTo(List.of(3, 2, 1)));
        packed.forEach(Page::releaseBlocks);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingRepeatedParentsWithACrankyBreakerReleasesEverything() {
        testWithCrankyBlockFactory(factory -> {
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            Page input = parentsAt(blockFactory(), 9, 9, 10, 8, 8, 11, 11, 11);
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
