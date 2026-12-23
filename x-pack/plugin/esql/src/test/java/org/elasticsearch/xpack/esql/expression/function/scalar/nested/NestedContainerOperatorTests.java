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
import org.elasticsearch.compute.data.BlockUtils;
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
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

public class NestedContainerOperatorTests extends NestedIndexOperatorTestCase {
    private static final String PATH = "items";
    private static final List<String> NAMES = List.of("price", "note");
    private static final List<DataType> TYPES = List.of(DataType.LONG, DataType.TEXT);

    @Override
    protected boolean childrenHaveParts() {
        return true;
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new NestedContainerPackOperator.Factory(0, PATH, children(), NAMES, TYPES);
    }

    private NestedChildren.Factory children() {
        return children(NAMES, TYPES, PlannerSettings.DEFAULTS);
    }

    private NestedChildren.Factory children(List<String> names, List<DataType> types, PlannerSettings settings) {
        return NestedChildren.factory(
            shards(),
            PATH,
            names,
            types,
            Collections.nCopies(names.size(), (UnionTypeEsField) null),
            settings,
            EsqlTestUtils.TEST_CFG
        );
    }

    private Operator.OperatorFactory withLimits(int maxBytes, long outputPageBytes) {
        return new NestedContainerPackOperator.Factory(0, PATH, children(), NAMES, TYPES, maxBytes, outputPageBytes);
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
        assertEachParentHoldsItsChildren(simple());
    }

    public void testChildrenTheReaderGivesInManyPagesArePackedTogether() throws IOException {
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        assertEachParentHoldsItsChildren(
            new NestedContainerPackOperator.Factory(0, PATH, children(NAMES, TYPES, oneChildPerReadPage), NAMES, TYPES)
        );
    }

    public void testOutputPagesOfBoundedBytesHoldEveryParent() throws IOException {
        assertEachParentHoldsItsChildren(withLimits(CollectionContainerCodec.MAX_ENCODED_BYTES, between(1, 2_000)));
    }

    public void testAnOutputPageEndsOnceItsContainersReachTheTarget() {
        var context = driverContext();
        long outputPageBytes = between(1, 2_000);
        List<Page> packed = pack(context, withLimits(CollectionContainerCodec.MAX_ENCODED_BYTES, outputPageBytes), 0, PARENTS);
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

    public void testClosingBetweenOutputPagesReleasesEverything() {
        var context = driverContext();
        try (Operator operator = withLimits(CollectionContainerCodec.MAX_ENCODED_BYTES, 1).get(context)) {
            operator.addInput(parents(context.blockFactory(), 0, 200));
            operator.getOutput().releaseBlocks();
            operator.getOutput().releaseBlocks();
            assertThat(operator.needsInput(), equalTo(false));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** The limit is on the encoding: the memory of the blocks the children are copied to, which is more, doesn't count. */
    public void testAParentThatTakesExactlyTheLimitIsPacked() {
        var context = driverContext();
        List<Page> packed = pack(context, simple(), 3, 1);
        int length = containerBytes(packed.getFirst().getBlock(1), 0);
        packed.forEach(Page::releaseBlocks);

        List<Page> atTheLimit = pack(context, withLimits(length, Operator.TARGET_PAGE_SIZE), 3, 1);
        assertThat(containerBytes(atTheLimit.getFirst().getBlock(1), 0), equalTo(length));
        atTheLimit.forEach(Page::releaseBlocks);

        Page input = parents(context.blockFactory(), 3, 1);
        try (Operator operator = withLimits(length - 1, Operator.TARGET_PAGE_SIZE).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("take [" + length + "] bytes, more than [" + (length - 1) + "] bytes"));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** A child whose fields are all null is an object, so its parent differs from one without children. */
    public void testAChildWithoutValuesIsStillAnObject() throws IOException {
        var context = driverContext();
        List<String> names = List.of("score");
        List<DataType> types = List.of(DataType.LONG);
        var factory = new NestedContainerPackOperator.Factory(0, PATH, children(names, types, PlannerSettings.DEFAULTS), names, types);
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
            try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container)) {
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

    public void testMultivaluedChildFieldsKeepEveryValue() throws IOException {
        List<String> names = List.of("price", "tags");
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
        assertThat(packedObjects(names, List.of(DataType.LONG, DataType.KEYWORD)), equalTo(expected));
    }

    public void testAChildOfAnUnsupportedTypeIsPackedAsNulls() throws IOException {
        assertSecondFieldIsNull(List.of("price", "note"), List.of(DataType.LONG, DataType.UNSUPPORTED));
    }

    /** The nested objects of a child are not packed yet: the child holds null in every object. */
    public void testANestedChildIsPackedAsNulls() throws IOException {
        assertSecondFieldIsNull(List.of("price", "parts"), List.of(DataType.LONG, DataType.NESTED));
    }

    private void assertSecondFieldIsNull(List<String> names, List<DataType> types) throws IOException {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            for (int j = 0; j < parent % 4; j++) {
                expected.add(Arrays.asList(parent, price(parent, j), null));
            }
        }
        assertThat(packedObjects(names, types), equalTo(expected));
    }

    /**
     * Packs every parent with the child fields {@code names} of {@code types} and decodes each container: one list per object,
     * its parent followed by the value of each field.
     */
    private List<List<Object>> packedObjects(List<String> names, List<DataType> types) throws IOException {
        var context = driverContext();
        var factory = new NestedContainerPackOperator.Factory(0, PATH, children(names, types, PlannerSettings.DEFAULTS), names, types);
        List<List<Object>> objects = new ArrayList<>();
        for (Page page : pack(context, factory, 0, PARENTS)) {
            BytesRefBlock containers = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                if (containers.isNull(p)) {
                    continue;
                }
                BytesRef container = containers.getBytesRef(containers.getFirstValueIndex(p), new BytesRef());
                try (CollectionContainer children = CollectionContainerCodec.decode(context.blockFactory(), container)) {
                    assertThat(children.names(), equalTo(names));
                    assertThat(children.types(), equalTo(types));
                    for (int c = 0; c < children.page().getPositionCount(); c++) {
                        List<Object> object = new ArrayList<>();
                        object.add(parent(page, p));
                        for (int f = 0; f < names.size(); f++) {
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
        try (Operator operator = withLimits(1, Operator.TARGET_PAGE_SIZE).get(context)) {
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
        try (Operator operator = withLimits(1, Operator.TARGET_PAGE_SIZE).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("the objects of nested field [items] in one document hold at least"));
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
