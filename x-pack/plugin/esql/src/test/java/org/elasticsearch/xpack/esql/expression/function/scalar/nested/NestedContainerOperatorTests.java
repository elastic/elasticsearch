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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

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
        return new NestedContainerPackOperator.Factory(0, children(), NAMES, TYPES);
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

    private Operator.OperatorFactory withOutputPageBytes(long outputPageBytes) {
        return new NestedContainerPackOperator.Factory(0, children(), NAMES, TYPES, outputPageBytes);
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
            new NestedContainerPackOperator.Factory(0, children(NAMES, TYPES, oneChildPerReadPage), NAMES, TYPES)
        );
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
        List<String> names = List.of("score");
        List<DataType> types = List.of(DataType.LONG);
        var factory = new NestedContainerPackOperator.Factory(0, children(names, types, PlannerSettings.DEFAULTS), names, types);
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
        var factory = new NestedContainerPackOperator.Factory(0, children(names, types, PlannerSettings.DEFAULTS), names, types);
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
            .run(new NestedContainerPackOperator.Factory(0, null, List.of(), List.of()).get(context));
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

    public void testExpandingTheValueGivesTheRowsOfExpandingTheIndexAndKeepsTheValue() {
        assertExpandingTheValueGivesTheRowsOfExpandingTheIndex(parents(blockFactory(), 0, PARENTS));
    }

    /** {@code NESTED_EXPAND} gives a parent once per nested object, so a value is shared through ordinals. */
    public void testExpandingValuesSharedByConsecutivePositionsGivesTheRowsOfEachPosition() {
        assertExpandingTheValueGivesTheRowsOfExpandingTheIndex(parentsAt(blockFactory(), 9, 9, 9, 8, 8, 10, 10, 9, 3, 3));
    }

    private void assertExpandingTheValueGivesTheRowsOfExpandingTheIndex(Page input) {
        var context = driverContext();
        int pageSize = randomBoolean() ? between(1, 5) : between(1, 2_000);
        List<Page> packed = new TestDriverRunner().builder(context).input(List.of(input)).run(simple().get(context));
        List<Integer> parents = new ArrayList<>();
        Map<Integer, BytesRef> values = new HashMap<>();
        for (Page page : packed) {
            BytesRefBlock containers = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                parents.add(parent(page, p));
                if (containers.isNull(p) == false) {
                    values.put(
                        parent(page, p),
                        BytesRef.deepCopyOf(containers.getBytesRef(containers.getFirstValueIndex(p), new BytesRef()))
                    );
                }
            }
        }
        List<Page> expanded = new TestDriverRunner().builder(context).input(packed).run(expandFromValue(1, pageSize).get(context));
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : expanded) {
            assertThat(page.getPositionCount(), lessThanOrEqualTo(pageSize));
            assertThat(page.getBlockCount(), equalTo(4));
            BytesRefBlock containers = page.getBlock(1);
            LongBlock prices = page.getBlock(2);
            BytesRefBlock notes = page.getBlock(3);
            for (int p = 0; p < page.getPositionCount(); p++) {
                BytesRef value = values.get(parent(page, p));
                if (value == null) {
                    assertTrue(containers.isNull(p));
                } else {
                    assertThat(containers.getBytesRef(containers.getFirstValueIndex(p), new BytesRef()), equalTo(value));
                }
                actual.add(
                    Arrays.asList(
                        parent(page, p),
                        prices.isNull(p) ? null : prices.getLong(prices.getFirstValueIndex(p)),
                        notes.isNull(p) ? null : notes.getBytesRef(notes.getFirstValueIndex(p), new BytesRef()).utf8ToString()
                    )
                );
            }
            page.releaseBlocks();
        }
        assertThat(actual, equalTo(expectedRows(parents)));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** One row per object of each parent, in order, and one null row for a parent without objects. */
    private List<List<Object>> expectedRows(List<Integer> parents) {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent : parents) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(List.of(parent, price(parent, j), "n" + j));
            }
        }
        return expected;
    }

    public void testExpandingReadsTheFieldsByTheirNameInTheValue() {
        var context = driverContext();
        List<Page> packed = pack(context, simple(), 0, 8);
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(packed)
            .run(
                new NestedExpandOperator.ValueFactory(1, List.of("note", "missing"), List.of(DataType.TEXT, DataType.LONG), PATH, 1_000)
                    .get(context)
            );
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : expanded) {
            BytesRefBlock notes = page.getBlock(2);
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertTrue(page.getBlock(3).isNull(p));
                actual.add(
                    Arrays.asList(
                        parent(page, p),
                        notes.isNull(p) ? null : notes.getBytesRef(notes.getFirstValueIndex(p), new BytesRef()).utf8ToString()
                    )
                );
            }
            page.releaseBlocks();
        }
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < 8; parent++) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(List.of(parent, "n" + j));
            }
        }
        assertThat(actual, equalTo(expected));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** As a top-level column of an unsupported type, an unsupported field reads as nulls whatever the value holds. */
    public void testExpandingAnUnsupportedFieldGivesNulls() {
        var context = driverContext();
        List<Page> packed = pack(context, simple(), 0, 8);
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(packed)
            .run(new NestedExpandOperator.ValueFactory(1, NAMES, List.of(DataType.LONG, DataType.UNSUPPORTED), PATH, 1_000).get(context));
        int rows = 0;
        for (Page page : expanded) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertTrue(page.getBlock(3).isNull(p));
            }
            rows += page.getPositionCount();
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(expectedRows(List.of(0, 1, 2, 3, 4, 5, 6, 7)).size()));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingAFieldTheValueHoldsWithAnotherTypeIsRejected() {
        var context = driverContext();
        List<Page> packed = pack(context, simple(), 1, 1);
        try (
            Operator operator = new NestedExpandOperator.ValueFactory(1, List.of("price"), List.of(DataType.INTEGER), PATH, 1_000).get(
                context
            )
        ) {
            operator.addInput(packed.getFirst());
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), equalTo("NESTED_EXPAND reads [items.price] as [integer] but its value holds [long]"));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingKeepsEveryValueOfAMultivaluedField() {
        var context = driverContext();
        BlockFactory blockFactory = context.blockFactory();
        BytesRefBlock value = values(blockFactory, List.of(List.of(List.of(1L, 2L), 3L), List.of()));
        Page input = new Page(blockFactory.newLongBlockBuilder(2).appendLong(7L).appendLong(8L).build(), value);
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(List.of(input))
            .run(new NestedExpandOperator.ValueFactory(1, List.of("price"), List.of(DataType.LONG), PATH, 1_000).get(context));
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : expanded) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                actual.add(Arrays.asList(BlockUtils.toJavaObject(page.getBlock(0), p), BlockUtils.toJavaObject(page.getBlock(2), p)));
            }
            page.releaseBlocks();
        }
        assertThat(actual, equalTo(List.of(List.of(7L, List.of(1L, 2L)), List.of(7L, 3L), Arrays.asList(8L, null))));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /**
     * A value holding the objects {@code objects} of each position, each object the {@code price} it holds: a list of longs for
     * a multivalued price.
     */
    private static BytesRefBlock values(BlockFactory blockFactory, List<List<Object>> objects) {
        try (BytesRefBlock.Builder values = blockFactory.newBytesRefBlockBuilder(objects.size())) {
            for (List<Object> position : objects) {
                try (LongBlock.Builder prices = blockFactory.newLongBlockBuilder(position.size())) {
                    for (Object price : position) {
                        if (price instanceof List<?> list) {
                            prices.beginPositionEntry();
                            list.forEach(v -> prices.appendLong((Long) v));
                            prices.endPositionEntry();
                        } else {
                            prices.appendLong((Long) price);
                        }
                    }
                    try (
                        CollectionContainer container = new CollectionContainer(
                            List.of("price"),
                            List.of(DataType.LONG),
                            new Page(position.size(), prices.build())
                        )
                    ) {
                        CollectionContainerCodec.append(values, container, blockFactory);
                    }
                }
            }
            return values.build();
        }
    }

    /** The last parent's objects filling a page end the expansion, with no empty page after them. */
    public void testExpandingObjectsThatFillTheLastPageGivesNoEmptyPage() {
        var context = driverContext();
        BlockFactory blockFactory = context.blockFactory();
        BytesRefBlock value = values(blockFactory, List.of(List.of(1L, 2L, 3L), List.of(4L, 5L, 6L)));
        Page input = new Page(blockFactory.newLongBlockBuilder(2).appendLong(7L).appendLong(8L).build(), value);
        List<Integer> pages = new ArrayList<>();
        try (Operator operator = new NestedExpandOperator.ValueFactory(1, List.of("price"), List.of(DataType.LONG), PATH, 3).get(context)) {
            operator.addInput(input);
            Page output;
            while ((output = operator.getOutput()) != null) {
                pages.add(output.getPositionCount());
                output.releaseBlocks();
            }
        }
        assertThat(pages, equalTo(List.of(3, 3)));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingTripsTheBreakerWithoutLeaking() {
        var big = driverContext();
        List<Page> packed = new TestDriverRunner().builder(big).input(List.of(parents(big.blockFactory(), 0, 200))).run(simple().get(big));
        BlockFactory small = blockFactory(ByteSizeValue.ofBytes(2048));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        try (Operator operator = expandFromValue(1, 1_000).get(context)) {
            operator.addInput(packed.get(0));
            expectThrows(CircuitBreakingException.class, operator::getOutput);
        }
        for (int i = 1; i < packed.size(); i++) {
            packed.get(i).releaseBlocks();
        }
        assertThat(small.breaker().getUsed(), equalTo(0L));
        assertThat(big.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingWithACrankyBreakerReleasesEverything() {
        var big = driverContext();
        List<Page> packed = new TestDriverRunner().builder(big)
            .input(List.of(parentsAt(big.blockFactory(), 9, 9, 10, 8, 8, 11, 11, 11, 3, 2)))
            .run(simple().get(big));
        try {
            testWithCrankyBlockFactory(factory -> {
                DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
                Page page = packed.getFirst();
                for (int b = 0; b < page.getBlockCount(); b++) {
                    page.getBlock(b).incRef();
                }
                try (Operator operator = expandFromValue(1, between(1, 5)).get(context)) {
                    operator.addInput(page);
                    Page output;
                    while ((output = operator.getOutput()) != null) {
                        output.releaseBlocks();
                    }
                }
            });
        } finally {
            packed.forEach(Page::releaseBlocks);
        }
        assertThat(big.breaker().getUsed(), equalTo(0L));
    }

    /** Each row of a parent holds its value, which takes no more memory than one copy however many objects it holds. */
    public void testExpandingParentsWithManyObjectsSharesTheValueRatherThanCopyingItForEachObject() {
        int objects = 1000;
        BlockFactory small = blockFactory(ByteSizeValue.ofMb(1));
        List<Object> prices = new ArrayList<>();
        for (long i = 0; i < objects; i++) {
            prices.add(i);
        }
        BytesRefBlock value = values(small, List.of(prices, prices));
        int valueBytes = value.getBytesRef(0, new BytesRef()).length;
        assertThat((long) valueBytes * objects, greaterThan(ByteSizeValue.ofMb(1).getBytes()));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        LongBlock ids = small.newLongBlockBuilder(2).appendLong(7L).appendLong(8L).build();
        int pageSize = between(1, 2 * objects);
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(List.of(new Page(ids, value)))
            .run(new NestedExpandOperator.ValueFactory(1, List.of("price"), List.of(DataType.LONG), PATH, pageSize).get(context));
        int rows = 0;
        for (Page page : expanded) {
            assertThat(page.getPositionCount(), lessThanOrEqualTo(pageSize));
            BytesRefBlock values = page.getBlock(1);
            LongBlock expandedPrices = page.getBlock(2);
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertThat(values.getBytesRef(values.getFirstValueIndex(p), new BytesRef()).length, equalTo(valueBytes));
                assertThat(expandedPrices.getLong(p), equalTo((long) (rows % objects)));
                rows++;
            }
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(2 * objects));
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingAConstantNullValueKeepsEveryParentWithNullObjects() {
        var context = driverContext();
        Page input = new Page(context.blockFactory().newConstantNullBlock(3));
        List<Page> expanded = new TestDriverRunner().builder(context).input(List.of(input)).run(expandFromValue(0, 1_000).get(context));
        assertThat(expanded, hasSize(1));
        Page page = expanded.getFirst();
        assertThat(page.getPositionCount(), equalTo(3));
        for (int p = 0; p < 3; p++) {
            assertTrue(page.getBlock(0).isNull(p));
            assertTrue(page.getBlock(1).isNull(p));
            assertTrue(page.getBlock(2).isNull(p));
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testClosingBetweenExpandedPagesReleasesEverything() {
        var context = driverContext();
        List<Page> packed = pack(context, simple(), 0, 200);
        try (Operator operator = expandFromValue(1, 1).get(context)) {
            operator.addInput(packed.getFirst());
            operator.getOutput().releaseBlocks();
            operator.getOutput().releaseBlocks();
            assertThat(operator.needsInput(), equalTo(false));
        }
        for (int i = 1; i < packed.size(); i++) {
            packed.get(i).releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testANonPositiveExpandedPageSizeIsRejected() {
        int pageSize = between(Integer.MIN_VALUE, 0);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> expandFromValue(1, pageSize));
        assertThat(e.getMessage(), equalTo("pageSize must be positive but was [" + pageSize + "]"));
    }

    public void testDescribingTheExpansionOfAValue() {
        assertThat(expandFromValue(1, 10).describe(), equalTo("NestedExpandOperator[path=items, from=value]"));
    }

    private static NestedExpandOperator.ValueFactory expandFromValue(int valueChannel, int pageSize) {
        return new NestedExpandOperator.ValueFactory(valueChannel, NAMES, TYPES, PATH, pageSize);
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
