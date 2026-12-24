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
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

public class NestedJsonPackOperatorTests extends NestedIndexOperatorTestCase {
    private static final List<String> NAMES = List.of("note", "price", "score");
    private static final List<DataType> TYPES = List.of(DataType.TEXT, DataType.LONG, DataType.LONG);

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return factory(NestedJsonPackOperator.MAX_BYTES);
    }

    private NestedJsonPackOperator.Factory factory(int maxBytes) {
        return new NestedJsonPackOperator.Factory(0, children(), NAMES, TYPES, ZoneOffset.UTC, maxBytes);
    }

    private NestedChildren.Factory children() {
        return NestedChildren.factory(
            shards(),
            "items",
            NAMES,
            TYPES,
            Collections.nCopies(NAMES.size(), (UnionTypeEsField) null),
            PlannerSettings.DEFAULTS,
            EsqlTestUtils.TEST_CFG
        );
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        List<String> expected = new ArrayList<>();
        for (Page page : input) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                expected.add(expectedJson(parent(page, p)));
            }
        }
        assertThat(values(results), equalTo(expected));
    }

    public void testEachParentHoldsItsChildrenAsAJsonArrayOfObjects() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, PARENTS)))
            .run(simple().get(context));
        List<String> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            expected.add(expectedJson(parent));
        }
        assertThat(values(packed), equalTo(expected));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testAParentRepeatedByAnExpansionHoldsItsWholeArrayInEveryRow() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), 7, 7, 7, 5, 5)))
            .run(simple().get(context));
        assertThat(values(packed), equalTo(List.of(expectedJson(7), expectedJson(7), expectedJson(7), expectedJson(5), expectedJson(5))));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testKeysAreInTheUtf8OrderOfAFlattenedValue() {
        String fullwidth = "\uFF01";
        String emoji = "\uD83D\uDE00";
        assertThat(emoji.compareTo(fullwidth), lessThan(0));
        assertThat(NestedJsonPackOperator.keyOrder(List.of(emoji, "b.c", fullwidth, "a")), equalTo(List.of("a", "b.c", fullwidth, emoji)));
    }

    public void testWithoutChildFieldsEveryParentIsNull() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, 8)))
            .run(
                new NestedJsonPackOperator.Factory(0, null, List.of(), List.of(), ZoneOffset.UTC, NestedJsonPackOperator.MAX_BYTES).get(
                    context
                )
            );
        List<String> expected = Collections.nCopies(8, null);
        assertThat(values(packed), equalTo(expected));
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

    public void testAValueOverTheLimitFailsWithoutLeaking() {
        var context = driverContext();
        Page input = parents(context.blockFactory(), 3, 1);
        try (Operator operator = factory(10).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("more than [10] bytes"));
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

    /** The json parent {@code i} holds, see {@link NestedIndexOperatorTestCase}: a child without a score has no score key. */
    private String expectedJson(int parent) {
        int children = parent % 4;
        if (children == 0) {
            return null;
        }
        StringBuilder json = new StringBuilder("[");
        for (int j = 0; j < children; j++) {
            if (j > 0) {
                json.append(',');
            }
            json.append("{\"note\":\"n").append(j).append("\",\"price\":").append(price(parent, j));
            Long score = score(parent, j);
            if (score != null) {
                json.append(",\"score\":").append(score);
            }
            json.append('}');
        }
        return json.append(']').toString();
    }

    /** The values of the packed column, the last one of each page, and releases the pages. */
    private static List<String> values(List<Page> pages) {
        List<String> values = new ArrayList<>();
        for (Page page : pages) {
            BytesRefBlock json = page.getBlock(page.getBlockCount() - 1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                values.add(json.isNull(p) ? null : json.getBytesRef(json.getFirstValueIndex(p), new BytesRef()).utf8ToString());
            }
            page.releaseBlocks();
        }
        return values;
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedJsonPackOperator[columns=3]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("NestedJsonPackOperator[columns=3]");
    }
}
