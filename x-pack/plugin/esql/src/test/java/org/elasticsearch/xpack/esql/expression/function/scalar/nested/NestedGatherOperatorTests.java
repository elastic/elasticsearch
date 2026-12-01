/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * PROTOTYPE (map type). Loads {@code items.price} as a struct field over the parents of a real nested index: parent {@code i} gets
 * the prices of its {@code i % 4} children as one multivalue, and null when it has none. The row count never changes.
 */
public class NestedGatherOperatorTests extends NestedIndexOperatorTestCase {
    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        NestedChildren.Factory children = NestedChildren.factory(
            new IndexedByShardIdFromSingleton<>(shard),
            "items",
            List.of("price"),
            List.of(DataType.LONG),
            Collections.singletonList((UnionTypeEsField) null),
            PlannerSettings.DEFAULTS,
            EsqlTestUtils.TEST_CFG
        );
        return new NestedGatherOperator.Factory(0, children, "items", List.of(ElementType.LONG));
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        int position = 0;
        for (Page result : results) {
            LongBlock prices = result.getBlock(result.getBlockCount() - 1);
            for (int p = 0; p < result.getPositionCount(); p++) {
                int parent = parent(result, p);
                List<Long> expected = new ArrayList<>();
                for (int j = 0; j < parent % 4; j++) {
                    expected.add(10L * parent + j);
                }
                List<Long> actual = new ArrayList<>();
                if (prices.isNull(p) == false) {
                    int first = prices.getFirstValueIndex(p);
                    for (int v = 0; v < prices.getValueCount(p); v++) {
                        actual.add(prices.getLong(first + v));
                    }
                }
                assertThat("parent " + parent, actual, equalTo(expected));
                position++;
            }
        }
        assertThat(position, equalTo(input.stream().mapToInt(Page::getPositionCount).sum()));
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedGatherOperator[path=items]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("NestedGatherOperator[path=items]");
    }
}
