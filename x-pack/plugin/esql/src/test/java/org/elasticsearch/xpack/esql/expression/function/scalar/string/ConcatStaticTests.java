/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests for the limit on the length of the result of {@link Concat}. They build 1MB values, so they run once
 * here instead of once per test case of {@link ConcatTests}.
 */
public class ConcatStaticTests extends ESTestCase {
    private static final int LIMIT = (int) Concat.MAX_CONCAT_LENGTH;

    public void testAtLimit() {
        int firstLength = randomIntBetween(0, LIMIT);
        String first = randomAlphaOfLength(firstLength);
        String second = randomAlphaOfLength(LIMIT - firstLength);
        assertThat(process(first, second), equalTo(first + second));
    }

    public void testOneByteOverLimit() {
        int firstLength = randomIntBetween(0, LIMIT + 1);
        assertNull(process(randomAlphaOfLength(firstLength), randomAlphaOfLength(LIMIT + 1 - firstLength)));
        assertDriverWarnings(
            "Line -1:-1: java.lang.IllegalArgumentException: concatenating more than [1048576] bytes is not supported",
            "Line -1:-1: evaluation of [] failed, treating result as null. Only first 20 failures recorded."
        );
    }

    /**
     * The lengths of the values add up to more than an {@code int} holds: 2048 values of 1MB are 2^31 bytes, which
     * is negative as an {@code int}, and 4096 are 2^32 bytes, which is 0. Neither may pass for a length under the limit.
     */
    public void testTotalLengthOverflowsInt() {
        BytesRef value = new BytesRef(new byte[LIMIT]);
        for (int count : new int[] { 2048, 4096 }) {
            BytesRef[] values = new BytesRef[count];
            Arrays.fill(values, value);
            try (BreakingBytesRefBuilder scratch = new BreakingBytesRefBuilder(driverContext().breaker(), "concat")) {
                Exception e = expectThrows(IllegalArgumentException.class, () -> Concat.process(scratch, values));
                assertThat(e.getMessage(), equalTo("concatenating more than [1048576] bytes is not supported"));
            }
        }
    }

    private String process(String first, String second) {
        try (
            var eval = AbstractScalarFunctionTestCase.evaluator(
                new Concat(Source.EMPTY, field("first", DataType.KEYWORD), List.of(field("second", DataType.KEYWORD)))
            ).get(driverContext());
            Page page = row(List.of(new BytesRef(first), new BytesRef(second)));
            Block block = eval.eval(page);
        ) {
            return block.isNull(0) ? null : ((BytesRef) BlockUtils.toJavaObject(block, 0)).utf8ToString();
        }
    }

    /**
     * The following fields and methods were borrowed from AbstractScalarFunctionTestCase
     */
    private final List<CircuitBreaker> breakers = Collections.synchronizedList(new ArrayList<>());
    private final List<DriverContext> driverContexts = Collections.synchronizedList(new ArrayList<>());

    /**
     * Asserts the warnings accumulated across every {@link DriverContext} this test built.
     */
    private void assertDriverWarnings(String... expected) {
        Set<String> collected = new LinkedHashSet<>();
        for (DriverContext ctx : driverContexts) {
            if (ctx.isFinished() == false) {
                ctx.finish();
            }
            collected.addAll(ctx.warnings());
        }
        assertThat(collected, containsInAnyOrder(expected));
    }

    private static Page row(List<Object> values) {
        return new Page(1, BlockUtils.fromListRow(TestBlockFactory.getNonBreakingInstance(), values));
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.synthetic(name), name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private DriverContext driverContext() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(256)).withCircuitBreaking();
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        DriverContext driverContext = new DriverContext(bigArrays, BlockFactory.builder(bigArrays).build(), null);
        driverContexts.add(driverContext);
        return driverContext;
    }

    @After
    public void allMemoryReleased() {
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }
}
