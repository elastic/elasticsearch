/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.planner.Layout;

import java.util.Arrays;
import java.util.Map;

/**
 * Tests for {@link RangeWithin} that should not run through the normal testing framework, because it
 * folds {@code NULL}-typed arguments before building the evaluator. A {@code NULL}-typed argument that is
 * not a literal, like an unmapped field wrapped in {@code COALESCE}, is not folded away by the optimizer.
 */
public class RangeWithinNullTypeTests extends ESTestCase {
    public void testNullTypedRangeEvaluatesToNull() {
        assertEvaluatesToNull(DataType.DOUBLE, 1.0, DataType.NULL);
        assertEvaluatesToNull(DataType.DATETIME, 1L, DataType.NULL);
        assertEvaluatesToNull(DataType.DOUBLE_RANGE, null, DataType.NULL);
        assertEvaluatesToNull(DataType.DATE_RANGE, null, DataType.NULL);
    }

    public void testNullTypedPointEvaluatesToNull() {
        assertEvaluatesToNull(DataType.NULL, DataType.DOUBLE_RANGE);
        assertEvaluatesToNull(DataType.NULL, DataType.DATE_RANGE);
        assertEvaluatesToNull(DataType.NULL, DataType.NULL);
    }

    private static void assertEvaluatesToNull(DataType leftType, DataType rightType) {
        assertEvaluatesToNull(leftType, null, rightType);
    }

    private static void assertEvaluatesToNull(DataType leftType, Object leftValue, DataType rightType) {
        FieldAttribute left = field("left", leftType);
        FieldAttribute right = field("right", rightType);
        RangeWithin rangeWithin = new RangeWithin(Source.EMPTY, left, right);
        assertTrue(rangeWithin.typeResolved().resolved());

        Layout layout = new Layout.Builder().append(left).append(right).build();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        // The right side is always null. It either has the NULL type or the test is about a NULL-typed left side.
        Page page = new Page(1, BlockUtils.fromListRow(TestBlockFactory.getNonBreakingInstance(), Arrays.asList(leftValue, null)));
        try (
            ExpressionEvaluator evaluator = EvalMapper.toEvaluator(FoldContext.small(), rangeWithin, layout).get(driverContext);
            Block result = evaluator.eval(page)
        ) {
            assertTrue("[" + leftType + ", " + rightType + "]", result.isNull(0));
        } finally {
            page.releaseBlocks();
        }
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
