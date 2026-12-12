/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.planner.Layout;

import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.containsString;

/**
 * Tests for {@link DateDiff} that should not run through the normal testing framework
 */
public class DateDiffFunctionTests extends ESTestCase {

    public void testDateDiffFunctionErrorUnitNotValid() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> DateDiff.processMillis(new BytesRef("sseconds"), 0, 0, ZoneOffset.UTC)
        );
        assertThat(
            e.getMessage(),
            containsString(
                "Received value [sseconds] is not valid date part to add; "
                    + "did you mean [seconds, second, nanoseconds, milliseconds, microseconds, nanosecond]?"
            )
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> DateDiff.processMillis(new BytesRef("not-valid-unit"), 0, 0, ZoneOffset.UTC)
        );
        assertThat(
            e.getMessage(),
            containsString(
                "A value of [YEAR, QUARTER, MONTH, DAYOFYEAR, DAY, WEEK, WEEKDAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, "
                    + "NANOSECOND] or their aliases is required; received [not-valid-unit]"
            )
        );
    }

    /**
     * A {@code NULL}-typed timestamp passes {@code resolveType} and the optimizer only folds it away when
     * it is a literal. A non-literal one, like an unmapped field that is not folded, reaches the evaluator
     * mapping, which used to throw an {@link UnsupportedOperationException}. It has to produce {@code null}.
     */
    public void testNullTypedTimestampEvaluatesToNull() {
        List<DataType> timestampTypes = List.of(DataType.DATETIME, DataType.DATE_NANOS);
        for (DataType type : timestampTypes) {
            assertEvaluatesToNull(type, DataType.NULL);
            assertEvaluatesToNull(DataType.NULL, type);
        }
        assertEvaluatesToNull(DataType.NULL, DataType.NULL);
    }

    private static void assertEvaluatesToNull(DataType startType, DataType endType) {
        FieldAttribute start = field("start", startType);
        FieldAttribute end = field("end", endType);
        Expression unit = new Literal(Source.EMPTY, new BytesRef("day"), DataType.KEYWORD);
        DateDiff dateDiff = new DateDiff(Source.EMPTY, unit, start, end, TEST_CFG);
        assertTrue(dateDiff.typeResolved().resolved());

        Layout layout = new Layout.Builder().append(start).append(end).build();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        Page page = new Page(
            1,
            BlockUtils.fromListRow(
                TestBlockFactory.getNonBreakingInstance(),
                Arrays.asList(startType == DataType.NULL ? null : 0L, endType == DataType.NULL ? null : 0L)
            )
        );
        try (
            ExpressionEvaluator evaluator = EvalMapper.toEvaluator(FoldContext.small(), dateDiff, layout).get(driverContext);
            Block result = evaluator.eval(page)
        ) {
            assertTrue("[" + startType + ", " + endType + "]", result.isNull(0));
        } finally {
            page.releaseBlocks();
        }
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
