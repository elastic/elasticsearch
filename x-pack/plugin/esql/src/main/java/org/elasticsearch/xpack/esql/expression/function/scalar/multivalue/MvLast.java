/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.multivalue;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.compute.ann.MvEvaluator;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlock;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;
import static org.elasticsearch.xpack.esql.core.type.DataType.isRepresentableInExpression;

/**
 * Reduce a multivalued field to a single valued field containing the minimum value.
 */
public class MvLast extends AbstractMultivalueFunction implements AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "MvLast", MvLast::new);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(MvLast.class)
        .unary(MvLast::new)
        .capabilities("flattened")
        .name("mv_last");

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = {
            "boolean",
            "cartesian_point",
            "cartesian_shape",
            "date",
            "date_nanos",
            "date_range",
            "double",
            "double_range",
            "flattened",
            "geo_point",
            "geo_shape",
            "geohash",
            "geotile",
            "geohex",
            "integer",
            "ip",
            "keyword",
            "long",
            "unsigned_long",
            "version" },
        briefSummary = "Returns the last value from a multi-value field.",
        description = """
            Converts a multivalue expression into a single valued column containing the last
            value. This is most useful when reading from a function that emits multivalued
            columns in a known order like <<esql-split>>.""",
        detailedDescription = """
            The order that <<esql-multivalued-fields, multivalued fields>> are read from
            underlying storage is not guaranteed. It is **frequently** ascending, but don’t
            rely on that. If you need the maximum value use <<esql-mv_max>> instead of
            `MV_LAST`. `MV_MAX` has optimizations for sorted values so there isn’t a
            performance benefit to `MV_LAST`.""",
        examples = @Example(file = "string", tag = "mv_last")
    )
    public MvLast(
        Source source,
        @Param(
            name = "field",
            type = {
                "boolean",
                "cartesian_point",
                "cartesian_shape",
                "date",
                "date_nanos",
                "date_range",
                "double",
                "double_range",
                "flattened",
                "geo_point",
                "geo_shape",
                "geohash",
                "geotile",
                "geohex",
                "integer",
                "ip",
                "keyword",
                "long",
                "text",
                "unsigned_long",
                "version" },
            description = "Expression that can be null, a single value, or multiple values."
        ) Expression field
    ) {
        super(source, field);
    }

    private MvLast(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected TypeResolution resolveFieldType() {
        return isType(
            field(),
            dt -> isRepresentableInExpression(dt)
                && dt != DataType.DENSE_VECTOR
                && dt != DataType.AGGREGATE_METRIC_DOUBLE
                && dt != DataType.EXPONENTIAL_HISTOGRAM
                && dt != DataType.HISTOGRAM
                && dt != DataType.TDIGEST,
            sourceText(),
            DEFAULT,
            "any type except counter types, dense_vector, aggregate_metric_double, tdigest, histogram, or exponential_histogram"
        );
    }

    @Override
    protected ExpressionEvaluator.Factory evaluator(ExpressionEvaluator.Factory raw) {
        // The slot wrapper settles null elements, so the generated evaluator below sees single values for those blocks.
        ExpressionEvaluator.Factory fieldEval = lastSlot(raw);
        return switch (PlannerUtils.toElementType(field().dataType())) {
            case BOOLEAN -> new MvLastBooleanEvaluator.Factory(fieldEval);
            case BYTES_REF -> new MvLastBytesRefEvaluator.Factory(fieldEval);
            case DOUBLE -> new MvLastDoubleEvaluator.Factory(fieldEval);
            case DOUBLE_RANGE -> new MvLastDoubleRangeEvaluator.Factory(fieldEval);
            case INT -> new MvLastIntEvaluator.Factory(fieldEval);
            case LONG -> new MvLastLongEvaluator.Factory(fieldEval);
            case LONG_RANGE -> new MvLastLongRangeEvaluator.Factory(fieldEval);
            case NULL -> ConstantEvaluators.CONSTANT_NULL_FACTORY;
            default -> throw EsqlIllegalArgumentException.illegalDataType(field.dataType());
        };
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new MvLast(source(), newChildren.get(0));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, MvLast::new, field());
    }

    @MvEvaluator(extraName = "Boolean")
    static boolean process(BooleanBlock block, int start, int end) {
        return block.getBoolean(end - 1);
    }

    @MvEvaluator(extraName = "Long")
    static long process(LongBlock block, int start, int end) {
        return block.getLong(end - 1);
    }

    @MvEvaluator(extraName = "Int")
    static int process(IntBlock block, int start, int end) {
        return block.getInt(end - 1);
    }

    @MvEvaluator(extraName = "Double")
    static double process(DoubleBlock block, int start, int end) {
        return block.getDouble(end - 1);
    }

    @MvEvaluator(extraName = "BytesRef")
    static BytesRef process(BytesRefBlock block, int start, int end, BytesRef scratch) {
        return block.getBytesRef(end - 1, scratch);
    }

    @MvEvaluator(extraName = "LongRange")
    static LongRangeBlockBuilder.LongRange process(LongRangeBlock block, int start, int end, LongRangeBlockBuilder.LongRange scratch) {
        return block.getLongRange(end - 1, scratch);
    }

    @MvEvaluator(extraName = "DoubleRange")
    static DoubleRangeBlockBuilder.DoubleRange process(
        DoubleRangeBlock block,
        int start,
        int end,
        DoubleRangeBlockBuilder.DoubleRange scratch
    ) {
        return block.getDoubleRange(end - 1, scratch);
    }
}
