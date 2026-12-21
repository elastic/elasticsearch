/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.predicate.nulls;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.Reproducible;
import org.elasticsearch.xpack.esql.core.expression.function.scalar.UnaryScalarFunction;
import org.elasticsearch.xpack.esql.core.expression.predicate.Negatable;
import org.elasticsearch.xpack.esql.core.querydsl.query.ExistsQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.FromAggregateMetricDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.io.IOException;

public class IsNotNull extends UnaryScalarFunction
    implements
        EvaluatorMapper,
        Negatable<UnaryScalarFunction>,
        TranslationAware,
        Reproducible,
        BlockLoaderExpression {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "IsNotNull",
        IsNotNull::new
    );

    @FunctionInfo(
        description = "Returns `false` if the value is `NULL`, `true` otherwise.",
        note = "If a field is only in some documents it will be `NULL` in the documents that did not contain it.",
        operator = "IS NOT NULL",
        returnType = {
            "double",
            "flattened",
            "integer",
            "long",
            "date_nanos",
            "date_period",
            "datetime",
            "time_duration",
            "unsigned_long",
            "counter_long",
            "counter_integer",
            "counter_double",
            "dense_vector" },
        examples = { @Example(file = "null", tag = "is-not-null") }
    )
    public IsNotNull(
        Source source,
        @Param(
            name = "field",
            description = "Value to check. It can be a single- or multi-valued column or an expression.",
            type = {
                "double",
                "flattened",
                "integer",
                "long",
                "date_nanos",
                "date_period",
                "datetime",
                "time_duration",
                "unsigned_long",
                "counter_long",
                "counter_integer",
                "counter_double",
                "dense_vector", }
        ) Expression field
    ) {
        super(source, field);
    }

    private IsNotNull(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<IsNotNull> info() {
        return NodeInfo.create(this, IsNotNull::new, field());
    }

    @Override
    protected IsNotNull replaceChild(Expression newChild) {
        return new IsNotNull(source(), newChild);
    }

    @Override
    public Object fold(FoldContext ctx) {
        return DataType.isNull(field().dataType()) == false && field().fold(ctx) != null;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new IsNotNullEvaluatorFactory(toEvaluator.apply(field()));

    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    public UnaryScalarFunction negate() {
        return new IsNull(source(), field());
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        if (field() instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField union) {
            // The implicit aggregate_metric_double conversions preserve missing fields as null, so IS NOT NULL can use exists. Not the
            // conversions that are null for a type they don't accept: their rows have the field, but their value is null.
            return union.getUnmappedConversionExpression() == null
                && union.hasAlwaysNullConversions() == false
                && aggregateMetricDoubleImplicitCast(union) ? Translatable.YES : Translatable.NO;
        }
        return IsNull.isTranslatable(field(), pushdownPredicates);
    }

    private static boolean aggregateMetricDoubleImplicitCast(UnionTypeEsField union) {
        for (Expression e : union.getConversionExpressions()) {
            if (e instanceof FromAggregateMetricDouble == false && e instanceof ToDouble == false && e instanceof MvCount == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public Query asQuery(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler) {
        Expression field = field();
        if (field instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField union) {
            return new ExistsQuery(source(), fa.fieldName().string());
        }
        return new ExistsQuery(source(), handler.nameOf(field()));
    }

    /**
     * {@code field IS NOT NULL} can be answered by positioning the field's doc values on each document,
     * without reading the value. The field's mapper decides whether it can load that presence.
     */
    @Override
    public PushedBlockLoaderExpression tryPushToFieldLoading(SearchStats stats) {
        if (field() instanceof FieldAttribute f) {
            return new PushedBlockLoaderExpression(f, BlockLoaderFunctionConfig.Function.IS_NOT_NULL);
        }
        return null;
    }

    record IsNotNullEvaluatorFactory(ExpressionEvaluator.Factory field) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new IsNotNullEvaluator(context, field.get(context));
        }

        @Override
        public String toString() {
            return "IsNotNullEvaluator[field=" + field + ']';
        }
    }

    record IsNotNullEvaluator(DriverContext driverContext, ExpressionEvaluator field) implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(IsNotNullEvaluator.class);

        @Override
        public Block eval(Page page) {
            try (Block fieldBlock = field.eval(page)) {
                if (fieldBlock.asVector() != null) {
                    return driverContext.blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
                }
                try (var builder = driverContext.blockFactory().newBooleanVectorFixedBuilder(page.getPositionCount())) {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        builder.appendBoolean(p, fieldBlock.isNull(p) == false);
                    }
                    return builder.build().asBlock();
                }
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED + field.baseRamBytesUsed();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(field);
        }

        @Override
        public String toString() {
            return "IsNotNullEvaluator[field=" + field + ']';
        }
    }
}
