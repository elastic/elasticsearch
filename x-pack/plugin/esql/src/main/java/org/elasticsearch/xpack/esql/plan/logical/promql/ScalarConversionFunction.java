/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Scalar;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.promql.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;

import java.util.List;

/**
 * Represents the {@code scalar(v instant-vector)} PromQL function call that converts a vector to a scalar.
 */
public final class ScalarConversionFunction extends PromqlFunctionCall {

    public ScalarConversionFunction(Source source, LogicalPlan child, PromqlFunctionDefinition definition, List<Expression> parameters) {
        super(source, child, definition, parameters);
    }

    @Override
    public FunctionType functionType() {
        return FunctionType.SCALAR_CONVERSION;
    }

    @Override
    public boolean isIdentityTransparent() {
        return true;
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, ScalarConversionFunction::new, child(), definition(), parameters());
    }

    @Override
    public ScalarConversionFunction replaceChild(LogicalPlan newChild) {
        return new ScalarConversionFunction(source(), newChild, definition(), parameters());
    }

    @Override
    public List<Attribute> output() {
        return List.of();
    }

    /**
     * scalar(): collapse to one value per step, e.g. scalar(sum by (cluster) (metric)).
     * <p>
     * A child that reads nothing but the step, as {@code vector(5)} or {@code vector(time())}, has one element at every
     * step whatever the source holds, so its value is the scalar, an expression like {@code time()}. Collapsing it would
     * read the source instead, one row per document. Where it has no element the scalar is {@code NaN}, as in Prometheus.
     */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        // The result has no labels, so the child's label set is irrelevant: it exposes none.
        // A vector that reads nothing but the step, such as vector(time()), is one series at every step: its element is the
        // scalar, an expression of the step like time(). Collapsing it would read a row per document of the index instead.
        IntermediateResult child = context.inline(context.withRequired(TranslationSchema.EMPTY).translate(child()));
        if (child.kind() == Kind.EMPTY) {
            // A vector without elements, as a selector over no index has, is NaN at every step.
            IntermediateResult nan = context.everyStep(new Literal(source(), Double.NaN, DataType.DOUBLE));
            if (nan != null) {
                return nan;
            }
        }
        if (readsOnlyTheStep(child)) {
            Literal nan = new Literal(source(), Double.NaN, DataType.DOUBLE);
            Expression value = new Coalesce(source(), new ToDouble(source(), child.value()), List.of(nan));
            // A constant child keeps its kind: its relation has a row per step, which an aggregate must not sum.
            return child.with(child.plan(), TranslationSchema.EMPTY, value);
        }
        var scalarExpr = new Scalar(source(), child.value());
        return child.kind().afterInitialAggregation
            ? context.regroup(child, TranslationSchema.EMPTY, false, scalarExpr)
            : context.collapse(child, TranslationSchema.EMPTY, scalarExpr);
    }

    /**
     * Whether the child's value is a constant or an expression of its step, not yet aggregated into a column of its own: the
     * step of the source, or of the step list a constant vector is inlined onto.
     */
    private static boolean readsOnlyTheStep(IntermediateResult child) {
        return TranslationContext.readsOnlyStep(child.value(), child.step());
    }
}
