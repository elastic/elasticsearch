/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.promql.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;

import java.util.List;

/**
 * Represents a PromQL function call that performs element-wise transformations on an instant vector.
 * <p>
 * These functions transform each sample in the input instant vector independently, preserving its labels but
 * {@code __name__}, which Prometheus drops. The result is an instant vector with the same cardinality as the input,
 * containing the transformed values. This corresponds to PromQL syntax:
 * <pre>
 * function_name(instant_vector)
 * </pre>
 *
 * Examples:
 * <pre>
 * abs(http_requests_total)
 * ceil(cpu_usage)
 * sqrt(variance)
 * </pre>
 */
public final class ValueTransformationFunction extends PromqlFunctionCall {
    /** A value transform drops the metric name, as Prometheus does. */
    public ValueTransformationFunction(Source source, LogicalPlan child, PromqlFunctionDefinition definition, List<Expression> parameters) {
        super(source, child, definition, parameters);
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, ValueTransformationFunction::new, child(), definition(), parameters());
    }

    @Override
    public ValueTransformationFunction replaceChild(LogicalPlan newChild) {
        return new ValueTransformationFunction(source(), newChild, definition(), parameters());
    }

    @Override
    public List<Attribute> output() {
        return PromqlLabels.withoutMetricName(child().output());
    }

    @Override
    protected boolean dropsMetricName() {
        return true;
    }

    @Override
    public FunctionType functionType() {
        return FunctionType.VALUE_TRANSFORMATION;
    }

    @Override
    public boolean isIdentityTransparent() {
        return true;
    }

    @Override
    public IntermediateResult translate(TranslationContext context) {
        return translateValueFunction(context);
    }
}
