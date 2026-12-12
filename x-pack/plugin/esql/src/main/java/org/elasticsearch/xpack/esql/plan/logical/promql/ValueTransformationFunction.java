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
import java.util.Objects;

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
    private final boolean enableTsMetaFunctions;

    /**
     * A value transform, which drops the metric name only where the plan uses the label container functions, see
     * {@link PromqlCommand#enableTsMetaFunctions}: analysis resolves {@code enableTsMetaFunctions} once for the whole command.
     */
    public ValueTransformationFunction(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        boolean enableTsMetaFunctions
    ) {
        super(source, child, definition, parameters);
        this.enableTsMetaFunctions = enableTsMetaFunctions;
    }

    public boolean enableTsMetaFunctions() {
        return enableTsMetaFunctions;
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, ValueTransformationFunction::new, child(), definition(), parameters(), enableTsMetaFunctions);
    }

    @Override
    public ValueTransformationFunction replaceChild(LogicalPlan newChild) {
        return new ValueTransformationFunction(source(), newChild, definition(), parameters(), enableTsMetaFunctions);
    }

    @Override
    public List<Attribute> output() {
        return enableTsMetaFunctions ? PromqlLabels.withoutMetricName(child().output()) : child().output();
    }

    @Override
    protected boolean dropsMetricName() {
        return enableTsMetaFunctions;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), enableTsMetaFunctions);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && enableTsMetaFunctions == ((ValueTransformationFunction) obj).enableTsMetaFunctions;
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
