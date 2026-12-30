/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql.operator;

import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;

import java.util.Objects;

public final class VectorBinaryComparison extends VectorBinaryOperator {

    public enum ComparisonOp implements BinaryOp {
        EQ,
        NEQ,
        GT,
        GTE,
        LT,
        LTE;

        @Override
        public String toString() {
            return switch (this) {
                case EQ -> "==";
                case NEQ -> "!=";
                case GT -> ">";
                case GTE -> ">=";
                case LT -> "<";
                case LTE -> "<=";
            };
        }

        @Override
        public ScalarFunctionFactory asFunction() {
            return switch (this) {
                case EQ -> (s, l, r, c) -> new Equals(s, l, r);
                case NEQ -> (s, l, r, c) -> new NotEquals(s, l, r);
                case GT -> (s, l, r, c) -> new GreaterThan(s, l, r);
                case GTE -> (s, l, r, c) -> new GreaterThanOrEqual(s, l, r);
                case LT -> (s, l, r, c) -> new LessThan(s, l, r);
                case LTE -> (s, l, r, c) -> new LessThanOrEqual(s, l, r);
            };
        }
    }

    private final ComparisonOp op;
    private final boolean boolMode;

    public VectorBinaryComparison(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        VectorMatch match,
        boolean boolMode,
        ComparisonOp op
    ) {
        this(source, left, right, match, boolMode, PromqlCommand.TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG.isEnabled(), op);
    }

    public VectorBinaryComparison(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        VectorMatch match,
        boolean boolMode,
        boolean enableTsMetaFunctions,
        ComparisonOp op
    ) {
        // A filter comparison keeps the left series as they are; with bool the result is a number and drops the metric name.
        super(source, left, right, match, enableTsMetaFunctions ? boolMode : boolMode == false, enableTsMetaFunctions, op);
        this.op = op;
        this.boolMode = boolMode;
    }

    public ComparisonOp op() {
        return op;
    }

    public boolean boolMode() {
        return boolMode;
    }

    @Override
    public boolean filterMode() {
        return boolMode == false;
    }

    @Override
    public VectorBinaryOperator replaceChildren(LogicalPlan newLeft, LogicalPlan newRight) {
        return new VectorBinaryComparison(source(), newLeft, newRight, match(), boolMode, enableTsMetaFunctions(), op());
    }

    @Override
    public VectorBinaryComparison withEnableTsMetaFunctions(boolean enableTsMetaFunctions) {
        return new VectorBinaryComparison(source(), left(), right(), match(), boolMode, enableTsMetaFunctions, op());
    }

    @Override
    protected NodeInfo<VectorBinaryComparison> info() {
        return NodeInfo.create(this, VectorBinaryComparison::new, left(), right(), match(), boolMode(), enableTsMetaFunctions(), op());
    }

    @Override
    public boolean equals(Object o) {
        if (super.equals(o)) {
            VectorBinaryComparison that = (VectorBinaryComparison) o;
            return boolMode == that.boolMode;
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), boolMode);
    }
}
