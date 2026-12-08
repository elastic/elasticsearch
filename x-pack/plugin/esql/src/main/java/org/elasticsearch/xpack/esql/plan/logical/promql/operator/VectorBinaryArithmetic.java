/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql.operator;

import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Pow;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mod;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;

public final class VectorBinaryArithmetic extends VectorBinaryOperator {

    public enum ArithmeticOp implements BinaryOp {
        ADD,
        SUB,
        MUL,
        DIV,
        MOD,
        POW;

        @Override
        public ScalarFunctionFactory asFunction() {
            return switch (this) {
                // allowNonFinite=true: PromQL arithmetic follows IEEE-754, surfacing NaN/±Inf (e.g. metric * Inf,
                // metric / 0) and keeping the series instead of dropping it the way ES|QL's finite-only arithmetic does.
                case ADD -> (s, l, r, c) -> new Add(s, l, r, c, true);
                case SUB -> (s, l, r, c) -> new Sub(s, l, r, c, true);
                case MUL -> (s, l, r, c) -> new Mul(s, l, r, true);
                case DIV -> (s, l, r, c) -> new Div(s, l, r, null, true);
                case MOD -> (s, l, r, c) -> new Mod(s, l, r, true);
                case POW -> (s, l, r, c) -> new Pow(s, l, r, true);
            };
        }
    }

    private final ArithmeticOp op;

    public VectorBinaryArithmetic(Source source, LogicalPlan left, LogicalPlan right, VectorMatch match, ArithmeticOp op) {
        this(source, left, right, match, PromqlCommand.TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG.isEnabled(), op);
    }

    public VectorBinaryArithmetic(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        VectorMatch match,
        boolean enableTsMetaFunctions,
        ArithmeticOp op
    ) {
        super(source, left, right, match, true, enableTsMetaFunctions, op);
        this.op = op;
    }

    public ArithmeticOp op() {
        return op;
    }

    @Override
    public VectorBinaryOperator replaceChildren(LogicalPlan newLeft, LogicalPlan newRight) {
        return new VectorBinaryArithmetic(source(), newLeft, newRight, match(), enableTsMetaFunctions(), op());
    }

    @Override
    public VectorBinaryArithmetic withEnableTsMetaFunctions(boolean enableTsMetaFunctions) {
        return new VectorBinaryArithmetic(source(), left(), right(), match(), enableTsMetaFunctions, op());
    }

    @Override
    protected NodeInfo<VectorBinaryArithmetic> info() {
        return NodeInfo.create(this, VectorBinaryArithmetic::new, left(), right(), match(), enableTsMetaFunctions(), op());
    }
}
