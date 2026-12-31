/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;

import java.util.ArrayList;
import java.util.List;

/**
 * Soundness-preserving inversion rule for positive integral linear scaling ({@code col * K} and {@code K * col})
 * on {@link DataType#INTEGER} and {@link DataType#LONG} with {@code K > 0} (including an {@link DataType#INTEGER}
 * literal factor under a {@link DataType#LONG} product, which {@code EsqlArithmeticOperation} widens to {@code LONG}).
 * <p>
 * In ES|QL, {@code Mul.processInts} ({@code Mul.java:154-157}) and {@code Mul.processLongs} ({@code Mul.java:159-162})
 * use {@link Math#multiplyExact}, and {@code MulIntsEvaluator} / {@code MulLongsEvaluator}
 * ({@code eval} lines 102-106, 117-121) catch {@link ArithmeticException} to register a warning and append {@code null}
 * without wrapping. Therefore, only inputs {@code x} whose mathematical product {@code x * K} stays within the
 * evaluated signed domain can produce a non-null match.
 */
final class LinearScaleFilterInverter implements FilterExpressionInverter.Rule {

    static final LinearScaleFilterInverter INSTANCE = new LinearScaleFilterInverter();

    private LinearScaleFilterInverter() {}

    @Override
    public StepResult invert(Expression expression, Constraint constraint) {
        if (!(expression instanceof Mul mul)) {
            return StepResult.UNSUPPORTED;
        }
        DataType type = mul.dataType();
        if ((type != DataType.INTEGER && type != DataType.LONG) || constraint.dataType() != type) {
            return StepResult.UNSUPPORTED;
        }
        Expression left = mul.left();
        Expression right = mul.right();
        Expression operand;
        Literal kLit;
        if (right instanceof Literal r && !(left instanceof Literal)) {
            operand = left;
            kLit = r;
        } else if (left instanceof Literal l && !(right instanceof Literal)) {
            operand = right;
            kLit = l;
        } else {
            return StepResult.UNSUPPORTED;
        }
        DataType kType = kLit.dataType();
        if (operand.dataType() != type || (kType != type && (type == DataType.LONG && kType == DataType.INTEGER) == false)) {
            return StepResult.UNSUPPORTED;
        }
        Object rawK = kLit.value();
        if ((kType == DataType.INTEGER ? rawK instanceof Integer : rawK instanceof Long) == false) {
            return StepResult.UNSUPPORTED;
        }
        long k = ((Number) rawK).longValue();
        if (k <= 0L) {
            return StepResult.UNSUPPORTED;
        }
        return switch (constraint) {
            case ValueSet vs -> invertValueSet(operand, type, k, vs);
            case RangeBounds rb -> invertRangeBounds(operand, type, k, rb);
        };
    }

    private static StepResult invertValueSet(Expression operand, DataType type, long k, ValueSet vs) {
        List<Literal> narrowed = new ArrayList<>(vs.values().size());
        for (Literal lit : vs.values()) {
            long target = ((Number) lit.value()).longValue();
            if (target % k == 0L) {
                narrowed.add(literal(lit.source(), type, target / k));
            }
        }
        return narrowed.isEmpty() ? StepResult.EMPTY : StepResult.step(operand, new ValueSet(type, narrowed));
    }

    private static StepResult invertRangeBounds(Expression operand, DataType type, long k, RangeBounds rb) {
        long tMin = type == DataType.INTEGER ? Integer.MIN_VALUE : Long.MIN_VALUE;
        long tMax = type == DataType.INTEGER ? Integer.MAX_VALUE : Long.MAX_VALUE;
        long xMinValid = Math.ceilDiv(tMin, k);
        long xMaxValid = Math.floorDiv(tMax, k);

        Bound newLo = null;
        long minAllowed = xMinValid;
        if (rb.lower() != null) {
            long lv = ((Number) rb.lower().value().value()).longValue();
            long loVal = Math.ceilDiv(lv, k);
            boolean loInc = lv % k != 0L || rb.lower().inclusive();
            if (loInc == false && loVal >= xMaxValid) {
                return StepResult.EMPTY;
            }
            minAllowed = loInc ? loVal : loVal + 1L;
            newLo = new Bound(literal(rb.lower().value().source(), type, loVal), loInc);
        }

        Bound newHi = null;
        long maxAllowed = xMaxValid;
        if (rb.upper() != null) {
            long hv = ((Number) rb.upper().value().value()).longValue();
            long hiVal = Math.floorDiv(hv, k);
            boolean hiInc = hv % k != 0L || rb.upper().inclusive();
            if (hiInc == false && hiVal <= xMinValid) {
                return StepResult.EMPTY;
            }
            maxAllowed = hiInc ? hiVal : hiVal - 1L;
            newHi = new Bound(literal(rb.upper().value().source(), type, hiVal), hiInc);
        }

        return minAllowed > maxAllowed ? StepResult.EMPTY : StepResult.step(operand, new RangeBounds(type, newLo, newHi));
    }

    private static Literal literal(Source source, DataType type, long value) {
        if (type == DataType.INTEGER) {
            return new Literal(source, (int) value, DataType.INTEGER);
        }
        return new Literal(source, value, DataType.LONG);
    }
}
