/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Exact, soundness-preserving inversion rule for lossless scalar casts:
 * {@code TO_STRING(int|long)}, {@code TO_LONG(int)}, and {@code TO_DATETIME(long)}.
 */
final class CastFilterInverter implements FilterExpressionInverter.Rule {

    private static final int MAX_DECIMAL_BYTES = 20;

    static final CastFilterInverter INSTANCE = new CastFilterInverter();

    private CastFilterInverter() {}

    @Override
    public StepResult invert(Expression expression, Constraint constraint) {
        return switch (expression) {
            case ToString toString -> invertToString(toString, constraint);
            case ToLong toLong -> invertToLong(toLong, constraint);
            case ToDatetime toDatetime -> invertToDatetime(toDatetime, constraint);
            case null, default -> StepResult.UNSUPPORTED;
        };
    }

    private static StepResult invertToString(ToString toString, Constraint constraint) {
        if (!(constraint instanceof ValueSet vs) || vs.dataType() != DataType.KEYWORD) {
            return StepResult.UNSUPPORTED;
        }
        Expression field = toString.field();
        DataType targetType = field.dataType();
        if (targetType != DataType.INTEGER && targetType != DataType.LONG) {
            return StepResult.UNSUPPORTED;
        }
        List<Literal> narrowed = new ArrayList<>(vs.values().size());
        for (Literal lit : vs.values()) {
            if (!(lit.value() instanceof BytesRef br) || isValidSlice(br) == false) {
                return StepResult.UNSUPPORTED;
            }
            if (br.length == 0 || br.length > MAX_DECIMAL_BYTES || isAscii(br) == false) {
                continue;
            }
            String text = new String(br.bytes, br.offset, br.length, StandardCharsets.US_ASCII);
            try {
                if (targetType == DataType.INTEGER) {
                    int parsed = Integer.parseInt(text);
                    if (EsqlDataTypeConverter.intToString(parsed).equals(br)) {
                        narrowed.add(new Literal(lit.source(), parsed, DataType.INTEGER));
                    }
                } else {
                    long parsed = Long.parseLong(text);
                    if (EsqlDataTypeConverter.longToString(parsed).equals(br)) {
                        narrowed.add(new Literal(lit.source(), parsed, DataType.LONG));
                    }
                }
            } catch (NumberFormatException ignored) {
                // Non-numeric / out-of-range strings cannot match TO_STRING(int|long).
            }
        }
        return narrowed.isEmpty() ? StepResult.EMPTY : StepResult.step(field, new ValueSet(targetType, narrowed));
    }

    private static boolean isValidSlice(BytesRef br) {
        return br.bytes != null && br.offset >= 0 && br.length >= 0 && br.offset <= br.bytes.length - br.length;
    }

    private static boolean isAscii(BytesRef br) {
        int end = br.offset + br.length;
        for (int i = br.offset; i < end; i++) {
            if (br.bytes[i] < 0) {
                return false;
            }
        }
        return true;
    }

    private static StepResult invertToLong(ToLong toLong, Constraint constraint) {
        Expression field = toLong.field();
        if (field.dataType() != DataType.INTEGER || constraint.dataType() != DataType.LONG) {
            return StepResult.UNSUPPORTED;
        }
        return switch (constraint) {
            case ValueSet vs -> {
                List<Literal> narrowed = new ArrayList<>(vs.values().size());
                for (Literal lit : vs.values()) {
                    long v = (Long) lit.value();
                    if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) {
                        narrowed.add(new Literal(lit.source(), (int) v, DataType.INTEGER));
                    }
                }
                yield narrowed.isEmpty() ? StepResult.EMPTY : StepResult.step(field, new ValueSet(DataType.INTEGER, narrowed));
            }
            case RangeBounds rb -> invertToLongRange(field, rb);
        };
    }

    private static StepResult invertToLongRange(Expression field, RangeBounds rb) {
        Bound newLo = null;
        if (rb.lower() != null) {
            long lv = (Long) rb.lower().value().value();
            boolean inc = rb.lower().inclusive();
            if (lv > Integer.MAX_VALUE || (lv == Integer.MAX_VALUE && inc == false)) {
                return StepResult.EMPTY;
            }
            newLo = lv < Integer.MIN_VALUE
                ? new Bound(new Literal(rb.lower().value().source(), Integer.MIN_VALUE, DataType.INTEGER), true)
                : new Bound(new Literal(rb.lower().value().source(), (int) lv, DataType.INTEGER), inc);
        }
        Bound newHi = null;
        if (rb.upper() != null) {
            long hv = (Long) rb.upper().value().value();
            boolean inc = rb.upper().inclusive();
            if (hv < Integer.MIN_VALUE || (hv == Integer.MIN_VALUE && inc == false)) {
                return StepResult.EMPTY;
            }
            newHi = hv > Integer.MAX_VALUE
                ? new Bound(new Literal(rb.upper().value().source(), Integer.MAX_VALUE, DataType.INTEGER), true)
                : new Bound(new Literal(rb.upper().value().source(), (int) hv, DataType.INTEGER), inc);
        }
        if (newLo == null && newHi == null) {
            return StepResult.UNSUPPORTED;
        }
        if (isEmptyIntegralRange(newLo, newHi)) {
            return StepResult.EMPTY;
        }
        return StepResult.step(field, new RangeBounds(DataType.INTEGER, newLo, newHi));
    }

    private static StepResult invertToDatetime(ToDatetime toDatetime, Constraint constraint) {
        Expression field = toDatetime.field();
        if (field.dataType() != DataType.LONG || constraint.dataType() != DataType.DATETIME) {
            return StepResult.UNSUPPORTED;
        }
        return switch (constraint) {
            case ValueSet vs -> {
                List<Literal> converted = new ArrayList<>(vs.values().size());
                for (Literal lit : vs.values()) {
                    converted.add(new Literal(lit.source(), (Long) lit.value(), DataType.LONG));
                }
                yield StepResult.step(field, new ValueSet(DataType.LONG, converted));
            }
            case RangeBounds rb -> {
                Bound newLo = toLongBound(rb.lower());
                Bound newHi = toLongBound(rb.upper());
                if (isEmptyIntegralRange(newLo, newHi)) {
                    yield StepResult.EMPTY;
                }
                yield StepResult.step(field, new RangeBounds(DataType.LONG, newLo, newHi));
            }
        };
    }

    private static boolean isEmptyIntegralRange(@Nullable Bound lo, @Nullable Bound hi) {
        if (lo == null || hi == null) {
            return false;
        }
        long l = ((Number) lo.value().value()).longValue();
        long h = ((Number) hi.value().value()).longValue();
        return l > h
            || (l == h && (lo.inclusive() == false || hi.inclusive() == false))
            || (l < h && lo.inclusive() == false && hi.inclusive() == false && l + 1L == h);
    }

    @Nullable
    private static Bound toLongBound(@Nullable Bound bound) {
        if (bound == null) {
            return null;
        }
        return new Bound(new Literal(bound.value().source(), (Long) bound.value().value(), DataType.LONG), bound.inclusive());
    }
}
