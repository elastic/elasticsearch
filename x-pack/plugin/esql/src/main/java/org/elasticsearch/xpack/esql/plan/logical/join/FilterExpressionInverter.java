/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Soundness-preserving inversion SPI for deriving source pruning constraints over computed {@code SemiJoin} keys.
 * <p>
 * Rules unwrap one expression layer at a time via {@link ValueSet} or {@link RangeBounds}. Every step must select an
 * actual operand (child) of the current expression and pass canonical scalar payload validation.
 */
public final class FilterExpressionInverter {

    private static final Set<DataType> ALLOWED_VALUE_TYPES = Set.of(
        DataType.BOOLEAN,
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.KEYWORD,
        DataType.TEXT,
        DataType.IP
    );

    private static final FilterExpressionInverter PRODUCTION = new FilterExpressionInverter(
        List.of(DateTruncFilterInverter.INSTANCE, CastFilterInverter.INSTANCE, LinearScaleFilterInverter.INSTANCE)
    );

    private final List<Rule> rules;

    private FilterExpressionInverter(List<Rule> rules) {
        this.rules = List.copyOf(rules);
    }

    /** Returns the production inverter registry. */
    public static FilterExpressionInverter production() {
        return PRODUCTION;
    }

    /** Creates an inverter backed by the given ordered rules. */
    public static FilterExpressionInverter of(Rule... rules) {
        return new FilterExpressionInverter(List.of(rules));
    }

    /** Typed constraint carried between inversion steps and materialized at the leaf. */
    public sealed interface Constraint permits ValueSet, RangeBounds {
        DataType dataType();
    }

    /** Non-empty discrete set of non-null canonical scalar candidate literals. */
    public record ValueSet(DataType dataType, List<Literal> values) implements Constraint {
        public ValueSet {
            Objects.requireNonNull(dataType, "dataType must not be null");
            values = List.copyOf(Objects.requireNonNull(values, "values must not be null"));
        }
    }

    /** One side of a contiguous interval bound. */
    public record Bound(Literal value, boolean inclusive) {
        public Bound {
            Objects.requireNonNull(value, "bound literal must not be null");
        }
    }

    /** Contiguous lower/upper interval bounds in {@code dataType} units (at least one bound present). */
    public record RangeBounds(DataType dataType, @Nullable Bound lower, @Nullable Bound upper) implements Constraint {
        public RangeBounds {
            Objects.requireNonNull(dataType, "dataType must not be null");
        }

        public static RangeBounds between(DataType dataType, Literal lower, boolean lowerInclusive, Literal upper, boolean upperInclusive) {
            return new RangeBounds(dataType, new Bound(lower, lowerInclusive), new Bound(upper, upperInclusive));
        }
    }

    /** Single-step inversion rule for one expression node. */
    @FunctionalInterface
    public interface Rule {
        StepResult invert(Expression expression, Constraint constraint);
    }

    /** Result of attempting a single rule step on a non-attribute expression. */
    public sealed interface StepResult permits StepResult.Step, StepResult.Empty, StepResult.Unsupported {
        StepResult EMPTY = new Empty();
        StepResult UNSUPPORTED = new Unsupported();

        record Step(Expression nextExpression, Constraint nextConstraint) implements StepResult {}

        record Empty() implements StepResult {}

        record Unsupported() implements StepResult {}

        static StepResult step(Expression nextExpression, Constraint nextConstraint) {
            return new Step(nextExpression, nextConstraint);
        }
    }

    /** Whole-expression inversion outcome. */
    public sealed interface InversionOutcome permits InversionOutcome.Sound, InversionOutcome.Empty, InversionOutcome.Unsupported {
        InversionOutcome EMPTY = new Empty();
        InversionOutcome UNSUPPORTED = new Unsupported();

        record Sound(Attribute attribute, Constraint constraint) implements InversionOutcome {}

        record Empty() implements InversionOutcome {}

        record Unsupported() implements InversionOutcome {}
    }

    public static boolean isSupportedValueType(DataType dataType) {
        return dataType != null && ALLOWED_VALUE_TYPES.contains(dataType);
    }

    public static boolean isSupportedRangeType(DataType dataType) {
        return isSupportedValueType(dataType) && dataType != DataType.BOOLEAN;
    }

    /** Validates and builds a {@link ValueSet}, returning empty if types or payloads violate the strict grammar. */
    public static Optional<Constraint> valueSet(DataType dataType, List<Literal> values) {
        return isSupportedValueType(dataType) && areValidLiterals(values, dataType)
            ? Optional.of(new ValueSet(dataType, values))
            : Optional.empty();
    }

    /** Validates and builds a {@link RangeBounds}, returning empty if types or payloads violate the strict grammar. */
    public static Optional<Constraint> rangeBounds(DataType dataType, @Nullable Bound lower, @Nullable Bound upper) {
        return isSupportedRangeType(dataType)
            && (lower != null || upper != null)
            && isValidBound(lower, dataType)
            && isValidBound(upper, dataType) ? Optional.of(new RangeBounds(dataType, lower, upper)) : Optional.empty();
    }

    public static boolean isValidConstraint(Constraint constraint) {
        return switch (constraint) {
            case ValueSet(DataType dt, List<Literal> vals) -> isSupportedValueType(dt) && areValidLiterals(vals, dt);
            case RangeBounds(DataType dt, Bound lo, Bound hi) -> isSupportedRangeType(dt)
                && (lo != null || hi != null)
                && isValidBound(lo, dt)
                && isValidBound(hi, dt);
            case null -> false;
        };
    }

    private static boolean areValidLiterals(List<Literal> values, DataType expectedType) {
        if (values == null || values.isEmpty()) {
            return false;
        }
        for (Literal lit : values) {
            if (isValidLiteral(lit, expectedType) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean isValidBound(@Nullable Bound bound, DataType expectedType) {
        return bound == null || isValidLiteral(bound.value(), expectedType);
    }

    private static boolean isValidLiteral(Literal literal, DataType expectedType) {
        if (literal == null || literal.dataType() != expectedType) {
            return false;
        }
        Object v = literal.value();
        return switch (expectedType) {
            case BOOLEAN -> v instanceof Boolean;
            case INTEGER -> v instanceof Integer;
            case LONG, UNSIGNED_LONG, DATETIME -> v instanceof Long;
            case DATE_NANOS -> v instanceof Long l && l >= 0L && l <= DateUtils.MAX_NANOSECOND;
            case KEYWORD, TEXT -> v instanceof BytesRef;
            case IP -> v instanceof BytesRef br && br.length == 16;
            default -> false;
        };
    }

    /**
     * Unwraps {@code expression} under {@code constraint} down to a bare {@link Attribute}.
     * Fails closed with {@link InversionOutcome.Unsupported} if types, payloads, or operand selection are invalid.
     */
    public InversionOutcome invert(Expression expression, Constraint constraint) {
        if (expression == null || isValidConstraint(constraint) == false || expression.dataType() != constraint.dataType()) {
            return InversionOutcome.UNSUPPORTED;
        }
        Expression currentExpr = expression;
        Constraint currentConstraint = constraint;

        while (true) {
            if (currentExpr instanceof Attribute attr) {
                return new InversionOutcome.Sound(attr, currentConstraint);
            }
            StepResult matched = StepResult.UNSUPPORTED;
            for (Rule rule : rules) {
                StepResult candidate = rule.invert(currentExpr, currentConstraint);
                if (candidate instanceof StepResult.Empty) {
                    return InversionOutcome.EMPTY;
                }
                if (candidate instanceof StepResult.Step) {
                    matched = candidate;
                    break;
                }
            }
            if (matched instanceof StepResult.Step(Expression nextExpr, Constraint nextConstraint)
                && isDirectChild(currentExpr, nextExpr)
                && isValidConstraint(nextConstraint)
                && nextExpr.dataType() == nextConstraint.dataType()) {
                currentExpr = nextExpr;
                currentConstraint = nextConstraint;
            } else {
                return InversionOutcome.UNSUPPORTED;
            }
        }
    }

    private static boolean isDirectChild(Expression parent, Expression candidate) {
        if (candidate == null) {
            return false;
        }
        for (Expression child : parent.children()) {
            if (child == candidate) {
                return true;
            }
        }
        return false;
    }

    /** Materializes {@code constraint} over {@code leafAttribute} as a validated terminal condition, or empty if invalid. */
    public static Optional<Expression> materializeTerminal(Source source, Attribute leafAttribute, Constraint constraint) {
        if (source == null || leafAttribute == null || isValidConstraint(constraint) == false) {
            return Optional.empty();
        }
        if (leafAttribute.dataType() != constraint.dataType()) {
            return Optional.empty();
        }
        return Optional.of(switch (constraint) {
            case ValueSet vs -> new In(source, leafAttribute, List.copyOf(vs.values()));
            case RangeBounds rb -> materializeRange(source, leafAttribute, rb);
        });
    }

    private static Expression materializeRange(Source source, Attribute leafAttribute, RangeBounds bounds) {
        Expression lowerExpr = bounds.lower() == null
            ? null
            : (bounds.lower().inclusive()
                ? new GreaterThanOrEqual(source, leafAttribute, bounds.lower().value())
                : new GreaterThan(source, leafAttribute, bounds.lower().value()));
        Expression upperExpr = bounds.upper() == null
            ? null
            : (bounds.upper().inclusive()
                ? new LessThanOrEqual(source, leafAttribute, bounds.upper().value())
                : new LessThan(source, leafAttribute, bounds.upper().value()));
        if (lowerExpr != null && upperExpr != null) {
            return new And(source, lowerExpr, upperExpr);
        }
        return lowerExpr != null ? lowerExpr : upperExpr;
    }
}
