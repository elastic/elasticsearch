/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.AnalyzerRules.ParameterizedAnalyzerRule;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.AnyParam;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.FromAggregateMetricDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BinaryLogic;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.List;

/**
 * Replaces with {@code true} the conditions that compare with a parameter that stands for "Any" (see {@link AnyParam}), so
 * that a filter that is "Any" matches everything, even the documents where the field is missing.
 * <p>
 * The supported conditions are {@code X == M}, {@code X IN (..., M, ...)}, {@code MV_CONTAINS} and {@code MV_INTERSECTS} with
 * {@code M} as an argument, and {@code M IS NULL}, where {@code M} is the marker and {@code X} any expression. The condition
 * is only replaced where it is a filter: the condition of a {@code WHERE}, or one of the conditions combined in it with
 * {@code AND} and {@code OR}. Anywhere else, like the value of an {@code EVAL}, a grouping, the filter of an aggregate or an
 * argument of a function, what is around the condition can turn "matches everything" into "matches nothing", so the marker
 * stays and the {@code Verifier} reports it. So does a condition under a {@code NOT} (or a {@code !=}), with a reason that says so.
 * <p>
 * The condition waits until its other operands are resolved, so that their own errors, like an unknown column, are the ones
 * reported. Then it is type checked as if the marker were {@code null}, which every supported condition accepts in place of a
 * value of any type, except for the values of an {@code IN}, that are also checked with each other: they have to be of
 * compatible types whatever the value is.
 * <p>
 * An {@code aggregate_metric_double} operand of a comparison is checked by its default metric, as the analyzer would compare it.
 * <p>
 * A condition that doesn't type check keeps its marker, as the rules that cast the operands (the implicit casting of the values
 * of an {@code IN}, for example) can still make it valid, and they may need more than a pass of the analyzer. The marker has
 * to be replaced only by what a condition with any value of the parameter would be. {@link #lastResort()} is the rule that runs
 * when the others are done: it keeps the conditions that still don't type check with the {@code null}, so that the error is
 * the one the condition would have for any value of the parameter.
 * <p>
 * Checks that the {@code Verifier} makes on the other operands (an aggregate function in a {@code WHERE}, for example) don't
 * see the condition once it is {@code true}: a query can be valid because a parameter is "Any" and not otherwise.
 */
public class ReplaceAnyParams extends ParameterizedAnalyzerRule<LogicalPlan, AnalyzerContext> {

    static final String UNDER_NOT = "under a NOT or a !=, as it would match nothing instead of everything";

    /** Whether the conditions that don't type check are kept with a {@code null} instead of waiting for the casting rules. */
    private final boolean last;

    public ReplaceAnyParams() {
        this(false);
    }

    private ReplaceAnyParams(boolean last) {
        this.last = last;
    }

    /**
     * The rule for when the analysis of the query is resolved: the conditions that still don't type check are kept with a
     * {@code null} in place of the marker, so that the {@code Verifier} reports the type error.
     */
    public static ReplaceAnyParams lastResort() {
        return new ReplaceAnyParams(true);
    }

    @Override
    protected LogicalPlan rule(LogicalPlan plan, AnalyzerContext context) {
        return plan.transformUp(Filter.class, filter -> {
            Expression condition = inFilter(filter.condition(), false, context.configuration());
            return condition == filter.condition() ? filter : filter.with(condition);
        });
    }

    /**
     * Replaces the supported conditions that are the filter, or are combined with it by an {@code AND} or an {@code OR}, and
     * marks the ones under a {@code NOT}. It doesn't look any deeper: a condition that is the operand of anything else, like a
     * function, a comparison or the value of an {@code EVAL}, may be turned into {@code false} by what is around it, so its
     * marker stays and is reported.
     */
    private Expression inFilter(Expression e, boolean underNot, Configuration configuration) {
        if (e instanceof Not || e instanceof BinaryLogic) {
            boolean childUnderNot = underNot || e instanceof Not;
            List<Expression> children = new ArrayList<>(e.children().size());
            boolean changed = false;
            for (Expression child : e.children()) {
                Expression newChild = inFilter(child, childUnderNot, configuration);
                changed |= newChild != child;
                children.add(newChild);
            }
            return changed ? e.replaceChildren(children) : e;
        }
        if (isSupportedCondition(e) == false) {
            return e;
        }
        return underNot ? reasonUnderNot(e) : replace(e, configuration);
    }

    /**
     * Whether the expression is one of the conditions that are replaced when a parameter in it is "Any", whatever is above it
     * and whatever its other operands are.
     */
    public static boolean isSupportedCondition(Expression e) {
        boolean shape = e instanceof Equals
            || e instanceof In
            || e instanceof MvContains
            || e instanceof MvIntersects
            || e instanceof IsNull;
        return shape && e.children().stream().anyMatch(AnyParam.class::isInstance);
    }

    /** Marks the "Any" parameters of a supported condition that is under a {@code NOT}, so that they aren't replaced. */
    private static Expression reasonUnderNot(Expression condition) {
        boolean changed = false;
        List<Expression> children = new ArrayList<>(condition.children().size());
        for (Expression child : condition.children()) {
            if (child instanceof AnyParam any && any.reason() == null) {
                children.add(any.withReason(UNDER_NOT));
                changed = true;
            } else {
                children.add(child);
            }
        }
        return changed ? condition.replaceChildren(children) : condition;
    }

    private Expression replace(Expression e, Configuration configuration) {
        if (isSupportedCondition(e) == false) {
            return e;
        }
        List<Expression> children = new ArrayList<>(e.children().size());
        for (Expression child : e.children()) {
            if (child instanceof AnyParam any) {
                if (any.reason() != null) {
                    return e;
                }
                children.add(Literal.NULL);
            } else if (child.resolved()) {
                children.add(e instanceof EsqlBinaryComparison ? withDefaultMetric(child) : child);
            } else {
                return e;
            }
        }
        Expression failing = failingTypeCheck(e, e.replaceChildren(children), configuration);
        if (failing == null) {
            return new Literal(e.source(), Boolean.TRUE, DataType.BOOLEAN);
        }
        return last ? failing : e;
    }

    /**
     * The operand of a comparison as the comparison will have it: an {@code aggregate_metric_double} is compared by its default
     * metric, but the analyzer converts it only when both operands of the comparison are resolved, which the marker prevents.
     */
    private static Expression withDefaultMetric(Expression operand) {
        if (operand.dataType() != DataType.AGGREGATE_METRIC_DOUBLE) {
            return operand;
        }
        return FromAggregateMetricDouble.withMetric(operand.source(), operand, AggregateMetricDoubleBlockBuilder.Metric.DEFAULT);
    }

    /**
     * The expression that has the type error the condition would have for any value of the parameter, or {@code null} if it has none.
     *
     * @param withNull the condition with a {@code null} in place of the markers
     */
    private static Expression failingTypeCheck(Expression condition, Expression withNull, Configuration configuration) {
        if (withNull.typeResolved().unresolved()) {
            return withNull;
        }
        if (condition instanceof In in && in.value() instanceof AnyParam) {
            return failingValues(in, ((In) withNull).list(), configuration);
        }
        return null;
    }

    /**
     * A null value is compatible with a list of any types, but a value of any type is not: the values of the list are checked, as
     * the analysis would for a value of the type that the values that are not a string literal ask for, which is the type of the first
     * of them. The string literals are cast to it first, as the analysis does, as a literal that is a date or an IP is valid for a
     * value of that type, and one that can't be cast is an error for any value of that type.
     * <p>
     * The whole list is checked, as it is written, so that the error names the position of the value in it.
     *
     * @return the error that the values would have, or {@code null} if they have none
     */
    private static Expression failingValues(In in, List<Expression> values, Configuration configuration) {
        DataType type = null;
        for (Expression value : values) {
            if (value.dataType() != DataType.NULL && isStringLiteral(value) == false) {
                type = value.dataType();
                break;
            }
        }
        if (type == null) {
            // only string literals and nulls: a value of the type of the strings is valid for them, and so it is for any other that
            // they can be cast to, or else the error is the one of the cast, which only happens when they are used with a value
            return null;
        }
        Expression cast = Analyzer.castInValues(new In(in.source(), new Literal(in.source(), null, type), values), configuration);
        if (cast instanceof In casted) {
            for (Expression value : casted.list()) {
                if (value.resolved() == false) {
                    return value;
                }
            }
            if (casted.typeResolved().unresolved()) {
                return casted;
            }
        }
        return null;
    }

    /** Whether the value is one of those that the implicit casting of the analysis casts to the type of the value of an {@code IN}. */
    private static boolean isStringLiteral(Expression value) {
        return value.dataType() == DataType.KEYWORD && value.foldable();
    }
}
