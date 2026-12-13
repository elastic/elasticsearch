/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.xpack.esql.core.capabilities.Resolvables;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Floor;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.promql.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.promql.function.HashOffset;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlBuiltinFunctionDefinitions;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry.PromqlContext;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate.Grouping;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate.Grouping.WITHOUT;

/**
 * Across-series reduction such as {@code topk}.
 * <p>
 * Like {@link AcrossSeriesAggregate}, it partitions the input series, but unlike it,
 * doesn't aggregate them or change series identity - labels stay as-is, with reduction
 * applied per partition. Partitions never appear in the output.
 */
public final class AcrossSeriesReduction extends PromqlFunctionCall {

    private final Grouping grouping;
    private final List<Attribute> groupings;

    public AcrossSeriesReduction(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        Grouping grouping,
        List<Attribute> groupings
    ) {
        super(source, child, definition, parameters);
        this.grouping = grouping;
        this.groupings = groupings;
    }

    public Grouping grouping() {
        return grouping;
    }

    public List<Attribute> groupings() {
        return groupings;
    }

    @Override
    public boolean expressionsResolved() {
        return Resolvables.resolved(groupings) && super.expressionsResolved();
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, AcrossSeriesReduction::new, child(), definition(), parameters(), grouping(), groupings());
    }

    @Override
    public AcrossSeriesReduction replaceChild(LogicalPlan newChild) {
        return new AcrossSeriesReduction(source(), newChild, definition(), parameters(), grouping(), groupings());
    }

    @Override
    public List<Attribute> output() {
        return child().output();
    }

    @Override
    public boolean equals(Object o) {
        if (super.equals(o)) {
            AcrossSeriesReduction that = (AcrossSeriesReduction) o;
            return grouping == that.grouping && Objects.equals(groupings, that.groupings);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), grouping, groupings);
    }

    @Override
    public FunctionType functionType() {
        return FunctionType.ACROSS_SERIES_REDUCTION;
    }

    @Override
    public boolean isIdentityTransparent() {
        // Partitions series and reduces per partition: a relabel below it feeds this partition boundary.
        return false;
    }

    /**
     * Translates an {@link AcrossSeriesReduction} ({@code topk}/{@code bottomk}/{@code limitk}/{@code limit_ratio}):
     * collapses the child to one row per series, then keeps rows within each step and partition: ranked by value
     * for the order-statistic functions, or an approximate ratio for {@code limit_ratio}.
     * A {@code by} clause only partitions the reduction; it does not change the output schema.
     */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        boolean isLimitRatio = definition() == PromqlBuiltinFunctionDefinitions.LIMIT_RATIO;
        IntermediateResult child = context.translate(child());
        if (child.kind().constant) {
            if (isLimitRatio) {
                // A constant vector's empty label set is a valid identity: sample it directly, without an aggregation.
                return child.with(emitLimitRatioFilter(child, child.plan()), child.container(), child.value());
            }
            return child;
        }
        // Ranking happens per series, so the child collapses to series grain whatever the enclosing translation regroups by.
        IntermediateResult table = child.kind().afterInitialAggregation
            ? context.regroup(child, child.container(), child.value())
            : context.collapse(child, child.container(), child.value());
        if (isLimitRatio) {
            // limit_ratio is membership-neutral: its sampling key is solely the series' identity, whatever partitions it lists.
            return table.with(emitLimitRatioFilter(table, table.plan()), table.container(), table.value());
        }
        // The partition: the labels by lists of the series' container, or every label but the ones without lists.
        List<String> listed = TranslationContext.mapFinite(groupings());
        var promqlCtx = new PromqlContext(context.time(), AggregateFunction.NO_WINDOW, table.step(), context.configuration());
        var order = (Order) buildEsqlFunction(table.value(), promqlCtx);
        // Prometheus converts k with an integer cast: `topk(1.5, v)` keeps one series, and a k below one keeps none.
        Expression k = new ToInteger(source(), new Floor(source(), parameters().getFirst()));
        List<Order> orders = order != null ? List.of(order) : List.of();
        if (grouping() != WITHOUT && listed.isEmpty()) {
            return table.with(new TopNBy(source(), table.plan(), orders, k, List.of(table.step())), table.container(), table.value());
        }
        Expression partition = grouping() == WITHOUT
            ? context.without(context.timeSeriesMetadata(table), context.withoutLabels(listed))
            : context.keep(table.container(), listed);
        Alias key = new Alias(source(), TranslationContext.SIGNATURE, partition);
        LogicalPlan ranked = new TopNBy(
            source(),
            new Eval(source(), table.plan(), List.of(key)),
            orders,
            k,
            List.of(table.step(), key.toAttribute())
        );
        // the partition leaves with the ranking: the table keeps its one label container
        return table.with(new Project(source(), ranked, table.plan().output()), table.container(), table.value());
    }

    /**
     * Keeps an approximate {@code ratio} of the rows of {@code table} with a plain {@link Filter} over the internal
     * {@link HashOffset} sampling offset, so no sort order is built and no dedicated plan node or execution operator is needed.
     * The sampling key is membership-neutral: solely the series' label container, the same at every step. With no container
     * every row shares one identity, so a single-series result is kept or dropped deterministically. The filter sits above the
     * aggregation producing its key, which the optimizer cannot push past.
     */
    private LogicalPlan emitLimitRatioFilter(IntermediateResult table, LogicalPlan plan) {
        List<Expression> keys = table.container() == null ? List.of() : List.of(table.container());
        // Validated at analysis (ResolvePromqlFunctions): a foldable numeric non-NaN literal.
        double ratio = ((Number) parameters().getFirst().fold(FoldContext.small())).doubleValue();
        Source source = source();
        if (Double.isNaN(ratio) || ratio == 0.0) {
            // No offset falls below zero (and NaN comparisons are always false): keep nothing.
            return new Filter(source, plan, Literal.FALSE);
        }
        if (ratio >= 1.0 || ratio <= -1.0) {
            // Every offset falls below ratios at or above one, and at or above the non-positive
            // complement threshold of ratios at or below minus one: keep everything.
            return plan;
        }
        Expression offset = new HashOffset(source, keys);
        if (ratio > 0) {
            return new Filter(source, plan, new LessThan(source, offset, new Literal(source, ratio, DataType.DOUBLE)));
        }
        return new Filter(source, plan, new GreaterThanOrEqual(source, offset, new Literal(source, 1.0 + ratio, DataType.DOUBLE)));
    }
}
