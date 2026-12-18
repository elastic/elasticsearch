/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.util.ArrayList;
import java.util.List;

/**
 * Removes a dataset's {@code NESTED_EXPAND} that only repeats rows for an aggregate that cannot tell. For example
 * {@code NESTED_EXPAND items | STATS MIN(id), MAX(id) BY name} becomes {@code STATS MIN(id), MAX(id) BY name}, which the
 * statistics paths can then answer.
 * <p>
 * Each file row gives at least one row, as one whose list is null or empty keeps one row with null child columns. So when nothing
 * reads a child column, the expansion repeats parent rows and changes nothing else. {@code MIN}, {@code MAX},
 * {@code COUNT_DISTINCT} and {@code VALUES} depend only on the set of values in each group, and the grouping keys of a
 * parent row are the same on each of its copies.
 * <p>
 * Only a plain {@link Aggregate}, grouped by columns, with only those functions; between it and the expansion only
 * {@code WHERE}, {@code EVAL} and projections, and none of them reads a child column.
 * An index's expansion is left alone, so plans over an index do not change.
 */
public final class PruneNestedExpandUnderSetAggregate extends OptimizerRules.OptimizerRule<Aggregate> {
    @Override
    protected LogicalPlan rule(Aggregate aggregate) {
        if (aggregate.getClass() != Aggregate.class || ignoresRepeats(aggregate) == false) {
            return aggregate;
        }
        List<UnaryPlan> between = new ArrayList<>();
        LogicalPlan plan = aggregate.child();
        while (plan instanceof Filter || plan instanceof Eval || plan instanceof Project) {
            between.add((UnaryPlan) plan);
            plan = ((UnaryPlan) plan).child();
        }
        return plan instanceof DatasetNestedExpand expand ? prune(aggregate, between, expand) : aggregate;
    }

    private static LogicalPlan prune(Aggregate aggregate, List<UnaryPlan> between, DatasetNestedExpand expand) {
        AttributeSet children = AttributeSet.of(expand.expanded());
        if (reads(aggregate, children)) {
            return aggregate;
        }
        for (UnaryPlan node : between) {
            if (reads(node, children)) {
                return aggregate;
            }
        }
        LogicalPlan result = expand.child();
        for (int i = between.size() - 1; i >= 0; i--) {
            result = between.get(i).replaceChild(result);
        }
        return aggregate.replaceChild(result);
    }

    private static boolean ignoresRepeats(Aggregate aggregate) {
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Attribute == false) {
                return false;
            }
        }
        for (NamedExpression named : aggregate.aggregates()) {
            if (named instanceof Attribute) {
                continue;
            }
            if (named instanceof Alias alias
                && (alias.child() instanceof Min
                    || alias.child() instanceof Max
                    || alias.child() instanceof CountDistinct
                    || alias.child() instanceof Values)) {
                continue;
            }
            return false;
        }
        return true;
    }

    private static boolean reads(LogicalPlan plan, AttributeSet children) {
        for (Attribute attribute : plan.references()) {
            if (children.contains(attribute)) {
                return true;
            }
        }
        return false;
    }
}
