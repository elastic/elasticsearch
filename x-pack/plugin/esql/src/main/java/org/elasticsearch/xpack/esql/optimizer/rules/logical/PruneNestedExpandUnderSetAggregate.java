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
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain.Step;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DependsOnlyOnDistinctValues;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Removes a dataset's {@code NESTED_EXPAND} that only repeats rows for an aggregate that cannot tell. For example
 * {@code NESTED_EXPAND items | STATS MIN(id), MAX(id)} becomes {@code STATS MIN(id), MAX(id)}, which the file statistics
 * can then answer.
 * <p>
 * The expansion gives each file row as many rows as its list has elements, and one row with null child columns when the
 * list is null or empty. It drops more rows than the plain read only when a child field it reads fails to convert under
 * {@code skip_row}. So the rule needs that nothing reads a child column: then the expansion reads no child field, drops no
 * more rows, and only repeats file rows. Functions that are {@link DependsOnlyOnDistinctValues} give the same answer on the
 * repeated rows, and the grouping keys of a file row are the same on each of its copies.
 * <p>
 * Only a plain {@link Aggregate}, grouped by columns, with only those functions. Between it and the expansion only
 * commands whose {@link Step#sameOnRepeatedRows} is true, and none of them may read a child column. An index's expansion is
 * left alone, so plans over an index do not change.
 */
public final class PruneNestedExpandUnderSetAggregate extends OptimizerRules.OptimizerRule<Aggregate> {
    private final Function<LogicalPlan, Step> stepOf;

    public PruneNestedExpandUnderSetAggregate() {
        this(DatasetExpansionChain::step);
    }

    /** With another classifier of the commands between, so a test can see the rule follow what a step answers. */
    PruneNestedExpandUnderSetAggregate(Function<LogicalPlan, Step> stepOf) {
        this.stepOf = stepOf;
    }

    @Override
    protected LogicalPlan rule(Aggregate aggregate) {
        if (aggregate.getClass() != Aggregate.class || ignoresRepeats(aggregate) == false) {
            return aggregate;
        }
        List<UnaryPlan> between = new ArrayList<>();
        LogicalPlan plan = aggregate.child();
        while (plan instanceof UnaryPlan unary && stepOf.apply(plan).sameOnRepeatedRows()) {
            between.add(unary);
            plan = unary.child();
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
            if (named instanceof Alias alias && alias.child() instanceof DependsOnlyOnDistinctValues) {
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
