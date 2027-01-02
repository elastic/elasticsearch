/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.optimizer.rules.logical.RemoveStatsOverride.keepLastNamedExpression;
import static org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator.locallyUniqueTemporaryName;

/**
 * Renames each grouping of {@code STATS} or {@code INLINE STATS} that shadows a column the rest of the command reads, and
 * restores the grouping's name in a {@link Project} above the command.
 * <p>
 * A grouping shadows a column when it has the column's name. The aggregations and the other groupings of the command can
 * still read the shadowed column, like the implicit {@code @timestamp} of {@code LATEST} and the grouping {@code t} do here:
 * <pre>
 *     STATS LATEST(x) BY @timestamp = BUCKET(@timestamp, 1 hour)
 *     STATS COUNT() BY @timestamp = BUCKET(@timestamp, 1 hour), t = @timestamp
 * </pre>
 * The optimizer moves the computed groupings into an {@link Eval} below the aggregation, or into the left side of the
 * {@code INLINE STATS} join. An {@link Eval} hides the columns it redefines by name in its output, so a shadowing grouping
 * takes the column away from everything left above it: the aggregations, and the groupings that only rename a column, like
 * {@code t}. After the rename the first query reads:
 * <pre>
 *     STATS LATEST(x) BY $$@timestamp = BUCKET(@timestamp, 1 hour) | RENAME $$@timestamp AS @timestamp
 * </pre>
 * A computed grouping that reads the column, like {@code LENGTH(message)} in {@code BY message = TO_UPPER(message),
 * l = LENGTH(message)}, lands in the same {@link Eval} and still sees the column. The rename covers it anyway, so the
 * contract does not depend on where the optimizer puts each grouping.
 * <p>
 * The optimizer expects an analyzed plan without shadowing groupings, and asserts it with {@link #shadowingGroupings}.
 * The analyzer renames after verification, so verification messages only show the names in the query.
 */
public final class RenameShadowingGroupings {

    private RenameShadowingGroupings() {}

    /**
     * Renames the shadowing groupings of {@code plan}.
     *
     * @param warnings receives a warning for each grouping or aggregation that a later one of the same name overrides, in a
     *                 command with a shadowing grouping
     */
    public static LogicalPlan rename(LogicalPlan plan, Consumer<String> warnings) {
        // Top down, so INLINE STATS is renamed before its aggregation. Its aggregation then shadows nothing and keeps its
        // place, as INLINE STATS only accepts an aggregation as its child.
        return plan.transformDown(node -> {
            if (node instanceof InlineStats inlineStats) {
                return rename(node, inlineStats.aggregate(), renamed -> new InlineStats(inlineStats.source(), renamed), warnings);
            }
            if (node instanceof Aggregate aggregate) {
                return rename(node, aggregate, renamed -> renamed, warnings);
            }
            return node;
        });
    }

    /**
     * Describes each shadowing grouping of {@code plan}. An analyzed plan has none.
     */
    public static List<String> shadowingGroupings(LogicalPlan plan) {
        List<String> descriptions = new ArrayList<>();
        plan.forEachDown(Aggregate.class, aggregate -> {
            List<Expression> groupings = keepLastNamedExpression(aggregate.groupings(), warning -> {});
            List<? extends NamedExpression> aggregates = keepLastNamedExpression(aggregate.aggregates(), warning -> {});
            Set<NameId> shadowingIds = shadowingGroupingIds(groupings, aggregates, aggregate.child().outputSet());
            for (Expression grouping : groupings) {
                if (grouping instanceof Alias alias && shadowingIds.contains(alias.id())) {
                    descriptions.add("grouping [" + alias.name() + "] of [" + aggregate.source().text() + "]");
                }
            }
        });
        return descriptions;
    }

    /**
     * Returns {@code plan} unchanged if {@code aggregate} has no shadowing grouping.
     *
     * @param rebuild builds {@code plan} again around a new aggregation
     */
    private static LogicalPlan rename(
        LogicalPlan plan,
        Aggregate aggregate,
        Function<Aggregate, LogicalPlan> rebuild,
        Consumer<String> warnings
    ) {
        // Drop the overridden groupings and aggregations first, as RemoveStatsOverride does later. Otherwise a renamed
        // grouping no longer overrides an earlier grouping of the same name, and the query groups by both.
        List<String> overrideWarnings = new ArrayList<>();
        List<Expression> groupings = keepLastNamedExpression(aggregate.groupings(), overrideWarnings::add);
        List<? extends NamedExpression> aggregates = keepLastNamedExpression(aggregate.aggregates(), overrideWarnings::add);
        Set<NameId> shadowingIds = shadowingGroupingIds(groupings, aggregates, aggregate.child().outputSet());
        if (shadowingIds.isEmpty()) {
            return plan;
        }
        // RemoveStatsOverride finds nothing left to drop, so it does not repeat these warnings.
        overrideWarnings.forEach(warnings);

        AttributeMap.Builder<Alias> renamesBuilder = AttributeMap.builder();
        List<Expression> newGroupings = new ArrayList<>(groupings.size());
        for (Expression grouping : groupings) {
            if (grouping instanceof Alias alias && shadowingIds.contains(alias.id())) {
                Alias renamed = new Alias(alias.source(), locallyUniqueTemporaryName(alias.name()), alias.child(), null, true);
                renamesBuilder.put(alias.toAttribute(), renamed);
                newGroupings.add(renamed);
            } else {
                newGroupings.add(grouping);
            }
        }
        AttributeMap<Alias> renames = renamesBuilder.build();

        List<NamedExpression> newAggregates = new ArrayList<>(aggregates.size());
        for (NamedExpression aggregation : aggregates) {
            Alias renamedGrouping = renames.get(aggregation.toAttribute());
            // The output of a renamed grouping becomes the renamed grouping: INLINE STATS keeps a copy of the alias itself,
            // STATS keeps a reference to it. An aggregation can still read the grouping, like MAX(@timestamp) does, so it
            // reads the renamed grouping instead.
            if (renamedGrouping != null) {
                newAggregates.add(aggregation instanceof Alias ? renamedGrouping : renamedGrouping.toAttribute());
            } else {
                newAggregates.add((NamedExpression) aggregation.transformUp(Attribute.class, attribute -> {
                    Alias renamed = renames.get(attribute);
                    return renamed == null ? attribute : renamed.toAttribute();
                }));
            }
        }

        // The output drops overridden columns by name, last one wins, so it is already the output without the overrides.
        List<Attribute> output = plan.output();
        List<NamedExpression> projections = new ArrayList<>(output.size());
        for (Attribute attribute : output) {
            Alias renamed = renames.get(attribute);
            projections.add(
                renamed == null
                    ? attribute
                    : new Alias(attribute.source(), attribute.name(), renamed.toAttribute(), attribute.id(), attribute.synthetic())
            );
        }
        return new Project(plan.source(), rebuild.apply(aggregate.with(newGroupings, newAggregates)), projections);
    }

    /**
     * The ids of the groupings that have the name of an input column that the aggregations or the other groupings read.
     * <p>
     * The aggregations list the output of each grouping with the id of the grouping: {@code STATS} as a reference to the
     * grouping, {@code INLINE STATS} as a copy of it. These do not read the input. Neither does a reference with the id of a
     * grouping: it reads the grouping. The input can have that id too, as {@code PROMQL} groups by {@code step{r}#6 AS step#6}.
     */
    private static Set<NameId> shadowingGroupingIds(
        List<Expression> groupings,
        List<? extends NamedExpression> aggregates,
        AttributeSet inputs
    ) {
        Set<NameId> groupingIds = new HashSet<>();
        for (Expression grouping : groupings) {
            if (grouping instanceof NamedExpression named) {
                groupingIds.add(named.id());
            }
        }
        List<Expression> readers = new ArrayList<>(groupings);
        for (NamedExpression aggregation : aggregates) {
            if (groupingIds.contains(aggregation.id()) == false) {
                readers.add(aggregation);
            }
        }
        Set<NameId> shadowingIds = new HashSet<>();
        for (Expression grouping : groupings) {
            if (grouping instanceof Alias alias) {
                for (Expression reader : readers) {
                    // A grouping reads the column in its own expression before it hides it.
                    if (reader != alias && readsInput(reader, alias.name(), inputs, groupingIds)) {
                        shadowingIds.add(alias.id());
                        break;
                    }
                }
            }
        }
        return shadowingIds;
    }

    private static boolean readsInput(Expression reader, String name, AttributeSet inputs, Set<NameId> groupingIds) {
        for (Attribute reference : reader.references()) {
            if (reference.name().equals(name) && inputs.contains(reference) && groupingIds.contains(reference.id()) == false) {
                return true;
            }
        }
        return false;
    }
}
