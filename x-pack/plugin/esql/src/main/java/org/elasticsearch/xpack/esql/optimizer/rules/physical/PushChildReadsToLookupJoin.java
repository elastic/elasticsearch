/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Moves the reads of the children of a map-like column that a {@code LOOKUP JOIN} adds to the lookup side of the join, so that
 * the join returns the children and not the map. The node that holds the lookup index can then load a child without the rest of
 * the map, see {@code PushExpressionsToFieldLoad}.
 * <p>
 * {@code LOOKUP JOIN lk ON k | EVAL h = attrs.host | KEEP h}, where {@code attrs} is a map of {@code lk}, becomes
 * <pre>{@code
 * ProjectExec[h]
 * \_EvalExec[h = $$attrs.host]
 *   \_LookupJoinExec[added: $$attrs.host]
 *     |_...
 *     \_FragmentExec[Eval[$$attrs.host = attrs.host]
 *                    \_EsRelation[lk][k, attrs]]
 * }</pre>
 * <p>
 * This only happens for a map of which nothing but children is read above the join. A map that is needed as a whole, as in
 * {@code KEEP attrs}, {@code EVAL a = attrs} or as the output of the plan, is returned by the join as before and its children
 * are read from it.
 * <p>
 * The plan this sees is the part of the query that one node runs. A read that a later node runs, as after a {@code SORT} on
 * the coordinator, needs the map in the output of this plan and so is not moved.
 */
public class PushChildReadsToLookupJoin extends Rule<PhysicalPlan, PhysicalPlan> {

    @Override
    public PhysicalPlan apply(PhysicalPlan plan) {
        AttributeSet.Builder fromLookups = AttributeSet.builder();
        plan.forEachDown(LookupJoinExec.class, join -> {
            if (join.right() instanceof FragmentExec) {
                fromLookups.addAll(join.addedFields());
            }
        });
        if (fromLookups.isEmpty()) {
            return plan;
        }
        AttributeSet candidates = fromLookups.build();

        Set<NameId> neededWhole = new HashSet<>();
        plan.output().forEach(a -> neededWhole.add(a.id()));
        Map<NameId, Set<ChildRead>> readsByMap = new HashMap<>();
        plan.forEachDown(node -> {
            if (node instanceof LookupJoinExec join) {
                // A join takes columns, also in its condition. The fields it adds are no use of them.
                Expressions.references(join.leftFields()).forEach(a -> neededWhole.add(a.id()));
                Expressions.references(join.rightFields()).forEach(a -> neededWhole.add(a.id()));
                if (join.joinOnConditions() != null) {
                    join.joinOnConditions().references().forEach(a -> neededWhole.add(a.id()));
                }
            } else {
                for (Expression expression : node.expressions()) {
                    collect(expression, candidates, neededWhole, readsByMap);
                }
            }
        });
        readsByMap.keySet().removeAll(neededWhole);
        if (readsByMap.isEmpty()) {
            return plan;
        }

        Map<ChildRead, Attribute> pushed = new HashMap<>();
        // The joins are below the nodes that read what they add, and so they are visited first
        return plan.transformUp(PhysicalPlan.class, node -> {
            if (node instanceof LookupJoinExec join) {
                return push(join, readsByMap, pushed);
            }
            return node.transformExpressionsOnly(ChildRead.class, read -> {
                Attribute child = pushed.get(read);
                return child == null ? read : child;
            });
        });
    }

    /**
     * Collects the columns that {@code expression} needs as a whole and the children it reads from a column of {@code candidates}.
     */
    private static void collect(
        Expression expression,
        AttributeSet candidates,
        Set<NameId> neededWhole,
        Map<NameId, Set<ChildRead>> readsByMap
    ) {
        if (expression instanceof ChildRead read && read.map() instanceof Attribute map && candidates.contains(map)) {
            readsByMap.computeIfAbsent(map.id(), id -> new LinkedHashSet<>()).add(read);
        } else if (expression instanceof Attribute attribute) {
            neededWhole.add(attribute.id());
        } else {
            for (Expression child : expression.children()) {
                collect(child, candidates, neededWhole, readsByMap);
            }
        }
    }

    private static PhysicalPlan push(LookupJoinExec join, Map<NameId, Set<ChildRead>> readsByMap, Map<ChildRead, Attribute> pushed) {
        if ((join.right() instanceof FragmentExec) == false) {
            return join;
        }
        FragmentExec lookup = (FragmentExec) join.right();
        List<Alias> reads = new ArrayList<>();
        List<Attribute> addedFields = new ArrayList<>(join.addedFields().size());
        for (Attribute added : join.addedFields()) {
            Set<ChildRead> readsOfMap = readsByMap.get(added.id());
            if (readsOfMap == null) {
                addedFields.add(added);
                continue;
            }
            for (ChildRead read : readsOfMap) {
                // The name is unique, as a join drops the columns of its left side that have the name of a field it adds
                String name = TemporaryNameGenerator.locallyUniqueTemporaryName(added.name() + "." + read.path());
                Alias alias = new Alias(read.source(), name, read, null, true);
                reads.add(alias);
                addedFields.add(alias.toAttribute());
                pushed.put(read, alias.toAttribute());
            }
        }
        if (reads.isEmpty()) {
            return join;
        }
        return new LookupJoinExec(
            join.source(),
            join.left(),
            lookup.withFragment(new Eval(join.source(), lookup.fragment(), reads)),
            join.leftFields(),
            join.rightFields(),
            addedFields,
            join.joinOnConditions()
        );
    }

    /**
     * The same join with the reads that {@link #apply} moved to its lookup side on top of it instead, so that the join returns
     * the maps: for a lookup that does not plan its side of the join and so cannot read the children there. Returns
     * {@code join} itself when no read was moved.
     */
    public static PhysicalPlan readChildrenAboveJoin(LookupJoinExec join) {
        if (join.right() instanceof FragmentExec lookup && lookup.fragment() instanceof Eval reads && isMovedReads(reads)) {
            return readChildrenAboveJoin(join, lookup, reads);
        }
        return join;
    }

    /**
     * Whether {@code eval} on the lookup side of a join is what {@link #apply} puts there. The lookup side of a join is otherwise
     * the lookup index, with or without a filter.
     */
    private static boolean isMovedReads(Eval eval) {
        return eval.fields().stream().allMatch(field -> field.child() instanceof ChildRead);
    }

    /**
     * Fails for a join whose lookup side still has an expression to evaluate, which a lookup that does not plan its side of the
     * join cannot do: it would look for a field with the name of the expression and return nulls.
     */
    public static void checkNothingToEvaluateOnLookupSide(LookupJoinExec join) {
        if (join.right() instanceof FragmentExec lookup && lookup.fragment().anyMatch(plan -> plan instanceof Eval)) {
            throw new IllegalStateException("can't plan [" + join + "]: the lookup cannot evaluate the expressions of its lookup side");
        }
    }

    private static PhysicalPlan readChildrenAboveJoin(LookupJoinExec join, FragmentExec lookup, Eval reads) {
        AttributeSet children = AttributeSet.of(Expressions.asAttributes(reads.fields()));
        List<Attribute> addedFields = new ArrayList<>(join.addedFields().size());
        for (Attribute added : join.addedFields()) {
            if (children.contains(added) == false) {
                addedFields.add(added);
            }
        }
        addedFields.addAll(reads.references());
        LookupJoinExec returnsMaps = new LookupJoinExec(
            join.source(),
            join.left(),
            lookup.withFragment(reads.child()),
            join.leftFields(),
            join.rightFields(),
            addedFields,
            join.joinOnConditions()
        );
        EvalExec readsAbove = new EvalExec(join.source(), returnsMaps, reads.fields());
        // A map can hide a column of the left side that the join with the children lets through. Nothing reads that column.
        AttributeSet available = readsAbove.outputSet();
        return new ProjectExec(join.source(), readsAbove, join.output().stream().filter(available::contains).toList());
    }
}
