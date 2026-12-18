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
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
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
 * Moves the reads of the children of a map-like column that a {@code LOOKUP JOIN} or an {@code ENRICH} adds to the lookup, so
 * that the lookup returns the children and not the map. The node that holds the lookup index can then load a child without
 * the rest of the map.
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
 * The lookup side of a join is a plan, see {@code PushExpressionsToFieldLoad} for how the lookup index loads the child. An
 * {@code ENRICH} has fields and no plan, and a moved read is one of its fields: {@code ENRICH policy | EVAL h = attrs.host}
 * becomes
 * <pre>{@code
 * EvalExec[h = $$attrs.host]
 * \_EnrichExec[fields: $$attrs.host = attrs.host]
 * }</pre>
 * That only happens for a child that a field of the type of the map keeps by itself, as the enrich lookup cannot read a child
 * from a map.
 * <p>
 * A read is only moved for a map of which nothing but children is read above the lookup. A map that is needed as a whole, as
 * in {@code KEEP attrs}, {@code EVAL a = attrs} or as the output of the plan, is returned by the lookup as before and its
 * children are read from it.
 * <p>
 * The plan this sees is the part of the query that one node runs. A read that a later node runs, as after a {@code SORT} on
 * the coordinator, needs the map in the output of this plan and so is not moved.
 */
public class PushChildReadsToLookup extends Rule<PhysicalPlan, PhysicalPlan> {

    @Override
    public PhysicalPlan apply(PhysicalPlan plan) {
        AttributeSet.Builder fromJoins = AttributeSet.builder();
        AttributeSet.Builder fromEnriches = AttributeSet.builder();
        plan.forEachDown(node -> {
            if (node instanceof LookupJoinExec join && join.right() instanceof FragmentExec) {
                fromJoins.addAll(join.addedFields());
            } else if (node instanceof EnrichExec enrich) {
                fromEnriches.addAll(Expressions.asAttributes(enrich.enrichFields()));
            }
        });
        if (fromJoins.isEmpty() && fromEnriches.isEmpty()) {
            return plan;
        }
        Candidates candidates = new Candidates(fromJoins.build(), fromEnriches.build());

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
            } else if (node instanceof EnrichExec enrich) {
                // The fields that it adds are no use of them
                enrich.matchField().references().forEach(a -> neededWhole.add(a.id()));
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
        // The lookups are below the nodes that read what they add, and so they are visited first
        return plan.transformUp(PhysicalPlan.class, node -> {
            if (node instanceof LookupJoinExec join) {
                return push(join, readsByMap, pushed);
            }
            if (node instanceof EnrichExec enrich) {
                return push(enrich, readsByMap, pushed);
            }
            return node.transformExpressionsOnly(ChildRead.class, read -> {
                Attribute child = pushed.get(read);
                return child == null ? read : child;
            });
        });
    }

    /**
     * The columns that lookups add, of which a read of a child can be moved to the lookup.
     */
    private record Candidates(AttributeSet fromJoins, AttributeSet fromEnriches) {
        boolean canMove(ChildRead read, Attribute map) {
            // A join reads any child on its lookup side. An enrich lookup only loads a child that the field keeps by itself.
            return fromJoins.contains(map) || fromEnriches.contains(map) && read.childLoad() != null;
        }
    }

    /**
     * Collects the columns that {@code expression} needs as a whole and the children it reads from a column of {@code candidates}.
     */
    private static void collect(
        Expression expression,
        Candidates candidates,
        Set<NameId> neededWhole,
        Map<NameId, Set<ChildRead>> readsByMap
    ) {
        if (expression instanceof ChildRead read && read.map() instanceof Attribute map && candidates.canMove(read, map)) {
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
                Alias alias = child(added.name(), read, read);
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

    private static PhysicalPlan push(EnrichExec enrich, Map<NameId, Set<ChildRead>> readsByMap, Map<ChildRead, Attribute> pushed) {
        List<NamedExpression> fields = new ArrayList<>(enrich.enrichFields().size());
        for (NamedExpression field : enrich.enrichFields()) {
            Set<ChildRead> readsOfMap = readsByMap.get(field.id());
            if (readsOfMap == null) {
                fields.add(field);
                continue;
            }
            // ENRICH ... WITH a = attrs has the field of the enrich index under the column that the query reads
            Expression map = field instanceof Alias renamed ? renamed.child() : field;
            for (ChildRead read : readsOfMap) {
                Alias alias = child(field.name(), read, new ChildRead(read.source(), map, read.path(), read.dataType()));
                fields.add(alias);
                pushed.put(read, alias.toAttribute());
            }
        }
        return pushed.isEmpty() ? enrich : withFields(enrich, fields);
    }

    /**
     * The column of a child that a lookup returns. Its name is unique, as a lookup drops the columns below it that have the
     * name of a column it adds.
     */
    private static Alias child(String map, ChildRead read, ChildRead readByLookup) {
        String name = TemporaryNameGenerator.locallyUniqueTemporaryName(map + "." + read.path());
        return new Alias(read.source(), name, readByLookup, null, true);
    }

    private static EnrichExec withFields(EnrichExec enrich, List<NamedExpression> fields) {
        return new EnrichExec(
            enrich.source(),
            enrich.child(),
            enrich.mode(),
            enrich.matchType(),
            enrich.matchField(),
            enrich.policyName(),
            enrich.policyMatchField(),
            enrich.concreteIndices(),
            fields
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

    /**
     * Whether {@link #apply} moved a read of a child to {@code enrich}.
     */
    public static boolean readsChildren(EnrichExec enrich) {
        return enrich.enrichFields().stream().anyMatch(field -> field instanceof Alias alias && alias.child() instanceof ChildRead);
    }

    /**
     * The same enrich with the reads that {@link #apply} moved to it on top of it instead, so that the enrich returns the maps:
     * for an enrich lookup that cannot load a child by itself. Returns {@code enrich} itself when no read was moved.
     */
    public static PhysicalPlan readChildrenAboveEnrich(EnrichExec enrich) {
        if (readsChildren(enrich) == false) {
            return enrich;
        }
        List<NamedExpression> fields = new ArrayList<>(enrich.enrichFields().size());
        Map<Expression, Attribute> maps = new HashMap<>();
        List<Alias> reads = new ArrayList<>();
        for (NamedExpression field : enrich.enrichFields()) {
            if (field instanceof Alias alias && alias.child() instanceof ChildRead read) {
                // The map gets a name of its own, so that it hides no column below the enrich
                Attribute map = maps.computeIfAbsent(read.map(), m -> {
                    String name = TemporaryNameGenerator.locallyUniqueTemporaryName(Expressions.name(m));
                    Alias returned = new Alias(m.source(), name, m, null, true);
                    fields.add(returned);
                    return returned.toAttribute();
                });
                ChildRead readAbove = new ChildRead(read.source(), map, read.path(), read.dataType());
                reads.add(new Alias(alias.source(), alias.name(), readAbove, alias.id(), alias.synthetic()));
            } else {
                fields.add(field);
            }
        }
        EvalExec readsAbove = new EvalExec(enrich.source(), withFields(enrich, fields), reads);
        return new ProjectExec(enrich.source(), readsAbove, enrich.output());
    }
}
