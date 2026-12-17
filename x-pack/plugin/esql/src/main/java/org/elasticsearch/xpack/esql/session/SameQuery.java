/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Sample;

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Tells whether two plans are the same query, so that one of them can run for both.
 * <p>
 * A subquery that a query uses twice is analyzed twice, and each copy gets attribute ids of its own. Two copies are therefore never
 * equal as plans, though they read the same data and compute the same columns. They are the same query when the two plans have the
 * same nodes with the same properties, and their attribute ids map to each other one for one. The columns of their outputs then
 * match by position.
 * <p>
 * The plans are compared property by property, as {@link Node#nodeProperties()} gives them, and not with {@code equals}: the
 * {@code equals} of a node may leave out a property that changes its result, which is harmless where it is used today but would
 * give one query the result of another here. Only where the source text is in the query differs. A property that this comparison
 * does not look into is compared with {@code equals}, and its attribute ids then make two copies differ.
 * <p>
 * A plan that is not recognized as the same only runs on its own, as it did before, so the comparison may miss a pair but must
 * never accept a wrong one.
 */
final class SameQuery {

    private SameQuery() {}

    /**
     * Whether the properties of the plan's nodes tell all that its result depends on. An {@link ExternalRelation} keeps the settings
     * it reads its source with out of its properties, because they may hold secrets, so two of them that read one source in two
     * ways look the same here.
     */
    static boolean canBeCompared(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof ExternalRelation) == false;
    }

    /**
     * Whether running the plan once gives what running it again would give. A plan that samples its input, or computes something
     * {@link NonDeterministic}, gives other rows each time, and two uses of it are two draws.
     */
    static boolean runsOnceForAll(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof Sample || p.expressions().stream().anyMatch(e -> e.anyMatch(NonDeterministic.class::isInstance))
        ) == false;
    }

    /**
     * A hash of the plan that leaves out the attribute ids and the source, so that two plans that are the same query have the same
     * one. It is cheap next to {@link #exceptIds}, and two plans with different keys need no comparison.
     */
    static int key(LogicalPlan plan) {
        return hash(plan);
    }

    private static int hash(Object value) {
        if (value instanceof NameId || value instanceof Source) {
            return 0;
        }
        if (value instanceof Node<?> node) {
            return 31 * node.getClass().getName().hashCode() + hash(node.nodeProperties());
        }
        if (value instanceof List<?> || value instanceof AttributeSet) {
            int hash = 1;
            for (Object element : (Iterable<?>) value) {
                hash = 31 * hash + hash(element);
            }
            return hash;
        }
        if (value instanceof AttributeMap<?> map) {
            int hash = 2;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                hash = 31 * (31 * hash + hash(entry.getKey())) + hash(entry.getValue());
            }
            return hash;
        }
        return Objects.hashCode(value);
    }

    /**
     * Whether {@code candidate} is {@code reference} with other attribute ids.
     */
    static boolean exceptIds(LogicalPlan reference, LogicalPlan candidate) {
        return new IdMapping().same(reference, candidate);
    }

    /**
     * The ids of the reference and the candidate that have met so far. They must map one for one in both directions: two columns
     * of one plan must not become one column of the other.
     */
    private static final class IdMapping {
        private final Map<NameId, NameId> toReference = new HashMap<>();
        private final Map<NameId, NameId> toCandidate = new HashMap<>();

        boolean same(Object reference, Object candidate) {
            if (reference instanceof NameId referenceId && candidate instanceof NameId candidateId) {
                return map(referenceId, candidateId);
            }
            if (reference instanceof Source && candidate instanceof Source) {
                return true;
            }
            if (reference instanceof Node<?> referenceNode && candidate instanceof Node<?> candidateNode) {
                return referenceNode.getClass() == candidateNode.getClass()
                    && same(referenceNode.nodeProperties(), candidateNode.nodeProperties());
            }
            if (reference instanceof List<?> referenceList && candidate instanceof List<?> candidateList) {
                return referenceList.size() == candidateList.size() && sameInOrder(referenceList, candidateList);
            }
            // Ordered: an attribute set and an attribute map keep the order the attributes were added in
            if (reference instanceof AttributeSet referenceSet && candidate instanceof AttributeSet candidateSet) {
                return referenceSet.size() == candidateSet.size() && sameInOrder(referenceSet, candidateSet);
            }
            if (reference instanceof AttributeMap<?> referenceMap && candidate instanceof AttributeMap<?> candidateMap) {
                return referenceMap.size() == candidateMap.size() && sameInOrder(referenceMap.entrySet(), candidateMap.entrySet());
            }
            if (reference instanceof Map.Entry<?, ?> referenceEntry && candidate instanceof Map.Entry<?, ?> candidateEntry) {
                return same(referenceEntry.getKey(), candidateEntry.getKey()) && same(referenceEntry.getValue(), candidateEntry.getValue());
            }
            return Objects.equals(reference, candidate);
        }

        private boolean sameInOrder(Iterable<?> reference, Iterable<?> candidate) {
            Iterator<?> candidates = candidate.iterator();
            for (Object element : reference) {
                if (same(element, candidates.next()) == false) {
                    return false;
                }
            }
            return true;
        }

        private boolean map(NameId referenceId, NameId candidateId) {
            NameId mapped = toReference.putIfAbsent(candidateId, referenceId);
            if (mapped != null && mapped.equals(referenceId) == false) {
                return false;
            }
            mapped = toCandidate.putIfAbsent(referenceId, candidateId);
            return mapped == null || mapped.equals(candidateId);
        }
    }
}
