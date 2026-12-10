/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Sample;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tells whether two plans are the same query, so that one of them can run for both.
 * <p>
 * A subquery that a query uses twice is analyzed twice, and each copy gets attribute ids of its own. Two copies are therefore never
 * equal as plans, though they read the same data and compute the same columns. They are the same query when one becomes equal to the
 * other by renaming its ids, one for one. The columns of their outputs then match by position.
 * <p>
 * A plan that is not recognized as the same only runs on its own, as it did before, so the comparison may miss a pair but must
 * never accept a wrong one.
 */
final class SameQuery {

    private SameQuery() {}

    /**
     * Whether running the plan once gives what running it again would give. A plan that samples its input gives other rows each time,
     * and two uses of it are two samples.
     */
    static boolean runsOnceForAll(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof Sample) == false;
    }

    /**
     * Whether {@code candidate} is {@code reference} with other attribute ids.
     */
    static boolean exceptIds(LogicalPlan reference, LogicalPlan candidate) {
        List<NameId> referenceIds = ids(reference);
        List<NameId> candidateIds = ids(candidate);
        if (referenceIds.size() != candidateIds.size()) {
            return false;
        }
        // One for one in both directions: two columns of one plan must not become one column of the other
        Map<NameId, NameId> toReference = new HashMap<>();
        Map<NameId, NameId> toCandidate = new HashMap<>();
        for (int i = 0; i < referenceIds.size(); i++) {
            NameId referenceId = referenceIds.get(i);
            NameId candidateId = candidateIds.get(i);
            NameId mapped = toReference.putIfAbsent(candidateId, referenceId);
            if (mapped != null && mapped.equals(referenceId) == false) {
                return false;
            }
            mapped = toCandidate.putIfAbsent(referenceId, candidateId);
            if (mapped != null && mapped.equals(candidateId) == false) {
                return false;
            }
        }
        LogicalPlan renamed = candidate.transformExpressionsDown(NamedExpression.class, named -> switch (named) {
            case Attribute attribute -> attribute.withId(toReference.get(attribute.id()));
            case Alias alias -> alias.withId(toReference.get(alias.id()));
            default -> named;
        });
        // Everything that is not an id is compared here, and so is every id that the renaming did not reach
        return renamed.equals(reference);
    }

    /**
     * The ids of the named expressions of a plan, in the order they are found. Two plans of the same shape give them in the same
     * order.
     */
    private static List<NameId> ids(LogicalPlan plan) {
        List<NameId> ids = new ArrayList<>();
        plan.forEachExpressionDown(NamedExpression.class, named -> ids.add(named.id()));
        return ids;
    }
}
