/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.rules.RuleUtils;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.InsertEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.List;

/**
 * Replace any reference attribute with its source, if it does not affect the result.
 * This avoids ulterior look-ups between attributes and its source across nodes.
 */
public final class PropagateEvalFoldables extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext ctx) {
        AttributeMap<Expression> collectRefs = RuleUtils.foldableReferencesSkipMVGroupings(plan, ctx);

        // Apply the replacement inside Filter, Eval, Row and LimitBy (groupings).
        // TODO: also allow aggregates once aggs on constants are supported.
        // C.f. https://github.com/elastic/elasticsearch/issues/100634
        plan = plan.transformUpSkipBranch(IndependentSubqueryJoin::isSubqueryBranch, p -> {
            // The references hold only in the main query, so the subquery of a join is folded on its own, with its own references.
            if (p instanceof IndependentSubqueryJoin && p instanceof BinaryPlan join) {
                LogicalPlan right = apply(join.right(), ctx);
                return right == join.right() ? p : join.replaceRight(right);
            }
            if (collectRefs.isEmpty()) {
                return p;
            }
            if (p instanceof Filter || p instanceof Eval || p instanceof Row || p instanceof LimitBy || p instanceof MMR) {
                p = p.transformExpressionsOnly(ReferenceAttribute.class, r -> collectRefs.resolve(r, r));
            } else if (p instanceof InsertEmptyBuckets insert) {
                // Expression transforms don't visit the copy of each BUCKET held in the attribute map.
                // Keep its output attribute and fold the arguments used to build the empty-bucket cursor.
                AttributeMap.Builder<Bucket> updated = null;
                for (var entry : insert.buckets().entrySet()) {
                    Bucket bucket = entry.getValue();
                    Bucket folded = (Bucket) bucket.transformUp(ReferenceAttribute.class, r -> collectRefs.resolve(r, r));
                    if (folded != bucket) {
                        if (updated == null) {
                            updated = AttributeMap.<Bucket>builder().putAll(insert.buckets());
                        }
                        updated.put(entry.getKey(), folded);
                    }
                }
                if (updated != null) {
                    p = new InsertEmptyBuckets(insert.source(), insert.child(), updated.build(), insert.groups(), insert.defaultValues());
                }
            } else if (p instanceof ChangePoint cp) {
                // Among ChangePoint's fields, only `groupings` accepts arbitrary expressions;
                // Applying replacement to `groupings` only
                List<Expression> newGroupings = cp.groupings()
                    .stream()
                    .map(g -> g.transformUp(ReferenceAttribute.class, r -> collectRefs.resolve(r, r)))
                    .toList();
                if (newGroupings.equals(cp.groupings()) == false) {
                    p = new ChangePoint(cp.source(), cp.child(), cp.value(), cp.key(), cp.targetType(), cp.targetPvalue(), newGroupings);
                }
            }
            return p;
        });

        return plan;
    }
}
