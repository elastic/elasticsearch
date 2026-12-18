/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushCountQueryAndTagsToSource;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

/**
 * Finds {@code STATS COUNT(*) BY field | SORT count DESC | LIMIT n} in the coordinator plan:
 * <pre>
 *  TopN[count DESC, n] -> (Eval | Project)* -> Aggregate[FINAL, COUNT(*) by one grouping] -> ExchangeSource
 * </pre>
 * Only the {@code n} groups with the largest counts reach the result, so when one data node sees every row the data node can
 * keep only those. See {@link org.elasticsearch.compute.operator.HashCountTopNOperator}.
 */
public final class HashCountTopNHint {
    private HashCountTopNHint() {}

    /** The {@code n} of the pattern, or 0 if the plan is not that. */
    public static int topN(PhysicalPlan coordinatorPlan, FoldContext foldContext) {
        int[] found = new int[1];
        coordinatorPlan.forEachDown(TopNExec.class, topN -> {
            if (found[0] == 0) {
                found[0] = topN(topN, foldContext);
            }
        });
        return found[0];
    }

    private static int topN(TopNExec topN, FoldContext foldContext) {
        if (topN.order().size() != 1 || topN.limit().foldable() == false) {
            return 0;
        }
        Order order = topN.order().getFirst();
        if (order.direction() != Order.OrderDirection.DESC) {
            return 0; // the sketch only over counts: it can bound the largest counts, not the smallest
        }
        Object folded = topN.limit().fold(foldContext);
        if (folded instanceof Number == false) {
            return 0;
        }
        long limit = ((Number) folded).longValue();
        if (limit < 1 || limit > 128) {
            return 0;
        }
        PhysicalPlan child = topN.child();
        while (child instanceof EvalExec || child instanceof ProjectExec) {
            child = ((UnaryExec) child).child();
        }
        if (child instanceof AggregateExec aggregate == false || ((AggregateExec) child).child() instanceof ExchangeSourceExec == false) {
            return 0;
        }
        AggregateExec aggregate = (AggregateExec) child;
        if (aggregate.getMode() != AggregatorMode.FINAL || aggregate.groupings().size() != 1) {
            return 0;
        }
        if (PushCountQueryAndTagsToSource.isPushableGroupedCount(aggregate.aggregates(), aggregate.groupings()) == false) {
            return 0;
        }
        Attribute sort = Expressions.attribute(order.child());
        if (sort == null) {
            return 0;
        }
        for (NamedExpression agg : aggregate.aggregates()) {
            if (Alias.unwrap(agg) instanceof Count && agg.toAttribute().semanticEquals(sort)) {
                return (int) limit;
            }
        }
        return 0;
    }
}
