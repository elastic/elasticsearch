/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.expression.predicate.OptionalFilter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.InnerJoinKeyFilter;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;

/**
 * Puts an {@link OptionalFilter} on the left side of each {@code INNER JOIN} on a subquery, for {@link PushDownAndCombineFilters} to
 * carry down as it carries any filter (see {@link InnerJoinKeyFilter}). It runs with the operator optimizations, which may turn a
 * {@code LEFT OUTER JOIN} into an {@code INNER JOIN}.
 */
public final class AddSubqueryJoinFilters extends OptimizerRules.OptimizerRule<SubqueryJoin> {

    @Override
    protected LogicalPlan rule(SubqueryJoin join) {
        return InnerJoinKeyFilter.addTo(join);
    }
}
