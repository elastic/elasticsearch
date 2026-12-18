/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

/**
 * Replaces a {@code NESTED_EXPAND} whose input has no rows with no rows. {@link SkipQueryOnLimitZero} makes a {@code LIMIT 0}
 * an empty relation after {@link PropagateEmptyRelation} has run, so without this an expansion after {@code LIMIT 0} would stay
 * above an empty relation, away from the source it must run with, and the plan could not be mapped.
 */
public final class SkipNestedExpandOfNoRows extends OptimizerRules.ParameterizedOptimizerRule<
    AbstractNestedExpand,
    LogicalOptimizerContext> {

    public SkipNestedExpandOfNoRows() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(AbstractNestedExpand expand, LogicalOptimizerContext ctx) {
        LogicalPlan input = new PropagateEmptyRelation().apply(expand.child(), ctx);
        if (input instanceof LocalRelation local && local.hasEmptySupplier()) {
            return PruneEmptyPlans.skipPlan(expand);
        }
        return expand;
    }
}
