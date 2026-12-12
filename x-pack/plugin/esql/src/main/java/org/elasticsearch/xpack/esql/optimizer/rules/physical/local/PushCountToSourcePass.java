/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;

/**
 * A {@code COUNT(*)} directly above a source that runs a residual in its pass is answered by the count source, which adds up the
 * docs each window of the pass accepts without building a page of doc ids. {@link PushStatsToSource} runs before the residual
 * reaches the source and has no place for one, so this rule takes the case where the source has it. Only an ungrouped
 * {@code COUNT(*)} is taken: a count of a field counts values, not docs, and a grouped count needs the groups.
 */
public final class PushCountToSourcePass extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    AggregateExec,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(AggregateExec aggregate, LocalPhysicalOptimizerContext context) {
        if (aggregate.child() instanceof EsQueryExec source && canCount(aggregate, source)) {
            var pushable = PushStatsToSource.pushableStats(aggregate.groupings(), aggregate.aggregates(), context);
            List<EsStatsQueryExec.Stat> stats = pushable.v2();
            if (stats.size() == 1
                && stats.get(0) instanceof EsStatsQueryExec.BasicStat count
                && count.type() == EsStatsQueryExec.StatsType.COUNT
                && count.query() == null) {
                return new EsStatsQueryExec(
                    aggregate.source(),
                    source.indexPattern(),
                    source.query(),
                    source.limit(),
                    pushable.v1(),
                    count,
                    source.residualFilter()
                );
            }
        }
        return aggregate;
    }

    private static boolean canCount(AggregateExec aggregate, EsQueryExec source) {
        if (source.residualFilter() == null
            || source.carriedColumns().isEmpty() == false
            || source.queryBuilderAndTags().size() > 1
            || aggregate.groupings().isEmpty() == false
            || aggregate.aggregates().size() != 1) {
            return false;
        }
        return (aggregate.aggregates().getFirst() instanceof Alias alias && alias.child() instanceof CountApproximate) == false;
    }
}
