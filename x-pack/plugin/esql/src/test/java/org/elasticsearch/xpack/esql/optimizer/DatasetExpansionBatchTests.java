/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushNestedExpandToExternalSource;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;

import java.util.List;

import static org.hamcrest.Matchers.instanceOf;

/**
 * The rule that moves a dataset's expansion into the scan is the only rule of the local physical optimizer's last batch, so
 * no rule ever sees a scan that expands a column. A rule added after it has to decide what it does with such a scan first.
 */
public class DatasetExpansionBatchTests extends ESTestCase {

    public void testTheExpansionIsMovedLastOfAll() {
        LocalPhysicalPlanOptimizer optimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, new EsqlFlags(true), null, FoldContext.small(), null)
        );
        List<RuleExecutor.Batch<PhysicalPlan>> batches = optimizer.batches();
        RuleExecutor.Batch<PhysicalPlan> last = batches.getLast();
        assertEquals(1, last.rules().length);
        assertThat(last.rules()[0], instanceOf(PushNestedExpandToExternalSource.class));
        for (RuleExecutor.Batch<PhysicalPlan> batch : batches.subList(0, batches.size() - 1)) {
            for (var rule : batch.rules()) {
                assertFalse(batch.name(), rule instanceof PushNestedExpandToExternalSource);
            }
        }
    }
}
