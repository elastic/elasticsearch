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
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;

import java.util.List;

import static org.hamcrest.Matchers.instanceOf;

/**
 * The rule that moves a dataset's expansion into the scan is alone in the last batch of the local physical optimizer. So no
 * other rule ever sees a scan that expands a column. That is why rules that read a scan's statistics, filters or columns,
 * such as {@code PushStatsToExternalSource}, {@code PushFiltersToSource} and {@code InsertExternalFieldExtraction}, do not
 * check for one. A rule added after the push must first decide what to do with such a scan.
 */
public class DatasetExpansionBatchTests extends ESTestCase {

    public void testTheExpansionIsMovedLastOfAll() {
        LocalPhysicalPlanOptimizer optimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, new EsqlFlags(true), null, FoldContext.small(), null)
        );
        List<RuleExecutor.Batch<PhysicalPlan>> batches = optimizer.batches();
        RuleExecutor.Batch<PhysicalPlan> last = batches.getLast();
        assertEquals("no rule may run beside the push in its batch: " + last.name(), 1, last.rules().length);
        assertThat("no batch may run after the push", last.rules()[0], instanceOf(PushNestedExpandToExternalSource.class));
        for (RuleExecutor.Batch<PhysicalPlan> batch : batches.subList(0, batches.size() - 1)) {
            for (Rule<?, PhysicalPlan> rule : batch.rules()) {
                assertFalse(batch.name(), rule instanceof PushNestedExpandToExternalSource);
            }
        }
    }
}
