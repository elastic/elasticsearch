/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExtractDimensionFieldsAfterAggregation;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InjectRowPositionForRecordRef;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertExternalFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromIndex;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushExpressionsToFieldLoad;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushNestedExpandToExternalSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SpatialDocValuesExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SpatialShapeDocValuesExtraction;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * The rule that moves a dataset's expansion into the scan runs alone in its batch, after the pushdowns. Every rule before it
 * sees a scan that reads file rows. Every rule after it may see a scan that reads elements, so this test lists them: a rule
 * added after the move fails it until someone decides what the rule does with such a scan and adds it here.
 */
public class DatasetExpansionBatchTests extends ESTestCase {

    public void testRulesAfterTheExpansionMoves() {
        List<RuleExecutor.Batch<PhysicalPlan>> batches = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, new EsqlFlags(true), null, FoldContext.small(), null)
        ).batches();
        List<String> names = batches.stream().map(RuleExecutor.Batch::name).toList();
        assertThat(names, contains("Push to ES", "Substitute RoundTo with QueryAndTags", "Expand in the dataset scan", "Field extraction"));

        RuleExecutor.Batch<PhysicalPlan> expansion = batches.get(names.indexOf("Expand in the dataset scan"));
        assertEquals("no rule may run beside the move in its batch", 1, expansion.rules().length);
        assertThat(expansion.rules()[0], instanceOf(PushNestedExpandToExternalSource.class));

        List<Class<?>> after = new ArrayList<>();
        for (RuleExecutor.Batch<PhysicalPlan> batch : batches.subList(names.indexOf("Expand in the dataset scan") + 1, batches.size())) {
            for (Rule<?, PhysicalPlan> rule : batch.rules()) {
                after.add(rule.getClass());
            }
        }
        // The rules up to SpatialShapeDocValuesExtraction do not refer to an external scan. InsertExternalFieldExtraction leaves a
        // scan that reads elements alone. InjectRowPositionForRecordRef is right on elements: each element row has the record
        // reference of its file row.
        assertThat(
            after,
            equalTo(
                List.of(
                    PushExpressionsToFieldLoad.class,
                    LoadNestedFromIndex.class,
                    ExtractDimensionFieldsAfterAggregation.class,
                    InsertFieldExtraction.class,
                    SpatialDocValuesExtraction.class,
                    SpatialShapeDocValuesExtraction.class,
                    InsertExternalFieldExtraction.class,
                    InjectRowPositionForRecordRef.class
                )
            )
        );

        for (RuleExecutor.Batch<PhysicalPlan> batch : batches.subList(0, names.indexOf("Expand in the dataset scan"))) {
            for (Rule<?, PhysicalPlan> rule : batch.rules()) {
                assertThat("the move runs in no earlier batch", rule, not(instanceOf(PushNestedExpandToExternalSource.class)));
            }
        }
    }
}
