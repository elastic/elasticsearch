/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerExternalTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Mapping refuses an optimized plan that expands a dataset's list of structures, which nothing can run yet. This catches a plan
 * that reached mapping without the check the session makes after analysis.
 */
public class NestedExpandDatasetMapperTests extends ESTestCase {

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testExpansionIsRefused() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        String from = "FROM " + AnalyzerExternalTests.DATASET_NAME;
        for (String query : List.of(
            from + " | NESTED_EXPAND items | KEEP id, items.sku",
            from + " | WHERE id == \"1\" | NESTED_EXPAND items | WHERE items.qty > 1",
            from + " | NESTED_EXPAND items | STATS c = COUNT(*)"
        )) {
            LogicalPlan optimized = optimize(query);
            VerificationException e = expectThrows(VerificationException.class, () -> map(optimized));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not yet supported over datasets"));
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    public void testDatasetWithoutExpansionMaps() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        List<FragmentExec> fragments = new ArrayList<>();
        map(optimize("FROM " + AnalyzerExternalTests.DATASET_NAME + " | KEEP id")).forEachDown(FragmentExec.class, fragments::add);
        assertThat(fragments, hasSize(1));
    }

    private static LogicalPlan optimize(String query) {
        return new LogicalPlanOptimizer(unboundLogicalOptimizerContext(NestedExpand.VERSION)).optimize(
            AnalyzerExternalTests.analyzeItems(query)
        );
    }

    private static PhysicalPlan map(LogicalPlan plan) {
        return new Mapper().map(new Versioned<>(plan, TransportVersion.current()));
    }
}
