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
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.equalTo;

public class NestedExpandMapperTests extends ESTestCase {

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testDatasetIsRefused() {
        for (String query : List.of(
            "FROM ds | NESTED_EXPAND items",
            "FROM ds | LIMIT 5 | NESTED_EXPAND items | KEEP id",
            "FROM ds | NESTED_EXPAND items | STATS c = COUNT(*) BY items.sku",
            "FROM ne, (FROM ds | NESTED_EXPAND items | KEEP id)"
        )) {
            VerificationException e = expectThrows(VerificationException.class, () -> map(query));
            assertThat(query, e.getMessage(), equalTo("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"));
            assertThat(query, e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    public void testIndexIsMapped() {
        assertNotNull(map("FROM ne | NESTED_EXPAND items"));
    }

    private static PhysicalPlan map(String query) {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        LogicalPlan plan = AnalyzerNestedExpandDatasetTests.analyze(query, NestedExpand.VERSION);
        return new Mapper().map(new Versioned<>(plan, TransportVersion.current()));
    }
}
