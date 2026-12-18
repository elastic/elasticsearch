/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/** A dataset's {@code NESTED_EXPAND} stays in the fragment that reads the dataset, as {@code NESTED_EXPAND} over an index does. */
public class DatasetNestedExpandMapperTests extends AbstractLogicalPlanOptimizerTests {

    public DatasetNestedExpandMapperTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /** The coordinator's mapper keeps the expansion in one fragment with the dataset. */
    public void testExpansionStaysInTheFragment() {
        PhysicalPlan mapped = new Mapper().map(new Versioned<>(optimize("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"), version()));
        assertThat(mapped.collect(DatasetNestedExpandExec.class), empty());
        assertThat(mapped.collect(FragmentExec.class), hasSize(1));
        assertThat(mapped.collect(FragmentExec.class).getFirst().fragment().collect(DatasetNestedExpand.class), hasSize(1));
    }

    /** On the node that reads the dataset, it becomes a physical step above the scan. */
    public void testLocalMapperMakesThePhysicalStep() {
        LogicalPlan plan = optimize("FROM ds | NESTED_EXPAND items | KEEP id, items.sku");
        DatasetNestedExpand expand = plan.collect(DatasetNestedExpand.class).getFirst();

        PhysicalPlan mapped = LocalMapper.INSTANCE.map(plan);

        DatasetNestedExpandExec exec = mapped.collect(DatasetNestedExpandExec.class).getFirst();
        assertThat(exec.column(), equalTo(expand.column()));
        assertThat(exec.expanded(), equalTo(expand.expanded()));
        assertThat(exec.paths(), equalTo(expand.paths()));
        assertThat(exec.output(), equalTo(expand.output()));
        assertThat(exec.collect(ExternalSourceExec.class), not(empty()));
    }

    /** A smaller limit before the expansion runs on the coordinator, where nothing reads elements, so the plan is refused. */
    public void testRefusedAboveACoordinatorLimit() {
        LogicalPlan plan = optimize("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5");
        VerificationException e = expectThrows(VerificationException.class, () -> new Mapper().map(new Versioned<>(plan, version())));
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND must run where the dataset is read, so it cannot follow [LIMIT 2]"));
    }

    /** Over an index, a limit before the expansion also runs on the coordinator, where no child documents are read. */
    public void testIndexExpansionRefusedAboveACoordinatorLimit() {
        LogicalPlan plan = optimize("FROM ne | LIMIT 2 | NESTED_EXPAND items | LIMIT 5");
        VerificationException e = expectThrows(VerificationException.class, () -> new Mapper().map(new Versioned<>(plan, version())));
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND must run on the data nodes, so it cannot follow [LIMIT 2]"));
    }

    private TransportVersion version() {
        return minimumVersion.supports(NestedExpand.VERSION) ? minimumVersion : NestedExpand.VERSION;
    }

    /** The coordinator's optimization, without the verification that refuses every dataset expansion left in the plan. */
    private LogicalPlan optimize(String query) {
        return optimizeWithoutVerification(logicalOptimizerCtx, AnalyzerNestedExpandDatasetTests.analyze(query, version()));
    }
}
