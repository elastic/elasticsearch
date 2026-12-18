/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.junit.Before;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * How {@link DatasetExpansionChain} classifies the commands between a dataset's expansion and the dataset, on plans the
 * optimizer would not make. The datasets are those of {@link AnalyzerNestedExpandDatasetTests}.
 */
public class DatasetExpansionChainTests extends AbstractLogicalPlanOptimizerTests {

    public DatasetExpansionChainTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * A request filter keeps a view as a merge of one branch, such as {@code FROM items_view} over {@code FROM ds}. The
     * expansion cannot move through that merge, and the refusal names the view. Without the merge the same plan reaches the
     * dataset and is refused as any dataset expansion is.
     */
    public void testAViewKeptAsAMergeIsNamed() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items");
        assertEquals(List.of("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"), refusals(plan));

        LogicalPlan throughView = plan.transformUp(DatasetNestedExpand.class, expand -> {
            LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
            branches.put("items_view", expand.child());
            BranchPlan merge = new BranchPlan(
                expand.child().source(),
                branches,
                Map.of("items_view", BranchIdentity.view("items_view")),
                expand.child().output()
            );
            assertEquals(new DatasetExpansionChain.Step.ThroughView("items_view"), DatasetExpansionChain.step(merge));
            return expand.replaceChild(merge);
        });
        assertEquals(List.of("[NESTED_EXPAND items] cannot expand a column read through the view [items_view] yet"), refusals(throughView));
    }

    /**
     * Only a merge of one branch that is a view is a step through a view. A merge of two branches, or of one branch that
     * is not a view, is any other command.
     */
    public void testOtherMergesAreOtherCommands() {
        LogicalPlan dataset = analyze("FROM ds | NESTED_EXPAND items").collect(DatasetNestedExpand.class).getFirst().child();

        LinkedHashMap<String, LogicalPlan> two = new LinkedHashMap<>();
        two.put("items_view", dataset);
        two.put("other_view", dataset);
        BranchPlan twoBranches = new BranchPlan(
            dataset.source(),
            two,
            Map.of("items_view", BranchIdentity.view("items_view"), "other_view", BranchIdentity.view("other_view")),
            dataset.output()
        );
        assertEquals(new DatasetExpansionChain.Step.Other(), DatasetExpansionChain.step(twoBranches));

        LinkedHashMap<String, LogicalPlan> one = new LinkedHashMap<>();
        one.put("ds", dataset);
        BranchPlan notAView = new BranchPlan(dataset.source(), one, Map.of("ds", BranchIdentity.dataset("ds")), dataset.output());
        assertEquals(new DatasetExpansionChain.Step.Other(), DatasetExpansionChain.step(notAView));
    }

    /** A plan whose root is the expansion is checked too. Nothing above it limits the rows, so the limit below is refused. */
    public void testPlanRootedAtTheExpansion() {
        DatasetNestedExpand expand = analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items").collect(DatasetNestedExpand.class).getFirst();
        assertEquals(
            List.of(
                "[LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2 comes right after the "
                    + "expansion, with no WHERE between the two limits"
            ),
            refusals(expand)
        );
    }

    /** A command the optimizer made has no text of its own, so the reason names its kind. */
    public void testCommandWithoutTextIsNamedByItsKind() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items").transformUp(
            DatasetNestedExpand.class,
            expand -> expand.replaceChild(new Limit(Source.EMPTY, new Literal(Source.EMPTY, 2, DataType.INTEGER), expand.child()))
        );
        assertEquals(
            List.of(
                "[Limit] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2 comes right after the "
                    + "expansion, with no WHERE between the two limits"
            ),
            refusals(plan)
        );
    }

    /**
     * A projection below the expansion names the column to expand, so it refers to it. It only passes the column on, so it
     * does not count as reading it.
     */
    public void testProjectionThatPassesTheColumnOnDoesNotReadIt() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items").transformUp(
            DatasetNestedExpand.class,
            expand -> expand.replaceChild(new Project(Source.EMPTY, expand.child(), expand.child().output()))
        );
        Project project = plan.collect(Project.class).getLast();
        assertTrue(project.references().contains(plan.collect(DatasetNestedExpand.class).getFirst().column()));
        assertEquals(List.of("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"), refusals(plan));
    }

    /** A projection that does not output the column to expand is a planner mistake. */
    public void testColumnBelowAProjectionThatDoesNotOutputIt() {
        Attribute items = new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD);
        Attribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> DatasetExpansionChain.columnBelow(List.of(id), items));
        assertThat(e.getMessage(), containsString("does not output [items"));
    }

    private static List<String> refusals(LogicalPlan plan) {
        Failures failures = new Failures();
        DatasetNestedExpand.checkCanMoveIntoScan(plan, failures);
        return failures.failures().stream().map(Failure::message).toList();
    }

    private LogicalPlan analyze(String query) {
        TransportVersion version = minimumVersion.supports(NestedExpand.VERSION) ? minimumVersion : NestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }
}
