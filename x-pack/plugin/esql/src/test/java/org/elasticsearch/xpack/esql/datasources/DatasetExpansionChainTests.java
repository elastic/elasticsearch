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
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.tree.EsqlNodeSubclassTests;
import org.junit.Before;

import java.io.IOException;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasItem;

/**
 * How {@link DatasetExpansionChain} classifies the commands between a dataset's expansion and the dataset, on plans the
 * optimizer would not make. The datasets are those of {@link AnalyzerNestedExpandDatasetTests}.
 */
public class DatasetExpansionChainTests extends AbstractLogicalPlanOptimizerTests {

    /** One sample per command the logical classifier accepts, and some it does not. */
    private static final List<String> SAMPLES = List.of(
        "WHERE id == \"1\"",
        "EVAL x = CONCAT(id, \"a\")",
        "DISSECT id \"%{a} %{b}\"",
        "GROK id \"%{WORD:a}\"",
        "URI_PARTS u = id",
        "USER_AGENT ua = id",
        "REGISTERED_DOMAIN rd = id",
        "IP_LOCATION g = TO_IP(id)",
        "KEEP id, items",
        "DROP events",
        "RENAME id AS x",
        "LIMIT 5",
        "SAMPLE 0.5",
        "MV_EXPAND id",
        "SORT id | LIMIT 5",
        "LIMIT 2 BY id",
        "NESTED_EXPAND events"
    );

    public DatasetExpansionChainTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * The coordinator classifies the logical commands between a dataset's expansion and the dataset. The rule that moves the
     * expansion classifies their physical forms. The two classifiers are written separately, so this maps each sample command
     * with the production mapper and checks that both give the same kind of step.
     */
    public void testBothClassifiersGiveTheSameStep() throws IOException {
        Set<Class<?>> accepted = new HashSet<>();
        for (String command : SAMPLES) {
            LogicalPlan plan = optimizeWithoutVerification(logicalOptimizerCtx, analyze("FROM ds | " + command + " | NESTED_EXPAND items"));
            plan.forEachDown(node -> {
                DatasetExpansionChain.Step logical = DatasetExpansionChain.step(node);
                PhysicalPlan mapped = LocalMapper.INSTANCE.map(node);
                DatasetExpansionChain.Step physical = DatasetExpansionChain.step(mapped);
                assertEquals(command + ": " + node.nodeName() + " as " + mapped.nodeName(), logical.getClass(), physical.getClass());
                if (logical instanceof DatasetExpansionChain.Step.Other == false) {
                    accepted.add(node.getClass());
                }
            });
        }
        // Each concrete command of an accepted kind needs a sample above, so that its physical form is checked too
        Set<String> missing = new TreeSet<>();
        for (Class<?> base : List.of(RegexExtract.class, CompoundOutputEval.class)) {
            for (Class<?> subclass : EsqlNodeSubclassTests.subclassesOf(base)) {
                if (Modifier.isAbstract(subclass.getModifiers()) == false && accepted.contains(subclass) == false) {
                    missing.add(subclass.getSimpleName());
                }
            }
        }
        assertThat(missing, empty());
    }

    /**
     * A request filter keeps a view as a merge of one branch, such as {@code FROM items_view} over {@code FROM ds}. The
     * expansion cannot move through that merge, and the refusal names the view. Without the merge the same plan reaches the
     * dataset and is not refused.
     */
    public void testAViewKeptAsAMergeIsNamed() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items");
        assertEquals(List.of(), refusals(plan));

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
            expand -> expand.replaceChild(new Sample(Source.EMPTY, new Literal(Source.EMPTY, 0.5, DataType.DOUBLE), expand.child()))
        );
        assertEquals(List.of("[Sample] cannot run before [NESTED_EXPAND items] on a dataset"), refusals(plan));
    }

    /** A limit is named by the rows it keeps, whatever its text, as the optimizer's copies of limits keep another's text. */
    public void testLimitIsNamedByItsRows() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items").transformUp(
            DatasetNestedExpand.class,
            expand -> expand.replaceChild(new Limit(Source.EMPTY, new Literal(Source.EMPTY, 2, DataType.INTEGER), expand.child()))
        );
        assertEquals(
            List.of(
                "[LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset unless a LIMIT of at most 2 comes right after the "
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
        assertThat(project.references(), hasItem(plan.collect(DatasetNestedExpand.class).getFirst().column()));
        assertEquals(List.of(), refusals(plan));
    }

    /** A projection that does not output the column to expand is a planner mistake. */
    public void testColumnBelowAProjectionThatDoesNotOutputIt() {
        Attribute items = new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD);
        Attribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> DatasetExpansionChain.columnBelow(List.of(id), items));
        assertThat(e.getMessage(), containsString("does not output [items"));
    }

    /**
     * {@code COMPLETION}, {@code RERANK} and {@code DENSE_VECTOR} after an expansion of a dataset are refused, also when other
     * commands sit between them and the expansion.
     */
    public void testInferenceAfterTheExpansionIsRefused() {
        LogicalPlan expanded = analyze("FROM ds | NESTED_EXPAND items | KEEP id | LIMIT 5");
        Attribute id = expanded.output().getFirst();
        LogicalPlan completion = new Completion(
            new Source(1, 52, "COMPLETION c = id"),
            expanded,
            Literal.keyword(Source.EMPTY, "completion-inference-id"),
            Literal.integer(Source.EMPTY, 10),
            id,
            new ReferenceAttribute(Source.EMPTY, "c", DataType.KEYWORD)
        );
        assertEquals(List.of("[COMPLETION c = id] after [NESTED_EXPAND items] over a dataset is not supported yet"), refusals(completion));
        LogicalPlan rerank = new Rerank(
            new Source(1, 52, "RERANK \"q\" ON id"),
            expanded,
            Literal.keyword(Source.EMPTY, "reranking-inference-id"),
            Literal.integer(Source.EMPTY, 10),
            Literal.keyword(Source.EMPTY, "q"),
            List.of(new Alias(Source.EMPTY, "id", id)),
            new ReferenceAttribute(Source.EMPTY, "_score", DataType.DOUBLE)
        );
        assertEquals(List.of("[RERANK \"q\" ON id] after [NESTED_EXPAND items] over a dataset is not supported yet"), refusals(rerank));
        LogicalPlan denseVector = new DenseVector(
            new Source(1, 52, "DENSE_VECTOR ON id"),
            expanded,
            Literal.integer(Source.EMPTY, 10),
            List.of(id)
        );
        assertEquals(
            List.of("[DENSE_VECTOR ON id] after [NESTED_EXPAND items] over a dataset is not supported yet"),
            refusals(denseVector)
        );
        // Without the expansion below, none is refused here
        LogicalPlan plain = analyze("FROM ds | KEEP id | LIMIT 5");
        assertEquals(List.of(), refusals(completion.replaceChildrenSameSize(List.of(plain))));
        assertEquals(List.of(), refusals(rerank.replaceChildrenSameSize(List.of(plain))));
        assertEquals(List.of(), refusals(denseVector.replaceChildrenSameSize(List.of(plain))));
    }

    /**
     * A dataset of thousands of columns and an expansion of thousands of element fields. When several columns clash, the
     * reported one is the same as on a narrow dataset: the first element field in the expansion's order, then the first
     * column in the dataset's order, whether its name as given or its name in the file matches.
     */
    public void testWideDatasetAndExpansion() {
        int width = 5000;
        DatasetNestedExpand expand = analyze("FROM ds | NESTED_EXPAND items").collect(DatasetNestedExpand.class).getFirst();
        List<Attribute> expanded = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < width; i++) {
            expanded.add(new ReferenceAttribute(Source.EMPTY, "items.f" + i, DataType.KEYWORD));
            paths.add("f" + i);
        }
        List<String> schema = new ArrayList<>(List.of("id", "items"));
        for (int i = 0; i < width; i++) {
            schema.add("c" + i);
        }

        assertNull(check(expand, expanded, paths, schema, Map.of()));

        // items.f3000 is the first column, but items.f10 comes first in the expansion. c7 is items.f10 in the file, and comes
        // before the column named items.f10
        List<String> clashing = new ArrayList<>(schema);
        clashing.addFirst("items.f3000");
        clashing.add("items.f10");
        assertEquals(
            "[NESTED_EXPAND items] cannot add the column [items.f10]: its name in the dataset is [items.f10], "
                + "which the column [c7] also uses",
            check(expand, expanded, paths, clashing, Map.of("c7", "items.f10")).message()
        );

        // The column to expand does not clash with itself, only with c4000, which is items in the file
        assertEquals(
            "[NESTED_EXPAND items] cannot expand [items]: its name in the dataset is [items], which the column [c4000] also uses",
            check(expand, expanded, paths, schema, Map.of("c4000", "items")).message()
        );
    }

    private static Failure check(
        DatasetNestedExpand expand,
        List<Attribute> expanded,
        List<String> paths,
        List<String> schema,
        Map<String, String> renames
    ) {
        return DatasetExpansionChain.check(
            expand,
            expand.column(),
            expanded,
            paths,
            expand.child(),
            DatasetExpansionChain.rowsNeededAbove(null),
            plan -> plan instanceof ExternalRelation
                ? new DatasetExpansionChain.Step.Dataset(schema, plan.output(), renames)
                : DatasetExpansionChain.step(plan)
        );
    }

    private static List<String> refusals(LogicalPlan plan) {
        Failures failures = new Failures();
        DatasetNestedExpand.checkPlan(plan, failures);
        return failures.failures().stream().map(Failure::message).toList();
    }

    private LogicalPlan analyze(String query) {
        TransportVersion version = minimumVersion.supports(DatasetNestedExpand.VERSION) ? minimumVersion : DatasetNestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }
}
