/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumns;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.GrokExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_SEARCH_STATS;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * The datasets are those of {@link AnalyzerNestedExpandDatasetTests}. A plan here is what a node that reads the dataset makes
 * of the coordinator's optimized plan: mapped by {@link LocalMapper} and run through the whole local physical optimizer, whose
 * last rule is the one tested. Each plan the coordinator refuses is shown refused there and left unchanged by the rule, so
 * that the two stay one list.
 */
public class PushNestedExpandToExternalSourceTests extends AbstractLogicalPlanOptimizerTests {

    public PushNestedExpandToExternalSourceTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * The scan holds the column with exactly the field the query reads, the limit's copy below the expansion reaches the
     * scan, and the limit above stays and counts element rows.
     * {@snippet lang="text" :
     * ProjectExec[[id{r}#1, items.sku{r}#2]]
     * \_LimitExec[5[INTEGER]]
     *   \_LimitExec[5[INTEGER]]
     *     \_ExternalSourceExec[id{r}#1, items.sku{r}#2][expand=items]
     * }
     */
    public void testColumnIsReplacedByItsElementColumns() {
        LogicalPlan analyzed = analyze("FROM ds | NESTED_EXPAND items | LIMIT 5 | KEEP id, items.sku");
        PhysicalPlan plan = localPlan(analyzed);

        assertMoved(plan);
        ExternalSourceExec scan = scan(plan);
        assertThat(names(scan.output()), contains("id", "items.sku"));
        assertThat(scan.expandedColumns(), equalTo(List.of(items(analyzed).retainLeaves(p -> p.equals("_element.sku")))));
        assertThat(scan.pushedLimit(), equalTo(5));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** Without any element column the scan still holds the column to expand, with no field, and nothing is folded. */
    public void testNoElementColumns() {
        for (String tail : List.of("KEEP id", "STATS c = COUNT(*) BY id")) {
            ExternalSourceExec scan = scan(localPlan(analyze("FROM ds | NESTED_EXPAND items | " + tail)));
            assertThat(tail, names(scan.output()), contains("id"));
            assertThat(tail, expanded(scan).name(), equalTo("items"));
            assertThat(tail, expanded(scan).element().children().keySet(), empty());
        }
        PhysicalPlan count = localPlan(analyze("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*)"));
        assertMoved(count);
        as(count.collect(AggregateExec.class).getLast().child(), ExternalSourceExec.class);
        assertThat(scan(count).output(), empty());
        assertThat(expanded(scan(count)).name(), equalTo("items"));
    }

    /**
     * A count over the expansion counts elements, which the file statistics do not hold. On the coordinator the aggregate is
     * over the expansion and not over the relation, so the files are discovered; on the node the statistics fold sees the
     * expansion and not the scan. The same count without the expansion is answered from the statistics in both places.
     */
    public void testCountOverTheExpansionIsNotAnsweredFromStatistics() {
        FormatReaderRegistry counting = registry(new CountingReader());

        PhysicalPlan direct = coordinatorPlan(analyze("FROM ds | STATS c = COUNT(*)"));
        assertTrue(ComputeService.canSkipSplitDiscovery(direct, counting));
        PhysicalPlan directNode = nodePlan(direct, counting);
        assertThat(directNode.collect(ExternalSourceExec.class), empty());
        assertThat(directNode.collect(LocalSourceExec.class), hasSize(1));

        PhysicalPlan expanding = coordinatorPlan(analyze("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*)"));
        assertThat(expanding.collect(FragmentExec.class).getFirst().fragment().collect(DatasetNestedExpand.class), hasSize(1));
        assertFalse(ComputeService.canSkipSplitDiscovery(expanding, counting));
        PhysicalPlan node = nodePlan(expanding, counting);
        assertThat(node.collect(LocalSourceExec.class), empty());
        assertThat(expanded(scan(node)).name(), equalTo("items"));
    }

    /**
     * A list, a map and a name two fields share inside the element stay columns, but the scan does not ask the reader for
     * them, so the request is one the reader takes. The reader, as agreed with it, returns such a column null in every
     * element row.
     */
    public void testElementColumnsWithoutValuesAreNotRequested() {
        ExternalSourceExec ds = scan(localPlan(analyze("FROM ds | NESTED_EXPAND items")));
        assertThat(
            names(ds.output()),
            contains("id", "events", "codes", "grid", "attrs", "odd", "items.dims.w", "items.parts", "items.qty", "items.sku", "items.tags")
        );
        assertThat(expanded(ds).element().children().keySet(), containsInAnyOrder("dims", "qty", "sku"));
        assertThat(ExpansionRequest.of(expanded(ds)).children().keySet(), contains("items.dims.w", "items.qty", "items.sku"));

        ExternalSourceExec dots = scan(localPlan(analyze("FROM ds_dots | NESTED_EXPAND items | KEEP items.a.b")));
        assertThat(names(dots.output()), contains("items.a.b"));
        assertThat(expanded(dots).element().children().keySet(), empty());
    }

    /**
     * The built scan for a list child, a map child and a path two fields share: each is a scan column below the expanded
     * column that the description does not hold, which the scan's own check allows.
     */
    public void testScanKeepsColumnsTheDescriptionDoesNotHold() {
        for (String query : List.of(
            "FROM ds | NESTED_EXPAND items | KEEP items.parts",
            "FROM ds | NESTED_EXPAND items | KEEP items.tags",
            "FROM ds_dots | NESTED_EXPAND items | KEEP items.a.b"
        )) {
            ExternalSourceExec scan = scan(localPlan(analyze(query)));
            String column = query.substring(query.lastIndexOf(' ') + 1);
            assertThat(query, names(scan.output()), contains(column));
            assertThat(query, expanded(scan).element().children().keySet(), empty());
            ExpandedColumns.check(scan.expandedColumns(), scan.output(), scan.declaredReadSpec().renames());
        }
    }

    /** Commands that work on one row at a time run on the element rows instead. */
    public void testCommandsBetweenStay() {
        Map<String, Class<? extends PhysicalPlan>> commands = Map.of(
            "EVAL x = CONCAT(id, \"a\")",
            EvalExec.class,
            "DISSECT id \"%{a} %{b}\"",
            DissectExec.class,
            "GROK id \"%{WORD:a}\"",
            GrokExec.class,
            "URI_PARTS u = id",
            UriPartsExec.class,
            "KEEP id, items",
            PhysicalPlan.class,
            "DROP events, codes",
            PhysicalPlan.class,
            "RENAME id AS x",
            PhysicalPlan.class
        );
        commands.forEach((command, type) -> {
            LogicalPlan analyzed = analyze("FROM ds | " + command + " | NESTED_EXPAND items");
            PhysicalPlan plan = localPlan(analyzed);
            assertMoved(plan);
            assertThat(command, plan.collect(type), not(empty()));
            assertThat(command, plan.output(), equalTo(analyzed.output()));
            ExpansionRequest.of(expanded(scan(plan)));
        });
    }

    /**
     * A filter on an element column stays above the scan; one on the row's own column was below the expansion and reached
     * the scan before the expansion did.
     */
    public void testFiltersOnBothSides() {
        PhysicalPlan plan = localPlan(analyze("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" AND items.qty > 1 | KEEP id, items.sku"));
        assertMoved(plan);
        FilterExec above = plan.collect(FilterExec.class).getFirst();
        assertThat(names(above.references().stream().toList()), contains("items.qty"));
        ExternalSourceExec scan = as(above.child(), ExternalSourceExec.class);
        assertThat(scan.pushedExpressions(), hasSize(1));
        assertThat(names(scan.pushedExpressions().getFirst().references().stream().toList()), contains("id"));
        assertThat(names(scan.output()), contains("id", "items.qty", "items.sku"));
    }

    /**
     * The scan finds columns by their names in the file, so it reads the column under the name it has there, and the
     * query's name comes from a projection right above the scan.
     * {@snippet lang="text" :
     * AggregateExec[[i.sku{r}#1],[COUNT(*) AS c, i.sku{r}#1]]
     * \_ProjectExec[[items.sku{r}#2 AS i.sku#1]]
     *   \_ExternalSourceExec[items.sku{r}#2][expand=items]
     * }
     */
    public void testRenamedColumn() {
        LogicalPlan analyzed = analyze("FROM ds | RENAME items AS i | NESTED_EXPAND i | STATS c = COUNT(*) BY i.sku");
        PhysicalPlan plan = localPlan(analyzed);

        assertMoved(plan);
        ExternalSourceExec scan = scan(plan);
        assertThat(names(scan.output()), contains("items.sku"));
        assertThat(expanded(scan).name(), equalTo("items"));
        ProjectExec rename = plan.collect(ProjectExec.class).stream().filter(p -> p.child() == scan).findFirst().orElseThrow();
        Alias alias = as(rename.projections().getFirst(), Alias.class);
        assertThat(alias.child(), equalTo(scan.output().getFirst()));
        assertThat(alias.name(), equalTo("i.sku"));
    }

    /** A declared column can have another name in the file, and the scan uses that one. */
    public void testColumnWithAnotherNameInTheFile() {
        LogicalPlan analyzed = withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"), Map.of("items", "stuff"));
        PhysicalPlan plan = localPlan(analyzed);
        ExternalSourceExec scan = scan(plan);
        assertThat(expanded(scan).name(), equalTo("stuff"));
        assertThat(names(scan.output()), contains("id", "stuff.sku"));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** A limit that is no smaller than the one on the element rows does not decide which they are. */
    public void testLimitBeforeThatIsLargeEnough() {
        for (String query : List.of(
            "FROM ds | LIMIT 5 | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 10 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items | LIMIT 5"
        )) {
            PhysicalPlan plan = localPlan(analyze(query));
            assertMoved(plan);
            plan.forEachDown(LimitExec.class, limit -> assertThat(query, limit.limit().fold(FoldContext.small()), equalTo(5)));
        }
    }

    /** The optimizer merges such limits, so this plan is only mapped, and the rule alone runs. */
    public void testLargerLimitBefore() {
        PhysicalPlan plan = applyRule(LocalMapper.INSTANCE.map(analyze("FROM ds | LIMIT 10 | NESTED_EXPAND items | LIMIT 5")));
        assertMoved(plan);
        assertThat(plan.collect(LimitExec.class).stream().map(l -> l.limit().fold(FoldContext.small())).toList(), hasItem(10));
    }

    /**
     * Today's answer to a query that reads nothing before the expansion: the optimizer leaves the expansion above the empty
     * input, and the coordinator refuses it as every other dataset expansion for now, with no reason of its own.
     */
    public void testNoRowsBefore() {
        for (String query : List.of(
            "FROM ds | LIMIT 0 | NESTED_EXPAND items",
            "FROM ds | LIMIT 0 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items"
        )) {
            LogicalPlan analyzed = analyze(query);
            VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyzed));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"));
            assertThat(query, e.getMessage(), not(containsString("cannot")));
        }
    }

    /** Each element row of a file row carries that row's reference, so the scan keeps both the reference and its position. */
    public void testRecordRefIsKept() {
        Attribute recordRef = new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.RECORD_REF, DataType.LONG);
        Attribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ds.parquet",
            "parquet",
            List.of(id, DatasetExpansionFixtures.itemsColumn(), recordRef),
            Map.of(),
            Map.of(),
            null
        );
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan);
        PhysicalPlan before = new ProjectExec(Source.EMPTY, new LimitExec(Source.EMPTY, expand, literal(5), null), expand.output());
        PhysicalPlan plan = localOptimizer().localOptimize(before);

        assertMoved(plan);
        ExternalSourceExec expanding = scan(plan);
        // Every reader emits the row position last, so the element columns come before it
        assertThat(names(expanding.output()), contains("id", FileMetadataColumns.RECORD_REF, "items.qty", "_rowPosition"));
        assertThat(expanding.expandedColumns(), equalTo(List.of(DatasetExpansionFixtures.ITEMS)));
        assertThat(plan.output(), equalTo(expand.output()));
    }

    /** Once moved there is nothing left to move, and a plan it cannot move it leaves as it is. */
    public void testIdempotent() {
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ds.parquet",
            "parquet",
            List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD), DatasetExpansionFixtures.itemsColumn()),
            Map.of(),
            Map.of(),
            null
        );
        PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(scan), literal(5), null);
        PhysicalPlan once = applyRule(plan);
        assertNotEquals(plan, once);
        assertMoved(once);
        assertEquals(once, applyRule(once));

        PhysicalPlan refused = fragmentPlan(analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5"));
        assertThat(refused.collect(DatasetNestedExpandExec.class), hasSize(1));
        assertSame(refused, applyRule(refused));
    }

    /**
     * The scan below already expands {@code tags}. Moving {@code items} into it would replace {@code tags}, so the plan stays
     * as it is.
     */
    public void testScanThatAlreadyExpandsIsLeftAlone() {
        DatasetField tags = ExpandedColumnsFixtures.listOfStructs("tags", "code", DataType.KEYWORD);
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ds.parquet",
            "parquet",
            List.of(
                new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD),
                new ReferenceAttribute(Source.EMPTY, "tags.code", DataType.KEYWORD),
                DatasetExpansionFixtures.itemsColumn()
            ),
            Map.of(),
            Map.of(),
            null
        ).withExpandedColumns(List.of(tags));
        PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(scan), literal(5), null);
        assertSame(plan, applyRule(plan));
    }

    /**
     * Each of (a) to (d) in one plan: a filter on a file column reaches the scan, the limit's copy does too, the scan reads
     * only the element field the query uses, and the count over the element rows is not answered from file statistics.
     */
    public void testWholeLocalOptimization() {
        LogicalPlan analyzed = analyze(
            "FROM ds | NESTED_EXPAND items | WHERE id == \"1\" | LIMIT 7 | KEEP items.sku | STATS c = COUNT(*) BY items.sku"
        );
        PhysicalPlan plan = localPlan(analyzed);

        LimitExec top = as(plan, LimitExec.class);
        AggregateExec aggregate = as(top.child(), AggregateExec.class);
        LimitExec limit = as(aggregate.child(), LimitExec.class);
        assertThat(limit.limit().fold(FoldContext.small()), equalTo(7));
        LimitExec local = as(as(limit.child(), ExchangeExec.class).child(), LimitExec.class);
        LimitExec copy = as(local.child(), LimitExec.class);
        assertThat(local.limit().fold(FoldContext.small()), equalTo(7));
        assertThat(copy.limit().fold(FoldContext.small()), equalTo(7));
        ExternalSourceExec scan = as(copy.child(), ExternalSourceExec.class);
        assertThat(scan.expandedColumns(), equalTo(List.of(items(analyzed).retainLeaves(p -> p.equals("_element.sku")))));
        assertThat(names(scan.output()), contains("id", "items.sku"));
        assertThat(scan.pushedExpressions(), hasSize(1));
        assertThat(names(scan.pushedExpressions().getFirst().references().stream().toList()), contains("id"));
        assertThat(scan.pushedLimit(), equalTo(7));
    }

    public void testLimitBeforeIsRefused() {
        assertRefused(
            analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items"),
            "line 1:21: [LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused(analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 2] cannot run before");
        assertRefused(analyze("FROM ds | LIMIT 10 | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 5"), "[LIMIT 10] cannot run before");
        // The filter between the two limits can drop some of the ten rows
        assertRefused(analyze("FROM ds | LIMIT 10 | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 10] cannot run before");
    }

    public void testOtherCommandsBeforeAreRefused() {
        for (String command : List.of("SAMPLE 0.5", "MV_EXPAND id")) {
            assertRefused(
                analyze("FROM ds | " + command + " | NESTED_EXPAND items"),
                "[" + command + "] cannot run before [NESTED_EXPAND items]"
            );
        }
        for (String command : List.of("LIMIT 2 BY id", "LOOKUP JOIN ne_lookup ON id", "SORT id | LIMIT 5")) {
            assertCoordinatorRefuses(analyze("FROM ds | " + command + " | NESTED_EXPAND items"), "cannot run before [NESTED_EXPAND items]");
        }
    }

    /**
     * The analyzer's view compaction collapses a view over one dataset to the dataset when view boundaries are not kept, so
     * the expansion is moved as without the view.
     */
    public void testViewOverOneDataset() {
        LogicalPlan analyzed = AnalyzerNestedExpandDatasetTests.analyze(
            "FROM v | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5",
            version()
        );
        assertCoordinatorRefuses(analyzed, "line 1:28: NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]");
        PhysicalPlan plan = localPlan(analyzed);
        assertMoved(plan);
        assertThat(scan(plan).pushedLimit(), equalTo(5));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** The reason is the first command the expansion cannot move below, not a name of the dataset behind it. */
    public void testReasonIsTheFirstCommandTheExpansionCannotMoveBelow() {
        // The dataset's column items.sku would refuse the expansion too, if the walk got that far
        assertCoordinatorRefuses(
            analyze("FROM ds_dots | SAMPLE 0.5 | NESTED_EXPAND items | KEEP items.sku"),
            "[SAMPLE 0.5] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertCoordinatorRefuses(
            analyze("FROM ds | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items"),
            "[LOOKUP JOIN ne_lookup ON id] cannot run before [NESTED_EXPAND items] on a dataset"
        );
    }

    public void testTwoColumnsInOneChainAreRefused() {
        assertRefused(
            analyze("FROM ds | NESTED_EXPAND items | NESTED_EXPAND events"),
            "line 1:33: a query can expand one column of a dataset, not both [items] and [events]"
        );
    }

    /** Expansions in separate chains are each checked on their own, and none is refused for the other. */
    public void testExpansionsInSeparateChainsAreNotRefusedForEachOther() {
        List<String> queries = new ArrayList<>(
            List.of(
                "FROM ds | FORK (NESTED_EXPAND items | KEEP id, items.sku) (NESTED_EXPAND events | KEEP id)",
                "FROM ds | NESTED_EXPAND items | INLINE STATS c = COUNT(*) BY id | KEEP id, c, items.sku",
                "FROM ds | NESTED_EXPAND items | LOOKUP JOIN ne_lookup ON id",
                "FROM ds | NESTED_EXPAND items | WHERE id IN (FROM ne_orders | KEEP id)"
            )
        );
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled()) {
            queries.add("FROM ne_orders | LEFT OUTER JOIN (FROM ds | NESTED_EXPAND items | KEEP id, items.sku) ON id");
        }
        for (String query : queries) {
            VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyze(query)));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet"));
            assertThat(query, e.getMessage(), not(containsString("cannot")));
            assertThat(query, e.getMessage(), not(containsString("not both")));
        }
    }

    public void testColumnUsedElsewhereIsRefused() {
        assertRefused(
            analyze("FROM ds | WHERE items IS NOT NULL | NESTED_EXPAND items"),
            "[WHERE items IS NOT NULL] cannot use [items], which [NESTED_EXPAND items] expands"
        );
    }

    /** The scan finds columns by name, so it is refused whether or not the query reads the dataset's column. */
    public void testDatasetColumnNamedLikeAnElementFieldIsRefused() {
        String message = "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
            + "which the column [items.sku] also uses";
        for (String tail : List.of("", " | KEEP items.sku", " | STATS c = COUNT(*) BY items.sku")) {
            String expand = " | NESTED_EXPAND items" + tail;
            assertRefused(analyze("FROM ds_dots" + expand), message);
            // The second arm: the column's own name is another in the file, and only its name in the query is in the way
            assertRefused(withRenames(analyze("FROM ds_dots" + expand), Map.of("items.sku", "code")), message);
        }
        assertRefused(analyze("FROM ds_dots | WHERE items.sku > 1 | NESTED_EXPAND items | KEEP items.sku"), message);
        assertRefused(
            analyze("FROM ds_dots | RENAME items AS i | NESTED_EXPAND i | KEEP i.sku"),
            "[NESTED_EXPAND i] cannot add the column [i.sku]: its name in the dataset is [items.sku], "
                + "which the column [items.sku] also uses"
        );
        // The first arm: the column's name in the file is in the way
        assertRefused(
            withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.sku")),
            "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
                + "which the column [id] also uses"
        );
    }

    /** The reader would take a column the query reads under such a name for a field of the element, or refuse it. */
    public void testColumnReadBelowTheExpandedColumnIsRefused() {
        // Element sku is not read, and the scan would have read it for the dataset's column of that name
        assertRefused(
            analyze("FROM ds_dots | EVAL x = items.sku + 1 | NESTED_EXPAND items | KEEP x"),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [items.sku]: its name in the dataset is "
                + "[items.sku], which is below that of the expanded column"
        );
        // A filter that would be given to the reader on such a column
        assertRefused(
            withRenames(analyze("FROM ds | WHERE id == \"1\" | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.total")),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [id]: its name in the dataset is "
                + "[items.total], which is below that of the expanded column"
        );
    }

    public void testDatasetColumnWithTheExpandedColumnsNameIsRefused() {
        assertRefused(
            withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items")),
            "[NESTED_EXPAND items] cannot expand [items]: its name in the dataset is [items], which the column [id] also uses"
        );
    }

    /** A row between the commands has one column of each name. */
    public void testQueryColumnNamedLikeAnElementFieldIsRefused() {
        assertRefused(
            analyze("FROM ds | DISSECT id \"%{items.sku} %{b}\" | WHERE items.sku > b | NESTED_EXPAND items | KEEP items.sku"),
            "[NESTED_EXPAND items] adds a column [items.sku], so the query cannot use another column of that name before it"
        );
    }

    /** Every other expansion is refused because no reader expands a column yet. */
    public void testEveryOtherExpansionIsRefusedForNow() {
        assertCoordinatorRefuses(
            analyze("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"),
            "line 1:11: NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"
        );
    }

    /**
     * The coordinator refuses the plan with {@code message}, and the rule leaves it unchanged on a node that gets it anyway.
     */
    private void assertRefused(LogicalPlan analyzed, String message) {
        assertCoordinatorRefuses(analyzed, message);
        PhysicalPlan plan = fragmentPlan(analyzed);
        assertThat(message, plan.collect(DatasetNestedExpandExec.class), not(empty()));
    }

    private void assertCoordinatorRefuses(LogicalPlan analyzed, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> coordinatorOptimize(analyzed));
        assertThat(e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    private static void assertMoved(PhysicalPlan plan) {
        assertThat(plan.collect(DatasetNestedExpandExec.class), empty());
        List<ExternalSourceExec> scans = plan.collect(ExternalSourceExec.class);
        assertThat(scans, not(empty()));
        for (ExternalSourceExec scan : scans) {
            assertThat(names(scan.output()), not(hasItem(expanded(scan).name())));
            // The scan's column is one a reader can be asked to expand
            ExpansionRequest.of(expanded(scan));
        }
    }

    /** The column {@code items} of the dataset, as the analyzer bound it. */
    private static DatasetField items(LogicalPlan analyzed) {
        return analyzed.collect(DatasetNestedExpand.class).getFirst().column().field();
    }

    private LogicalPlan analyze(String query) {
        return AnalyzerNestedExpandDatasetTests.analyze(query, version());
    }

    private TransportVersion version() {
        return minimumVersion.supports(NestedExpand.VERSION) ? minimumVersion : NestedExpand.VERSION;
    }

    private LogicalPlan coordinatorOptimize(LogicalPlan analyzed) {
        return new LogicalPlanOptimizer(logicalOptimizerCtx).optimize(analyzed);
    }

    /**
     * The coordinator's optimization of the plan without the verification that refuses it, the coordinator's mapping, then
     * what a node that reads the dataset runs on each fragment, {@link PlannerUtils#localPlan}.
     */
    private PhysicalPlan localPlan(LogicalPlan analyzed) {
        return nodePlan(new Mapper().map(new Versioned<>(optimizeUnverified(analyzed), version())));
    }

    /** As {@link #localPlan}, for a plan the coordinator refuses before mapping: a node given the whole plan as its fragment. */
    private PhysicalPlan fragmentPlan(LogicalPlan analyzed) {
        return nodePlan(new FragmentExec(optimizeUnverified(analyzed)));
    }

    private LogicalPlan optimizeUnverified(LogicalPlan analyzed) {
        return new LogicalPlanOptimizer(logicalOptimizerCtx) {
            LogicalPlan withoutVerification() {
                return execute(analyzed);
            }
        }.withoutVerification();
    }

    /**
     * The coordinator's optimization, without the verification that refuses every expansion for now, and its mapping, of a
     * plan over {@code ds} whose relation is given file statistics that count its rows.
     */
    private PhysicalPlan coordinatorPlan(LogicalPlan analyzed) {
        LogicalPlan withStatistics = optimizeUnverified(analyzed).transformUp(
            ExternalRelation.class,
            r -> new ExternalRelation(
                r.source(),
                r.sourcePath(),
                withRowCount(r.metadata()),
                r.output(),
                r.fileList(),
                r.schemaMap(),
                r.datasetName(),
                r.metadataFields(),
                r.declaredReadSpec()
            )
        );
        return new Mapper().map(new Versioned<>(withStatistics, version()));
    }

    private static SourceMetadata withRowCount(SourceMetadata metadata) {
        return new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return metadata.schema();
            }

            @Override
            public String sourceType() {
                return metadata.sourceType();
            }

            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            }
        };
    }

    private static PhysicalPlan nodePlan(PhysicalPlan plan) {
        return nodePlan(plan, registry());
    }

    private static PhysicalPlan nodePlan(PhysicalPlan plan, FormatReaderRegistry registry) {
        return PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            TEST_CFG,
            FoldContext.small(),
            plan,
            TEST_SEARCH_STATS,
            registry,
            List.of(),
            null
        );
    }

    private static LocalPhysicalPlanOptimizer localOptimizer() {
        return new LocalPhysicalPlanOptimizer(context());
    }

    private static PhysicalPlan applyRule(PhysicalPlan plan) {
        return new PushNestedExpandToExternalSource().apply(plan, context());
    }

    private static FormatReaderRegistry registry() {
        return registry(new FilteringReader());
    }

    private static FormatReaderRegistry registry(FilteringReader reader) {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);
        return registry;
    }

    private static LocalPhysicalOptimizerContext context() {
        return new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            TEST_CFG,
            FoldContext.small(),
            TEST_SEARCH_STATS,
            new ExternalOptimizerContext(registry())
        );
    }

    private static LogicalPlan withRenames(LogicalPlan plan, Map<String, String> renames) {
        return plan.transformUp(
            ExternalRelation.class,
            r -> new ExternalRelation(
                r.source(),
                r.sourcePath(),
                r.metadata(),
                r.output(),
                r.fileList(),
                r.schemaMap(),
                r.datasetName(),
                r.metadataFields(),
                DeclaredReadSpec.of(renames)
            )
        );
    }

    private static ExternalSourceExec scan(PhysicalPlan plan) {
        return plan.collect(ExternalSourceExec.class).getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static Literal literal(int value) {
        return new Literal(Source.EMPTY, value, DataType.INTEGER);
    }

    /**
     * A stand-in for the dataset's reader in the local optimizer: it takes every filter it is offered, which is all the
     * rules ask of it here. Reading is not part of these tests.
     */
    private static class FilteringReader implements NoConfigFormatReader {
        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return filters -> new FilterPushdownSupport.PushdownResult("opaque", filters, List.of());
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "parquet";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }

    /** As {@link FilteringReader}, and answers an ungrouped count from the file statistics. */
    private static class CountingReader extends FilteringReader {
        @Override
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return (aggregates, groupings) -> groupings.isEmpty() && aggregates.stream().allMatch(Count.class::isInstance)
                ? AggregatePushdownSupport.Pushability.YES
                : AggregatePushdownSupport.Pushability.NO;
        }
    }

    /** The scan's one column to expand: the rule moves one expansion into a scan. */
    private static DatasetField expanded(ExternalSourceExec scan) {
        assertThat(scan.expandedColumns(), hasSize(1));
        return scan.expandedColumns().getFirst();
    }
}
