/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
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
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionRefusalTests;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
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
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalFieldExtractExec;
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
import org.hamcrest.Matcher;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_SEARCH_STATS;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests.withRenames;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * The datasets are those of {@link AnalyzerNestedExpandDatasetTests}. A plan here is what a node that reads the dataset makes
 * of the coordinator's optimized plan. It is mapped by {@link LocalMapper} and runs through the whole local physical
 * optimizer, which runs the rule under test after its pushdowns.
 * <p>
 * {@link DatasetExpansionRefusalTests} has the plans the coordinator refuses with a reason. Most of them are also checked
 * here, on a node that gets them anyway: the node refuses each too, in most cases with the coordinator's reason.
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
     * The scan expands {@code items} with only the field the query reads, {@code sku}. The copy of the limit below the
     * expansion reaches the scan. The limit above stays and counts element rows.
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
        assertThat(scan.expandedColumns(), equalTo(List.of(items(analyzed).withChildFields(p -> p.equals("sku")))));
        assertThat(scan.pushedLimit(), equalTo(5));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** With no element column, the scan still expands {@code items}, with no field. A count still reads the scan. */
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
     * A count over the expansion counts elements, and the file statistics hold no element counts. On the coordinator the
     * aggregate is over the expansion, not the relation, so the files are discovered. On the node the statistics fold sees
     * the expansion, not the scan. The same count without the expansion is answered from the statistics in both places.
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
     * A list, a map, or a path that two fields share inside the element is no scan column, and the scan does not ask the
     * reader for it. An eval right above the scan makes it null, under the element column's own name, id and type.
     */
    public void testElementColumnsWithoutValuesAreNotRequested() {
        LogicalPlan analyzed = analyze("FROM ds | NESTED_EXPAND items");
        PhysicalPlan plan = localPlan(analyzed);
        ExternalSourceExec ds = scan(plan);
        assertThat(names(ds.output()), contains("id", "events", "codes", "grid", "attrs", "odd", "items.dims.w", "items.qty", "items.sku"));
        assertThat(expanded(ds).element().children().keySet(), containsInAnyOrder("dims", "qty", "sku"));
        assertThat(ExpansionRequest.of(expanded(ds)).children().keySet(), contains("items.dims.w", "items.qty", "items.sku"));
        assertNullAboveTheScan(plan, analyzed, List.of("items.parts", "items.tags"));
        assertThat(plan.output(), equalTo(analyzed.output()));

        LogicalPlan keepDots = analyze("FROM ds_dots | NESTED_EXPAND items | KEEP items.a.b");
        PhysicalPlan dots = localPlan(keepDots);
        assertThat(scan(dots).output(), empty());
        assertThat(expanded(scan(dots)).element().children().keySet(), empty());
        assertNullAboveTheScan(dots, keepDots, List.of("items.a.b"));
    }

    /** A query that keeps only an element column the reader cannot read reads no column, and still one row per element. */
    public void testScanReadsNoColumnTheDescriptionDoesNotHold() {
        for (String query : List.of(
            "FROM ds | NESTED_EXPAND items | KEEP items.parts",
            "FROM ds | NESTED_EXPAND items | KEEP items.tags",
            "FROM ds_dots | NESTED_EXPAND items | KEEP items.a.b"
        )) {
            LogicalPlan analyzed = analyze(query);
            PhysicalPlan plan = localPlan(analyzed);
            ExternalSourceExec scan = scan(plan);
            String column = query.substring(query.lastIndexOf(' ') + 1);
            assertThat(query, scan.output(), empty());
            assertThat(query, expanded(scan).name(), equalTo("items"));
            assertThat(query, expanded(scan).element().children().keySet(), empty());
            assertNullAboveTheScan(plan, analyzed, List.of(column));
            assertThat(query, names(plan.output()), contains(column));
        }
    }

    /** The eval right above the scan gives each of {@code names} as a null of the type the analyzed query has for it. */
    private static void assertNullAboveTheScan(PhysicalPlan plan, LogicalPlan analyzed, List<String> names) {
        EvalExec eval = plan.collect(EvalExec.class)
            .stream()
            .filter(e -> e.child() instanceof ExternalSourceExec)
            .findFirst()
            .orElseThrow();
        assertThat(eval.fields().stream().map(Alias::name).toList(), equalTo(names));
        for (Alias alias : eval.fields()) {
            Attribute inQuery = analyzed.output().stream().filter(a -> a.id().equals(alias.id())).findFirst().orElseThrow();
            assertThat(alias.name(), alias.child(), equalTo(new Literal(Source.EMPTY, null, inQuery.dataType())));
            assertThat(alias.name(), alias.dataType(), equalTo(inQuery.dataType()));
        }
    }

    /** Commands between FROM and NESTED_EXPAND that work one row at a time stay. After the move they run on element rows. */
    public void testCommandsBetweenStay() {
        Map<String, Class<? extends PhysicalPlan>> commands = Map.of(
            "EVAL x = CONCAT(id, \"a\")",
            EvalExec.class,
            "DISSECT id \"%{a} %{b}\"",
            DissectExec.class,
            "GROK id \"%{WORD:a}\"",
            GrokExec.class,
            "URI_PARTS u = id",
            UriPartsExec.class
        );
        commands.forEach((command, type) -> {
            PhysicalPlan plan = assertMovedWith(command);
            assertThat(command, plan.collect(type), not(empty()));
        });
        // What a projection did shows in the output, which assertMovedWith checks
        for (String projection : List.of("KEEP id, items", "DROP events, codes", "RENAME id AS x")) {
            assertMovedWith(projection);
        }
    }

    /** Moves the expansion of {@code FROM ds | <command> | NESTED_EXPAND items} into the scan, with the query's output. */
    private PhysicalPlan assertMovedWith(String command) {
        LogicalPlan analyzed = analyze("FROM ds | " + command + " | NESTED_EXPAND items");
        PhysicalPlan plan = localPlan(analyzed);
        assertMoved(plan);
        assertThat(command, plan.output(), equalTo(analyzed.output()));
        ExpansionRequest.of(expanded(scan(plan)));
        return plan;
    }

    /**
     * The filter on {@code id}, a file column, moves below the expansion and reaches the scan. The filter on
     * {@code items.qty}, an element field, stays above the scan.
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
     * The scan finds columns by their names in the file. So it reads {@code items.sku}, and a projection right above the
     * scan gives it the query's name, {@code i.sku}.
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

    /**
     * A node that reads the dataset gets the fragment over the wire. The expansion it reads back, under a limit and a rename,
     * still moves into the scan, and an element column that is a list keeps its place in the query's output.
     */
    public void testFragmentReadBackFromTheWireMoves() {
        LogicalPlan analyzed = analyze("FROM ds | RENAME items AS i | NESTED_EXPAND i | LIMIT 5 | KEEP id, i.sku, i.parts");
        PhysicalPlan mapped = new Mapper().map(new Versioned<>(optimizeUnverified(analyzed), version()));
        List<DatasetNestedExpand> sent = new ArrayList<>();
        PhysicalPlan received = mapped.transformUp(FragmentExec.class, fragment -> {
            LogicalPlan copy = serializeDeserialize(
                fragment.fragment(),
                PlanStreamOutput::writeNamedWriteable,
                in -> in.readNamedWriteable(LogicalPlan.class)
            );
            fragment.fragment().forEachDown(DatasetNestedExpand.class, sent::add);
            // A limit reads back without knowing it was copied below the expansion, so only the expansion itself is compared
            List<DatasetNestedExpand> readBack = copy.collect(DatasetNestedExpand.class);
            assertThat(readBack, hasSize(sent.size()));
            for (int i = 0; i < sent.size(); i++) {
                assertThat(readBack.get(i).replaceChild(sent.get(i).child()), equalTo(sent.get(i)));
            }
            return fragment.withFragment(copy);
        });
        assertThat(sent, hasSize(1));
        PhysicalPlan plan = nodePlan(received);

        assertMoved(plan);
        ExternalSourceExec scan = scan(plan);
        assertThat(expanded(scan).name(), equalTo("items"));
        // A list below the element is not read, so the scan has no column for it
        assertThat(names(scan.output()), contains("id", "items.sku"));
        assertThat(scan.pushedLimit(), equalTo(5));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** A declared rename gives {@code items} the name {@code stuff} in the file. The scan uses the file's name. */
    public void testColumnWithAnotherNameInTheFile() {
        LogicalPlan analyzed = withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"), Map.of("items", "stuff"));
        PhysicalPlan plan = localPlan(analyzed);
        ExternalSourceExec scan = scan(plan);
        assertThat(expanded(scan).name(), equalTo("stuff"));
        assertThat(names(scan.output()), contains("id", "stuff.sku"));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /**
     * {@code ds_dots} has a column named {@code items.sku}, here {@code code} in the file, while {@code items} is {@code lst}.
     * The element field is {@code lst.sku} in the file, so the scan reads it under that name and not the column {@code code}.
     */
    public void testElementColumnNamedLikeARenamedColumn() {
        LogicalPlan analyzed = withRenames(
            analyze("FROM ds_dots | NESTED_EXPAND items | KEEP items.sku"),
            Map.of("items", "lst", "items.sku", "code")
        );
        PhysicalPlan plan = localPlan(analyzed);
        assertMoved(plan);
        ExternalSourceExec scan = scan(plan);
        assertThat(expanded(scan).name(), equalTo("lst"));
        assertThat(names(scan.output()), contains("lst.sku"));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /** A limit before the expansion that is at least the limit after it does not stop the move. Every limit ends up 5. */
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

    /** The logical optimizer would merge these limits, so the test only maps the plan and runs the rule alone. */
    public void testLargerLimitBefore() {
        PhysicalPlan plan = applyRule(LocalMapper.INSTANCE.map(analyze("FROM ds | LIMIT 10 | NESTED_EXPAND items | LIMIT 5")));
        assertMoved(plan);
        assertThat(plan.collect(LimitExec.class).stream().map(l -> l.limit().fold(FoldContext.small())).toList(), hasItem(10));
    }

    /**
     * With {@code LIMIT 0} before the expansion, nothing is read. The expansion is removed with its input, so the plan maps
     * to no rows on the coordinator, with the expansion's columns.
     */
    public void testNoRowsBefore() {
        for (String query : List.of(
            "FROM ds | LIMIT 0 | NESTED_EXPAND items",
            "FROM ds | LIMIT 0 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items",
            "FROM ds | LIMIT 0 | NESTED_EXPAND items | WHERE items.qty > 1 | KEEP id, items.sku"
        )) {
            LogicalPlan analyzed = analyze(query);
            LogicalPlan optimized = coordinatorOptimize(analyzed);
            assertThat(query, optimized.collect(DatasetNestedExpand.class), empty());
            assertThat(query, optimized.collect(ExternalRelation.class), empty());
            PhysicalPlan plan = new Mapper().map(new Versioned<>(optimized, version()));
            assertThat(query, plan.collect(LocalSourceExec.class), not(empty()));
            assertThat(query, plan.collect(FragmentExec.class), empty());
            assertThat(query, plan.output(), equalTo(analyzed.output()));
        }
    }

    /**
     * Every element row carries its file row's record reference. So the scan keeps the reference, and the row position that
     * renders it. The row position is added after the expansion moves, by the whole local optimization run here, and so comes
     * after the element columns.
     */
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
        // Every reader emits the row position last
        assertThat(names(expanding.output()), contains("id", FileMetadataColumns.RECORD_REF, "items.qty", "_rowPosition"));
        assertThat(expanding.expandedColumns(), equalTo(List.of(ExpandedColumnsFixtures.itemsWithQty(DataType.LONG))));
        assertThat(plan.output(), equalTo(expand.output()));
    }

    /** Running the rule again on a moved plan changes nothing. */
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
    }

    /**
     * The scan below already expands {@code tags}. Moving {@code items} into it would replace {@code tags}. No query leads to
     * such a plan, so the rule fails as on a planner mistake.
     */
    public void testScanThatAlreadyExpandsIsAPlannerMistake() {
        assertPlannerMistake(scanExpandingTags(), equalTo("cannot expand [items] in a scan that already expands [tags]"));
    }

    /** The same with a projection between the expansion and the scan. */
    public void testScanThatAlreadyExpandsBelowAProjectionIsAPlannerMistake() {
        ExternalSourceExec scan = scanExpandingTags();
        List<Attribute> kept = scan.output().stream().filter(a -> a.name().equals("tags.code") == false).toList();
        ProjectExec project = new ProjectExec(Source.EMPTY, scan, kept);
        assertPlannerMistake(project, equalTo("cannot expand [items] in a scan that already expands [tags]"));
    }

    /**
     * Fails when the rule moves {@code NESTED_EXPAND items} over {@code below} with the walk's approval, both with a copy of
     * the limit above the expansion between the expansion and {@code below}, the shape every query without STATS has, and
     * with no limit below. The rule reports the scan's reason in both, not the limit's.
     */
    private static void assertPlannerMistake(PhysicalPlan below, Matcher<String> message) {
        for (PhysicalPlan child : List.of(new LimitExec(Source.EMPTY, below, literal(5), null), below)) {
            PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(child), literal(5), null);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> applyRule(plan));
            assertThat(plan.toString(), e.getMessage(), message);
        }
    }

    /** A scan of {@code id} and {@code items} that already expands {@code tags}. */
    private static ExternalSourceExec scanExpandingTags() {
        DatasetField tags = ExpandedColumnsFixtures.listOfStructs("tags", "code", DataType.KEYWORD);
        return new ExternalSourceExec(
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
    }

    /**
     * A filter given to the reader reads a top-level file column whose name is below {@code items}, and the scan no longer
     * outputs that column. The reader would match the filter against the file row, so the expansion cannot move into the scan.
     * Without a schema the walk sees only the scan's columns. With one, a name that is no element path passes the walk.
     */
    public void testPushedFilterReadingBelowTheExpandedColumnIsAPlannerMistake() {
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ds.parquet",
            "parquet",
            List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD), DatasetExpansionFixtures.itemsColumn()),
            Map.of(),
            Map.of(),
            null
        );
        ExternalSchema schema = new ExternalSchema(
            List.of(
                DatasetField.value("id", DataType.KEYWORD, true),
                ExpandedColumnsFixtures.itemsWithQty(DataType.LONG),
                DatasetField.value("items.other", DataType.LONG, true)
            )
        );
        Map<String, ExternalSourceExec> scans = Map.of("items.qty", scan, "items.other", scan.withUnifiedSchema(schema));
        scans.forEach((name, unfiltered) -> {
            Attribute below = new ReferenceAttribute(Source.EMPTY, name, DataType.LONG);
            IsNotNull filter = new IsNotNull(Source.EMPTY, below);
            ExternalSourceExec filtered = unfiltered.withPushedFilterAndExpressions("f", List.of(filter));
            assertPlannerMistake(filtered, equalTo("cannot expand [items] in a scan that gives the reader the filter [" + filter + "]"));
        });
    }

    /** A filter given to the reader without its expressions could read {@code items}, so the expansion cannot move into the scan. */
    public void testPushedFilterWithoutItsExpressionsIsAPlannerMistake() {
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ds.parquet",
            "parquet",
            List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD), DatasetExpansionFixtures.itemsColumn()),
            Map.of(),
            Map.of(),
            null
        ).withPushedFilter("f");
        assertPlannerMistake(scan, equalTo("cannot expand [items] in a scan that gives the reader a filter without its expressions"));
    }

    /**
     * Several moves in one plan. The filter on a file column reaches the scan, and so does the copy of the limit. The scan
     * reads only the element field the query uses. The count runs over the element rows.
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
        assertThat(scan.expandedColumns(), equalTo(List.of(items(analyzed).withChildFields(p -> p.equals("sku")))));
        assertThat(names(scan.output()), contains("id", "items.sku"));
        assertThat(scan.pushedExpressions(), hasSize(1));
        assertThat(names(scan.pushedExpressions().getFirst().references().stream().toList()), contains("id"));
        assertThat(scan.pushedLimit(), equalTo(7));
    }

    /**
     * A filter on the file column {@code id} OR the element field {@code items.qty} needs both sides of the expansion, so it
     * stays above the scan and nothing reaches the reader.
     */
    public void testParentOrChildFilterIsNotPushed() {
        PhysicalPlan plan = localPlan(analyze("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" OR items.qty > 1 | KEEP id, items.sku"));
        assertMoved(plan);
        FilterExec above = plan.collect(FilterExec.class).getFirst();
        assertThat(names(above.references().stream().toList()), containsInAnyOrder("id", "items.qty"));
        ExternalSourceExec scan = as(above.child(), ExternalSourceExec.class);
        assertThat(scan.pushedExpressions(), empty());
        assertNull(scan.pushedFilter());
    }

    /**
     * Today's behaviour, not the goal. Without the expansion a Top-N reads only its sort key from the file and the other
     * columns later, for the rows it keeps. Over the expansion it reads every column up front: the rule that defers the
     * reads runs before the expansion moves into the scan, and it stops at the expansion.
     */
    public void testTopNReadsEveryColumnUpFrontOverTheExpansion() {
        FormatReaderRegistry lateReading = registry(new LateReadingReader());

        PhysicalPlan direct = nodePlan(coordinatorPlan(analyze("FROM ds | SORT id | LIMIT 3")), lateReading);
        assertThat(direct.collect(ExternalFieldExtractExec.class), hasSize(1));

        PhysicalPlan expanding = nodePlan(coordinatorPlan(analyze("FROM ds | NESTED_EXPAND items | SORT id | LIMIT 3")), lateReading);
        assertMoved(expanding);
        assertThat(expanding.collect(ExternalFieldExtractExec.class), empty());
    }

    /**
     * Today's behaviour. The Top-N over the groups of an aggregate is planned on the coordinator only, so a node's plan has no
     * Top-N above its aggregate and its scan gets no hint, with or without the expansion. The rule that gives the hint stops
     * at the expansion too, which {@code PushTopNIntoExternalSourceTests} checks on a plan built by hand.
     */
    public void testGroupedTopNHintIsNotGivenOnANode() {
        PhysicalPlan direct = localPlan(analyze("FROM ds | STATS c = COUNT(*) BY id | SORT id | LIMIT 2"));
        assertNull(scan(direct).pushedTopN());

        PhysicalPlan expanding = localPlan(analyze("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*) BY id | SORT id | LIMIT 2"));
        assertMoved(expanding);
        assertNull(scan(expanding).pushedTopN());
    }

    /**
     * Today's behaviour, not the goal. The smallest and largest {@code id} of the element rows are those of the file rows,
     * because every file row gives at least one element row. The file statistics could answer them, but over the expansion
     * the coordinator does not ask: it only takes an aggregate right above the relation.
     */
    public void testParentMinMaxOverTheExpansionIsNotAnsweredFromStatistics() {
        FormatReaderRegistry statistics = registry(new MinMaxReader());
        Map<String, Object> idStatistics = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            100L,
            SourceStatisticsSerializer.columnMinKey("id"),
            new BytesRef("1"),
            SourceStatisticsSerializer.columnMaxKey("id"),
            new BytesRef("3"),
            SourceStatisticsSerializer.columnNullCountKey("id"),
            0L
        );

        PhysicalPlan direct = coordinatorPlan(analyze("FROM ds | STATS mn = MIN(id), mx = MAX(id)"), idStatistics);
        assertTrue(ComputeService.canSkipSplitDiscovery(direct, statistics));

        PhysicalPlan expanding = coordinatorPlan(analyze("FROM ds | NESTED_EXPAND items | STATS mn = MIN(id), mx = MAX(id)"), idStatistics);
        assertFalse(ComputeService.canSkipSplitDiscovery(expanding, statistics));
        PhysicalPlan node = nodePlan(expanding, statistics);
        assertThat(node.collect(LocalSourceExec.class), empty());
        assertThat(expanded(scan(node)).name(), equalTo("items"));
    }

    /**
     * When view boundaries are not kept, the analyzer collapses a view over one dataset to the dataset. So the expansion
     * moves as it would without the view.
     */
    public void testViewOverOneDataset() {
        LogicalPlan analyzed = AnalyzerNestedExpandDatasetTests.analyze(
            "FROM v | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5",
            version()
        );
        coordinatorOptimize(analyzed);
        PhysicalPlan plan = localPlan(analyzed);
        assertMoved(plan);
        assertThat(scan(plan).pushedLimit(), equalTo(5));
        assertThat(plan.output(), equalTo(analyzed.output()));
    }

    /**
     * The plans {@link DatasetExpansionRefusalTests} refuses for a reason, on a node that gets them anyway. A command between
     * the expansion and the scan stops the move, and the node refuses the query with the coordinator's reason.
     */
    public void testRefusedPlansOnANode() {
        List<LogicalPlan> plans = new ArrayList<>();
        for (String query : List.of(
            "FROM ds | LIMIT 2 | NESTED_EXPAND items",
            "FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 10 | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 5",
            "FROM ds | LIMIT 10 | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 2147483647 | NESTED_EXPAND items | STATS c = COUNT(*)",
            "FROM ds | SAMPLE 0.5 | NESTED_EXPAND items",
            "FROM ds | MV_EXPAND id | NESTED_EXPAND items",
            "FROM ds | NESTED_EXPAND items | NESTED_EXPAND events",
            "FROM ds_dots | WHERE items.sku > 1 | NESTED_EXPAND items | KEEP items.sku",
            "FROM ds_dots | RENAME items AS i | NESTED_EXPAND i | KEEP i.sku",
            "FROM ds_dots | EVAL x = items.sku + 1 | NESTED_EXPAND items | KEEP x",
            "FROM ds | DISSECT id \"%{items.sku} %{b}\" | WHERE items.sku > b | NESTED_EXPAND items | KEEP items.sku"
        )) {
            plans.add(analyze(query));
        }
        for (String tail : List.of("", " | KEEP items.sku", " | STATS c = COUNT(*) BY items.sku")) {
            plans.add(analyze("FROM ds_dots | NESTED_EXPAND items" + tail));
            plans.add(withRenames(analyze("FROM ds_dots | NESTED_EXPAND items" + tail), Map.of("items.sku", "code")));
        }
        plans.add(withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.sku")));
        plans.add(withRenames(analyze("FROM ds | WHERE id == \"1\" | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.total")));
        plans.add(withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items")));
        for (LogicalPlan plan : plans) {
            String reasons = expectThrows(VerificationException.class, () -> coordinatorOptimize(plan)).getMessage();
            VerificationException e = expectThrows(VerificationException.class, () -> fragmentPlan(plan));
            // The node checks one expansion at a time, so its one reason is among the coordinator's
            assertThat(plan.toString(), e.getMessage(), startsWith("Found 1 problem\n"));
            assertThat(plan.toString(), reasons, containsString(e.getMessage().substring(e.getMessage().indexOf('\n') + 1)));
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    /**
     * The coordinator and a node take the rows the query needs from an expansion from the same place, the limit right above
     * it. So for each plan either the coordinator finds no reason to refuse it and the node moves the expansion, or both
     * refuse it with the same reason. Here only the limit above decides.
     */
    public void testCoordinatorAndNodeNeedTheSameRows() {
        List<String> moved = new ArrayList<>();
        for (String query : List.of(
            "FROM ds | LIMIT 5 | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 10 | EVAL x = CONCAT(id, \"a\") | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5",
            "FROM ds | LIMIT 2 | NESTED_EXPAND items"
        )) {
            LogicalPlan plan = analyze(query);
            String reasons;
            try {
                coordinatorOptimize(plan);
                reasons = null;
            } catch (VerificationException e) {
                reasons = e.getMessage();
            }
            if (reasons == null) {
                assertMoved(fragmentPlan(plan));
                moved.add(query);
            } else {
                VerificationException e = expectThrows(VerificationException.class, () -> fragmentPlan(plan));
                assertThat(query, reasons, containsString(e.getMessage().substring(e.getMessage().indexOf('\n') + 1)));
            }
        }
        // Both answers are seen: the two larger limits before the expansion let it move, the two smaller ones do not
        assertThat(moved, hasSize(2));
    }

    /**
     * A filter on the column to expand. The coordinator refuses the query. A node that gets the plan anyway gives the filter
     * to the reader before the expansion moves, so the walk no longer sees it, and the scan cannot expand the column. That is
     * a planner mistake, and the node names the filter. A copy of the implicit limit sits between the expansion and the scan,
     * and is not blamed for it.
     */
    public void testFilterOnTheColumnToExpandFailsOnANode() {
        for (String query : List.of(
            "FROM ds | WHERE items IS NOT NULL | NESTED_EXPAND items",
            "FROM ds | WHERE items IS NOT NULL | RENAME items AS i | NESTED_EXPAND i"
        )) {
            LogicalPlan plan = analyze(query);
            assertCoordinatorRefuses(plan, "[WHERE items IS NOT NULL] cannot use [items]");
            String column = plan.collect(DatasetNestedExpand.class).getFirst().column().name();
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> fragmentPlan(plan));
            assertThat(query, e.getMessage(), startsWith("cannot expand [" + column + "] in a scan that gives the reader the filter ["));
            assertThat(query, e.getMessage(), containsString("IS NOT NULL]"));
        }
    }

    /** A node sends its refusal back to the coordinator, which answers the query with the refusal's own status. */
    public void testRefusalOnANodeIsABadRequestAfterTransport() throws IOException {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> fragmentPlan(analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items"))
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeException(e);
            Exception received = out.bytes().streamInput().readException();
            assertThat(received.getMessage(), containsString("[LIMIT 2] cannot run before [NESTED_EXPAND items]"));
            assertThat(ExceptionsHelper.status(received), equalTo(RestStatus.BAD_REQUEST));
        }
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
            // The column to expand has a shape a reader can be asked to expand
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
        return minimumVersion.supports(DatasetNestedExpand.VERSION) ? minimumVersion : DatasetNestedExpand.VERSION;
    }

    private LogicalPlan coordinatorOptimize(LogicalPlan analyzed) {
        return new LogicalPlanOptimizer(logicalOptimizerCtx).optimize(analyzed);
    }

    /**
     * Optimizes and maps the plan as the coordinator does, without the check that refuses it. Then plans each fragment as a
     * node that reads the dataset does, with {@link PlannerUtils#localPlan}.
     */
    private PhysicalPlan localPlan(LogicalPlan analyzed) {
        return nodePlan(new Mapper().map(new Versioned<>(optimizeUnverified(analyzed), version())));
    }

    /** Like {@link #localPlan}, for a plan the coordinator refuses before mapping. The node gets the whole plan as one fragment. */
    private PhysicalPlan fragmentPlan(LogicalPlan analyzed) {
        return nodePlan(new FragmentExec(optimizeUnverified(analyzed)));
    }

    private LogicalPlan optimizeUnverified(LogicalPlan analyzed) {
        return optimizeWithoutVerification(logicalOptimizerCtx, analyzed);
    }

    /**
     * Optimizes and maps a plan over {@code ds} as the coordinator does, without its check, so a plan it would refuse is mapped
     * too. The relation gets file statistics that hold its row count.
     */
    private PhysicalPlan coordinatorPlan(LogicalPlan analyzed) {
        return coordinatorPlan(analyzed, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L));
    }

    /** Like {@link #coordinatorPlan(LogicalPlan)}, with these file statistics. */
    private PhysicalPlan coordinatorPlan(LogicalPlan analyzed, Map<String, Object> statistics) {
        LogicalPlan withStatistics = optimizeUnverified(analyzed).transformUp(
            ExternalRelation.class,
            r -> new ExternalRelation(
                r.source(),
                r.sourcePath(),
                withStatistics(r.metadata(), statistics),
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

    private static SourceMetadata withStatistics(SourceMetadata metadata, Map<String, Object> statistics) {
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
                return statistics;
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
            null,
            false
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
            new ExternalOptimizerContext(registry(), false)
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
     * Stands in for the dataset's reader in the local optimizer. It accepts every filter it is offered, which is all the
     * rules ask of it here. These tests never read.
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

    /** Like {@link FilteringReader}, but also answers an ungrouped count from the file statistics. */
    private static class CountingReader extends FilteringReader {
        @Override
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return (aggregates, groupings) -> groupings.isEmpty() && aggregates.stream().allMatch(Count.class::isInstance)
                ? AggregatePushdownSupport.Pushability.YES
                : AggregatePushdownSupport.Pushability.NO;
        }
    }

    /** Like {@link FilteringReader}, and can read columns late for the rows a Top-N keeps. */
    private static class LateReadingReader extends FilteringReader implements ColumnExtractorAware {}

    /** Like {@link FilteringReader}, but also answers an ungrouped MIN and MAX from the file statistics. */
    private static class MinMaxReader extends FilteringReader {
        @Override
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return (aggregates, groupings) -> groupings.isEmpty() && aggregates.stream().allMatch(a -> a instanceof Min || a instanceof Max)
                ? AggregatePushdownSupport.Pushability.YES
                : AggregatePushdownSupport.Pushability.NO;
        }
    }

    /** The scan's only column to expand. The rule moves one expansion into a scan. */
    private static DatasetField expanded(ExternalSourceExec scan) {
        assertThat(scan.expandedColumns(), hasSize(1));
        return scan.expandedColumns().getFirst();
    }
}
