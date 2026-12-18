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
import org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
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
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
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
 * of the coordinator's optimized plan. It is mapped by {@link LocalMapper} and runs through the whole local physical
 * optimizer, whose last rule is the one under test.
 * <p>
 * Most plans the coordinator refuses are also checked on a node, with {@link #assertRefused}: the rule leaves the expansion
 * in it. That keeps the two lists of refused plans the same. A few are checked on the coordinator alone, with
 * {@link #assertCoordinatorRefuses}.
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
     * With {@code LIMIT 0} before the expansion, the optimizer leaves the expansion above an empty input. The coordinator
     * then refuses it like every other dataset expansion for now, without a reason of its own.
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

    /** Every element row carries its file row's record reference. So the scan keeps the reference and the row position. */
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

    /** Running the rule again on a moved plan changes nothing. A plan the rule cannot move stays as it is. */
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
        ExternalSourceExec scan = scanExpandingTags();
        PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(scan), literal(5), null);
        assertSame(plan, applyRule(plan));
    }

    /** The same with a projection between the expansion and the scan. The projection is not rebuilt either. */
    public void testScanThatAlreadyExpandsBelowAProjectionIsLeftAlone() {
        ExternalSourceExec scan = scanExpandingTags();
        List<Attribute> kept = scan.output().stream().filter(a -> a.name().equals("tags.code") == false).toList();
        ProjectExec project = new ProjectExec(Source.EMPTY, scan, kept);
        PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(project), literal(5), null);
        assertSame(plan, applyRule(plan));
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
     * outputs that column. The reader would match the filter against the file row, so the expansion stays out of the scan.
     * Without a schema the walk sees only the scan's columns. With one, a name that is no element path passes the walk.
     */
    public void testPushedFilterReadingBelowTheExpandedColumnIsLeftAlone() {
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
                DatasetExpansionFixtures.ITEMS,
                DatasetField.value("items.other", DataType.LONG, true)
            )
        );
        Map<String, ExternalSourceExec> scans = Map.of("items.qty", scan, "items.other", scan.withUnifiedSchema(schema));
        scans.forEach((name, unfiltered) -> {
            Attribute below = new ReferenceAttribute(Source.EMPTY, name, DataType.LONG);
            ExternalSourceExec filtered = unfiltered.withPushedFilterAndExpressions("f", List.of(new IsNotNull(Source.EMPTY, below)));
            PhysicalPlan plan = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(filtered), literal(5), null);
            assertSame(name, plan, applyRule(plan));
        });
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

    public void testLimitBeforeIsRefused() {
        assertRefused(
            analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items"),
            "line 1:21: [LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused(analyze("FROM ds | LIMIT 2 | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 2] cannot run before");
        assertRefused(analyze("FROM ds | LIMIT 10 | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 5"), "[LIMIT 10] cannot run before");
        // The filter between the two limits can drop some of the ten rows
        assertRefused(analyze("FROM ds | LIMIT 10 | WHERE id == \"1\" | NESTED_EXPAND items | LIMIT 5"), "[LIMIT 10] cannot run before");
        // Nothing limits the rows above the expansion, so even the largest limit before it is refused
        assertRefused(
            analyze("FROM ds | LIMIT 2147483647 | NESTED_EXPAND items | STATS c = COUNT(*)"),
            "[LIMIT 2147483647] cannot run before [NESTED_EXPAND items] on a dataset"
        );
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
     * When view boundaries are not kept, the analyzer collapses a view over one dataset to the dataset. So the expansion
     * moves as it would without the view.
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

    /** The error names the first command the expansion cannot move below, before any column name of the dataset. */
    public void testReasonIsTheFirstCommandTheExpansionCannotMoveBelow() {
        // ds_dots has a column named items.sku, which would also refuse the expansion if the walk got that far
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

    /** Expansions in separate chains are checked separately. Neither is refused because of the other. */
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

    /**
     * The scan finds columns by their names in the file. So a dataset column named {@code items.sku} is refused even when the
     * query does not read it.
     */
    public void testDatasetColumnNamedLikeAnElementFieldIsRefused() {
        String message = "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
            + "which the column [items.sku] also uses";
        for (String tail : List.of("", " | KEEP items.sku", " | STATS c = COUNT(*) BY items.sku")) {
            String expand = " | NESTED_EXPAND items" + tail;
            assertRefused(analyze("FROM ds_dots" + expand), message);
            // Here the column's name in the file is code, and only its name in the query, items.sku, clashes
            assertRefused(withRenames(analyze("FROM ds_dots" + expand), Map.of("items.sku", "code")), message);
        }
        assertRefused(analyze("FROM ds_dots | WHERE items.sku > 1 | NESTED_EXPAND items | KEEP items.sku"), message);
        assertRefused(
            analyze("FROM ds_dots | RENAME items AS i | NESTED_EXPAND i | KEEP i.sku"),
            "[NESTED_EXPAND i] cannot add the column [i.sku]: its name in the dataset is [items.sku], "
                + "which the column [items.sku] also uses"
        );
        // Here the name in the file of id, items.sku, clashes
        assertRefused(
            withRenames(analyze("FROM ds | NESTED_EXPAND items | KEEP items.sku"), Map.of("id", "items.sku")),
            "[NESTED_EXPAND items] cannot add the column [items.sku]: its name in the dataset is [items.sku], "
                + "which the column [id] also uses"
        );
    }

    /**
     * The query cannot read a column whose name in the file is below the column to expand, such as {@code items.sku} under
     * {@code items}. The reader would take it for an element field, or refuse it.
     */
    public void testColumnReadBelowTheExpandedColumnIsRefused() {
        // The query does not read the element field sku, yet the scan would read it in place of the column items.sku
        assertRefused(
            analyze("FROM ds_dots | EVAL x = items.sku + 1 | NESTED_EXPAND items | KEEP x"),
            "[NESTED_EXPAND items] cannot expand [items] while the query reads the column [items.sku]: its name in the dataset is "
                + "[items.sku], which is below that of the expanded column"
        );
        // The same for a filter on id, whose name in the file is items.total: the filter would go to the reader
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

    /** Between the commands a row holds one column of each name, so the query cannot make its own {@code items.sku}. */
    public void testQueryColumnNamedLikeAnElementFieldIsRefused() {
        assertRefused(
            analyze("FROM ds | DISSECT id \"%{items.sku} %{b}\" | WHERE items.sku > b | NESTED_EXPAND items | KEEP items.sku"),
            "[NESTED_EXPAND items] adds a column [items.sku], so the query cannot use another column of that name before it"
        );
    }

    /** The coordinator refuses every other dataset expansion for now, because no format reader expands a column yet. */
    public void testEveryOtherExpansionIsRefusedForNow() {
        assertCoordinatorRefuses(
            analyze("FROM ds | NESTED_EXPAND items | KEEP id, items.sku"),
            "line 1:11: NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"
        );
    }

    /** The coordinator refuses the plan with {@code message}. On a node that gets the plan anyway, the expansion stays. */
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
        return new LogicalPlanOptimizer(logicalOptimizerCtx) {
            LogicalPlan withoutVerification() {
                return execute(analyzed);
            }
        }.withoutVerification();
    }

    /**
     * Optimizes and maps a plan over {@code ds} as the coordinator does, without the check that refuses every expansion for
     * now. The relation gets file statistics that hold its row count.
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

    /** The scan's only column to expand. The rule moves one expansion into a scan. */
    private static DatasetField expanded(ExternalSourceExec scan) {
        assertThat(scan.expandedColumns(), hasSize(1));
        return scan.expandedColumns().getFirst();
    }
}
