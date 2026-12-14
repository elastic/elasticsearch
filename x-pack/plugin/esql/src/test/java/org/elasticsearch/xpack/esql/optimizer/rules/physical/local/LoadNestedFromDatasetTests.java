/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalFieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;

/**
 * Plan-rewrite tests for {@link LoadNestedFromDataset}: what it stamps on the scan, which plans it refuses, and that the
 * pushdown rules around it neither drop the stamp nor reach through the expand.
 */
public class LoadNestedFromDatasetTests extends ESTestCase {
    private static final Attribute ID = attribute("id", DataType.LONG);
    private static final Attribute NAME = attribute("name", DataType.KEYWORD);
    private static final Attribute ITEMS = attribute("items", DataType.UNSUPPORTED);
    private static final Attribute TAGS = attribute("tags", DataType.UNSUPPORTED);
    private static final Attribute SKU = attribute("items.sku", DataType.KEYWORD);
    private static final Attribute QTY = attribute("items.qty", DataType.INTEGER);
    /** The request {@link #expandItems} stamps: its children in the order of its paths. */
    private static final ElementRead ITEMS_READ = new ElementRead(
        "items",
        List.of(DatasetField.value("sku", DataType.KEYWORD, true), DatasetField.value("qty", DataType.INTEGER, true))
    );

    public void testStampsTheScanWithTheRequestedFields() {
        NestedExpandExec expanded = (NestedExpandExec) apply(expandItems(scan(), ITEMS));
        ExternalSourceExec scan = (ExternalSourceExec) expanded.child();
        assertEquals(List.of(ITEMS_READ), scan.elementReads());
        assertEquals(ITEMS_READ, LoadNestedFromDataset.stampedRead(expanded));
    }

    public void testFollowsARename() {
        Alias renamed = new Alias(Source.EMPTY, "renamed", ITEMS);
        PhysicalPlan project = new ProjectExec(Source.EMPTY, scan(), List.of(ID, renamed));
        NestedExpandExec expanded = (NestedExpandExec) apply(expandItems(project, renamed.toAttribute()));
        ExternalSourceExec scan = (ExternalSourceExec) ((ProjectExec) expanded.child()).child();
        assertEquals(List.of(ITEMS_READ), scan.elementReads());
        assertEquals(ITEMS_READ, LoadNestedFromDataset.stampedRead(expanded));
    }

    public void testFilterAndEvalOnOtherColumnsBetweenAreAllowed() {
        PhysicalPlan between = new EvalExec(
            Source.EMPTY,
            new FilterExec(Source.EMPTY, scan(), new IsNotNull(Source.EMPTY, NAME)),
            List.of(new Alias(Source.EMPTY, "copy", ID))
        );
        NestedExpandExec expanded = (NestedExpandExec) apply(expandItems(between, ITEMS));
        ExternalSourceExec scan = (ExternalSourceExec) ((FilterExec) ((EvalExec) expanded.child()).child()).child();
        assertEquals(List.of(ITEMS_READ), scan.elementReads());
    }

    /** A refusal names the command by its query text; a node the planner made has none, and is described. */
    public void testFilterOnTheCollectionIsRefused() {
        PhysicalPlan filter = new FilterExec(source("WHERE items IS NOT NULL"), scan(), new IsNotNull(Source.EMPTY, ITEMS));
        assertRefused(expandItems(filter, ITEMS), "[WHERE items IS NOT NULL] cannot use [items], which NESTED_EXPAND reads");
        PhysicalPlan synthesized = new FilterExec(Source.EMPTY, scan(), new IsNotNull(Source.EMPTY, ITEMS));
        assertRefused(expandItems(synthesized, ITEMS), "a command before NESTED_EXPAND cannot use [items], which NESTED_EXPAND reads");
    }

    public void testPushedFilterOnTheCollectionIsRefused() {
        IsNotNull pushed = new IsNotNull(source("items IS NOT NULL"), ITEMS);
        ExternalSourceExec scan = scan().withPushedFilterAndExpressions("pushed", List.of(pushed));
        assertRefused(expandItems(scan, ITEMS), "[items IS NOT NULL] cannot use [items], which NESTED_EXPAND reads");
    }

    public void testPushedFilterOnAnotherColumnIsAllowed() {
        ExternalSourceExec scan = scan().withPushedFilterAndExpressions("pushed", List.of(new IsNotNull(Source.EMPTY, NAME)));
        NestedExpandExec expanded = (NestedExpandExec) apply(expandItems(scan, ITEMS));
        assertEquals(List.of(ITEMS_READ), ((ExternalSourceExec) expanded.child()).elementReads());
    }

    public void testSecondProjectionOfTheCollectionIsRefused() {
        Alias copy = new Alias(Source.EMPTY, "copy", ITEMS);
        PhysicalPlan project = new ProjectExec(source("KEEP id, items, copy"), scan(), List.of(ID, ITEMS, copy));
        assertRefused(expandItems(project, ITEMS), "[KEEP id, items, copy] cannot use [items], which NESTED_EXPAND reads");
    }

    public void testTopNBetweenIsRefused() {
        Order order = new Order(Source.EMPTY, ID, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        TopNExec topN = new TopNExec(source("SORT id"), scan(), List.of(order), literal(100), null);
        assertRefused(expandItems(topN, ITEMS), "[SORT id] cannot use [items], which NESTED_EXPAND reads");
    }

    /** A node between that defines the expanded column holds no elements the scan could read: refused, not a failed plan. */
    public void testCollectionDefinedBetweenIsRefused() {
        Alias defined = new Alias(Source.EMPTY, "items", NAME);
        EvalExec eval = new EvalExec(source("EVAL items = name"), scan(), List.of(defined));
        assertRefused(
            expandItems(eval, defined.toAttribute()),
            "[EVAL items = name] defines [items], so NESTED_EXPAND cannot read its elements"
        );
        expectRefusedReadingTheStamp(expandItems(eval, defined.toAttribute()), "[EVAL items = name] defines [items]");

        Attribute expandedItems = attribute("items", DataType.UNSUPPORTED);
        MvExpandExec mvExpand = new MvExpandExec(source("MV_EXPAND items"), scan(), ITEMS, expandedItems);
        assertRefused(expandItems(mvExpand, expandedItems), "[MV_EXPAND items] defines [items], so NESTED_EXPAND cannot read its elements");
        expectRefusedReadingTheStamp(expandItems(mvExpand, expandedItems), "[MV_EXPAND items] defines [items]");
    }

    /** Two children of one path read one field: the scan is asked for it once, and both read its slot. */
    public void testDuplicatePathIsRequestedOnce() {
        Attribute again = attribute("items.sku", DataType.KEYWORD);
        NestedExpandExec expand = new NestedExpandExec(
            Source.EMPTY,
            scan(),
            "items",
            List.of(SKU, QTY, again),
            List.of("sku", "qty", "sku"),
            ITEMS,
            null
        );
        NestedExpandExec expanded = (NestedExpandExec) apply(expand);
        assertEquals(List.of(ITEMS_READ), ((ExternalSourceExec) expanded.child()).elementReads());
        assertEquals(List.of("sku", "qty"), LoadNestedFromDataset.requestedFields(expanded));
        assertEquals(ITEMS_READ, LoadNestedFromDataset.stampedRead(expanded));
    }

    /** One path asked for as two types cannot be one field of the request. */
    public void testDuplicatePathOfTwoTypesIsRefused() {
        Attribute asNumber = attribute("items.sku", DataType.INTEGER);
        NestedExpandExec expand = new NestedExpandExec(
            Source.EMPTY,
            scan(),
            "items",
            List.of(SKU, asNumber),
            List.of("sku", "sku"),
            ITEMS,
            null
        );
        assertRefused(expand, "NESTED_EXPAND cannot read field [sku] of [items] as both [keyword] and [integer]");
    }

    /** Through a join the column comes from its left side; a column the join adds was read by no dataset scan. */
    public void testJoinBetween() {
        ExternalSourceExec lookup = new ExternalSourceExec(
            Source.EMPTY,
            "s3://b/l.parquet",
            "parquet",
            List.of(NAME),
            Map.of(),
            Map.of(),
            null
        );
        Attribute joined = attribute("label", DataType.KEYWORD);
        LookupJoinExec join = new LookupJoinExec(
            source("LOOKUP JOIN l ON name"),
            scan(),
            lookup,
            List.of(NAME),
            List.of(NAME),
            List.of(joined),
            null
        );
        NestedExpandExec expanded = (NestedExpandExec) apply(expandItems(join, ITEMS));
        LookupJoinExec stampedJoin = (LookupJoinExec) expanded.child();
        assertEquals(List.of(ITEMS_READ), ((ExternalSourceExec) stampedJoin.left()).elementReads());
        assertEquals(List.of(), ((ExternalSourceExec) stampedJoin.right()).elementReads());
        assertEquals(ITEMS_READ, LoadNestedFromDataset.stampedRead(expanded));

        Attribute addedItems = attribute("items", DataType.UNSUPPORTED);
        LookupJoinExec adds = new LookupJoinExec(
            source("LOOKUP JOIN l ON name"),
            scan(),
            lookup,
            List.of(NAME),
            List.of(NAME),
            List.of(addedItems),
            null
        );
        assertRefused(expandItems(adds, addedItems), "[LOOKUP JOIN l ON name] defines [items], so NESTED_EXPAND cannot read its elements");
    }

    /** The planner's check: a scan that was never stamped, or stamped for other fields, fails the plan. */
    public void testStampedReadRefusesAMissingOrDifferentRequest() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> LoadNestedFromDataset.stampedRead(expandItems(scan(), ITEMS))
        );
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND of [items] found no element read on the scan below it"));
        ElementRead other = new ElementRead("items", List.of(DatasetField.value("qty", DataType.INTEGER, true)));
        NestedExpandExec stampedForOther = expandItems(scan().withElementReads(List.of(other)), ITEMS);
        e = expectThrows(IllegalStateException.class, () -> LoadNestedFromDataset.stampedRead(stampedForOther));
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND of [items] reads [sku, qty] but the scan below it reads [qty]"));
    }

    /** After the first expand the column is all null, which a second would read as rows without elements. */
    public void testSecondExpandOfTheSameCollectionIsRefused() {
        NestedExpandExec first = expandItems(scan(), ITEMS);
        assertRefused(expandItems(first, ITEMS), "NESTED_EXPAND cannot expand [items] twice");

        Alias renamed = new Alias(Source.EMPTY, "renamed", ITEMS);
        PhysicalPlan project = new ProjectExec(Source.EMPTY, first, List.of(ID, renamed));
        assertRefused(expandItems(project, renamed.toAttribute()), "NESTED_EXPAND cannot expand [renamed] twice");
    }

    public void testTwoExpandsOfTwoCollections() {
        Attribute tag = attribute("tags.label", DataType.KEYWORD);
        NestedExpandExec inner = expandItems(scan(), ITEMS);
        NestedExpandExec outer = new NestedExpandExec(Source.EMPTY, inner, "tags", List.of(tag), List.of("label"), TAGS, null);
        NestedExpandExec expanded = (NestedExpandExec) apply(outer);
        ExternalSourceExec scan = (ExternalSourceExec) ((NestedExpandExec) expanded.child()).child();
        ElementRead tags = new ElementRead("tags", List.of(DatasetField.value("label", DataType.KEYWORD, true)));
        assertEquals(List.of(tags, ITEMS_READ), scan.elementReads());
    }

    public void testIndexExpandIsUntouched() {
        NestedExpandExec index = new NestedExpandExec(Source.EMPTY, scan(), "items", List.of(SKU), List.of("sku"), null, null);
        assertSame(index, apply(index));
    }

    public void testFormatThatCannotReadElementsIsRefused() {
        ExternalSourceExec csv = new ExternalSourceExec(Source.EMPTY, "s3://b/a.csv", "csv", List.of(ID, ITEMS), Map.of(), Map.of(), null);
        assertRefused(expandItems(csv, ITEMS), "NESTED_EXPAND cannot read the elements of [items] from format [csv]");
        ExternalSourceExec flight = new ExternalSourceExec(
            Source.EMPTY,
            "flight://h/t",
            "flight",
            List.of(ID, ITEMS),
            Map.of(),
            Map.of(),
            null
        );
        assertRefused(expandItems(flight, ITEMS), "NESTED_EXPAND cannot read the elements of [items] from format [flight]");
    }

    public void testDeclaredRenameOfTheCollectionIsRefused() {
        ExternalSourceExec scan = scan().withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("items", "file_items")));
        assertRefused(expandItems(scan, ITEMS), "NESTED_EXPAND cannot yet read [items], which the dataset maps to another column");
    }

    public void testFieldTypeTheElementBlockCannotCarryIsRefused() {
        for (DataType type : List.of(DataType.NULL, DataType.AGGREGATE_METRIC_DOUBLE, DataType.SHORT)) {
            Attribute child = attribute("items.odd", type);
            NestedExpandExec expand = new NestedExpandExec(Source.EMPTY, scan(), "items", List.of(child), List.of("odd"), ITEMS, null);
            assertRefused(expand, "NESTED_EXPAND cannot read field [odd] of [items] as [" + type.typeName() + "]");
        }
    }

    /** InsertExternalFieldExtraction runs after the stamp and narrows the scan: the stamp and the collection survive it. */
    public void testStampSurvivesDeferredExtractionAndKeepsTheCollectionEager() {
        Attribute a = attribute("a", DataType.KEYWORD);
        Attribute b = attribute("b", DataType.KEYWORD);
        Attribute c = attribute("c", DataType.KEYWORD);
        ExternalSourceExec wide = new ExternalSourceExec(
            Source.EMPTY,
            "s3://b/a.parquet",
            "parquet",
            List.of(ID, a, b, c, ITEMS),
            Map.of(),
            Map.of(),
            null
        );
        PhysicalPlan stamped = apply(topN(expandItems(wide, ITEMS)));
        PhysicalPlan extracted = new InsertExternalFieldExtraction().apply(stamped, context());
        ExternalFieldExtractExec extract = (ExternalFieldExtractExec) extracted;
        assertEquals(List.of("a", "b", "c"), extract.attributesToExtract().stream().map(Attribute::name).toList());
        ExternalSourceExec narrowed = (ExternalSourceExec) ((NestedExpandExec) ((TopNExec) extract.child()).child()).child();
        assertEquals(List.of("id", "items", ColumnExtractor.ROW_POSITION_COLUMN), narrowed.output().stream().map(Attribute::name).toList());
        assertEquals(List.of(ITEMS_READ), narrowed.elementReads());
    }

    /** A limit counts expanded rows, so it must not reach the scan, where it would count parents. */
    public void testLimitAboveExpandIsNotPushedIntoTheScan() {
        LimitExec control = new LimitExec(Source.EMPTY, scan(), literal(3), null);
        assertEquals(3, ((ExternalSourceExec) ((LimitExec) limitRule(control)).child()).pushedLimit());

        LimitExec limit = new LimitExec(Source.EMPTY, apply(expandItems(scan(), ITEMS)), literal(3), null);
        ExternalSourceExec scan = (ExternalSourceExec) ((NestedExpandExec) ((LimitExec) limitRule(limit)).child()).child();
        assertEquals(FormatReader.NO_LIMIT, scan.pushedLimit());
    }

    /** The file statistics count parents, not expanded rows. */
    public void testCountAboveExpandIsNotAnsweredFromFileStatistics() {
        Map<String, Object> stats = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 1000L);
        ExternalSourceExec withStats = new ExternalSourceExec(
            Source.EMPTY,
            "s3://b/a.parquet",
            "parquet",
            List.of(ID, ITEMS),
            Map.of(),
            stats,
            null
        );
        assertThat(new PushStatsToExternalSource().apply(count(withStats), context()), instanceOf(LocalSourceExec.class));

        AggregateExec overExpand = count(apply(expandItems(withStats, ITEMS)));
        assertSame(overExpand, new PushStatsToExternalSource().apply(overExpand, context()));
    }

    private static void expectRefusedReadingTheStamp(NestedExpandExec expand, String messagePrefix) {
        VerificationException e = expectThrows(VerificationException.class, () -> LoadNestedFromDataset.stampedRead(expand));
        assertThat(e.getMessage(), startsWith(messagePrefix));
    }

    private static Source source(String text) {
        return new Source(1, 1, text);
    }

    private static void assertRefused(PhysicalPlan plan, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> apply(plan));
        assertThat(e.getMessage(), equalTo(message));
    }

    private static PhysicalPlan apply(PhysicalPlan plan) {
        return new LoadNestedFromDataset().apply(plan, context());
    }

    private static PhysicalPlan limitRule(LimitExec limit) {
        return new PushLimitToExternalSource().apply(limit, context());
    }

    private static NestedExpandExec expandItems(PhysicalPlan child, Attribute collection) {
        return new NestedExpandExec(Source.EMPTY, child, "items", List.of(SKU, QTY), List.of("sku", "qty"), collection, null);
    }

    private static ExternalSourceExec scan() {
        return new ExternalSourceExec(
            Source.EMPTY,
            "s3://b/a.parquet",
            "parquet",
            List.of(ID, NAME, ITEMS, TAGS),
            Map.of(),
            Map.of(),
            null
        );
    }

    private static TopNExec topN(PhysicalPlan child) {
        Order order = new Order(Source.EMPTY, ID, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        return new TopNExec(Source.EMPTY, child, List.of(order), literal(100), null);
    }

    private static AggregateExec count(PhysicalPlan child) {
        List<NamedExpression> aggregates = List.of(
            new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")))
        );
        return new AggregateExec(
            Source.EMPTY,
            child,
            List.of(),
            aggregates,
            AggregatorMode.SINGLE,
            AbstractPhysicalOperationProviders.intermediateAttributes(aggregates, List.of()),
            null
        );
    }

    private static Attribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static Literal literal(int value) {
        return new Literal(Source.EMPTY, value, DataType.INTEGER);
    }

    private static LocalPhysicalOptimizerContext context() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, blockFactory) -> new ElementReader(), null, null);
        registry.registerLazy("csv", (settings, blockFactory) -> new PlainReader(), null, null);
        return new LocalPhysicalOptimizerContext(null, null, null, FoldContext.small(), null, new ExternalOptimizerContext(registry));
    }

    /** Stands in for the Parquet reader: reads elements, defers columns and answers a count from statistics. */
    private static final class ElementReader extends PlainReader implements ColumnExtractorAware {
        @Override
        public FormatReader withElementReads(List<ElementRead> reads) {
            return new ElementReader();
        }

        @Override
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return (aggregates, groupings) -> AggregatePushdownSupport.Pushability.YES;
        }
    }

    /** A reader that keeps the default {@link FormatReader#withElementReads}, which refuses a request. */
    private static class PlainReader implements NoConfigFormatReader {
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
            return "test";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".test");
        }

        @Override
        public void close() {}
    }
}
