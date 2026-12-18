/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * What {@link PushNestedAnyToExternalSource} does with a {@code NESTED_ANY} over a dataset: a predicate the source answers
 * exactly moves from the {@code FilterExec} into the scan, and every other one stays where it is.
 */
public class PushNestedAnyToExternalSourceTests extends ESTestCase {

    public void testExactPredicateMovesIntoTheScanAndTheFilterGoes() {
        DatasetNestedPredicate predicate = predicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), predicate), registry(Pushability.YES));

        ExternalSourceExec scan = as(planned, ExternalSourceExec.class);
        assertThat(scan.nestedFilters(), equalTo(List.of(NestedFilter.of(predicate, false))));
    }

    public void testTheEntryCarriesTheListOfThePredicateAsGiven() {
        DatasetNestedPredicate predicate = predicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), predicate), registry(Pushability.YES));

        NestedFilter moved = as(planned, ExternalSourceExec.class).nestedFilters().getFirst();
        assertThat(moved.list(), sameInstance(predicate.list()));
    }

    public void testTheEntryLocatesAnInnerListByItsFullPath() {
        DatasetNestedPredicate shipments = shipmentsPredicate();

        NestedFilter filter = NestedFilter.of(shipments, false);

        assertThat(filter.list().name(), equalTo("shipments"));
        assertThat(filter.path(), equalTo("items.shipments"));
    }

    public void testNegatedExactPredicateMovesWithTheNegation() {
        DatasetNestedPredicate predicate = predicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), new Not(SRC, predicate)), registry(Pushability.YES));

        NestedFilter moved = as(planned, ExternalSourceExec.class).nestedFilters().getFirst();
        assertThat(moved.negated(), equalTo(true));
        assertThat(moved.predicate(), equalTo(predicate));
    }

    public void testRecheckStaysInTheFilter() {
        FilterExec filter = new FilterExec(SRC, externalSource(), predicate());

        assertThat(applyRule(filter, registry(Pushability.RECHECK)), sameInstance(filter));
    }

    public void testRefusedPredicateStaysInTheFilter() {
        FilterExec filter = new FilterExec(SRC, externalSource(), predicate());

        assertThat(applyRule(filter, registry(Pushability.NO)), sameInstance(filter));
    }

    public void testSourceWithoutPushdownLeavesThePredicateInTheFilter() {
        FilterExec filter = new FilterExec(SRC, externalSource(), predicate());
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, blockFactory) -> new StubReader(null, true), null, null);

        assertThat(applyRule(filter, registry), sameInstance(filter));
    }

    public void testOrdinaryConjunctStaysInTheFilterBesideAMovedPredicate() {
        Expression ordinary = new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER));

        PhysicalPlan planned = applyRule(
            new FilterExec(SRC, externalSource(), new And(SRC, predicate(), ordinary)),
            registry(Pushability.YES)
        );

        FilterExec kept = as(planned, FilterExec.class);
        assertThat(kept.condition(), equalTo(ordinary));
        assertThat(as(kept.child(), ExternalSourceExec.class).nestedFilters().size(), equalTo(1));
    }

    public void testLimitIsNotPushedBelowAMovedPredicate() {
        LimitExec limit = new LimitExec(
            SRC,
            new FilterExec(SRC, externalSource(), predicate()),
            new Literal(SRC, 5, DataType.INTEGER),
            null
        );

        PhysicalPlan planned = localOptimize(limit, registry(Pushability.YES));

        ExternalSourceExec scan = as(as(planned, LimitExec.class).child(), ExternalSourceExec.class);
        assertThat(scan.nestedFilters().size(), equalTo(1));
        assertThat(scan.pushedLimit(), equalTo(FormatReader.NO_LIMIT));
    }

    public void testAggregateOverAMovedPredicateKeepsTheScanFilter() {
        Alias count = new Alias(SRC, "c", new Count(SRC, Literal.keyword(SRC, "*")));
        AggregateExec aggregate = new AggregateExec(
            SRC,
            new FilterExec(SRC, externalSource(), predicate()),
            List.of(),
            List.of(count),
            AggregatorMode.SINGLE,
            AbstractPhysicalOperationProviders.intermediateAttributes(List.of(count), List.of()),
            null
        );

        PhysicalPlan planned = localOptimize(aggregate, registry(Pushability.YES));

        ExternalSourceExec scan = as(as(planned, AggregateExec.class).child(), ExternalSourceExec.class);
        assertThat(scan.nestedFilters().size(), equalTo(1));
    }

    public void testOrdinaryConjunctStaysAfterTheFullOptimizer() {
        Expression ordinary = new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER));

        PhysicalPlan planned = localOptimize(
            new FilterExec(SRC, externalSource(), new And(SRC, predicate(), ordinary)),
            registry(Pushability.YES)
        );

        FilterExec kept = as(planned, FilterExec.class);
        assertThat(as(kept.child(), ExternalSourceExec.class).nestedFilters().size(), equalTo(1));
    }

    private static PhysicalPlan localOptimize(PhysicalPlan plan, FormatReaderRegistry registry) {
        return new LocalPhysicalPlanOptimizer(context(registry)).localOptimize(plan);
    }

    public void testPredicateOverAListBelowAnExpandedColumnStaysInTheFilter() {
        DatasetNestedPredicate shipments = shipmentsPredicate();
        FilterExec filter = new FilterExec(SRC, expandingSource(), shipments);

        assertThat(applyRule(filter, registry(Pushability.YES)), sameInstance(filter));
    }

    public void testPredicateOverTheExpandedColumnItselfStaysInTheFilter() {
        DatasetNestedPredicate items = DatasetNestedPredicates.of(
            SRC,
            "items",
            new Equals(SRC, QTY, new Literal(SRC, 1L, DataType.LONG)),
            List.of(QTY),
            List.of("qty"),
            EsqlTestUtils.TEST_CFG
        );
        FilterExec filter = new FilterExec(SRC, expandingSource(), items);

        assertThat(applyRule(filter, registry(Pushability.YES)), sameInstance(filter));
    }

    public void testPredicateOverTheExpandedColumnStaysInTheFilterWhenTheColumnIsRenamed() {
        Attribute purchasesQty = new FieldAttribute(
            SRC,
            "purchases.qty",
            new EsField("purchases.qty", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec renamed = externalSource().withAttributes(List.of(purchasesQty))
            .withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("purchases", "items", "purchases.qty", "items.qty")))
            .withExpandedColumns(List.of(itemsWithQty(DataType.LONG)));
        DatasetNestedPredicate purchases = DatasetNestedPredicates.of(
            SRC,
            "purchases",
            new Equals(SRC, QTY, new Literal(SRC, 1L, DataType.LONG)),
            List.of(QTY),
            List.of("qty"),
            EsqlTestUtils.TEST_CFG
        );
        FilterExec filter = new FilterExec(SRC, renamed, purchases);

        assertThat(applyRule(filter, registry(Pushability.YES)), sameInstance(filter));
    }

    public void testPredicateOverAnotherListMovesBesideAnExpandedColumn() {
        DatasetNestedPredicate tags = tagsPredicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, expandingSource(), tags), registry(Pushability.YES));

        assertThat(as(planned, ExternalSourceExec.class).nestedFilters(), equalTo(List.of(NestedFilter.of(tags, false))));
    }

    public void testUnmovedPredicateStaysBesideAMovedOne() {
        DatasetNestedPredicate answers = predicate();
        DatasetNestedPredicate tags = tagsPredicate();
        FormatReaderRegistry registry = registry(filter -> filter.equals(answers) ? Pushability.YES : Pushability.RECHECK, true);

        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), new And(SRC, answers, tags)), registry);

        FilterExec kept = as(planned, FilterExec.class);
        assertThat(kept.condition(), equalTo(tags));
        assertThat(as(kept.child(), ExternalSourceExec.class).nestedFilters(), equalTo(List.of(NestedFilter.of(answers, false))));
    }

    public void testTwoExactPredicatesBothMoveInOrder() {
        DatasetNestedPredicate answers = predicate();
        DatasetNestedPredicate tags = tagsPredicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), new And(SRC, answers, tags)), registry(Pushability.YES));

        assertThat(
            as(planned, ExternalSourceExec.class).nestedFilters(),
            equalTo(List.of(NestedFilter.of(answers, false), NestedFilter.of(tags, false)))
        );
    }

    public void testFiltersAlreadyOnTheScanAreKept() {
        DatasetNestedPredicate answers = predicate();
        ExternalSourceExec scan = externalSource().withNestedFilters(List.of(NestedFilter.of(answers, false)));
        DatasetNestedPredicate tags = tagsPredicate();

        PhysicalPlan planned = applyRule(new FilterExec(SRC, scan, tags), registry(Pushability.YES));

        assertThat(
            as(planned, ExternalSourceExec.class).nestedFilters(),
            equalTo(List.of(NestedFilter.of(answers, false), NestedFilter.of(tags, false)))
        );
    }

    /** A predicate under an {@code OR} is no conjunct of the filter, so nothing moves and the verifier refuses it later. */
    public void testPredicateUnderAnOrStaysInTheFilter() {
        FilterExec filter = new FilterExec(
            SRC,
            externalSource(),
            new Or(SRC, predicate(), new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER)))
        );

        assertThat(applyRule(filter, registry(Pushability.YES)), sameInstance(filter));
    }

    public void testRuleSettlesAfterTheMove() {
        PhysicalPlan moved = applyRule(new FilterExec(SRC, externalSource(), predicate()), registry(Pushability.YES));
        Expression ordinary = new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER));
        FilterExec kept = new FilterExec(SRC, as(moved, ExternalSourceExec.class), ordinary);

        assertThat(applyRule(kept, registry(Pushability.YES)), sameInstance(kept));
    }

    /** A reader that cannot drop a row on a coercion failure in its filtered decode path would keep a row the filter rejects. */
    public void testScanWhoseReaderKeepsRowsOnCoercionFailureIsLeftAlone() {
        ExternalSourceExec scan = new ExternalSourceExec(
            SRC,
            "file:///test.parquet",
            "parquet",
            List.of(SALARY),
            Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "skip_row"),
            Map.of(),
            null,
            null
        ).withDeclaredReadSpec(DeclaredReadSpec.of(Map.of(), Map.of(), Set.of("salary")));
        FilterExec filter = new FilterExec(SRC, scan, predicate());

        assertThat(applyRule(filter, registry(filterOf -> Pushability.YES, false)), sameInstance(filter));
    }

    public void testFilterNotDirectlyOverTheScanIsLeftAlone() {
        FilterExec inner = new FilterExec(SRC, externalSource(), new Equals(SRC, SALARY, new Literal(SRC, 1, DataType.INTEGER)));
        FilterExec filter = new FilterExec(SRC, inner, predicate());

        assertThat(applyRule(filter, registry(Pushability.YES)), sameInstance(filter));
    }

    /** The rule only reads a dataset's pushdown, so a predicate over an index is left to the Lucene rules untouched. */
    public void testIndexQueryIsUnchanged() {
        FilterExec filterExec = new FilterExec(
            SRC,
            new EsQueryExec(SRC, "ne", IndexMode.STANDARD, List.of(), null, null, null, List.of()),
            predicate()
        );

        assertThat(new PushNestedAnyToExternalSource().apply(filterExec, context(null)), sameInstance(filterExec));
    }

    public void testTheListIsBuiltFromTheFieldsTheBodyReads() {
        NestedFilter filter = NestedFilter.of(predicate(), false);

        DatasetField element = filter.list().element();
        assertThat(filter.list().name(), equalTo("answers"));
        assertThat(element.kind(), equalTo(DatasetField.Kind.STRUCT));
        assertThat(element.children().keySet(), equalTo(Set.of("type", "ttl")));
        assertThat(element.children().get("ttl").dataType(), equalTo(DataType.LONG));
    }

    public void testNestedFieldsOfTheBodyBecomeNestedStructs() {
        Attribute code = new ReferenceAttribute(SRC, "answers.meta.code", DataType.KEYWORD);
        DatasetNestedPredicate predicate = DatasetNestedPredicates.of(
            SRC,
            "answers",
            new StartsWith(SRC, code, new Literal(SRC, new BytesRef("a"), DataType.KEYWORD)),
            List.of(code),
            List.of("meta.code"),
            EsqlTestUtils.TEST_CFG
        );

        DatasetField meta = NestedFilter.of(predicate, false).list().element().children().get("meta");

        assertThat(meta.kind(), equalTo(DatasetField.Kind.STRUCT));
        assertThat(meta.children().get("code").dataType(), equalTo(DataType.KEYWORD));
    }

    public void testFilterOfRowsBelowAnExpansionIsNotSupportedYet() {
        DatasetField list = NestedFilter.of(predicate(), false).list();

        expectThrows(IllegalArgumentException.class, () -> new NestedFilter("items", list, predicate(), false));
    }

    public void testFilterNeedsAList() {
        DatasetField value = DatasetField.value("answers", DataType.KEYWORD, true);

        expectThrows(IllegalArgumentException.class, () -> new NestedFilter(NestedFilter.FILE_ROWS, value, predicate(), false));
    }

    private static final Source SRC = Source.EMPTY;
    private static final Attribute TYPE = new ReferenceAttribute(SRC, "answers.type", DataType.KEYWORD);
    private static final Attribute TTL = new ReferenceAttribute(SRC, "answers.ttl", DataType.LONG);
    private static final Attribute TAG = new ReferenceAttribute(SRC, "tags.name", DataType.KEYWORD);
    private static final FieldAttribute SALARY = new FieldAttribute(
        SRC,
        "salary",
        new EsField("salary", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
    );

    /** A bound {@code NESTED_ANY} as the dataset bind leaves it: element fields as synthetic references of the body. */
    private static DatasetNestedPredicate predicate() {
        Expression body = new And(
            SRC,
            new StartsWith(SRC, TYPE, new Literal(SRC, new BytesRef("c"), DataType.KEYWORD)),
            new Equals(SRC, TTL, new Literal(SRC, 60L, DataType.LONG))
        );
        return DatasetNestedPredicates.of(SRC, "answers", body, List.of(TYPE, TTL), List.of("type", "ttl"), EsqlTestUtils.TEST_CFG);
    }

    private static DatasetNestedPredicate tagsPredicate() {
        Expression body = new Equals(SRC, TAG, new Literal(SRC, new BytesRef("x"), DataType.KEYWORD));
        return DatasetNestedPredicates.of(SRC, "tags", body, List.of(TAG), List.of("name"), EsqlTestUtils.TEST_CFG);
    }

    private static final FieldAttribute QTY = new FieldAttribute(
        SRC,
        "items.qty",
        new EsField("items.qty", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
    );

    private static DatasetNestedPredicate shipmentsPredicate() {
        Attribute ttl = new ReferenceAttribute(SRC, "items.shipments.ttl", DataType.LONG);
        DatasetField shipments = DatasetField.list(
            "shipments",
            true,
            DatasetField.struct(DatasetField.ELEMENT_NAME, true, Map.of("ttl", DatasetField.value("ttl", DataType.LONG, true)))
        );
        return new DatasetNestedPredicate(
            SRC,
            "items.shipments",
            new Equals(SRC, ttl, new Literal(SRC, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            shipments,
            EsqlTestUtils.TEST_CFG
        );
    }

    private static ExternalSourceExec expandingSource() {
        return externalSource().withAttributes(List.of(QTY)).withExpandedColumns(List.of(itemsWithQty(DataType.LONG)));
    }

    private static ExternalSourceExec externalSource() {
        return new ExternalSourceExec(
            SRC,
            "file:///test.parquet",
            "parquet",
            List.of(SALARY),
            Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"),
            Map.of(),
            /* pushedFilter = */ null,
            /* estimatedRowSize = */ null
        ).withDeclaredReadSpec(DeclaredReadSpec.of(Map.of(), Map.of(), Set.of()));
    }

    private static LocalPhysicalOptimizerContext context(FormatReaderRegistry registry) {
        return new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            SearchStats.EMPTY,
            new ExternalOptimizerContext(registry)
        );
    }

    private static PhysicalPlan applyRule(FilterExec filterExec, FormatReaderRegistry registry) {
        return new PushNestedAnyToExternalSource().apply(filterExec, context(registry));
    }

    private static FormatReaderRegistry registry(Pushability nested) {
        return registry(predicate -> nested, true);
    }

    /**
     * A registry whose reader answers {@code canPush} for a {@code NESTED_ANY}, bare or negated, with {@code nested} and for
     * anything else with {@code NO}.
     */
    private static FormatReaderRegistry registry(Function<Expression, Pushability> nested, boolean dropsRowsUnderPushedFilter) {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        FilterPushdownSupport support = new FilterPushdownSupport() {
            @Override
            public PushdownResult pushFilters(List<Expression> filters) {
                return PushdownResult.none(filters);
            }

            @Override
            public Pushability canPush(Expression expr) {
                Expression inner = expr instanceof Not not ? not.field() : expr;
                return inner instanceof DatasetNestedPredicate ? nested.apply(inner) : Pushability.NO;
            }
        };
        FormatReader reader = new StubReader(support, dropsRowsUnderPushedFilter);
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);
        return registry;
    }

    /**
     * A reader whose only interesting answers are the pair the rule consults: the pushdown it offers, and whether it drops rows
     * under a pushed filter. It stands in for the parquet reader, which lives in a plugin this module cannot depend on.
     * Everything else stays unimplemented so accidental use during a rule pass is loud.
     */
    private record StubReader(FilterPushdownSupport support, boolean dropsRowsUnderPushedFilter) implements NoConfigFormatReader {

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return support;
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
}
