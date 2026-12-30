/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.topn.TopNOperator.InputOrdering;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitCoalescer;
import org.elasticsearch.xpack.esql.datasources.SplitDiscoveryPhase;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageProviderRegistry;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import java.util.function.UnaryOperator;

import static org.elasticsearch.cluster.node.DiscoveryNodeRole.INDEX_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.SEARCH_ROLE;

public class ExternalDistributionTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    // --- Mapper tests ---

    public void testMapperWrapsExternalRelationInFragmentExec() {
        ExternalRelation external = createExternalRelation();

        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(external, TransportVersion.current()));

        assertTrue("Expected FragmentExec, got: " + physicalPlan.getClass().getSimpleName(), physicalPlan instanceof FragmentExec);
        FragmentExec fragment = (FragmentExec) physicalPlan;
        assertTrue(
            "Expected ExternalRelation inside fragment, got: " + fragment.fragment().getClass().getSimpleName(),
            fragment.fragment() instanceof ExternalRelation
        );
    }

    public void testMapperCreatesDistributedAggForExternalSource() {
        ExternalRelation external = createExternalRelation();
        List<Expression> groupings = List.of();
        List<? extends NamedExpression> aggregates = List.of();
        Aggregate aggregate = new Aggregate(SRC, external, groupings, aggregates);

        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(aggregate, TransportVersion.current()));

        assertTrue("Expected AggregateExec at top, got: " + physicalPlan.getClass().getSimpleName(), physicalPlan instanceof AggregateExec);
        AggregateExec aggExec = (AggregateExec) physicalPlan;
        assertEquals(AggregatorMode.FINAL, aggExec.getMode());
        assertTrue(
            "Expected ExchangeExec child, got: " + aggExec.child().getClass().getSimpleName(),
            aggExec.child() instanceof ExchangeExec
        );
        ExchangeExec exchange = (ExchangeExec) aggExec.child();
        assertTrue(
            "Expected FragmentExec child, got: " + exchange.child().getClass().getSimpleName(),
            exchange.child() instanceof FragmentExec
        );
        FragmentExec fragment = (FragmentExec) exchange.child();
        assertTrue(
            "Expected Aggregate inside fragment, got: " + fragment.fragment().getClass().getSimpleName(),
            fragment.fragment() instanceof Aggregate
        );
    }

    public void testMapperInsertsExchangeForLimitAboveExternalSource() {
        ExternalRelation external = createExternalRelation();
        Limit limit = new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external);

        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(limit, TransportVersion.current()));

        assertTrue("Expected LimitExec at top, got: " + physicalPlan.getClass().getSimpleName(), physicalPlan instanceof LimitExec);
        LimitExec limitExec = (LimitExec) physicalPlan;
        assertTrue(
            "Expected ExchangeExec child, got: " + limitExec.child().getClass().getSimpleName(),
            limitExec.child() instanceof ExchangeExec
        );
        ExchangeExec exchange = (ExchangeExec) limitExec.child();
        assertTrue(
            "Expected FragmentExec child, got: " + exchange.child().getClass().getSimpleName(),
            exchange.child() instanceof FragmentExec
        );
        FragmentExec fragment = (FragmentExec) exchange.child();
        assertTrue(
            "Expected Limit inside fragment, got: " + fragment.fragment().getClass().getSimpleName(),
            fragment.fragment() instanceof Limit
        );
    }

    public void testMapperInsertsExchangeForTopNAboveExternalSource() {
        ExternalRelation external = createExternalRelation();
        Attribute nameAttr = external.output().get(0);
        Order order = new Order(SRC, nameAttr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        TopN topN = new TopN(SRC, external, List.of(order), new Literal(SRC, 10, DataType.INTEGER), false);

        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(topN, TransportVersion.current()));

        assertTrue("Expected TopNExec at top, got: " + physicalPlan.getClass().getSimpleName(), physicalPlan instanceof TopNExec);
        TopNExec topNExec = (TopNExec) physicalPlan;
        assertTrue(
            "Expected ExchangeExec child, got: " + topNExec.child().getClass().getSimpleName(),
            topNExec.child() instanceof ExchangeExec
        );
        ExchangeExec exchange = (ExchangeExec) topNExec.child();
        assertTrue(
            "Expected FragmentExec child, got: " + exchange.child().getClass().getSimpleName(),
            exchange.child() instanceof FragmentExec
        );
        FragmentExec fragment = (FragmentExec) exchange.child();
        assertTrue(
            "Expected TopN inside fragment, got: " + fragment.fragment().getClass().getSimpleName(),
            fragment.fragment() instanceof TopN
        );
    }

    // --- integrateEsFilterIntoFragment behavior (the DSL request filter now applies to datasets via the rewrite, so the
    // former "filter not applied to external dataset" warning was removed) ---

    public void testIntegrateEsFilterNoWarningWithoutEsFilter() {
        ExternalRelation external = createExternalRelation();
        FragmentExec fragment = new FragmentExec(external);

        PhysicalPlan result = PlannerUtils.integrateEsFilterIntoFragment(fragment, null, TransportVersion.current());

        // no request filter at all -- nothing to warn about; unchecked warnings would fail teardown
        assertSame(fragment, result);
    }

    public void testIntegrateEsFilterNoWarningWithoutExternalSource() {
        EsRelation relation = createEsRelation();
        FragmentExec fragment = new FragmentExec(relation);

        PlannerUtils.integrateEsFilterIntoFragment(fragment, QueryBuilders.termQuery("name", "foo"), TransportVersion.current());

        // no ExternalRelation anywhere in the plan -- the warning must not fire; an unexpected warning
        // would otherwise fail this test at teardown (ESTestCase#ensureNoWarnings)
    }

    // --- Context validation tests ---

    public void testContextRejectsNullSplits() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalDistributionContext(createExternalSourceExec(), null, null, QueryPragmas.EMPTY)
        );
    }

    public void testContextRejectsNullPlan() {
        expectThrows(IllegalArgumentException.class, () -> new ExternalDistributionContext(null, List.of(), null, QueryPragmas.EMPTY));
    }

    public void testContextRejectsNullPlacement() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalDistributionContext(
                createExternalSourceExec(),
                List.of(),
                DiscoveryNodes.builder().build(),
                QueryPragmas.EMPTY,
                null
            )
        );
    }

    // --- Strategy resolution tests ---

    public void testResolveStrategyAdaptiveDefault() {
        ExternalDistributionStrategy strategy = ComputeService.resolveExternalDistributionStrategy(QueryPragmas.EMPTY);
        assertTrue(strategy instanceof AdaptiveStrategy);
    }

    public void testResolveStrategyCoordinatorOnly() {
        Settings settings = Settings.builder().put("external_distribution", "coordinator_only").build();
        QueryPragmas pragmas = new QueryPragmas(settings);
        ExternalDistributionStrategy strategy = ComputeService.resolveExternalDistributionStrategy(pragmas);
        assertTrue(strategy instanceof CoordinatorOnlyStrategy);
    }

    public void testResolveStrategyRoundRobin() {
        Settings settings = Settings.builder().put("external_distribution", "round_robin").build();
        QueryPragmas pragmas = new QueryPragmas(settings);
        ExternalDistributionStrategy strategy = ComputeService.resolveExternalDistributionStrategy(pragmas);
        assertTrue(strategy instanceof RoundRobinStrategy);
    }

    public void testRequestPagedListingAdaptiveLimitOnly() {
        PhysicalPlan limitPlan = new LimitExec(SRC, createExternalSourceExec(), new Literal(SRC, 10, DataType.INTEGER), null);
        assertTrue(ComputeService.requestPagedListing(limitPlan, QueryPragmas.EMPTY));
        assertFalse(ComputeService.requestPagedListing(createExternalSourceExec(), QueryPragmas.EMPTY));
    }

    public void testRequestPagedListingRoundRobinStaysEager() {
        PhysicalPlan limitPlan = new LimitExec(SRC, createExternalSourceExec(), new Literal(SRC, 10, DataType.INTEGER), null);
        QueryPragmas roundRobin = new QueryPragmas(Settings.builder().put("external_distribution", "round_robin").build());
        assertFalse(ComputeService.requestPagedListing(limitPlan, roundRobin));
        QueryPragmas pinned = new QueryPragmas(Settings.builder().put("external_distribution", "coordinator_only").build());
        assertTrue(ComputeService.requestPagedListing(limitPlan, pinned));
        assertFalse(ComputeService.requestPagedListing(createExternalSourceExec(), pinned));
        PhysicalPlan pinnedStats = new AggregateExec(
            SRC,
            createExternalSourceExec(),
            List.of(),
            List.of(),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );
        assertTrue("coordinator_only reducing plan pages by default", ComputeService.requestPagedListing(pinnedStats, pinned));
        QueryPragmas pinnedOff = new QueryPragmas(
            Settings.builder()
                .put("external_distribution", "coordinator_only")
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false)
                .build()
        );
        assertFalse(ComputeService.requestPagedListing(pinnedStats, pinnedOff));
    }

    public void testRequestPagedListingStatsIsEager() {
        PhysicalPlan agg = new AggregateExec(SRC, createExternalSourceExec(), List.of(), List.of(), AggregatorMode.SINGLE, List.of(), null);
        assertFalse(ComputeService.requestPagedListing(agg, QueryPragmas.EMPTY));
        PhysicalPlan limitThenStats = new LimitExec(SRC, agg, new Literal(SRC, 10, DataType.INTEGER), null);
        assertFalse(ComputeService.requestPagedListing(limitThenStats, QueryPragmas.EMPTY));
    }

    public void testRequestPagedListingFilterThenLimitPages() {
        FieldAttribute field = new FieldAttribute(
            SRC,
            "x",
            new EsField("x", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        PhysicalPlan filter = new FilterExec(
            SRC,
            createExternalSourceExec(),
            new GreaterThan(SRC, field, new Literal(SRC, 0, DataType.INTEGER))
        );
        assertFalse(ComputeService.requestPagedListing(filter, QueryPragmas.EMPTY));
        PhysicalPlan filterThenLimit = new LimitExec(SRC, filter, new Literal(SRC, 10, DataType.INTEGER), null);
        assertTrue(ComputeService.requestPagedListing(filterThenLimit, QueryPragmas.EMPTY));
    }

    public void testRequestPagedListingReducingGateTable() {
        PhysicalPlan stats = new AggregateExec(
            SRC,
            createExternalSourceExec(),
            List.of(),
            List.of(),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );
        PhysicalPlan limitPlan = new LimitExec(SRC, createExternalSourceExec(), new Literal(SRC, 10, DataType.INTEGER), null);
        DiscoveryNode local = DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNode remote = DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNodes single = DiscoveryNodes.builder().add(local).build();
        DiscoveryNodes multi = DiscoveryNodes.builder().add(local).add(remote).build();
        DiscoveryNode index = DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build();
        DiscoveryNodes indexOnly = DiscoveryNodes.builder().add(index).build();
        QueryPragmas pagedAdaptive = pagedReducers(null);
        QueryPragmas pagedPinned = pagedReducers("coordinator_only");
        QueryPragmas pagedRoundRobin = pagedReducers("round_robin");
        QueryPragmas pagedOff = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false).build());

        assertTrue(
            "pinned reducing plan pages",
            ComputeService.requestPagedListing(stats, pagedPinned, multi, local, null, TransportVersion.current())
        );
        assertTrue(
            "single-node reducing plan pages",
            ComputeService.requestPagedListing(stats, pagedAdaptive, single, local, null, TransportVersion.current())
        );
        assertTrue(
            "index-only reducing plan pages",
            ComputeService.requestPagedListing(stats, pagedAdaptive, indexOnly, index, null, TransportVersion.current())
        );
        PhysicalPlan distributedStats = new AggregateExec(
            SRC,
            new ExchangeExec(SRC, new FragmentExec(new Aggregate(SRC, createExternalRelation(), List.of(), List.of()))),
            List.of(),
            List.of(),
            AggregatorMode.FINAL,
            List.of(),
            null
        );
        assertTrue(
            "multi-node broker-capable STATS pages when TransportVersion supports split broker",
            ComputeService.requestPagedListing(
                distributedStats,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertFalse(
            "multi-node mixed version below ESQL_EXTERNAL_SPLIT_BROKER stays eager",
            ComputeService.requestPagedListing(distributedStats, pagedAdaptive, multi, local, null, TransportVersion.minimumCompatible())
        );
        assertTrue(
            "default QueryPragmas.EMPTY enables paged reducers",
            ComputeService.requestPagedListing(stats, QueryPragmas.EMPTY, single, local, null, TransportVersion.current())
        );
        assertFalse(
            "pragma off stays eager",
            ComputeService.requestPagedListing(stats, pagedOff, single, local, null, TransportVersion.current())
        );
        assertFalse(
            "round_robin stays eager",
            ComputeService.requestPagedListing(stats, pagedRoundRobin, single, local, null, TransportVersion.current())
        );
        assertFalse("2-arg STATS stays eager without a local node", ComputeService.requestPagedListing(stats, pagedAdaptive));
        assertTrue("LIMIT-only still pages without the reducer pragma", ComputeService.requestPagedListing(limitPlan, QueryPragmas.EMPTY));
        assertTrue(
            "LIMIT-only still pages when pinned",
            ComputeService.requestPagedListing(limitPlan, pagedPinned, multi, local, null, TransportVersion.current())
        );
    }

    public void testMultiNodePagedReducerGateTable() {
        DiscoveryNode local = DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNode remote = DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNodes multi = DiscoveryNodes.builder().add(local).add(remote).build();
        QueryPragmas pagedAdaptive = pagedReducers(null);

        PhysicalPlan stats = new AggregateExec(
            SRC,
            new ExchangeExec(SRC, new FragmentExec(new Aggregate(SRC, createExternalRelation(), List.of(), List.of()))),
            List.of(),
            List.of(),
            AggregatorMode.FINAL,
            List.of(),
            null
        );
        PhysicalPlan limitBy = new LimitByExec(
            SRC,
            new ExchangeExec(
                SRC,
                new FragmentExec(new LimitBy(SRC, new Literal(SRC, 5, DataType.INTEGER), createExternalRelation(), List.of()))
            ),
            new Literal(SRC, 5, DataType.INTEGER),
            List.of(),
            null
        );
        PhysicalPlan topN = new TopNExec(
            SRC,
            new ExchangeExec(
                SRC,
                new FragmentExec(new TopN(SRC, createExternalRelation(), List.of(), new Literal(SRC, 5, DataType.INTEGER), false))
            ),
            List.of(),
            new Literal(SRC, 5, DataType.INTEGER),
            null
        );
        PhysicalPlan topNBy = new TopNByExec(
            SRC,
            new ExchangeExec(
                SRC,
                new FragmentExec(new TopNBy(SRC, createExternalRelation(), List.of(), new Literal(SRC, 5, DataType.INTEGER), List.of()))
            ),
            List.of(),
            new Literal(SRC, 5, DataType.INTEGER),
            List.of(),
            null
        );
        PhysicalPlan topNNoFragmentReduction = new TopNExec(
            SRC,
            new ExchangeExec(SRC, new FragmentExec(createExternalRelation())),
            List.of(),
            new Literal(SRC, 5, DataType.INTEGER),
            null
        );
        PhysicalPlan twoSources = new AggregateExec(
            SRC,
            new HashJoinExec(
                SRC,
                new ExchangeExec(SRC, createExternalSourceExec()),
                createExternalSourceExec(),
                List.of(),
                List.of(),
                List.of(),
                JoinTypes.LEFT,
                false
            ),
            List.of(),
            List.of(),
            AggregatorMode.FINAL,
            List.of(),
            null
        );

        assertTrue(
            ComputeService.multiNodePagedReducer(stats, pagedAdaptive, multi, local, null, DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER)
        );
        assertTrue(
            ComputeService.multiNodePagedReducer(
                limitBy,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertTrue(
            ComputeService.multiNodePagedReducer(
                topN,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertTrue(
            ComputeService.multiNodePagedReducer(
                topNBy,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertFalse(
            "broker-capable older worker without ranked-pull support keeps TopN eager",
            ComputeService.multiNodePagedReducer(topN, pagedAdaptive, multi, local, null, DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER)
        );
        assertFalse(
            "broker-capable older worker without ranked-pull support keeps TopNBy eager",
            ComputeService.multiNodePagedReducer(
                topNBy,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        PhysicalPlan statsThenSort = new TopNExec(SRC, stats, List.of(), new Literal(SRC, 5, DataType.INTEGER), null);
        assertTrue(
            "coordinator-side TopN above STATS still uses ESQL_EXTERNAL_SPLIT_BROKER",
            ComputeService.multiNodePagedReducer(
                statsThenSort,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        // Preserves pre-existing STATS and LIMIT BY eligibility when reduction sits above the exchange
        // (e.g., LIMIT 5 | STATS c = COUNT(*)).
        PhysicalPlan statsAboveExchange = new AggregateExec(
            SRC,
            new ExchangeExec(SRC, new FragmentExec(createExternalRelation())),
            List.of(),
            List.of(),
            AggregatorMode.FINAL,
            List.of(),
            null
        );
        assertTrue(
            "STATS above exchange preserves paged eligibility on ESQL_EXTERNAL_SPLIT_BROKER",
            ComputeService.multiNodePagedReducer(
                statsAboveExchange,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        PhysicalPlan limitByAboveExchange = new LimitByExec(
            SRC,
            new ExchangeExec(SRC, new FragmentExec(createExternalRelation())),
            new Literal(SRC, 5, DataType.INTEGER),
            List.of(),
            null
        );
        assertTrue(
            "LIMIT BY above exchange preserves paged eligibility on ESQL_EXTERNAL_SPLIT_BROKER",
            ComputeService.multiNodePagedReducer(
                limitByAboveExchange,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        PhysicalPlan topNUnderStatsAboveExchange = new AggregateExec(
            SRC,
            new ExchangeExec(
                SRC,
                new FragmentExec(new TopN(SRC, createExternalRelation(), List.of(), new Literal(SRC, 5, DataType.INTEGER), false))
            ),
            List.of(),
            List.of(),
            AggregatorMode.FINAL,
            List.of(),
            null
        );
        assertTrue(
            "LIMIT 5 | STATS with TopN under exchange stays paged-eligible with ranked-pull support",
            ComputeService.multiNodePagedReducer(
                topNUnderStatsAboveExchange,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertFalse(
            "LIMIT 5 | STATS with TopN under exchange requires ranked-pull support",
            ComputeService.multiNodePagedReducer(
                topNUnderStatsAboveExchange,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertFalse(
            "TopN without reduction in data-node fragment stays eager on multi-node",
            ComputeService.multiNodePagedReducer(
                topNNoFragmentReduction,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertFalse(
            "multi-source stays eager",
            ComputeService.multiNodePagedReducer(
                twoSources,
                pagedAdaptive,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertFalse(
            "mixed version stays eager",
            ComputeService.multiNodePagedReducer(stats, pagedAdaptive, multi, local, null, TransportVersion.minimumCompatible())
        );
        assertFalse(
            "mixed version TopN stays eager",
            ComputeService.multiNodePagedReducer(topN, pagedAdaptive, multi, local, null, TransportVersion.minimumCompatible())
        );

        QueryPragmas pagedAdaptiveAffinity = pagedReducers(ComputeService.ADAPTIVE_AFFINITY_DISTRIBUTION);
        assertTrue(
            "adaptive_affinity STATS is eligible for multi-node paged reducer",
            ComputeService.multiNodePagedReducer(
                stats,
                pagedAdaptiveAffinity,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertTrue(
            "adaptive_affinity LIMIT BY is eligible for multi-node paged reducer",
            ComputeService.multiNodePagedReducer(
                limitBy,
                pagedAdaptiveAffinity,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertTrue(
            "adaptive_affinity TopN is eligible with ranked-pull support",
            ComputeService.multiNodePagedReducer(
                topN,
                pagedAdaptiveAffinity,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL
            )
        );
        assertFalse(
            "adaptive_affinity TopN requires ranked-pull support",
            ComputeService.multiNodePagedReducer(
                topN,
                pagedAdaptiveAffinity,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertTrue(
            "adaptive_affinity requestPagedListing delegates to multiNodePagedReducer",
            ComputeService.requestPagedListing(
                stats,
                pagedAdaptiveAffinity,
                multi,
                local,
                null,
                DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER
            )
        );
        assertFalse(
            "adaptive_affinity stays eager below ESQL_EXTERNAL_SPLIT_BROKER",
            ComputeService.multiNodePagedReducer(stats, pagedAdaptiveAffinity, multi, local, null, TransportVersion.minimumCompatible())
        );
    }

    public void testShouldAwaitExternalWorkerSkipsNonEligiblePagedPlans() {
        DiscoveryNode local = DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build();
        DiscoveryNode joining = DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNodes cluster = DiscoveryNodes.builder().add(local).add(joining).build();
        UnaryOperator<DiscoveryNodes> allJoiningReady = nodes -> DiscoveryNodes.builder().add(local).build();
        QueryPragmas pagedAdaptive = pagedReducers(null);
        TransportVersion minVer = DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER;
        TransportVersion rankedVer = DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL;

        PhysicalPlan statsWithCont = statsPlanWithContinuation();
        boolean statsWithContPaged = ComputeService.multiNodePagedReducer(statsWithCont, pagedAdaptive, cluster, local, null, minVer);
        assertTrue(statsWithContPaged);
        var statsCollected = new ComputeService.CollectedSplits(statsWithCont, List.of(), minVer);
        assertTrue(
            "eligible multi-node paged STATS with continuation waits for joining worker even with 0 page-1 splits",
            ComputeService.shouldAwaitExternalWorker(
                statsCollected,
                pagedAdaptive,
                cluster,
                local,
                null,
                allJoiningReady,
                statsWithContPaged
            )
        );

        PhysicalPlan topNWithCont = topNPlanWithContinuation();
        boolean topNWithContPaged = ComputeService.multiNodePagedReducer(topNWithCont, pagedAdaptive, cluster, local, null, rankedVer);
        assertTrue(topNWithContPaged);
        var topNWithContCollected = new ComputeService.CollectedSplits(topNWithCont, List.of(), rankedVer);
        assertTrue(
            "eligible multi-node paged TopN with continuation waits for joining worker even with 0 page-1 splits",
            ComputeService.shouldAwaitExternalWorker(
                topNWithContCollected,
                pagedAdaptive,
                cluster,
                local,
                null,
                allJoiningReady,
                topNWithContPaged
            )
        );

        PhysicalPlan statsWithoutCont = statsPlan(null);
        var emptyStatsCollected = new ComputeService.CollectedSplits(statsWithoutCont, List.of(), minVer);
        assertFalse(
            "0-split grouped STATS without continuation collapses locally even when multiNodePaged=true",
            ComputeService.shouldAwaitExternalWorker(emptyStatsCollected, pagedAdaptive, cluster, local, null, allJoiningReady, true)
        );

        PhysicalPlan limitWithCont = new LimitExec(
            SRC,
            createExternalSourceExec().withListingContinuation(listingContinuation()),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        boolean limitPaged = ComputeService.multiNodePagedReducer(limitWithCont, pagedAdaptive, cluster, local, null, minVer);
        assertFalse(limitPaged);
        var limitCollected = new ComputeService.CollectedSplits(limitWithCont, List.of(), minVer);
        assertFalse(
            "paged LIMIT stays coordinator-local without awaiting joining workers",
            ComputeService.shouldAwaitExternalWorker(limitCollected, pagedAdaptive, cluster, local, null, allJoiningReady, limitPaged)
        );

        PhysicalPlan topN = new ExchangeExec(
            SRC,
            new TopNExec(SRC, createExternalSourceExec(), List.of(), new Literal(SRC, 5, DataType.INTEGER), null)
        );
        boolean topNPaged = ComputeService.multiNodePagedReducer(topN, pagedAdaptive, cluster, local, null, minVer);
        assertFalse(topNPaged);
        var topNEmpty = new ComputeService.CollectedSplits(topN, List.of(), minVer);
        assertFalse(
            "non-eligible 0-split TopN without fragment reduction must not await joining workers",
            ComputeService.shouldAwaitExternalWorker(topNEmpty, pagedAdaptive, cluster, local, null, allJoiningReady, topNPaged)
        );
    }

    public void testSpeculativeContinuationDeclinedForBrokerDispatchWhenWorkerJoins() throws Exception {
        DiscoveryNode local = DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build();
        DiscoveryNode remote = DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNodes singleNode = DiscoveryNodes.builder().add(local).build();
        DiscoveryNodes twoNodes = DiscoveryNodes.builder().add(local).add(remote).build();
        QueryPragmas pagedAdaptive = pagedReducers(null);
        TransportVersion minVer = DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER;
        Configuration config = new Configuration(
            Instant.EPOCH,
            Locale.ROOT,
            "test",
            "test",
            pagedAdaptive,
            1000,
            1000,
            null,
            false,
            Map.of(),
            0L,
            false,
            1000,
            1000,
            ResolvedSettings.EMPTY,
            Map.of()
        );
        String recursivePattern = "s3://bucket/logs/" + "**/*.csv";
        StorageEntry d0File = new StorageEntry(StoragePath.of("s3://bucket/logs/d0/f0.csv"), 10, Instant.EPOCH);
        StorageEntry d1File = new StorageEntry(StoragePath.of("s3://bucket/logs/d1/f1.csv"), 10, Instant.EPOCH);
        StorageProvider provider = new StorageProvider() {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                String p = prefix.toString();
                if (p.endsWith("/logs") || p.endsWith("/logs/")) {
                    return new StorageChildren(
                        List.of(),
                        List.of(StoragePath.of("s3://bucket/logs/d0"), StoragePath.of("s3://bucket/logs/d1"))
                    );
                }
                return new StorageChildren(List.of(p.contains("/d0") ? d0File : d1File), List.of());
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ListingPage listObjectsPage(StoragePath prefix, @Nullable String namePrefix, boolean recursive, @Nullable String token) {
                return new ListingPage(List.of(prefix.toString().contains("/d0") ? d0File : d1File), null);
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageEntry objectMetadata(StoragePath path) throws IOException {
                throw new IOException("unused");
            }

            @Override
            public boolean exists(StoragePath path) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3");
            }

            @Override
            public boolean supportsStableMetadata() {
                return true;
            }

            @Override
            public boolean listsInKeyOrder() {
                return true;
            }

            @Override
            public boolean supportsDurableContinuation() {
                return true;
            }

            @Override
            public void close() {}
        };

        try (StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
            FileSplitProvider fsp = new FileSplitProvider(64 * 1024 * 1024L, null, registry, null, Settings.EMPTY);
            PhysicalPlan baseStats = statsPlan(null);

            // Discovery starts with only 1 node ready: multiNodePagedReducer is false -> speculative look-ahead enabled.
            boolean allowSpeculative1Node = ComputeService.multiNodePagedReducer(
                baseStats,
                pagedAdaptive,
                singleNode,
                local,
                null,
                minVer
            ) == false;
            assertTrue(allowSpeculative1Node);
            SplitDiscoveryContext specCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", recursivePattern),
                GlobExpander.truncatedFileListOf(List.of(d0File), recursivePattern),
                Map.of(),
                Map.of("format", "csv", "schema_resolution", "first_file_wins"),
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withSpeculativeLookAhead(allowSpeculative1Node);
            PlainActionFuture<SplitDiscoveryResult> specFuture = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(specCtx, EsExecutors.DIRECT_EXECUTOR_SERVICE, specFuture);
            SplitDiscoveryResult specResult = specFuture.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(specResult.resume());
            assertTrue(specResult.resume().hasFanOut());
            assertTrue(FileSplitProvider.hasSpeculativeLookAhead(specResult.resume().fanOut()));

            ListingContinuation specCont = new ListingContinuation(
                specCtx,
                specResult.resume(),
                null,
                specResult.planningReservation(),
                true
            );
            PhysicalPlan specPlan = statsPlan(specCont);
            try {
                // Topology transition: a 2nd worker joins before post-discovery placement.
                assertTrue(ComputeService.hasSpeculativeContinuation(specPlan));
                assertFalse(
                    "speculative continuation must keep multiNodePagedReducer false after 2nd worker joins",
                    ComputeService.multiNodePagedReducer(specPlan, pagedAdaptive, twoNodes, local, null, minVer)
                );
                ComputeService.ExternalDistributionResult declined = ComputeService.applyExternalDistributionStrategy(
                    new ComputeService.CollectedSplits(specPlan, specResult.splits(), minVer),
                    config,
                    SiblingPlacement.SINGLE,
                    true,
                    local.getId(),
                    List.of(local, remote),
                    twoNodes
                );
                assertEquals(
                    "speculative continuation must stay on coordinator even after 2nd worker joins",
                    Set.of(local.getId()),
                    declined.distributionPlan().nodeAssignments().keySet()
                );

                ExchangeSinkExec dataNodePlan = new ExchangeSinkExec(
                    SRC,
                    List.of(),
                    false,
                    createExternalSourceExec().withListingContinuation(specCont)
                );
                expectThrows(
                    IllegalStateException.class,
                    () -> ComputeService.setupSplitBroker(
                        "sess-spec",
                        local.getId(),
                        dataNodePlan,
                        new ExternalDistributionPlan(Map.of(local.getId(), specResult.splits(), remote.getId(), List.of()), true),
                        2,
                        2,
                        () -> false,
                        null,
                        new ExternalSplitBrokerRegistry(),
                        new AtomicReference<>()
                    )
                );
            } finally {
                SplitDiscoveryPhase.closeContinuation(specCont);
            }

            // Contrast: discovery starting on a 2-node cluster disables speculative look-ahead pre-LIST and accepts broker dispatch.
            boolean allowSpeculative2Node = ComputeService.multiNodePagedReducer(
                baseStats,
                pagedAdaptive,
                twoNodes,
                local,
                null,
                minVer
            ) == false;
            assertFalse(allowSpeculative2Node);
            SplitDiscoveryContext nonSpecCtx = specCtx.withSpeculativeLookAhead(allowSpeculative2Node);
            PlainActionFuture<SplitDiscoveryResult> nonSpecFuture = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(nonSpecCtx, EsExecutors.DIRECT_EXECUTOR_SERVICE, nonSpecFuture);
            SplitDiscoveryResult nonSpecResult = nonSpecFuture.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(nonSpecResult.resume());
            assertTrue(nonSpecResult.resume().hasFanOut());

            ListingContinuation nonSpecCont = new ListingContinuation(
                nonSpecCtx,
                nonSpecResult.resume(),
                null,
                nonSpecResult.planningReservation(),
                true
            );
            PhysicalPlan nonSpecPlan = statsPlan(nonSpecCont);
            try {
                assertFalse(FileSplitProvider.hasSpeculativeLookAhead(nonSpecResult.resume().fanOut()));
                assertFalse(ComputeService.hasSpeculativeContinuation(nonSpecPlan));
                assertTrue(ComputeService.multiNodePagedReducer(nonSpecPlan, pagedAdaptive, twoNodes, local, null, minVer));
                ComputeService.ExternalDistributionResult accepted = ComputeService.applyExternalDistributionStrategy(
                    new ComputeService.CollectedSplits(nonSpecPlan, nonSpecResult.splits(), minVer),
                    config,
                    SiblingPlacement.SINGLE,
                    true,
                    local.getId(),
                    List.of(local, remote),
                    twoNodes
                );
                assertTrue("non-speculative continuation must be accepted for broker dispatch", accepted.isDistributed());
                assertEquals(Set.of(local.getId(), remote.getId()), accepted.distributionPlan().nodeAssignments().keySet());
            } finally {
                SplitDiscoveryPhase.closeContinuation(nonSpecCont);
            }
        }
    }

    public void testCoordinatorOnlyScanPredicate() {
        DiscoveryNode local = DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNode remote = DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build();
        DiscoveryNodes single = DiscoveryNodes.builder().add(local).build();
        DiscoveryNodes multi = DiscoveryNodes.builder().add(local).add(remote).build();
        QueryPragmas pinned = new QueryPragmas(Settings.builder().put("external_distribution", "coordinator_only").build());

        assertTrue(ComputeService.coordinatorOnlyScan(pinned, multi, local));
        assertTrue(ComputeService.coordinatorOnlyScan(QueryPragmas.EMPTY, single, local));
        assertFalse(ComputeService.coordinatorOnlyScan(QueryPragmas.EMPTY, multi, local));
        assertFalse(ComputeService.coordinatorOnlyScan(QueryPragmas.EMPTY, multi, null));
        assertFalse(ComputeService.coordinatorOnlyScan(QueryPragmas.EMPTY, single, null));
    }

    public void testPlaceCoordinatorScanSelfAssignsContinuationAtAnySplitCount() {
        for (int splitCount : new int[] { 0, 1, 3 }) {
            List<ExternalSplit> splits = fileSplits(splitCount);
            PhysicalPlan plan = statsPlanWithContinuation();
            var result = ComputeService.placeCoordinatorScan(plan, splits, "index-1");
            assertTrue("continuation with " + splitCount + " splits must self-assign", result.isDistributed());
            assertEquals(Set.of("index-1"), result.distributionPlan().nodeAssignments().keySet());
            assertEquals(splitCount, result.distributionPlan().nodeAssignments().get("index-1").size());
            assertTrue(result.coordinatorSplits().isEmpty());
        }
    }

    public void testPlaceCoordinatorScanCollapsesEmptySplitsWithoutContinuation() {
        PhysicalPlan plan = statsPlan(null);
        var result = ComputeService.placeCoordinatorScan(plan, List.of(), "index-1");
        assertFalse(result.isDistributed());
        assertNull(result.distributionPlan());
        assertTrue(result.coordinatorSplits().isEmpty());
    }

    public void testLocalExternalScanResultSelfAssignsContinuationWithOneSplit() {
        List<ExternalSplit> splits = fileSplits(1);
        var result = ComputeService.localExternalScanResult(statsPlanWithContinuation(), splits, "index-1");
        assertTrue(result.isDistributed());
        assertEquals(Set.of("index-1"), result.distributionPlan().nodeAssignments().keySet());
        assertEquals(1, result.distributionPlan().nodeAssignments().get("index-1").size());
    }

    public void testStampReducingContinuationsMarksReducerNotLimit() {
        ExternalSourceExec exec = createExternalSourceExec().withListingContinuation(listingContinuation());
        ExternalSourceExec stamped = (ExternalSourceExec) ComputeService.stampReducingContinuations(statsPlan(null), exec);
        assertTrue(stamped.listingContinuation().reducing());
        ExternalSourceExec limit = (ExternalSourceExec) ComputeService.stampReducingContinuations(createExternalSourceExec(), exec);
        assertFalse(limit.listingContinuation().reducing());
    }

    public void testIsExternalSourceComputeIncludesEmptySplitsWithContinuation() {
        PhysicalPlan with = createExternalSourceExec().withListingContinuation(listingContinuation());
        PhysicalPlan flagged = createExternalSourceExec().withPagedListing(true);
        PhysicalPlan without = createExternalSourceExec();
        DynamicSplitSourceRef dynamicRef = new DynamicSplitSourceRef("session", "coord-0", 2);
        assertTrue(ComputeService.isExternalSourceCompute(fileSplits(1), without, null));
        assertTrue(ComputeService.isExternalSourceCompute(List.of(), with, null));
        assertTrue(
            "serialized flag without continuation still routes to external compute",
            ComputeService.isExternalSourceCompute(List.of(), flagged, null)
        );
        assertTrue(
            "dynamic split source ref routes empty-split worker to external compute",
            ComputeService.isExternalSourceCompute(List.of(), without, dynamicRef)
        );
        assertFalse(ComputeService.isExternalSourceCompute(List.of(), without, null));
    }

    public void testWithoutPagedListingClearsExecAndFragmentRelation() {
        ExternalSourceExec exec = createExternalSourceExec().withListingContinuation(listingContinuation());
        PhysicalPlan clearedExec = ComputeService.withoutPagedListing(exec);
        assertFalse(ComputeService.hasPagedListing(clearedExec));
        assertFalse(ComputeService.hasListingContinuation(clearedExec));

        FragmentExec fragment = new FragmentExec(createExternalRelation().withListingContinuation(listingContinuation()));
        PhysicalPlan clearedFragment = ComputeService.withoutPagedListing(fragment);
        assertFalse(ComputeService.hasPagedListing(clearedFragment));
        assertFalse(ComputeService.hasListingContinuation(clearedFragment));
    }

    public void testSetupSplitBrokerFailureAndCleanupIndependent() {
        AtomicInteger page1Closes = new AtomicInteger();
        AtomicInteger fanOutCloses = new AtomicInteger();
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation continuation = new ListingContinuation(
            seed,
            new ListingResume("tok-1", 0, 0, 0, fanOutCloses::incrementAndGet),
            null,
            page1Closes::incrementAndGet,
            true
        );
        ExchangeSinkExec dataNodePlan = new ExchangeSinkExec(
            SRC,
            List.of(),
            false,
            createExternalSourceExec().withListingContinuation(continuation)
        );
        ExternalDistributionPlan distPlan = new ExternalDistributionPlan(Map.of("n1", fileSplits(1), "n2", fileSplits(1)), true);
        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        AtomicReference<ExternalSplitBroker> existingRef = new AtomicReference<>();

        ComputeService.SplitBrokerSetup firstSetup = ComputeService.setupSplitBroker(
            "sess-1",
            "coord-0",
            dataNodePlan,
            distPlan,
            2,
            2,
            () -> false,
            null,
            registry,
            existingRef
        );
        assertEquals("sess-1", firstSetup.splitSourceRef().sessionId());
        assertNotNull("broker setup must hand first-page reservation to dispatch", firstSetup.firstPageReservation());
        assertEquals("broker setup must retain page-1 reservation until dispatch handoff", 0, page1Closes.get());
        assertEquals("continuation fanOut stays open while broker is active", 0, fanOutCloses.get());
        firstSetup.firstPageReservation().close();
        assertEquals(1, page1Closes.get());

        // Duplicate registration throws and must close the newly created queue + page-1 reservation without evicting existing broker.
        AtomicInteger dupPage1Closes = new AtomicInteger();
        AtomicInteger dupFanOutCloses = new AtomicInteger();
        ExchangeSinkExec dupPlan = new ExchangeSinkExec(
            SRC,
            List.of(),
            false,
            createExternalSourceExec().withListingContinuation(
                new ListingContinuation(
                    seed,
                    new ListingResume("tok-2", 0, 0, 0, dupFanOutCloses::incrementAndGet),
                    null,
                    dupPage1Closes::incrementAndGet,
                    true
                )
            )
        );
        AtomicReference<ExternalSplitBroker> dupRef = new AtomicReference<>();
        Throwable dupError = expectThrows(
            Throwable.class,
            () -> ComputeService.setupSplitBroker("sess-1", "coord-0", dupPlan, distPlan, 2, 2, () -> false, null, registry, dupRef)
        );
        assertTrue(
            "expected duplicate broker failure, got " + dupError,
            Assertions.ENABLED ? dupError instanceof AssertionError : dupError instanceof IllegalStateException
        );
        ComputeService.closeSplitBrokerSafely("sess-1", registry, dupRef.get());
        assertEquals("duplicate setup failure must close page-1 reservation", 1, dupPage1Closes.get());
        assertEquals("duplicate setup failure must close continuation fanOut", 1, dupFanOutCloses.get());
        assertEquals("existing continuation fanOut must stay open", 0, fanOutCloses.get());

        // Cleanup closes broker and removes it from registry even when removeExchangeSource throws.
        AtomicInteger trackedCloses = new AtomicInteger();
        AtomicReference<Releasable> trackedCpu = new AtomicReference<>(trackedCloses::incrementAndGet);
        AtomicInteger teardownPage1Closes = new AtomicInteger();
        AtomicReference<Releasable> teardownPage1Ref = new AtomicReference<>(teardownPage1Closes::incrementAndGet);
        expectThrows(RuntimeException.class, () -> ComputeService.cleanupExternalDistribution("sess-1", () -> {
            throw new RuntimeException("boom");
        }, trackedCpu, registry, existingRef.get(), teardownPage1Ref));
        assertEquals(1, trackedCloses.get());
        assertEquals(1, teardownPage1Closes.get());
        assertNull(teardownPage1Ref.get());
        assertEquals(1, fanOutCloses.get());
        assertFalse(registry.remove("sess-1", existingRef.get()));
    }

    public void testRequireListingContinuationAfterLocalPlanFailsClosed() {
        PhysicalPlan with = createExternalSourceExec().withListingContinuation(listingContinuation());
        PhysicalPlan without = createExternalSourceExec();
        ComputeService.requireListingContinuationAfterLocalPlan(with, with);
        ComputeService.requireListingContinuationAfterLocalPlan(without, without);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> ComputeService.requireListingContinuationAfterLocalPlan(with, without)
        );
        assertTrue(e.getMessage().contains("page-1-only"));
    }

    /**
     * A serialized hop drops the continuation and keeps {@code pagedListing}. Fail closed on that
     * shape so a page-1-only COUNT cannot succeed.
     */
    public void testRequirePagedListingHasContinuationFailsWhenFlagLacksContinuation() {
        PhysicalPlan flagged = createExternalSourceExec().withPagedListing(true);
        ComputeService.requirePagedListingHasContinuation(createExternalSourceExec());
        ComputeService.requirePagedListingHasContinuation(createExternalSourceExec().withListingContinuation(listingContinuation()));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> ComputeService.requirePagedListingHasContinuation(flagged)
        );
        assertTrue(e.getMessage().contains("page-1-only"));
        IllegalStateException after = expectThrows(
            IllegalStateException.class,
            () -> ComputeService.requireListingContinuationAfterLocalPlan(flagged, createExternalSourceExec())
        );
        assertTrue(after.getMessage().contains("page-1-only"));
    }

    public void testLocalPlanKeepsListingContinuationWithEmptySplits() {
        ExternalRelation external = createExternalRelation().withListingContinuation(listingContinuation());
        FragmentExec fragment = new FragmentExec(external);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        List<ExternalSourceExec> sources = new ArrayList<>();
        expanded.forEachDown(ExternalSourceExec.class, sources::add);
        assertEquals(1, sources.size());
        assertNotNull("Stage 0: continuation must survive localPlan with empty splits", sources.get(0).listingContinuation());
        assertEquals("tok-1", sources.get(0).listingContinuation().resume().token());
        ComputeService.requireListingContinuationAfterLocalPlan(sink, expanded);
    }

    // --- Exchange collapsing tests (safety net for PR5) ---

    public void testCollapseExternalSourceExchangeRemovesExchange() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        ExchangeExec exchange = new ExchangeExec(SRC, externalSource);
        LimitExec limit = new LimitExec(SRC, exchange, new Literal(SRC, 10, DataType.INTEGER), null);

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(limit);

        assertTrue("Expected LimitExec at top", collapsed instanceof LimitExec);
        LimitExec collapsedLimit = (LimitExec) collapsed;
        assertTrue(
            "Expected ExternalSourceExec directly under LimitExec, got: " + collapsedLimit.child().getClass().getSimpleName(),
            collapsedLimit.child() instanceof ExternalSourceExec
        );
    }

    public void testCollapseExternalSourceExchangePreservesNonExternalExchanges() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        AggregateExec agg = new AggregateExec(SRC, externalSource, List.of(), List.of(), AggregatorMode.INITIAL, List.of(), null);
        ExchangeExec exchange = new ExchangeExec(SRC, agg);

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(exchange);

        assertTrue("Exchange wrapping non-ExternalSourceExec should be preserved", collapsed instanceof ExchangeExec);
    }

    public void testCollapseDoesNothingWhenNoExchanges() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        LimitExec limit = new LimitExec(SRC, externalSource, new Literal(SRC, 10, DataType.INTEGER), null);

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(limit);

        assertTrue(collapsed instanceof LimitExec);
        LimitExec collapsedLimit = (LimitExec) collapsed;
        assertTrue(collapsedLimit.child() instanceof ExternalSourceExec);
    }

    public void testCollapseWithSplitsOnExternalSource() {
        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of()),
            new FileSplit("parquet", StoragePath.of("s3://bucket/file2.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );
        ExternalSourceExec externalSource = createExternalSourceExec().withSplits(splits);
        ExchangeExec exchange = new ExchangeExec(SRC, externalSource);
        LimitExec limit = new LimitExec(SRC, exchange, new Literal(SRC, 10, DataType.INTEGER), null);

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(limit);

        assertTrue(collapsed instanceof LimitExec);
        LimitExec collapsedLimit = (LimitExec) collapsed;
        assertTrue(collapsedLimit.child() instanceof ExternalSourceExec);
        ExternalSourceExec collapsedSource = (ExternalSourceExec) collapsedLimit.child();
        assertEquals(2, collapsedSource.splits().size());
    }

    public void testCollapseFragmentExecExchangeRemovesExchange() {
        ExternalRelation external = createExternalRelation();
        FragmentExec fragment = new FragmentExec(external);
        ExchangeExec exchange = new ExchangeExec(SRC, fragment);
        LimitExec limit = new LimitExec(SRC, exchange, new Literal(SRC, 10, DataType.INTEGER), null);

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(limit);

        assertTrue("Expected LimitExec at top", collapsed instanceof LimitExec);
        LimitExec collapsedLimit = (LimitExec) collapsed;
        assertTrue(
            "Expected FragmentExec directly under LimitExec, got: " + collapsedLimit.child().getClass().getSimpleName(),
            collapsedLimit.child() instanceof FragmentExec
        );
    }

    // --- Gather-boundary detection tests ---

    // Detecting the exchange that collapseExternalSourceExchanges would remove is what tells the local path a gather is
    // still needed. When true and there is more than one split group, the exchange must be preserved and the partial
    // aggregation run on the local node so the parallel per-group drivers merge into a single final aggregation.

    public void testHasCollapsibleExternalExchangeDetectsFragmentExchange() {
        ExternalRelation external = createExternalRelation();
        Aggregate aggregate = new Aggregate(SRC, external, List.of(), List.of());

        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(aggregate, TransportVersion.current()));

        assertTrue(
            "STATS over an external source must keep a collapsible exchange",
            ComputeService.hasCollapsibleExternalExchange(physicalPlan)
        );
    }

    public void testHasCollapsibleExternalExchangeDetectsDirectSourceExchange() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        ExchangeExec exchange = new ExchangeExec(SRC, externalSource);
        LimitExec limit = new LimitExec(SRC, exchange, new Literal(SRC, 10, DataType.INTEGER), null);

        assertTrue(ComputeService.hasCollapsibleExternalExchange(limit));
    }

    public void testNeedsGatherBoundaryOnlyForPerDriverUnsafeOperators() {
        ExternalRelation external = createExternalRelation();
        Mapper mapper = new Mapper();

        PhysicalPlan aggPlan = mapper.map(new Versioned<>(new Aggregate(SRC, external, List.of(), List.of()), TransportVersion.current()));
        assertTrue(
            "STATS emits one row per driver when replicated, so it needs a gather",
            ExternalDistributionStrategy.needsGatherBoundary(aggPlan)
        );

        // A limit is enforced across drivers by a single shared Limiter, so replicating it stays correct and the
        // scan must keep its cheaper collapsed path rather than being rerouted through an exchange.
        PhysicalPlan limitPlan = mapper.map(
            new Versioned<>(new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external), TransportVersion.current())
        );
        assertFalse("a limit-only plan must not be rerouted through a gather", ExternalDistributionStrategy.needsGatherBoundary(limitPlan));
    }

    public void testNeedsGatherBoundaryLooksInsideFragment() {
        ExternalRelation external = createExternalRelation();
        FragmentExec fragmentAgg = new FragmentExec(new Aggregate(SRC, external, List.of(), List.of()));
        assertTrue(
            "a UNION leaf still holds STATS as a logical Aggregate inside the fragment",
            ExternalDistributionStrategy.needsGatherBoundary(fragmentAgg)
        );
        assertTrue(ExternalDistributionStrategy.hasReducingOperator(fragmentAgg));

        FragmentExec fragmentLimit = new FragmentExec(new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external));
        assertFalse(
            "a limit inside a fragment is still a shared Limiter after mapping, so collapse stays correct",
            ExternalDistributionStrategy.needsGatherBoundary(fragmentLimit)
        );
    }

    public void testNeedsGatherBoundaryIncludesTopNByAndLimitBy() {
        ExternalSourceExec source = createExternalSourceExec();
        Literal limitExpr = new Literal(SRC, 10, DataType.INTEGER);
        assertTrue(ExternalDistributionStrategy.needsGatherBoundary(new TopNByExec(SRC, source, List.of(), limitExpr, List.of(), null)));
        assertTrue(ExternalDistributionStrategy.needsGatherBoundary(new LimitByExec(SRC, source, limitExpr, List.of(), null)));

        ExternalRelation external = createExternalRelation();
        assertTrue(
            ExternalDistributionStrategy.needsGatherBoundary(new FragmentExec(new TopNBy(SRC, external, List.of(), limitExpr, List.of())))
        );
        assertTrue(ExternalDistributionStrategy.needsGatherBoundary(new FragmentExec(new LimitBy(SRC, limitExpr, external, List.of()))));
    }

    /** An INTO needs a gather, but it does not reduce rows, so it leaves the distribution decisions of its source as they are. */
    public void testIntoNeedsGatherBoundaryWithoutBeingReducing() {
        ExternalRelation external = createExternalRelation();
        LogicalPlan source = randomBoolean() ? external : new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external);
        Into into = new Into(SRC, source, "dst", IntoOptions.DEFAULT);

        PhysicalPlan mapped = new Mapper().map(new Versioned<>(into, TransportVersion.current()));
        assertTrue(ExternalDistributionStrategy.needsGatherBoundary(mapped));
        assertFalse(ExternalDistributionStrategy.hasReducingOperator(mapped));
    }

    /** A LIMIT before an INTO keeps the limit-only path: no reducer, so the listing stays paged by the limit. */
    public void testLimitBeforeIntoStaysLimitOnly() {
        Limit limit = new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), createExternalRelation());
        Into into = new Into(SRC, limit, "dst", IntoOptions.DEFAULT);

        PhysicalPlan mapped = new Mapper().map(new Versioned<>(into, TransportVersion.current()));
        assertTrue(AdaptiveStrategy.isLimitOnly(mapped));
    }

    public void testHasCollapsibleExternalExchangeFalseWithoutExchange() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        LimitExec limit = new LimitExec(SRC, externalSource, new Literal(SRC, 10, DataType.INTEGER), null);

        assertFalse("A plain external scan without an exchange needs no gather", ComputeService.hasCollapsibleExternalExchange(limit));
    }

    public void testHasCollapsibleExternalExchangeFalseForNonExternalExchange() {
        ExternalSourceExec externalSource = createExternalSourceExec();
        AggregateExec agg = new AggregateExec(SRC, externalSource, List.of(), List.of(), AggregatorMode.INITIAL, List.of(), null);
        ExchangeExec exchange = new ExchangeExec(SRC, agg);

        assertFalse(
            "An exchange whose child is not directly the external source is not collapsible",
            ComputeService.hasCollapsibleExternalExchange(exchange)
        );
    }

    // --- localPlan expansion tests ---

    public void testLocalPlanExpandsFragmentExecToExternalSourceExec() {
        ExternalRelation external = createExternalRelation();
        FragmentExec fragment = new FragmentExec(external);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        assertTrue(
            "Expected ExternalSourceExec after expansion, got: " + expandedSink.child().getClass().getSimpleName(),
            expandedSink.child() instanceof ExternalSourceExec
        );
        ExternalSourceExec sourceExec = (ExternalSourceExec) expandedSink.child();
        assertEquals("s3://bucket/data/*.parquet", sourceExec.sourcePath());
        assertEquals("parquet", sourceExec.sourceType());
    }

    public void testLocalPlanExpandsAggregateFragmentContainsExternalSource() {
        ExternalRelation external = createExternalRelation();
        Aggregate aggregate = new Aggregate(SRC, external, List.of(), List.of());
        FragmentExec fragment = new FragmentExec(aggregate);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, aggregate.output(), true, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasNoFragmentExec = expandedSink.anyMatch(n -> n instanceof FragmentExec) == false;
        assertTrue("FragmentExec should be fully expanded", hasNoFragmentExec);
    }

    public void testLocalPlanExpandsLimitFragmentToLimitOverExternalSource() {
        ExternalRelation external = createExternalRelation();
        Limit limit = new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external);
        FragmentExec fragment = new FragmentExec(limit);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        PhysicalPlan child = expandedSink.child();
        assertTrue("Expected LimitExec after expansion, got: " + child.getClass().getSimpleName(), child instanceof LimitExec);
        LimitExec limitExec = (LimitExec) child;
        assertTrue(
            "Expected ExternalSourceExec under LimitExec, got: " + limitExec.child().getClass().getSimpleName(),
            limitExec.child() instanceof ExternalSourceExec
        );
    }

    public void testLocalPlanExpandsTopNFragmentContainsExternalSource() {
        ExternalRelation external = createExternalRelation();
        Attribute nameAttr = external.output().get(0);
        Order order = new Order(SRC, nameAttr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        TopN topN = new TopN(SRC, external, List.of(order), new Literal(SRC, 10, DataType.INTEGER), false);
        FragmentExec fragment = new FragmentExec(topN);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasExternalSource = expandedSink.anyMatch(n -> n instanceof ExternalSourceExec);
        assertTrue("Expanded plan should contain ExternalSourceExec", hasExternalSource);
        boolean hasNoFragmentExec = expandedSink.anyMatch(n -> n instanceof FragmentExec) == false;
        assertTrue("FragmentExec should be fully expanded", hasNoFragmentExec);
    }

    public void testLocalPlanExpandsFilterFragmentContainsExternalSource() {
        ExternalRelation external = createExternalRelation();
        Attribute nameAttr = external.output().get(0);
        Expression filterCondition = new Literal(SRC, true, DataType.BOOLEAN);
        Filter filter = new Filter(SRC, external, filterCondition);
        FragmentExec fragment = new FragmentExec(filter);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasNoFragmentExec = expandedSink.anyMatch(n -> n instanceof FragmentExec) == false;
        assertTrue("FragmentExec should be fully expanded", hasNoFragmentExec);
    }

    public void testEndToEndMapperThenLocalPlanExpandsFragmentExec() {
        ExternalRelation external = createExternalRelation();
        Limit limit = new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external);

        Mapper mapper = new Mapper();
        PhysicalPlan coordPlan = mapper.map(new Versioned<>(limit, TransportVersion.current()));

        assertTrue("Expected LimitExec at top", coordPlan instanceof LimitExec);
        LimitExec limitExec = (LimitExec) coordPlan;
        assertTrue("Expected ExchangeExec child", limitExec.child() instanceof ExchangeExec);
        ExchangeExec exchange = (ExchangeExec) limitExec.child();
        assertTrue("Expected FragmentExec child", exchange.child() instanceof FragmentExec);
        FragmentExec fragment = (FragmentExec) exchange.child();

        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, fragment.output(), false, fragment);
        PhysicalPlan dataNodePlan = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", dataNodePlan instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) dataNodePlan;
        boolean hasExternalSource = expandedSink.anyMatch(n -> n instanceof ExternalSourceExec);
        assertTrue("Expanded data node plan should contain ExternalSourceExec", hasExternalSource);
        boolean hasNoFragmentExec = expandedSink.anyMatch(n -> n instanceof FragmentExec) == false;
        assertTrue("FragmentExec should be fully expanded on data node", hasNoFragmentExec);
    }

    // --- Coordinator-only split injection tests ---

    public void testCoordinatorOnlySplitInjectionAfterLocalPlanExpansion() {
        ExternalRelation external = createExternalRelation();
        Limit limit = new Limit(SRC, new Literal(SRC, 10, DataType.INTEGER), external);
        FragmentExec fragment = new FragmentExec(limit);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        assertTrue("Expected ExchangeSinkExec at top", expanded instanceof ExchangeSinkExec);
        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasExternalSource = expandedSink.anyMatch(n -> n instanceof ExternalSourceExec);
        assertTrue("Expanded plan should contain ExternalSourceExec", hasExternalSource);

        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of()),
            new FileSplit("parquet", StoragePath.of("s3://bucket/file2.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );
        PhysicalPlan withSplits = expanded.transformUp(
            ExternalSourceExec.class,
            exec -> exec.splits().isEmpty() ? exec.withSplits(splits) : exec
        );

        final List<ExternalSourceExec> sources = new ArrayList<>();
        withSplits.forEachDown(ExternalSourceExec.class, sources::add);
        assertFalse("Should have at least one ExternalSourceExec", sources.isEmpty());
        assertEquals("Splits should be injected", 2, sources.get(0).splits().size());
    }

    // --- Split coalescing floor wiring ---

    public void testLimitOnlyPlanKeepsListingOrder() {
        int fileCount = SplitCoalescer.COALESCING_THRESHOLD + 8;
        List<ExternalSplit> splits = new ArrayList<>(fileCount);
        for (int i = 0; i < fileCount; i++) {
            splits.add(
                new FileSplit("csv", StoragePath.of("s3://bucket/part-" + i + ".csv"), 0, (i + 1) * 1024L, "csv", Map.of(), Map.of())
            );
        }
        ExternalSourceExec exec = createExternalSourceExec().withSplits(splits);
        PhysicalPlan eagerLimit = new LimitExec(SRC, exec, new Literal(SRC, 10, DataType.INTEGER), null);
        assertFalse("eager LIMIT still coalesces", ComputeService.keepListingOrder(eagerLimit));

        ExternalSourceExec paged = exec.withListingContinuation(listingContinuation());
        PhysicalPlan pagedLimit = new LimitExec(SRC, paged, new Literal(SRC, 10, DataType.INTEGER), null);
        PhysicalPlan coalesced = ComputeService.coalesceSplits(pagedLimit, () -> 14);

        List<ExternalSourceExec> sources = new ArrayList<>();
        coalesced.forEachDown(ExternalSourceExec.class, sources::add);
        assertEquals(1, sources.size());
        assertEquals("paged LIMIT must not largest-first coalesce", splits, sources.get(0).splits());
        assertTrue(ComputeService.keepListingOrder(pagedLimit));
        assertFalse(ComputeService.keepListingOrder(exec));
    }

    public void testCoalesceSplitsFloorsTopLevelSplitCount() {
        int fileCount = 200;
        int minGroupCount = 14;
        List<ExternalSplit> splits = new ArrayList<>(fileCount);
        for (int i = 0; i < fileCount; i++) {
            splits.add(
                new FileSplit("parquet", StoragePath.of("s3://bucket/file" + i + ".parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
            );
        }
        ExternalSourceExec exec = createExternalSourceExec().withSplits(splits);

        PhysicalPlan coalesced = ComputeService.coalesceSplits(exec, () -> minGroupCount);

        List<ExternalSourceExec> sources = new ArrayList<>();
        coalesced.forEachDown(ExternalSourceExec.class, sources::add);
        assertEquals(1, sources.size());
        List<ExternalSplit> result = sources.get(0).splits();
        assertEquals("tiny files must stay spread across the floor, not collapse to one split", minGroupCount, result.size());
        assertEquals("no leaves lost", fileCount, CoalescedSplit.flatten(result).size());
    }

    public void testCoalesceSplitsResolvesFloorAtMostOnceAndOnlyWhenNeeded() {
        AtomicInteger resolutions = new AtomicInteger();
        IntSupplier countingFloor = () -> {
            resolutions.incrementAndGet();
            return 14;
        };

        // Resolving the floor reads cluster state and thread-pool info, so a plan with nothing to coalesce must not
        // pay for it: split discovery runs on every query, the overwhelming majority of which have no external source.
        ComputeService.coalesceSplits(createExternalSourceExec(), countingFloor);
        assertEquals("a plan with no coalescible external source must not resolve the floor", 0, resolutions.get());

        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < SplitCoalescer.COALESCING_THRESHOLD + 1; i++) {
            splits.add(
                new FileSplit("parquet", StoragePath.of("s3://bucket/file" + i + ".parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
            );
        }
        ComputeService.coalesceSplits(createExternalSourceExec().withSplits(splits), countingFloor);
        assertEquals("a coalescible external source resolves the floor exactly once", 1, resolutions.get());
    }

    public void testExternalCoalesceFloorIsTaskConcurrencyTimesNodes() {
        assertEquals(14, ComputeService.externalCoalesceFloor(14, 1));
        assertEquals(56, ComputeService.externalCoalesceFloor(14, 4));
        // A degenerate task_concurrency must not drive the floor below one, which would make coalescing throw.
        assertEquals(1, ComputeService.externalCoalesceFloor(0, 4));
        assertEquals(1, ComputeService.externalCoalesceFloor(-3, 4));
        // An implausibly wide cluster must clamp rather than overflow.
        assertEquals(Integer.MAX_VALUE, ComputeService.externalCoalesceFloor(Integer.MAX_VALUE, 4));
        // An index-only cluster has zero eligible remote workers, but the coordinator that ends up running the
        // scan still fills task_concurrency drivers, so the count -- not the product -- is normalised to one.
        assertEquals(14, ComputeService.externalCoalesceFloor(14, 0));
    }

    public void testExternalCoalesceFloorUsesEligibleWorkers() {
        DiscoveryNodes indexOnly = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .build();
        assertEquals(14, ComputeService.externalCoalesceFloor(14, indexOnly));

        DiscoveryNodes mixed = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build())
            .build();
        assertEquals(28, ComputeService.externalCoalesceFloor(14, mixed));
    }

    public void testLocalExternalScanResultCollapsesWhenNoGatherBoundary() {
        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of()),
            new FileSplit("parquet", StoragePath.of("s3://bucket/file2.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );
        ExternalSourceExec source = createExternalSourceExec().withSplits(splits);
        LimitExec limit = new LimitExec(SRC, source, new Literal(SRC, 10, DataType.INTEGER), null);

        var result = ComputeService.localExternalScanResult(limit, splits, "index-1");

        assertFalse(result.isDistributed());
        assertNull(result.distributionPlan());
        assertEquals(2, result.coordinatorSplits().size());
        assertFalse(ComputeService.hasCollapsibleExternalExchange(result.plan()));
    }

    public void testLocalExternalScanResultSelfAssignsWhenGatherNeeded() {
        ExternalRelation external = createExternalRelation();
        Aggregate aggregate = new Aggregate(SRC, external, List.of(), List.of());
        Mapper mapper = new Mapper();
        PhysicalPlan physicalPlan = mapper.map(new Versioned<>(aggregate, TransportVersion.current()));
        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of()),
            new FileSplit("parquet", StoragePath.of("s3://bucket/file2.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );

        var result = ComputeService.localExternalScanResult(physicalPlan, splits, "index-1");

        assertTrue(result.isDistributed());
        assertEquals(Set.of("index-1"), result.distributionPlan().nodeAssignments().keySet());
        assertEquals(2, result.distributionPlan().nodeAssignments().get("index-1").size());
        assertTrue(result.coordinatorSplits().isEmpty());
    }

    public void testLocalExternalScanResultSelfAssignsWhenFragmentHoldsAggregate() {
        ExternalRelation external = createExternalRelation();
        FragmentExec fragment = new FragmentExec(new Aggregate(SRC, external, List.of(), List.of()));
        ExchangeExec exchange = new ExchangeExec(SRC, fragment);
        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of()),
            new FileSplit("parquet", StoragePath.of("s3://bucket/file2.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );

        var result = ComputeService.localExternalScanResult(exchange, splits, "index-1");

        assertTrue(result.isDistributed());
        assertEquals(Set.of("index-1"), result.distributionPlan().nodeAssignments().keySet());
        assertTrue(ComputeService.hasCollapsibleExternalExchange(result.plan()));
    }

    public void testHasNonEmptyExternalSplits() {
        ExternalSourceExec source = createExternalSourceExec();
        assertFalse(ComputeService.hasNonEmptyExternalSplits(new ComputeService.ExternalDistributionResult(source, null, List.of())));

        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );
        assertTrue(ComputeService.hasNonEmptyExternalSplits(new ComputeService.ExternalDistributionResult(source, null, splits)));
        ExternalDistributionPlan distributed = new ExternalDistributionPlan(Map.of("search-1", splits), true);
        assertTrue(ComputeService.hasNonEmptyExternalSplits(new ComputeService.ExternalDistributionResult(source, distributed, List.of())));
    }

    public void testDatasetLoadKeysPhysicalSourceName() {
        ExternalSourceExec source = createExternalSourceExec().withDatasetName("csv_load");
        ComputeService.DatasetLoad load = ComputeService.datasetLoad(ProjectId.DEFAULT, source);
        assertEquals(ProjectId.DEFAULT, load.projectId());
        assertEquals(Set.of("csv_load"), load.datasets());
        load.charge(10, 3, 1);
        assertEquals("charge is a no-op until datasets have stats", Set.of("csv_load"), load.datasets());
    }

    public void testDatasetLoadKeysFragmentRelationName() {
        ExternalRelation relation = createExternalRelationWithDatasetName("logs");
        FragmentExec fragment = new FragmentExec(relation);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, relation.output(), false, fragment);
        ComputeService.DatasetLoad load = ComputeService.datasetLoad(ProjectId.DEFAULT, sink);
        assertEquals(Set.of("logs"), load.datasets());
    }

    public void testDatasetLoadSkipsUnnamedSources() {
        ComputeService.DatasetLoad load = ComputeService.datasetLoad(ProjectId.DEFAULT, createExternalSourceExec());
        assertEquals(Set.of(), load.datasets());
    }

    public void testCoordinatorSingleLoadExternalSource() {
        ExternalSourceExec source = createExternalSourceExec().withDatasetName("csv_load");
        ComputeService.DatasetLoad sourceLoad = ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, source, null);
        assertNotNull(sourceLoad);
        assertEquals(ProjectId.DEFAULT, sourceLoad.projectId());
        assertEquals(Set.of("csv_load"), sourceLoad.datasets());
    }

    public void testCoordinatorSingleLoadPagedContinuationZeroSplits() {
        ExternalSourceExec pagedEmpty = createExternalSourceExec().withDatasetName("csv_load")
            .withListingContinuation(listingContinuation());
        assertTrue(pagedEmpty.splits().isEmpty());
        ComputeService.DatasetLoad pagedLoad = ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, pagedEmpty, null);
        assertNotNull(pagedLoad);
        assertEquals(Set.of("csv_load"), pagedLoad.datasets());
    }

    public void testCoordinatorSingleLoadFragmentRelation() {
        ExternalRelation relation = createExternalRelationWithDatasetName("logs");
        ComputeService.DatasetLoad fragmentLoad = ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, new FragmentExec(relation), null);
        assertNotNull(fragmentLoad);
        assertEquals(Set.of("logs"), fragmentLoad.datasets());
    }

    public void testCoordinatorSingleLoadStatsPushdownSkipDiscoveryIsNull() {
        List<Attribute> output = List.of(
            new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
        );
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "parquet",
            "s3://bucket/data/*.parquet",
            null,
            null,
            Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 1_000L),
            null
        );
        ExternalRelation external = new ExternalRelation(
            SRC,
            "s3://bucket/data/*.parquet",
            metadata,
            output,
            null,
            Map.of(),
            "parquet_stats"
        );
        Alias countAlias = EsqlTestUtils.alias("c", new Count(SRC, Literal.keyword(SRC, "*")));
        Aggregate aggregate = new Aggregate(SRC, external, List.of(), List.of(countAlias));
        // Mirror the coordinator "single" plan before RunCompute / localPlan: Mapper + collapseExternalSourceExchanges.
        PhysicalPlan mapped = new Mapper().map(new Versioned<>(aggregate, TransportVersion.current()));
        PhysicalPlan coordinatorPlan = ComputeService.collapseExternalSourceExchanges(mapped);

        FormatReaderRegistry registry = parquetStatsRegistry();
        assertTrue(ComputeService.canSkipSplitDiscovery(coordinatorPlan, registry));
        assertNull(ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, coordinatorPlan, registry));

        // Without a stats-capable reader (or without a registry), split discovery did not skip and the compute keeps its load.
        ComputeService.DatasetLoad fallbackLoad = ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, coordinatorPlan, null);
        assertNotNull(fallbackLoad);
        assertEquals(Set.of("parquet_stats"), fallbackLoad.datasets());
    }

    public void testCoordinatorSingleLoadIndexFreeIsNull() {
        LocalSourceExec localSource = new LocalSourceExec(SRC, List.of(), EmptyLocalSupplier.EMPTY);
        assertNull(ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, localSource, null));
        EvalExec rowPlan = new EvalExec(SRC, localSource, List.of());
        assertNull(ComputeService.coordinatorSingleLoad(ProjectId.DEFAULT, rowPlan, null));
    }

    public void testRunsExternalScanLocally() {
        ExternalSourceExec source = createExternalSourceExec();
        List<ExternalSplit> splits = List.of(
            new FileSplit("parquet", StoragePath.of("s3://bucket/file1.parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
        );

        // No external scan at all.
        assertFalse(runsLocally(source, null, List.of()));
        // Collapsed onto local drivers.
        assertTrue(runsLocally(source, null, splits));
        // Gather-boundary self-assignment: distributed() is true, but the read still happens here.
        assertTrue(runsLocally(source, new ExternalDistributionPlan(Map.of("index-1", splits), true), List.of()));
        // Handed to a remote worker, which is the normal split-role path and not local.
        assertFalse(runsLocally(source, new ExternalDistributionPlan(Map.of("search-1", splits), true), List.of()));
        // A plan that keeps some splits here but sends others away is not local either.
        Map<String, List<ExternalSplit>> partlyRemote = Map.of("index-1", splits, "search-1", splits);
        assertFalse(runsLocally(source, new ExternalDistributionPlan(partlyRemote, true), List.of()));
    }

    private static boolean runsLocally(PhysicalPlan plan, ExternalDistributionPlan distribution, List<ExternalSplit> coordinatorSplits) {
        return ComputeService.runsExternalScanLocally(
            new ComputeService.ExternalDistributionResult(plan, distribution, coordinatorSplits),
            "index-1"
        );
    }

    // --- Field retention through local optimization tests ---

    /**
     * Verifies that external source fields survive local plan optimization with empty SearchStats.
     * ReplaceFieldWithConstantOrNull must not replace external fields with null.
     * Without the fix, the optimizer inserts Eval(field=null) + Project nodes above the source.
     */
    public void testLocalPlanRetainsExternalSourceFields() {
        ExternalRelation external = createMultiFieldExternalRelation();
        Attribute salaryAttr = external.output().get(1);
        Expression filterCondition = new GreaterThan(SRC, salaryAttr, new Literal(SRC, 50000, DataType.INTEGER), null);
        Filter filter = new Filter(SRC, external, filterCondition);
        FragmentExec fragment = new FragmentExec(filter);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        // The filter must survive -- without the fix, the field reference in the filter condition
        // is replaced with null by ReplaceFieldWithConstantOrNull, causing PruneFilters to remove it
        boolean hasFilter = expandedSink.anyMatch(n -> n instanceof FilterExec);
        assertTrue("Filter on external field must survive local optimization with empty SearchStats", hasFilter);
    }

    /**
     * Verifies that a filter referencing external source fields survives local optimization.
     * With empty SearchStats, the filter condition must not be replaced with null.
     */
    public void testLocalPlanRetainsFilterOnExternalFields() {
        ExternalRelation external = createMultiFieldExternalRelation();
        Attribute salaryAttr = external.output().get(1);
        Expression filterCondition = new GreaterThan(SRC, salaryAttr, new Literal(SRC, 50000, DataType.INTEGER), null);
        Filter filter = new Filter(SRC, external, filterCondition);
        FragmentExec fragment = new FragmentExec(filter);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, external.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasFilter = expandedSink.anyMatch(n -> n instanceof FilterExec);
        assertTrue("Filter should survive optimization, not be pruned", hasFilter);
    }

    /**
     * Verifies that eval expressions referencing external source fields produce non-null results.
     */
    public void testLocalPlanRetainsEvalOnExternalFields() {
        ExternalRelation external = createMultiFieldExternalRelation();
        Attribute salaryAttr = external.output().get(1);
        var alias = new org.elasticsearch.xpack.esql.core.expression.Alias(SRC, "abs_salary", new Abs(SRC, salaryAttr));
        Eval eval = new Eval(SRC, external, List.of(alias));
        FragmentExec fragment = new FragmentExec(eval);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, eval.output(), false, fragment);

        PhysicalPlan expanded = runLocalPlan(sink);

        ExchangeSinkExec expandedSink = (ExchangeSinkExec) expanded;
        boolean hasEval = expandedSink.anyMatch(n -> n instanceof EvalExec);
        assertTrue("Eval should survive optimization", hasEval);
        boolean hasExternalSource = expandedSink.anyMatch(n -> n instanceof ExternalSourceExec);
        assertTrue("ExternalSourceExec should be present", hasExternalSource);
    }

    /**
     * Verifies that collapseExternalSourceExchanges resets TopNExec InputOrdering
     * when the exchange is removed and the TopN sits directly above a FragmentExec.
     */
    public void testCollapseResetsTopNInputOrdering() {
        ExternalRelation external = createExternalRelation();
        TopN topN = new TopN(
            SRC,
            external,
            List.of(new Order(SRC, external.output().get(0), Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        FragmentExec fragment = new FragmentExec(topN);
        ExchangeExec exchange = new ExchangeExec(SRC, fragment);
        TopNExec topNExec = new TopNExec(
            SRC,
            exchange,
            List.of(new Order(SRC, external.output().get(0), Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        ).withSortedInput();

        assertEquals("Precondition: TopNExec should have SORTED ordering", InputOrdering.SORTED, topNExec.inputOrdering());

        PhysicalPlan collapsed = ComputeService.collapseExternalSourceExchanges(topNExec);

        assertTrue("Expected TopNExec at top", collapsed instanceof TopNExec);
        TopNExec collapsedTopN = (TopNExec) collapsed;
        assertEquals("InputOrdering should be reset to NOT_SORTED after collapse", InputOrdering.NOT_SORTED, collapsedTopN.inputOrdering());
        assertTrue("Expected FragmentExec child", collapsedTopN.child() instanceof FragmentExec);
    }

    // --- Helpers ---

    private static PhysicalPlan runLocalPlan(PhysicalPlan plan) {
        var config = EsqlTestUtils.TEST_CFG;
        return PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            config,
            config.newFoldContext(),
            plan,
            SearchStats.EMPTY,
            null
        );
    }

    private static ExternalRelation createExternalRelation() {
        List<Attribute> output = List.of(
            new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
        );
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "parquet", "s3://bucket/data/*.parquet");
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, null, Map.of());
    }

    private static ExternalRelation createExternalRelationWithDatasetName(String datasetName) {
        List<Attribute> output = List.of(
            new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
        );
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "parquet", "s3://bucket/data/*.parquet");
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, null, Map.of(), datasetName);
    }

    private static EsRelation createEsRelation() {
        List<Attribute> attributes = List.of(
            new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
        );
        return new EsRelation(SRC, "test", IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), attributes);
    }

    private static ExternalRelation createMultiFieldExternalRelation() {
        List<Attribute> output = List.of(
            new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)),
            new FieldAttribute(SRC, "salary", new EsField("salary", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)),
            new FieldAttribute(SRC, "age", new EsField("age", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
        );
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "parquet", "s3://bucket/data/*.parquet");
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, null, Map.of());
    }

    private static ExternalSourceExec createExternalSourceExec() {
        return new ExternalSourceExec(
            SRC,
            "s3://bucket/data/*.parquet",
            "parquet",
            List.of(
                new FieldAttribute(SRC, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
            ),
            Map.of(),
            Map.of(),
            null
        );
    }

    private static QueryPragmas pagedReducers(@Nullable String distribution) {
        Settings.Builder settings = Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true);
        if (distribution != null) {
            settings.put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution);
        }
        return new QueryPragmas(settings.build());
    }

    private static List<ExternalSplit> fileSplits(int count) {
        List<ExternalSplit> splits = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            splits.add(
                new FileSplit("parquet", StoragePath.of("s3://bucket/file" + i + ".parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
            );
        }
        return splits;
    }

    private static PhysicalPlan statsPlanWithContinuation() {
        return statsPlan(listingContinuation());
    }

    private static PhysicalPlan statsPlan(@Nullable ListingContinuation continuation) {
        ExternalRelation external = createExternalRelation();
        if (continuation != null) {
            external = external.withListingContinuation(continuation);
        }
        Aggregate aggregate = new Aggregate(SRC, external, List.of(), List.of());
        return new Mapper().map(new Versioned<>(aggregate, TransportVersion.current()));
    }

    private static PhysicalPlan topNPlanWithContinuation() {
        ExternalRelation external = createExternalRelation().withListingContinuation(listingContinuation());
        TopN topN = new TopN(SRC, external, List.of(), new Literal(SRC, 5, DataType.INTEGER), false);
        return new Mapper().map(new Versioned<>(topN, TransportVersion.current()));
    }

    private static ListingContinuation listingContinuation() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        return new ListingContinuation(seed, new ListingResume("tok-1", 0, 0));
    }

    private static FormatReaderRegistry parquetStatsRegistry() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        AggregatePushdownSupport support = (aggregates, groupings) -> {
            if (groupings.isEmpty() == false) {
                return AggregatePushdownSupport.Pushability.NO;
            }
            for (Expression agg : aggregates) {
                if (agg instanceof Count == false) {
                    return AggregatePushdownSupport.Pushability.NO;
                }
            }
            return AggregatePushdownSupport.Pushability.YES;
        };
        registry.registerLazy("parquet", (settings, blockFactory) -> new NoConfigFormatReader() {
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
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return support;
            }

            @Override
            public void close() {}
        }, null, null);
        return registry;
    }
}
