/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_HOT_NODE_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.INDEX_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.SEARCH_ROLE;

public class AdaptiveStrategyTests extends ESTestCase {

    private final AdaptiveStrategy strategy = new AdaptiveStrategy();

    public void testSingleSplitReturnsCoordinator() {
        ExternalDistributionContext context = new ExternalDistributionContext(
            createExternalSourceExec(),
            createSplits(1),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertFalse(plan.distributed());
    }

    public void testEmptySplitsReturnsCoordinator() {
        ExternalDistributionContext context = new ExternalDistributionContext(
            createExternalSourceExec(),
            List.of(),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertFalse(plan.distributed());
    }

    public void testAggregationWithMultipleSplitsDistributes() {
        PhysicalPlan source = createExternalSourceExec();
        PhysicalPlan planWithAgg = new AggregateExec(Source.EMPTY, source, List.of(), List.of(), AggregatorMode.SINGLE, List.of(), null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithAgg,
            createSplits(4),
            createNodes(2),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(2, plan.nodeAssignments().size());
    }

    public void testLimitOnlyReturnsCoordinator() {
        PhysicalPlan source = createExternalSourceExec();
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        PhysicalPlan planWithLimit = new LimitExec(Source.EMPTY, source, limitExpr, null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithLimit,
            createSplits(5),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertFalse(plan.distributed());
        assertTrue(AdaptiveStrategy.isLimitOnly(planWithLimit));
        assertFalse(AdaptiveStrategy.isLimitOnly(source));
        LogicalPlan limitInFragment = new Limit(Source.EMPTY, limitExpr, EsqlTestUtils.emptySource());
        assertFalse(AdaptiveStrategy.isLimitOnly(new FragmentExec(limitInFragment)));
        assertFalse(AdaptiveStrategy.isLimitOnly(createPlanWithAggregation()));
    }

    /** An INTO needs a gather, so a few splits already go to workers, which write in parallel. */
    public void testIntoWithFewSplitsDistributes() {
        PhysicalPlan planWithInto = intoPlan();
        int nodes = randomIntBetween(2, 4);
        int splits = randomIntBetween(2, nodes);

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(planWithInto, createSplits(splits), createNodes(nodes), QueryPragmas.EMPTY)
        );

        assertTrue(plan.distributed());
        assertEquals(splits, totalAssigned(plan));
    }

    private static PhysicalPlan intoPlan() {
        return new IntoExec(
            Source.EMPTY,
            createExternalSourceExec(),
            "dst",
            IntoOptions.DEFAULT,
            List.of(),
            List.of(),
            IntoExec.Mode.MERGE_STATS
        );
    }

    public void testIntoWithOneOrNoSplitsStaysLocal() {
        PhysicalPlan planWithInto = intoPlan();

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(planWithInto, createSplits(randomIntBetween(0, 1)), createNodes(3), QueryPragmas.EMPTY)
        );

        assertFalse(plan.distributed());
    }

    public void testTopNWithMultipleSplitsDistributes() {
        PhysicalPlan source = createExternalSourceExec();
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        Order order = new Order(Source.EMPTY, limitExpr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        PhysicalPlan planWithTopN = new TopNExec(Source.EMPTY, source, List.of(order), limitExpr, null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithTopN,
            createSplits(4),
            createNodes(2),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(2, plan.nodeAssignments().size());
    }

    public void testLimitByWithMultipleSplitsDistributes() {
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        PhysicalPlan planWithLimitBy = new LimitByExec(Source.EMPTY, createExternalSourceExec(), limitExpr, List.of(), null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithLimitBy,
            createSplits(4),
            createNodes(2),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(2, plan.nodeAssignments().size());
    }

    public void testTopNByWithMultipleSplitsDistributes() {
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        PhysicalPlan planWithTopNBy = new TopNByExec(Source.EMPTY, createExternalSourceExec(), List.of(), limitExpr, List.of(), null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithTopNBy,
            createSplits(4),
            createNodes(2),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(2, plan.nodeAssignments().size());
    }

    public void testManySplitsNoAggregationDistributes() {
        ExternalDistributionContext context = new ExternalDistributionContext(
            createExternalSourceExec(),
            createSplits(10),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(3, plan.nodeAssignments().size());
    }

    public void testFewSplitsNoAggregationStaysLocal() {
        ExternalDistributionContext context = new ExternalDistributionContext(
            createExternalSourceExec(),
            createSplits(2),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertFalse(plan.distributed());
    }

    public void testNoEligibleNodesReturnsLocal() {
        PhysicalPlan source = createExternalSourceExec();
        PhysicalPlan planWithAgg = new AggregateExec(Source.EMPTY, source, List.of(), List.of(), AggregatorMode.SINGLE, List.of(), null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithAgg,
            createSplits(5),
            DiscoveryNodes.builder().build(),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertFalse(plan.distributed());
    }

    public void testDistributionIsEvenRoundRobin() {
        PhysicalPlan source = createExternalSourceExec();
        PhysicalPlan planWithAgg = new AggregateExec(Source.EMPTY, source, List.of(), List.of(), AggregatorMode.SINGLE, List.of(), null);

        ExternalDistributionContext context = new ExternalDistributionContext(
            planWithAgg,
            createSplits(6),
            createNodes(3),
            QueryPragmas.EMPTY
        );

        ExternalDistributionPlan plan = strategy.planDistribution(context);

        assertTrue(plan.distributed());
        for (List<ExternalSplit> assigned : plan.nodeAssignments().values()) {
            assertEquals(2, assigned.size());
        }
    }

    public void testSingleSplitAsOnlyProducerStaysLocal() {
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            createSplits(1),
            createNodes(3),
            SiblingPlacement.SINGLE
        );

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitForkBranchStaysLocal() {
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            createSplits(1),
            createNodes(3),
            new SiblingPlacement(0, 2, false)
        );

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitWithSourceSiblingsDistributes() {
        DiscoveryNodes nodes = createNodes(3);
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            createSplits(1),
            nodes,
            new SiblingPlacement(1, 4, true)
        );

        ExternalDistributionPlan plan = orderedStrategy().planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(1, totalAssigned(plan));
        assertEquals(1, plan.nodeAssignments().get("node-1").size());
    }

    public void testSingleSplitWithSourceSiblingsStaysLocalForLimitOnly() {
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        PhysicalPlan planWithLimit = new LimitExec(Source.EMPTY, createExternalSourceExec(), limitExpr, null);

        ExternalDistributionContext context = context(planWithLimit, createSplits(1), createNodes(3), new SiblingPlacement(0, 8, true));

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testManySplitsLimitOnlyWithSourceSiblingsStaysLocal() {
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        PhysicalPlan planWithLimit = new LimitExec(Source.EMPTY, createExternalSourceExec(), limitExpr, null);

        ExternalDistributionContext context = context(planWithLimit, createSplits(5), createNodes(3), new SiblingPlacement(0, 4, true));

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitWithSourceSiblingsDistributesWhenAggregateIsInsideFragment() {
        LogicalPlan aggregateInFragment = new Aggregate(Source.EMPTY, EsqlTestUtils.emptySource(), List.of(), List.of());

        ExternalDistributionContext context = context(
            new FragmentExec(aggregateInFragment),
            createSplits(1),
            createNodes(3),
            new SiblingPlacement(0, 6, true)
        );

        assertTrue(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitScanOnlyFragmentWithSourceSiblingsDistributes() {
        ExternalDistributionContext context = context(
            new FragmentExec(EsqlTestUtils.emptySource()),
            createSplits(1),
            createNodes(3),
            new SiblingPlacement(0, 6, true)
        );

        assertTrue(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitScanOnlyPhysicalWithSourceSiblingsDistributes() {
        ExternalDistributionContext context = context(
            createExternalSourceExec(),
            createSplits(1),
            createNodes(3),
            new SiblingPlacement(0, 8, true)
        );

        assertTrue(strategy.planDistribution(context).distributed());
    }

    public void testSingleSplitScanOnlyWithoutSourceSiblingsStaysLocal() {
        ExternalDistributionContext context = context(
            createExternalSourceExec(),
            createSplits(1),
            createNodes(3),
            new SiblingPlacement(0, 1, true)
        );

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testEmptySplitsWithSourceSiblingsStayLocal() {
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            List.of(),
            createNodes(3),
            new SiblingPlacement(0, 4, true)
        );

        assertFalse(strategy.planDistribution(context).distributed());
    }

    public void testForkBranchWithManySplitsRotates() {
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            createSplits(3),
            createNodes(10),
            new SiblingPlacement(1, 2, false)
        );

        ExternalDistributionPlan plan = orderedStrategy().planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(Set.of("node-3", "node-4", "node-5"), assignedNodeIds(plan));
    }

    public void testLimitExecOverFragmentAggregateWithSourceSiblingsDistributes() {
        Literal limitExpr = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        LogicalPlan aggregateInFragment = new Aggregate(Source.EMPTY, EsqlTestUtils.emptySource(), List.of(), List.of());
        PhysicalPlan plan = new LimitExec(Source.EMPTY, new FragmentExec(aggregateInFragment), limitExpr, null);

        ExternalDistributionContext context = context(plan, createSplits(1), createNodes(3), new SiblingPlacement(0, 4, true));

        assertTrue(strategy.planDistribution(context).distributed());
    }

    private static AdaptiveStrategy orderedStrategy() {
        return new AdaptiveStrategy(allNodes -> {
            List<DiscoveryNode> list = NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(allNodes);
            list.sort(Comparator.comparing(DiscoveryNode::getId));
            return list;
        });
    }

    private static ExternalDistributionContext context(
        PhysicalPlan plan,
        List<ExternalSplit> splits,
        DiscoveryNodes nodes,
        SiblingPlacement placement
    ) {
        return new ExternalDistributionContext(plan, splits, nodes, QueryPragmas.EMPTY, placement);
    }

    private static int totalAssigned(ExternalDistributionPlan plan) {
        int total = 0;
        for (List<ExternalSplit> assigned : plan.nodeAssignments().values()) {
            total += assigned.size();
        }
        return total;
    }

    private static Set<String> assignedNodeIds(ExternalDistributionPlan plan) {
        Set<String> ids = new LinkedHashSet<>();
        for (var entry : plan.nodeAssignments().entrySet()) {
            if (entry.getValue().isEmpty() == false) {
                ids.add(entry.getKey());
            }
        }
        return ids;
    }

    private static PhysicalPlan createPlanWithAggregation() {
        return new AggregateExec(Source.EMPTY, createExternalSourceExec(), List.of(), List.of(), AggregatorMode.SINGLE, List.of(), null);
    }

    public void testIndexCoordinatorAssignsDistributableScanToSearchWorker() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .build();
        PhysicalPlan planWithAgg = new AggregateExec(
            Source.EMPTY,
            createExternalSourceExec(),
            List.of(),
            List.of(),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(planWithAgg, createSplits(4), nodes, QueryPragmas.EMPTY)
        );

        assertTrue(plan.distributed());
        assertEquals(Set.of("search-1"), plan.nodeAssignments().keySet());
        assertEquals(4, plan.nodeAssignments().get("search-1").size());
    }

    public void testIndexOnlyClusterReturnsLocal() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .build();
        PhysicalPlan planWithAgg = new AggregateExec(
            Source.EMPTY,
            createExternalSourceExec(),
            List.of(),
            List.of(),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(planWithAgg, createSplits(5), nodes, QueryPragmas.EMPTY)
        );

        assertFalse(plan.distributed());
        assertTrue(plan.nodeAssignments().isEmpty());
    }

    public void testLocalShapesStayLocalEvenWhenSearchWorkerExists() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .build();

        ExternalDistributionPlan singleSplit = strategy.planDistribution(
            new ExternalDistributionContext(createExternalSourceExec(), createSplits(1), nodes, QueryPragmas.EMPTY)
        );
        assertFalse(singleSplit.distributed());

        PhysicalPlan limitOnly = new LimitExec(
            Source.EMPTY,
            createExternalSourceExec(),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            null
        );
        ExternalDistributionPlan limitPlan = strategy.planDistribution(
            new ExternalDistributionContext(limitOnly, createSplits(5), nodes, QueryPragmas.EMPTY)
        );
        assertFalse(limitPlan.distributed());

        // One search worker: few splits with no pipeline breaker stay local (2 <= 1 is false, so
        // manySplits is true only when splits > eligible workers). With 1 search worker, 2 splits
        // would distribute; use more search workers so the few-split path stays LOCAL.
        DiscoveryNodes manySearch = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-2").roles(Set.of(SEARCH_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-3").roles(Set.of(SEARCH_ROLE)).build())
            .build();
        ExternalDistributionPlan fewSplits = strategy.planDistribution(
            new ExternalDistributionContext(createExternalSourceExec(), createSplits(2), manySearch, QueryPragmas.EMPTY)
        );
        assertFalse(fewSplits.distributed());
    }

    public void testAdaptiveThresholdUsesEligibleWorkersOnly() {
        // 2 index + 1 search: eligible count is 1, so 2 splits with no breaker is manySplits and distributes.
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("index-2").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .build();

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(createExternalSourceExec(), createSplits(2), nodes, QueryPragmas.EMPTY)
        );

        assertTrue(plan.distributed());
        assertEquals(Set.of("search-1"), plan.nodeAssignments().keySet());
    }

    public void testAssignmentsNeverReferenceIndexNode() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder("index-1").roles(Set.of(INDEX_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("search-1").roles(Set.of(SEARCH_ROLE)).build())
            .add(DiscoveryNodeUtils.builder("data-1").roles(Set.of(DATA_HOT_NODE_ROLE)).build())
            .build();
        PhysicalPlan planWithAgg = new AggregateExec(
            Source.EMPTY,
            createExternalSourceExec(),
            List.of(),
            List.of(),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );

        ExternalDistributionPlan plan = strategy.planDistribution(
            new ExternalDistributionContext(planWithAgg, createSplits(6), nodes, QueryPragmas.EMPTY)
        );

        assertTrue(plan.distributed());
        assertFalse(plan.nodeAssignments().containsKey("index-1"));
        assertEquals(Set.of("search-1", "data-1"), plan.nodeAssignments().keySet());
    }

    public void testSoftAffinityKeepsSiblingStrideWhenSplitsLessThanNodes() {
        AdaptiveStrategy affinityStrategy = new AdaptiveStrategy(allNodes -> {
            List<DiscoveryNode> list = NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(allNodes);
            list.sort(Comparator.comparing(DiscoveryNode::getId));
            return list;
        }, true);
        ExternalDistributionContext context = context(
            createPlanWithAggregation(),
            createSplits(3),
            createNodes(10),
            new SiblingPlacement(1, 2, false)
        );

        ExternalDistributionPlan plan = affinityStrategy.planDistribution(context);

        assertTrue(plan.distributed());
        assertEquals(Set.of("node-3", "node-4", "node-5"), assignedNodeIds(plan));
    }

    public void testSoftAffinityIsCoordinatorOrderIndependent() {
        AdaptiveStrategy affinityStrategy = new AdaptiveStrategy(true);
        DiscoveryNodes nodes = createNodes(5);
        List<ExternalSplit> splits = createSplits(40);
        ExternalDistributionPlan first = affinityStrategy.planDistribution(
            new ExternalDistributionContext(createPlanWithAggregation(), splits, nodes, QueryPragmas.EMPTY)
        );

        AdaptiveStrategy reversedAffinity = new AdaptiveStrategy(allNodes -> {
            List<DiscoveryNode> list = new ArrayList<>(NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(allNodes));
            list.sort(Comparator.comparing(DiscoveryNode::getId).reversed());
            return list;
        }, true);
        ExternalDistributionPlan second = reversedAffinity.planDistribution(
            new ExternalDistributionContext(createPlanWithAggregation(), splits, nodes, QueryPragmas.EMPTY)
        );

        assertEquals(first.nodeAssignments(), second.nodeAssignments());
    }

    public void testExternalDistributionPragmaResolvesAdaptiveAffinity() {
        QueryPragmas adaptiveAffinity = new QueryPragmas(
            Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "adaptive_affinity").build()
        );
        assertTrue(ComputeService.useSoftAffinity(adaptiveAffinity, false));
        AdaptiveStrategy resolved = (AdaptiveStrategy) ComputeService.resolveExternalDistributionStrategy(adaptiveAffinity, false);
        assertTrue(resolved.softAffinity());

        QueryPragmas rr = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        assertFalse(ComputeService.useSoftAffinity(rr, true));
    }

    public void testExternalDistributionAffinityDefaultFollowsDiskCacheSettings() {
        Settings diskCacheConfigured = Settings.builder()
            .put(ExternalSourceCacheSettings.DISK_CACHE_ENABLED.getKey(), true)
            .put(ExternalSourceCacheSettings.DISK_CACHE_MAX_SIZE.getKey(), "1gb")
            .build();
        boolean cacheDefault = ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED.get(diskCacheConfigured);
        assertTrue(ComputeService.useSoftAffinity(QueryPragmas.EMPTY, cacheDefault));
        AdaptiveStrategy cachedStrategy = (AdaptiveStrategy) ComputeService.resolveExternalDistributionStrategy(
            QueryPragmas.EMPTY,
            cacheDefault
        );
        assertTrue(cachedStrategy.softAffinity());

        boolean overriddenOff = ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED.get(
            Settings.builder().put(diskCacheConfigured).put(ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED.getKey(), false).build()
        );
        assertFalse(ComputeService.useSoftAffinity(QueryPragmas.EMPTY, overriddenOff));
        AdaptiveStrategy overriddenStrategy = (AdaptiveStrategy) ComputeService.resolveExternalDistributionStrategy(
            QueryPragmas.EMPTY,
            overriddenOff
        );
        assertFalse(overriddenStrategy.softAffinity());

        boolean uncachedDefault = ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED.get(Settings.EMPTY);
        assertFalse(ComputeService.useSoftAffinity(QueryPragmas.EMPTY, uncachedDefault));
        AdaptiveStrategy uncachedStrategy = (AdaptiveStrategy) ComputeService.resolveExternalDistributionStrategy(
            QueryPragmas.EMPTY,
            uncachedDefault
        );
        assertFalse(uncachedStrategy.softAffinity());

        Settings footerOnly = Settings.builder()
            .put(ExternalSourceCacheSettings.DISK_CACHE_ENABLED.getKey(), true)
            .put(ExternalSourceCacheSettings.DISK_CACHE_MAX_SIZE.getKey(), "1gb")
            .put(ExternalSourceCacheSettings.DISK_CACHE_RANGE_READS_ENABLED.getKey(), false)
            .build();
        boolean footerOnlyDefault = ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED.get(footerOnly);
        assertFalse(ComputeService.useSoftAffinity(QueryPragmas.EMPTY, footerOnlyDefault));
        AdaptiveStrategy footerOnlyStrategy = (AdaptiveStrategy) ComputeService.resolveExternalDistributionStrategy(
            QueryPragmas.EMPTY,
            footerOnlyDefault
        );
        assertFalse(footerOnlyStrategy.softAffinity());

        // Coordinator with disk cache configured and explicit non-adaptive pragma still disables soft affinity.
        QueryPragmas coordinatorOnly = new QueryPragmas(
            Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only").build()
        );
        assertFalse(ComputeService.useSoftAffinity(coordinatorOnly, cacheDefault));
    }

    private static ExternalSourceExec createExternalSourceExec() {
        return new ExternalSourceExec(Source.EMPTY, "s3://bucket/data/*.parquet", "parquet", List.of(), Map.of(), Map.of(), null);
    }

    private static List<ExternalSplit> createSplits(int count) {
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            splits.add(
                new FileSplit("parquet", StoragePath.of("s3://bucket/file" + i + ".parquet"), 0, 1024, ".parquet", Map.of(), Map.of())
            );
        }
        return splits;
    }

    private static DiscoveryNodes createNodes(int count) {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder();
        for (int i = 0; i < count; i++) {
            builder.add(DiscoveryNodeUtils.builder("node-" + i).roles(Set.of(DATA_HOT_NODE_ROLE)).build());
        }
        return builder.build();
    }
}
