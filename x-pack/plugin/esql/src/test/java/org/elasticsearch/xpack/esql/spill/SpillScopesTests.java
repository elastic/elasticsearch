/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.spill;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.Set;
import java.util.concurrent.Executor;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The scopes of the node's computes: none while spilling is off or without a store; a scope takes the settings of its
 * start and the query's pragmas, reads the query's memory where the node counts it, and is counted while it is open.
 */
public class SpillScopesTests extends ComputeTestCase {

    private static final TaskId Q = new TaskId("coordinator", 1);
    private static final QueryPragmas NO_PRAGMAS = new QueryPragmas(Settings.EMPTY);

    private static ClusterSettings clusterSettings() {
        return new ClusterSettings(Settings.EMPTY, Set.of(SpillSettings.ENABLED, SpillSettings.QUERY_BUDGET, SpillSettings.STORE));
    }

    private static ClusterSettings enabledClusterSettings() {
        ClusterSettings clusterSettings = clusterSettings();
        clusterSettings.applySettings(Settings.builder().put(SpillSettings.ENABLED.getKey(), true).build());
        return clusterSettings;
    }

    private MemorySpillStore store() {
        return new MemorySpillStore(MemorySpillStore.Completion.INLINE, null, 1 << 20, "memory.limit", random());
    }

    private static QueryScheduler scheduler(BlockFactory node) {
        return new QueryScheduler(System::nanoTime, node.breaker());
    }

    public void testOffOrWithoutAStoreMeansNoScope() {
        ClusterSettings clusterSettings = clusterSettings();
        SpillSettings.Holder holder = new SpillSettings.Holder(clusterSettings);
        BlockFactory node = blockFactory();
        QueryScheduler scheduler = scheduler(node);
        Executor codec = EsExecutors.DIRECT_EXECUTOR_SERVICE;
        try (QueryScheduler.QueryPart part = scheduler.part(Q, 1)) {
            SpillScopes off = new SpillScopes(holder, store(), codec);
            assertNull("off", off.open(Q, node, scheduler, part, NO_PRAGMAS));
            assertThat(off.openScopes(), equalTo(0));
            clusterSettings.applySettings(Settings.builder().put(SpillSettings.ENABLED.getKey(), true).build());
            assertNull("no store", new SpillScopes(holder, null, codec).open(Q, node, scheduler, part, NO_PRAGMAS));
            assertNull("no feature", SpillScopes.disabled().open(Q, node, scheduler, part, NO_PRAGMAS));
        }
    }

    public void testAScopeTakesTheSettingsOfItsStart() {
        ClusterSettings clusterSettings = clusterSettings();
        SpillSettings.Holder holder = new SpillSettings.Holder(clusterSettings);
        clusterSettings.applySettings(
            Settings.builder().put(SpillSettings.ENABLED.getKey(), true).put(SpillSettings.QUERY_BUDGET.getKey(), "25%").build()
        );
        BlockFactory node = blockFactory();
        QueryScheduler scheduler = scheduler(node);
        Executor codec = command -> { throw new AssertionError("nothing serializes here"); };
        SpillScopes scopes = new SpillScopes(holder, store(), codec);
        try (QueryScheduler.QueryPart part = scheduler.part(Q, 1)) {
            QueryScope.Lease lease = scopes.open(Q, node, scheduler, part, NO_PRAGMAS);
            assertNotNull(lease);
            QueryScope scope = lease.scope();
            assertTrue(scope.spillEnabled());
            long base = node.breaker().getLimit() > 0 ? node.breaker().getLimit() : JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
            assertThat(scope.budgetBytes(), equalTo(base / 4));
            assertThat(scope.minSpillBytes(), equalTo(SpillSettings.MIN_SPILL_BYTES));
            assertThat(scope.codecExecutor(), sameInstance(codec));
            assertThat("the scope allocates through the query's factory", scope.blockFactory(), sameInstance(node));

            clusterSettings.applySettings(Settings.EMPTY);
            assertTrue("a running compute keeps the settings of its start", scope.spillEnabled());
            assertNull("a compute starting now gets none", scopes.open(Q, node, scheduler, part, NO_PRAGMAS));

            lease.close();
            assertTrue(scope.isClosing());
        }
    }

    /**
     * The test pragmas are the scope's from its creation, whatever the settings say.
     */
    public void testPragmasReplaceTheBudgetAndTheMinimum() {
        BlockFactory node = blockFactory();
        QueryScheduler scheduler = scheduler(node);
        SpillScopes scopes = new SpillScopes(
            new SpillSettings.Holder(enabledClusterSettings()),
            store(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder().put(QueryPragmas.SPILL_BUDGET.getKey(), "4mb").put(QueryPragmas.SPILL_MIN_BYTES.getKey(), "0b").build()
        );
        try (
            QueryScheduler.QueryPart part = scheduler.part(Q, 1);
            QueryScope.Lease lease = scopes.open(Q, node, scheduler, part, pragmas)
        ) {
            assertThat(lease.scope().budgetBytes(), equalTo(4L * 1024 * 1024));
            assertThat(lease.scope().minSpillBytes(), equalTo(0L));
        }
    }

    /**
     * Each compute of a query gets a scope of its own, and all of them read the one count, and the one peak, the node
     * keeps for the query.
     */
    public void testTheComputesOfAQueryHaveTheirOwnScopesAndOneCount() {
        BlockFactory node = blockFactory();
        QueryScheduler scheduler = scheduler(node);
        SpillScopes scopes = new SpillScopes(
            new SpillSettings.Holder(enabledClusterSettings()),
            store(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        QueryPragmas budget = new QueryPragmas(Settings.builder().put(QueryPragmas.SPILL_BUDGET.getKey(), "2kb").build());
        try (QueryScheduler.QueryPart data = scheduler.part(Q, 1); QueryScheduler.QueryPart reduce = scheduler.part(Q, 2)) {
            BlockFactory dataFactory = node.newQueryFactory(data.breaker(), data.bigArrays(node.bigArrays()));
            BlockFactory reduceFactory = node.newQueryFactory(reduce.breaker(), reduce.bigArrays(node.bigArrays()));
            QueryScope.Lease dataLease = scopes.open(Q, dataFactory, scheduler, data, budget);
            QueryScope.Lease reduceLease = scopes.open(Q, reduceFactory, scheduler, reduce, budget);
            assertThat(reduceLease.scope(), not(sameInstance(dataLease.scope())));
            assertThat(scopes.openScopes(), equalTo(2));
            assertFalse(reduceLease.scope().halfWayToBudget());

            dataFactory.breaker().addEstimateBytesAndMaybeBreak(1024, "test");
            assertThat(dataLease.scope().usedBytes(), equalTo(1024L));
            assertThat("the other compute sees it too", reduceLease.scope().usedBytes(), equalTo(1024L));
            assertThat(node.breaker().getUsed(), equalTo(1024L));
            assertTrue(reduceLease.scope().halfWayToBudget());
            assertTrue(reduceLease.scope().wouldCrossBudget(1025));
            assertFalse(reduceLease.scope().wouldCrossBudget(1024));
            dataFactory.breaker().addWithoutBreaking(-1024);
            assertThat(reduceLease.scope().usedBytes(), equalTo(0L));
            assertFalse("the peak stays, the count decides", reduceLease.scope().halfWayToBudget());
            assertFalse(dataLease.scope().wouldCrossBudget(1025));

            dataLease.close();
            assertThat("a scope is counted until its last lease goes", scopes.openScopes(), equalTo(1));
            assertFalse(reduceLease.scope().isClosing());
            reduceLease.close();
            assertThat(scopes.openScopes(), equalTo(0));
        }
    }
}
