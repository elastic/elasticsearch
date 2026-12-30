/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.spill;

import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.spi.SpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Gives each compute of a query on this node its scope: one from the settings snapshot of the moment and the store, or
 * none when spilling is off or there is no store, in which case the compute runs on its pre-feature paths with the
 * query's block factory alone.
 * <p>
 * A scope belongs to one compute and nothing finds it but that compute's drivers, so there is no registry and no race
 * to create one. The computes of a query that overlap on a node still decide on one figure: each scope allocates
 * through the query's block factory, so its memory is the query's, and compares what the whole query holds on the node
 * with a budget that is a share of that factory's breaker limit, which is the request breaker's. What they do not share
 * is spilled data: a backend scope, and so a directory, is created per compute, on its first spill.
 * <p>
 * The snapshot is read once per scope: turning the switch off never touches a scope that exists, so a compute that
 * spills keeps spilling, and the computes of one query may differ, as its nodes may anyway while a settings update
 * reaches them.
 */
public final class SpillScopes {

    @Nullable
    private final SpillSettings.Holder settings;
    @Nullable
    private final SpillStore store;
    private final Executor codecExecutor;
    private final AtomicInteger open = new AtomicInteger();

    /**
     * @param store the node's store, or null when none is installed: no compute gets a scope then
     * @param codecExecutor where the run writers of a scope serialize, the plugin's codec pool
     */
    public SpillScopes(SpillSettings.Holder settings, @Nullable SpillStore store, Executor codecExecutor) {
        this.settings = settings;
        this.store = store;
        this.codecExecutor = codecExecutor;
    }

    /**
     * For a node without the feature: no setting is read and no compute gets a scope.
     */
    public static SpillScopes disabled() {
        return new SpillScopes(null, null, EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    /**
     * The scope of a compute that starts now, as the lease the compute holds until it completes, or null when spilling
     * is off for it. Off costs one read of the settings and allocates nothing.
     *
     * @param queryId the query's id, its coordinator's task, which names the scope and finds the query's memory
     * @param queryFactory the query's block factory on this node, which the scope allocates through
     * @param scheduler where the query's memory on this node is counted
     * @param part the compute's part of the query, open for as long as the compute runs, which reads the query's peak
     * @param pragmas the query's pragmas: the test ones replace the setting's budget and the own-state minimum
     */
    @Nullable
    public QueryScope.Lease open(
        TaskId queryId,
        BlockFactory queryFactory,
        QueryScheduler scheduler,
        QueryScheduler.QueryPart part,
        QueryPragmas pragmas
    ) {
        if (store == null || settings == null) {
            return null;
        }
        SpillSettings current = settings.get();
        if (current.enabled() == false) {
            return null;
        }
        long pragmaBudget = pragmas.spillBudget().getBytes();
        long pragmaMinimum = pragmas.spillMinBytes().getBytes();
        QueryScope scope = QueryScope.create(
            queryId.toString(),
            queryFactory,
            new PartMemory(scheduler, queryId, part),
            pragmaBudget >= 0 ? pragmaBudget : current.budgetBytes(queryFactory.breaker()),
            pragmaMinimum >= 0 ? pragmaMinimum : SpillSettings.MIN_SPILL_BYTES,
            store,
            codecExecutor,
            closing -> open.decrementAndGet()
        );
        open.incrementAndGet();
        QueryScope.Lease lease = scope.tryAcquire();
        assert lease != null : "a fresh scope hands out its first lease";
        return lease;
    }

    /**
     * What the query holds, as the node's scheduler counts it. The count is found by the query's id, under the query's
     * lock; the peak is one read through the part, which is why the scope asks it first.
     */
    private record PartMemory(QueryScheduler scheduler, TaskId queryId, QueryScheduler.QueryPart part) implements QueryScope.Memory {
        @Override
        public long usedBytes() {
            return scheduler.memoryBytes(queryId);
        }

        @Override
        public long peakBytes() {
            return part.peakMemoryBytes();
        }
    }

    /**
     * The scopes open on this node now: those whose last lease has not been released.
     */
    public int openScopes() {
        return open.get();
    }
}
