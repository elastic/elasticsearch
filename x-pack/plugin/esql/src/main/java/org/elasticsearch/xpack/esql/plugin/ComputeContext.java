/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.SharedSortBound;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeSource;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * @param queryId        the task of the query's coordinator in this cluster
 * @param load           where the time of a compute that reads no shard of its own is charged, or {@code null}
 * @param fetchOperators the fetch operators of the plan. Only the coordinator of a query that plans the fetch phase has
 *                       them.
 * @param executionInfo  the query's execution info, to which a coordinator-local source reports the shards it lost. Only
 *                       the coordinator of the query has it.
 * @param queryLoad      what the compute charged outside its drivers, and its waiting
 * @param cpuCapNanos    the CPU cap of the external-source query this compute belongs to, for a compute that has no execution info and
 *                       whose plan does not show that the query is external, such as a merge; 0 for none
 * @param cpuBaselineNanos the CPU of the query that the drivers of this compute are not part of, with {@code cpuCapNanos}
 */
record ComputeContext(
    String sessionId,
    TaskId queryId,
    String description,
    String clusterAlias,
    EsqlFlags flags,
    IndexedByShardId<ComputeSearchContext> searchContexts,
    Configuration configuration,
    FoldContext foldCtx,
    Supplier<ExchangeSource> exchangeSourceSupplier,
    Supplier<ExchangeSink> exchangeSinkSupplier,
    boolean singleNodeOptimizations,
    @Nullable SharedSortBound sortBound,
    @Nullable TaskLoadAttribution.Target load,
    FetchOperatorProvider fetchOperators,
    @Nullable EsqlExecutionInfo executionInfo,
    QueryLoad queryLoad,
    long cpuCapNanos,
    @Nullable LongSupplier cpuBaselineNanos
) {
    ComputeContext(
        String sessionId,
        TaskId queryId,
        String description,
        String clusterAlias,
        EsqlFlags flags,
        IndexedByShardId<ComputeSearchContext> searchContexts,
        Configuration configuration,
        FoldContext foldCtx,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        boolean singleNodeOptimizations,
        @Nullable SharedSortBound sortBound,
        @Nullable TaskLoadAttribution.Target load,
        FetchOperatorProvider fetchOperators,
        @Nullable EsqlExecutionInfo executionInfo,
        QueryLoad queryLoad
    ) {
        this(
            sessionId,
            queryId,
            description,
            clusterAlias,
            flags,
            searchContexts,
            configuration,
            foldCtx,
            exchangeSourceSupplier,
            exchangeSinkSupplier,
            singleNodeOptimizations,
            sortBound,
            load,
            fetchOperators,
            executionInfo,
            queryLoad,
            0L,
            null
        );
    }

    /** This compute, watched for the CPU cap of the external-source query it belongs to. */
    ComputeContext withCpuCap(long cpuCapNanos, LongSupplier cpuBaselineNanos) {
        return new ComputeContext(
            sessionId,
            queryId,
            description,
            clusterAlias,
            flags,
            searchContexts,
            configuration,
            foldCtx,
            exchangeSourceSupplier,
            exchangeSinkSupplier,
            singleNodeOptimizations,
            sortBound,
            load,
            fetchOperators,
            executionInfo,
            queryLoad,
            cpuCapNanos,
            cpuBaselineNanos
        );
    }

    /**
     * For computes whose plans never fetch and share no sort bound.
     */
    ComputeContext(
        String sessionId,
        TaskId queryId,
        String description,
        String clusterAlias,
        EsqlFlags flags,
        IndexedByShardId<ComputeSearchContext> searchContexts,
        Configuration configuration,
        FoldContext foldCtx,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        boolean singleNodeOptimizations
    ) {
        this(
            sessionId,
            queryId,
            description,
            clusterAlias,
            flags,
            searchContexts,
            configuration,
            foldCtx,
            exchangeSourceSupplier,
            exchangeSinkSupplier,
            singleNodeOptimizations,
            null
        );
    }

    /**
     * For computes whose plans never fetch and share no sort bound, with an explicit inner load.
     */
    ComputeContext(
        String sessionId,
        TaskId queryId,
        String description,
        String clusterAlias,
        EsqlFlags flags,
        IndexedByShardId<ComputeSearchContext> searchContexts,
        Configuration configuration,
        FoldContext foldCtx,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        boolean singleNodeOptimizations,
        @Nullable TaskLoadAttribution.Target load
    ) {
        this(
            sessionId,
            queryId,
            description,
            clusterAlias,
            flags,
            searchContexts,
            configuration,
            foldCtx,
            exchangeSourceSupplier,
            exchangeSinkSupplier,
            singleNodeOptimizations,
            null,
            load,
            FetchOperatorProvider.UNSUPPORTED,
            null,
            new QueryLoad()
        );
    }
}
