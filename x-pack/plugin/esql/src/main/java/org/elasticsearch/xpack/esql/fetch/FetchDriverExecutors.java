/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.compute.operator.DriverExecutor;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;

import java.util.List;

/**
 * Runs the drivers of each fetch request like the drivers of the query phase: on the worker pool of ES|QL, through the
 * query scheduler of the node, so the search waiting of their shards and of their query counts them.
 */
@FunctionalInterface
public interface FetchDriverExecutors {
    /**
     * An executor for the drivers of one fetch request of the query {@code queryId}.
     *
     * @param queryId the task of the query's coordinator, the same on every node
     * @param shards  the shards the request reads, each listed once
     * @param load    where the query's waiting on this executor goes
     */
    DriverExecutor forRequest(TaskId queryId, List<QueryScheduler.SearchedShard> shards, QueryLoad load);
}
