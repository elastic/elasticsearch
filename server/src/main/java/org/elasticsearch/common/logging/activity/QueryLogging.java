/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.ActivityLogProducer.Namespace;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

/**
 * Constants specific to logging queries - DSL search, ESQL, etc.
 */
public interface QueryLogging {
    /**
     * This is the name Log4j logger will use.
     */
    String QUERY_LOGGER_NAME = "elasticsearch.querylog";

    /**
     * This is the prefix for all query logging specific fields.
     */
    String ES_QUERY_FIELDS_PREFIX = "elasticsearch.querylog.";
    /**
     * The query language: {@code dsl}, {@code esql}, {@code promql}, {@code eql} or {@code sql}.
     */
    String QUERY_FIELD_TYPE = Namespace.ROOT.field("type");
    /**
     * How long the query took, in nanoseconds.
     */
    String QUERY_FIELD_TOOK = Namespace.ROOT.field("took");
    /**
     * How long the query took, in milliseconds.
     */
    String QUERY_FIELD_TOOK_MILLIS = Namespace.ROOT.field("took_millis");
    /**
     * Whether the query timed out.
     */
    String QUERY_FIELD_TIMED_OUT = Namespace.ROOT.field("timed_out");
    /**
     * Query text.
     */
    String QUERY_FIELD_QUERY = Namespace.ROOT.field("query");
    /**
     * How many results the search or query actually returned.
     */
    String QUERY_FIELD_RESULT_COUNT = Namespace.ROOT.field("result_count");
    /**
     * Which indices were queried. May not apply to some modules like ESQL or SQL.
     */
    String QUERY_FIELD_INDICES = Namespace.ROOT.field("indices");
    /**
     * Shard stats information - successful, skipped, failed.
     */
    String QUERY_FIELD_SHARDS = Namespace.ROOT.field("shards.");
    String QUERY_FIELD_SHARDS_SUCCESSFUL = Namespace.ROOT.field("shards.successful");
    String QUERY_FIELD_SHARDS_SKIPPED = Namespace.ROOT.field("shards.skipped");
    String QUERY_FIELD_SHARDS_FAILED = Namespace.ROOT.field("shards.failed");
    /**
     * Is this search only targeting system indices?
     */
    String QUERY_FIELD_IS_SYSTEM = Namespace.ROOT.field("is_system");
    /** Query filter */
    String QUERY_FIELD_FILTER = Namespace.ROOT.field("filter");
    /** Params for parametrized queries */
    String QUERY_FIELD_PARAMS = Namespace.ROOT.field("params");
    /** Element name under which positional parameters are stored */
    String QUERY_FIELD_PARAM_POSITIONAL = "?";

    /**
     * Counts of the statuses of the clusters - successful, skipped, failed, etc.
     */
    String QUERY_FIELD_REMOTE_STATUS = Namespace.ROOT.field("clusters.");
    /**
     * How many clusters were involved in this query, the local one included.
     */
    String QUERY_FIELD_REMOTE_STATUS_TOTAL = Namespace.ROOT.field("clusters.total");
    /**
     * How many remote clusters were involved in this query?
     */
    String QUERY_FIELD_REMOTE_COUNT = QUERY_FIELD_REMOTE_STATUS + "remote_count";
    /**
     * List of remote clusters involved in this query.
     */
    String QUERY_FIELD_REMOTES = QUERY_FIELD_REMOTE_STATUS + "remotes";
    /**
     * The resources the query used on the nodes it ran on, under the same names whatever its language.
     */
    String QUERY_FIELD_RESOURCES = Namespace.ROOT.field("resources.");
    /**
     * The search load of the query, in nanoseconds, see {@link SearchLoadMetrics}.
     */
    String QUERY_FIELD_RESOURCES_LOAD = QUERY_FIELD_RESOURCES + "load_ns";
    /**
     * The CPU time of the query, in nanoseconds, see {@link SearchLoadMetrics}.
     */
    String QUERY_FIELD_RESOURCES_CPU = QUERY_FIELD_RESOURCES + "cpu_ns";
    /**
     * The time the query waited to run, in nanoseconds, see {@link SearchLoadMetrics}.
     */
    String QUERY_FIELD_RESOURCES_WAIT = QUERY_FIELD_RESOURCES + "wait_ns";
    /**
     * The highest memory the query held at once on one node, in bytes.
     */
    String QUERY_FIELD_RESOURCES_PEAK_MEMORY = QUERY_FIELD_RESOURCES + "peak_memory_bytes";

    /**
     * Adds the search load of a query to its log message.
     */
    static void addSearchLoad(ESLogMessage msg, SearchLoadMetrics searchLoad) {
        msg.field(QUERY_FIELD_RESOURCES_LOAD, searchLoad.loadNanos());
        msg.field(QUERY_FIELD_RESOURCES_CPU, searchLoad.cpuNanos());
        msg.field(QUERY_FIELD_RESOURCES_WAIT, searchLoad.waitingNanos());
    }
}
