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
     * Query text.
     */
    String QUERY_FIELD_QUERY = ES_QUERY_FIELDS_PREFIX + "query";
    /**
     * How many results the search or query actually returned.
     */
    String QUERY_FIELD_RESULT_COUNT = ES_QUERY_FIELDS_PREFIX + "result_count";
    /**
     * Which indices were queried. May not apply to some modules like ESQL or SQL.
     */
    String QUERY_FIELD_INDICES = ES_QUERY_FIELDS_PREFIX + "indices";
    /**
     * Shard stats information - successful, skipped, failed.
     */
    String QUERY_FIELD_SHARDS = ES_QUERY_FIELDS_PREFIX + "shards.";
    /**
     * Is this search only targeting system indices?
     */
    String QUERY_FIELD_IS_SYSTEM = ES_QUERY_FIELDS_PREFIX + "is_system";
    /** Query filter */
    String QUERY_FIELD_FILTER = ES_QUERY_FIELDS_PREFIX + "filter";
    /** Params for parametrized queries */
    String QUERY_FIELD_PARAMS = ES_QUERY_FIELDS_PREFIX + "params";
    /** Element name under which positional parameters are stored */
    String QUERY_FIELD_PARAM_POSITIONAL = "?";

    /**
     * Did this query come from another cluster?
     */
    String QUERY_FIELD_IS_REMOTE = ES_QUERY_FIELDS_PREFIX + "is_remote";
    /**
     * Counts of the statuses of the clusters - successful, skipped, failed, etc.
     */
    String QUERY_FIELD_REMOTE_STATUS = ES_QUERY_FIELDS_PREFIX + "clusters.";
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
    String QUERY_FIELD_RESOURCES = ES_QUERY_FIELDS_PREFIX + "resources.";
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

    /**
     * Adds where in Kibana a query comes from to its log message.
     */
    static void addKibanaContext(ESLogMessage msg, KibanaExecutionContext kibana) {
        KibanaExecutionContext.Context root = kibana.root();
        msg.field(ActivityLogProducer.KIBANA_TYPE_FIELD, root.type());
        msg.field(ActivityLogProducer.KIBANA_NAME_FIELD, root.name());
        msg.field(ActivityLogProducer.KIBANA_ID_FIELD, root.id());
        KibanaExecutionContext.Context leaf = kibana.leaf();
        if (leaf != null) {
            msg.field(ActivityLogProducer.KIBANA_LEAF_TYPE_FIELD, leaf.type());
            msg.field(ActivityLogProducer.KIBANA_LEAF_NAME_FIELD, leaf.name());
            msg.field(ActivityLogProducer.KIBANA_LEAF_ID_FIELD, leaf.id());
        }
        KibanaExecutionContext.Context object = kibana.object();
        if (object != null) {
            msg.field(ActivityLogProducer.KIBANA_OBJECT_TYPE_FIELD, object.type());
            msg.field(ActivityLogProducer.KIBANA_OBJECT_ID_FIELD, object.id());
        }
    }
}
