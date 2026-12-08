/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.activity.ActivityLogProducer.Namespace;
import org.elasticsearch.common.logging.activity.ActivityLogProducer.RootField;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

import java.util.Set;

/**
 * Constants specific to logging queries - DSL search, ESQL, etc.
 */
public interface QueryLogging {
    /**
     * This is the name Log4j logger will use.
     */
    String QUERY_LOGGER_NAME = "elasticsearch.querylog";

    /**
     * The root of every query logging field. Directly under it go the {@link #ROOT_FIELDS}, which every query language means the same
     * thing by, and one {@link Namespace} per query language for the fields only that language has.
     */
    String ES_QUERY_FIELDS_PREFIX = "elasticsearch.querylog.";

    /**
     * The query language the query was written in, such as {@code dsl} or {@code promql}.
     */
    RootField TYPE = Namespace.ROOT.field("type");
    /**
     * How long the query took, in nanoseconds.
     */
    RootField TOOK = Namespace.ROOT.field("took");
    /**
     * How long the query took, in milliseconds.
     */
    RootField TOOK_MILLIS = Namespace.ROOT.field("took_millis");
    /**
     * Written, as {@code true}, only when the query timed out.
     */
    RootField TIMED_OUT = Namespace.ROOT.field("timed_out");
    /**
     * Query text.
     */
    RootField QUERY = Namespace.ROOT.field("query");
    /**
     * How many results the search or query actually returned.
     */
    RootField RESULT_COUNT = Namespace.ROOT.field("result_count");
    /**
     * Which indices were queried. SQL does not write it.
     */
    RootField INDICES = Namespace.ROOT.field("indices");
    /**
     * Shard stats information - successful, skipped, failed.
     */
    RootField SHARDS = Namespace.ROOT.field("shards");
    /**
     * Is this search only targeting system indices?
     */
    RootField IS_SYSTEM = Namespace.ROOT.field("is_system");
    /** Query filter */
    RootField FILTER = Namespace.ROOT.field("filter");
    /** Params for parametrized queries */
    RootField PARAMS = Namespace.ROOT.field("params");
    /**
     * Counts of the statuses of the clusters - successful, skipped, failed, etc.
     */
    RootField CLUSTERS = Namespace.ROOT.field("clusters");
    /**
     * How many remote clusters were involved in this query?
     */
    RootField REMOTE_COUNT = CLUSTERS.sub("remote_count");
    /**
     * List of remote clusters involved in this query.
     */
    RootField REMOTES = CLUSTERS.sub("remotes");
    /**
     * The resources the query used on the nodes it ran on, under the same names whatever its language, see {@link SearchLoadMetrics}:
     * {@code load_ns}, {@code cpu_ns} and {@code wait_ns}, in nanoseconds.
     */
    RootField RESOURCES = Namespace.ROOT.field("resources");

    /**
     * The fields at the root of the query log. Every one of them is mapped in the query log template, and nothing else is there but the
     * namespaces and the names a release wrote at the root before they moved under one.
     */
    Set<RootField> ROOT_FIELDS = Set.of(
        TYPE,
        TOOK,
        TOOK_MILLIS,
        TIMED_OUT,
        QUERY,
        RESULT_COUNT,
        INDICES,
        SHARDS,
        IS_SYSTEM,
        FILTER,
        PARAMS,
        CLUSTERS,
        RESOURCES
    );

    // The full names of the root fields, for code that reads the query log.
    String QUERY_FIELD_TYPE = TYPE.name();
    String QUERY_FIELD_TOOK = TOOK.name();
    String QUERY_FIELD_TOOK_MILLIS = TOOK_MILLIS.name();
    String QUERY_FIELD_TIMED_OUT = TIMED_OUT.name();
    String QUERY_FIELD_QUERY = QUERY.name();
    String QUERY_FIELD_RESULT_COUNT = RESULT_COUNT.name();
    String QUERY_FIELD_INDICES = INDICES.name();
    String QUERY_FIELD_SHARDS = SHARDS.name() + ".";
    String QUERY_FIELD_IS_SYSTEM = IS_SYSTEM.name();
    String QUERY_FIELD_FILTER = FILTER.name();
    String QUERY_FIELD_PARAMS = PARAMS.name();
    String QUERY_FIELD_REMOTE_STATUS = CLUSTERS.name() + ".";
    String QUERY_FIELD_REMOTE_COUNT = REMOTE_COUNT.name();
    String QUERY_FIELD_REMOTES = REMOTES.name();
    String QUERY_FIELD_RESOURCES = RESOURCES.name() + ".";
    String QUERY_FIELD_RESOURCES_LOAD = QUERY_FIELD_RESOURCES + "load_ns";
    String QUERY_FIELD_RESOURCES_CPU = QUERY_FIELD_RESOURCES + "cpu_ns";
    String QUERY_FIELD_RESOURCES_WAIT = QUERY_FIELD_RESOURCES + "wait_ns";

    /** Element name under which positional parameters are stored */
    String QUERY_FIELD_PARAM_POSITIONAL = "?";
}
