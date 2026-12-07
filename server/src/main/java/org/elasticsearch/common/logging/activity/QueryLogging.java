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
     * The root of every query logging field. A field directly under it is one that is not specific to a query language: it means the
     * same thing whichever language writes it, even where not every language writes it yet, like the query text, the indices, the
     * filter, the result count, how long the query took, its shards, clusters and resources. A field for something only one language
     * has, settings of one language included, goes under that language's namespace instead, named with {@link QueryLanguage#field}.
     * Adding a field at this root changes the schema every language shares, so it needs the query log schema owners' review.
     */
    String ES_QUERY_FIELDS_PREFIX = "elasticsearch.querylog.";

    /**
     * The query languages that write the query log, each with its own namespace under {@link #ES_QUERY_FIELDS_PREFIX}. A field that
     * only one language produces is named with {@link #field}, for example {@code QueryLanguage.ESQL.field("datasets")}, which is
     * {@code elasticsearch.querylog.esql.datasets}. A new query language adds a value here before it logs its first field.
     */
    enum QueryLanguage {
        DSL("dsl"),
        ESQL("esql"),
        EQL("eql"),
        SQL("sql");

        private final String namespace;
        private final String prefix;

        QueryLanguage(String namespace) {
            this.namespace = namespace;
            this.prefix = ES_QUERY_FIELDS_PREFIX + namespace + ".";
        }

        /**
         * The name of this language's namespace under {@link #ES_QUERY_FIELDS_PREFIX}, such as {@code esql}.
         */
        public String namespace() {
            return namespace;
        }

        /**
         * The full name of a field only this language produces. A name ending with a dot is a prefix for a group of fields.
         */
        public String field(String name) {
            return prefix + name;
        }
    }

    /**
     * Query text.
     */
    String QUERY_FIELD_QUERY = ES_QUERY_FIELDS_PREFIX + "query";
    /**
     * How many results the search or query actually returned.
     */
    String QUERY_FIELD_RESULT_COUNT = ES_QUERY_FIELDS_PREFIX + "result_count";
    /**
     * Which indices were queried. SQL does not write it.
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
     * Adds the search load of a query to its log message.
     */
    static void addSearchLoad(ESLogMessage msg, SearchLoadMetrics searchLoad) {
        msg.field(QUERY_FIELD_RESOURCES_LOAD, searchLoad.loadNanos());
        msg.field(QUERY_FIELD_RESOURCES_CPU, searchLoad.cpuNanos());
        msg.field(QUERY_FIELD_RESOURCES_WAIT, searchLoad.waitingNanos());
    }
}
