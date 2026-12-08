/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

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
     * The root of every query logging field. Directly under it go only the fields every query language means the same thing by, even
     * where not every language writes them yet, and the namespaces of the languages. {@link #SHARED_FIELDS} declares those fields: a
     * producer can write no other field at the root, see {@link QueryLogMessage}. A field for something only one language has, settings
     * of one language included, goes under that language's namespace, named with {@link QueryLanguage#field}. Declaring a new shared
     * field changes the schema every language shares, so it needs the query log schema owners' review.
     */
    String ES_QUERY_FIELDS_PREFIX = "elasticsearch.querylog.";

    /**
     * The query languages that write the query log, each with its own namespace under {@link #ES_QUERY_FIELDS_PREFIX}. Each
     * {@link ActivityLogProducer} logs one language, which it names in {@link ActivityLogProducer#language()}, and writes the fields only
     * that language has under its namespace, named with {@link #field}: {@code QueryLanguage.ESQL.field("datasets")} is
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

        /**
         * Whether {@code name} is a field under this language's namespace.
         */
        public boolean owns(String name) {
            return name.length() > prefix.length() && name.startsWith(prefix) && name.endsWith(".") == false;
        }
    }

    /**
     * The query language the query was written in, such as {@code dsl} or {@code promql}.
     */
    String QUERY_FIELD_TYPE = ES_QUERY_FIELDS_PREFIX + "type";
    /**
     * How long the query took, in nanoseconds.
     */
    String QUERY_FIELD_TOOK = ES_QUERY_FIELDS_PREFIX + "took";
    /**
     * How long the query took, in milliseconds.
     */
    String QUERY_FIELD_TOOK_MILLIS = ES_QUERY_FIELDS_PREFIX + "took_millis";
    /**
     * Written, as {@code true}, only when the query timed out.
     */
    String QUERY_FIELD_TIMED_OUT = ES_QUERY_FIELDS_PREFIX + "timed_out";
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
     * The fields at the root of the query log, which mean the same thing whatever the query language. An entry ending with a dot is a
     * group: any field under it is shared. A producer can write a field at the root only if it is declared here, see
     * {@link QueryLogMessage}; every one of them is mapped in the query log template.
     */
    Set<String> SHARED_FIELDS = Set.of(
        QUERY_FIELD_TYPE,
        QUERY_FIELD_TOOK,
        QUERY_FIELD_TOOK_MILLIS,
        QUERY_FIELD_TIMED_OUT,
        QUERY_FIELD_QUERY,
        QUERY_FIELD_RESULT_COUNT,
        QUERY_FIELD_INDICES,
        QUERY_FIELD_SHARDS,
        QUERY_FIELD_IS_SYSTEM,
        QUERY_FIELD_FILTER,
        QUERY_FIELD_PARAMS,
        QUERY_FIELD_REMOTE_STATUS,
        QUERY_FIELD_RESOURCES
    );

    /**
     * Whether {@code name} is one of the {@link #SHARED_FIELDS}, or under one of its groups.
     */
    static boolean isSharedField(String name) {
        if (name.endsWith(".")) {
            return false;
        }
        for (String shared : SHARED_FIELDS) {
            boolean matches = shared.endsWith(".") ? name.length() > shared.length() && name.startsWith(shared) : name.equals(shared);
            if (matches) {
                return true;
            }
        }
        return false;
    }
}
