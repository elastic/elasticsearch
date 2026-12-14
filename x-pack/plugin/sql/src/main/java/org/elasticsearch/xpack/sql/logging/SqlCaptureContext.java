/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.sql.logging;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.sql.action.SqlQueryRequest;
import org.elasticsearch.xpack.sql.action.SqlQueryResponse;
import org.elasticsearch.xpack.sql.action.SqlQueryTask;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class SqlCaptureContext extends QueryCaptureContext {
    public static final String TYPE = "sql";
    private final SqlQueryTask task;
    private final SqlQueryRequest request;
    private final SqlQueryResponse response;

    SqlCaptureContext(SqlQueryTask task, SqlQueryRequest request, long tookInNanos, SqlQueryResponse response) {
        super(task, TYPE, tookInNanos);
        this.task = task;
        this.request = request;
        this.response = response;
    }

    SqlCaptureContext(SqlQueryTask task, SqlQueryRequest request, long tookInNanos, Exception error) {
        super(task, TYPE, tookInNanos, error);
        this.task = task;
        this.request = request;
        this.response = null;
    }

    @Override
    public String getQuery(ToXContent.Params params) {
        return request.query();
    }

    @Override
    public int getResultCount() {
        return Math.clamp(response == null ? 0 : response.size(), 0, Integer.MAX_VALUE);
    }

    /**
     * The index expressions of the query's {@code FROM} clause, from the pattern the session recorded on the task while planning
     * the query. A SQL request names no indices of its own, so they are only known once the query is parsed. The pattern is split
     * the same way as for the requests the query sends, so what is reported is what is asked of the cluster. Empty for a query
     * that reads no index (e.g. {@code SELECT 1} or {@code SHOW TABLES}), failed before it was parsed, or fetches the next page
     * of a cursor.
     */
    @Override
    public String[] getIndices() {
        String indexPattern = task.indexPattern();
        return indexPattern == null ? Strings.EMPTY_ARRAY : Strings.commaDelimitedListToStringArray(indexPattern);
    }

    @Override
    protected QueryBuilder queryFilter() {
        return request.filter();
    }

    public List<String> params() {
        return request.params().stream().map(p -> String.valueOf(p.value)).collect(Collectors.toList());
    }

    // CCS stuff

    /**
     * The remote clusters the query reads from, sorted: the cluster aliases its index expressions are qualified with. They are
     * reported as written in the query, so an alias that is a pattern (e.g. {@code *:logs}) is reported as that pattern and not
     * as the clusters it matches.
     */
    public List<String> remoteClusterAliases() {
        return Arrays.stream(getIndices())
            .filter(RemoteClusterAware::isRemoteIndexName)
            .map(index -> RemoteClusterAware.splitIndexName(index).clusterAlias())
            .distinct()
            .sorted()
            .toList();
    }

}
