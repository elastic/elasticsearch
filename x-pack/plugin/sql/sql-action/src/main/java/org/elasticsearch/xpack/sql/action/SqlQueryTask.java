/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.sql.action;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.async.StoredAsyncTask;
import org.elasticsearch.xpack.sql.proto.Mode;
import org.elasticsearch.xpack.sql.proto.SqlVersion;

import java.util.Map;

import static java.util.Collections.emptyList;

public class SqlQueryTask extends StoredAsyncTask<SqlQueryResponse> {

    private final Mode mode;
    private final SqlVersion sqlVersion;
    private final boolean columnar;
    /**
     * The index pattern the query reads from, as written in the query: one index expression or a comma-separated list of them.
     * {@code null} until the query is parsed far enough to know it, and for queries that read no index. Runtime-only state of
     * the node that runs the query: it is not serialized.
     */
    private volatile String indexPattern;

    public SqlQueryTask(
        long id,
        String type,
        String action,
        String description,
        TaskId parentTaskId,
        Map<String, String> headers,
        Map<String, String> originHeaders,
        AsyncExecutionId asyncExecutionId,
        TimeValue keepAlive,
        Mode mode,
        SqlVersion sqlVersion,
        boolean columnar
    ) {
        super(id, type, action, description, parentTaskId, headers, originHeaders, asyncExecutionId, keepAlive);
        this.mode = mode;
        this.sqlVersion = sqlVersion;
        this.columnar = columnar;
    }

    /** Records the index pattern the query reads from, so that it can be reported once the query completes or fails. */
    public void setIndexPattern(String indexPattern) {
        this.indexPattern = indexPattern;
    }

    /** The index pattern the query reads from, or {@code null} if the query has none (yet). */
    @Nullable
    public String indexPattern() {
        return indexPattern;
    }

    @Override
    public SqlQueryResponse getCurrentResult() {
        // for Ql searches we never store a search response in the task (neither partial, nor final)
        // we kill the task on final response, so if the task is still present, it means the search is still running
        // NB: the schema is only returned in the actual first (and currently last) response to the query
        return new SqlQueryResponse("", mode, sqlVersion, columnar, null, emptyList(), getExecutionId().getEncoded(), true, true);
    }
}
