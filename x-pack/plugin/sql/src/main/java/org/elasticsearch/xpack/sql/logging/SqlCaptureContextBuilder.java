/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.sql.logging;

import org.elasticsearch.common.logging.activity.QueryCaptureContextBuilder;
import org.elasticsearch.xpack.sql.action.SqlQueryRequest;
import org.elasticsearch.xpack.sql.action.SqlQueryResponse;
import org.elasticsearch.xpack.sql.action.SqlQueryTask;

public class SqlCaptureContextBuilder extends QueryCaptureContextBuilder<SqlCaptureContext, SqlQueryRequest, SqlQueryResponse> {

    // The task as its own type: it carries the index pattern of the query
    private final SqlQueryTask sqlTask;

    public SqlCaptureContextBuilder(SqlQueryTask task, SqlQueryRequest request) {
        super(task, request);
        this.sqlTask = task;
    }

    @Override
    public SqlCaptureContext build(SqlQueryResponse response) {
        return new SqlCaptureContext(sqlTask, request, elapsed(), response);
    }

    @Override
    public SqlCaptureContext build(Exception e) {
        return new SqlCaptureContext(sqlTask, request, elapsed(), e);
    }
}
