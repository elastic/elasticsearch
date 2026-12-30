/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.esql;

/**
 * Exposes ES|QL stream action names for RBACEngine, the same way {@link EsqlAsyncActionNames} does for the async actions.
 * <p>
 * These actions take a stream id and target no index. They access the {@code .esql-stream-results} system index with the ESQL origin.
 * Like the async actions, they are named {@code indices:data/read/...} so that the {@code read} index privilege that lets a user run
 * {@code POST /_query/stream} also covers these actions.
 * <p>
 * The privilege is only the baseline. For get and cancel, {@code RBACEngine#isStreamRelatedAction} lets RBACEngine check that the
 * caller has it on some index. The actions check ownership with {@code StreamSearchSecurity}. The {@code cancel_task} privilege
 * allows cancelling another user's stream, not reading it.
 * <p>
 * TODO (follow-up): RBACEngine still denies stream delete. Enabling it on secured clusters is separate from cancellation.
 */
public class EsqlStreamActionNames {
    public static final String ESQL_STREAM_GET_RESULT_ACTION_NAME = "indices:data/read/esql/stream/get";
    public static final String ESQL_STREAM_CANCEL_ACTION_NAME = "indices:data/read/esql/stream/cancel";
    public static final String ESQL_STREAM_DELETE_ACTION_NAME = "indices:data/read/esql/stream/delete";
}
