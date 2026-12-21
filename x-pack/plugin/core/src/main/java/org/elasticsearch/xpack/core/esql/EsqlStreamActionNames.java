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
 * These actions take a stream id and target no index: they read and delete the stored result in the {@code .esql-stream-results} system
 * index themselves, with the ESQL origin. They are still named {@code indices:data/read/...}, delete included, so that the {@code read}
 * index privilege that lets a user run {@code POST /_query/stream} also covers reading and deleting what that query stored. The async
 * actions are named the same way.
 * <p>
 * The privilege is only the baseline. RBACEngine cannot check it against an index for a request that names none, so for the stream get
 * action it checks that the caller has it on some index, see {@code RBACEngine#isStreamRelatedAction}. That the caller owns the stream is
 * enforced by the transport action, with {@code StreamSearchSecurity}.
 * <p>
 * TODO (follow-up): RBACEngine does not know the stream delete action yet and fails it, so it does not work on a cluster with security.
 *  It has to be added to {@code RBACEngine#isStreamRelatedAction} together with its owner check. The delete action deletes nothing yet.
 */
public class EsqlStreamActionNames {
    public static final String ESQL_STREAM_GET_RESULT_ACTION_NAME = "indices:data/read/esql/stream/get";
    public static final String ESQL_STREAM_DELETE_ACTION_NAME = "indices:data/read/esql/stream/delete";
}
