/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;

/**
 * Action type for streaming ES|QL execution on {@code POST /_query/stream}.
 * Unlike {@link EsqlQueryAction}, the response type is {@link ActionResponse.Empty}: the action
 * completes only when the stream ends: when the consumer gets the footer, cancels or fails the stream, or when the query fails.
 * So the transport task stays registered and cancellable while the consumer reads the stream.
 *
 * <p>The schema and pages are delivered out-of-band to the {@link EsqlStreamListener} of the
 * {@link EsqlStreamQueryRequest}, which the REST layer sets before dispatching.
 * This keeps {@link org.elasticsearch.rest.action.RestCancellableNodeClient} working unmodified with {@code store: none}:
 * its close-set entry for the task survives until {@link ActionResponse.Empty} is returned, so a
 * client disconnect issues a task cancellation and {@code isCancelled()} flips correctly. With the other modes a
 * disconnect cancels the query only when the client cannot resume the stream, see {@link RestEsqlStreamQueryAction}.
 */
public class EsqlStreamQueryAction extends ActionType<ActionResponse.Empty> {

    public static final EsqlStreamQueryAction INSTANCE = new EsqlStreamQueryAction();
    public static final String NAME = "indices:data/read/esql/stream";

    private EsqlStreamQueryAction() {
        super(NAME);
    }
}
