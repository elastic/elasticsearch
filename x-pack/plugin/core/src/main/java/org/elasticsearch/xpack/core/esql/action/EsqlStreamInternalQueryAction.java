/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.esql.action;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;

/**
 * Runs an ES|QL query as a stream on the local node.
 * <ul>
 *   <li>If the query fails before the stream starts, for example at parsing, validation or the security check, only
 *       the {@code ActionListener} gets the failure. {@link EsqlStreamInternalQueryRequest#streamListener()} gets no call.</li>
 *   <li>Otherwise {@link EsqlStreamInternalQueryRequest#streamListener()} gets the header, the pages and the end of the stream.
 *       The {@code ActionListener} completes after the stream ends: after {@link EsqlStreamResponseListener#onComplete},
 *       {@link EsqlStreamResponseListener#onFailure} or {@link EsqlStreamResponseListener.Stream#cancel()}.
 *       The query releases its resources only then.
 *       After {@link EsqlStreamResponseListener.Stream#cancel()}, the task of this action is not marked as cancelled.
 *       It ends when the stream ends.</li>
 * </ul>
 */
public class EsqlStreamInternalQueryAction extends ActionType<ActionResponse.Empty> {

    public static final EsqlStreamInternalQueryAction INSTANCE = new EsqlStreamInternalQueryAction();
    public static final String NAME = "indices:data/read/esql/stream/internal_query";

    private EsqlStreamInternalQueryAction() {
        super(NAME);
    }
}
