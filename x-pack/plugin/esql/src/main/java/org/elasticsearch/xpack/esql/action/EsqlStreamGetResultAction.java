/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.xpack.core.esql.EsqlStreamActionNames;

/**
 * Reads the stored result of an ES|QL stream, the counterpart of {@code EsqlAsyncGetResultAction}.
 * <p>
 * Like {@link EsqlStreamQueryAction}, the response type is {@link ActionResponse.Empty}: the pages are not returned by the action, they
 * are published to the {@link org.elasticsearch.compute.operator.PageStreamPublisher} that the request's result stream listener
 * receives. The action completes when everything is published, as that of {@link EsqlStreamQueryAction} does when the query has
 * produced everything; it does not wait for the client to read it.
 */
public class EsqlStreamGetResultAction extends ActionType<ActionResponse.Empty> {

    public static final EsqlStreamGetResultAction INSTANCE = new EsqlStreamGetResultAction();

    public static final String NAME = EsqlStreamActionNames.ESQL_STREAM_GET_RESULT_ACTION_NAME;

    private EsqlStreamGetResultAction() {
        super(NAME);
    }
}
