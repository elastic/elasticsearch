/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.xpack.core.esql.EsqlStreamActionNames;

/**
 * Cancels a stream query while retaining its stored pages. Acknowledgement means the stored stream has a terminal status,
 * which may predate this request.
 */
public final class EsqlStreamCancelAction extends ActionType<AcknowledgedResponse> {

    public static final EsqlStreamCancelAction INSTANCE = new EsqlStreamCancelAction();

    public static final String NAME = EsqlStreamActionNames.ESQL_STREAM_CANCEL_ACTION_NAME;

    private EsqlStreamCancelAction() {
        super(NAME);
    }
}
