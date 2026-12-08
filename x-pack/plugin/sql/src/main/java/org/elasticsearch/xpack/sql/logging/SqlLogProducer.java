/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.sql.logging;

import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogMessage;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Map;
import java.util.Optional;

public class SqlLogProducer extends ActivityLogProducer<SqlCaptureContext> {

    public SqlLogProducer() {
        super(Namespace.SQL);
    }

    @Override
    public Optional<QueryLogMessage> produce(
        SqlCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        QueryLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.INDICES, context.getIndices());
        context.getFilter(formatParams).ifPresent(filter -> msg.field(QueryLogging.FILTER, filter));
        var params = context.params();
        if (params.isEmpty() == false) {
            msg.field(QueryLogging.PARAMS, Map.of(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL, params));
        }
        var remotes = context.remoteClusterAliases();
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.REMOTE_COUNT, remotes.size());
            msg.field(QueryLogging.REMOTES, remotes);
            // We do not know statuses & shards for SQL
        }
        msg.field(QueryLogging.QUERY, context.getQuery(formatParams)).field(QueryLogging.RESULT_COUNT, context.getResultCount());
        return Optional.of(msg);
    }
}
