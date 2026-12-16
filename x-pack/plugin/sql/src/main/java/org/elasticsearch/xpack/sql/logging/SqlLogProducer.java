/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.sql.logging;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Map;
import java.util.Optional;

public class SqlLogProducer implements ActivityLogProducer<SqlCaptureContext> {

    @Override
    public Namespace namespace() {
        return Namespace.SQL;
    }

    @Override
    public Optional<ESLogMessage> produce(SqlCaptureContext context, ActionLoggingFields additionalFields, ToXContent.Params formatParams) {
        ESLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.QUERY_FIELD_INDICES, context.getIndices());
        context.getFilter(formatParams).ifPresent(filter -> msg.field(QueryLogging.QUERY_FIELD_FILTER, filter));
        var params = context.params();
        if (params.isEmpty() == false) {
            msg.field(QueryLogging.QUERY_FIELD_PARAMS, Map.of(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL, params));
        }
        var remotes = context.remoteClusterAliases();
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_COUNT, remotes.size());
            msg.field(QueryLogging.QUERY_FIELD_REMOTES, remotes);
            // We do not know statuses & shards for SQL
        }
        return Optional.of(
            msg.field(QueryLogging.QUERY_FIELD_QUERY, context.getQuery(formatParams))
                .field(QueryLogging.QUERY_FIELD_RESULT_COUNT, context.getResultCount())
        );
    }
}
