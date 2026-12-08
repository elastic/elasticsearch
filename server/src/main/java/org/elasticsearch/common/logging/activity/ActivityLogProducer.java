/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_SHARDS;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_TIMED_OUT;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_TOOK;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_TOOK_MILLIS;
import static org.elasticsearch.common.logging.activity.QueryLogging.QUERY_FIELD_TYPE;

/**
 * Produces the query log message of one query language.
 * Each log producer receives a context and decides whether to log, and at which level. Then it extracts logging information
 * from the context and places it into the message. The producer defines which fields are included in the specific log message.
 *
 * @param <Context> Specific logger context
 */
public interface ActivityLogProducer<Context extends QueryCaptureContext> {

    String X_OPAQUE_ID_FIELD = "http.request.headers.x_opaque_id";
    String EVENT_OUTCOME_FIELD = "event.outcome";
    String EVENT_DURATION_FIELD = "event.duration";
    String EVENT_ACTION_FIELD = "event.action";
    String TRACE_ID_FIELD = "trace.id";
    String TASK_ID_FIELD = "elasticsearch.task.id";
    String PARENT_TASK_ID_FIELD = "elasticsearch.parent.task.id";
    String PARENT_NODE_ID_FIELD = "elasticsearch.parent.node.id";

    /**
     * The query language this producer logs. The fields only that language has go under its namespace, see {@link QueryLogMessage}.
     */
    QueryLogging.QueryLanguage language();

    /**
     * Produces the message, written through the {@link QueryLogMessage} {@link #produceCommon} starts, if the producer decides to log,
     * or nothing otherwise.
     */
    Optional<QueryLogMessage> produce(Context context, ActionLoggingFields additionalFields, ToXContent.Params formatParams);

    /**
     * Since we only have query logging for now, set it as the default logger name for convenience.
     */
    default String loggerName() {
        return QueryLogging.QUERY_LOGGER_NAME;
    }

    /**
     * Starts the message with the fields every query log message has, and returns it for the producer to add its own fields to.
     */
    default QueryLogMessage produceCommon(Context context, ActionLoggingFields additionalFields) {
        var fields = new ESLogMessage();
        var queryFields = new QueryLogMessage(fields, language());
        fields.withFields(additionalFields.logFields());
        fields.field(X_OPAQUE_ID_FIELD, context.getOpaqueId());
        fields.field(TRACE_ID_FIELD, context.getTraceId());
        long tookInNanos = context.getTookInNanos();
        fields.field(EVENT_DURATION_FIELD, tookInNanos);
        fields.field(EVENT_OUTCOME_FIELD, context.isSuccess() ? "success" : "failure");
        queryFields.field(QUERY_FIELD_TOOK, tookInNanos);
        queryFields.field(QUERY_FIELD_TOOK_MILLIS, TimeUnit.NANOSECONDS.toMillis(tookInNanos));
        queryFields.field(QUERY_FIELD_TYPE, context.getType());
        fields.field(EVENT_ACTION_FIELD, context.getAction());
        fields.field(TASK_ID_FIELD, context.getTaskId());
        context.getParentTaskId().ifPresent(taskId -> {
            fields.field(PARENT_TASK_ID_FIELD, taskId.getId());
            fields.field(PARENT_NODE_ID_FIELD, taskId.getNodeId());
        });
        if (context.isSuccess() == false) {
            fields.field("error.type", context.getErrorType());
            fields.field("error.message", context.getErrorMessage());
        }
        if (context.isTimedOut()) {
            queryFields.field(QUERY_FIELD_TIMED_OUT, true);
        }
        context.shardInfo().ifPresent(shardInfo -> {
            queryFields.field(QUERY_FIELD_SHARDS + "successful", shardInfo.successfulShards());
            if (shardInfo.skippedShards() != null && shardInfo.skippedShards() > 0) {
                queryFields.field(QUERY_FIELD_SHARDS + "skipped", shardInfo.skippedShards());
            }
            if (shardInfo.failedShards() != null && shardInfo.failedShards() > 0) {
                queryFields.field(QUERY_FIELD_SHARDS + "failed", shardInfo.failedShards());
            }
        });
        return queryFields;
    }
}
