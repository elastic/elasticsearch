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

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Produces the query log message of one query language.
 * Each log producer receives a context and decides whether to log, and at which level. Then it extracts logging information
 * from the context and places it into the message. The producer defines which fields are included in the specific log message.
 * <p>
 * A producer owns one {@link Namespace} under {@code elasticsearch.querylog}, given to its constructor, and a field it writes by name
 * goes there. The root of the query log is reached only through a {@link RootField}, declared with {@link Namespace#ROOT}, so a field
 * at the root is always a visible decision rather than a misplaced name.
 *
 * @param <Context> Specific logger context
 */
public abstract class ActivityLogProducer<Context extends QueryCaptureContext> {

    public static final String X_OPAQUE_ID_FIELD = "http.request.headers.x_opaque_id";
    public static final String EVENT_OUTCOME_FIELD = "event.outcome";
    public static final String EVENT_DURATION_FIELD = "event.duration";
    public static final String EVENT_ACTION_FIELD = "event.action";
    public static final String TRACE_ID_FIELD = "trace.id";
    public static final String TASK_ID_FIELD = "elasticsearch.task.id";
    public static final String PARENT_TASK_ID_FIELD = "elasticsearch.parent.task.id";
    public static final String PARENT_NODE_ID_FIELD = "elasticsearch.parent.node.id";

    /**
     * The namespaces under {@code elasticsearch.querylog} that a producer can own, one per query language. A new query language adds a
     * value here, and its object in the query log template, before it logs its first field.
     */
    public enum Namespace {
        DSL("dsl"),
        ESQL("esql"),
        EQL("eql"),
        SQL("sql");

        /**
         * The root of the query log, for the fields every query language means the same thing by. It is not a value of this enum, so no
         * producer can own it: a field goes there only through a {@link RootField} declared with {@code Namespace.ROOT.field}.
         */
        public static final Root ROOT = new Root();

        private final String key;
        private final String prefix;

        Namespace(String key) {
            this.key = key;
            this.prefix = QueryLogging.ES_QUERY_FIELDS_PREFIX + key + ".";
        }

        /**
         * The name of this namespace under {@code elasticsearch.querylog}, such as {@code esql}.
         */
        public String key() {
            return key;
        }

        /**
         * The full name of a field under this namespace, for code that reads the query log.
         */
        public String fieldName(String name) {
            return prefix + name;
        }
    }

    /**
     * The root of the query log, see {@link Namespace#ROOT}.
     */
    public static final class Root {
        private Root() {}

        /**
         * Declares a field at the root of the query log. A new root field changes the schema every query language shares, so it needs
         * the query log schema owners' review.
         */
        public RootField field(String name) {
            return new RootField(QueryLogging.ES_QUERY_FIELDS_PREFIX + name);
        }
    }

    /**
     * A field at the root of the query log. Only {@link Root#field} creates one.
     */
    public static final class RootField {
        private final String name;

        private RootField(String name) {
            this.name = name;
        }

        /**
         * The full name of the field.
         */
        public String name() {
            return name;
        }

        /**
         * A field under this one, such as {@code shards.failed}.
         */
        public RootField sub(String child) {
            return new RootField(name + "." + child);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    private final Namespace namespace;

    protected ActivityLogProducer(Namespace namespace) {
        this.namespace = Objects.requireNonNull(namespace);
    }

    /**
     * Produces the message, written through the {@link QueryLogMessage} {@link #produceCommon} starts, if the producer decides to log,
     * or nothing otherwise.
     */
    public abstract Optional<QueryLogMessage> produce(
        Context context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    );

    /**
     * Since we only have query logging for now, set it as the default logger name for convenience.
     */
    public String loggerName() {
        return QueryLogging.QUERY_LOGGER_NAME;
    }

    /**
     * Starts the message with the fields every query log message has, and returns it for the producer to add its own fields to.
     */
    protected final QueryLogMessage produceCommon(Context context, ActionLoggingFields additionalFields) {
        var fields = new ESLogMessage();
        var queryFields = new QueryLogMessage(fields, namespace);
        fields.withFields(additionalFields.logFields());
        fields.field(X_OPAQUE_ID_FIELD, context.getOpaqueId());
        fields.field(TRACE_ID_FIELD, context.getTraceId());
        long tookInNanos = context.getTookInNanos();
        fields.field(EVENT_DURATION_FIELD, tookInNanos);
        fields.field(EVENT_OUTCOME_FIELD, context.isSuccess() ? "success" : "failure");
        queryFields.field(QueryLogging.TOOK, tookInNanos);
        queryFields.field(QueryLogging.TOOK_MILLIS, TimeUnit.NANOSECONDS.toMillis(tookInNanos));
        queryFields.field(QueryLogging.TYPE, context.getType());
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
            queryFields.field(QueryLogging.TIMED_OUT, true);
        }
        context.shardInfo().ifPresent(shardInfo -> {
            queryFields.field(QueryLogging.SHARDS.sub("successful"), shardInfo.successfulShards());
            if (shardInfo.skippedShards() != null && shardInfo.skippedShards() > 0) {
                queryFields.field(QueryLogging.SHARDS.sub("skipped"), shardInfo.skippedShards());
            }
            if (shardInfo.failedShards() != null && shardInfo.failedShards() > 0) {
                queryFields.field(QueryLogging.SHARDS.sub("failed"), shardInfo.failedShards());
            }
        });
        return queryFields;
    }
}
