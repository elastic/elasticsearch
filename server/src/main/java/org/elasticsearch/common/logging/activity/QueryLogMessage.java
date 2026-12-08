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
import org.elasticsearch.common.logging.activity.ActivityLogProducer.Namespace;
import org.elasticsearch.common.logging.activity.ActivityLogProducer.RootField;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

/**
 * The query log fields one {@link ActivityLogProducer} writes into its message. A field named by a plain string goes under the
 * producer's {@link Namespace}; a field at the root needs a {@link RootField}. No method takes a full field name, so a producer cannot
 * put a field at the root, or under another producer's namespace, by spelling its name.
 */
public final class QueryLogMessage {
    private final ESLogMessage message;
    private final Namespace namespace;

    QueryLogMessage(ESLogMessage message, Namespace namespace) {
        this.message = message;
        this.namespace = namespace;
    }

    /**
     * Writes a field under this producer's namespace, unless {@code value} is null.
     */
    public QueryLogMessage field(String name, Object value) {
        message.field(namespace.fieldName(name), value);
        return this;
    }

    /**
     * Writes a field at the root of the query log, unless {@code value} is null.
     */
    public QueryLogMessage field(RootField field, Object value) {
        message.field(field.name(), value);
        return this;
    }

    /**
     * Writes a field under this producer's namespace, and also at the root name it had before it moved there. Readers still query the
     * root name, because a release wrote it there, so it is written for as long as it is mapped. The callers of this method are the
     * complete list of such fields.
     */
    public QueryLogMessage field(String name, RootField shippedRootName, Object value) {
        field(name, value);
        field(shippedRootName, value);
        return this;
    }

    /**
     * Writes the resources the query used, the same way for every query language.
     */
    public QueryLogMessage searchLoad(SearchLoadMetrics searchLoad) {
        field(QueryLogging.RESOURCES.sub("load_ns"), searchLoad.loadNanos());
        field(QueryLogging.RESOURCES.sub("cpu_ns"), searchLoad.cpuNanos());
        field(QueryLogging.RESOURCES.sub("wait_ns"), searchLoad.waitingNanos());
        return this;
    }

    /**
     * The message written so far, for the query logger to write out and for tests to read.
     */
    public ESLogMessage message() {
        return message;
    }
}
