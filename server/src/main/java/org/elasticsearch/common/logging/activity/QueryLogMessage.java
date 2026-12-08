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
import org.elasticsearch.common.logging.activity.QueryLogging.QueryLanguage;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

/**
 * The query log fields one {@link ActivityLogProducer} writes into its message. A producer logs one query language, so the fields it
 * writes are either shared by every language, at the root and declared in {@link QueryLogging#SHARED_FIELDS}, or its language's own,
 * under that language's namespace. Any other name trips an assertion, so a producer that puts a field at the root without declaring it,
 * or under another language's namespace, fails every test that reaches that write.
 */
public final class QueryLogMessage {
    private final ESLogMessage message;
    private final QueryLanguage language;

    /**
     * A producer gets its message from {@link ActivityLogProducer#produceCommon}, already scoped to its language; this is for tests.
     */
    public QueryLogMessage(ESLogMessage message, QueryLanguage language) {
        this.message = message;
        this.language = language;
    }

    /**
     * Writes a field, unless {@code value} is null.
     *
     * @param name a {@link QueryLogging#SHARED_FIELDS shared field}, or a field this producer's language owns, named with
     *             {@link QueryLanguage#field}
     */
    public QueryLogMessage field(String name, Object value) {
        assert QueryLogging.isSharedField(name) || language.owns(name)
            : "["
                + name
                + "] is neither a shared query log field nor under the ["
                + language.namespace()
                + "] namespace this producer logs. A field for something only "
                + language
                + " has is named with QueryLanguage."
                + language
                + ".field. A field that means the same thing for every query language is declared in QueryLogging.SHARED_FIELDS, with the"
                + " query log schema owners' review.";
        message.field(name, value);
        return this;
    }

    /**
     * Writes the resources the query used, the same way for every query language.
     */
    public QueryLogMessage searchLoad(SearchLoadMetrics searchLoad) {
        field(QueryLogging.QUERY_FIELD_RESOURCES_LOAD, searchLoad.loadNanos());
        field(QueryLogging.QUERY_FIELD_RESOURCES_CPU, searchLoad.cpuNanos());
        field(QueryLogging.QUERY_FIELD_RESOURCES_WAIT, searchLoad.waitingNanos());
        return this;
    }

    /**
     * The message written so far, for the query logger to write out. Writing a query log field on it directly skips the check
     * {@link #field} makes.
     */
    public ESLogMessage message() {
        return message;
    }
}
