/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchTimeoutException;

/**
 * How a query that ran past its timeout fails. It is a distinct type, rather than the
 * {@link org.elasticsearch.tasks.TaskCancelledException} that the timeout causes, so that a timeout is reported as one,
 * with the {@code 429} status of the other timeouts of Elasticsearch, and not counted as a query that a client cancelled.
 * <p>
 * It is not registered for transport: where it has to cross the wire, as it does when an async query stores its failure, it is sent as a
 * {@link org.elasticsearch.common.io.stream.NotSerializableExceptionWrapper}, which keeps its status and its message.
 */
public class EsqlQueryTimeoutException extends ElasticsearchTimeoutException {
    public EsqlQueryTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
