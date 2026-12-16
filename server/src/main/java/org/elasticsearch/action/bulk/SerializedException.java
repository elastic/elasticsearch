/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchWrapperException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Stands in for the cause of a bulk item failure, which it holds serialized as written by
 * {@link ElasticsearchException#writeExceptionWithoutStackTrace}.
 * <p>
 * A failure is retained for as long as it takes to write the response to the client. Its cause is most of what it takes on the heap,
 * and takes much less space serialized, without its stack trace, which is never rendered for an item failure anyway. This is an
 * {@link ElasticsearchWrapperException}, so it renders as the cause it holds, see {@link ElasticsearchException#generateThrowableXContent}.
 * Each call to {@link #getCause()} reads a new instance of that cause, which has no stack trace.
 * <p>
 * This is only meant to be rendered: it is not registered for transport serialization, and it does not carry the
 * {@link org.elasticsearch.rest.RestStatus} of the cause, which the failure that holds it must be given explicitly.
 */
final class SerializedException extends Exception implements ElasticsearchWrapperException {

    private final BytesReference serializedCause;

    SerializedException(BytesReference serializedCause) {
        // no message, no cause of its own, no suppressed exceptions and no stack trace, to keep this small
        super(null, null, false, false);
        this.serializedCause = serializedCause;
    }

    @Override
    public Exception getCause() {
        try (StreamInput in = serializedCause.streamInput()) {
            return in.readException();
        } catch (IOException e) {
            assert false : e;
            throw new UncheckedIOException("failed to read the serialized cause of a bulk item failure", e);
        }
    }

    @Override
    public String getMessage() {
        return getCause().getMessage();
    }

    /**
     * The string representation of the cause, as {@link BulkItemResponse.Failure#getMessage()} is that of its cause.
     */
    @Override
    public String toString() {
        return getCause().toString();
    }
}
