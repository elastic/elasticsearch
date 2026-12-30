/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.async.AsyncSearchSecurity;
import org.elasticsearch.xpack.core.security.SecurityContext;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;

/**
 * Checks that the current user may read, cancel or delete a stream, the counterpart of {@code AsyncSearchSecurity}.
 * <p>
 * The rule is the one async results use: the stored security headers of the creator are compared with the current authentication through
 * {@link AsyncSearchSecurity#currentUserHasAccessToTaskWithHeaders}. The {@code cancel_task} lookup is the one of
 * {@link AsyncSearchSecurity}.
 * <p>
 * It does not read anything: the caller reads the stream metadata, however it does that, and passes it to
 * {@link #getStreamAndCheckAuthentication} or {@link #getStreamForDeleteAndCheckAuthentication}.
 */
public class StreamSearchSecurity {

    private final AsyncSearchSecurity asyncSecurity;

    /**
     * @param client used to ask whether the current user has a cluster privilege, see {@link #currentUserHasCancelTaskPrivilege}
     */
    public StreamSearchSecurity(SecurityContext securityContext, Client client) {
        this.asyncSecurity = new AsyncSearchSecurity(
            EsqlStreamResultsIndexDescriptor.INDEX,
            Objects.requireNonNull(securityContext),
            Objects.requireNonNull(client),
            ESQL_ORIGIN
        );
    }

    /**
     * Whether the current user may access a stream that was created with these security headers. Empty headers mean the stream was created
     * with security off, and every caller may access it. A caller that is not authenticated may access no stream that has an owner.
     *
     * @throws IOException if the stored authentication cannot be read
     */
    public boolean currentUserHasAccessToStreamWithHeaders(Map<String, String> headers) throws IOException {
        return asyncSecurity.currentUserHasAccessToTaskWithHeaders(headers);
    }

    /**
     * The {@code cancel_task} cluster privilege overrides ownership for cancellation and deletion, never for GET. An unauthenticated
     * request or a failed lookup counts as "no privilege".
     */
    public void currentUserHasCancelTaskPrivilege(Consumer<Boolean> consumer) {
        asyncSecurity.currentUserHasCancelTaskPrivilege(consumer);
    }

    /**
     * Returns {@code metadata} when it exists, has not expired and was created by a user the current user may access. Otherwise throws a
     * {@link ResourceNotFoundException} with the same message in every case, so a caller cannot tell an unknown stream from a stream that
     * belongs to someone else.
     * <p>
     * The headers compared are the ones {@code POST /_query/stream} stores with the stream: the security headers of the request that
     * started the query. Empty headers mean "created with security off" and let every caller access the stream, as they do for an async
     * result. A stream without an expiration does not expire.
     */
    public StreamMetadata getStreamAndCheckAuthentication(String id, @Nullable StreamMetadata metadata, long nowMillis) throws IOException {
        if (metadata == null || (metadata.expiration() != null && metadata.expiration().toEpochMilli() < nowMillis)) {
            throw new ResourceNotFoundException(id);
        }
        return checkOwner(id, metadata);
    }

    /**
     * Ownership check shared by cancellation and deletion. Unlike {@link #getStreamAndCheckAuthentication}, it only decides who may ask.
     * The caller must still check expiry before acknowledging a stored result without a live task.
     */
    public StreamMetadata getStreamForDeleteAndCheckAuthentication(String id, @Nullable StreamMetadata metadata) throws IOException {
        return checkOwner(id, metadata);
    }

    private StreamMetadata checkOwner(String id, @Nullable StreamMetadata metadata) throws IOException {
        if (metadata == null || currentUserHasAccessToStreamWithHeaders(metadata.headers()) == false) {
            throw new ResourceNotFoundException(id);
        }
        return metadata;
    }
}
