/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.security.SecurityContext;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Checks that the current user may read a stream, the counterpart of {@code AsyncSearchSecurity}.
 * <p>
 * The rule is the one async results use: the stored security headers of the creator are compared with the current authentication through
 * {@link SecurityContext#canIAccessResourcesCreatedWithHeaders}. {@code AsyncSearchSecurity} itself is not reused because its constructor
 * needs an index name, a client and an origin that stream reads do not have.
 * <p>
 * It does not read anything: the caller reads the stream metadata, however it does that, and passes it to
 * {@link #getStreamAndCheckAuthentication}.
 */
public class StreamSearchSecurity {

    private final SecurityContext securityContext;

    public StreamSearchSecurity(SecurityContext securityContext) {
        this.securityContext = Objects.requireNonNull(securityContext);
    }

    /**
     * Whether the current user may read a stream that was created with these security headers. Empty headers mean the stream was created
     * with security off, and every caller may read it. A caller that is not authenticated may read no stream that has an owner.
     */
    public boolean currentUserHasAccessToStreamWithHeaders(Map<String, String> headers) throws IOException {
        return securityContext.canIAccessResourcesCreatedWithHeaders(headers);
    }

    /**
     * Returns {@code metadata} when it exists, has not expired and was created by a user the current user may access. Otherwise throws a
     * {@link ResourceNotFoundException} with the same message in every case, so a caller cannot tell an unknown stream from a stream that
     * belongs to someone else.
     * <p>
     * The headers compared are the ones {@code POST /_query/stream} stores with the stream: the security headers of the request that
     * started the query. Empty headers mean "created with security off" and let every caller read the stream, as they do for an async
     * result. A stream without an expiration does not expire.
     */
    public StreamMetadata getStreamAndCheckAuthentication(String id, @Nullable StreamMetadata metadata, long nowMillis) throws IOException {
        if (metadata == null
            || (metadata.expiration() != null && metadata.expiration().toEpochMilli() < nowMillis)
            || currentUserHasAccessToStreamWithHeaders(metadata.headers()) == false) {
            throw new ResourceNotFoundException(id);
        }
        return metadata;
    }
}
