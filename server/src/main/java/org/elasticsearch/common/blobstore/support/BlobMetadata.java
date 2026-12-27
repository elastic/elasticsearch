/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.blobstore.support;

import org.elasticsearch.core.Nullable;

import java.time.Instant;

/**
 * Blob name and size, plus the last-modified time and version when the store reports them in its listing.
 *
 * @param name name of the blob
 * @param length byte size of the blob
 * @param lastModified when the blob was last written, or {@code null} if the store did not report it
 * @param version an opaque token that changes whenever the blob's content changes (an ETag, a generation),
 *                or {@code null} if the store did not report one
 */
public record BlobMetadata(String name, long length, @Nullable Instant lastModified, @Nullable String version) {

    public BlobMetadata(String name, long length) {
        this(name, length, null, null);
    }
}
