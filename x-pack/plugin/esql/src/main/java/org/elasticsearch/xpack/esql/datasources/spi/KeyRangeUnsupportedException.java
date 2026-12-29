/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.io.IOException;

/**
 * Typed signal raised at the storage-provider boundary when the remote store ignores or rejects
 * {@code startAfter} / {@code startOffset} in {@link StorageProvider#listObjectsRangePage}. Never
 * retried; callers fall back to serial pagination for that listing.
 */
public final class KeyRangeUnsupportedException extends IOException {

    public KeyRangeUnsupportedException(String message) {
        super(message);
    }

    public KeyRangeUnsupportedException(String message, Throwable cause) {
        super(message, cause);
    }
}
