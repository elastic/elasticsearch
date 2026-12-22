/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import java.io.Closeable;
import java.util.Iterator;

/**
 * Iterator over objects in a directory. Must be closed to release resources.
 * Supports lazy loading for large directories.
 */
public interface StorageIterator extends Iterator<StorageEntry>, Closeable {

    /**
     * Returns {@code true} if the next {@link #hasNext()} call may issue a lazy storage request
     * (for example, fetching the next listing page) rather than reading from an already-fetched page.
     * Non-paged or eagerly materialized iterators return {@code false}.
     */
    default boolean hasPendingLazyRequest() {
        return false;
    }
}
