/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;

/**
 * Decorates a {@link StorageProvider} with per-query concurrency budget enforcement. Each
 * {@link StorageObject} created by this provider is wrapped with a {@link QueryBudgetedStorageObject}
 * that acquires from the query's {@link QueryConcurrencyBudget} before each I/O operation. When the node's byte cache wraps the
 * object, the budget goes under the cache ({@link ByteCachedStorageObject#belowCache}), so a cache hit takes no permit.
 * <p>
 * Implements {@link java.io.Closeable} to release the query's budget when the query completes.
 * Closing this provider closes the underlying budget, which deregisters from the
 * {@link ConcurrencyBudgetAllocator} and triggers rebalancing of remaining active queries.
 */
class QueryBudgetedStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final QueryConcurrencyBudget budget;

    QueryBudgetedStorageProvider(StorageProvider delegate, QueryConcurrencyBudget budget) {
        this.delegate = delegate;
        this.budget = budget;
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return budgeted(delegate.newObject(path));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return budgeted(delegate.newObject(path, length));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return budgeted(delegate.newObject(path, length, lastModified));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return budgeted(delegate.newObject(path, length, lastModified, version));
    }

    private StorageObject budgeted(StorageObject object) {
        return ByteCachedStorageObject.belowCache(object, o -> new QueryBudgetedStorageObject(o, budget));
    }

    /**
     * Closes the per-query budget only; the delegate provider is pooled (or registry-owned)
     * and is returned via a sibling {@code onClose} on the operator factory, not here.
     */
    @Override
    public void close() throws IOException {
        budget.close();
    }
}
