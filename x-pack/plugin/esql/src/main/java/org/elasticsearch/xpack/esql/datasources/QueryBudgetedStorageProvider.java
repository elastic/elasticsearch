/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;

/**
 * Decorates a {@link StorageProvider} with per-query concurrency budget enforcement. Each
 * {@link StorageObject} created by this provider is wrapped with a {@link QueryBudgetedStorageObject}
 * that acquires from the query's {@link QueryConcurrencyBudget} before each I/O operation.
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

    /**
     * Wraps {@code provider} with per-query concurrency budget enforcement, pushing the wrapper
     * beneath {@link CachingStorageProvider} (and through pooled/deferred leases while preserving
     * lazy borrow and lease return) so cache hits consume no query permit and every miss GET
     * fanned out by the cache acquires its own permit independently.
     */
    static StorageProvider wrap(StorageProvider provider, QueryConcurrencyBudget budget) {
        return StorageProviderCache.wrapLeased(provider, inner -> wrapDirect(inner, budget));
    }

    private static StorageProvider wrapDirect(StorageProvider provider, QueryConcurrencyBudget budget) {
        if (provider instanceof FileSourceFactory.DeferredPoolLease deferred) {
            return deferred.wrappingDelegate(inner -> wrap(inner, budget));
        }
        if (provider instanceof CachingStorageProvider caching) {
            return caching.wrappingDelegate(inner -> wrapDirect(inner, budget));
        }
        return new QueryBudgetedStorageProvider(provider, budget);
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return new QueryBudgetedStorageObject(delegate.newObject(path), budget);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return new QueryBudgetedStorageObject(delegate.newObject(path, length), budget);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return new QueryBudgetedStorageObject(delegate.newObject(path, length, lastModified), budget);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return new QueryBudgetedStorageObject(delegate.newObject(path, length, lastModified, version), budget);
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
