/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * Decorates a remote {@link StorageProvider} so versioned range reads served via
 * {@link StorageObject#readBytesAsync} / {@link StorageObject#startReadBytesAsync} consult
 * {@link DiskSlabByteCache}. Installed outside retry and concurrency-limiting decorators so
 * SSD cache hits bypass permits and retries.
 */
public final class CachingStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final DiskSlabByteCache cache;
    @Nullable
    private final ThreadContext threadContext;

    public CachingStorageProvider(StorageProvider delegate, DiskSlabByteCache cache) {
        this(delegate, cache, null);
    }

    public CachingStorageProvider(StorageProvider delegate, DiskSlabByteCache cache, @Nullable ThreadContext threadContext) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.cache = Objects.requireNonNull(cache, "cache must not be null");
        this.threadContext = threadContext;
    }

    /** Returns a copy wrapping {@code wrapper.apply(delegate)} so inner decorators stay below this cache layer. */
    public CachingStorageProvider wrappingDelegate(UnaryOperator<StorageProvider> wrapper) {
        return new CachingStorageProvider(wrapper.apply(delegate), cache, threadContext);
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return new CachingStorageObject(delegate.newObject(path), cache, threadContext);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return new CachingStorageObject(delegate.newObject(path, length), cache, threadContext);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return new CachingStorageObject(delegate.newObject(path, length, lastModified), cache, threadContext);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
        return new CachingStorageObject(delegate.newObject(path, length, lastModified, version), cache, threadContext);
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
