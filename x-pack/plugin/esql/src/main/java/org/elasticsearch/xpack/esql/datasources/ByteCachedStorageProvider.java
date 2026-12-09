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
import java.util.List;

/**
 * Opens objects that read through the {@link DatasetByteCache}. Listing and metadata go to the delegate unchanged.
 */
final class ByteCachedStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final DatasetByteCache cache;

    ByteCachedStorageProvider(StorageProvider delegate, DatasetByteCache cache) {
        this.delegate = delegate;
        this.cache = cache;
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return wrap(delegate.newObject(path));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return wrap(delegate.newObject(path, length));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return wrap(delegate.newObject(path, length, lastModified));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return wrap(delegate.newObject(path, length, lastModified, version));
    }

    private StorageObject wrap(StorageObject object) {
        return new ByteCachedStorageObject(object, this, cache);
    }

    /**
     * Opens the object async fills read through: the same path, length and version as {@code key}, so a fill's request is conditional
     * on the version in the key, and not closed with the reader that started the fill.
     */
    StorageObject openFillObject(StoragePath path, ByteCacheKey key) {
        return delegate.newObject(path, key.fileLength(), null, key.version());
    }

    @Override
    public List<String> supportedSchemes() {
        return delegate.supportedSchemes();
    }

    @Override
    public boolean supportsStableMetadata() {
        return delegate.supportsStableMetadata();
    }

    @Override
    public boolean listsInKeyOrder() {
        return delegate.listsInKeyOrder();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
