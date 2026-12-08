/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;

/**
 * Sends every path a {@code file} provider is asked to open, list or stat through
 * {@link LocalFileAccess#ensureAccessible}, and hands the provider the path that was checked. A path-taking method of
 * {@link StorageProvider} that is not overridden here would reach the disk unchecked;
 * {@code AllowlistEnforcingStorageProviderTests} fails if one is added without an override.
 */
final class AllowlistEnforcingStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final LocalFileAccess localFileAccess;

    AllowlistEnforcingStorageProvider(StorageProvider delegate, LocalFileAccess localFileAccess) {
        this.delegate = delegate;
        this.localFileAccess = localFileAccess;
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return delegate.newObject(localFileAccess.ensureAccessible(path));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return delegate.newObject(localFileAccess.ensureAccessible(path), length);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return delegate.newObject(localFileAccess.ensureAccessible(path), length, lastModified);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return delegate.newObject(localFileAccess.ensureAccessible(path), length, lastModified, version);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return delegate.listObjects(localFileAccess.ensureAccessible(prefix), recursive);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        return delegate.listObjects(localFileAccess.ensureAccessible(prefix), namePrefix, recursive);
    }

    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        return delegate.listObjectsPage(localFileAccess.ensureAccessible(dir), namePrefix, recursive, token);
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        return delegate.listChildren(localFileAccess.ensureAccessible(prefix), limit);
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return delegate.exists(localFileAccess.ensureAccessible(path));
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        return delegate.objectMetadata(localFileAccess.ensureAccessible(path));
    }

    /** Owns nothing beyond the delegate, which the registry handed it to own. */
    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public String toString() {
        return "LocalFileAccess[" + delegate + "]";
    }
}
