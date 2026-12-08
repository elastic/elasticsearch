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
 * Checks every path a {@code file} provider is asked to open, list or stat against
 * {@code esql.external.local_allowed_paths} before the provider touches the disk.
 * <p>
 * The location a query names is checked at planning and again on the data node, but the files a node opens are
 * not that location: they are the objects listing and split discovery produced from it, carried to the data node
 * in the plan. Checking at the provider is the one place every one of them passes through, whichever caller built
 * the path. {@link StorageProviderRegistry} applies this to every {@code file} provider it hands out.
 */
final class LocalFileAccessStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final LocalFileAccess localFileAccess;

    LocalFileAccessStorageProvider(StorageProvider delegate, LocalFileAccess localFileAccess) {
        this.delegate = delegate;
        this.localFileAccess = localFileAccess;
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        localFileAccess.checkOpenedPath(path);
        return delegate.newObject(path);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        localFileAccess.checkOpenedPath(path);
        return delegate.newObject(path, length);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        localFileAccess.checkOpenedPath(path);
        return delegate.newObject(path, length, lastModified);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        localFileAccess.checkOpenedPath(path);
        return delegate.newObject(path, length, lastModified, version);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        localFileAccess.checkOpenedPath(prefix);
        return delegate.listObjects(prefix, recursive);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        localFileAccess.checkOpenedPath(prefix);
        return delegate.listObjects(prefix, namePrefix, recursive);
    }

    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        localFileAccess.checkOpenedPath(dir);
        return delegate.listObjectsPage(dir, namePrefix, recursive, token);
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        localFileAccess.checkOpenedPath(prefix);
        return delegate.listChildren(prefix, limit);
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        localFileAccess.checkOpenedPath(path);
        return delegate.exists(path);
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        localFileAccess.checkOpenedPath(path);
        return delegate.objectMetadata(path);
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
