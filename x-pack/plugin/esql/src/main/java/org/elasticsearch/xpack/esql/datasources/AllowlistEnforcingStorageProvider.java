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
 * {@link LocalFileAccess#ensureAccessible}, and hands the provider the path that was checked. When that differs from the
 * path a listing was asked for, each listed path is given back under the directory as the caller wrote it: glob expansion
 * matches listed paths against its own prefix, and opening one of them is checked again. A path-taking method of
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
        StoragePath checked = localFileAccess.ensureAccessible(prefix);
        return asWritten(delegate.listObjects(checked, recursive), prefix, checked);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        StoragePath checked = localFileAccess.ensureAccessible(prefix);
        return asWritten(delegate.listObjects(checked, namePrefix, recursive), prefix, checked);
    }

    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        StoragePath checked = localFileAccess.ensureAccessible(dir);
        ListingPage page = delegate.listObjectsPage(checked, namePrefix, recursive, token);
        if (page == null || checked == dir) {
            return page;
        }
        return new ListingPage(page.entries().stream().map(e -> asWritten(e, dir, checked)).toList(), page.nextToken());
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        StoragePath checked = localFileAccess.ensureAccessible(prefix);
        StorageChildren children = delegate.listChildren(checked, limit);
        if (children == null || checked == prefix) {
            return children;
        }
        return new StorageChildren(
            children.files().stream().map(e -> asWritten(e, prefix, checked)).toList(),
            children.directories().stream().map(d -> asWritten(d, prefix, checked)).toList()
        );
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return delegate.exists(localFileAccess.ensureAccessible(path));
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        StoragePath checked = localFileAccess.ensureAccessible(path);
        StorageEntry entry = delegate.objectMetadata(checked);
        if (entry == null || checked == path) {
            return entry;
        }
        // The caller names the object by the path it asked for, as it does for an object it listed.
        return new StorageEntry(path, entry.length(), entry.lastModified(), entry.version());
    }

    private static StorageIterator asWritten(StorageIterator listed, StoragePath written, StoragePath checked) {
        if (listed == null || checked == written) {
            return listed;
        }
        return new StorageIterator() {
            @Override
            public boolean hasNext() {
                return listed.hasNext();
            }

            @Override
            public StorageEntry next() {
                return asWritten(listed.next(), written, checked);
            }

            @Override
            public void close() throws IOException {
                listed.close();
            }
        };
    }

    private static StorageEntry asWritten(StorageEntry entry, StoragePath written, StoragePath checked) {
        return new StorageEntry(asWritten(entry.path(), written, checked), entry.length(), entry.lastModified(), entry.version());
    }

    /** {@code listed}, found under {@code checked}, spelled under {@code written} instead. */
    static StoragePath asWritten(StoragePath listed, StoragePath written, StoragePath checked) {
        String from = withTrailingSlash(checked.toString());
        String path = listed.toString();
        return path.startsWith(from) ? StoragePath.of(withTrailingSlash(written.toString()) + path.substring(from.length())) : listed;
    }

    private static String withTrailingSlash(String path) {
        return path.endsWith("/") || path.endsWith("\\") ? path : path + "/";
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
