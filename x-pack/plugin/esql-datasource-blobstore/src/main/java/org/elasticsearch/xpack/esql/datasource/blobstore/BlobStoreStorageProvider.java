/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasource.blobstore.StoreAdapter.BlobLocation;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfiguration;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A {@link StorageProvider} written only against the server's {@code BlobStore}/{@code BlobContainer}. One instance
 * serves one data-source configuration across any number of stores (buckets); the stores themselves are owned by
 * the node-wide {@link BlobStoreRegistry} (reached through {@code storeOpener}) and are never closed here.
 *
 * <p>Listing is one level per request, as {@code BlobContainer} offers it, so a recursive listing walks the
 * directory tree. Paged listing is left unsupported ({@code listObjectsPage} returns {@code null}), which makes
 * ES|QL fall back to eager listing, and {@link #listsInKeyOrder()} stays {@code false} because the store returns
 * unordered maps.
 *
 * <p>A {@code BlobPath} cannot hold an empty segment, so a key with one ({@code a//b}, or a leading one) would
 * silently address a different object; such keys are refused rather than read.
 *
 * <p>Every store reads with the node's own identity (see {@link StoreAdapter}), so every use of a store checks
 * {@code nodeIdentityAllowed}, the operator's managed-identity setting, at the time of the call.
 */
final class BlobStoreStorageProvider<C extends DataSourceConfiguration> implements StorageProvider {

    private final StoreAdapter<C> adapter;
    private final C config;
    private final Function<RepositoryMetadata, BlobStore> storeOpener;
    private final Settings nodeSettings;
    private final BooleanSupplier nodeIdentityAllowed;
    private final StorageIdentity identity;
    private final Map<String, BlobStore> stores = new ConcurrentHashMap<>();

    BlobStoreStorageProvider(
        StoreAdapter<C> adapter,
        C config,
        Function<RepositoryMetadata, BlobStore> storeOpener,
        Settings nodeSettings,
        BooleanSupplier nodeIdentityAllowed
    ) {
        this.adapter = adapter;
        this.config = config;
        this.storeOpener = storeOpener;
        this.nodeSettings = nodeSettings;
        this.nodeIdentityAllowed = nodeIdentityAllowed;
        this.identity = adapter.identity(config);
    }

    private BlobStore store(String storeKey) {
        if (nodeIdentityAllowed.getAsBoolean() == false) {
            throw new IllegalArgumentException(
                "data source type ["
                    + adapter.type()
                    + "] reads with the node's own credentials, which requires the ["
                    + ExternalSourceSettings.MANAGED_IDENTITY_ENABLED.getKey()
                    + "] cluster setting to be enabled"
            );
        }
        BlobStore store = stores.get(storeKey);
        if (store == null) {
            // Not computeIfAbsent: opening may wait on another thread, which must not happen inside the map's bin lock.
            // Two racing opens resolve to one store in the registry.
            store = storeOpener.apply(adapter.repositoryMetadata(config, storeKey, nodeSettings));
            stores.putIfAbsent(storeKey, store);
        }
        return store;
    }

    private BlobLocation locate(StoragePath path) {
        BlobLocation location = adapter.locate(path);
        if (location.key().startsWith(StoragePath.PATH_SEPARATOR) || location.key().contains("//")) {
            throw new IllegalArgumentException("path [" + path + "] has an empty segment, which a blob store cannot address");
        }
        return location;
    }

    private void checkScheme(StoragePath path) {
        if (adapter.schemes().contains(path.scheme()) == false) {
            throw new IllegalArgumentException("scheme [" + path.scheme() + "] is not served by data source type [" + adapter.type() + "]");
        }
    }

    // ---- objects ----

    @Override
    public StorageObject newObject(StoragePath path) {
        return newObject(path, StorageObject.READ_TO_END, null, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return newObject(path, length, null, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return newObject(path, length, lastModified, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
        checkScheme(path);
        BlobLocation location = locate(path);
        // The container is resolved on first use, inside the object's own failure handling, so opening the store
        // fails the read rather than the call that names the object.
        Supplier<BlobContainer> container = () -> store(location.storeKey()).blobContainer(location.container());
        return new BlobStoreStorageObject(adapter, container, location.blobName(), path, identity, length, lastModified, version);
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return newObject(path).exists();
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        StorageObject object = newObject(path);
        return new StorageEntry(path, object.length(), object.lastModified(), object.probedVersion());
    }

    // ---- listing ----

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return listObjects(prefix, "", recursive);
    }

    @Override
    public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
        checkScheme(directory);
        String storeKey = locate(directory).storeKey();
        String dirKey = directoryKey(directory);
        List<StorageEntry> entries = new ArrayList<>();
        try {
            BlobContainer top = store(storeKey).blobContainer(containerPath(dirKey));
            Map<String, BlobMetadata> blobs = namePrefix == null || namePrefix.isEmpty()
                ? top.listBlobs(adapter.purpose())
                : top.listBlobsByPrefix(adapter.purpose(), namePrefix);
            addFiles(directory, dirKey, blobs, entries);
            if (recursive) {
                Deque<Map.Entry<String, BlobContainer>> pending = new ArrayDeque<>();
                for (Map.Entry<String, BlobContainer> child : sorted(top.children(adapter.purpose())).entrySet()) {
                    if (namePrefix == null || child.getKey().startsWith(namePrefix)) {
                        pending.add(Map.entry(join(dirKey, child.getKey()), child.getValue()));
                    }
                }
                while (pending.isEmpty() == false) {
                    Map.Entry<String, BlobContainer> next = pending.poll();
                    addFiles(directory, next.getKey(), next.getValue().listBlobs(adapter.purpose()), entries);
                    for (Map.Entry<String, BlobContainer> child : sorted(next.getValue().children(adapter.purpose())).entrySet()) {
                        pending.add(Map.entry(join(next.getKey(), child.getKey()), child.getValue()));
                    }
                }
            }
        } catch (Exception e) {
            throw BlobStoreStorageObject.rethrowOrWrap(adapter.classify(e, directory), directory);
        }
        return new ListIterator(entries.iterator());
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        checkScheme(prefix);
        String storeKey = locate(prefix).storeKey();
        String dirKey = directoryKey(prefix);
        List<StorageEntry> files = new ArrayList<>();
        List<StoragePath> directories = new ArrayList<>();
        try {
            BlobContainer container = store(storeKey).blobContainer(containerPath(dirKey));
            addFiles(prefix, dirKey, container.listBlobs(adapter.purpose()), files);
            if (files.size() > limit) {
                return null; // too wide; the caller falls back to listObjects
            }
            for (String child : sorted(container.children(adapter.purpose())).keySet()) {
                // Like our S3, GCS and Azure providers: a directory path carries no trailing slash, so its object name
                // is the partition segment the pruning walk classifies.
                directories.add(adapter.pathOf(prefix, join(dirKey, child)));
            }
        } catch (Exception e) {
            throw BlobStoreStorageObject.rethrowOrWrap(adapter.classify(e, prefix), prefix);
        }
        if (files.size() + directories.size() > limit) {
            return null;
        }
        return new StorageChildren(files, directories);
    }

    private void addFiles(StoragePath anchor, String dirKey, Map<String, BlobMetadata> blobs, List<StorageEntry> out) {
        for (BlobMetadata blob : sorted(blobs).values()) {
            if (blob.name().isEmpty() || blob.name().endsWith(StoragePath.PATH_SEPARATOR)) {
                continue; // directory placeholder object
            }
            Instant lastModified = blob.lastModified() != null ? blob.lastModified() : Instant.EPOCH;
            out.add(new StorageEntry(adapter.pathOf(anchor, join(dirKey, blob.name())), blob.length(), lastModified, blob.version()));
        }
    }

    /** Key of a directory URI inside its store: no leading slash, no trailing slash, empty for the root. */
    private String directoryKey(StoragePath directory) {
        String key = locate(directory).key();
        return key.endsWith(StoragePath.PATH_SEPARATOR) ? key.substring(0, key.length() - 1) : key;
    }

    private static BlobPath containerPath(String dirKey) {
        return dirKey.isEmpty() ? BlobPath.EMPTY : BlobPath.EMPTY.add(dirKey);
    }

    private static String join(String dirKey, String name) {
        return dirKey.isEmpty() ? name : dirKey + StoragePath.PATH_SEPARATOR + name;
    }

    /** Stores return hash maps; sorting keeps results deterministic across runs. */
    private static <V> Map<String, V> sorted(Map<String, V> map) {
        return new TreeMap<>(map);
    }

    @Override
    public List<String> supportedSchemes() {
        return List.copyOf(adapter.schemes());
    }

    @Override
    public void close() {
        // Stores belong to the node-wide registry; closing one would clear clients shared with snapshot repositories.
        stores.clear();
    }

    private static final class ListIterator implements StorageIterator {
        private final Iterator<StorageEntry> delegate;

        ListIterator(Iterator<StorageEntry> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public StorageEntry next() {
            return delegate.next();
        }

        @Override
        public void close() {}
    }

}
