/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.common.cache.CacheLoader;
import org.elasticsearch.core.Nullable;

import java.util.Objects;
import java.util.concurrent.ExecutionException;

/**
 * ES|QL-owned SPI for caching raw external footer/range bytes keyed by {@link FooterByteCache.Key}.
 *
 * <p>Enforces a single active raw-byte store invariant per reader/node:
 * <ul>
 *   <li>By default, {@link #forHeap(FooterByteCache)} wraps ES|QL's in-memory {@link FooterByteCache}
 *       ({@link #isHeapBacked()} returns {@code true}).</li>
 *   <li>When a non-heap (e.g., disk/SSD) implementation is bound ({@link #isHeapBacked()} returns
 *       {@code false}), {@link FooterByteCache} delegates raw byte reads/writes directly to this SPI
 *       and admits zero raw bytes into JVM heap, while parsed objects in {@link ParsedFooterCache}
 *       remain heap-cached.</li>
 * </ul>
 */
public interface ExternalByteCache {

    /**
     * Returns cached bytes for {@code key}, or {@code null} if not present.
     */
    @Nullable
    byte[] get(FooterByteCache.Key key);

    /**
     * Stores raw bytes for {@code key}. Implementations may skip oversized or zero-length entries.
     */
    void put(FooterByteCache.Key key, byte[] bytes);

    /**
     * Stores raw bytes for {@code key} and returns {@code true} iff a previously absent entry was admitted.
     * Implementations that can distinguish hits, replacements, and refused writes cheaply should override
     * this method; the default checks absence via {@link #get(FooterByteCache.Key)} around {@link #put}.
     */
    default boolean putWithResult(FooterByteCache.Key key, byte[] bytes) {
        boolean wasAbsent = get(key) == null;
        put(key, bytes);
        return wasAbsent && get(key) != null;
    }

    /**
     * Returns cached bytes for {@code key}, or loads them via {@code loader} and stores them.
     * Disk/SSD implementations may override to add cross-thread singleflight coalescing and should call
     * {@link CacheInsertionObserver#recordFooterBytesInserted()} when admitting a newly absent entry.
     *
     * @throws ExecutionException if {@code loader} throws or returns {@code null}
     */
    default byte[] getOrLoad(FooterByteCache.Key key, CacheLoader<FooterByteCache.Key, byte[]> loader) throws ExecutionException {
        byte[] cached = get(key);
        if (cached != null) {
            return cached;
        }
        final byte[] loaded;
        try {
            loaded = loader.load(key);
        } catch (ExecutionException e) {
            throw e;
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ExecutionException(t);
        }
        if (loaded == null) {
            throw new ExecutionException(new NullPointerException("loader returned null for key [" + key + "]"));
        }
        if (loaded.length > 0 && loaded.length <= maxEntryBytes() && putWithResult(key, loaded)) {
            CacheInsertionObserver.recordFooterBytesInserted();
        }
        return loaded;
    }

    /**
     * Records bytes fetched from source storage for a metadata entry independently of cache
     * admission (for example, when the fetched bytes exceed {@link #maxEntryBytes()}).
     */
    default void recordMetadataBytesFromSource(@Nullable FooterByteCache.Key key, long bytes) {}

    /** Clears cached entries (primarily for test isolation). */
    default void invalidateAll() {}

    /** Current retained byte weight in this store. */
    default long weightBytes() {
        return 0L;
    }

    /** Maximum byte budget of this store. */
    default long maxWeightBytes() {
        return 0L;
    }

    /** Maximum single-entry size accepted by this store. */
    default long maxEntryBytes() {
        return FooterByteCache.DEFAULT_MAX_ENTRY_BYTES;
    }

    /**
     * Returns {@code true} if this store retains raw bytes on the JVM heap (the default
     * {@link FooterByteCache} adapter), or {@code false} when backed by external/SSD storage.
     */
    default boolean isHeapBacked() {
        return false;
    }

    /**
     * Returns {@code true} when this store is experiencing asynchronous write pressure (such as
     * queued/in-flight write saturation or recent pinned-wrap drops / write I/O failures) and
     * background warming should back off.
     */
    default boolean isUnderWritePressure() {
        return false;
    }

    /**
     * Default heap adapter wrapping an existing {@link FooterByteCache}.
     */
    static ExternalByteCache forHeap(FooterByteCache heapCache) {
        Objects.requireNonNull(heapCache, "heapCache");
        return new ExternalByteCache() {
            @Override
            public byte[] get(FooterByteCache.Key key) {
                return heapCache.get(key);
            }

            @Override
            public void put(FooterByteCache.Key key, byte[] bytes) {
                heapCache.put(key, bytes);
            }

            @Override
            public boolean putWithResult(FooterByteCache.Key key, byte[] bytes) {
                return heapCache.putInternalWithResult(key, bytes);
            }

            @Override
            public byte[] getOrLoad(FooterByteCache.Key key, CacheLoader<FooterByteCache.Key, byte[]> loader) throws ExecutionException {
                return heapCache.getOrLoad(key, loader);
            }

            @Override
            public void invalidateAll() {
                heapCache.invalidateAll();
            }

            @Override
            public long weightBytes() {
                return heapCache.weightBytes();
            }

            @Override
            public long maxWeightBytes() {
                return heapCache.maxWeightBytes();
            }

            @Override
            public long maxEntryBytes() {
                return heapCache.maxEntryBytes();
            }

            @Override
            public boolean isHeapBacked() {
                return true;
            }
        };
    }
}
