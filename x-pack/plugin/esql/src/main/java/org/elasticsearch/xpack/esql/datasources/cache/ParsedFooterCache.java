/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.cache.CacheLoader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.UncategorizedExecutionException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.BudgetedStorageProvider;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

/**
 * Node-wide cache for parsed file metadata (e.g., Parquet {@code ParquetMetadata}, ORC
 * {@code OrcTail}). Sits at the same architectural layer as {@link FooterByteCache} but stores
 * the result of the format-specific footer parse rather than its raw bytes, so the (typically
 * Thrift/protobuf) deserialization runs at most once per {@code (storageIdentity, path, fileLength, version)} key across:
 * <ul>
 *   <li>concurrent splits of the same file taken by N producer threads;</li>
 *   <li>back-to-back queries against the same file within the TTL.</li>
 * </ul>
 *
 * <h2>Why parsed metadata and not just raw bytes</h2>
 * {@link FooterByteCache} eliminates redundant tail-byte reads from object storage, but the parse
 * still runs every time a reader is opened: N producers fanning out over a wide file each pay the
 * full deserialization cost, even though the cached bytes are identical. Caching the parsed
 * result collapses that into a single deserialization. {@link FooterByteCache} stays in place
 * because it also serves opportunistic partial-tail reads (page indexes, dictionary tails) that
 * are not full-footer parses, and because format readers fall back to byte reads on a cold cache.
 *
 * <h2>Sharing keys with {@link FooterByteCache}</h2>
 * The cache is keyed by {@link FooterByteCache.Key} ({@code (storageIdentity, path, fileLength, version)}) so that the same
 * key construction logic used to hit the byte cache also hits this cache; both caches stay aligned
 * without an extra key type. Per-format instances (one for Parquet, one for ORC, etc.) keep the
 * value type concrete and the cache's ownership unambiguous.
 *
 * <h2>Lifecycle</h2>
 * <ul>
 *   <li>Created once per <em>root</em> format reader (the node-wide lazy singleton
 *       {@code FormatReaderRegistry} builds from node {@code Settings}) and shared by every
 *       derived reader via the reader copy constructors, exactly like the paired
 *       {@link FooterByteCache} (see its class Javadoc for why not per-query).</li>
 *   <li>Two-clock expiry: same policy as the paired {@link FooterByteCache}. An access clock releases
 *       an entry a TTL after the last read of it (working set stays hot); a write cap
 *       ({@link FooterByteCache#WRITE_CAP_MULTIPLIER} × TTL) force-expires every entry at most
 *       {@code WRITE_CAP_MULTIPLIER × TTL} after it was written, bounding memory. The key carries the object's
 *       version, so a rewritten object never reads another version's entry. Unlike the byte cache, a store here
 *       does NOT imply a storage read — an entry can be evicted while its bytes survive and a reparse refills it
 *       from those bytes, which can hold a version's parsed footer longer than the raw-bytes cap alone would.</li>
 *   <li>Byte-weighted LRU eviction: parsed metadata structures do not expose an exact byte
 *       size, so each format supplies a structural estimator (row groups × columns for Parquet,
 *       the analogous stripe shape for ORC) against a heap-relative budget
 *       ({@link ExternalSourceCacheSettings#FOOTER_PARSED_CACHE_SIZE}). Estimator precision only
 *       affects budget utilization, never correctness. An entry whose estimate exceeds the whole
 *       budget is refused rather than cached (see {@link #put} and {@link #getOrLoad}), because
 *       such an entry can only displace the entire working set and then itself. Note that the byte
 *       and parsed caches evict independently. TTL alignment keeps them timing-consistent but does
 *       not synchronize eviction events.</li>
 * </ul>
 *
 * <p>Cached values must be treated as immutable by all callers — callers that need to derive a
 * filtered view (e.g. only the row groups for a specific byte range) should build a new value
 * from the cached one rather than mutating the cached structure. Callers that already hold a
 * parsed footer can {@link #put} it so a later {@link #getOrLoad} skips deserialization;
 * inserted values must be the complete file metadata, not a range- or projection-filtered
 * derivative.</p>
 *
 * <h2>Async single-flight</h2>
 * <p>Without coalescing, N concurrent queries over the same file issue N footer GETs.
 * {@link #getOrLoadAsync} coalesces those loads: one in-flight {@link SubscribableListener} per
 * {@link FooterByteCache.Key} lives in {@code asyncInFlight} only while the load is pending,
 * is published into the LRU, then removed before anyone is notified. A synchronous throw from
 * {@code loader.accept} (including {@link Error}) removes that entry so a later caller cannot
 * attach to a dead flight. An {@link Error} on an async continuation is fatal to the JVM and is
 * not handled here. The map is not charged to the request breaker. Its footprint is bounded by
 * concurrent unique keys — on the order of 75 KiB for a 14-panel dashboard over 36 files (one
 * listener per file while those GETs run).</p>
 *
 * @param <T> the parsed metadata type held by this cache (e.g. {@code ParquetMetadata}).
 */
public final class ParsedFooterCache<T> {

    /**
     * Pairs a parsed footer with its weight, computed once at insertion. The backing {@link Cache}
     * re-invokes its weigher on every LRU link/unlink (including the relink performed on each
     * cache <em>hit</em>) under the global LRU lock, so a weigher that walks the footer structure
     * would run on every hot-path access. Storing the precomputed weight makes those calls O(1).
     */
    private record Weighted<T>(T value, long weight) {}

    private final Cache<FooterByteCache.Key, Weighted<T>> cache;
    private final TimeValue expireAfterAccess;
    private final TimeValue expireAfterWrite;
    private final ConcurrentMap<FooterByteCache.Key, CompletableFuture<Weighted<T>>> inFlightLoads = new ConcurrentHashMap<>();
    /**
     * Pending async loads. An entry exists only while that key's GET/parse is in flight; success and
     * failure both {@code remove(key, flight)} before notifying anyone. Not breaker-charged;
     * occupancy is the number of currently loading unique keys (see class javadoc).
     */
    private final ConcurrentMap<FooterByteCache.Key, SubscribableListener<T>> asyncInFlight = new ConcurrentHashMap<>();
    private final ToLongFunction<T> weigher;
    private final long maxWeightBytes;
    private final boolean coalesceAsyncLoads;
    private final boolean trackInsertions;
    @Nullable
    private volatile Consumer<FooterByteCache.Key> onAsyncWaiterSubscribedForTests;
    @Nullable
    private volatile Consumer<FooterByteCache.Key> onSyncWaiterSubscribedForTests;

    /**
     * Creates a cache sized from node settings
     * ({@link ExternalSourceCacheSettings#FOOTER_PARSED_CACHE_SIZE},
     * {@link ExternalSourceCacheSettings#FOOTER_CACHE_TTL},
     * {@link ExternalSourceCacheSettings#FOOTER_COALESCE}). This is the production entry point,
     * invoked by the format modules from their reader root constructors.
     *
     * @param weigher estimates a parsed footer's heap footprint in bytes; invoked once per entry
     *                at insertion (the computed weight is stored alongside the entry, so LRU
     *                maintenance never re-walks the structure). Must be cheap (walk counts, not
     *                object graphs) and must never return a negative value.
     */
    public static <T> ParsedFooterCache<T> fromSettings(Settings settings, ToLongFunction<T> weigher) {
        return new ParsedFooterCache<>(
            ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.get(settings).getBytes(),
            ExternalSourceCacheSettings.FOOTER_CACHE_TTL.get(settings),
            weigher,
            ExternalSourceCacheSettings.FOOTER_COALESCE.get(settings),
            true
        );
    }

    /**
     * Creates a cache sized from node settings whose insertions are excluded from {@link CacheInsertionObserver}
     * (used for secondary caches derived from primary parsed footers, such as Parquet {@code splitRanges}).
     */
    public static <T> ParsedFooterCache<T> fromSettingsWithoutInsertionTracking(Settings settings, ToLongFunction<T> weigher) {
        return new ParsedFooterCache<>(
            ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.get(settings).getBytes(),
            ExternalSourceCacheSettings.FOOTER_CACHE_TTL.get(settings),
            weigher,
            ExternalSourceCacheSettings.FOOTER_COALESCE.get(settings),
            false
        );
    }

    /**
     * Creates a cache with an explicit byte budget and TTL and async coalescing enabled. Exposed
     * for tests; production callers should go through {@link #fromSettings}.
     *
     * @throws IllegalArgumentException if {@code maxWeightBytes <= 0}
     */
    public ParsedFooterCache(long maxWeightBytes, TimeValue expireAfterAccess, ToLongFunction<T> weigher) {
        this(maxWeightBytes, expireAfterAccess, weigher, true, true);
    }

    /**
     * Creates a cache with an explicit byte budget, TTL, and async-coalesce kill switch. Exposed
     * for tests that need {@code coalesceAsyncLoads == false}; production callers should go through
     * {@link #fromSettings}.
     *
     * @throws IllegalArgumentException if {@code maxWeightBytes <= 0}
     */
    public ParsedFooterCache(long maxWeightBytes, TimeValue expireAfterAccess, ToLongFunction<T> weigher, boolean coalesceAsyncLoads) {
        this(maxWeightBytes, expireAfterAccess, weigher, coalesceAsyncLoads, true);
    }

    private ParsedFooterCache(
        long maxWeightBytes,
        TimeValue expireAfterAccess,
        ToLongFunction<T> weigher,
        boolean coalesceAsyncLoads,
        boolean trackInsertions
    ) {
        if (maxWeightBytes <= 0) {
            throw new IllegalArgumentException("maxWeightBytes must be positive, got [" + maxWeightBytes + "]");
        }
        this.weigher = weigher;
        this.maxWeightBytes = maxWeightBytes;
        this.coalesceAsyncLoads = coalesceAsyncLoads;
        this.trackInsertions = trackInsertions;
        this.expireAfterAccess = expireAfterAccess;
        long accessNanos = expireAfterAccess.nanos();
        long capNanos = accessNanos <= Long.MAX_VALUE / FooterByteCache.WRITE_CAP_MULTIPLIER
            ? accessNanos * FooterByteCache.WRITE_CAP_MULTIPLIER
            : Long.MAX_VALUE;
        this.expireAfterWrite = TimeValue.timeValueNanos(capNanos);
        this.cache = CacheBuilder.<FooterByteCache.Key, Weighted<T>>builder()
            .setMaximumWeight(maxWeightBytes)
            .setExpireAfterAccess(expireAfterAccess)
            .setExpireAfterWrite(expireAfterWrite)
            .weigher((key, value) -> value.weight())
            .build();
    }

    /** The expire-after-access TTL this cache was built with. */
    public TimeValue expireAfterAccess() {
        return expireAfterAccess;
    }

    /** The write cap this cache was built with: six times the access TTL. */
    public TimeValue expireAfterWrite() {
        return expireAfterWrite;
    }

    /** Maximum byte budget this cache was built with. */
    public long maxWeightBytes() {
        return maxWeightBytes;
    }

    /** Current retained byte weight of entries in this cache. */
    public long weightBytes() {
        cache.pruneExpired();
        return cache.weight();
    }

    /**
     * Returns the cached parsed footer for the given key, or loads it via {@code loader}. The
     * loader is invoked at most once per key under concurrent access — additional callers for the
     * same key block until the first load completes and then receive its result. This is the
     * thundering-herd protection that lets a single producer parse the footer while N siblings
     * skip the parse entirely.
     *
     * <p>Loads are coordinated outside the backing cache so the value can be weighed before cache
     * admission. An entry heavier than the whole budget is returned to the loading caller and any
     * concurrent waiters, but is not inserted and cannot evict the existing working set.
     *
     * @throws ExecutionException if the loader throws an exception or returns null
     */
    public T getOrLoad(FooterByteCache.Key key, CacheLoader<FooterByteCache.Key, T> loader) throws ExecutionException {
        Weighted<T> cachedInitial = cache.get(key);
        if (cachedInitial != null) {
            return cachedInitial.value();
        }
        if (StorageRetryCancellation.isSpeculativeRead()) {
            try {
                T loaded = Objects.requireNonNull(loader.load(key), "loader returned a null value");
                if (StorageRetryCancellation.isCancelled() == false) {
                    put(key, loaded);
                }
                return loaded;
            } catch (Exception e) {
                throw new ExecutionException(e);
            }
        }
        boolean retried = false;
        while (true) {
            Weighted<T> cached = cache.get(key);
            if (cached != null) {
                return cached.value();
            }

            CompletableFuture<Weighted<T>> newLoad = new CompletableFuture<>();
            CompletableFuture<Weighted<T>> inFlight = inFlightLoads.putIfAbsent(key, newLoad);
            if (inFlight != null) {
                Consumer<FooterByteCache.Key> hook = onSyncWaiterSubscribedForTests;
                if (hook != null) {
                    hook.accept(key);
                }
                try {
                    return awaitLoad(inFlight).value();
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (retried == false && StorageRetryCancellation.isCancelled() == false && isRecoverableLeaderFailure(cause)) {
                        retried = true;
                        continue;
                    }
                    throw e;
                }
            }

            try {
                cached = cache.get(key);
                if (cached != null) {
                    newLoad.complete(cached);
                    return cached.value();
                }

                T loaded = loader.load(key);
                if (loaded == null) {
                    throw new NullPointerException("loader returned a null value");
                }
                Weighted<T> weighted = wrap(loaded);
                if (weighted.weight() <= maxWeightBytes) {
                    boolean[] inserted = new boolean[1];
                    Weighted<T> admitted = weighted;
                    weighted = cache.computeIfAbsent(key, ignored -> {
                        inserted[0] = true;
                        return admitted;
                    });
                    if (inserted[0] && trackInsertions) {
                        CacheInsertionObserver.recordParsedFooterInserted();
                    }
                }
                inFlightLoads.remove(key, newLoad);
                newLoad.complete(weighted);
                return weighted.value();
            } catch (Exception e) {
                inFlightLoads.remove(key, newLoad);
                newLoad.completeExceptionally(e);
                throw new ExecutionException(e);
            } catch (Error e) {
                inFlightLoads.remove(key, newLoad);
                newLoad.completeExceptionally(e);
                throw e;
            } finally {
                inFlightLoads.remove(key, newLoad);
            }
        }
    }

    private static boolean isRecoverableLeaderFailure(@Nullable Throwable cause) {
        if (cause == null || ExceptionsHelper.maybeError(cause).isPresent()) {
            return false;
        }
        return cause instanceof TaskCancelledException;
    }

    private static <T> Weighted<T> awaitLoad(CompletableFuture<Weighted<T>> inFlight) throws ExecutionException {
        try {
            return inFlight.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ExecutionException(e);
        }
    }

    /**
     * Async counterpart of {@link #getOrLoad}: one in-flight load per key, shared by concurrent
     * callers. The map key is {@link FooterByteCache.Key}; the {@code asyncInFlight} entry lives
     * only while that load is pending. On success the value is {@link #put} (same oversized
     * refusal as the sync path), then the entry is removed, then listeners are notified — a late
     * arrival therefore finds either the still-pending flight or the LRU. Errors are never cached.
     *
     * <p>The caller that becomes leader is not a {@link SubscribableListener} subscriber. After
     * put-and-remove, waiters are notified first ({@code flight.onResponse}) so they do not wait
     * for the leader's convert/extract. The leader {@code listener} is then completed inline on
     * the completing thread. A re-peek cache hit (TOCTOU: this caller became leader after another
     * thread published) hops only that convert onto {@code waiterExecutor}; the flight is still
     * removed on the leader thread before anyone is notified. Waiters use
     * {@code flight.addListener(l, waiterExecutor, null)}; the {@code ThreadContext} argument is
     * deliberately null so a completing I/O thread cannot overwrite the context
     * {@code waiterExecutor} restores per task. Do not wrap the GET/parse leader in
     * {@code ThreadedActionListener}.
     *
     * <p>{@code waiterExecutor} must restore the caller's {@link org.elasticsearch.common.util.concurrent.ThreadContext}
     * around each task it runs, install the query's {@code StorageRetryCancellation} scope so a
     * cancelled waiter observes {@link StorageRetryCancellation#isCancelled()} and does not retry,
     * and preserve {@link AbstractRunnable} rejection (see
     * {@link org.elasticsearch.xpack.esql.datasources.ExternalIoExecutors#preserving}). If it
     * rejects a waiter completion, only that waiter fails.
     *
     * <p>Retry is per subscriber, not per flight. A waiter that observes leader failure re-enters
     * this method once, unless {@link StorageRetryCancellation#isCancelled()} is true on the waiter
     * thread or the failure wraps an {@link Error}. Leader {@link CircuitBreakingException} and
     * {@link EsRejectedExecutionException} are retried: they belong to the leader's query, and the
     * retry coalesces into one extra GET. A fresh caller whose first attach is a retry flight still
     * gets one retry. A cancelled waiter stays attached until the GET finishes and then fails
     * without retrying. Waiters that already spent their retry fail with the second flight's
     * exception, including a cancellation of that retry's leader.
     *
     * <p>The loader is invoked on the leader thread and must complete the supplied listener exactly
     * once ({@link ActionListener#assertOnce}). A synchronous throw is a failure. A loader
     * {@link Error} (OOME and similar) removes the map entry, fails the leader, and leaves the map
     * empty.
     *
     * <p>When async coalescing is disabled the loader runs for this caller with no flight.
     */
    public void getOrLoadAsync(
        FooterByteCache.Key key,
        Executor waiterExecutor,
        Consumer<ActionListener<T>> loader,
        ActionListener<T> listener
    ) {
        getOrLoadAsync(key, waiterExecutor, loader, ActionListener.assertOnce(listener), false);
    }

    /**
     * Number of keys with a pending async load. Test and diagnostic hook; production occupancy is
     * the in-flight unique-key count documented on the class.
     */
    public int asyncInFlightCount() {
        return asyncInFlight.size();
    }

    private void getOrLoadAsync(
        FooterByteCache.Key key,
        Executor waiterExecutor,
        Consumer<ActionListener<T>> loader,
        ActionListener<T> listener,
        boolean retried
    ) {
        // An opportunistic load can give up on admission; ordinary readers must not inherit that failure.
        if (coalesceAsyncLoads == false || StorageRetryCancellation.isSpeculativeRead()) {
            loadWithoutCoalesce(key, loader, listener);
            return;
        }

        SubscribableListener<T> flight = new SubscribableListener<>();
        SubscribableListener<T> existing = asyncInFlight.putIfAbsent(key, flight);
        if (existing != null) {
            subscribeWaiter(key, existing, waiterExecutor, loader, listener, retried);
            return;
        }

        Weighted<T> cached = cache.get(key);
        if (cached != null) {
            asyncInFlight.remove(key, flight);
            try {
                flight.onResponse(cached.value());
            } finally {
                // Convert only: the GET/parse already finished on another thread. Hop off a
                // foreign caller so buildFooterMetadata does not occupy the IO pool.
                completeLeaderOnWaiterExecutor(waiterExecutor, listener, cached.value());
            }
            return;
        }

        ActionListener<T> loadListener = ActionListener.assertOnce(new ActionListener<>() {
            @Override
            public void onResponse(T value) {
                if (value == null) {
                    failFlight(key, flight, listener, new NullPointerException("loader returned a null value"));
                    return;
                }
                try {
                    put(key, value);
                } catch (Exception e) {
                    failFlight(key, flight, listener, e);
                    return;
                }
                asyncInFlight.remove(key, flight);
                try {
                    flight.onResponse(value);
                } finally {
                    listener.onResponse(value);
                }
            }

            @Override
            public void onFailure(Exception e) {
                failFlight(key, flight, listener, e);
            }
        });
        try {
            loader.accept(loadListener);
        } catch (Exception e) {
            loadListener.onFailure(e);
        } catch (Error e) {
            asyncInFlight.remove(key, flight);
            if (flight.isDone() == false) {
                Exception failure = asFailure(e);
                try {
                    listener.onFailure(failure);
                } catch (Exception ignored) {
                    // leader listener must not swallow the Error
                } finally {
                    flight.onFailure(failure);
                }
            }
            throw e;
        }
    }

    /**
     * Completes the leader after a re-peek hit. The GET/parse already ran; only the caller's
     * convert hops to {@code waiterExecutor}. A throwing {@code execute} fails just this leader.
     */
    private void completeLeaderOnWaiterExecutor(Executor waiterExecutor, ActionListener<T> listener, T value) {
        if (waiterExecutor == EsExecutors.DIRECT_EXECUTOR_SERVICE) {
            listener.onResponse(value);
            return;
        }
        try {
            waiterExecutor.execute(() -> listener.onResponse(value));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private void loadWithoutCoalesce(FooterByteCache.Key key, Consumer<ActionListener<T>> loader, ActionListener<T> listener) {
        Weighted<T> cached = cache.get(key);
        if (cached != null) {
            listener.onResponse(cached.value());
            return;
        }
        BooleanSupplier cancelled = StorageRetryCancellation.isSpeculativeRead() ? StorageRetryCancellation.current() : () -> false;
        ActionListener<T> loadListener = ActionListener.assertOnce(new ActionListener<>() {
            @Override
            public void onResponse(T value) {
                if (value == null) {
                    listener.onFailure(new NullPointerException("loader returned a null value"));
                    return;
                }
                if (cancelled.getAsBoolean() == false) {
                    put(key, value);
                }
                listener.onResponse(value);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        });
        try {
            loader.accept(loadListener);
        } catch (Exception e) {
            loadListener.onFailure(e);
        } catch (Error e) {
            try {
                loadListener.onFailure(asFailure(e));
            } catch (Throwable ignored) {
                // loader already completed the assertOnce listener
            }
            throw e;
        }
    }

    private void failFlight(FooterByteCache.Key key, SubscribableListener<T> flight, ActionListener<T> listener, Exception e) {
        asyncInFlight.remove(key, flight);
        try {
            listener.onFailure(e);
        } finally {
            flight.onFailure(e);
        }
    }

    private void subscribeWaiter(
        FooterByteCache.Key key,
        SubscribableListener<T> flight,
        Executor waiterExecutor,
        Consumer<ActionListener<T>> loader,
        ActionListener<T> listener,
        boolean retried
    ) {
        ExternalPlanningIo callerIo = ExternalPlanningIo.current();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();
        ActionListener<T> retryOrNotify = BudgetedStorageProvider.inheritGate(new ActionListener<>() {
            @Override
            public void onResponse(T value) {
                try (
                    Releasable ignoredIo = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)
                ) {
                    listener.onResponse(value);
                }
            }

            @Override
            public void onFailure(Exception e) {
                try (
                    Releasable ignoredIo = ExternalPlanningIo.activate(callerIo);
                    Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)
                ) {
                    if (retried || StorageRetryCancellation.isCancelled() || shouldNotRetry(e)) {
                        listener.onFailure(e);
                        return;
                    }
                    getOrLoadAsync(key, waiterExecutor, loader, listener, true);
                }
            }
        });
        flight.addListener(retryOrNotify, waiterExecutor, null);
        Consumer<FooterByteCache.Key> hook = onAsyncWaiterSubscribedForTests;
        if (hook != null) {
            hook.accept(key);
        }
    }

    /** Test-only: registers a callback fired right after a waiter subscribes to an async footer flight. */
    public void setOnAsyncWaiterSubscribedForTests(@Nullable Consumer<FooterByteCache.Key> hook) {
        this.onAsyncWaiterSubscribedForTests = hook;
    }

    /** Test-only: registers a callback fired right before a waiter blocks on a sync footer flight. */
    public void setOnSyncWaiterSubscribedForTests(@Nullable Consumer<FooterByteCache.Key> hook) {
        this.onSyncWaiterSubscribedForTests = hook;
    }

    private static boolean shouldNotRetry(Exception e) {
        return ExceptionsHelper.maybeError(e).isPresent();
    }

    private static Exception asFailure(Throwable t) {
        if (t instanceof Exception e) {
            return e;
        }
        return new UncategorizedExecutionException("parsed footer load failed", t);
    }

    /**
     * Returns the cached parsed footer or {@code null} if not present. Does not start a load, but
     * may block briefly if another thread is currently loading the same key (consistent with
     * {@link FooterByteCache#get}).
     */
    public T get(FooterByteCache.Key key) {
        Weighted<T> cached = cache.get(key);
        return cached == null ? null : cached.value();
    }

    /**
     * Stores an already-parsed footer for {@code key}, e.g. after an opportunistic tail parse.
     * Prefer this over {@code getOrLoad(key, k -> value)} when the caller already holds the
     * object: it avoids a checked {@link ExecutionException} and reads as an intentional seed.
     * A value whose weight exceeds the cache's whole byte budget is silently skipped, mirroring
     * {@link FooterByteCache#put}'s per-entry ceiling; anything that fits is inserted and the
     * byte-weighted LRU may evict it later.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is null
     */
    public void put(FooterByteCache.Key key, T value) {
        if (key == null) {
            throw new IllegalArgumentException("cache key must not be null");
        }
        if (value == null) {
            throw new IllegalArgumentException("parsed footer value must not be null");
        }
        Weighted<T> weighted = wrap(value);
        // An entry heavier than the entire budget can never be retained: the backing Cache links it
        // at the LRU head and then evicts from the tail while weight > maximumWeight, so it discards
        // every other footer, including the tiny-file working set later phases were meant to reuse,
        // before discarding itself and leaving the cache empty. Refuse it up front instead.
        if (weighted.weight() > maxWeightBytes) {
            return;
        }
        Cache.PutResult result = cache.putWithResult(key, weighted);
        if (result.wasAbsent() && result.retained() && trackInsertions) {
            CacheInsertionObserver.recordParsedFooterInserted();
        }
    }

    private Weighted<T> wrap(T value) {
        return new Weighted<>(value, weigher.applyAsLong(value));
    }

    /** Removes all entries. Intended for test isolation. */
    public void invalidateAll() {
        cache.invalidateAll();
    }

    /**
     * Unwraps an {@link ExecutionException} thrown by {@link #getOrLoad} and reshapes the
     * <i>structural</i> failure modes back to their original types so callers see the same shapes
     * they would have seen had they parsed the footer synchronously: {@link Error} (including
     * {@code OutOfMemoryError}, given highest priority so JVM-level failures are never silently
     * swallowed), {@link IOException}, {@link CircuitBreakingException}, and
     * {@link ElasticsearchException}.
     *
     * <p>Any other cause — typically a plain {@link RuntimeException} from a format library
     * indicating a malformed file — is returned for format-specific wrapping. The two readers
     * differ here: Parquet wraps every such cause in {@code newInvalidParquetFileException}, ORC
     * rethrows it directly. Keeping that policy out of this helper avoids dragging
     * format-specific factories into the shared cache.
     *
     * <p>Always invoke as {@code throw new ...(rethrowStructural(e))} or
     * {@code throw rethrowStructural(e)} so the compiler treats the call as terminal — see the
     * callers in the format readers.
     *
     * @return the original cause (or the {@code ExecutionException} itself if the cause is null),
     *         for the caller to either rethrow or wrap
     * @throws IOException             if the cause is an {@link IOException}
     * @throws CircuitBreakingException a new copy, per caller, if the cause is a {@link CircuitBreakingException}
     * @throws ElasticsearchException  if the cause is an {@link ElasticsearchException}
     */
    public static Throwable rethrowStructural(ExecutionException e) throws IOException {
        Throwable cause = e.getCause();
        ExceptionsHelper.maybeError(cause).ifPresent(error -> { throw error; });
        if (cause instanceof IOException io) {
            throw io;
        }
        if (cause instanceof CircuitBreakingException cbe) {
            throw copyOf(cbe);
        }
        if (cause instanceof ElasticsearchException ese) {
            throw ese;
        }
        return cause != null ? cause : e;
    }

    /**
     * Every waiter on a failed load receives the loader's own exception. A breaker trip is the failure most likely to
     * arrive in many splits at once, and splits suppress failures onto one another, so each caller gets its own copy
     * rather than one instance live in dozens of exception graphs. The copy keeps the shared exception's cause but not
     * its suppressed failures.
     */
    private static CircuitBreakingException copyOf(CircuitBreakingException shared) {
        CircuitBreakingException copy = new CircuitBreakingException(
            shared.getMessage(),
            shared.getBytesWanted(),
            shared.getByteLimit(),
            shared.getDurability()
        );
        if (shared.getCause() != null) {
            copy.initCause(shared.getCause());
        }
        copy.setStackTrace(shared.getStackTrace());
        return copy;
    }
}
