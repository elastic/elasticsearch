/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.cache.CacheLoader;
import org.elasticsearch.common.cache.RemovalNotification;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.KeyedLock;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.BudgetedStorageProvider;
import org.elasticsearch.xpack.esql.datasources.ColumnStatTypeSupport;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.SourceStatsContribution.Provenance;
import org.elasticsearch.xpack.esql.datasources.glob.CompactListingCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Coordinator-only, in-memory cache service for external source metadata. Maintains five independent caches, one per kind of fact:
 * <ul>
 *   <li>Per-file schema cache (~20% of budget) — keyed by {@code (dataset identity, path, mtime,
 *       answer)}. One kind of record: what the file contains. No measurement, and one entry per file and answer
 *       (strict-declared, inferred, or inferred from a shared sample of a given depth).
 *       A changed file has a new mtime, hence a new key; the clock on top of that bounds reuse rather than
 *       freshness ({@link ExternalSourceCacheSettings#SCHEMA_TTL}).</li>
 *   <li>Statistics cache (~15% of budget) — what ONE read measured about one file, keyed by the file's own
 *       address (less a shared sample's depth) plus the read that measured it, so one entry per file per read
 *       configuration. Its own slice,
 *       so the measurements cannot evict the schema records they were measured against. Heavier than a schema
 *       record per FILE - a harvested {@code _stats.*} map outweighs the schema it was measured against - but
 *       the smaller SLICE, because schema keeps the fraction it had and this consumer is funded from listing.</li>
 *   <li>Dataset-aggregate cache (~2% of budget) — the memoized whole-dataset row count, keyed by the
 *       file-set fingerprint, and expiring on the listing clock because that fingerprint is what the listing
 *       re-validates. Kept separate so per-file churn cannot evict it.</li>
 *   <li>File-metadata cache (count-bounded, listing TTL, five minutes by default) — {@code {length, mtime}}
 *       per path, so a repeated resolve skips the stat. Like listing it is freshness-discovery (it holds the
 *       CURRENT mtime, which gates the identity-keyed caches above), so it keeps that TTL.</li>
 *   <li>Listing cache (~63% of budget, five minutes by default) — shares one weighted store between complete
 *       file sets ({@code CompleteListingEntry}, isolated by credential hash) and durable-continuation paged
 *       prefixes ({@link PrefixListingEntry}, each capped at a quarter of the listing per-entry ceiling so a
 *       single oversized prefix cannot flush the store and non-prefix deployments keep the full 63% slice,
 *       though many prefix entries share the same LRU budget and can evict complete listings).</li>
 * </ul>
 * The identity-keyed caches are bounded by weight + LRU and by a clock — the schema store from
 * {@link ExternalSourceCacheSettings#SCHEMA_TTL}, the dataset aggregate from the listing's. The statistics
 * cache takes none: its measurements are only read beside a schema record. Each store refuses an entry heavier
 * than its own per-entry ceiling, so one oversized harvest cannot flush its working set.
 */
public class ExternalSourceCacheService implements Closeable {

    private static final Logger logger = LogManager.getLogger(ExternalSourceCacheService.class);

    private final WeightedStore<SchemaCacheKey, SchemaCacheEntry> schemaStore;
    /**
     * What each read measured, addressed by {@link StatisticsKey}. Its own store and its own budget slice, so a
     * divergent-heavy listing filling this one cannot evict the schema records it was resolved from — which it
     * could when both kinds of fact shared the schema slice.
     */
    private final WeightedStore<StatisticsKey, StatisticsRecord> statisticsStore;
    /**
     * The memoized whole-dataset row-count aggregate, keyed by file-set fingerprint. Tiny per entry but
     * expensive to rebuild (a full cold scan), so it gets its OWN cache: sharing the per-file budget let
     * per-file churn evict it and the warm dataset {@code COUNT} decayed mid-use. The fingerprint is a
     * correct-or-miss identity key, so the clock it carries is not for freshness; it bounds how long the count
     * stands without the store being asked again.
     */
    private final WeightedStore<DatasetAggregateKey, DatasetAggregate> datasetAggregateStore;
    private final Cache<FileMetadataCacheKey, FileMetadata> fileMetadataCache;
    private final WeightedStore<ListingCacheKey, ListingCacheEntry> listingStore;
    private final long prefixListingMaxEntryBytes;
    private final InFlightCache<ListingCacheKey, ListingCacheEntry> listingInFlightCache;
    /** Strictly monotonic prefix-chain ids ({@code > 0}); never reset on clear or disable. */
    private final AtomicLong nextPrefixChainId = new AtomicLong();
    /** Strictly monotonic listing spill tickets ({@code > 0}); never reset on clear or disable. */
    private final AtomicLong nextSpillTicket = new AtomicLong();
    /** Per-partition maps of in-flight fresh SSD spill tickets; guarded strictly by the partition monitor. */
    @SuppressWarnings("unchecked")
    private final Map<ListingCacheKey, Long>[] pendingDiskTickets = (Map<ListingCacheKey, Long>[]) new HashMap<
        ?,
        ?>[InFlightCache.NUM_PARTITIONS];
    private static final long DEFAULT_LISTING_DECODE_BUDGET_BYTES = 64L * 1024L * 1024L;
    @Nullable
    private volatile DiskSlabByteCache diskByteCache;
    @Nullable
    private volatile ThreadContext threadContext;
    private volatile IntSupplier maxDiscoveredFilesForDecode = () -> Integer.MAX_VALUE;
    private volatile CompactListingCodec.DecodeBudget listingDecodeBudget = new CompactListingCodec.DecodeBudget(
        DEFAULT_LISTING_DECODE_BUDGET_BYTES
    );
    @Nullable
    private volatile Runnable beforeSsdDecodeHandoffForTests;
    private final LongAdder listingSpillsQueuedForTests = new LongAdder();
    private final long maxTotalBytes;

    /**
     * The retained size of one {@link DatasetAggregate} plus its key: an object header and a {@code long} for
     * the value, and a header with two references and a fingerprint for the key. A constant because neither
     * side holds a variable-length field - the pattern string is shared with the listing that resolved it.
     */
    static final long DATASET_AGGREGATE_BYTES = 128L;

    private volatile boolean enabled;

    /**
     * Per-file-path lock serializing the read-modify-write of a schema-cache entry's stripe metadata,
     * so concurrent commits of different stripes for the same file accumulate instead of the later
     * write dropping the earlier stripe (lost update). Coordinator-side commits are infrequent, so
     * this never contends the read path. {@link KeyedLock} allocates a lock per active key and frees
     * it once no thread holds it.
     */
    private final KeyedLock<String> stripeCommitLocks = new KeyedLock<>();

    /**
     * In-flight schema loads keyed like the schema store, so concurrent misses for the same identity
     * coalesce into one loader call (ParsedFooterCache pattern) while still weighing before admission.
     */
    private final ConcurrentHashMap<SchemaCacheKey, CompletableFuture<SchemaCacheEntry>> schemaInFlightLoads = new ConcurrentHashMap<>();

    /**
     * A resolve-registered promise that a dataset-level aggregate should be materialized once the
     * in-flight cold scan's reconcile proves every file of the set whole-file complete. Registered by
     * the resolver when the multi-file per-file aggregate comes back incomplete (the cold query);
     * fulfilled — sum of per-file row counts committed under the dataset key — only when EVERY path
     * folded to whole-file completeness in one reconcile with the expected mtime and config
     * fingerprint. A poisoned, incomplete, or mid-flight-modified file leaves the descriptor
     * unfulfilled: correct-or-miss, exactly like the per-file rail.
     */
    private record PendingDatasetAggregate(
        DatasetAggregateKey datasetKey,
        Map<String, Long> pathToMtimeMillis,
        String configFingerprint,
        Map<String, String> pathToReadConfig,
        Map<String, String> pathToVersion,
        String sourceType,
        String location,
        long registeredAtNanos
    ) {}

    /**
     * Bounded registry of pending dataset aggregates, insertion-ordered so overflow drops the oldest.
     * Bounded on TWO axes: descriptor count ({@link #MAX_PENDING_DATASET_AGGREGATES}) and total stored
     * paths across all descriptors ({@link #MAX_PENDING_TOTAL_PATHS}) — each descriptor copies a
     * path→mtime map for every file of its glob, so without the path budget 64 descriptors of
     * MAX_DISCOVERED_FILES-sized globs would pin unbounded coordinator heap outside any cache budget.
     * Guarded by its own monitor ({@code synchronized (pendingDatasetAggregates)}): registration is
     * per-resolve and fulfillment is per-reconcile, both rare, so a plain lock never contends.
     * Deliberately NOT a {@link CacheBuilder} cache: that offers a count bound or a weight bound but not
     * both at once, has no fulfill-then-remove semantics (a promise is consumed exactly once, not
     * evicted), and its {@code expireAfterWrite} would be the wrong clock for a register-before /
     * fulfill-after horizon (see {@link #PENDING_DATASET_AGGREGATE_TTL_NANOS}).
     */
    private static final int MAX_PENDING_DATASET_AGGREGATES = 64;
    private static final int MAX_PENDING_TOTAL_PATHS = 65_536;

    /**
     * Entry-count cap for the file-metadata cache. Unlike the schema and listing caches (byte-weighted,
     * variable-size values), a {@link FileMetadata} is two {@code long}s behind a small path key, so the
     * cache is bounded by count rather than bytes — no per-entry byte weigher. 100k tiny entries is a few
     * tens of MB worst case, and, being TTL-bounded by the listing TTL, the live set is normally far
     * smaller. Kept a constant rather than a cluster setting: no workload has needed to tune it, and a
     * public setting is a permanent support surface — it can be promoted to a setting later if a real need
     * appears.
     */
    private static final int FILE_METADATA_CACHE_MAX_ENTRIES = 100_000;
    private final LinkedHashMap<DatasetAggregateKey, PendingDatasetAggregate> pendingDatasetAggregates = new LinkedHashMap<>();

    /**
     * Pending-descriptor expiry horizon: a FIXED constant, long enough to comfortably outlive the longest
     * realistic cold scan (the promise is registered at resolve time, before the scan, and fulfilled at
     * reconcile time, after it). A stale promise costs nothing: the registry is tiny and doubly bounded,
     * and fulfillment re-validates every path's mtime and config fingerprint, so correctness never depends
     * on this horizon. It is only a heap-safety bound on abandoned promises (a query that failed mid-scan).
     */
    private static final long PENDING_DATASET_AGGREGATE_TTL_NANOS = TimeUnit.HOURS.toNanos(1);

    private final LongAdder datasetAggregateHits = new LongAdder();
    private final LongAdder datasetAggregateMisses = new LongAdder();
    private final LongAdder statsAggregateIncomplete = new LongAdder();
    private final LongAdder schemaFanOutRefused = new LongAdder();
    private final LongSupplier clockNanos;
    private final boolean expireCompleteListingsOnClock;
    private final long listingTtlNanos;
    @Nullable
    private volatile Consumer<Boolean> enabledChangeObserver;

    public ExternalSourceCacheService(Settings settings) {
        this(settings, System::nanoTime, false);
    }

    ExternalSourceCacheService(Settings settings, LongSupplier clockNanos) {
        this(settings, clockNanos, false);
    }

    /** Creates a cache service driven by the supplied nanosecond clock (intended for deterministic tests). */
    public ExternalSourceCacheService(Settings settings, LongSupplier clockNanos, boolean expireCompleteListingsOnClock) {
        this.clockNanos = Objects.requireNonNull(clockNanos);
        this.expireCompleteListingsOnClock = expireCompleteListingsOnClock;
        ByteSizeValue totalBudget = ExternalSourceCacheSettings.CACHE_SIZE.get(settings);
        this.maxTotalBytes = totalBudget.getBytes();
        this.enabled = ExternalSourceCacheSettings.CACHE_ENABLED.get(settings);

        TimeValue listingTtl = ExternalSourceCacheSettings.LISTING_TTL.get(settings);
        this.listingTtlNanos = listingTtl.nanos();
        // Zero is the documented way to turn the window off, and WeightedStore reads null as "no clock".
        TimeValue schemaTtlSetting = ExternalSourceCacheSettings.SCHEMA_TTL.get(settings);
        // Compare nanos, not millis: a sub-millisecond value rounds to zero millis and would silently remove
        // the clock instead of setting a very short one.
        TimeValue schemaTtl = schemaTtlSetting.nanos() == 0 ? null : schemaTtlSetting;

        // The statistics store is a NEW consumer, not a share of an existing one. Before the split those
        // bytes sat inside the schema record and were charged to the schema slice - but a COLD record never
        // carried SCAN-DERIVED ones (a columnar file's footer statistics do ride its schema record), and the
        // fan-out admission gate (SchemaFanOutAdmission#tryAdmit) sizes a whole glob against the schema budget
        // using exactly that cold record. So funding statistics out of the schema slice shrinks how many files
        // a dataset may have before NOTHING is cached for it, and the "entries are smaller now" argument buys
        // nothing at admission time.
        //
        // Schema and dataset-aggregate therefore keep the FRACTIONS they had before the split, not merely the
        // absolute bytes they happened to get at the default size. The difference matters: a cluster that pins
        // esql.external.cache.size in elasticsearch.yml never sees the default, so a carve that compensated by
        // raising the default would have silently cut that cluster's schema slice and its admission ceiling.
        // Statistics is funded from listing instead, which is the slice that can afford it - it expires on
        // LISTING_TTL and so is not long-lived capacity, where schema and statistics are identity-keyed and are
        // the warm path itself. At the default the raised CACHE_SIZE more than covers the smaller listing share:
        // every slice, listing included, is at least as large as it was before the split at every heap size.
        long schemaBudget = maxTotalBytes / 5;               // 20%: the fraction main used, so a pinned size is unchanged
        long statisticsBudget = maxTotalBytes * 3 / 20;      // 15%: new, carved from listing rather than from schema
        long datasetAggregateBudget = maxTotalBytes / 50;    // 2%: one row count per dataset, its own slice
        long totalListingBudget = maxTotalBytes - schemaBudget - statisticsBudget - datasetAggregateBudget; // 63%
        long listingBudget = totalListingBudget;
        // Each store refuses a single entry heavier than its own per-entry ceiling, so one oversized harvest
        // cannot admit-then-flush that store's working set. See WeightedStore#perEntryCeiling.

        // The schema and dataset-aggregate stores expire on write: identity already handles freshness, so the
        // clock only bounds reuse, and counting from the write means reads cannot postpone it.
        //
        // The statistics store takes no clock, and must not: one data source's scan re-puts a record another
        // one reads, so a clock here would restart on the wrong event.
        this.schemaStore = WeightedStore.of("schema_cache", schemaBudget, SchemaCacheEntry::estimatedBytes, schemaTtl);
        this.statisticsStore = WeightedStore.of("statistics_cache", statisticsBudget, StatisticsRecord::estimatedBytes, null);

        // A constant weigher: the value is one long behind a header, so this store's weight is its entry count
        // times DATASET_AGGREGATE_BYTES and nothing is walked per promote.
        // The aggregate expires on the LISTING clock, not the schema one. It is keyed by that listing's
        // file-set fingerprint, so the listing is the only clock the system already re-validates against, and
        // one row count folded from facts proven across a whole schema window should not then stand for a
        // second schema window of its own.
        this.datasetAggregateStore = WeightedStore.of(
            "dataset_aggregate_cache",
            datasetAggregateBudget,
            value -> DATASET_AGGREGATE_BYTES,
            listingTtl
        );

        // Freshness discovery, like the listing: it holds the CURRENT length and mtime, so it refreshes on the
        // listing's clock. Keyed by path and storage settings. No byte weigher -- entries are tiny and
        // fixed-size, so an entry count bounds it.
        this.fileMetadataCache = CacheBuilder.<FileMetadataCacheKey, FileMetadata>builder()
            .setMaximumWeight(FILE_METADATA_CACHE_MAX_ENTRIES)
            .setExpireAfterWrite(listingTtl)
            .build();

        this.listingStore = WeightedStore.of(
            "listing_cache",
            listingBudget,
            ListingCacheEntry::estimatedBytes,
            listingTtl,
            this::onListingHeapRemoved
        );
        this.prefixListingMaxEntryBytes = WeightedStore.perEntryCeiling(listingBudget / 4);
        for (int i = 0; i < pendingDiskTickets.length; i++) {
            pendingDiskTickets[i] = new HashMap<>();
        }
        this.listingInFlightCache = new InFlightCache<>(
            listingStore,
            k -> listingPartitionOf(datasetId(k)),
            this::inheritFollowerContext,
            (key, admitted) -> {
                if (admitted) {
                    CacheInsertionObserver.recordListingInserted();
                }
            },
            () -> enabled,
            v -> v instanceof CompleteListingEntry complete && isListingExpired(complete) == false,
            this::isCacheEntryExpired
        );
        this.listingInFlightCache.setAdmissionStrategy(this::admitListing);
        this.listingInFlightCache.setOnInvalidate(this::onListingInvalidate);

        logger.info(
            "External source cache initialized: total=[{}], schema=[{}], schemaMaxEntry=[{}], statistics=[{}], "
                + "statisticsMaxEntry=[{}], datasetAggregate=[{}], datasetAggregateMaxEntry=[{}], listing=[{}], "
                + "listingMaxEntry=[{}], prefixListingMaxEntry=[{}], fileMetadataMaxEntries=[{}], listingTTL=[{}]",
            totalBudget,
            ByteSizeValue.ofBytes(schemaBudget),
            ByteSizeValue.ofBytes(schemaStore.maxEntryBytes()),
            ByteSizeValue.ofBytes(statisticsBudget),
            ByteSizeValue.ofBytes(statisticsStore.maxEntryBytes()),
            ByteSizeValue.ofBytes(datasetAggregateBudget),
            ByteSizeValue.ofBytes(datasetAggregateStore.maxEntryBytes()),
            ByteSizeValue.ofBytes(listingBudget),
            ByteSizeValue.ofBytes(listingStore.maxEntryBytes()),
            ByteSizeValue.ofBytes(prefixListingMaxEntryBytes),
            FILE_METADATA_CACHE_MAX_ENTRIES,
            listingTtl
        );
    }

    private <T> ActionListener<T> inheritFollowerContext(ActionListener<T> listener) {
        return inheritFollowerContext(
            listener,
            captureThreadContext(),
            StorageRetryCancellation.captureContext(),
            CacheInsertionObserver.current()
        );
    }

    private static <T> ActionListener<T> inheritFollowerContext(
        ActionListener<T> listener,
        @Nullable Supplier<ThreadContext.StoredContext> storedContext,
        StorageRetryCancellation.ContextSnapshot callerContext,
        @Nullable CacheInsertionObserver callerObserver
    ) {
        ActionListener<T> wrapped = BudgetedStorageProvider.inheritGate(PlanningCpuTracker.inheritMeteredCpu(listener));
        return new ActionListener<>() {
            @Override
            public void onResponse(T response) {
                runWithOriginContext(storedContext, callerContext, callerObserver, () -> wrapped.onResponse(response));
            }

            @Override
            public void onFailure(Exception e) {
                runWithOriginContext(storedContext, callerContext, callerObserver, () -> wrapped.onFailure(e));
            }
        };
    }

    @Nullable
    private Supplier<ThreadContext.StoredContext> captureThreadContext() {
        ThreadContext current = this.threadContext;
        return current == null ? null : current.newRestorableContext(false);
    }

    private static void runWithOriginContext(
        @Nullable Supplier<ThreadContext.StoredContext> storedContext,
        StorageRetryCancellation.ContextSnapshot callerContext,
        @Nullable CacheInsertionObserver callerObserver,
        Runnable action
    ) {
        if (storedContext == null) {
            try (Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)) {
                callerContext.run(action);
            }
            return;
        }
        try (
            ThreadContext.StoredContext ignored = storedContext.get();
            Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)
        ) {
            callerContext.run(action);
        }
    }

    /**
     * Returns a cached schema entry or computes it via the loader. The loader is only invoked
     * on a cache miss. When the cache is disabled, the loader is called directly (bypassing the cache).
     * <p>
     * Loads are weighed before admission: an entry heavier than the schema store's per-entry ceiling is returned
     * to the caller (and any concurrent waiters) but not inserted, so it cannot flush the schema working
     * set. Concurrent misses for the same key coalesce into a single loader call via
     * {@link #schemaInFlightLoads} — the same shape as {@link ParsedFooterCache#getOrLoad}.
     */
    public SchemaCacheEntry getOrComputeSchema(SchemaCacheKey key, CacheLoader<SchemaCacheKey, SchemaCacheEntry> loader) throws Exception {
        if (enabled == false) {
            return loader.load(key);
        }
        SchemaCacheEntry cached = schemaStore.get(key);
        if (cached != null) {
            return cached;
        }

        CompletableFuture<SchemaCacheEntry> newLoad = new CompletableFuture<>();
        CompletableFuture<SchemaCacheEntry> inFlight = schemaInFlightLoads.putIfAbsent(key, newLoad);
        if (inFlight != null) {
            return awaitSchemaLoad(inFlight);
        }
        try {
            // Do not call schemaStore.get again here: a second miss would inflate
            // schema_cache.misses (Cache#get counts every absent lookup). A putSchema race in this
            // window is rare and at worst duplicates a load; putSchemaIfWithinCeiling still admits
            // or refuses the value we produce.
            SchemaCacheEntry loaded = loader.load(key);
            if (loaded == null) {
                throw new NullPointerException("schema loader returned null");
            }
            putSchemaIfWithinCeiling(key, loaded);
            newLoad.complete(loaded);
            return loaded;
        } catch (Exception e) {
            newLoad.completeExceptionally(e);
            throw e;
        } catch (Error e) {
            newLoad.completeExceptionally(e);
            throw e;
        } finally {
            schemaInFlightLoads.remove(key, newLoad);
        }
    }

    private static SchemaCacheEntry awaitSchemaLoad(CompletableFuture<SchemaCacheEntry> inFlight) throws Exception {
        try {
            return inFlight.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw ie;
            }
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw e;
        }
    }

    /**
     * Returns the cached {@code {length, mtime}} for a path, or computes it through the loader on a miss. The
     * loader asks storage, so an entry's residency here is how long that answer stands in for asking again; see
     * the clock in the constructor. With the cache disabled the loader runs every time.
     */
    public FileMetadata getOrComputeFileMetadata(FileMetadataCacheKey key, CacheLoader<FileMetadataCacheKey, FileMetadata> loader)
        throws Exception {
        if (enabled == false) {
            return loader.load(key);
        }
        return fileMetadataCache.computeIfAbsent(key, loader);
    }

    /**
     * Returns a cached schema entry, or {@code null} on a miss (or when the cache is disabled).
     * Unlike {@link #getOrComputeSchema}, this never invokes a loader — it is the peek half of the
     * async resolve path, which fetches on a miss without holding an executor thread and then stores
     * the result via {@link #putSchema}. That peek/put path does not coalesce: two concurrent misses for
     * the same key may both fetch. Prefer {@link #getOrComputeSchema} when coalescing matters.
     */
    public SchemaCacheEntry getSchemaIfPresent(SchemaCacheKey key) {
        if (enabled == false) {
            return null;
        }
        return schemaStore.get(key);
    }

    /**
     * Stores a schema entry. No-op when the cache is disabled. Pairs with {@link #getSchemaIfPresent}.
     * Entries heavier than the schema store's per-entry ceiling are not retained; any existing mapping for
     * {@code key} is invalidated so warm stats cannot go stale after an oversized enrichment.
     */
    public void putSchema(SchemaCacheKey key, SchemaCacheEntry entry) {
        if (enabled == false) {
            return;
        }
        putSchemaIfWithinCeiling(key, entry);
    }

    /** Byte budget of the per-file schema cache (one fifth of the external cache, as before the split), or {@code 0} when disabled. */
    public long schemaBudget() {
        return enabled ? schemaStore.budgetBytes() : 0L;
    }

    /** Current retained byte weight of the listing cache, or {@code 0} when disabled. */
    public long listingWeightBytes() {
        return enabled ? listingStore.weightBytes() : 0L;
    }

    /** Byte budget of the listing cache, or {@code 0} when disabled. */
    public long listingBudgetBytes() {
        return enabled ? listingStore.budgetBytes() : 0L;
    }

    /** Current retained byte weight of the per-file schema cache, or {@code 0} when disabled. */
    public long schemaWeightBytes() {
        return enabled ? schemaStore.weightBytes() : 0L;
    }

    /**
     * Inserts into the schema store only when {@code entry} fits under the schema store's per-entry ceiling.
     * Every schema write site must go through this (or an equivalent check) — admit-then-invalidate would
     * briefly charge the full weight and flush the LRU tail before discarding the oversized entry.
     * <p>
     * When the new entry is over the ceiling, any existing mapping for {@code key} is invalidated. Leaving
     * the previous smaller entry would serve stale warm MIN/MAX after an enrichment that grew past the
     * ceiling; correct-or-miss (re-scan) is required instead.
     */
    private void putSchemaIfWithinCeiling(SchemaCacheKey key, SchemaCacheEntry entry) {
        Cache.PutResult result = schemaStore.putIfWithinCeilingWithResult(key, entry);
        if (result.wasAbsent() && result.retained()) {
            CacheInsertionObserver.recordSchemaInserted();
        }
    }

    /** Test-only: registers a callback fired right after a follower attaches to an in-flight listing load. */
    public void setOnListingWaiterSubscribedForTests(@Nullable Consumer<ListingCacheKey> hook) {
        listingInFlightCache.setOnAsyncWaiterSubscribedForTests(hook);
    }

    /**
     * Returns the dataset-level aggregate stats stored under {@code key} (see
     * {@link DatasetAggregateKey}), or {@code null} on a miss. The map carries only
     * dataset-INDEPENDENT-of-declaration keys — today just {@code _stats.row_count} — never per-column
     * stats, so serving it can never leak a wrongly-normalized MIN/MAX (those keep re-scanning until the
     * per-file rail serves them). It lives in its own store, so per-file churn
     * can no longer evict it. Does NOT touch the hit/miss counters — those are resolver-driven at the serve
     * decision (see {@link #recordDatasetAggregateHit} / {@link #recordDatasetAggregateMiss}).
     */
    @Nullable
    public Map<String, Object> getDatasetAggregate(DatasetAggregateKey key) {
        if (enabled == false || key == null) {
            return null;
        }
        // Cache.get() promotes the entry to the LRU head, so a hot dataset stays resident against eviction. It
        // does not touch the write time, so this read does not extend the window the store expires on, which is
        // the point of counting from the write rather than the access.
        DatasetAggregate aggregate = datasetAggregateStore.get(key);
        return aggregate == null ? null : aggregate.asStatistics();
    }

    /**
     * Stores the dataset-level row-count aggregate for one resolved file set into the
     * dataset-aggregate store. The value is a {@link DatasetAggregate} — one {@code long} — so this
     * store's weight is its entry count times a constant, and nothing a per-file contribution carries can
     * be represented in it.
     */
    public void putDatasetAggregate(DatasetAggregateKey key, long rowCount) {
        if (enabled == false || key == null || rowCount < 0) {
            return;
        }
        if (DATASET_AGGREGATE_BYTES > datasetAggregateStore.maxEntryBytes()) {
            // The ceiling is below one aggregate: refuse, and drop any entry already at this address so a
            // tightened budget cannot leave a resident value the ceiling now forbids.
            datasetAggregateStore.invalidate(key);
            return;
        }
        datasetAggregateStore.put(key, new DatasetAggregate(rowCount));
    }

    /**
     * Registers a {@link PendingDatasetAggregate} promise for the reconcile of the in-flight cold scan
     * to fulfill. Doubly bounded ({@value #MAX_PENDING_DATASET_AGGREGATES} descriptors /
     * {@value #MAX_PENDING_TOTAL_PATHS} total stored paths, oldest dropped) and expired on
     * {@link #PENDING_DATASET_AGGREGATE_TTL_NANOS}, so an abandoned promise (query failed, scan
     * partial) costs nothing. Re-registering the same dataset key replaces the previous promise
     * (same content, refreshed clock).
     * <p>
     * {@code expectedFileCount} is the resolved listing's file COUNT (a multiset count: a
     * comma-separated source list can name the same file twice, and the scan then counts its rows
     * twice). {@code pathToMtimeMillis} is a map and therefore deduplicates; when the two disagree the
     * promise-side sum over unique paths would publish an undercount relative to the scan, so
     * registration is refused — the dataset stays on the re-scan path (correct-or-miss).
     * <p>
     * {@code pathToVersion} holds the listed object versions, where known: a rewrite can keep a file's mtime and size,
     * and so the set's key, so only the version tells the listed file from its successor.
     */
    public void registerPendingDatasetAggregate(
        DatasetAggregateKey datasetKey,
        Map<String, Long> pathToMtimeMillis,
        int expectedFileCount,
        String configFingerprint,
        Map<String, String> pathToReadConfig,
        Map<String, String> pathToVersion,
        String sourceType,
        String location
    ) {
        if (enabled == false || datasetKey == null || pathToMtimeMillis == null || pathToMtimeMillis.size() < 2) {
            return;
        }
        if (pathToMtimeMillis.size() != expectedFileCount) {
            // Duplicate paths in the listing — a unique-path sum would undercount the multiset scan. Same
            // guard as ExternalSourceResolver#listingPathsAreDistinct on the write-through rail, encoded
            // here as size-vs-count because the map has already deduplicated.
            return;
        }
        if (pathToMtimeMillis.size() > MAX_PENDING_TOTAL_PATHS) {
            return; // one glob beyond the whole registry's path budget — safe-miss rather than pin the heap
        }
        PendingDatasetAggregate pending = new PendingDatasetAggregate(
            datasetKey,
            Map.copyOf(pathToMtimeMillis),
            configFingerprint,
            pathToReadConfig == null ? Map.of() : Map.copyOf(pathToReadConfig),
            pathToVersion == null ? Map.of() : Map.copyOf(pathToVersion),
            sourceType,
            location,
            System.nanoTime()
        );
        synchronized (pendingDatasetAggregates) {
            pendingDatasetAggregates.remove(datasetKey); // re-insert at tail so eviction order tracks freshness
            pendingDatasetAggregates.put(datasetKey, pending);
            Iterator<PendingDatasetAggregate> it = pendingDatasetAggregates.values().iterator();
            int totalPaths = 0;
            for (PendingDatasetAggregate p : pendingDatasetAggregates.values()) {
                totalPaths += p.pathToMtimeMillis().size();
            }
            while ((pendingDatasetAggregates.size() > MAX_PENDING_DATASET_AGGREGATES || totalPaths > MAX_PENDING_TOTAL_PATHS)
                && it.hasNext()) {
                PendingDatasetAggregate evicted = it.next();
                if (evicted == pending) {
                    break; // never evict the entry just registered; both bounds are already satisfied for it alone
                }
                totalPaths -= evicted.pathToMtimeMillis().size();
                it.remove();
            }
        }
    }

    /**
     * Counts a resolve whose per-file stats aggregate came back incomplete (observability). Only
     * aggregate-QUALIFYING resolves are counted (multi-file, text-format, file-set-fingerprint-bearing,
     * cacheable provider): the caller sits after the {@code datasetKey == null} early-return in
     * {@code ExternalSourceResolver#applyDatasetAggregate}, so non-qualifying incompletes never reach it.
     * <p>
     * Today {@code stats_aggregate.incomplete == dataset_aggregate.hits + dataset_aggregate.misses}
     * exactly (every incomplete then resolves to precisely one of hit/miss on the same needed path). Kept
     * as its own counter so the "the per-file merge was incomplete" signal survives a future serve path
     * that grows a third outcome and breaks that identity.
     */
    public void recordStatsAggregateIncomplete() {
        statsAggregateIncomplete.increment();
    }

    /**
     * Counts a schema fan-out whose entries were refused: the listing's file count times the first entry's
     * size overran {@link #schemaBudget}, so none of the gather's entries will be retained. One increment per
     * gather, because the verdict is taken once and latched.
     * <p>
     * Reported because the verdict now forks the read path, not just the cache: a refused fan-out is one of
     * the conditions that licenses the resolver to stop reading per-file metadata (see
     * {@code ExternalSourceResolver#remainingReadsBuyNothing}), and the budget it was compared against is
     * already reported as {@code schema_budget_bytes}.
     * <p>
     * This map has no REST surface today - every caller of {@link #usageStats()} is a test - so the counter
     * serves tests, and the DEBUG line at the refusal site is what a running node offers.
     */
    public void recordSchemaFanOutRefused() {
        schemaFanOutRefused.increment();
    }

    /**
     * Counts a dataset-aggregate fallback that was NEEDED (the per-file merge came back incomplete) AND
     * PRESENT — i.e. the memoized aggregate was actually served. Resolver-driven and symmetric with
     * {@link #recordDatasetAggregateMiss} so that {@code hits / (hits + misses)} is a true fallback hit
     * rate over the resolves that actually needed the aggregate.
     */
    public void recordDatasetAggregateHit() {
        datasetAggregateHits.increment();
    }

    /**
     * Counts a dataset-aggregate fallback that was NEEDED (the per-file merge came back incomplete) but
     * ABSENT. Deliberately resolver-driven rather than incremented inside {@link #getDatasetAggregate}:
     * every multi-file resolve prefetches the aggregate — including healthy warm resolves whose per-file
     * merge succeeds and never consumes it — so a get-side counter would count non-events. Its hit twin
     * ({@link #recordDatasetAggregateHit}) is counted at the same serve decision, so the two share a
     * denominator (resolves that needed the fallback) and their ratio is meaningful.
     */
    public void recordDatasetAggregateMiss() {
        datasetAggregateMisses.increment();
    }

    static int listingPartitionOf(List<String> datasetId) {
        return datasetId.hashCode() & (InFlightCache.NUM_PARTITIONS - 1);
    }

    /**
     * Attaches an optional borrowed {@link DiskSlabByteCache} backing SSD spill and fallback reads for
     * complete file listings. Passing {@code null} leaves baseline heap-only behavior unchanged.
     * Ownership stays with the caller ({@code DataSourceModule}); this service never closes it.
     */
    public void attachDiskByteCache(@Nullable DiskSlabByteCache diskByteCache) {
        attachDiskByteCache(diskByteCache, () -> Integer.MAX_VALUE);
    }

    /**
     * Attaches an optional borrowed {@link DiskSlabByteCache} and the live {@code maxDiscoveredFiles}
     * cap enforced before allocating decoded listing arrays.
     */
    public void attachDiskByteCache(@Nullable DiskSlabByteCache diskByteCache, IntSupplier maxDiscoveredFiles) {
        attachDiskByteCache(diskByteCache, maxDiscoveredFiles, null);
    }

    /**
     * Attaches an optional borrowed {@link DiskSlabByteCache}, the live {@code maxDiscoveredFiles}
     * cap enforced before allocating decoded listing arrays, and the node {@link ThreadContext}
     * captured and restored around async SSD fallback origin initiation and listener completions.
     */
    public void attachDiskByteCache(
        @Nullable DiskSlabByteCache diskByteCache,
        IntSupplier maxDiscoveredFiles,
        @Nullable ThreadContext threadContext
    ) {
        this.diskByteCache = diskByteCache;
        this.maxDiscoveredFilesForDecode = Objects.requireNonNull(maxDiscoveredFiles, "maxDiscoveredFiles");
        this.threadContext = threadContext;
    }

    // Visible for testing
    void setListingDecodeBudgetForTests(CompactListingCodec.DecodeBudget budget) {
        this.listingDecodeBudget = Objects.requireNonNull(budget);
    }

    // Visible for testing
    void setBeforeSsdDecodeHandoffForTests(@Nullable Runnable hook) {
        this.beforeSsdDecodeHandoffForTests = hook;
    }

    // Visible for testing
    static Object listingDiskKeyForTests(ListingCacheKey key) {
        return new ListingDiskKey(key);
    }

    // Visible for testing
    long listingSpillsQueuedForTests() {
        return listingSpillsQueuedForTests.sum();
    }

    private boolean isDiskSpillActive() {
        return enabled && diskByteCache != null;
    }

    /** Namespaces listing spill entries so shared-ring invalidation never touches footer/range keys. */
    record ListingDiskKey(ListingCacheKey key) {}

    /**
     * Returns a cached file listing or stores the provided one. The loader is only invoked
     * on a cache miss. When the cache is disabled, the loader is called directly (bypassing the cache).
     */
    public FileList getOrComputeListing(ListingCacheKey key, CacheLoader<ListingCacheKey, FileList> loader) throws Exception {
        return getOrComputeListing(key, loader, () -> false);
    }

    public FileList getOrComputeListing(ListingCacheKey key, CacheLoader<ListingCacheKey, FileList> loader, BooleanSupplier cancelled)
        throws Exception {
        if (enabled == false) {
            return loader.load(key);
        }
        return ((CompleteListingEntry) listingInFlightCache.getOrLoadSync(key, k -> loadListingSync(k, loader, cancelled), cancelled))
            .fileList();
    }

    /**
     * Async variant of {@link #getOrComputeListing} with in-flight coalescing: concurrent cold misses for
     * the same key share one {@code compute} invocation rather than each spawning a separate fan-out.
     */
    public void getOrComputeListingAsync(
        ListingCacheKey key,
        Consumer<ActionListener<FileList>> compute,
        ActionListener<FileList> listener
    ) {
        if (enabled == false) {
            compute.accept(listener);
            return;
        }
        listingInFlightCache.getOrLoad(
            key,
            c -> loadListingAsync(key, compute, c),
            listener.safeMap(e -> ((CompleteListingEntry) e).fileList())
        );
    }

    private CompleteListingEntry loadListingSync(
        ListingCacheKey key,
        CacheLoader<ListingCacheKey, FileList> loader,
        BooleanSupplier cancelled
    ) throws Exception {
        DiskSlabByteCache cache = this.diskByteCache;
        if (cache != null && enabled) {
            long capturedGen = listingInFlightCache.captureGeneration(key);
            DiskSlabByteCache.ReadLease lease = cache.tryAcquireMetadataRead(new ListingDiskKey(key));
            if (lease != null) {
                if (cancelled.getAsBoolean()) {
                    lease.close();
                    throw new TaskCancelledException("Listing cancelled");
                }
                ExpiringListingEntry hit = decodeLease(cache, lease, maxDiscoveredFilesForDecode.getAsInt(), cancelled);
                if (hit != null) {
                    Runnable hook = beforeSsdDecodeHandoffForTests;
                    if (hook != null) {
                        hook.run();
                    }
                    if (cancelled.getAsBoolean()) {
                        throw new TaskCancelledException("Listing cancelled");
                    }
                    if (isSsdHitStillValid(cache, lease, key, capturedGen, hit)) {
                        return hit;
                    }
                }
            }
        }
        return newCompleteListingEntry(loader.load(key));
    }

    private void loadListingAsync(
        ListingCacheKey key,
        Consumer<ActionListener<FileList>> compute,
        ActionListener<ListingCacheEntry> innerListener
    ) {
        DiskSlabByteCache cache = this.diskByteCache;
        if (cache == null || enabled == false) {
            compute.accept(innerListener.map(this::newCompleteListingEntry));
            return;
        }
        long capturedGen = listingInFlightCache.captureGeneration(key);
        DiskSlabByteCache.ReadLease lease = cache.tryAcquireMetadataRead(new ListingDiskKey(key));
        if (lease == null) {
            compute.accept(innerListener.map(this::newCompleteListingEntry));
            return;
        }
        BooleanSupplier cancelled = StorageRetryCancellation.current();
        StorageRetryCancellation.ContextSnapshot callerContext = StorageRetryCancellation.captureContext();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();
        Supplier<ThreadContext.StoredContext> storedContext = captureThreadContext();
        ActionListener<ListingCacheEntry> wrapped = inheritFollowerContext(innerListener, storedContext, callerContext, callerObserver);
        AtomicBoolean finished = new AtomicBoolean();
        DiskSlabByteCache.ReadTask readTask = new DiskSlabByteCache.ReadTask() {
            @Override
            public void run() {
                if (finished.compareAndSet(false, true) == false) {
                    return;
                }
                if (cache.isClosed()) {
                    lease.close();
                    wrapped.onFailure(new IOException("disk cache closed"));
                    return;
                }
                runWithOriginContext(storedContext, callerContext, callerObserver, () -> {
                    ExpiringListingEntry hit;
                    try {
                        hit = decodeLease(cache, lease, maxDiscoveredFilesForDecode.getAsInt(), cancelled);
                    } catch (TaskCancelledException e) {
                        wrapped.onFailure(e);
                        return;
                    } catch (Throwable t) {
                        logger.debug("unexpected error decoding spilled listing for key [{}]", key, t);
                        hit = null;
                    }
                    if (hit != null) {
                        Runnable hook = beforeSsdDecodeHandoffForTests;
                        if (hook != null) {
                            hook.run();
                        }
                        if (cancelled != null && cancelled.getAsBoolean()) {
                            wrapped.onFailure(new TaskCancelledException("Listing cancelled"));
                            return;
                        }
                        if (isSsdHitStillValid(cache, lease, key, capturedGen, hit)) {
                            wrapped.onResponse(hit);
                            return;
                        }
                    }
                    try {
                        compute.accept(wrapped.map(ExternalSourceCacheService.this::newCompleteListingEntry));
                    } catch (Throwable t) {
                        wrapped.onFailure(t instanceof Exception ex ? ex : new RuntimeException(t));
                    }
                });
            }

            @Override
            public void abort() {
                if (finished.compareAndSet(false, true)) {
                    lease.close();
                    wrapped.onFailure(new IOException("disk cache closed"));
                }
            }
        };
        try {
            cache.submitRead(readTask);
        } catch (RejectedExecutionException e) {
            if (cache.isClosed()) {
                readTask.abort();
            } else if (finished.compareAndSet(false, true)) {
                lease.close();
                runWithOriginContext(
                    storedContext,
                    callerContext,
                    callerObserver,
                    () -> compute.accept(wrapped.map(this::newCompleteListingEntry))
                );
            }
        }
    }

    private boolean isSsdHitStillValid(
        DiskSlabByteCache cache,
        DiskSlabByteCache.ReadLease lease,
        ListingCacheKey key,
        long capturedGen,
        ExpiringListingEntry hit
    ) {
        return enabled
            && diskByteCache == cache
            && isListingExpired(hit) == false
            && cache.isLeaseCurrent(lease)
            && listingInFlightCache.captureGeneration(key) == capturedGen;
    }

    @Nullable
    private ExpiringListingEntry decodeLease(
        DiskSlabByteCache cache,
        DiskSlabByteCache.ReadLease lease,
        int maxFiles,
        @Nullable BooleanSupplier cancelled
    ) {
        try (DiskSlabByteCache.VerifiedChunkReader reader = cache.openChunkReader(lease)) {
            boolean hasExpiry = lease.hasExpiry();
            long expiresAt = lease.expiresAtNanos();
            long ticket = lease.ticket();
            if (hasExpiry && clockNanos.getAsLong() - expiresAt >= 0L) {
                return null;
            }
            CompactListingCodec.ByteSource source = (dst, off, len) -> {
                if (cancelled != null && cancelled.getAsBoolean()) {
                    throw new TaskCancelledException("Listing cancelled");
                }
                return reader.read(ByteBuffer.wrap(dst, off, len));
            };
            FileList decoded = CompactListingCodec.readFrom(source, reader.totalLength(), maxFiles, listingDecodeBudget);
            if (reader.verifyExactEofAndCrc() == false) {
                return null;
            }
            if (hasExpiry && clockNanos.getAsLong() - expiresAt >= 0L) {
                return null;
            }
            if (cancelled != null && cancelled.getAsBoolean()) {
                throw new TaskCancelledException("Listing cancelled");
            }
            return new ExpiringListingEntry(decoded, expiresAt, hasExpiry, ticket, true, reader.totalLength());
        } catch (TaskCancelledException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            logger.debug("failed to decode spilled listing from disk slab; treating as cache miss", e);
            return null;
        }
    }

    private CompleteListingEntry newCompleteListingEntry(FileList fileList) {
        boolean spillActive = isDiskSpillActive();
        if ((expireCompleteListingsOnClock || spillActive) && listingTtlNanos > 0L) {
            int encodedLength = spillActive ? CompactListingCodec.computeEncodedLength(fileList) : -1;
            return new ExpiringListingEntry(
                fileList,
                clockNanos.getAsLong() + listingTtlNanos,
                true,
                nextSpillTicket.incrementAndGet(),
                false,
                encodedLength
            );
        }
        return new OrdinaryListingEntry(fileList);
    }

    private boolean isServableListing(ListingCacheEntry entry) {
        return entry instanceof CompleteListingEntry complete && isListingExpired(complete) == false;
    }

    private boolean admitListing(ListingCacheKey key, ListingCacheEntry value, @Nullable ListingCacheEntry existing, long partitionGen) {
        if ((value instanceof CompleteListingEntry) == false) {
            Cache.PutResult putResult = listingStore.putWithResult(key, value);
            boolean admitted = putResult.retained()
                && (putResult.wasAbsent() || (existing != null && isServableListing(existing) == false));
            if (admitted) {
                CacheInsertionObserver.recordListingInserted();
            }
            return true;
        }
        CompleteListingEntry complete = (CompleteListingEntry) value;
        if (isListingExpired(complete)) {
            return false;
        }
        DiskSlabByteCache cache = this.diskByteCache;
        if (cache == null || enabled == false) {
            Cache.PutResult putResult = listingStore.putWithResult(key, complete);
            boolean admitted = putResult.retained()
                && (putResult.wasAbsent() || (existing != null && isServableListing(existing) == false));
            if (admitted) {
                CacheInsertionObserver.recordListingInserted();
            }
            return true;
        }
        ExpiringListingEntry expiring;
        if (complete instanceof ExpiringListingEntry e) {
            expiring = e;
        } else {
            boolean hasExpiry = listingTtlNanos > 0L;
            long deadline = hasExpiry ? clockNanos.getAsLong() + listingTtlNanos : 0L;
            expiring = new ExpiringListingEntry(complete.fileList(), deadline, hasExpiry, nextSpillTicket.incrementAndGet(), false, -1);
        }
        if (expiring.fromSsd()) {
            if (expiring.estimatedBytes() <= listingStore.maxEntryBytes()) {
                expiring.markAdmitted(partitionGen);
                Cache.PutResult putResult = listingStore.putWithResult(key, expiring);
                boolean admitted = putResult.retained()
                    && (putResult.wasAbsent() || (existing != null && isServableListing(existing) == false));
                if (admitted) {
                    CacheInsertionObserver.recordListingInserted();
                }
                return putResult.retained();
            }
            // Oversize SSD hit: serve without rewriting the same slot or evicting heap.
            return true;
        }
        ExpiringListingEntry stamped = expiring.ticket() > 0L
            ? expiring
            : new ExpiringListingEntry(
                expiring.fileList(),
                expiring.expiresAtNanos(),
                expiring.hasExpiry(),
                nextSpillTicket.incrementAndGet(),
                false,
                expiring.encodedLength()
            );
        int p = listingInFlightCache.partitionIndexOf(key);
        cache.invalidate(new ListingDiskKey(key));
        pendingDiskTickets[p].remove(key);
        stamped.markAdmitted(partitionGen);
        if (stamped.estimatedBytes() <= listingStore.maxEntryBytes()) {
            Cache.PutResult putResult = listingStore.putWithResult(key, stamped);
            boolean admitted = putResult.retained()
                && (putResult.wasAbsent() || (existing != null && isServableListing(existing) == false));
            if (admitted) {
                CacheInsertionObserver.recordListingInserted();
            }
            return putResult.retained();
        }
        boolean queued = tryEnqueueSpill(cache, key, stamped, partitionGen, true);
        if (queued) {
            listingStore.invalidate(key);
        }
        return queued;
    }

    private void onListingHeapRemoved(RemovalNotification<ListingCacheKey, ListingCacheEntry> notification) {
        if (notification.getRemovalReason() != RemovalNotification.RemovalReason.EVICTED) {
            return;
        }
        if ((notification.getValue() instanceof ExpiringListingEntry) == false) {
            return;
        }
        ExpiringListingEntry entry = (ExpiringListingEntry) notification.getValue();
        long admittedGen = entry.admittedPartitionGeneration();
        if (entry.ticket() <= 0L || admittedGen < 0L || enabled == false || isListingExpired(entry)) {
            return;
        }
        DiskSlabByteCache cache = this.diskByteCache;
        if (cache == null) {
            return;
        }
        ListingCacheKey key = notification.getKey();
        if (entry.fromSsd() && cache.hasLiveSlotWithTicketAtLeast(new ListingDiskKey(key), entry.ticket())) {
            return;
        }
        tryEnqueueSpill(cache, key, entry, admittedGen, false);
    }

    private boolean tryEnqueueSpill(
        DiskSlabByteCache cache,
        ListingCacheKey key,
        ExpiringListingEntry entry,
        long capturedGen,
        boolean freshPublish
    ) {
        if (isListingExpired(entry)) {
            return false;
        }
        int exactLen = entry.encodedLength();
        if (exactLen <= 0 || exactLen > cache.metaMaxEntryBytes()) {
            return false;
        }
        ListingDiskKey diskKey = new ListingDiskKey(key);
        int p = listingInFlightCache.partitionIndexOf(key);
        long ticket = entry.ticket();
        boolean hasExpiry = entry.hasExpiry();
        long expiresAt = entry.expiresAtNanos();
        DiskSlabByteCache.PublishAction publishAction = new DiskSlabByteCache.PublishAction() {
            @Override
            public void publish(Runnable commit) {
                listingInFlightCache.runInPartition(key, () -> {
                    try {
                        if (enabled == false || diskByteCache != cache || isListingExpired(entry)) {
                            return;
                        }
                        listingInFlightCache.runInPartitionIfGeneration(key, capturedGen, () -> {
                            ListingCacheEntry cur = listingStore.cache().getIfCompleted(key);
                            if (cur instanceof ExpiringListingEntry curExp && curExp.ticket() > ticket) {
                                return false;
                            }
                            Long pending = pendingDiskTickets[p].get(key);
                            if (pending != null && pending > ticket) {
                                return false;
                            }
                            commit.run();
                            return true;
                        });
                    } finally {
                        if (freshPublish) {
                            pendingDiskTickets[p].remove(key, ticket);
                        }
                    }
                });
            }

            @Override
            public void onAborted() {
                if (freshPublish) {
                    listingInFlightCache.runInPartition(key, () -> pendingDiskTickets[p].remove(key, ticket));
                }
            }
        };
        boolean queued = cache.offerStreamingAsync(
            diskKey,
            exactLen,
            entry.producerHeapBytes(),
            hasExpiry,
            expiresAt,
            ticket,
            publishAction,
            sink -> CompactListingCodec.writeTo(entry.fileList(), sink::write)
        );
        if (queued) {
            listingSpillsQueuedForTests.increment();
            if (freshPublish) {
                pendingDiskTickets[p].put(key, ticket);
            }
        }
        return queued;
    }

    private void onListingInvalidate(Predicate<ListingCacheKey> partMatch, int partition) {
        pendingDiskTickets[partition].keySet().removeIf(partMatch);
        DiskSlabByteCache cache = this.diskByteCache;
        if (cache != null) {
            cache.invalidateMatching(k -> k instanceof ListingDiskKey lk && partMatch.test(lk.key()));
        }
    }

    public long captureListingGeneration(ListingCacheKey key) {
        return listingInFlightCache.captureGeneration(key);
    }

    // Visible for testing
    long listingMaxEntryBytes() {
        return listingStore.maxEntryBytes();
    }

    /**
     * Stores {@code listing} at {@code key} only when that address is idle and empty (no active sync or async
     * flight and no completed resident entry) at {@code expectedGeneration}. A later arrival while a leader is in
     * flight joins that leader rather than reading the alias. No-op when the cache is disabled.
     */
    public void publishListingIfAbsent(ListingCacheKey key, FileList listing, long expectedGeneration) {
        if (enabled) {
            listingInFlightCache.offerIfIdle(key, newCompleteListingEntry(listing), expectedGeneration);
        }
    }

    /**
     * Compacts and stores a terminal page-1 listing at {@code key} when caps, entry ceiling, and the
     * generation/idle fences all hold.
     */
    public boolean publishListingIfAbsent(
        ListingCacheKey key,
        List<StorageEntry> entries,
        long expectedGeneration,
        long listedSoFar,
        int maxDiscoveredFiles,
        int maxListedObjects,
        Function<List<StorageEntry>, FileList> compactor
    ) {
        if (enabled == false
            || key == null
            || expectedGeneration < 0
            || entries == null
            || withinListingAdmissionCaps(entries.size(), listedSoFar, maxDiscoveredFiles, maxListedObjects) == false) {
            return false;
        }
        CompleteListingEntry entry = newCompleteListingEntry(compactor.apply(entries));
        if (isDiskSpillActive() == false && entry.estimatedBytes() > listingStore.maxEntryBytes()) {
            return false;
        }
        return listingInFlightCache.offerIfIdle(key, entry, expectedGeneration);
    }

    /**
     * Returns {@code key}'s cached listing if completed and unexpired, or {@code null} without stats or waiting on its sampled future;
     * a concurrent {@code Cache.put} replacing a sync load in the same segment still holds that segment's write lock.
     */
    @Nullable
    public FileList getListingIfPresent(ListingCacheKey key) {
        if (enabled == false) {
            return null;
        }
        return listingStore.cache().getIfCompleted(key) instanceof CompleteListingEntry entry && isListingExpired(entry) == false
            ? entry.fileList()
            : null;
    }

    /**
     * Returns {@code key}'s completed, unexpired listing if present and accepted by {@code accept},
     * touching LRU and recording a cache hit only when the exact validated entry is still resident.
     * Returns {@code null} on miss, expiry, rejection, concurrent replacement/invalidation, or
     * disabled cache without waiting on in-flight loads.
     */
    @Nullable
    public FileList getListingIfMatching(ListingCacheKey key, Predicate<FileList> accept) {
        if (enabled == false) {
            return null;
        }
        if (listingStore.cache().getIfCompleted(key) instanceof CompleteListingEntry entry && isListingExpired(entry) == false) {
            FileList fileList = entry.fileList();
            if (accept.test(fileList)
                && isListingExpired(entry) == false
                && listingStore.get(key) == entry
                && isListingExpired(entry) == false) {
                return fileList;
            }
        }
        return null;
    }

    private boolean isListingExpired(CompleteListingEntry entry) {
        return entry instanceof ExpiringListingEntry expiring
            && expiring.hasExpiry()
            && clockNanos.getAsLong() - expiring.expiresAtNanos() >= 0L;
    }

    private boolean isCacheEntryExpired(ListingCacheEntry entry) {
        return switch (entry) {
            case CompleteListingEntry complete -> isListingExpired(complete);
            case PrefixListingEntry prefix -> isExpired(prefix);
        };
    }

    static final long LISTING_ENTRY_SHALLOW_BYTES = 24L;

    sealed interface ListingCacheEntry permits CompleteListingEntry, PrefixListingEntry {
        long estimatedBytes();
    }

    /** Cache-private complete listing entry; only {@link ExpiringListingEntry} stores an inherited chain deadline and wrapper weight. */
    sealed interface CompleteListingEntry extends ListingCacheEntry permits OrdinaryListingEntry, ExpiringListingEntry {
        FileList fileList();
    }

    record OrdinaryListingEntry(FileList fileList) implements CompleteListingEntry {
        OrdinaryListingEntry {
            Objects.requireNonNull(fileList, "null listing");
        }

        @Override
        public long estimatedBytes() {
            return fileList.estimatedBytes();
        }
    }

    static final class ExpiringListingEntry implements CompleteListingEntry {
        private final FileList fileList;
        private final long expiresAtNanos;
        private final boolean hasExpiry;
        private final long ticket;
        private final boolean fromSsd;
        private final int encodedLength;
        private volatile long admittedPartitionGeneration = -1L;

        ExpiringListingEntry(FileList fileList, long expiresAtNanos) {
            this(fileList, expiresAtNanos, true, 0L, false, -1);
        }

        ExpiringListingEntry(FileList fileList, long expiresAtNanos, boolean hasExpiry, long ticket, boolean fromSsd, int encodedLength) {
            this.fileList = Objects.requireNonNull(fileList, "null listing");
            this.expiresAtNanos = expiresAtNanos;
            this.hasExpiry = hasExpiry;
            this.ticket = ticket;
            this.fromSsd = fromSsd;
            this.encodedLength = encodedLength;
        }

        @Override
        public FileList fileList() {
            return fileList;
        }

        long expiresAtNanos() {
            return expiresAtNanos;
        }

        boolean hasExpiry() {
            return hasExpiry;
        }

        long ticket() {
            return ticket;
        }

        boolean fromSsd() {
            return fromSsd;
        }

        int encodedLength() {
            return encodedLength;
        }

        long producerHeapBytes() {
            long base = saturatingAdd(LISTING_ENTRY_SHALLOW_BYTES, fileList.planningBytes());
            return saturatingAdd(base, fileList.listingWarningBytes());
        }

        private static long saturatingAdd(long a, long b) {
            long sum = a + b;
            if (((a ^ sum) & (b ^ sum)) < 0L) {
                return Long.MAX_VALUE;
            }
            return sum;
        }

        long admittedPartitionGeneration() {
            return admittedPartitionGeneration;
        }

        void markAdmitted(long partitionGeneration) {
            this.admittedPartitionGeneration = partitionGeneration;
        }

        @Override
        public long estimatedBytes() {
            return LISTING_ENTRY_SHALLOW_BYTES + fileList.estimatedBytes();
        }
    }

    /**
     * Immutable cached prefix of a paged listing.
     * <p>
     * Fence invariant: every event that can make a dataset's cached listing stale removes that dataset's
     * resident {@code PrefixListingEntry} under its partition monitor ({@code invalidateListings},
     * {@code invalidateListingsAt}, token-rejection invalidation, {@code clearAll}, and complete-listing
     * publication). {@code chainId} values are strictly monotonic ({@code > 0}) and never reused (never
     * reset on {@link #clearAll()} or {@link #setEnabled(boolean)}). Once a chain leaves the store, no
     * walker can extend it or invalidate through it.
     * <p>
     * Freshness invariant: {@code expiresAtNanos} is stamped once when the head is admitted and copied
     * verbatim onto tail extensions, so appending a tail never renews the head's TTL. Entries past
     * {@code expiresAtNanos} are rejected by {@link #getPrefixListingIfPresent} (outside the listing
     * partition monitor) and {@link #publishPrefetchedPage} and replaced by
     * {@link #publishPrefixListingIfLonger}, though they stay counted in cache occupancy until the
     * backing store expires or evicts them.
     */
    public record PrefixListingEntry(
        List<StorageEntry> entries,
        String nextToken,
        long listedSoFar,
        long estimatedBytes,
        long chainId,
        long expiresAtNanos
    ) implements ListingCacheEntry {
        public PrefixListingEntry {
            entries = List.copyOf(entries);
            if (nextToken == null || nextToken.isEmpty()) {
                throw new IllegalArgumentException("prefix listing requires non-empty continuation token");
            }
            if (chainId <= 0) {
                throw new IllegalArgumentException("prefix chainId must be > 0");
            }
        }

        public int keptSoFar() {
            return entries.size();
        }

        public static long estimateBytes(int count) {
            return 64L + (long) count * FileList.LISTING_BYTES_PER_ENTRY;
        }
    }

    private boolean isExpired(PrefixListingEntry entry) {
        return clockNanos.getAsLong() - entry.expiresAtNanos() >= 0L;
    }

    @Nullable
    public PrefixListingEntry getPrefixListingIfPresent(ListingCacheKey key) {
        if (enabled == false) {
            return null;
        }
        return listingStore.cache().getIfCompleted(key) instanceof PrefixListingEntry entry && isExpired(entry) == false ? entry : null;
    }

    public long publishPrefixListingIfLonger(
        ListingCacheKey key,
        List<StorageEntry> entries,
        String nextToken,
        long listedSoFar,
        long expectedGeneration
    ) {
        if (enabled == false || key == null || entries == null || nextToken == null || nextToken.isEmpty() || expectedGeneration < 0) {
            return -1L;
        }
        long estimatedBytes = PrefixListingEntry.estimateBytes(entries.size());
        if (estimatedBytes > prefixListingMaxEntryBytes) {
            return -1L;
        }
        long expiresAtNanos = clockNanos.getAsLong() + listingTtlNanos;
        long[] minted = { -1L };
        listingInFlightCache.runIfIdle(key, expectedGeneration, () -> {
            ListingCacheEntry current = listingStore.cache().getIfCompleted(key);
            if (current instanceof CompleteListingEntry complete && isListingExpired(complete) == false) {
                return false;
            }
            PrefixListingEntry existing = current instanceof PrefixListingEntry p ? p : null;
            if (existing == null || isExpired(existing) || existing.keptSoFar() < entries.size()) {
                long chainId = nextPrefixChainId.incrementAndGet();
                listingStore.put(key, new PrefixListingEntry(entries, nextToken, listedSoFar, estimatedBytes, chainId, expiresAtNanos));
                minted[0] = chainId;
                return true;
            }
            return false;
        });
        return minted[0];
    }

    /**
     * Extends a resident {@link PrefixListingEntry} with the next live page.
     * <p>
     * Object identity ({@code getIfCompleted(key) == snapshot}) under {@link InFlightCache#runIfNoFlight}
     * is the fence of record: every invalidation and complete-listing publish removes A's resident prefix
     * under A's partition monitor, and every write puts a newly constructed record, so a still-matching
     * {@code snapshot} proves A was never invalidated or superseded since the snapshot read. {@code chainId}
     * avoids building {@code combined} on a stale chain. Future S2b-2 EOF promotion from a warm chain must
     * likewise use {@code runIfNoFlight} + snapshot identity (skipping {@code chainId <= 0}), reserving
     * {@code runIfIdle(startGen)} for single-page cold drains with no resident prefix.
     */
    public boolean publishPrefetchedPage(
        ListingCacheKey key,
        @Nullable String listedFromToken,
        List<StorageEntry> pageEntries,
        @Nullable String nextToken,
        long listedSoFar,
        long expectedChainId
    ) {
        return publishPrefetchedPage(key, listedFromToken, pageEntries, nextToken, listedSoFar, expectedChainId, null);
    }

    // Visible for testing deterministic post-read snapshot-identity race.
    boolean publishPrefetchedPage(
        ListingCacheKey key,
        @Nullable String listedFromToken,
        List<StorageEntry> pageEntries,
        @Nullable String nextToken,
        long listedSoFar,
        long expectedChainId,
        @Nullable Runnable afterSnapshotRead
    ) {
        if (enabled == false
            || key == null
            || listedFromToken == null
            || nextToken == null
            || nextToken.isEmpty()
            || expectedChainId <= 0) {
            return false;
        }
        PrefixListingEntry snapshot = listingStore.cache().getIfCompleted(key) instanceof PrefixListingEntry p ? p : null;
        if (snapshot == null
            || isExpired(snapshot)
            || snapshot.chainId() != expectedChainId
            || Objects.equals(snapshot.nextToken(), listedFromToken) == false) {
            return false;
        }
        long combinedBytes = PrefixListingEntry.estimateBytes(snapshot.entries().size() + pageEntries.size());
        if (combinedBytes > prefixListingMaxEntryBytes) {
            return false;
        }
        List<StorageEntry> combined = new ArrayList<>(snapshot.entries().size() + pageEntries.size());
        combined.addAll(snapshot.entries());
        combined.addAll(pageEntries);
        PrefixListingEntry extended = new PrefixListingEntry(
            combined,
            nextToken,
            listedSoFar,
            combinedBytes,
            expectedChainId,
            snapshot.expiresAtNanos()
        );
        if (afterSnapshotRead != null) {
            afterSnapshotRead.run();
        }
        return listingInFlightCache.runIfNoFlight(key, () -> {
            if (listingStore.cache().getIfCompleted(key) == snapshot && isExpired(snapshot) == false) {
                listingStore.put(key, extended);
                return true;
            }
            return false;
        });
    }

    /**
     * Promotes a warm prefix chain reaching EOF into the complete {@code listingStore}, keeping the
     * chain's original deadline ({@code snapshot.expiresAtNanos()}) and replacing the superseded prefix
     * atomically under the listing partition monitor.
     */
    public boolean promotePrefixToCompleteListing(
        ListingCacheKey key,
        @Nullable String listedFromToken,
        List<StorageEntry> tailEntries,
        long expectedChainId,
        long listedSoFar,
        int maxDiscoveredFiles,
        int maxListedObjects,
        Function<List<StorageEntry>, FileList> compactor
    ) {
        if (enabled == false || key == null || listedFromToken == null || tailEntries == null || expectedChainId <= 0) {
            return false;
        }
        PrefixListingEntry snapshot = listingStore.cache().getIfCompleted(key) instanceof PrefixListingEntry p ? p : null;
        if (snapshot == null
            || hasPromotionTtlRemaining(snapshot) == false
            || snapshot.chainId() != expectedChainId
            || Objects.equals(snapshot.nextToken(), listedFromToken) == false) {
            return false;
        }
        int totalKept = snapshot.entries().size() + tailEntries.size();
        if (withinListingAdmissionCaps(totalKept, listedSoFar, maxDiscoveredFiles, maxListedObjects) == false) {
            return false;
        }
        List<StorageEntry> combined = new ArrayList<>(totalKept);
        combined.addAll(snapshot.entries());
        combined.addAll(tailEntries);
        FileList compacted = compactor.apply(combined);
        int encodedLength = isDiskSpillActive() ? CompactListingCodec.computeEncodedLength(compacted) : -1;
        ExpiringListingEntry deadlineEntry = new ExpiringListingEntry(
            compacted,
            snapshot.expiresAtNanos(),
            true,
            nextSpillTicket.incrementAndGet(),
            false,
            encodedLength
        );
        if (deadlineEntry.estimatedBytes() <= listingStore.maxEntryBytes()) {
            return listingInFlightCache.runIfNoFlightWithGeneration(key, gen -> {
                if (listingStore.cache().getIfCompleted(key) == snapshot && hasPromotionTtlRemaining(snapshot)) {
                    deadlineEntry.markAdmitted(gen);
                    DiskSlabByteCache cache = this.diskByteCache;
                    if (cache != null) {
                        int p = listingInFlightCache.partitionIndexOf(key);
                        cache.invalidate(new ListingDiskKey(key));
                        pendingDiskTickets[p].remove(key);
                    }
                    listingStore.put(key, deadlineEntry);
                    return true;
                }
                return false;
            });
        }
        if (isDiskSpillActive() == false) {
            return false;
        }
        return listingInFlightCache.runIfNoFlightWithGeneration(key, gen -> {
            if (listingStore.cache().getIfCompleted(key) != snapshot || hasPromotionTtlRemaining(snapshot) == false) {
                return false;
            }
            DiskSlabByteCache cache = this.diskByteCache;
            if (cache == null || enabled == false) {
                return false;
            }
            deadlineEntry.markAdmitted(gen);
            if (tryEnqueueSpill(cache, key, deadlineEntry, gen, true)) {
                listingStore.invalidate(key);
                return true;
            }
            return false;
        });
    }

    private boolean hasPromotionTtlRemaining(PrefixListingEntry snapshot) {
        // Require strictly positive remaining TTL and at least listingTtlNanos / 4 from one clock sample
        // so compaction/monitor waits cannot park a near-dead entry in listingStore for a full physical TTL.
        long remainingNanos = snapshot.expiresAtNanos() - clockNanos.getAsLong();
        return remainingNanos > 0L && remainingNanos >= listingTtlNanos / 4L;
    }

    private boolean withinListingAdmissionCaps(int totalKept, long listedSoFar, int maxDiscoveredFiles, int maxListedObjects) {
        if (totalKept <= 0 || totalKept > maxDiscoveredFiles || listedSoFar > maxListedObjects) {
            return false;
        }
        return isDiskSpillActive() || PrefixListingEntry.estimateBytes(totalKept) <= listingStore.maxEntryBytes();
    }

    /**
     * Coordinator-side entry point. Takes the {@code DriverCompletionInfo.capturedSourceMetadata}
     * payload — raw per-file contribution lists shipped back from every data node — merges each
     * list via {@code SourceStatisticsSerializer.mergeStatistics} (Parquet's existing multi-row-
     * group merge algorithm), then files the merged result at the read-addressed statistics record so the
     * next query's planning-time lookup short-circuits on it. The schema record is not written here.
     */
    public void reconcileSourceStatsFromContributions(Map<String, List<Map<String, Object>>> contributionsPerFile) {
        if (enabled == false || contributionsPerFile == null || contributionsPerFile.isEmpty()) {
            return;
        }
        // Snapshot the glob's entries BEFORE any commit writes: under weight pressure the first put() can
        // LRU-evict files #2..N's entries before their deltas apply. See snapshotEntriesByPath.
        Map<String, List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>>> preCommitSnapshot = snapshotEntriesByPath(
            contributionsPerFile.keySet()
        );
        // A list in the caller's contribution order, so the reconcile (and which sibling a capacity sweep hits
        // during a commit) is deterministic rather than dependent on path hashCode. Final per-entry state is
        // order-independent (each path keys a distinct entry; a swept sibling is recovered per key), so this only
        // pins reproducibility. One path can appear once per provenance group.
        List<FileStats> merged = new ArrayList<>(contributionsPerFile.size());
        // Per-path whole-file stats this reconcile PROVED complete (a whole-file contribution, or a
        // stripe delta whose committed fold reached 0..K+EOF). Input to the pending dataset-aggregate
        // fulfillment below: a dataset promise is honored only when every one of its paths lands here.
        // Only worth tracking while a promise is actually pending — the common no-promise reconcile
        // skips the bookkeeping and the direct delta fold entirely. A promise registered concurrently
        // after this check belongs to a resolve whose own scan has not reconciled yet, so skipping it
        // this reconcile loses nothing (its own reconcile fulfills it).
        final boolean anyPendingDatasetAggregate;
        synchronized (pendingDatasetAggregates) {
            anyPendingDatasetAggregate = pendingDatasetAggregates.isEmpty() == false;
        }
        Map<String, List<FileStats>> completedWholeFile = new HashMap<>(contributionsPerFile.size());
        for (Map.Entry<String, List<Map<String, Object>>> e : contributionsPerFile.entrySet()) {
            List<Map<String, Object>> contributions = e.getValue();
            if (contributions == null || contributions.isEmpty()) {
                continue;
            }
            // Contributions of one path from different sources, or of different object versions, measured different
            // bytes: each group is reconciled on its own, against the records of its own source and version.
            for (Map.Entry<Provenance, List<Map<String, Object>>> group : groupByProvenance(contributions).entrySet()) {
                reconcileGroup(
                    e.getKey(),
                    group.getKey(),
                    group.getValue(),
                    preCommitSnapshot,
                    anyPendingDatasetAggregate,
                    merged,
                    completedWholeFile
                );
            }
        }
        reconcileSourceStats(merged, preCommitSnapshot);
        if (anyPendingDatasetAggregate) {
            fulfillPendingDatasetAggregates(completedWholeFile);
        }
    }

    /** One file's merged statistics, with the provenance of the contributions they came from. */
    private record FileStats(String path, Provenance provenance, Map<String, Object> stats) {}

    /**
     * Splits one path's contributions by {@link Provenance}, so no group can write over another's record. A contribution
     * that cannot be placed in exactly one group is dropped, as it would match the records of every group it might
     * belong to:
     * <ul>
     *   <li>one with no version joins its source's group when that source read one version, and is dropped when it
     *       read several;</li>
     *   <li>an unstamped one (an older node) joins the path's only stamped group, is reconciled on its own when there
     *       is none, and is dropped when there are several or a source was poisoned. A group it joins matches as
     *       unstamped (see {@link #collectMatchingEntries}).</li>
     * </ul>
     * A source that read several versions marks its groups {@link Provenance#rewritten}.
     * A poison marker that cannot be placed poisons every group it might belong to.
     */
    private static Map<Provenance, List<Map<String, Object>>> groupByProvenance(List<Map<String, Object>> contributions) {
        Map<String, Set<String>> versionsBySource = new HashMap<>();
        for (Map<String, Object> raw : contributions) {
            Provenance provenance = Provenance.of(raw);
            if (provenance.source() != null && provenance.version() != null) {
                versionsBySource.computeIfAbsent(provenance.source(), k -> new HashSet<>()).add(provenance.version());
            }
        }
        Map<Provenance, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        List<Map<String, Object>> unstamped = new ArrayList<>();
        Set<String> poisonedSources = new HashSet<>();
        boolean unstampedPoison = false;
        for (Map<String, Object> raw : contributions) {
            Provenance provenance = Provenance.of(raw);
            boolean poison = SourceStatsContribution.classify(raw) instanceof SourceStatsContribution.Poison;
            if (provenance.source() == null) {
                unstampedPoison |= poison;
                unstamped.add(raw);
                continue;
            }
            Set<String> versions = versionsBySource.getOrDefault(provenance.source(), Set.of());
            if (provenance.version() == null) {
                if (versions.size() > 1) {
                    if (poison) {
                        poisonedSources.add(provenance.source());
                    }
                    continue;
                }
                if (versions.size() == 1) {
                    provenance = new Provenance(provenance.source(), versions.iterator().next(), false);
                }
            } else if (versions.size() > 1) {
                provenance = new Provenance(provenance.source(), provenance.version(), true);
            }
            groups.computeIfAbsent(provenance, k -> new ArrayList<>()).add(raw);
        }
        if (unstampedPoison) {
            return Map.of(); // cannot say which group it belongs to, so it may belong to any
        }
        groups.keySet().removeIf(provenance -> poisonedSources.contains(provenance.source()));
        // Unstamped contributions might come from a poisoned source, so they go with it.
        if (unstamped.isEmpty() || groups.size() > 1 || poisonedSources.isEmpty() == false) {
            return groups;
        }
        // The unstamped part may come from any source, so the group no longer vouches for one: it matches as
        // unstamped, under the cross-store ambiguity check, narrowed by the stamped part's version and bound to its source.
        if (groups.isEmpty()) {
            return Map.of(Provenance.UNKNOWN, unstamped);
        }
        Map.Entry<Provenance, List<Map<String, Object>>> only = groups.entrySet().iterator().next();
        List<Map<String, Object>> joined = new ArrayList<>(only.getValue());
        joined.addAll(unstamped);
        return Map.of(new Provenance(null, only.getKey().version(), false, only.getKey().source()), joined);
    }

    private void reconcileGroup(
        String path,
        Provenance provenance,
        List<Map<String, Object>> contributions,
        Map<String, List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>>> preCommitSnapshot,
        boolean anyPendingDatasetAggregate,
        List<FileStats> merged,
        Map<String, List<FileStats>> completedWholeFile
    ) {
        // Classify each wire blob into a SourceStatsContribution, then route through an
        // exhaustive switch — a new contribution kind is a compile error here until its handling
        // is written, rather than a silent fall-through. WholeFile and StripeFragment carry stats;
        // Poison is gate-only.
        boolean poisoned = false;
        List<SourceStatsContribution.WholeFile> wholeFile = new ArrayList<>(contributions.size());
        // Orthogonal-model stripe fragments. Each is the records of one canonical stripe a chunk
        // observed, carrying the reader-assigned ordinal + record-canonical sub-range + tiling
        // anchors; the reconciler interval-covers fragments per stripe — misaligned tilings from
        // sibling scans (FORK branches, retries, different chunkings) fold to the same stripe
        // stats — and commits complete stripes idempotently. Whole-file completeness is a
        // cache-side predicate (stripes {@code 0..K} present + EOF marker), assembled across
        // queries if need be, never a per-query whole-file tiling.
        List<SourceStatsContribution.StripeFragment> fragments = new ArrayList<>(contributions.size());
        for (Map<String, Object> raw : contributions) {
            switch (SourceStatsContribution.classify(raw)) {
                case SourceStatsContribution.Poison ignored -> poisoned = true;
                case SourceStatsContribution.WholeFile wf -> wholeFile.add(wf);
                case SourceStatsContribution.StripeFragment f -> fragments.add(f);
            }
        }
        // A poisoned file (a scan that did NOT complete cleanly -- error/truncation/cancel, so its
        // extent is not deterministic) is discarded entirely. A row DROPPED by the error policy is
        // not poison: survivors are deterministic and commit normally.
        if (poisoned) {
            return;
        }
        if (wholeFile.isEmpty() == false) {
            // A whole-file read is authoritative for the whole file; fragments (if any arrived
            // alongside) add nothing and must not be summed on top.
            Map<String, Object> mergedForFile = mergeWholeFileContributions(path, wholeFile);
            if (mergedForFile != null && mergedForFile.isEmpty() == false) {
                FileStats stats = new FileStats(path, provenance, mergedForFile);
                merged.add(stats);
                if (anyPendingDatasetAggregate) {
                    completedWholeFile.computeIfAbsent(path, k -> new ArrayList<>()).add(stats);
                }
            }
            return;
        }
        StripeDelta delta = foldStripeFragments(fragments);
        if (delta == null) {
            logger.debug("dropping captured stats for [{}]: no complete stripe among fragments", path);
            return;
        }
        Map<String, Object> foldedWholeFile = commitStripeDelta(path, provenance, delta, preCommitSnapshot.get(path));
        if (anyPendingDatasetAggregate) {
            if (foldedWholeFile == null) {
                // The entry-side fold requires a matching schema entry to still be cached, but under the
                // exact LRU pressure the dataset aggregate exists for, those entries are already
                // weight-evicted at reconcile time. A full cold scan's delta is whole-file complete on
                // its own (every stripe 0..EOF observed by THIS query), so fold it directly — the
                // dataset promise must not depend on per-file cache survival.
                foldedWholeFile = foldQueryDeltaStripes(delta);
            }
            if (foldedWholeFile != null) {
                completedWholeFile.computeIfAbsent(path, k -> new ArrayList<>()).add(new FileStats(path, provenance, foldedWholeFile));
            }
        }
    }

    /**
     * Honors every {@link PendingDatasetAggregate} promise this reconcile fully covers: each of the
     * promise's paths must appear in {@code completedWholeFile} with a numeric row count, the promised
     * mtime, and the promised config fingerprint. The sum is committed under the dataset key so the very
     * FIRST warm query survives per-file entry loss (eviction under pressure — the observed 20-minute
     * warm re-scan) without waiting for a second successful per-file merge. Expired promises are dropped
     * on the way through; an unfulfillable promise (poisoned file, cover gap, mid-flight modification)
     * stays registered until it expires — a later scan of the same set may still complete it.
     */
    private void fulfillPendingDatasetAggregates(Map<String, List<FileStats>> completedWholeFile) {
        List<PendingDatasetAggregate> candidates;
        synchronized (pendingDatasetAggregates) {
            if (pendingDatasetAggregates.isEmpty()) {
                return;
            }
            long now = System.nanoTime();
            pendingDatasetAggregates.values().removeIf(p -> now - p.registeredAtNanos() > PENDING_DATASET_AGGREGATE_TTL_NANOS);
            candidates = List.copyOf(pendingDatasetAggregates.values());
        }
        for (PendingDatasetAggregate pending : candidates) {
            Long sum = sumIfFullyCovered(pending, completedWholeFile);
            if (sum != null) {
                putDatasetAggregate(pending.datasetKey(), sum);
                synchronized (pendingDatasetAggregates) {
                    pendingDatasetAggregates.remove(pending.datasetKey());
                }
                logger.debug(
                    "materialized dataset aggregate for [{}]: row_count=[{}] across [{}] files",
                    pending.location(),
                    sum,
                    pending.pathToMtimeMillis().size()
                );
            }
        }
    }

    /**
     * Folds ONE query's stripe delta to whole-file {@code _stats.*} keys, or {@code null} when the delta
     * alone is not whole-file complete (EOF unseen, or an ordinal missing). The stateless counterpart of
     * {@link #foldCommittedStripes}: no schema-cache entry involved, so it works for files whose entries
     * were already evicted — a full scan's delta carries every stripe by itself. Cross-query assembly is
     * deliberately NOT attempted here; a partial scan simply does not fulfill the dataset promise.
     */
    @Nullable
    private static Map<String, Object> foldQueryDeltaStripes(StripeDelta delta) {
        // TRIPWIRE — coercion asymmetry vs foldCommittedStripes: the stripes folded here are the delta's
        // RAW per-stripe stats, while foldCommittedStripes folds entry-committed stripes that went through
        // coerceColumnStatsToResolvedTypes. Safe today because this fold's only consumer is the dataset
        // aggregate (sumIfFullyCovered), which reads row_count/mtime/fingerprint — never per-column
        // min/max. If GA extends the dataset aggregate to MIN/MAX, this fold must coerce like the
        // committed path (or the two folds must share the coercion) before per-column keys are served.
        return foldStripes(
            delta.lastStripeOrdinal(),
            k -> delta.stripes().get(k),
            delta.mtimeMillis(),
            delta.fingerprint(),
            delta.readConfig(),
            delta.rowCountReadConfigIndependent()
        );
    }

    /**
     * The one owner of the whole-file stripe fold: walks stripes {@code 0..lastOrdinal} through
     * {@code stripeAt}, requiring every ordinal present (all-or-nothing — a gap means knowledge is
     * incomplete and the fold safe-misses with {@code null}), then merges and re-keys via
     * {@link #mergeStripesAndRekey}. {@link #foldCommittedStripes} walks the entry-committed
     * {@code _stats.stripe.<k>} sub-entries; {@link #foldQueryDeltaStripes} walks one query's raw delta.
     */
    @Nullable
    private static Map<String, Object> foldStripes(
        long lastOrdinal,
        LongFunction<Map<String, Object>> stripeAt,
        long mtimeMillis,
        String fingerprint,
        String readConfig,
        boolean rowCountReadConfigIndependent
    ) {
        if (lastOrdinal < 0) {
            return null;
        }
        List<Map<String, Object>> stripes = new ArrayList<>(Math.toIntExact(lastOrdinal) + 1);
        for (long k = 0; k <= lastOrdinal; k++) {
            Map<String, Object> stripe = stripeAt.apply(k);
            if (stripe == null) {
                return null; // ordinal missing — knowledge incomplete, safe-miss
            }
            stripes.add(stripe);
        }
        return mergeStripesAndRekey(stripes, mtimeMillis, fingerprint, readConfig, rowCountReadConfigIndependent);
    }

    /**
     * Merges a list of flat per-stripe stats maps into one whole map and re-attaches the keying fields
     * (mtime, config fingerprint) that {@code mergeStatistics} — which rebuilds from the {@code _stats.*}
     * keys only — would drop. {@code implicitNullsForAbsentColumn=false} always: every stripe fold is
     * text-only, and under the default PROJECTED scope different cold queries harvest different columns,
     * so a column absent from a stripe means "not harvested by that scan," NOT "all-null" — the footer
     * ({@code true}) contract would fold that stripe's rows into the column's null_count and under-count
     * {@code COUNT(col)} / serve a subset MIN/MAX. {@code false} drops a column missing from any stripe
     * so it safe-misses, matching the cross-file text merge in {@code ExternalSourceResolver}.
     */
    @Nullable
    private static Map<String, Object> mergeStripesAndRekey(
        List<Map<String, Object>> stripes,
        long mtimeMillis,
        String fingerprint,
        String readConfig,
        boolean rowCountReadConfigIndependent
    ) {
        Map<String, Object> whole = stripes.size() == 1
            ? new HashMap<>(stripes.get(0))
            : SourceStatisticsSerializer.mergeStatistics(stripes, false);
        if (whole != null) {
            if (mtimeMillis >= 0) {
                whole.put(ExternalStats.MTIME_MILLIS_KEY, mtimeMillis);
            }
            if (fingerprint != null) {
                whole.put(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint);
            }
            // Load-bearing on the stripes.size() == 1 branch, which bypasses mergeStatistics entirely; on the fold
            // branch this is now an idempotent overwrite, since the merge folds the read configuration itself. The
            // value written here is the entry's own, and stripes within one entry are same-configuration by the
            // read-configuration gate in applyStripeDelta, so the two agree by construction.
            if (readConfig != null && readConfig.isEmpty() == false) {
                whole.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
            }
            // The licence the same way: load-bearing on the single-stripe branch, an idempotent overwrite on the
            // fold branch. Losing it would leave a chunked FAIL_FAST read unable to license the crossing an
            // unchunked one can — a safe-miss, but one with no reason behind it.
            if (rowCountReadConfigIndependent) {
                whole.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
            }
        }
        return whole;
    }

    /**
     * The promise's row-count sum, or {@code null} unless EVERY promised path is whole-file complete in
     * this reconcile under the promised (mtime, config fingerprint). All-or-nothing at the dataset
     * level on purpose: a partial sum served as the dataset count would be a wrong answer, whereas a
     * miss merely re-scans.
     */
    @Nullable
    private static Long sumIfFullyCovered(PendingDatasetAggregate pending, Map<String, List<FileStats>> completedWholeFile) {
        long sum = 0;
        String producer = pending.datasetKey().dataset().producer();
        for (Map.Entry<String, Long> expected : pending.pathToMtimeMillis().entrySet()) {
            String path = expected.getKey();
            Map<String, Object> stats = statsFrom(producer, pending.pathToVersion().get(path), completedWholeFile.get(path));
            if (stats == null) {
                return null;
            }
            Object rowCount = stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT);
            Object mtime = stats.get(ExternalStats.MTIME_MILLIS_KEY);
            if (rowCount instanceof Number == false) {
                return null;
            }
            if (mtime instanceof Number == false || ((Number) mtime).longValue() != expected.getValue()) {
                return null; // file changed between the resolve's listing and the scan — different version, safe-miss
            }
            if (Objects.equals(stats.get(ExternalStats.CONFIG_FINGERPRINT_KEY), pending.configFingerprint()) == false) {
                return null; // harvested under a different row-interpretation config — not this promise's stats
            }
            // Same rule as the per-file tier: a count harvested under a different RESOLVED READ CONFIGURATION measured a different set
            // of rows. Without it the multi-file rail is a way around that gate — a declared glob could be handed the
            // sum of an inferred read's counts. Compared per path, and only where this resolution recorded what it
            // expects for that path; an unrecorded path falls back to the config-level check alone.
            String expectedReadConfig = pending.pathToReadConfig().get(path);
            if (expectedReadConfig != null) {
                Object contributionReadConfig = stats.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
                boolean licensed = ExternalStats.rowCountCrossesReadConfigs(stats);
                if (Objects.equals(contributionReadConfig, expectedReadConfig) == false && licensed == false) {
                    return null;
                }
            }
            sum += ((Number) rowCount).longValue();
        }
        return sum;
    }

    /**
     * The stats {@code producer} measured at the listed {@code version}, else those of an unstamped (older) producer, else
     * {@code null}. A candidate of another known version measured another file. With no listed version, when
     * {@code producer} read several versions, completed or not, none of them can be told to be the listed one: {@code null}.
     * An unstamped candidate is unattributed, as before provenance was carried, unless part of it was stamped by another
     * source ({@link Provenance#bound}): then it is not {@code producer}'s.
     */
    @Nullable
    private static Map<String, Object> statsFrom(String producer, @Nullable String version, @Nullable List<FileStats> completed) {
        if (completed == null) {
            return null;
        }
        Map<String, Object> own = null;
        Map<String, Object> unstamped = null;
        for (FileStats candidate : completed) {
            Provenance provenance = candidate.provenance();
            if (version != null && provenance.version() != null && version.equals(provenance.version()) == false) {
                continue;
            }
            if (producer.equals(provenance.source())) {
                if (provenance.rewritten() && version == null) {
                    return null;
                }
                own = candidate.stats();
            } else if (provenance.source() == null && (provenance.bound() == null || producer.equals(provenance.bound()))) {
                unstamped = candidate.stats();
            }
        }
        return own != null ? own : unstamped;
    }

    /**
     * Snapshots, per contribution path, every schema-cache entry whose canonical path matches — taken
     * BEFORE a reconcile's first commit write. The reconcile no longer writes the schema store itself, so what
     * this guards is a concurrent cold resolve: under weight pressure its {@code putSchemaIfWithinCeiling}
     * prunes the LRU tail, and can evict entries whose deltas have not applied yet — the deltas then match nothing, the
     * all-or-nothing multi-file fold goes incomplete, and the warm aggregate re-scans the whole source.
     * <p>
     * Only ever consulted (via {@link #collectMatchingEntries}'s {@code fallback}) to recover a SIBLING's
     * swept entry, so it is worth building only for a multi-path reconcile. A single-path reconcile has no
     * sibling to evict, and its lone path's live sweep runs before any {@code put()} — seeing the same
     * pre-write state the snapshot would — so it never consults the snapshot; we skip the sweep entirely
     * there (the common single-file reconcile, where a second full-cache forEach would just double the
     * hot-path scan cost). Freshness (mtime) and config-fingerprint discrimination are NOT applied here —
     * {@link #collectMatchingEntries} re-checks both, exactly as it does for live matches.
     */
    private Map<String, List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>>> snapshotEntriesByPath(Set<String> paths) {
        if (paths.size() < 2) {
            return Map.of(); // no sibling to evict — the fallback is never consulted; skip the whole-cache sweep
        }
        // One whole-cache forEach, filtered to the contribution paths. This cannot be a set of per-path
        // get()s: SchemaCacheKey is a multi-component record (dataset identity, path, mtime,
        // answer), so a contribution path alone does not reconstruct a key, and forEach
        // is the only path-agnostic enumeration the Cache exposes that is safe against concurrent LRU
        // mutation (keys()/values() walk the lock-free LRU list). The sweep is O(cache) for a multi-path
        // reconcile, but that is the price of capturing each sibling's pre-eviction entry before the first
        // commit's put() prunes the LRU tail under weight pressure.
        Map<String, List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>>> byPath = new HashMap<>();
        schemaStore.forEach((key, entry) -> {
            if (paths.contains(key.location())) {
                byPath.computeIfAbsent(key.location(), p -> new ArrayList<>()).add(Map.entry(key, entry));
            }
        });
        return byPath;
    }

    /**
     * Collects every schema-cache entry a contribution for {@code (path, mtimeMillis, fingerprint)}
     * applies to: every live match, plus — per KEY, for keys the live sweep no longer has — the
     * pre-reconcile {@code fallback} snapshot (see {@link #snapshotEntriesByPath}), the case where a
     * sibling path's earlier commit weight-evicted this path's entry out of the cache before its stats
     * could be applied. The recovery is per key, not all-or-nothing on the live sweep: the same
     * {@code (path, mtime, fingerprint)} can live under several keys (the identity each participant
     * reports is a key component but not a fingerprint input), and a partial sweep evicting one twin
     * must not forfeit its delta just because another twin survived. A live entry always wins over its snapshot
     * version (it may carry a concurrent commit's enrichment). A fallback entry passes the same
     * mtime + fingerprint predicate as a live one, and re-putting it re-inserts the entry — the same
     * revive a live match already gets. Must run holding the
     * per-path {@link #stripeCommitLocks} lock. Callers read the returned entries for their resolved column
     * types and write a {@link StatisticsRecord}; none re-puts a schema entry any more.
     * <p>
     * <b>Returns nothing when the matches disagree about what they were derived from.</b> A stamped contribution names
     * its source ({@link Provenance}), so only that store's entries match. An unstamped one (an older node) says which
     * path, at which mtime, under which format config — never which store. Two data sources over different stores
     * serving one bucket and key agree on all three, because object-store {@code Last-Modified} is second-granular,
     * so both their entries match and whichever harvest arrives would be written into both: one store's row count
     * read back as the other's. Nothing here can tell which of them the contribution came from, so it enriches
     * neither and both reads re-scan. A safe miss, like every other gate on this path, and it costs warmth only in
     * the case that would otherwise be wrong — a single store's twins share an identity and are unaffected.
     */
    private List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> collectMatchingEntries(
        String path,
        long mtimeMillis,
        Object fingerprint,
        Provenance provenance,
        @Nullable List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> fallback
    ) {
        // A mixed contribution's version is its stamped part's: the ambiguity check below must see every version.
        Provenance scan = provenance.bound() == null ? provenance : Provenance.UNKNOWN;
        List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> matches = new ArrayList<>();
        // Cache.forEach iterates each segment's HashMap under the segment's readLock, making it safe
        // against concurrent LRU mutations: promote() (called by get(), computeIfAbsent, etc. on any
        // thread) acquires only lruLock, not the segment readLock, so it cannot corrupt the forEach
        // traversal. Cache.keys() and Cache.values() walk the LRU doubly-linked list with no locks and
        // are therefore unsafe here. Do NOT call get() or put() inside the forEach consumer — the
        // segment readLock is not reentrant and put() acquires the segment writeLock.
        schemaStore.forEach((key, existing) -> {
            if (matchesContribution(key, existing, path, mtimeMillis, fingerprint, scan)) {
                matches.add(Map.entry(key, existing));
            }
        });
        if (fallback != null) {
            Set<SchemaCacheKey> liveKeys = new HashSet<>(matches.size());
            for (Map.Entry<SchemaCacheKey, SchemaCacheEntry> match : matches) {
                liveKeys.add(match.getKey());
            }
            int recovered = 0;
            for (Map.Entry<SchemaCacheKey, SchemaCacheEntry> candidate : fallback) {
                if (liveKeys.contains(candidate.getKey()) == false
                    && matchesContribution(candidate.getKey(), candidate.getValue(), path, mtimeMillis, fingerprint, scan)) {
                    matches.add(candidate);
                    recovered++;
                }
            }
            if (recovered > 0) {
                logger.debug("recovering [{}] cache entries for [{}] swept by a sibling commit", recovered, path);
            }
        }
        if (provenance.bound() != null) {
            if (matches.stream().anyMatch(m -> provenance.bound().equals(m.getKey().dataset().producer()) == false)) {
                // The stamped part names its store, and the unstamped part may be another's: a record of any other store
                // in reach, at any version, makes the whole ambiguous, which also covers the bound store's own record
                // having been evicted.
                logger.debug("refusing to enrich entries for [{}]: a mixed contribution may belong to another source", path);
                return List.of();
            }
            matches.removeIf(m -> provenance.matches(m.getKey()) == false);
        }
        if (matches.size() > 1) {
            // Participants only, which is what this compared before the three components were bundled into one
            // identity. Comparing the whole identity makes two entries over one file that differ only in their
            // definition version or their credentials refuse each other, and then neither is ever enriched.
            Set<DatasetIdentity.Participants> identities = new HashSet<>();
            for (Map.Entry<SchemaCacheKey, SchemaCacheEntry> match : matches) {
                identities.add(match.getKey().dataset().participants());
            }
            if (identities.size() > 1) {
                logger.debug(
                    "refusing to enrich [{}] entries for [{}]: they were derived under [{}] different identities "
                        + "and a contribution does not say which",
                    matches.size(),
                    path,
                    identities.size()
                );
                return List.of();
            }
        }
        return matches;
    }

    /**
     * The part of {@code contribution} that may legitimately enrich {@code entry}, or {@code null} when none of it
     * may — the second tier of contribution matching, after path/mtime/config identity.
     * <p>
     * A statistic measures the rows a read produced, so a contribution harvested under a different RESOLVED READ CONFIGURATION
     * measured a different set of rows and may not enrich this entry at all. The single exception is the physical
     * record count under {@code FAIL_FAST}, which the producer licenses explicitly (see
     * {@link ExternalStats#ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY}) because a committed count there is the same number for
     * every way of reading the file. That licence is what keeps the strict warm {@code COUNT(*)} rail alive across
     * differently-declared datasets, and for a file every declaration can read to completion it is exactly right.
     * It is honoured only where the licence was granted under the decode semantics this node reads by, since what a
     * reader makes of the same bytes is code rather than configuration.
     * <p>
     * It carries one known exception, pre-existing and deliberately preserved: "the same number for every way of
     * reading the file" assumes every way of reading it SUCCEEDS. Both bindings carry a row-width tripwire, but they
     * bound it differently — a positional read against the PINNED schema's width, a by-name declared read against the
     * bound file's own header (and a HEADERLESS declared read not at all, since such a file defines no width) — so on
     * a file whose later rows are wider than the pinned width but not wider than that file's header, the positional
     * read aborts while the declared one completes and licenses its count. The licence then
     * carries that count to the reader that cannot produce it, which answers where its own scan errors — a masked
     * abort rather than a wrong number, flapping with cache state. Scoping the licence to the binding mode that
     * produced the count would close it; withdrawing it entirely would stop every strict dataset warming. Disclosed
     * at {@code ExternalSourceResolver#strictSingleFileMetadata}.
     * <p>
     * Two absent read configurations compare equal on purpose: a rail that stamps no read configuration enriches entries that carry none,
     * exactly as it did before read configurations existed. A known configuration never matches an absent one — "unknown" must not be
     * license to share.
     * <p>
     * The count tier deliberately carries ONLY the row count across: writing the foreign read configuration or its column
     * families would relabel this entry as a read it did not come from.
     */
    @Nullable
    private static Map<String, Object> applicableStats(SchemaCacheEntry entry, Map<String, Object> contribution) {
        Object entryReadConfig = entry.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
        Object contributionReadConfig = contribution.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
        if (Objects.equals(entryReadConfig, contributionReadConfig)) {
            return contribution;
        }
        if (ExternalStats.rowCountCrossesReadConfigs(contribution)
            && contribution.get(SourceStatisticsSerializer.STATS_ROW_COUNT) instanceof Number rowCount) {
            return Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        }
        return null;
    }

    /**
     * True when the entry is for {@code path}, observed at the contribution's mtime, under the same format
     * config.
     * <p>
     * A dataset aggregate cannot be matched here at all any more: it is a {@link DatasetAggregate} under a
     * {@link DatasetAggregateKey}, in its own store, so a per-file contribution has no way to reach one. This
     * used to need an explicit {@code isDatasetAggregate()} exclusion on every consumer, because the two kinds
     * of fact shared a key type and a store and a per-file enrichment landing on an aggregate would have
     * corrupted its row-count-only contract. Declared-strict per-file entries are a per-file record and MUST
     * remain matchable.
     * <p>
     * A stamped contribution must also come from the entry's source and, where both know it, read the entry's object
     * version ({@link Provenance#matches}). <b>It does not compare the definition version</b>, which a contribution does
     * not carry. An unstamped contribution matches every entry for this path at this mtime under this format config,
     * whichever store it describes; {@link #collectMatchingEntries} catches that, discarding an ambiguous match rather
     * than writing one store's harvest into another store's record.
     */
    private static boolean matchesContribution(
        SchemaCacheKey key,
        SchemaCacheEntry entry,
        String path,
        long mtimeMillis,
        Object fingerprint,
        Provenance provenance
    ) {
        return path.equals(key.location())
            && key.lastModifiedEpochMillis() == mtimeMillis
            && Objects.equals(entry.safeMetadata().get(ExternalStats.CONFIG_FINGERPRINT_KEY), fingerprint)
            && provenance.matches(key);
    }

    /**
     * Re-serializes a typed contribution back to the flat {@code _stats.*} wire map. This is the one
     * boundary where the reconciler hands typed statistics to the shared, cross-format map-based
     * merger ({@link SourceStatisticsSerializer#mergeStatistics}) and to the schema cache, both of
     * which speak the flat map. Re-attaches EVERY keying field that lives outside {@link SourceStatistics} — mtime,
     * the config fingerprint, the resolved read configuration and the count licence. Dropping one here does not fail: it makes the
     * identity gate compare against {@code null} and pass everything, silently.
     */
    private static Map<String, Object> toFlatMap(
        SourceStatistics stats,
        long mtimeMillis,
        String configFingerprint,
        String readConfig,
        boolean rowCountReadConfigIndependent
    ) {
        Map<String, Object> base = new HashMap<>();
        if (mtimeMillis >= 0) {
            base.put(ExternalStats.MTIME_MILLIS_KEY, mtimeMillis);
        }
        if (configFingerprint != null) {
            base.put(ExternalStats.CONFIG_FINGERPRINT_KEY, configFingerprint);
        }
        if (readConfig != null && readConfig.isEmpty() == false) {
            base.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        }
        if (rowCountReadConfigIndependent) {
            base.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
        }
        return stats == null ? base : SourceStatisticsSerializer.embedStatistics(base, stats);
    }

    /**
     * One query's per-stripe fold for one file: the flat stats map of every stripe this query's
     * fragments proved complete, plus the file-EOF stripe ordinal when this query observed
     * end-of-input ({@code -1} otherwise). Committed idempotently into the statistics store, under the read
     * that produced it; whole-file
     * eligibility (stripes {@code 0..lastStripeOrdinal} all committed + marker known) is evaluated
     * against the accumulated cache state, so partial knowledge composes across queries.
     */
    private record StripeDelta(
        Map<Long, Map<String, Object>> stripes,
        long lastStripeOrdinal,
        long mtimeMillis,
        String fingerprint,
        String readConfig,
        boolean rowCountReadConfigIndependent,
        long stripeSize
    ) {}

    /**
     * Folds orthogonal-model stripe fragments into per-stripe stats by interval-cover. Fragments are
     * grouped by their reader-assigned ordinal (NOT inferred from byte offset); within each stripe a
     * greedy interval-cover walks from the fragment covering the stripe's left grid line ({@code atStripeStart}
     * — a byte-cover predicate, not "the stripe's first record") along contiguous byte sub-ranges to the
     * fragment covering the right grid line ({@code atStripeEnd} / EOF).
     * <p>
     * The cover is robust to misaligned tilings not because the fragment endpoints match across scans (they
     * do not — a chunk boundary landing mid-stripe is a chunk/grid byte position, and different chunkings
     * split a stripe differently) but because per-stripe attribution is by record START: each record counts
     * into its own stripe ordinal regardless of chunking, so different scans produce different byte tilings of
     * the SAME stripe grid cell that fold to the same stripe stats. A FORK branch that covered a stripe in one
     * fragment and a sibling that split it at a different chunk boundary both produce a valid chain over that
     * cell. The greedy walk consumes one fragment
     * per position, so an alternative scan's overlapping fragments are simply skipped (no double-count;
     * a stripe is folded once). A stripe whose fragments leave a gap before reaching {@code atStripeEnd}
     * is incomplete and skipped — a safe miss, never wrong. Returns {@code null} when any fragment is
     * not stripe-addressed (older node, reader not yet emitting stripes) or no stripe completes.
     */
    private static StripeDelta foldStripeFragments(List<SourceStatsContribution.StripeFragment> fragments) {
        if (fragments.isEmpty()) {
            return null;
        }
        long stripeSize = -1L;
        long mtime = -1L;
        String fingerprint = null;
        String readConfig = null;
        // ordinal -> (start offset -> fragments starting there). Multiple fragments can share a start
        // (the same stripe prefix observed by two scans), so the value is a list.
        Map<Long, Map<Long, List<SourceStatsContribution.StripeFragment>>> byStripe = new HashMap<>();
        for (SourceStatsContribution.StripeFragment f : fragments) {
            if (f.stripeAddressed() == false) {
                return null; // un-addressable fragment — this path's contributions are not cacheable
            }
            if (stripeSize < 0) {
                stripeSize = f.stripeSize();
                mtime = f.mtimeMillis();
                fingerprint = f.configFingerprint();
                readConfig = f.readConfig();
            } else if (stripeSize != f.stripeSize()) {
                return null; // mixed grids (mid-upgrade settings skew) — bail rather than guess
            } else if (mtime != f.mtimeMillis() || Objects.equals(fingerprint, f.configFingerprint()) == false
            // Fragments from reads of different SHAPES describe different row sets; folding them into one cover
            // would mix them, so the same disagreement rule the fingerprint gets applies here.
                || Objects.equals(readConfig, f.readConfig()) == false) {
                    // Fragments for the same path observed at different mtimes (the file was modified between
                    // sibling scans) or under different configs describe different file versions. Folding them
                    // would mix versions and commit the result under the first fragment's freshness key — a
                    // wrong stat. Bail rather than guess; the next query re-harvests against the live version.
                    return null;
                }
            byStripe.computeIfAbsent(f.ordinal(), k -> new HashMap<>()).computeIfAbsent(f.start(), s -> new ArrayList<>()).add(f);
        }
        Map<Long, Map<String, Object>> complete = new HashMap<>();
        long lastOrdinal = -1L;
        for (Map.Entry<Long, Map<Long, List<SourceStatsContribution.StripeFragment>>> e : byStripe.entrySet()) {
            long ordinal = e.getKey();
            Map<Long, List<SourceStatsContribution.StripeFragment>> byStart = e.getValue();
            List<SourceStatsContribution.StripeFragment> chain = coverStripe(byStart);
            if (chain == null) {
                continue; // incomplete — gap before the stripe end; safe miss for this stripe
            }
            Map<String, Object> folded = foldFragments(chain, mtime, fingerprint);
            if (folded == null) {
                continue;
            }
            complete.put(ordinal, folded);
            if (chain.get(chain.size() - 1).eof()) {
                lastOrdinal = ordinal;
            }
        }
        if (complete.isEmpty()) {
            return null;
        }
        // The licence is a property of the producing policy, so it holds for the delta only if EVERY fragment
        // carried it — one unlicensed fragment means part of this cover came from a policy that can drop rows.
        boolean licensed = fragments.isEmpty() == false
            && fragments.stream().allMatch(SourceStatsContribution.StripeFragment::rowCountReadConfigIndependent);
        return new StripeDelta(complete, lastOrdinal, mtime, fingerprint, readConfig, licensed, stripeSize);
    }

    /**
     * Greedy interval-cover of one stripe from the fragment covering its left grid line ({@code atStripeStart})
     * to the fragment covering its right grid line ({@code atStripeEnd}), picking one fragment per position.
     * Returns the covering chain, or {@code null} when no {@code atStripeStart} anchor exists or a gap is hit
     * before the stripe end.
     * Empty stripes (a record larger than the grid skips an ordinal entirely) arrive as a single
     * zero-length fragment flagged both start and end, which the walk accepts immediately.
     */
    private static List<SourceStatsContribution.StripeFragment> coverStripe(
        Map<Long, List<SourceStatsContribution.StripeFragment>> byStart
    ) {
        SourceStatsContribution.StripeFragment anchor = null;
        for (List<SourceStatsContribution.StripeFragment> bucket : byStart.values()) {
            for (SourceStatsContribution.StripeFragment f : bucket) {
                if (f.atStripeStart()) {
                    anchor = f;
                    break;
                }
            }
            if (anchor != null) {
                break;
            }
        }
        if (anchor == null) {
            return null; // never saw the stripe's first record — incomplete
        }
        List<SourceStatsContribution.StripeFragment> chain = new ArrayList<>();
        long pos = anchor.start();
        // Bounded by the total fragment count; each step advances pos or terminates.
        int guard = 0;
        int limit = 0;
        for (List<SourceStatsContribution.StripeFragment> bucket : byStart.values()) {
            limit += bucket.size();
        }
        while (guard++ <= limit) {
            List<SourceStatsContribution.StripeFragment> candidates = byStart.get(pos);
            if (candidates == null || candidates.isEmpty()) {
                return null; // gap — the stripe is not fully covered by this query's fragments
            }
            SourceStatsContribution.StripeFragment pick = candidates.get(0);
            for (SourceStatsContribution.StripeFragment c : candidates) {
                if (c.atStripeEnd()) {
                    pick = c; // prefer terminating the cover when we can
                    break;
                }
            }
            chain.add(pick);
            if (pick.atStripeEnd()) {
                return chain; // reached the stripe's last record
            }
            if (pick.end() <= pos) {
                return null; // malformed non-advancing fragment — bail rather than loop
            }
            pos = pick.end();
        }
        return null; // exceeded the fragment budget without closing — malformed
    }

    /**
     * Folds one stripe's contiguous fragments into a single flat stats map. The sum/extreme
     * arithmetic is delegated to the shared {@link SourceStatisticsSerializer#mergeStatistics} (the
     * same algorithm Parquet's multi-row-group merge uses), so each fragment's typed statistics are
     * re-serialized to the flat wire map here.
     */
    private static Map<String, Object> foldFragments(
        List<SourceStatsContribution.StripeFragment> chain,
        long mtimeMillis,
        String fingerprint
    ) {
        List<Map<String, Object>> maps = new ArrayList<>(chain.size());
        for (SourceStatsContribution.StripeFragment f : chain) {
            // Fragments in a chain are already required to agree on their read configuration (foldStripeFragments),
            // so any one of them carries the chain's — and the licence rides the same way. Hardcoding it off here
            // would leave a chunked FAIL_FAST read unable to license the crossing a whole-file FAIL_FAST read can,
            // an asymmetry with no reason behind it.
            maps.add(toFlatMap(f.stats(), f.mtimeMillis(), f.configFingerprint(), f.readConfig(), f.rowCountReadConfigIndependent()));
        }
        // Shared merge+rekey tail: for a single-fragment chain toFlatMap already attached the same
        // mtime/fingerprint (foldStripeFragments enforces they agree across the chain), so the rekey
        // is an idempotent overwrite.
        // Every fragment in a chain agrees on its read configuration; the licence is a property of the producing
        // policy, so it holds only if EVERY fragment carried it.
        boolean licensed = chain.isEmpty() == false
            && chain.stream().allMatch(SourceStatsContribution.StripeFragment::rowCountReadConfigIndependent);
        return mergeStripesAndRekey(maps, mtimeMillis, fingerprint, chain.isEmpty() ? null : chain.get(0).readConfig(), licensed);
    }

    /**
     * Commits one query's complete stripes into every matching schema-cache entry, idempotently:
     * a stripe key re-committed by a sibling scan overwrites with identical content (the fold is a
     * pure function of the stripe's bytes), so double-counting is unrepresentable. When the
     * accumulated entry holds stripes {@code 0..K} and the EOF marker, their fold is written as the
     * whole-file {@code _stats.*} keys — the optimizer's existing warm short-circuit input —
     * making the short-circuit deterministic: complete knowledge implies enrichment, possibly
     * assembled across queries.
     *
     * @return the whole-file {@code _stats.*} fold when this commit brought (any matching entry for)
     *         the file to whole-file completeness, else {@code null}. Input to the dataset-aggregate
     *         promise fulfillment: the fold is a pure function of the file's bytes at
     *         {@code (mtime, fingerprint)}, so whichever matching entry completed first is authoritative.
     */
    @Nullable
    private Map<String, Object> commitStripeDelta(
        String path,
        Provenance provenance,
        StripeDelta delta,
        @Nullable List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> fallback
    ) {
        if (enabled == false || path == null) {
            return null;
        }
        if (delta.mtimeMillis() < 0) {
            return null; // no freshness key — cannot match an entry
        }
        // Serialize the read-modify-write per file path: concurrent commits of different stripes for the
        // same file would otherwise each copy the same entry snapshot and the later put would drop the
        // earlier stripe (lost update). Commits are coordinator-side and infrequent.
        try (Releasable ignored = stripeCommitLocks.acquire(path)) {
            return applyStripeDelta(path, provenance, delta, fallback);
        }
    }

    /**
     * The locked read-modify-write of {@link #commitStripeDelta}: collect matching entries via
     * {@link #collectMatchingEntries} (live cache, snapshot fallback), then write one
     * {@link StatisticsRecord} per match.
     * Must run holding the per-path {@link #stripeCommitLocks} lock. Returns the first completed
     * whole-file fold (see {@link #commitStripeDelta}).
     */
    @Nullable
    private Map<String, Object> applyStripeDelta(
        String path,
        Provenance provenance,
        StripeDelta delta,
        @Nullable List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> fallback
    ) {
        Map<String, Object> completedFold = null;
        List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> matchingEntries = collectMatchingEntries(
            path,
            delta.mtimeMillis(),
            delta.fingerprint(),
            provenance,
            fallback
        );
        // Schema records differing only in their sample depth share one statistics address (see StatisticsKey),
        // and stripe state accumulates, so each address takes this delta once.
        Set<StatisticsKey> applied = new HashSet<>();
        for (Map.Entry<SchemaCacheKey, SchemaCacheEntry> match : matchingEntries) {
            SchemaCacheKey key = match.getKey();
            SchemaCacheEntry schemaRecord = match.getValue();

            // The schema record is matched for its TYPES and never written: stripe state is a measurement, so it
            // lives at the statistics address for the read that produced it. There is no longer a kind check
            // here, because collectMatchingEntries walks the schema store and the schema store holds one kind
            // of fact. The check this replaces existed because both kinds shared a store, and the sibling
            // whole-file arm had it while this one did not — which was a shipped defect.
            StatisticsKey statsKey = StatisticsKey.of(key, delta.readConfig());
            // Read-shape gate, stricter than the whole-file path's: stripe state is an accumulating fold, so a
            // foreign-configured delta cannot contribute even its row count without mixing two reads' stripes
            // into one cover. Same-shape only; anything else safe-misses to a scan. The gate is now the address
            // itself for the stripe state, and this comparison keeps a delta off a file whose schema record was
            // resolved under a different read, where the types below would be the wrong ones to coerce against.
            if (Objects.equals(readConfigStampOf(schemaRecord), delta.readConfig()) == false) {
                continue;
            }
            if (applied.add(statsKey) == false) {
                continue;
            }
            StatisticsRecord priorStats = statisticsStore.get(statsKey);
            Map<String, Object> enriched = new HashMap<>(priorStats == null ? Map.of() : priorStats.measurements());
            enriched.putAll(statisticsIdentity(schemaRecord));
            // Grid identity gate: stripe ordinals are only comparable within one grid. If the committed stripe
            // state was accumulated on a DIFFERENT grid (data nodes running different stripe.size values —
            // rolling restart, config drift), merging this delta's ordinals into it would let the 0..K fold
            // serve a silently wrong count over a "complete" cover. Clear the stale-grid state and restart
            // accumulation on this delta's grid (safe-miss, never mixed). Stripes with NO stamp predate the
            // stamp — their grid is unknowable, same reset. Likewise for the object version the stripes were read at.
            Object entryGrid = enriched.get(ExternalStats.STRIPE_GRID_KEY);
            boolean gridMatches = entryGrid instanceof Number n && n.longValue() == delta.stripeSize();
            if (gridMatches == false || Objects.equals(enriched.get(ExternalStats.STRIPE_VERSION_KEY), provenance.version()) == false) {
                clearStripeState(enriched);
            }
            enriched.put(ExternalStats.STRIPE_GRID_KEY, delta.stripeSize());
            if (provenance.version() != null) {
                enriched.put(ExternalStats.STRIPE_VERSION_KEY, provenance.version());
            }
            for (Map.Entry<Long, Map<String, Object>> stripe : delta.stripes().entrySet()) {
                // Push the resolved column type down to each stripe's min/max before it is stored, so the
                // 0..K fold (foldCommittedStripes -> mergeStatistics) never folds a Long extremum against a
                // Double one for the same column. The types are the schema record's OWN, which is sound here
                // precisely because the gate above established that this delta's read IS that record's read.
                // dropUnrepresentable=false: an unrepresentable value is left for that fold's POISON to
                // safe-miss the whole column (a per-stripe drop would fold a subset).
                Map<String, Object> stripeStats = coerceColumnStatsToResolvedTypes(stripe.getValue(), schemaRecord.schema(), false);
                enriched.put(ExternalStats.STRIPE_ENTRY_PREFIX + stripe.getKey(), stripeStats);
            }
            if (delta.lastStripeOrdinal() >= 0) {
                enriched.put(ExternalStats.STRIPE_LAST_INDEX_KEY, delta.lastStripeOrdinal());
            }
            Map<String, Object> wholeFile = foldCommittedStripes(enriched, delta);
            if (wholeFile != null) {
                clearStripeState(enriched); // compaction: the fold subsumes the stripes; weight back to O(1)
                enriched.putAll(wholeFile);
                if (completedFold == null) {
                    completedFold = wholeFile;
                }
            }
            statisticsStore.putIfWithinCeiling(statsKey, new StatisticsRecord(enriched));
        }
        return completedFold;
    }

    /**
     * Normalizes a contribution's per-column {@code min}/{@code max} to the cache entry's RESOLVED column
     * type before it is merged in. This pushes the aggregate's type down to the stats layer: a column's
     * resolved {@link DataType} (each field's type in the entry's {@code schema}) is exactly the type the query's MIN/MAX
     * aggregate reads the column as ({@code af.dataType()}), so once every contribution's min/max is in that
     * type, the merge only ever folds same-typed values and the served value is bit-identical to a full scan.
     *
     * <p>Why this is needed: a sample-inferred reader (NDJSON typing a UInt64 column LONG on a read whose
     * sample saw only {@code <= Long.MAX}, DOUBLE on a read that hit a bigger value) can contribute a
     * {@code Long} extremum from one stripe and a {@code Double} from another for the SAME column. Folding a
     * {@code Long} with a {@code Double} hits {@code SplitStats}'s "intentionally incompatible above 2^53"
     * branch → POISON → the column's min/max is dropped → safe-miss → full scan. Coercing every contribution
     * to the resolved type up front removes the collision at its source.
     *
     * <p>Coercion preserves the extremum (it is NOT bit-exact above 2^53): IEEE round-to-nearest is monotonic,
     * so {@code (double) max(longs) == max((double) longs)} — an individual value may round, but a full scan
     * reads the column in the same resolved DOUBLE type and rounds it identically, so the served value equals
     * the scan's (result-parity, not bit-exactness).
     * When a value cannot be represented in the resolved type (the genuinely inconsistent case — e.g. a
     * {@code Double > Long.MAX} for a column the entry resolved to LONG), it is NOT coerced: in the stripe
     * path ({@code dropUnrepresentable=false}) it is left for the existing POISON fold to safe-miss the whole
     * column; in the whole-file path ({@code dropUnrepresentable=true}, no POISON fold) its min/max is dropped
     * so the serve safe-misses rather than coercing a wrong value (e.g. {@code ((Number) d).longValue()}
     * overflow garbage). Returns the input unchanged when no column needed coercion.
     */
    static Map<String, Object> coerceColumnStatsToResolvedTypes(
        Map<String, Object> statsMap,
        List<DatasetField> columns,
        boolean dropUnrepresentable
    ) {
        if (statsMap == null || statsMap.isEmpty() || columns == null) {
            return statsMap;
        }
        Map<String, Object> out = null; // copied lazily, only if some column actually needs a change
        for (DatasetField column : columns) {
            DataType type = column.dataType();
            if (isNumericStatType(type) == false) {
                continue; // BYTESREF / BOOLEAN min/max carry no Long-vs-Double ambiguity
            }
            for (String[] pair : List.of(
                new String[] {
                    SourceStatisticsSerializer.columnMinKey(column.name()),
                    SourceStatisticsSerializer.columnMinUnservableKey(column.name()) },
                new String[] {
                    SourceStatisticsSerializer.columnMaxKey(column.name()),
                    SourceStatisticsSerializer.columnMaxUnservableKey(column.name()) }
            )) {
                String key = pair[0];
                Object value = statsMap.get(key);
                if (value instanceof Number == false) {
                    // A non-null, non-Number extremum on a numeric-typed column is cross-declaration garbage — e.g. a
                    // keyword min reconciled (the reconcile matches on path+mtime+config, never the declared type) onto a
                    // column another dataset over the same file declares numeric. It can never be served: buildBlock
                    // casts the extremum to (Number) and would ClassCastException. Drop it and mark the extremum
                    // unservable so the serve safe-misses (re-scans) rather than crashing. (value == null is a genuinely
                    // absent stat — nothing to do.)
                    if (value != null) {
                        if (out == null) {
                            out = new HashMap<>(statsMap);
                        }
                        out.remove(key);
                        out.put(pair[1], Boolean.TRUE);
                    }
                    continue;
                }
                Object coerced = coerceNumberToType((Number) value, type); // null => not representable in `type`
                if (coerced != null) {
                    if (coerced.equals(value)) {
                        continue; // already the resolved type — no change
                    }
                    if (out == null) {
                        out = new HashMap<>(statsMap);
                    }
                    out.put(key, coerced);
                } else if (dropUnrepresentable) {
                    if (out == null) {
                        out = new HashMap<>(statsMap);
                    }
                    // Not representable in the resolved type on the whole-file (last-writer-wins) path. Merely
                    // REMOVING the value would let a STALE committed extremum survive the reconcile's putAll
                    // overlay (enriched keeps the old value the removed key no longer overwrites); write the
                    // unservable MARKER instead (and drop the value) so marker-wins normalization in
                    // SplitStats.of forces a safe-miss over any stale value.
                    out.remove(key);
                    out.put(pair[1], Boolean.TRUE);
                }
                // else: not representable on the stripe path — leave it for the POISON fold to safe-miss.
            }
        }
        return out != null ? out : statsMap;
    }

    /** True for the types whose min/max is a numeric value that can flap Long/Double across sampled reads. */
    private static boolean isNumericStatType(DataType type) {
        // A type is numeric-coercible iff the shared table assigns it a non-NONE coercion. This is ORTHOGONAL
        // to servability — the counters are servable but NOT numeric-coercible (dispatching on servable() would
        // wrongly coerce them), while UNSIGNED_LONG is both servable and EXACT_LONG-coercible (it still needs the
        // stale-extremum drop) — so it dispatches on coercion(), not servable().
        ColumnStatTypeSupport support = ColumnStatTypeSupport.of(type);
        return support != null && support.coercion() != ColumnStatTypeSupport.StatCoercion.NONE;
    }

    /**
     * Coerces a min/max {@link Number} to the Java representation of the column's resolved {@link DataType},
     * or {@code null} when the value cannot be represented exactly in that type. DOUBLE accepts any number
     * (widening is exact for an extremum); LONG-family and INTEGER accept only values that round-trip exactly.
     */
    private static Object coerceNumberToType(Number value, DataType type) {
        return switch (ColumnStatTypeSupport.of(type).coercion()) {
            case WIDEN_DOUBLE -> value.doubleValue();
            case EXACT_LONG -> toExactLong(value);
            case EXACT_INT -> {
                Long l = toExactLong(value);
                yield (l != null && l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) ? Integer.valueOf(l.intValue()) : null;
            }
            // Unreachable: callers gate on isNumericStatType, so only non-NONE coercions reach here.
            case NONE -> throw new AssertionError("coerceNumberToType called for non-numeric stat type: " + type);
        };
    }

    /** The exact {@code long} value of {@code value}, or {@code null} if it has a fractional part or is out of long range. */
    private static Long toExactLong(Number value) {
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return value.longValue();
        }
        if (value instanceof Double || value instanceof Float) {
            double d = value.doubleValue();
            if (Double.isFinite(d) == false) {
                return null;
            }
            // Not DataTypeConverter.safeToLong: that rounds (Math.round) and throws out of range. An extremum
            // must be exact-or-miss, so we accept only a lossless round-trip and return null otherwise.
            long asLong = (long) d;
            return (double) asLong == d ? asLong : null;
        }
        return null;
    }

    /**
     * Folds the committed stripes {@code 0..K} of an enriched metadata map into whole-file
     * {@code _stats.*} keys, or {@code null} when the marker is unknown or any ordinal is missing —
     * the deterministic completeness predicate replacing the old per-query whole-file tiling.
     */
    private static Map<String, Object> foldCommittedStripes(Map<String, Object> enriched, StripeDelta delta) {
        long lastIndex = enriched.get(ExternalStats.STRIPE_LAST_INDEX_KEY) instanceof Number n ? n.longValue() : -1L;
        // The stripes folded here went through coerceColumnStatsToResolvedTypes when committed — see the
        // TRIPWIRE on foldQueryDeltaStripes for the coercion asymmetry between the two foldStripes callers.
        return foldStripes(lastIndex, k -> {
            if (enriched.get(ExternalStats.STRIPE_ENTRY_PREFIX + k) instanceof Map<?, ?> stripe) {
                @SuppressWarnings("unchecked")
                Map<String, Object> stripeMap = (Map<String, Object>) stripe;
                return stripeMap;
            }
            return null; // ordinal missing — knowledge incomplete, keep accumulating
        }, delta.mtimeMillis(), delta.fingerprint(), delta.readConfig(), delta.rowCountReadConfigIndependent());
    }

    /**
     * Drops the per-stripe accumulation state ({@code _stats.stripe.<k>} sub-entries, EOF marker, grid
     * and version stamps) from an entry's metadata, once the stripes can no longer contribute. Two call sites:
     * <ul>
     *   <li>After {@link #foldCommittedStripes} materializes the whole-file {@code _stats.*}, as weight
     *   compaction — the stripes' only purpose was composing partial knowledge until the file was fully
     *   covered. Retaining them makes the entry's cache weight O(stripe count), and a multi-file glob of
     *   many-stripe entries overflows the schema-cache budget; the LRU then evicts already-committed
     *   sibling entries and the all-or-nothing multi-file fold forces a full warm re-scan. Compacting is
     *   safe because the file is fully known: a later scan of the same (path, mtime, fingerprint)
     *   re-emits identical stripes idempotently, and a partial re-scan folds to null but leaves the
     *   committed whole-file stats in place.</li>
     *   <li>On the grid- or version-mismatch reset in {@link #applyStripeDelta} — stale-grid ordinals, or
     *   stripes of another object version, are incomparable with the delta's, so accumulation restarts.</li>
     * </ul>
     */
    private static void clearStripeState(Map<String, Object> enriched) {
        enriched.keySet().removeIf(ExternalStats::isStripeBookkeeping);
    }

    /**
     * Folds duplicate whole-file contributions for one path into one map, or refuses them.
     * <p>
     * {@code _stats.columns.*} entries are unioned, since a schema-probe pass projects fewer columns than the
     * data scan. Every other disagreement returns {@code null} and the caller skips caching that path.
     * <p>
     * No disagreement is asserted on. A contribution is addressed by its path alone, so two datasets reading
     * different files under one object name arrive as one list and this method cannot tell them from one file
     * measured twice. {@link #foldStripeFragments} safe-misses for the same reason.
     */
    private static Map<String, Object> mergeWholeFileContributions(String path, List<SourceStatsContribution.WholeFile> wholeFile) {
        // The whole-file column-union below keys off the flat _stats.* layout, so re-serialize the
        // typed contributions to the wire map at this boundary (mirrors foldFragments).
        List<Map<String, Object>> maps = new ArrayList<>(wholeFile.size());
        for (SourceStatsContribution.WholeFile wf : wholeFile) {
            maps.add(toFlatMap(wf.stats(), wf.mtimeMillis(), wf.configFingerprint(), wf.readConfig(), wf.rowCountReadConfigIndependent()));
        }
        if (maps.size() == 1) {
            return maps.get(0);
        }
        Map<String, Object> base = maps.get(0);
        Map<String, Object> merged = new HashMap<>(base);
        for (int i = 1; i < maps.size(); i++) {
            Map<String, Object> next = maps.get(i);
            if (sameRead(base, next) == false) {
                // Merging would relabel one read's measurements as the other's: the merge keeps the first
                // contribution's identity.
                return refused(
                    path,
                    "read configuration",
                    base.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) + "/" + base.get(ExternalStats.CONFIG_FINGERPRINT_KEY),
                    next.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) + "/" + next.get(ExternalStats.CONFIG_FINGERPRINT_KEY)
                );
            }
            if (agreesWithBase(base, next) == false) {
                // Same configuration, different row count or mtime: not one file measured twice.
                String key = sameNumericOrEqual(
                    base.get(SourceStatisticsSerializer.STATS_ROW_COUNT),
                    next.get(SourceStatisticsSerializer.STATS_ROW_COUNT)
                ) ? ExternalStats.MTIME_MILLIS_KEY : SourceStatisticsSerializer.STATS_ROW_COUNT;
                return refused(path, key, base.get(key), next.get(key));
            }
            for (Map.Entry<String, Object> e : next.entrySet()) {
                if (e.getKey().startsWith(SourceStatisticsSerializer.STATS_COL_PREFIX)) {
                    Object prev = merged.putIfAbsent(e.getKey(), e.getValue());
                    if (prev != null && Objects.equals(prev, e.getValue()) == false) {
                        // Equal row count and mtime do not establish one file: a replica copied with its
                        // timestamp preserved measures the same rows and different columns.
                        return refusedOnColumnStat(path, e.getKey());
                    }
                }
            }
        }
        return merged;
    }

    /**
     * Names the disagreement that refused a merge, so a non-deterministic read of one file stays visible.
     * Callers pass row counts, mtimes and fingerprints; a value out of the data goes to {@link #refusedOnColumnStat}.
     * The path is redacted: for an https resource it is a pre-signed URL whose query string is the signature.
     *
     * @return {@code null} always, so a refusal reads as one statement
     */
    /**
     * As {@link #refused}, naming the column statistic but not its values: a minimum or maximum is a value out of
     * the data itself.
     *
     * @return {@code null} always, so a refusal reads as one statement
     */
    private static Map<String, Object> refusedOnColumnStat(String path, String key) {
        logger.debug("whole-file contributions for [{}] disagree on column statistic [{}]", ExternalFailures.redactHttpUrl(path), key);
        return null;
    }

    private static Map<String, Object> refused(String path, String what, Object mine, Object theirs) {
        logger.debug(
            "whole-file contributions for [{}] disagree on [{}]: [{}] against [{}]",
            ExternalFailures.redactHttpUrl(path),
            what,
            mine,
            theirs
        );
        return null;
    }

    /**
     * Whether two contributions for one path came from the same read: same resolved read configuration and same
     * format configuration. Either may legitimately differ, so this gate safe-misses rather than asserting.
     */
    private static boolean sameRead(Map<String, Object> a, Map<String, Object> b) {
        return Objects.equals(a.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY), b.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY))
            && Objects.equals(a.get(ExternalStats.CONFIG_FINGERPRINT_KEY), b.get(ExternalStats.CONFIG_FINGERPRINT_KEY));
    }

    /**
     * Whether two identically configured whole-file contributions for one path agree on row count and mtime.
     * The fingerprints belong to {@link #sameRead}, which refuses on either before this is reached.
     */
    private static boolean agreesWithBase(Map<String, Object> a, Map<String, Object> b) {
        return sameNumericOrEqual(a.get(SourceStatisticsSerializer.STATS_ROW_COUNT), b.get(SourceStatisticsSerializer.STATS_ROW_COUNT))
            && sameNumericOrEqual(a.get(ExternalStats.MTIME_MILLIS_KEY), b.get(ExternalStats.MTIME_MILLIS_KEY));
    }

    private static boolean sameNumericOrEqual(Object a, Object b) {
        if (a instanceof Number na && b instanceof Number nb) {
            return na.longValue() == nb.longValue();
        }
        return Objects.equals(a, b);
    }

    /**
     * Reconciles already-merged data-node-captured source stats into the STATISTICS cache. For each
     * {@code (path, mergedStats)} entry, finds the cached {@link SchemaCacheEntry} whose location and mtime
     * match - the schema record is what identifies the file and supplies the types - and writes the merged
     * {@code _stats.*} keys to the statistics store, addressed by the read that produced them.
     * <p>
     * The schema record itself is never written here: it describes the file, and a measurement is a property
     * of a read. Entries with no schema-record match are ignored, and the warm path triggers a fresh
     * metadata() call on the next query.
     */
    public void reconcileSourceStats(Map<String, Map<String, Object>> mergedStatsPerFile) {
        if (enabled == false || mergedStatsPerFile == null || mergedStatsPerFile.isEmpty()) {
            return;
        }
        List<FileStats> unstamped = new ArrayList<>(mergedStatsPerFile.size());
        mergedStatsPerFile.forEach((path, stats) -> unstamped.add(new FileStats(path, Provenance.UNKNOWN, stats)));
        reconcileSourceStats(unstamped, snapshotEntriesByPath(mergedStatsPerFile.keySet()));
    }

    /**
     * Snapshot-aware body of {@link #reconcileSourceStats}. {@code preCommitSnapshot} is the pre-reconcile
     * per-path entry snapshot (see {@link #snapshotEntriesByPath}), consulted only when the live cache
     * has no match — the sibling-commit weight-sweep case described there. Same discipline as
     * {@link #applyStripeDelta}.
     */
    private void reconcileSourceStats(
        List<FileStats> mergedStatsPerFile,
        Map<String, List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>>> preCommitSnapshot
    ) {
        if (enabled == false || mergedStatsPerFile.isEmpty()) {
            return;
        }
        for (FileStats entry : mergedStatsPerFile) {
            String path = entry.path();
            Map<String, Object> mergedStats = entry.stats();
            if (path == null || mergedStats == null || mergedStats.isEmpty()) {
                continue;
            }
            Object mtimeObj = mergedStats.get(ExternalStats.MTIME_MILLIS_KEY);
            if (mtimeObj instanceof Number == false) {
                continue;
            }
            long mtimeMillis = ((Number) mtimeObj).longValue();
            // Address the record by the schema entry whose config matches the contribution. A schema key carries
            // its participants report, so the SAME file can have several entries — one per way of reading it (e.g.
            // header_row=true vs header_row=false count rows differently). The config fingerprint disambiguates
            // them, and it is node-stable because both sides ask the same reader for it: the data node's
            // contribution and the coordinator's entry derive it from one place, so the guard holds across JVMs
            // (coordinator != data node) — the warm short-circuit's whole point.
            Object contributionFingerprint = mergedStats.get(ExternalStats.CONFIG_FINGERPRINT_KEY);
            // Serialize the read-modify-write per file path with the same lock commitStripeDelta uses:
            // this method and applyStripeDelta both collect matching entries under forEach, then enrich
            // and re-put each. A reconcile racing a stripe commit (or another reconcile) for the same
            // path would otherwise each snapshot the same entry and the later put would drop the
            // earlier's enrichment (lost update). The lock keyspace (canonical path) is shared, so the
            // two writers serialize against each other.
            try (Releasable ignored = stripeCommitLocks.acquire(path)) {
                List<Map.Entry<SchemaCacheKey, SchemaCacheEntry>> matchingEntries = collectMatchingEntries(
                    path,
                    mtimeMillis,
                    contributionFingerprint,
                    entry.provenance(),
                    preCommitSnapshot.get(path)
                );
                // Read directly, as applicableStats does, and with its rule: an empty string is not a stamp, so
                // absence and "" stay indistinguishable to every comparator.
                Object stamp = mergedStats.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
                String contributionReadConfig = stamp instanceof String str && str.isEmpty() == false ? str : null;
                // Schema records differing only in their sample depth share one statistics address (see
                // StatisticsKey), so the writes are collected per address and filed once. Where one record's own
                // read and another's harvested read land on the same address, the own read wins: it is the same
                // read, normalised against its own types, and filing the raw harvest over or under it would keep
                // an extremum the coercion dropped.
                Map<StatisticsKey, PendingStatistics> pending = new LinkedHashMap<>();
                for (Map.Entry<SchemaCacheKey, SchemaCacheEntry> match : matchingEntries) {
                    SchemaCacheKey key = match.getKey();
                    SchemaCacheEntry existing = match.getValue();

                    // The schema record is never written here any more: it describes the file, and a measurement
                    // is a property of a read. Everything this loop files goes to the statistics store, under
                    // the read that produced it.
                    //
                    // Two addresses, and they differ only in whose types the measurement is normalised against.
                    String ownRead = readConfigStampOf(existing);
                    Map<String, Object> applicable = applicableStats(existing, mergedStats);

                    // (1) The file's OWN read — the one the schema record was resolved under. What
                    // applicableStats admits is normalised against this record's types, which are the right
                    // types precisely because this address IS this record's read. A strict licence admits the
                    // physical row count alone, so that is all this address takes.
                    if (applicable != null) {
                        Map<String, Object> coerced = coerceColumnStatsToResolvedTypes(applicable, existing.schema(), true);
                        pending.put(StatisticsKey.of(key, ownRead), new PendingStatistics(statisticsIdentity(existing), coerced));
                    }

                    // (2) The read that actually produced this harvest, when it is not the record's own. Stored
                    // as harvested, with no coercion at all: there is no record whose types are the right ones
                    // to normalise against, and inventing one is exactly what used to go wrong. A measurement
                    // the own-read address did not take WHOLE still belongs to its own read rather than being
                    // dropped, which covers both a refusal and the licensed partial admission that is the
                    // default error mode.
                    if (applicable != mergedStats && Objects.equals(contributionReadConfig, ownRead) == false) {
                        pending.putIfAbsent(
                            StatisticsKey.of(key, contributionReadConfig),
                            new PendingStatistics(statisticsIdentity(existing), mergedStats)
                        );
                    }
                }
                pending.forEach((statsKey, write) -> fileStatistics(statsKey, write.identity(), write.measurements()));
            }
        }
    }

    /**
     * What the read {@code readConfig} measured about this file, or {@code null} on a miss.
     * <p>
     * The peek half of the warm path: a schema record describes the file and is fetched first, and this is
     * consulted only when that record cannot answer the bound read. Never invokes a loader — a statistics
     * record is written by the reconcile, not computed on demand, so a miss here means "not harvested yet"
     * rather than "needs fetching".
     */
    @Nullable
    public Map<String, Object> getStatistics(StatisticsKey key) {
        if (enabled == false || key == null) {
            return null;
        }
        StatisticsRecord record = statisticsStore.get(key);
        return record == null ? null : record.measurements();
    }

    /** The read a record was committed under, or {@code null} when its rail stamped none. */
    @Nullable
    private static String readConfigStampOf(SchemaCacheEntry entry) {
        return entry.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) instanceof String s && s.isEmpty() == false ? s : null;
    }

    /**
     * The two keys contribution matching compares on, taken from the schema record this measurement is about.
     * <p>
     * Re-taken on every write rather than inherited from whatever is already at the address, so an accumulating
     * record cannot carry a stale mtime or format fingerprint forward. Everything else about the schema record —
     * its columns, its types, its warnings — is deliberately not here: a statistics record holds no shape.
     */
    private static Map<String, Object> statisticsIdentity(SchemaCacheEntry schemaRecord) {
        Map<String, Object> identity = new HashMap<>(2);
        Object mtime = schemaRecord.safeMetadata().get(ExternalStats.MTIME_MILLIS_KEY);
        if (mtime != null) {
            identity.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
        }
        Object fingerprint = schemaRecord.safeMetadata().get(ExternalStats.CONFIG_FINGERPRINT_KEY);
        if (fingerprint != null) {
            identity.put(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint);
        }
        return identity;
    }

    /**
     * Files {@code measurements} at {@code key}, accumulating over whatever this read has already committed
     * there.
     * <p>
     * Accumulating rather than replacing, because different cold queries harvest different columns under
     * PROJECTED scope: a harvest of {@code MIN(a)} followed by one of {@code MIN(b)} must leave both, or a file
     * queried with alternating projections re-reads every time — the cost this addressing exists to remove.
     * The identity keys are layered under the measurements and re-taken per write, so accumulation cannot
     * outlive the file version it describes.
     */
       /** One reconcile write, held until every matching schema record has said what goes to its address. */
    private record PendingStatistics(Map<String, Object> identity, Map<String, Object> measurements) {}

    private void fileStatistics(StatisticsKey key, Map<String, Object> identity, Map<String, Object> measurements) {
        StatisticsRecord prior = statisticsStore.get(key);
        Map<String, Object> merged = new HashMap<>(prior == null ? Map.of() : prior.measurements());
        merged.putAll(identity);
        merged.putAll(measurements);
        statisticsStore.putIfWithinCeiling(key, new StatisticsRecord(merged));
    }

    public void setEnabledChangeObserver(@Nullable Consumer<Boolean> observer) {
        this.enabledChangeObserver = observer;
    }

    public void setEnabled(boolean enabled) {
        boolean changed = false;
        if (enabled == false && this.enabled) {
            this.enabled = false;
            clearAll();
            logger.info("External source cache disabled and cleared");
            changed = true;
        } else if (enabled && this.enabled == false) {
            this.enabled = true;
            logger.info("External source cache re-enabled");
            changed = true;
        }
        if (changed) {
            Consumer<Boolean> observer = enabledChangeObserver;
            if (observer != null) {
                observer.accept(enabled);
            }
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Drops the listings of the datasets a query read, so the next query lists them again. A query whose read failed with the
     * object-changed condition names the listings it used, and every cached listing of those datasets goes too: a dataset is cached
     * under one key per filter-hint set, and split discovery builds keys that the query did not record. A dataset is matched by
     * its scheme, bucket, prefix and storage identity, so another store with the same bucket and prefix keeps its listings, as
     * do other datasets. Entries that differ only in their credentials or dataset definition read the same objects, so they are
     * dropped too.
     */
    public void invalidateListings(Collection<ListingCacheKey> used) {
        Set<List<String>> datasets = new HashSet<>();
        long mask = 0L;
        for (ListingCacheKey key : used) {
            List<String> id = datasetId(key);
            datasets.add(id);
            mask |= 1L << listingPartitionOf(id);
        }
        for (; mask != 0L; mask &= mask - 1) {
            listingInFlightCache.invalidatePartitionIf(Long.numberOfTrailingZeros(mask), k -> datasets.contains(datasetId(k)));
        }
    }

    private static List<String> datasetId(ListingCacheKey key) {
        return datasetId(key.scheme(), key.bucketOrContainer(), key.prefixAndGlob(), key.storageIdentity());
    }

    private static List<String> datasetId(String scheme, String bucket, String prefix, String identity) {
        return List.of(
            Objects.toString(scheme, ""),
            Objects.toString(bucket, ""),
            Objects.toString(prefix, ""),
            Objects.toString(identity, "")
        );
    }

    /**
     * Drops every cached listing of the dataset at {@code location} for {@code storageIdentity}, so the next list of
     * that prefix runs against the store. Hint variants and credential identities that share the scheme, bucket,
     * prefix and storage identity all go: a deleted object is gone for every filter over that prefix. Another dataset
     * or another endpoint that happens to share the bucket name keeps its listings.
     */
    public void invalidateListingsAt(StoragePath location, String storageIdentity) {
        if (location == null) {
            return;
        }
        List<String> target = datasetId(location.scheme(), location.host(), location.path(), storageIdentity);
        listingInFlightCache.invalidatePartitionIf(listingPartitionOf(target), key -> target.equals(datasetId(key)));
    }

    /**
     * Invalidates all cached listings (complete and prefix) for {@code key}'s dataset only when
     * the resident prefix's {@code chainId} and continuation token still match the caller's
     * failing token. Prevents transient, late stale-token, or unrelated-partition errors from
     * wiping a freshly listed entry.
     */
    public boolean invalidateIfPrefixTokenMatches(ListingCacheKey key, String expectedToken, long expectedChainId) {
        if (enabled == false || key == null || expectedToken == null || expectedChainId <= 0) {
            return false;
        }
        List<String> target = datasetId(key);
        return listingInFlightCache.invalidatePartitionIf(key, () -> {
            return listingStore.cache().getIfCompleted(key) instanceof PrefixListingEntry cur
                && cur.chainId() == expectedChainId
                && Objects.equals(cur.nextToken(), expectedToken);
        }, k -> target.equals(datasetId(k)));
    }

    /** Drops the given file-metadata entries; see {@link #invalidateListings}. */
    public void invalidateFileMetadata(Collection<FileMetadataCacheKey> keys) {
        for (FileMetadataCacheKey key : keys) {
            fileMetadataCache.invalidate(key);
        }
    }

    public void clearAll() {
        schemaStore.invalidateAll();
        statisticsStore.invalidateAll();
        datasetAggregateStore.invalidateAll();
        fileMetadataCache.invalidateAll();
        listingInFlightCache.clear();
        synchronized (pendingDatasetAggregates) {
            pendingDatasetAggregates.clear();
        }
    }

    /**
     * Per-store occupancy and traffic. {@code weight_bytes} is the store's own running weight, the figure its
     * budget is enforced against - the counts beside it cannot stand in for it, because one many-striped file's
     * entry can outweigh thousands of narrow ones. Without it the budget split across the stores can only be
     * asserted, never measured.
     */
    public Map<String, Object> usageStats() {
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("enabled", enabled);
        stats.put("max_total_bytes", maxTotalBytes);
        stats.put("schema_budget_bytes", schemaStore.budgetBytes());
        stats.put("schema_max_entry_bytes", schemaStore.maxEntryBytes());
        stats.put("statistics_budget_bytes", statisticsStore.budgetBytes());
        stats.put("statistics_max_entry_bytes", statisticsStore.maxEntryBytes());
        stats.put("dataset_aggregate_max_entry_bytes", datasetAggregateStore.maxEntryBytes());

        schemaStore.reportInto(stats);
        statisticsStore.reportInto(stats);

        // No weight_bytes for this one. It is the only cache here with no weigher, so Cache#weight accumulates
        // the default one-per-entry and returns exactly what count() already reports - publishing that under a
        // bytes name would read as 100,000 bytes where the real figure is the key strings, which nothing bounds
        // (see the cap on FILE_METADATA_CACHE_MAX_ENTRIES). Reporting an entry count as bytes is worse than
        // reporting nothing, because it answers the question an operator actually asked, wrongly.
        stats.put("file_metadata_cache.count", fileMetadataCache.count());
        stats.put("file_metadata_cache.hits", fileMetadataCache.stats().getHits());
        stats.put("file_metadata_cache.misses", fileMetadataCache.stats().getMisses());
        stats.put("file_metadata_cache.evictions", fileMetadataCache.stats().getEvictions());

        listingStore.reportInto(stats);

        // Not reportInto: this store's hit and miss counters are resolver-driven at the serve decision and
        // live under the "dataset_aggregate." prefix below, so emitting cache-level ones here would publish two
        // different meanings under names a reader would take for the same thing.
        stats.put("dataset_aggregate_cache.count", datasetAggregateStore.cache().count());
        stats.put("dataset_aggregate_cache.weight_bytes", datasetAggregateStore.cache().weight());
        stats.put("dataset_aggregate_cache.evictions", datasetAggregateStore.cache().stats().getEvictions());
        stats.put("dataset_aggregate.hits", datasetAggregateHits.sum());
        stats.put("dataset_aggregate.misses", datasetAggregateMisses.sum());
        synchronized (pendingDatasetAggregates) {
            stats.put("dataset_aggregate.pending", pendingDatasetAggregates.size());
        }
        stats.put("stats_aggregate.incomplete", statsAggregateIncomplete.sum());
        stats.put("schema_fan_out.refused", schemaFanOutRefused.sum());

        return stats;
    }

    @Override
    public void close() {
        clearAll();
    }

    // Visible for testing
    Cache<SchemaCacheKey, SchemaCacheEntry> schemaCache() {
        return schemaStore.cache();
    }

    // Visible for testing
    Cache<StatisticsKey, StatisticsRecord> statisticsCache() {
        return statisticsStore.cache();
    }

    // Visible for testing
    Cache<FileMetadataCacheKey, FileMetadata> fileMetadataCache() {
        return fileMetadataCache;
    }

    // Visible for testing
    Cache<DatasetAggregateKey, DatasetAggregate> datasetAggregateCache() {
        return datasetAggregateStore.cache();
    }

    // Visible for testing
    Cache<ListingCacheKey, ListingCacheEntry> listingCache() {
        return listingStore.cache();
    }
}
