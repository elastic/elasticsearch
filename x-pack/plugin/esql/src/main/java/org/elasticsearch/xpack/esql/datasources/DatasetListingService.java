/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;

/**
 * Lists a dataset's objects: the node's live listing caps, and the shared listing cache in front of them.
 * <p>
 * Two callers list the same datasets. Resolution lists for the schema, and under a mode whose schema comes from one
 * file that listing is a prefix; split discovery then lists the query's own file set. Both owe the same two things —
 * the caps as the cluster currently has them rather than as this node started with them, and a cache hit when another
 * query has already listed the same pattern — and before this existed only the first of them paid either.
 * <p>
 * The cache-key build and the compute that fills it are kept in one method on purpose: the discriminator folded into
 * the key must describe exactly the {@code (path, hints)} the compute expands, or a filtered query's narrowed listing
 * is served to a later unfiltered one. That pairing is the reason this is a type rather than two static helpers.
 * <p>
 * More than one of these may exist on a node. They are adapters over shared state — one
 * {@link ExternalSourceCacheService}, one set of watched cap values — so two instances hit each other's entries and
 * read each other's updates; what must not be duplicated is the key-and-compute pairing above, and that lives here.
 */
public final class DatasetListingService {

    /** Notification emitted when a live listing completes and populates the listing cache. */
    public record RefreshedListing(ListingCacheKey listingKey, String path, Map<String, Object> config, FileList listing) {}

    @Nullable
    private final ExternalSourceCacheService cacheService;
    private final IntSupplier maxDiscoveredFiles;
    private final IntSupplier maxGlobExpansion;
    private final IntSupplier maxListedObjects;
    private final IntSupplier maxDirectoryListings;
    private final BooleanSupplier keyRangeSplitEnabled;
    private final int keyRangeConcurrencyCap;
    @Nullable
    private volatile Consumer<RefreshedListing> listingRefreshObserver;

    /**
     * @param cacheService the shared listing cache, or {@code null} to list live every time.
     * @param maxDiscoveredFiles live {@link ExternalSourceSettings#MAX_DISCOVERED_FILES} cap; {@code null} reads the
     *        node's own settings, which is what a test with no cluster state wants.
     * @param maxGlobExpansion live {@link ExternalSourceSettings#MAX_GLOB_EXPANSION} cap, same fallback.
     * @param maxListedObjects live {@link ExternalSourceSettings#MAX_LISTED_OBJECTS} cap, same fallback.
     */
    public DatasetListingService(
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects
    ) {
        this(settings, cacheService, maxDiscoveredFiles, maxGlobExpansion, maxListedObjects, null, null);
    }

    /**
     * @param maxDirectoryListings live {@link ExternalSourceSettings#MAX_DIRECTORY_LISTINGS} cap; {@code null} reads
     *        the node's own settings, same fallback as the other caps.
     */
    public DatasetListingService(
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects,
        @Nullable IntSupplier maxDirectoryListings
    ) {
        this(settings, cacheService, maxDiscoveredFiles, maxGlobExpansion, maxListedObjects, maxDirectoryListings, null);
    }

    /**
     * @param keyRangeSplitEnabled live {@link ExternalSourceSettings#KEY_RANGE_SPLIT_ENABLED} flag; {@code null} reads
     *        the node's own settings, same fallback as the caps.
     */
    public DatasetListingService(
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects,
        @Nullable IntSupplier maxDirectoryListings,
        @Nullable BooleanSupplier keyRangeSplitEnabled
    ) {
        Settings effective = settings != null ? settings : Settings.EMPTY;
        this.cacheService = cacheService;
        this.maxDiscoveredFiles = capOrSettings(maxDiscoveredFiles, ExternalSourceSettings.MAX_DISCOVERED_FILES, effective);
        this.maxGlobExpansion = capOrSettings(maxGlobExpansion, ExternalSourceSettings.MAX_GLOB_EXPANSION, effective);
        this.maxListedObjects = capOrSettings(maxListedObjects, ExternalSourceSettings.MAX_LISTED_OBJECTS, effective);
        this.maxDirectoryListings = capOrSettings(maxDirectoryListings, ExternalSourceSettings.MAX_DIRECTORY_LISTINGS, effective);
        this.keyRangeSplitEnabled = keyRangeSplitEnabled != null
            ? keyRangeSplitEnabled
            : () -> ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.get(effective);
        // Reserve half of the node's object-store permits for concurrent queries and Phase-2 footer reads.
        int permits = ExternalSourceSettings.blobStoreConcurrency(effective);
        this.keyRangeConcurrencyCap = permits > 0 ? Math.max(1, permits / 2) : Integer.MAX_VALUE;
    }

    private static IntSupplier capOrSettings(@Nullable IntSupplier supplied, Setting<Integer> setting, Settings settings) {
        return supplied != null ? supplied : () -> setting.get(settings);
    }

    @Nullable
    public ExternalSourceCacheService cacheService() {
        return cacheService;
    }

    /** Registers an optional observer notified whenever a complete live listing is computed. */
    public void setListingRefreshObserver(@Nullable Consumer<RefreshedListing> observer) {
        this.listingRefreshObserver = observer;
    }

    public int maxDiscoveredFiles() {
        return maxDiscoveredFiles.getAsInt();
    }

    public int maxGlobExpansion() {
        return maxGlobExpansion.getAsInt();
    }

    public int maxListedObjects() {
        return maxListedObjects.getAsInt();
    }

    public int maxDirectoryListings() {
        return maxDirectoryListings.getAsInt();
    }

    /**
     * Whether a listing over this provider may be cached. Providers with no stable metadata (HTTP) are excluded:
     * mtime-based invalidation cannot be trusted for them.
     */
    public boolean isCacheable(StorageProvider provider) {
        return cacheService != null && cacheService.isEnabled() && provider.supportsStableMetadata();
    }

    /** One live listing under the current caps. */
    public FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws Exception {
        return expand(path, provider, hints, config, storagePath, extents, memory, cancelled, null);
    }

    public FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange
    ) throws Exception {
        return GlobExpander.expandAndCompact(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles.getAsInt(),
            maxGlobExpansion.getAsInt(),
            maxListedObjects.getAsInt(),
            extents,
            memory,
            cancelled,
            folderRange,
            maxDirectoryListings.getAsInt()
        );
    }

    /**
     * Async counterpart of {@link #expand}: a wide glob is listed as concurrent per-prefix lists on {@code executor}
     * rather than on the calling thread, which neither blocks nor waits on a pool that still has to run the lists.
     * {@code listener} fires on whichever thread finishes last.
     *
     * @param concurrency how many per-prefix lists may run at once; at most one disables the fan-out
     */
    public void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<FileList> listener
    ) {
        expandAsync(path, provider, hints, config, storagePath, extents, memory, cancelled, concurrency, executor, listener, null);
    }

    public void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange
    ) {
        int keyRangeConcurrency = keyRangeSplitEnabled.getAsBoolean() ? Math.min(concurrency, keyRangeConcurrencyCap) : 0;
        expandAsync(
            path,
            provider,
            hints,
            config,
            storagePath,
            extents,
            memory,
            cancelled,
            concurrency,
            executor,
            listener,
            folderRange,
            keyRangeConcurrency
        );
    }

    private void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int keyRangeConcurrency
    ) {
        GlobExpander.expandAndCompactAsync(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles.getAsInt(),
            maxGlobExpansion.getAsInt(),
            maxListedObjects.getAsInt(),
            extents,
            memory,
            concurrency,
            cancelled,
            executor,
            listener,
            folderRange,
            maxDirectoryListings.getAsInt(),
            keyRangeConcurrency
        );
    }

    /**
     * Async counterpart of {@link #cachedListing}, with the same reservation rule. It keys on the extent it is
     * given; the synchronous overload always lists unbounded. Concurrent cold misses for one key share one
     * listing: the first query's listing is the one that runs, and the others wait on it rather than each
     * starting a fan-out. A query that waited allocated nothing in the walk, so
     * like a cache hit it reserves the listing's size here; a leader that was cancelled fails only itself, and the
     * others list again.
     * <p>
     * A bounded listing that comes back untruncated is the whole glob, not a prefix of it, so it is also
     * published under the unbounded address. A later query that needs the full dataset then hits rather than
     * listing again. A truncated prefix is not published there: that would serve a fraction of the dataset as
     * if it were all of it. An inference-anchor leftover is not the glob either.
     */
    public void cachedListingAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        Consumer<ListingCacheKey> usedListing,
        ListingExtents extents,
        ActionListener<FileList> listener
    ) {
        cachedListingAsync(
            path,
            storagePath,
            provider,
            storageIdentity,
            secretIdentity,
            hints,
            config,
            memory,
            cancelled,
            concurrency,
            executor,
            usedListing,
            extents,
            listener,
            null,
            false
        );
    }

    /**
     * Variant of {@link #cachedListingAsync} allowing background warming callers to translate non-cancellation
     * leader failures into {@link TaskCancelledException} so coalesced query followers transparently retry as
     * leader under their own retry and budget policies.
     */
    public void cachedListingAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        Consumer<ListingCacheKey> usedListing,
        ListingExtents extents,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        boolean leaderFailureAsCancellation
    ) {
        ListingCacheKey listingKey = listingCacheKey(
            path,
            storagePath,
            storageIdentity,
            secretIdentity,
            hints,
            config,
            extents,
            folderRange
        );
        ListingCacheKey canonicalKey = extents.boundsFileSet()
            ? listingCacheKey(path, storagePath, storageIdentity, secretIdentity, hints, config, ListingExtents.UNBOUNDED, folderRange)
            : listingKey;
        usedListing.accept(listingKey);
        long startGeneration = cacheService.captureListingGeneration(listingKey);
        // Set by whichever thread runs the compute and read by whichever completes the listing.
        AtomicBoolean computedHere = new AtomicBoolean();
        cacheService.getOrComputeListingAsync(listingKey, innerListener -> {
            computedHere.set(true);
            ActionListener<FileList> expandListener = leaderFailureAsCancellation ? innerListener.delegateResponse((l, e) -> {
                if (e instanceof TaskCancelledException || ExceptionsHelper.maybeError(e).isPresent()) {
                    l.onFailure(e);
                } else {
                    TaskCancelledException aborted = new TaskCancelledException("listing warm aborted");
                    aborted.initCause(e);
                    l.onFailure(aborted);
                }
            }) : innerListener;
            try {
                boolean keyRangeEnabled = keyRangeSplitEnabled.getAsBoolean();
                int keyRangeConcurrency = keyRangeEnabled ? Math.min(concurrency, keyRangeConcurrencyCap) : 0;
                // Background warming shares node permits with live queries, so cap only its key-range
                // fan-out at 2; normal folder fan-out keeps the caller's full concurrency.
                if (leaderFailureAsCancellation && keyRangeEnabled) {
                    keyRangeConcurrency = Math.min(keyRangeConcurrency, 2);
                }
                expandAsync(
                    path,
                    provider,
                    hints,
                    config,
                    storagePath,
                    extents,
                    memory,
                    cancelled,
                    concurrency,
                    executor,
                    expandListener,
                    folderRange,
                    keyRangeConcurrency
                );
            } catch (Exception e) {
                expandListener.onFailure(e);
            }
        }, ActionListener.wrap(listing -> {
            // Same refusal as the synchronous path, and for the same reason - except that the bound is now part of
            // the key, so a bounded prefix is addressed as a prefix. What must never be served from the cache is a
            // listing that truncated when no bound was asked for: that one would answer for the full dataset.
            if (listing.isTruncated() && extents.boundsFileSet() == false) {
                listener.onFailure(
                    new IllegalStateException("a truncated listing must never be served from the shared listing cache: " + path)
                );
                return;
            }
            try {
                // Caps are not part of the listing key; see cachedListing.
                GlobExpander.checkDiscoveredFilesLimit(listing.fileCount(), maxDiscoveredFiles.getAsInt());
                if (computedHere.get() == false) {
                    memory.reserve(listing.fileCount() * FileList.LISTING_BYTES_PER_ENTRY);
                }
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            // Tag only bounded async results using the pre-probe startGeneration so a concurrent invalidation
            // leaves the listing untagged rather than stamping a fresher epoch onto stale data. Both listingKey
            // and canonicalKey share the same partition (datasetId excludes extents), so startGeneration applies
            // to canonicalKey.
            FileList delivered = extents.boundsFileSet()
                && DatasetDiscovery.shared(listing).schemaListingIsComplete()
                && cacheService.captureListingGeneration(canonicalKey) == startGeneration
                    ? FileList.withCanonicalListingProvenance(
                        listing,
                        new FileList.CanonicalListingProvenance(canonicalKey, startGeneration)
                    )
                    : listing;
            listener.onResponse(delivered);
            Consumer<RefreshedListing> observer = listingRefreshObserver;
            if (observer != null && computedHere.get() && DatasetDiscovery.shared(listing).schemaListingIsComplete()) {
                try {
                    observer.accept(new RefreshedListing(canonicalKey, path, config, listing));
                } catch (RuntimeException ignored) {
                    // Best-effort warming observer must never break a live query.
                }
            }
            // After the query has its listing: a wait on a concurrent sync compute of the unbounded key
            // must not delay or fail this one. Truncated prefixes and inference-anchor leftovers are not
            // the glob; DatasetDiscovery.schemaListingIsComplete is that test.
            if (extents.boundsFileSet() && computedHere.get() && DatasetDiscovery.shared(listing).schemaListingIsComplete()) {
                cacheService.publishListingIfAbsent(canonicalKey, listing, startGeneration);
            }
        }, listener::onFailure));
    }

    /**
     * Observationally checks whether an unexpired {@link ListingExtents#UNBOUNDED} listing is already
     * completed in cache without issuing object-store I/O, blocking on in-flight loads, renewing TTL,
     * or updating cache statistics.
     */
    public boolean hasCachedUnboundedListing(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange
    ) {
        return isCacheable(provider)
            && cacheService.getListingIfPresent(
                listingCacheKey(path, storagePath, storageIdentity, secretIdentity, hints, config, ListingExtents.UNBOUNDED, folderRange)
            ) != null;
    }

    /**
     * Performs a single cache-only lookup for an unexpired {@link ListingExtents#UNBOUNDED} listing
     * without issuing object-store I/O or blocking on in-flight loads. Evaluates {@code accept}
     * before charging {@code memory}, refuses truncated entries, checks the discovered-files cap,
     * and records {@code usedListing} only for an accepted hit. Returns {@code null} on miss,
     * expiry, invalidation, concurrent replacement, or rejection.
     */
    @Nullable
    FileList cachedUnboundedListingIfMatching(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange,
        Predicate<FileList> accept,
        PlanningMemory memory,
        Consumer<ListingCacheKey> usedListing
    ) {
        if (isCacheable(provider) == false) {
            return null;
        }
        ListingCacheKey listingKey = listingCacheKey(
            path,
            storagePath,
            storageIdentity,
            secretIdentity,
            hints,
            config,
            ListingExtents.UNBOUNDED,
            folderRange
        );
        FileList listing = cacheService.getListingIfMatching(
            listingKey,
            candidate -> candidate.isTruncated() == false && accept.test(candidate)
        );
        if (listing == null) {
            return null;
        }
        GlobExpander.checkDiscoveredFilesLimit(listing.fileCount(), maxDiscoveredFiles.getAsInt());
        memory.reserve(listing.fileCount() * FileList.LISTING_BYTES_PER_ENTRY);
        usedListing.accept(listingKey);
        return listing;
    }

    static ListingCacheKey listingCacheKey(
        String path,
        StoragePath storagePath,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        ListingExtents extents,
        @Nullable FolderRangePredicate folderRange
    ) {
        return ListingCacheKey.build(
            storagePath.scheme(),
            storagePath.host(),
            storagePath.path(),
            storageIdentity,
            secretIdentity,
            ExternalSourceResolver.storageConfig(config),
            // intentional raw config: only reads partition-filter keys, not auth/connection params from _datasource
            GlobExpander.listingCacheDiscriminator(path, hints, config, extents, folderRange)
        );
    }

    /**
     * The compacted listing for a cacheable provider, from the cache or computed into it. The scan path always
     * lists unbounded: every reading query wants the full dataset, not a prefix of it.
     * <p>
     * {@code memory} reserves the entries either way, once each, and the same figure either way: a miss reserves
     * through the walk as it grows, a hit reserves the equivalent here.
     */
    public FileList cachedListing(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws Exception {
        return cachedListing(path, storagePath, provider, storageIdentity, secretIdentity, hints, config, memory, cancelled, null);
    }

    public FileList cachedListing(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange
    ) throws Exception {
        // The two identities are passed in rather than derived here: only the provider that would list this prefix
        // knows which of its settings name the same store twice and which of them are declared secret, and the
        // resolver already holds what it reported. Re-deriving would take a fresh lease and decrypt again.
        ListingCacheKey listingKey = listingCacheKey(
            path,
            storagePath,
            storageIdentity,
            secretIdentity,
            hints,
            config,
            ListingExtents.UNBOUNDED,
            folderRange
        );
        boolean[] servedFromCacheHolder = { true };
        FileList listing = cacheService.getOrComputeListing(listingKey, k -> {
            servedFromCacheHolder[0] = false;
            return expand(path, provider, hints, config, storagePath, ListingExtents.UNBOUNDED, memory, cancelled, folderRange);
        }, cancelled);
        // A refusal rather than an assertion: assertions are off in production, and a truncated listing reaching
        // this cache would be served to later queries as though it were the dataset - they would answer from a
        // prefix with nothing to tell them. Nothing reaches it today: this path lists unbounded, so truncation
        // would need Integer.MAX_VALUE keys, and the object-count cap throws from expand instead. A guard for a
        // future bounded caller.
        if (listing.isTruncated()) {
            throw new IllegalStateException("a truncated listing must never be served from the shared listing cache: " + path);
        }
        // Caps are not part of the listing key: a raise must keep hitting. A later drop still has to fail closed, or
        // a cached FileList computed under a looser cap would bypass the setting until TTL. Expand already checked;
        // this re-check is for the hit path.
        GlobExpander.checkDiscoveredFilesLimit(listing.fileCount(), maxDiscoveredFiles.getAsInt());
        // A hit allocated nothing in the walk, so nothing was reserved there, and the caller holds a reference for as
        // long as its query runs. It reserves the same figure the walk would have - one allowance per entry - rather
        // than the compacted list's own size, for two reasons. The resolver's own top-up subtracts exactly that
        // figure to find what is left to charge (ExternalSourceResolver.chargeListingPlanning), so a hit reserving
        // less than the walk made that subtraction remove bytes nobody had reserved. And it is the same listing either
        // way: a query that trips the breaker on a cold node has to trip on a warm one, or the limit depends on who
        // ran first. Over-reserved against the compacted list, deliberately and in the safe direction.
        if (servedFromCacheHolder[0]) {
            memory.reserve(listing.fileCount() * FileList.LISTING_BYTES_PER_ENTRY);
        }
        return listing;
    }
}
