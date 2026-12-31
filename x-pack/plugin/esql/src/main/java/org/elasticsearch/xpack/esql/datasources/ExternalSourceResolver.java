/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetAggregateKey;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetIdentity;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.FileMetadata;
import org.elasticsearch.xpack.esql.datasources.cache.FileMetadataCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.ReadConfigFingerprint;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheEntry;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.StatisticsKey;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalServerException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.ListingHint;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Resolver for external data sources (Iceberg tables, Parquet files, etc.).
 * This runs in parallel with IndexResolver to resolve external source metadata.
 * <p>
 * Following the same pattern as IndexResolver, this resolver:
 * <ul>
 *   <li>Takes a list of external source paths to resolve</li>
 *   <li>Performs I/O operations to fetch metadata (from S3/Iceberg catalogs)</li>
 *   <li>Returns ExternalSourceResolution containing resolved metadata</li>
 *   <li>Runs asynchronously to avoid blocking</li>
 * </ul>
 * <p>
 * <b>Registry-based resolution:</b> This resolver iterates the {@link ExternalSourceFactory}
 * instances collected by {@link DataSourceModule} to find the first factory that can handle
 * a given path. File-based sources (Parquet, CSV) are handled by the framework-internal
 * {@code FileSourceFactory} registered as a catch-all fallback.
 * <p>
 * <b>Configuration handling:</b> Query parameters are converted to a generic {@code Map<String, Object>}
 * instead of source-specific classes like S3Configuration. This allows the SPI to remain generic
 * while source-specific implementations can interpret the configuration as needed.
 */
public class ExternalSourceResolver {

    private static final Logger LOGGER = LogManager.getLogger(ExternalSourceResolver.class);

    public static final String CONFIG_SCHEMA_RESOLUTION = "schema_resolution";

    /**
     * Config key under which {@link DatasetRewriter} stores data-source-level settings
     * (auth credentials, region, etc.) when building the merged config for a dataset query.
     * These are kept separate from the dataset format settings so that file-format factories
     * can validate only the keys they own, and so that credential values are not embedded in
     * the serialized plan sent to data nodes.
     */
    public static final String DATASOURCE_CONFIG_KEY = "_datasource";

    /**
     * Config key under which {@link org.elasticsearch.xpack.esql.datasources.DatasetRewriter} stores the dataset
     * context (dataset name, data source name, data source type). Stripped by {@link #storageConfig} so providers
     * never see it; used at the operator level to annotate classified failures with dataset context.
     */
    public static final String DATASET_CONTEXT_KEY = "_dataset_context";

    public static final Set<String> CONFIG_KEYS = Set.of(CONFIG_SCHEMA_RESOLUTION, DATASOURCE_CONFIG_KEY);

    /**
     * Default cap on in-flight per-file metadata reads during a multi-file discovery when a caller does not supply
     * one. Production wires the {@code esql_worker} pool size here (via {@code TransportEsqlQueryAction}/{@code
     * PlanExecutor}) so the fan-out is bounded by an in-flight permit equal to the pool size; because footer reads
     * are async (released across the network round-trip) that permit does not translate into that many pinned
     * threads. Kept as a fallback for the constructors used by tests and by callers that do not thread the pool size.
     */
    static final int DEFAULT_METADATA_READ_CONCURRENCY = 16;

    private static final String RESOLUTION_CANCELLED_MESSAGE = "ES|QL external source resolution cancelled";

    /**
     * Returns a config suitable for passing to a storage provider: merges the {@link #DATASOURCE_CONFIG_KEY}
     * sub-map (data-source auth/connection settings) into the top level so that the provider can
     * access credentials. For queries that do not originate from a dataset (no {@code _datasource}
     * key), the input map is returned unchanged.
     */
    static Map<String, Object> storageConfig(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return config;
        }
        Object raw = config.get(DATASOURCE_CONFIG_KEY);
        if (raw == null) {
            return config;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> datasource = (Map<String, Object>) raw;
        if (datasource.isEmpty()) {
            return config;
        }
        Map<String, Object> result = new HashMap<>(datasource);
        config.forEach((k, v) -> {
            if (DATASOURCE_CONFIG_KEY.equals(k) == false && DATASET_CONTEXT_KEY.equals(k) == false) {
                result.put(k, v);
            }
        });
        return result;
    }

    /**
     * Returns a config with the {@link #DATASOURCE_CONFIG_KEY} sub-map removed. Used as the fallback
     * when serializing a plan to a data node whose transport version predates the encrypted-secret
     * carrier (see {@code ExternalSourceExec.writeTo}): such a node cannot deserialize the carrier, so
     * the credentials are stripped and it reverts to pre-credential-forwarding behavior.
     */
    public static Map<String, Object> planConfig(Map<String, Object> config) {
        if (config == null || config.isEmpty() || config.containsKey(DATASOURCE_CONFIG_KEY) == false) {
            return config;
        }
        Map<String, Object> result = new HashMap<>(config);
        result.remove(DATASOURCE_CONFIG_KEY);
        return result;
    }

    /**
     * Per-file schema-map allowance, reserved before reconciliation, first-file-wins, or the strict schema loop.
     * Not a measured deep size. A shared schema keeps one {@code ExternalSchema} and one {@code ColumnMapping};
     * each file adds a map node, a {@code FileSchemaInfo}, and a path key. 320 bytes covers that shape and
     * leaves a few megabytes of slack at the discovered-files floor. A file with its own attribute list
     * can exceed it. Package-visible so {@link ExternalSourceSettings} can size the discovered-files
     * default from the same billed bytes.
     */
    static final long SCHEMA_MAP_BYTES_PER_FILE = 320L;

    private final Executor executor;
    /**
     * {@link #executor} with each task run inside a planning CPU measurement, for the per-file fan-out's
     * continuations. A direct executor is kept as is: {@link ThrottledIterator} recognizes it by identity to run
     * continuations inline, and an inline continuation already runs inside the releasing thread's measurement.
     */
    private final Executor fanOutExecutor;
    private final DataSourceModule dataSourceModule;
    /**
     * Query reservation for listing and schema-map bytes. Set once from {@code PlanExecutor.esql}.
     * Null when the session has no request breaker; those sessions skip the charge.
     */
    private volatile ExternalPlanningReservation planningReservation;
    /**
     * Planning CPU tracker of the query this resolver serves. Set once from {@code EsqlSession.execute}, after
     * construction, so tasks read it when they run rather than inheriting it from the submitting thread: format readers
     * submit to these executors from storage SDK threads that are not metered. {@link PlanningCpuTracker#UNMETERED} when
     * no session meters this resolver (tests, tools).
     */
    private volatile PlanningCpuTracker planningCpu = PlanningCpuTracker.UNMETERED;
    /**
     * When {@code true}, non-cancellation listing failures on a leader flight are translated to
     * {@link org.elasticsearch.tasks.TaskCancelledException} so waiting query followers transparently retry.
     * Production queries leave this {@code false}; background warming sets it {@code true}.
     */
    private volatile boolean leaderFailureAsCancellation;
    /**
     * Test hook. Invoked after each reconcile-gather private-list charge, while that run is still open.
     * Production leaves this null.
     */
    @Nullable
    Consumer<ExternalPlanningReservation.Run> schemaGatherRunProbe;
    /**
     * Test hook. Invoked once per resolved file within a {@link #gatherPerFile} call after the results-array run is
     * charged, while the run is still open. Production leaves this null.
     */
    @Nullable
    Consumer<ExternalPlanningReservation.Run> gatherResultsRunProbe;
    private final Settings settings;
    /**
     * The listing this resolution does, with the kept-files / brace-expansion / LIST-walk caps and the shared listing
     * cache behind it. Production wires the caps to {@code ClusterSettings.initializeAndWatchIfRegistered} so a
     * persistent cluster update is visible on the next expand ({@code initializeAndWatch} throws when federation is
     * unregistered). Null constructor args fall back to {@code Setting.get(settings)}, the node/yml snapshot tests
     * already pass in. Split discovery lists through the same type, which is how the two stay on one set of caps and
     * one cache.
     */
    private final DatasetListingService listingService;
    /** The schema, file-metadata and dataset-aggregate caches. Listing goes through {@link #listingService}. */
    private final ExternalSourceCacheService cacheService;
    /**
     * Set while the first resolution pass runs: a stale cached object (rewritten or deleted) is then retried by
     * {@link #resolve}, so it is logged at DEBUG and not counted as a discovery failure. The second pass runs with it
     * clear, so a failure that reaches the caller is.
     */
    private volatile boolean objectChangeRetryAhead;
    private volatile boolean forceUnboundedListing;
    /** The listings and file-metadata entries this query read from the caches, so a failure can drop exactly those. */
    private final Set<ListingCacheKey> usedListings = ConcurrentHashMap.newKeySet();
    private final Set<FileMetadataCacheKey> usedFileMetadata = ConcurrentHashMap.newKeySet();
    /** Node telemetry sink, taken from the module ({@link ExternalSourceMetrics#NOOP} when no module is wired, e.g. tests). */
    private final ExternalSourceMetrics metrics;
    private final int metadataReadConcurrency;

    /**
     * Supplier consulted before each per-file footer read so that an in-flight resolution of a large
     * glob aborts promptly when the originating query is cancelled. {@code null} means "never cancelled"
     * (used by tests and call sites that do not carry a {@code CancellableTask}).
     */
    @Nullable
    private final BooleanSupplier isCancelled;

    /**
     * A restorable snapshot of the coordinating request's {@link ThreadContext}, captured at construction time
     * (see {@code ThreadContext#newRestorableContext}) while still on the transport thread that carries the
     * caller's {@code Authentication} (see {@code PlanExecutor#esql}). Restored around the outward {@link #resolve}
     * completion listener so that when a factory's async metadata read completes on a non-ES thread (e.g. a Netty
     * I/O thread owned by a native async storage SDK client, which never had the ES context installed), the rest of
     * the synchronous continuation — back through {@code EsqlSession} and into the compute transport send — runs
     * with the original request's security context rather than an empty one. Capturing the snapshot eagerly here,
     * rather than lazily from {@link #resolve}, means the guarantee holds even if a future refactor moves
     * {@link #resolve} itself onto a thread that no longer carries the caller's context.
     * {@code null} means "no context to preserve" (used by tests and call sites that do not run inside a real
     * request, matching the existing {@code isCancelled == null} convention).
     */
    @Nullable
    private final Supplier<ThreadContext.StoredContext> restorableContext;

    /**
     * Notices about the resolved schema, raised during one {@link #resolve} call: Hive-partition shadowing and
     * reconciliation widening (keyword fallback, long/double precision loss). The resolution chain runs on
     * {@link #metadataReadExecutor}, whose threads have no path to the response, so a direct
     * {@code HeaderWarning.addWarning} from inside it would land on the wrong {@link ThreadContext} and never reach the
     * client. Every channel below is buffered instead and attached to the {@link ExternalSourceResolution} completed by
     * {@link #resolveNextPath} (see {@link #bufferedWarnings}), so {@code EsqlSession} can merge them into
     * {@code DriverCompletionInfo} for {@code TransportEsqlQueryAction#toResponse} to emit on the thread that builds the
     * client response. Cleared at the start of each {@link #resolve} call; append-only in between.
     * <p>
     * These notices tell the user their values changed type. They get a channel of their own, capped like the others at
     * {@link SkipWarnings#MAX_ADDED_WARNINGS}, so the listing channel below can never crowd them out. The factories'
     * config-validation warnings ({@code ExternalSourceFactory#validateConfig(String, Map, Consumer)}) are about the
     * dataset's options, not its schema, and go to {@link #pendingMetadataWarnings} with the other per-path notices.
     */
    private final NoticeBuffer pendingSchemaWarnings = new NoticeBuffer();

    /**
     * Notices raised while listing, carried on {@link FileList#listingWarnings()}: reserved partition-name renames.
     * A {@code file_exclusions} drop is logged instead, and rides the listing only from a glob segment that
     * listed nothing: alone, that listing fails in {@link #noFilesMatched} before this channel is delivered; beside a
     * segment that matched, a comma-separated resource delivers it here. Capped rather than trusting the listing to stay short.
     */
    private final NoticeBuffer pendingListingWarnings = new NoticeBuffer();

    /**
     * A resolved source's {@link SourceMetadata#warnings()}, and the once-per-path {@link FormatReader#configWarnings()},
     * counted separately: a wide glob resolves one metadata per file, and a per-file notice must not multiply into
     * hundreds of headers, nor spend the other channels' room. Filled on both the cold and the cache-hit path so the same
     * query warns identically on every run.
     */
    private final NoticeBuffer pendingMetadataWarnings = new NoticeBuffer();

    /**
     * One resolve-time notice channel: deduplicated by exact text and capped at {@link SkipWarnings#MAX_ADDED_WARNINGS},
     * remembering that it overflowed so {@link ExternalSourceResolver#bufferedWarnings} can append a single overflow
     * marker after everything else. Synchronized because per-file callbacks run concurrently (see
     * {@link ExternalSourceResolver#metadataReadConcurrency}).
     */
    private static final class NoticeBuffer {
        private final Set<String> notices = new LinkedHashSet<>();
        private boolean overflowed;

        synchronized void add(String notice) {
            if (notices.contains(notice)) {
                return;
            }
            if (notices.size() >= SkipWarnings.MAX_ADDED_WARNINGS) {
                overflowed = true;
                return;
            }
            notices.add(notice);
        }

        synchronized void addAll(List<String> all) {
            for (String notice : all) {
                add(notice);
            }
        }

        synchronized void clear() {
            notices.clear();
            overflowed = false;
        }

        /** Appends this channel's notices to {@code out}; returns whether the cap dropped any. */
        synchronized boolean drainTo(List<String> out) {
            out.addAll(notices);
            return overflowed;
        }

        void publishTo(NoticeBuffer target) {
            List<String> all = new ArrayList<>();
            boolean overflow = drainTo(all);
            synchronized (target) {
                target.addAll(all);
                target.overflowed |= overflow;
            }
        }
    }

    /**
     * Every notice buffered during the current {@link #resolve} call, in emission order, for the
     * {@link ExternalSourceResolution} completed by {@link #resolveNextPath}. Not written to {@code HeaderWarning}
     * here: a resolve-time write is discarded when {@code ContextPreservingActionListener} closes
     * (elastic/elasticsearch#153780).
     */
    private List<String> bufferedWarnings() {
        List<String> warnings = new ArrayList<>();
        boolean overflowed = pendingSchemaWarnings.drainTo(warnings);
        overflowed |= pendingListingWarnings.drainTo(warnings);
        overflowed |= pendingMetadataWarnings.drainTo(warnings);
        if (overflowed) {
            warnings.add(SkipWarnings.overflowMessage());
        }
        return warnings;
    }

    /**
     * The {@link #executor} decorated so that every task it runs has the query cancellation signal installed as the
     * ambient {@link StorageRetryCancellation} scope. This is the executor handed to factories for the async footer
     * reads: for storage backends whose {@code readBytesAsync} is an executor-backed synchronous read (local, GCS,
     * S3-without-async-client) the blocking read — and its retry/throttle backoff — runs inside one of these tasks, so
     * a query cancelled mid-backoff aborts promptly (the backoff polls the ambient signal). Backends with a native
     * async client return from the executor task before the SDK callback and are not covered here (nor by the
     * synchronous path), matching {@link StorageRetryCancellation}'s documented thread-affinity limits.
     */
    private final Executor metadataReadExecutor;

    /**
     * Binds the reservation {@code PlanExecutor.esql} created from the block factory's breaker.
     * Charge and release then share that breaker. Null skips the charge.
     */
    public void planning(@Nullable ExternalPlanningReservation reservation) {
        this.planningReservation = reservation;
    }

    /**
     * Binds the planning CPU tracker of the query {@code EsqlSession.execute} is planning. Executor tasks and storage
     * completions are then measured by it, so object-store waits drop out of the planning CPU.
     */
    public void planningCpu(PlanningCpuTracker tracker) {
        this.planningCpu = Objects.requireNonNull(tracker);
    }

    /**
     * Controls whether non-cancellation listing failures on a leader flight are translated to
     * {@link org.elasticsearch.tasks.TaskCancelledException} so waiting query followers retry as leader.
     * Production queries leave this {@code false}; background warming callers set {@code true}.
     */
    public void leaderFailureAsCancellation(boolean leaderFailureAsCancellation) {
        this.leaderFailureAsCancellation = leaderFailureAsCancellation;
    }

    /**
     * Forces multi-file resolution to request {@link ListingExtents#UNBOUNDED} even for schema modes
     * that could otherwise settle on a bounded prefix, while keeping {@link ResolutionDemand#ROWS}
     * semantics for per-file footer reads. Used by background warming.
     */
    public void forceUnboundedListing(boolean forceUnboundedListing) {
        this.forceUnboundedListing = forceUnboundedListing;
    }

    /**
     * Reserves this resolution's listing against the query's planning reservation, as it is listed.
     * <p>
     * The listing walk reserves a batch of entries at a time, so a dataset this node cannot hold trips the breaker
     * partway through its own listing rather than once the whole thing is in heap. That ordering is the point: a
     * reservation taken after the allocation reports the memory but cannot refuse it.
     */
    /** The walk's cancellation check. Absent on a call with no request behind it, which is the field's convention. */
    private BooleanSupplier listingCancellation() {
        BooleanSupplier cancelled = isCancelled;
        return cancelled == null ? GlobExpander.NEVER_CANCELLED : cancelled;
    }

    private PlanningMemory planningMemory() {
        ExternalPlanningReservation reservation = planningReservation;
        return reservation == null ? PlanningMemory.NONE : reservation::chargeQuery;
    }

    /**
     * Bytes held for this listing after resolve. The walk (or a cache hit) reserves
     * {@link FileList#LISTING_BYTES_PER_ENTRY} per file; compact listings weigh less and keep that floor.
     * {@link FileList#planningBytes()} is used when it is larger. The per-file schema-map allowance is then
     * added. Visible for tests that pin the charge at the discovered-files cap.
     */
    public static long listingPlanningCharge(FileList listing) {
        long files = listing.fileCount();
        long listingHeld = Math.max(files * FileList.LISTING_BYTES_PER_ENTRY, listing.planningBytes());
        return listingHeld + files * SCHEMA_MAP_BYTES_PER_FILE;
    }

    /**
     * Reserves the per-file schema map this listing will carry. The listing's own entries were reserved as they
     * were listed ({@link #planningMemory()}); this is the map built over them afterwards, whose size is known
     * only once the listing is complete.
     */
    private void chargeListingPlanning(FileList listing) {
        ExternalPlanningReservation reservation = planningReservation;
        if (reservation == null) {
            return;
        }
        // The walk (or cachedListing) already reserved LISTING_BYTES_PER_ENTRY per file. Compact listings weigh
        // less than that floor; those bytes stay held. Charge any listing weight above the floor, then the schema
        // map. The schema map is a separate add so a smaller allowance cannot be swallowed by max(0).
        long alreadyReserved = listing.fileCount() * FileList.LISTING_BYTES_PER_ENTRY;
        long listingRemainder = Math.max(0L, listing.planningBytes() - alreadyReserved);
        reservation.chargeQuery(listingRemainder + listing.fileCount() * SCHEMA_MAP_BYTES_PER_FILE);
    }

    /** Coordinator-side accessor used by EsqlSession to reconcile data-node-captured source stats post-query. */
    public ExternalSourceCacheService cacheService() {
        return cacheService;
    }

    /**
     * Drops the listings and file-metadata entries this query read, so that its retry lists the objects again. Other queries'
     * entries are left alone: a rewrite of one object must not cost unrelated datasets their listings.
     */
    public void invalidateUsedCacheEntries() {
        if (cacheService == null) {
            return;
        }
        cacheService.invalidateListings(usedListings);
        cacheService.invalidateFileMetadata(usedFileMetadata);
    }

    Set<ListingCacheKey> usedListings() {
        return Collections.unmodifiableSet(usedListings);
    }

    /** Maximum in-flight per-file metadata reads for a multi-file discovery. Visible for wiring tests. */
    public int metadataReadConcurrency() {
        return metadataReadConcurrency;
    }

    /** Executor the discovery fan-out runs on. Visible for wiring/isolation tests. */
    public Executor executor() {
        return executor;
    }

    /** Live {@link ExternalSourceSettings#MAX_DISCOVERED_FILES} cap. Visible for wiring tests. */
    public int maxDiscoveredFiles() {
        return listingService.maxDiscoveredFiles();
    }

    /** Live {@link ExternalSourceSettings#MAX_GLOB_EXPANSION} cap. Visible for wiring tests. */
    public int maxGlobExpansion() {
        return listingService.maxGlobExpansion();
    }

    /** Live {@link ExternalSourceSettings#MAX_LISTED_OBJECTS} cap. Visible for wiring tests. */
    public int maxListedObjects() {
        return listingService.maxListedObjects();
    }

    /** Live {@link ExternalSourceSettings#MAX_DIRECTORY_LISTINGS} cap. Visible for wiring tests. */
    public int maxDirectoryListings() {
        return listingService.maxDirectoryListings();
    }

    public ExternalSourceResolver(Executor executor, DataSourceModule dataSourceModule) {
        this(executor, dataSourceModule, Settings.EMPTY, null);
    }

    public ExternalSourceResolver(Executor executor, DataSourceModule dataSourceModule, Settings settings) {
        this(executor, dataSourceModule, settings, null);
    }

    /**
     * Test and plugin wiring that supplies live listing caps. {@code null} suppliers read {@code settings}.
     */
    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects
    ) {
        this(
            executor,
            dataSourceModule,
            settings,
            null,
            null,
            DEFAULT_METADATA_READ_CONCURRENCY,
            null,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects
        );
    }

    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService
    ) {
        this(executor, dataSourceModule, settings, cacheService, (BooleanSupplier) null, DEFAULT_METADATA_READ_CONCURRENCY);
    }

    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled
    ) {
        this(executor, dataSourceModule, settings, cacheService, isCancelled, DEFAULT_METADATA_READ_CONCURRENCY);
    }

    /**
     * @param metadataReadConcurrency maximum number of in-flight per-file metadata reads during a multi-file
     *            discovery. Production passes the {@code esql_worker} pool size.
     */
    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        int metadataReadConcurrency
    ) {
        this(executor, dataSourceModule, settings, cacheService, null, metadataReadConcurrency);
    }

    /**
     * @param isCancelled consulted before each per-file footer read so a wide-glob discovery aborts promptly on
     *            cancellation; {@code null} means "never cancelled".
     * @param metadataReadConcurrency maximum number of in-flight per-file metadata reads during a multi-file
     *            discovery. Production passes the {@code esql_worker} pool size.
     */
    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled,
        int metadataReadConcurrency
    ) {
        this(executor, dataSourceModule, settings, cacheService, isCancelled, metadataReadConcurrency, null);
    }

    /**
     * @param isCancelled consulted before each per-file footer read so a wide-glob discovery aborts promptly on
     *            cancellation; {@code null} means "never cancelled".
     * @param metadataReadConcurrency maximum number of in-flight per-file metadata reads during a multi-file
     *            discovery. Production passes the {@code esql_worker} pool size.
     * @param threadContext the calling request's transport {@link ThreadContext}, captured while still on the
     *            authenticated calling thread; restored around the outward {@link #resolve} completion listener so
     *            that async completions on non-ES threads don't lose the request's security context. {@code null}
     *            when there is no context to preserve (tests, non-request call sites).
     */
    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled,
        int metadataReadConcurrency,
        @Nullable ThreadContext threadContext
    ) {
        this(executor, dataSourceModule, settings, cacheService, isCancelled, metadataReadConcurrency, threadContext, null, null, null);
    }

    /**
     * @param maxDiscoveredFiles live {@link ExternalSourceSettings#MAX_DISCOVERED_FILES} cap; {@code null} reads
     *            {@code settings}
     * @param maxGlobExpansion live {@link ExternalSourceSettings#MAX_GLOB_EXPANSION} cap; {@code null} reads
     *            {@code settings}
     * @param maxListedObjects live {@link ExternalSourceSettings#MAX_LISTED_OBJECTS} cap; {@code null} reads
     *            {@code settings}
     */
    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled,
        int metadataReadConcurrency,
        @Nullable ThreadContext threadContext,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects
    ) {
        this(
            executor,
            dataSourceModule,
            settings,
            cacheService,
            isCancelled,
            metadataReadConcurrency,
            threadContext,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            null
        );
    }

    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled,
        int metadataReadConcurrency,
        @Nullable ThreadContext threadContext,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects,
        @Nullable IntSupplier maxDirectoryListings
    ) {
        this(
            executor,
            dataSourceModule,
            settings,
            cacheService,
            isCancelled,
            metadataReadConcurrency,
            threadContext,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            maxDirectoryListings,
            null
        );
    }

    public ExternalSourceResolver(
        Executor executor,
        DataSourceModule dataSourceModule,
        Settings settings,
        @Nullable ExternalSourceCacheService cacheService,
        @Nullable BooleanSupplier isCancelled,
        int metadataReadConcurrency,
        @Nullable ThreadContext threadContext,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects,
        @Nullable IntSupplier maxDirectoryListings,
        @Nullable DatasetListingService listingService
    ) {
        if (metadataReadConcurrency < 1) {
            throw new IllegalArgumentException("metadataReadConcurrency must be >= 1, got: " + metadataReadConcurrency);
        }
        this.executor = executor;
        this.fanOutExecutor = executor == EsExecutors.DIRECT_EXECUTOR_SERVICE
            ? executor
            : ExternalIoExecutors.preserving(executor, command -> planningCpu.meteredCpu(command::run));
        this.dataSourceModule = dataSourceModule;
        this.settings = settings;
        this.cacheService = cacheService;
        this.listingService = listingService != null
            ? listingService
            : new DatasetListingService(
                settings,
                cacheService,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                maxDirectoryListings
            );
        this.isCancelled = isCancelled;
        this.metrics = dataSourceModule == null ? ExternalSourceMetrics.NOOP : dataSourceModule.externalSourceMetrics();
        this.metadataReadConcurrency = metadataReadConcurrency;
        this.restorableContext = threadContext == null ? null : threadContext.newRestorableContext(true);
        // Restore the captured request ThreadContext and install cancellation on every metadata-read
        // task so footer-load waiters and per-file continuations see the caller's headers, and so a
        // pool rejection still reaches AbstractRunnable.onRejection. Planning I/O is resolved when
        // the task runs: the resolver is constructed before PlanExecutor.esql binds
        // the reservation, so a ctor-time capture is always null. Planning CPU is resolved the same way, at run
        // time, because the tracker is bound after construction too.
        this.metadataReadExecutor = ExternalIoExecutors.preserving(
            ExternalIoExecutors.restoring(executor, this.restorableContext, this::isCancelled),
            command -> {
                ExternalPlanningReservation reservation = planningReservation;
                ExternalPlanningIo planningIo = reservation != null ? reservation.planningIo() : ExternalPlanningIo.current();
                try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                    planningCpu.meteredCpu(command::run);
                }
            }
        );
    }

    /**
     * Publishes one discovery pass (wall time + the discovered file count and the total size of those files) to node
     * telemetry. Best-effort: {@link ExternalSourceMetrics#recordDiscovery} self-guards, so an instrumentation
     * failure never fails resolution.
     */
    private void recordDiscovery(FileList list, long startNanos, String scheme, FormatReader.SchemaResolution schemaResolution) {
        long durationMs = (System.nanoTime() - startNanos) / 1_000_000;
        metrics.recordDiscovery(durationMs, list.fileCount(), list.totalSizeInBytes(), scheme, schemaResolution, list.isTruncated());
    }

    /**
     * Publishes one gather's admission verdict and, when {@code filesResolved >= 0}, how many files it resolved.
     * The attributes are re-derived the way {@link #recordDiscovery}'s callers derive them for the pass this gather
     * follows (listing scheme, {@link #effectiveSchemaResolution}, truncation), so the series join. Best-effort:
     * never throws, as it runs in the gather's completion.
     */
    private void recordGather(FileList list, Map<String, Object> config, boolean refused, int filesResolved) {
        try {
            String scheme = list.fileCount() > 0 ? list.path(0).scheme() : null;
            FormatReader.SchemaResolution schemaResolution = effectiveSchemaResolution(config);
            if (refused) {
                metrics.recordSchemaFanOutRefused(scheme, schemaResolution, list.isTruncated());
            }
            if (filesResolved >= 0) {
                metrics.recordMetadataFilesResolved(filesResolved, scheme, schemaResolution, list.isTruncated());
            }
        } catch (Exception e) {
            LOGGER.trace("telemetry: recordGather failed", e);
        }
    }

    /**
     * Records one failed discovery/resolution attempt, classified from the exception the caller will see (so the
     * recorded status is the one the client gets) and attributed to the storage scheme of {@code path}.
     * Best-effort ({@link ExternalSourceMetrics#recordDiscoveryFailure} self-guards).
     */
    private void recordDiscoveryFailure(String path, Throwable mapped) {
        QueryFailureTelemetry.Failure failure = QueryFailureTelemetry.classify(mapped);
        metrics.recordDiscoveryFailure(schemeOf(path), failure.errorType(), failure.status());
    }

    /**
     * The scheme of {@code path} ({@code s3} of {@code s3://bucket/key}), or {@code null} when it has none. Deliberately
     * not {@link StoragePath#of}: this runs on a failure path where {@code path} may be what failed to parse.
     */
    private static String schemeOf(String path) {
        int end = path == null ? -1 : path.indexOf("://");
        return end > 0 ? path.substring(0, end) : null;
    }

    /** Returns {@code true} when the originating query has been cancelled. Safe to call when no supplier is wired. */
    private boolean isCancelled() {
        return isCancelled != null && isCancelled.getAsBoolean();
    }

    /**
     * Throws {@link TaskCancelledException} if the originating query has been cancelled, so that an in-flight
     * resolution of a large glob aborts promptly. Called both before doing storage I/O and (defensively) when a
     * per-file read fails while the query is cancelled, so cancellation is never masked as a partial-stats result.
     */
    private void throwIfCancelled() {
        if (isCancelled()) {
            throw new TaskCancelledException(RESOLUTION_CANCELLED_MESSAGE);
        }
    }

    /**
     * If the originating query has been cancelled, reports a clean {@link TaskCancelledException} to {@code listener}
     * and returns {@code true}; otherwise returns {@code false}. Used in the resolution failure path so that a footer
     * read which failed <em>because</em> the query was cancelled mid-flight surfaces as cancellation rather than as a
     * generic resolution error. Such a failure can arrive wrapped — checked I/O from a factory is typed as
     * {@link IllegalArgumentException} and cache loaders (file-metadata {@code computeIfAbsent}, or callers that
     * wrap schema loads) may wrap failures in {@code ExecutionException} —
     * so the cancellation state is consulted directly rather than matched on the exception type.
     */
    private boolean reportIfCancelled(String path, ActionListener<?> listener) {
        if (isCancelled()) {
            LOGGER.debug("External source resolution cancelled for [{}]", path);
            listener.onFailure(new TaskCancelledException(RESOLUTION_CANCELLED_MESSAGE));
            return true;
        }
        return false;
    }

    /**
     * Resolves external sources. A per-path declared mapping drives strict/non-strict schema resolution and carries
     * column renames; {@code specsRequiringStats} gates the FIRST_FILE_WINS eager all-file stats aggregation.
     * <p>
     * An object rewritten or deleted after its listing was cached fails its read with {@code OBJECT_CHANGED} or
     * {@code OBJECT_NOT_FOUND}. When that happens here, during resolution, nothing has run yet and the query's task is
     * still live, so resolution drops the cache entries it used and runs once more: the second pass lists the store again.
     * A second failure is returned as it is. The same conditions caught later, by a read during execution, are not retried
     * here.
     * <p>
     * The first pass's planning-memory charges are held until the query ends, so the second pass runs with roughly twice the
     * listing and schema-map charge. A glob near the planning limit can then trip the request breaker, a retryable 429, where a
     * fresh query would not.
     * <p>
     * Convenience overload delegating to
     * {@link #resolve(List, Map, Map, Set, Set, Set, Map, boolean, ActionListener)} with no extra unbounded-listing
     * specs beyond {@code specsRequiringStats}.
     *
     * @param declaredMappings    per-path declared mapping — strict skips inference, non-strict overlays it, and its
     *        derived read-instructions (renames, date formats) ride a typed {@code DeclaredReadSpec} to
     *        the reader boundary; {@code null} when no path declares a mapping.
     * @param specsRequiringStats specs whose FFW resolution eagerly aggregates global statistics across all files;
     *        one absent from the set defers the per-file footer reads. {@code null} resolves every spec eagerly.
     *        See {@link ExternalStatsRequirementExtractor#specsRequiringEagerStats}.
     * @param specsReadingNoRows specs whose rows the query all discards, so resolution owes them a schema and
     *        nothing else. How far their listing runs is the dataset's mode, not this. {@code null} leaves every
     *        spec resolving as a reading query. See {@link SchemaDiscoveryPathExtractor#specsReadingNoRows}.
     * @param folderRanges per-spec folder-range predicates, built from the TEMPORAL extract before
     *        {@code projectListingHints} drops {@code @timestamp}. A spec absent from the map gets grain INs only.
     * @param externalPagedReducers whether {@code external_paged_reducers} is enabled for the query, allowing Phase 1
     *        to keep its listing prefix-bounded for {@code EAGER_STATS} / {@code FULL_LISTING} when the format reader
     *        is registered (subject to schema mode, file order, partition config, and dropping the bound if
     *        path-derived partition columns are detected); Phase 2 may still enumerate eagerly based on query
     *        distribution, partition walks, or listing shape.
     */
    public void resolve(
        List<ExternalSourceSpec> specs,
        @Nullable Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        @Nullable Map<String, DatasetMapping> declaredMappings,
        @Nullable Set<ExternalSourceSpec> specsRequiringStats,
        @Nullable Set<ExternalSourceSpec> specsReadingNoRows,
        @Nullable Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
        boolean externalPagedReducers,
        ActionListener<ExternalSourceResolution> listener
    ) {
        resolve(
            specs,
            filterHints,
            declaredMappings,
            specsRequiringStats,
            null,
            specsReadingNoRows,
            folderRanges,
            externalPagedReducers,
            listener
        );
    }

    /**
     * The canonical entry point, so a test double that overrides it sees every session resolution.
     *
     * @param specsRequiringUnboundedListing specs under an ungrouped aggregate whose listing stays unbounded (and
     *        checks cached unbounded listings under {@code external_paged_reducers}) even when eager footer stats are
     *        deferred; {@code null} adds no extra specs beyond {@code specsRequiringStats}.
     *        See {@link ExternalStatsRequirementExtractor#specsRequiringUnboundedListing}.
     */
    public void resolve(
        List<ExternalSourceSpec> specs,
        @Nullable Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        @Nullable Map<String, DatasetMapping> declaredMappings,
        @Nullable Set<ExternalSourceSpec> specsRequiringStats,
        @Nullable Set<ExternalSourceSpec> specsRequiringUnboundedListing,
        @Nullable Set<ExternalSourceSpec> specsReadingNoRows,
        @Nullable Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
        boolean externalPagedReducers,
        ActionListener<ExternalSourceResolution> listener
    ) {
        objectChangeRetryAhead = true;
        resolveOnce(
            specs,
            filterHints,
            declaredMappings,
            specsRequiringStats,
            specsRequiringUnboundedListing,
            specsReadingNoRows,
            folderRanges,
            externalPagedReducers,
            ActionListener.runBefore(listener, () -> objectChangeRetryAhead = false).delegateResponse((l, e) -> {
                objectChangeRetryAhead = false;
                if (ExternalException.isStaleCachedObject(e) == false || isCancelled()) {
                    l.onFailure(e);
                    return;
                }
                LOGGER.debug("an external object was missing or rewritten during resolution; resolving {} again", specs);
                invalidateUsedCacheEntries();
                resolveOnce(
                    specs,
                    filterHints,
                    declaredMappings,
                    specsRequiringStats,
                    specsRequiringUnboundedListing,
                    specsReadingNoRows,
                    folderRanges,
                    externalPagedReducers,
                    l
                );
            })
        );
    }

    private void resolveOnce(
        List<ExternalSourceSpec> specs,
        @Nullable Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        @Nullable Map<String, DatasetMapping> declaredMappings,
        @Nullable Set<ExternalSourceSpec> specsRequiringStats,
        @Nullable Set<ExternalSourceSpec> specsRequiringUnboundedListing,
        @Nullable Set<ExternalSourceSpec> specsReadingNoRows,
        @Nullable Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
        boolean externalPagedReducers,
        ActionListener<ExternalSourceResolution> listener
    ) {
        if (specs == null || specs.isEmpty()) {
            listener.onResponse(ExternalSourceResolution.EMPTY);
            return;
        }

        // Fresh per-call: resolve() is the single entry point for one query's external-source resolution, so
        // clearing here (rather than after the previous call's attach) also covers a resolver instance reused
        // across resolve() calls in tests.
        pendingSchemaWarnings.clear();
        pendingListingWarnings.clear();
        pendingMetadataWarnings.clear();

        // Once per query, before the per-path recursion: one warning per column however many paths and files the
        // resource expands to, and on the strict rail, which never reaches the non-strict overlay.
        warnOnSubstitutedDeclaredTypes(declaredMappings, pendingSchemaWarnings::add);

        // Resolution runs on the caller-supplied executor (esql_worker in production, isolated from SEARCH so a wide
        // wildcard cannot starve regular ES searches). The initial dispatch performs the cheap synchronous prep (glob
        // expansion, the FFW anchor / single-file footer read) and then hands the multi-file fan-out to async footer
        // reads bounded by metadataReadConcurrency in-flight reads, so the executor thread is not held across the N
        // network round-trips. Paths are resolved sequentially (see resolveNextPath) so the accumulation map needs no
        // synchronization and the first failure short-circuits the rest — mirroring the previous synchronous loop.
        //
        // Dispatch on metadataReadExecutor (not the bare executor) so the query cancellation signal is installed as the
        // ambient StorageRetryCancellation scope for the whole sequential prep: a cancelled wide-glob discovery then
        // aborts its glob-expansion and anchor/single-file read backoff promptly, matching the per-read wrapping the
        // async fan-out already gets.
        //
        // Hive-partition shadow-column warnings stay on the ExternalSourceResolution (see pendingSchemaWarnings)
        // rather than being flushed to HeaderWarning here: ContextPreservingActionListener restores a copy of the
        // request context that close() then discards, so a resolve-time HeaderWarning write is racy
        // (elastic/elasticsearch#153780).
        //
        // Wrap the outward listener so that when a factory's async metadata read completes on a non-ES thread (e.g.
        // a Netty I/O thread owned by a native async storage SDK client), the caller's authenticated ThreadContext is
        // restored before the listener's continuation runs — covering the rest of the synchronous chain back through
        // EsqlSession and into the compute transport send. See the field javadoc on restorableContext for details.
        ActionListener<ExternalSourceResolution> resolveListener = restorableContext == null
            ? listener
            : new ContextPreservingActionListener<>(restorableContext, listener);
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> resolved = Maps.newHashMapWithExpectedSize(specs.size());
        // The dispatched resolution can complete and carry planning on to finish() before this thread's measurement
        // settles, so commit the planning CPU spent preparing it first.
        planningCpu.checkpoint();
        metadataReadExecutor.execute(
            () -> resolveNextPath(
                specs,
                0,
                filterHints,
                declaredMappings,
                specsRequiringStats,
                specsRequiringUnboundedListing,
                specsReadingNoRows,
                folderRanges,
                externalPagedReducers,
                resolved,
                resolveListener
            )
        );
    }

    /**
     * Resolves {@code paths[index]} asynchronously, then chains to the next path on success. Paths are resolved
     * sequentially so the accumulation map needs no synchronization and the first failure short-circuits the rest.
     */
    private void resolveNextPath(
        List<ExternalSourceSpec> specs,
        int index,
        @Nullable Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        @Nullable Map<String, DatasetMapping> declaredMappings,
        @Nullable Set<ExternalSourceSpec> specsRequiringStats,
        @Nullable Set<ExternalSourceSpec> specsRequiringUnboundedListing,
        @Nullable Set<ExternalSourceSpec> specsReadingNoRows,
        @Nullable Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
        boolean externalPagedReducers,
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> resolved,
        ActionListener<ExternalSourceResolution> listener
    ) {
        if (index == specs.size()) {
            listener.onResponse(new ExternalSourceResolution(resolved, bufferedWarnings()));
            return;
        }
        ExternalSourceSpec spec = specs.get(index);
        String path = spec.path();
        Map<String, Object> config = spec.config();
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = filterHints != null ? filterHints.get(spec) : null;
        FolderRangePredicate folderRange = folderRanges != null ? folderRanges.get(spec) : null;
        // The sets collapse into one demand here: EAGER_STATS > FULL_LISTING > SCHEMA_DISCOVERY > ROWS.
        ResolutionDemand demand = ResolutionDemand.of(spec, specsRequiringStats, specsRequiringUnboundedListing, specsReadingNoRows);
        DatasetMapping declaredMapping = declaredMappings != null ? declaredMappings.get(path) : null;
        // The declared mapping's read-instructions (logical->physical column renames, date formats) travel as a
        // typed DeclaredReadSpec on the ResolvedSource -> ExternalRelation -> ExternalSourceExec seam, rather than as
        // string keys in the untyped config map. Renames are consumed on the data node by the centralized last-mile
        // physicalization (PhysicalNames) and the pushdown planner rules (readers stay rename-agnostic).
        DeclaredReadSpec declaredReadSpec = declaredReadSpecOf(declaredMapping);
        // One interner per path. Allowance stays 0 until the multi-file listing is charged. A single-file
        // overlay sets it to Long.MAX_VALUE so sharing does not bill. Declared-strict never canonicalizes
        // through it. First-file-wins already shares one schema and does not use it.
        SchemaInterner schemaInterner = new SchemaInterner(planningReservation, 0L);

        ActionListener<ExternalSourceResolution.ResolvedSource> resolvedListener = ActionListener.wrap(resolvedSource -> {
            // Strict is built directly from the declaration inside resolveSource; non-strict infers first and then
            // overlays the declaration onto the resolved result (works the same for single- and multi-file).
            ExternalSourceResolution.ResolvedSource finalSource;
            DeclaredReadSpec effectiveReadSpec;
            if (declaredMapping != null && isDeclaredSchema(declaredMapping) == false) {
                finalSource = applyNonStrictOverlay(resolvedSource, declaredMapping, schemaInterner);
                // When the overlay appended absent declared columns for a CSV/TSV source (which binds positionally
                // under INFERRED provenance), upgrade to DECLARED so the reader binds by name (see
                // bindsAbsentDeclaredColumnsByName). The overlay grows the schema by exactly those columns.
                boolean appendedAbsent = finalSource.metadata().schema().size() > resolvedSource.metadata().schema().size();
                if (bindsAbsentDeclaredColumnsByName(appendedAbsent, resolvedSource.metadata().sourceType())) {
                    effectiveReadSpec = DeclaredReadSpec.of(
                        declaredReadSpec.renames(),
                        declaredReadSpec.dateFormats(),
                        declaredReadSpec.declaredTypeColumns(),
                        SchemaProvenance.DECLARED
                    );
                } else {
                    effectiveReadSpec = declaredReadSpec;
                }
            } else {
                finalSource = resolvedSource;
                effectiveReadSpec = declaredReadSpec;
            }
            resolved.put(spec, finalSource.withDeclaredReadSpec(effectiveReadSpec));
            // The spec, not the raw path: its toString redacts a pre-signed URL.
            LOGGER.debug("Successfully resolved external source: {}", spec);
            // Dispatch to the executor rather than calling directly: on a cache-hit the callback fires
            // synchronously, so a direct recursive call would stack one frame per path and overflow the
            // JVM stack for large comma-separated path lists.
            // The dispatched task can resolve the last path and carry planning on to finish() before this thread's
            // measurement settles, so commit this path's planning CPU first.
            planningCpu.checkpoint();
            metadataReadExecutor.execute(
                () -> resolveNextPath(
                    specs,
                    index + 1,
                    filterHints,
                    declaredMappings,
                    specsRequiringStats,
                    specsRequiringUnboundedListing,
                    specsReadingNoRows,
                    folderRanges,
                    externalPagedReducers,
                    resolved,
                    listener
                )
            );
        }, e -> {
            @SuppressWarnings("unchecked")
            Map<String, String> ctx = (Map<String, String>) config.get(DATASET_CONTEXT_KEY);
            listener.onFailure(withDatasetContext(mapResolveFailure(path, e), ctx));
        });
        resolveSource(path, config, hints, folderRange, declaredMapping, demand, externalPagedReducers, schemaInterner, resolvedListener);
    }

    // Package-private for testing.
    static RuntimeException withDatasetContext(RuntimeException mapped, @Nullable Map<String, String> ctx) {
        if (ctx == null) {
            return mapped;
        }
        if (mapped instanceof ExternalException ee) {
            ee.setDatasetContext(ctx.get("dataset"), ctx.get("datasource"), ctx.get("type"));
        } else if (mapped instanceof IllegalArgumentException iae) {
            String label = ExternalException.buildDatasetLabel(ctx.get("dataset"), ctx.get("datasource"), ctx.get("type"));
            if (label != null) {
                // A new instance: mapResolveFailure may return one shared by concurrent cache waiters.
                return new IllegalArgumentException(iae.getMessage() + " " + label);
            }
        }
        return mapped;
    }

    /**
     * Which dataset, read through which data source, a record minted here belongs to: what the storage provider says
     * identifies the object, what the format reader says identifies its own configuration, and what the coordinator
     * says identifies its own, folded into the components a key carries.
     * <p>
     * Folded here rather than in the key, because none of the three is the cache's to derive. A key deriving them
     * itself needs a hand-written list of setting names for the format and coordinator halves and a literal for the
     * storage half, and both go stale silently: a name missing from the list, or a literal that names nothing for a
     * provider addressed by an account rather than an endpoint, puts two different reads on one entry.
     * <p>
     * Called per mint site, not once per resolve: the participant fold goes through {@link #formatConfigIdentity},
     * which resolves a reader for the object name, so hoisting this to one instance per resolve is a separate change.
     *
     * @param secretIdentity the digest of the declared-secret settings the provider consumed, from
     *                       {@code Configured#secretIdentity}. It separates two data sources differing only in their
     *                       credentials <em>at lookup</em>: each addresses its own record, which is what the listing
     *                       and footer-byte stores already had and these did not. It does not partition writes —
     *                       {@code ExternalSourceCacheService} matches a harvest to an entry on the participants
     *                       alone, so a harvest produced under one data source's credentials also enriches the other's
     *                       record over the same file. That is the same bytes measured either way, and it is why this
     *                       is a second layer of defence rather than the authorization control. It cannot see a
     *                       principal who may list but not read within one data source, a revoked credential, which
     *                       digests to the value it had while valid, or a federated token, which arrives at read time
     *                       and belongs to no definition.
     */
    DatasetIdentity datasetIdentity(String objectName, String storageIdentity, String secretIdentity, Map<String, Object> config) {
        return DatasetIdentity.of(
            DatasetIdentity.definitionVersionOf(config),
            secretIdentity,
            storageIdentity,
            formatConfigIdentity(objectName, config),
            FileSourceFactory.coordinatorIdentity(config)
        );
    }

    /**
     * The identity of the format configuration, as the reader that will parse this object derives it.
     * <p>
     * Asked rather than computed here. Only the reader knows which of its settings change what it produces,
     * and this value has to equal the one the harvest carries: a coordinator and a data node deriving it
     * differently matches nothing and takes the warm path cold in silence. One derivation, both sides.
     * <p>
     * Empty when no format claims the object, which is correct — nothing will stamp a harvest for it either.
     */
    String formatConfigIdentity(String objectName, Map<String, Object> config) {
        try {
            FormatReader prototype = FormatNameResolver.resolveReader(config, objectName, dataSourceModule.formatReaderRegistry());
            Configured<FormatReader> configured = prototype.withConfigTrackingConsumedKeys(config);
            try {
                return configured.identity();
            } finally {
                FormatReaders.closeDistinctFrom(configured.value(), prototype);
            }
        } catch (IllegalArgumentException e) {
            LOGGER.trace(() -> "no format claims [" + objectName + "]; no format-config identity to derive", e);
            return "";
        }
    }

    /**
     * Effective per-file sample size when this object's configured reader shares its sample among {@code files}, or
     * {@code 0} when sharing does not narrow it. Only a narrowed inference gets a distinct schema-cache key. The key
     * carries the effective size rather than the share, so listings of different sizes reuse entries once both shares
     * reach the per-file floor. A reader with no sample to narrow (Parquet, ORC) or whose configured sample is already
     * within its share keeps the key an unshared read uses. Whether a CSV file's header declares its types is only
     * known once it is read, so typed-header CSV is still re-keyed while the effective sample size changes.
     * <p>
     * The reader is derived exactly as the metadata read derives the one it samples with
     * ({@link FormatReaderRegistry#readerForListedObject}), from the same location and config: the size this returns
     * is the key the read's schema is cached under, so it must be the size that read samples.
     */
    private int sharedSchemaSampleSize(StoragePath filePath, Map<String, Object> config, int files) {
        if (files <= 1) {
            return 0;
        }
        try {
            FormatReaderRegistry registry = dataSourceModule.formatReaderRegistry();
            FormatReader prototype = registry.byName(FormatNameResolver.datasetFormat(config, filePath.toString(), registry));
            FormatReader reader = registry.readerForListedObject(filePath.toString(), filePath.objectName(), config);
            FormatReader shared = reader.withSchemaSampleShare(files);
            try {
                return shared == reader ? 0 : shared.schemaSampleSize();
            } finally {
                FormatReaders.closeAll(prototype, reader, shared);
            }
        } catch (IllegalArgumentException e) {
            LOGGER.trace(() -> "no format claims [" + filePath + "] or its reader rejects the config; no schema sample to share", e);
            return 0;
        }
    }

    /**
     * Configure-time notices ({@link FormatReader#configWarnings()}) describe the dataset's options, not a file, so they
     * are raised once per path here, where every rail passes. Per-file metadata cannot carry them: the strict
     * declared-schema rail reads no file. The lookup is a registry lookup plus option parsing, no I/O. A path no
     * format claims yet (a bare glob without {@code format}) is skipped; the rail that resolves it from a listed file
     * fails with its own message if it cannot. A config the reader rejects is skipped too: this is a notice channel,
     * not a validation gate, and a query the optimizer never sends to a data node ({@code LIMIT 0}) must keep
     * succeeding on a stored dataset with a bad setting, as it did before these notices existed. Rejection stays
     * where it was: the PUT-time validator and the data-node operator factory.
     */
    private void bufferConfigWarnings(String path, Map<String, Object> config) {
        currentPathConfigWarnings = List.of();
        // The one comma decomposition every rail shares: splitting on the first comma would tear a brace group.
        List<String> segments = GlobExpander.commaSegments(path);
        String anchor = segments.isEmpty() ? path : segments.get(0);
        try {
            FormatReader prototype = FormatNameResolver.resolveReader(
                config,
                StoragePath.of(anchor).objectName(),
                dataSourceModule.formatReaderRegistry()
            );
            FormatReader configured = prototype.withConfig(config);
            try {
                currentPathConfigWarnings = configured.configWarnings();
            } finally {
                FormatReaders.closeDistinctFrom(configured, prototype);
            }
        } catch (IllegalArgumentException e) {
            LOGGER.trace(() -> "no configure-time notices for [" + anchor + "]: no format claims it or the reader rejects the config", e);
            return;
        }
        pendingMetadataWarnings.addAll(currentPathConfigWarnings);
    }

    /**
     * The current path's {@link FormatReader#configWarnings()}, kept so a failure can carry them: a failed resolve delivers
     * no buffered notices, and the option conflict this notice describes is often the cause of the very error that would
     * otherwise hide it. Paths resolve one at a time (see {@link #resolveNextPath}), so one field suffices.
     */
    private List<String> currentPathConfigWarnings = List.of();

    /**
     * Maps a resolution failure to the exception the caller should propagate. Applies the same policy as
     * {@link ExternalFailures#classify} — I/O faults are client-class (400), invariant breaks are server-class (500) —
     * but additionally recovers buried exceptions from transparent wrappers (e.g. the schema cache's
     * {@code ExecutionException}) so the status is the same on the cacheable and non-cacheable paths.
     * A footer read can fail <em>because</em> the query was cancelled mid-read and arrive wrapped (e.g. the schema
     * cache wraps loader failures), so the cancellation state is consulted directly rather than matched on the exception type.
     * <p>
     * A retryable back-pressure failure (permit exhaustion / remote-store unavailability) reaches here as an
     * {@link ExternalUnavailableException} (503). The schema cache still wraps loader failures in an
     * {@code ExecutionException}, and {@link FileSourceFactory} still types checked I/O as an
     * {@link IllegalArgumentException}, so a 503 can sit behind either wrapper. It is recovered from the cause
     * chain <em>before</em> the {@link IllegalArgumentException} branch and surfaced as a 503, otherwise a
     * transient capacity condition would be masked as a non-retryable client error and the client's retry path
     * would never engage. An interrupt during permit acquisition arrives the same way as an
     * {@link EsRejectedExecutionException} (429) and is recovered identically so a node-level rejection is not
     * masked as a 400.
     * <p>
     * As a side effect, a failure that is not a cancellation is recorded as a discovery failure in the external-source
     * telemetry, once per failed discovery, classified from the exception returned here.
     */
    // Visible for testing: marks the first resolution pass as {@link #resolve} does.
    void objectChangeRetryAhead(boolean retryAhead) {
        this.objectChangeRetryAhead = retryAhead;
    }

    // Package-private so the client-status recovery gate below can be tested directly.
    RuntimeException mapResolveFailure(String path, Exception e) {
        RuntimeException mapped = doMapResolveFailure(path, e);
        // A cancellation is the query's outcome, not a discovery failure, and is not counted. Nor is a stale cached
        // object the retry in resolve() will handle: only the failure that reaches the caller counts.
        boolean retriedStaleObject = objectChangeRetryAhead && ExternalException.isStaleCachedObject(mapped);
        if (ExceptionsHelper.unwrap(mapped, TaskCancelledException.class) == null && retriedStaleObject == false) {
            recordDiscoveryFailure(path, mapped);
        }
        return mapped;
    }

    private RuntimeException doMapResolveFailure(String path, Exception e) {
        if (e instanceof TaskCancelledException tce) {
            if (leaderFailureAsCancellation) {
                CircuitBreakingException breaking = (CircuitBreakingException) ExceptionsHelper.unwrap(tce, CircuitBreakingException.class);
                if (breaking != null) {
                    LOGGER.debug("Failed to resolve external source [{}]: {}", path, breaking.getMessage(), breaking);
                    return new CircuitBreakingException(
                        breaking.getMessage(),
                        breaking.getBytesWanted(),
                        breaking.getByteLimit(),
                        breaking.getDurability()
                    );
                }
                if (tce.getCause() != null) {
                    LOGGER.debug("Background warming resolution aborted for [{}]", path, tce);
                    return tce;
                }
            }
            LOGGER.debug("External source resolution cancelled for [{}]", path);
            return ExternalFailures.detach(tce);
        }
        if (isCancelled()) {
            LOGGER.debug("External source resolution cancelled for [{}]", path);
            return new TaskCancelledException(RESOLUTION_CANCELLED_MESSAGE);
        }
        // A buried 503 (retryable back-pressure) must not be masked as a 400 by a cache ExecutionException or an
        // I/O IllegalArgumentException wrapper. unwrap walks the root + cause chain (cycle-guarded), so it catches
        // the 503 raw or wrapped.
        ExternalUnavailableException unavailable = (ExternalUnavailableException) ExceptionsHelper.unwrap(
            e,
            ExternalUnavailableException.class
        );
        if (unavailable != null) {
            LOGGER.warn("Failed to resolve external source [{}]: {}", path, e.getMessage(), e);
            return unavailable.withoutCause();
        }
        // The object was rewritten under a listing or probe that still named its old version. Retryable, so it keeps its 503
        // rather than a 400 a cache or I/O wrapper would give it.
        ExternalObjectChangedException changed = (ExternalObjectChangedException) ExceptionsHelper.unwrap(
            e,
            ExternalObjectChangedException.class
        );
        if (changed != null) {
            if (objectChangeRetryAhead) {
                LOGGER.debug("External source [{}] changed during resolution, resolving again: {}", path, changed.getMessage());
            } else {
                LOGGER.warn("External source [{}] changed during resolution: {}", path, changed.getMessage());
            }
            return changed.withoutCause();
        }
        // Expired session tokens are a typed 400 so prefetch/listing fail-fast can instanceof them.
        // Recover from a cache ExecutionException the same way as the 503 arm.
        ExternalCredentialsExpiredException expired = (ExternalCredentialsExpiredException) ExceptionsHelper.unwrap(
            e,
            ExternalCredentialsExpiredException.class
        );
        if (expired != null) {
            logClientResolveFailure(path, expired.getMessage(), e);
            return expired.withoutCause();
        }
        // A permit-acquisition interrupt surfaces as an EsRejectedExecutionException (429). A cache ExecutionException
        // or an I/O IllegalArgumentException can bury it, so recover it from the cause chain before the
        // IllegalArgumentException branch: a node-level rejection must keep its 429 status instead of being masked
        // as a client error.
        EsRejectedExecutionException rejected = (EsRejectedExecutionException) ExceptionsHelper.unwrap(
            e,
            EsRejectedExecutionException.class
        );
        if (rejected != null) {
            LOGGER.warn("Failed to resolve external source [{}]: {}", path, e.getMessage(), e);
            return ExternalFailures.detach(rejected);
        }
        // A breaker trip carries its own 429 and must survive a wrapper for the same reason.
        CircuitBreakingException breaking = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
        if (breaking != null) {
            LOGGER.warn("Failed to resolve external source [{}]: {}", path, breaking.getMessage(), e);
            return ExternalFailures.detach(breaking);
        }
        // Recover a client error from behind a wrapper, the same way the 503 and 429 arms above do. Resolution
        // may arrive behind an ExecutionException (file-metadata {@code computeIfAbsent}, or other wrappers) —
        // so without this a correctly-typed 400 reached the client as a 500, and only on
        // that rail, making the status depend on whether the provider happened to be cacheable. Recovering at the
        // boundary rather than auditing every wrap site means a wrapper introduced later cannot silently
        // reintroduce the same masking.
        // Storage connectors throw ExternalClientException (400) directly for access-denied and object-not-found
        // cases — it is an ElasticsearchException, not an IOException, so the IOException arm below would not catch
        // it. It is checked before the IllegalArgumentException arm: a cache {@code ExecutionException} or a
        // FileSourceFactory I/O wrapper can still bury the typed condition under an IllegalArgumentException.
        ExternalClientException clientException = (ExternalClientException) ExceptionsHelper.unwrap(e, ExternalClientException.class);
        if (clientException != null) {
            if (objectChangeRetryAhead && ExternalException.isStaleCachedObject(clientException)) {
                LOGGER.debug("External source [{}] was missing during resolution, resolving again: {}", path, clientException.getMessage());
            } else {
                logClientResolveFailure(path, clientException.getMessage(), e);
            }
            return clientException.withoutCause();
        }
        IllegalArgumentException clientError = (IllegalArgumentException) ExceptionsHelper.unwrap(e, IllegalArgumentException.class);
        if (clientError != null) {
            logClientResolveFailure(path, clientError.getMessage(), e);
            String forwardable = ExternalFailures.forwardableDetail(clientError);
            // With no cause, rootCause is clientError itself, so a non-null forwardable is its message.
            if (forwardable != null && clientError.getCause() == null && clientError.getSuppressed().length == 0) {
                return clientError;
            }
            // Causes and suppressed failures may name the location, and the REST layer renders both.
            if (forwardable != null) {
                return new IllegalArgumentException(forwardable);
            }
            String objectName = StoragePath.objectName(path);
            return new IllegalArgumentException(
                "Failed to resolve external source"
                    + (objectName.isEmpty() ? "" : " [" + objectName + "]")
                    + " ("
                    + clientError.getClass().getSimpleName()
                    + ")"
            );
        }
        // Recover a client IO error from behind a transparent wrapper for the same reason the IAE arm above
        // does. The file-metadata rail raises IOException (missing object, access denied) and it may arrive wrapped
        // in ExecutionException on the cacheable rail — so without this a missing bucket is a
        // 500 on the cacheable path and a 400 on the non-cacheable path. The storage layer separates retryable
        // faults as ExternalUnavailableException (503) before they reach here, so any IOException that remains
        // is non-retryable and is the caller's fault.
        IOException ioError = (IOException) ExceptionsHelper.unwrap(e, IOException.class);
        if (ioError != null) {
            // rootDetail reads through the cache's ExecutionException, whose own message is the cause's toString().
            String ioDetail = ExternalFailures.rootDetail(ioError);
            logClientResolveFailure(path, ioDetail, e);
            // Use objectName(path) — the safe static that never throws and never returns the full URI —
            // as the detailCode so the filename appears in the message while the directory stays hidden.
            ExternalClientException ioEx = new ExternalClientException(
                ExternalException.Condition.METADATA_UNAVAILABLE,
                StoragePath.NONE,
                StoragePath.objectName(path),
                ""
            );
            String forwardable = ExternalFailures.forwardableDetail(ioError);
            if (forwardable != null) {
                ioEx.setDetail(forwardable);
            }
            return ioEx;
        }
        // rootDetail: the file-metadata rail raises a plain IOException that arrives inside the
        // cache's ExecutionException whose message is the cause's toString(). Reading the top message there would
        // print "java.io.IOException: Object not found: ..." at the user.
        String detail = ExternalFailures.rootDetail(e);
        LOGGER.error("Failed to resolve external source [{}]: {}", path, detail, e);
        return new ExternalServerException(
            ExternalException.Condition.CLIENT_BUG,
            StoragePath.NONE,
            ExternalFailures.safeForUserMessage(detail) ? detail : ExternalFailures.rootCause(e).getClass().getSimpleName(),
            ""
        );
    }

    /**
     * The user's message omits the location, so the admin gets it here. One line at WARN: a client error's message is
     * its diagnosis, and every query against a misconfigured dataset fails the same way. The stack trace is at DEBUG.
     */
    private static void logClientResolveFailure(String path, String detail, Exception e) {
        Throwable withheld = ExternalFailures.withheldCauseToLog(detail, e);
        if (withheld != null) {
            LOGGER.warn("Failed to resolve external source [{}]: {} ({})", path, detail, withheld);
        } else {
            LOGGER.warn("Failed to resolve external source [{}]: {}", path, detail);
        }
        LOGGER.debug("Failed to resolve external source [{}]", path, e);
    }

    private void resolveSource(
        String path,
        Map<String, Object> config,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        @Nullable DatasetMapping declaredMapping,
        ResolutionDemand demand,
        boolean externalPagedReducers,
        SchemaInterner schemaInterner,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        LOGGER.debug("Resolving external source: path=[{}]", path);
        try {
            bufferConfigWarnings(path, config);
            // A folder resource means the recursive pattern; from here every classification, listing and cache key
            // sees that pattern. Only a declared file format makes a trailing slash a folder: without one the path
            // stays as written, so a table path a catalog claims (Iceberg) or a connector source keeps resolving.
            FormatReader folderReader = declaredFileReader(config);
            if (folderReader != null && GlobExpander.isMixedFolderList(path)) {
                // Registration refuses this too; a direct query or a source that skipped registration must not read
                // the folder unfiltered, so it fails the same way.
                throw new IllegalArgumentException(GlobExpander.MIXED_FOLDER_LIST_MESSAGE);
            }
            String listedPath = folderReader == null ? path : GlobExpander.normalizeFolderResources(path);
            Map<String, Object> listedConfig = folderReader == null ? config : withFolderFormatSuffixes(path, config, folderReader);
            resolveSourceInner(
                listedPath,
                listedConfig,
                hints,
                folderRange,
                declaredMapping,
                demand,
                externalPagedReducers,
                schemaInterner,
                listener
            );
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /** The reader of the dataset's explicitly declared {@code format}, or null when none is declared or none is registered. */
    @Nullable
    private FormatReader declaredFileReader(@Nullable Map<String, Object> config) {
        String format = config == null ? null : FormatNameResolver.explicitFormatName(config);
        FormatReader reader = format == null ? null : dataSourceModule.formatReaderRegistry().findByName(format);
        // A reader that lists no extensions gives the folder filter nothing to keep, so it cannot read a folder.
        return reader == null || reader.fileExtensions().isEmpty() ? null : reader;
    }

    /**
     * For a resource made only of folders, stamps the name suffixes the declared format implies so the listing skips
     * the rest. Returned unchanged for anything else; a list mixing folders with other resources is refused at
     * registration.
     */
    private Map<String, Object> withFolderFormatSuffixes(String path, Map<String, Object> config, FormatReader reader) {
        if (GlobExpander.isFoldersOnly(path) == false) {
            return config;
        }
        Map<String, Object> stamped = config == null || config.isEmpty() ? new HashMap<>() : new HashMap<>(config);
        stamped.put(
            ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY,
            folderFormatSuffixes(reader, dataSourceModule.codecRegistry().extensions())
        );
        return stamped;
    }

    /**
     * The lower-case name suffixes a folder keeps for {@code reader}: each of its extensions bare, and followed by
     * each compression extension only when the reader can read a whole-file compressed object. A Parquet or ORC
     * reader cannot, so {@code x.parquet.gz} is skipped with the other non-data objects rather than admitted and
     * then failing the whole query.
     */
    static List<String> folderFormatSuffixes(FormatReader reader, Set<String> codecExtensions) {
        Set<String> suffixes = new TreeSet<>();
        for (String extension : reader.fileExtensions()) {
            String bare = extension.toLowerCase(Locale.ROOT);
            bare = bare.startsWith(".") ? bare : "." + bare;
            suffixes.add(bare);
            if (reader.supportsWholeFileCompression()) {
                for (String codecExtension : codecExtensions) {
                    suffixes.add(bare + codecExtension);
                }
            }
        }
        return List.copyOf(suffixes);
    }

    private void resolveSourceInner(
        String path,
        Map<String, Object> config,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        @Nullable DatasetMapping declaredMapping,
        ResolutionDemand demand,
        boolean externalPagedReducers,
        SchemaInterner schemaInterner,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) throws Exception {
        // A query cancelled before resolution starts must do no storage I/O at all: bail before glob
        // expansion, cache listing, or any footer read.
        throwIfCancelled();

        if (GlobExpander.isMultiFile(path)) {
            resolveMultiFileSource(
                path,
                config,
                hints,
                folderRange,
                declaredMapping,
                demand,
                externalPagedReducers,
                schemaInterner,
                listener
            );
        } else {
            resolveSingleFileSource(path, config, declaredMapping, listener);
        }
    }

    /**
     * Resolves a single, explicitly-referenced file. The footer read here is one bounded read on the resolver
     * executor thread (not the fan-out), so it stays synchronous — matching the coordinator/anchor read cost. The
     * multi-file fan-out is what goes async (see {@link #gatherPerFile}).
     */
    private void resolveSingleFileSource(
        String path,
        Map<String, Object> config,
        @Nullable DatasetMapping declaredMapping,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) throws Exception {
        /*
         * A concrete one-entry FileList is required so {@link org.elasticsearch.xpack.esql.datasources.FileSplitProvider}
         * can discover block-aligned splits for compressed files (e.g. .json.bz2). UNRESOLVED lists skip split discovery,
         * which forces coordinator execution down paths that never see per-split byte ranges and yields incorrect counts.
         */
        StoragePath storagePath = StoragePath.of(path);
        Configured<StorageProvider> resolvedProvider = resolveProvider(storagePath, config);
        StorageProvider provider = resolvedProvider.value();
        String storageIdentity = resolvedProvider.identity();
        String secretIdentity = resolvedProvider.secretIdentity();
        try {
            String datasetFormat = appliesFileDatasetFormat(path, config) ? fileDatasetFormat(path, config) : null;
            final Map<String, Object> fileConfig = datasetFormat != null ? withImpliedFormat(config, datasetFormat) : config;
            if (datasetFormat != null) {
                FormatNameResolver.rejectConflictingObjectFormat(storagePath, datasetFormat, dataSourceModule.formatReaderRegistry());
            }
            // Strict declaration is the entire schema: build directly from the declaration (one bounded
            // anchor footer read for columnar coercibility), no inference. The non-strict overlay is
            // applied by the caller after this returns. Connector/catalog sources skip the file-format
            // stamp and keep the factory's sourceType (e.g. flight).
            if (isDeclaredSchema(declaredMapping) && datasetFormat != null) {
                listener.onResponse(
                    resolveStrictSingleFile(
                        path,
                        storagePath,
                        provider,
                        storageIdentity,
                        secretIdentity,
                        fileConfig,
                        declaredMapping,
                        datasetFormat
                    )
                );
                return;
            }

            ExternalSourceMetadata extMetadata;
            StorageEntry storageEntry;
            SourceStatistics harvestedStatistics = null;
            if (isCacheable(provider)) {
                // One live object probe per file-metadata window, not per resolve (fileMetadataOf). The address
                // records which read is being asked about, never what the store would answer for it now -- and the
                // window is how long an earlier answer stands in for asking again.
                // mtime is the cache key's version token; length + mtime rebuild the singleton FileList.
                FileMetadata meta = fileMetadataOf(storagePath, provider, storageIdentity);
                SchemaCacheKey schemaKey = SchemaCacheKey.build(
                    storagePath.toString(),
                    meta.mtimeMillis(),
                    meta.version(),
                    datasetIdentity(
                        storagePath.objectName(),
                        storageIdentity,
                        resolvedProvider.secretIdentity(),
                        storageConfig(fileConfig)
                    ),
                    false
                );
                SourceStatistics[] computedStatistics = new SourceStatistics[1];
                SchemaCacheEntry schemaEntry = cacheService.getOrComputeSchema(schemaKey, k -> {
                    SourceMetadata metadata = resolveSingleSource(path, fileConfig);
                    computedStatistics[0] = metadata.statistics().orElse(null);
                    return stampInferredReadConfig(SchemaCacheEntry.from(metadata));
                });
                pendingMetadataWarnings.addAll(schemaEntry.warnings());
                harvestedStatistics = computedStatistics[0];
                List<DatasetField> schema = schemaEntry.schema();
                // The measurements are their own store, so a warm hit here has to ask for them: this is the
                // path a single-file dataset takes, and the schema record carries no harvest. On a cold resolve
                // the loader above ran and harvestedStatistics holds what it measured, so the lookup misses and
                // costs nothing; on a warm one it is the whole point.
                extMetadata = buildMetadataFromCache(
                    schemaEntry,
                    schema,
                    fileConfig,
                    cachedStatistics(schemaKey, schemaEntry, readConfigStampOf(schemaEntry)),
                    harvestedStatistics
                );
                storageEntry = new StorageEntry(storagePath, meta.length(), Instant.ofEpochMilli(meta.mtimeMillis()), meta.version());
            } else {
                SourceMetadata metadata = resolveSingleSource(path, fileConfig);
                pendingMetadataWarnings.addAll(metadata.warnings());
                // Read the statistics off the reader's metadata before wrapping: wrapAsExternalSourceMetadata folds
                // them into sourceMetadata() but does not override statistics(), so they are unreachable afterwards.
                harvestedStatistics = metadata.statistics().orElse(null);
                extMetadata = wrapAsExternalSourceMetadata(metadata, fileConfig, declaredReadSpecOf(declaredMapping));
                storageEntry = provider.objectMetadata(storagePath);
            }
            extMetadata = withSourceType(extMetadata, datasetFormat);

            // Connector/catalog sources skip the file-format stamp (datasetFormat == null); AUTO
            // must not hive-graft path keys onto a schema the catalog owns.
            FileList singletonList = datasetFormat != null
                ? GlobExpander.detectedFileListOf(List.of(storageEntry), path, PartitionConfig.fromConfig(fileConfig))
                : GlobExpander.fileListOf(List.of(storageEntry), path);
            pendingListingWarnings.addAll(singletonList.listingWarnings());
            emitPartitionTypesNotices(singletonList, fileConfig);

            // Capture the raw file schema: schemaMap describes the physical schema each reader actually
            // sees, not the user-facing projection. Partition columns are path-derived (injected by
            // VirtualColumnIterator at read time), so they are never part of the physical read schema.
            // _file.* columns are request-driven. See Analyzer.ResolveExternalRelations.
            List<DatasetField> physicalSchema = extMetadata.schema();
            SourceStatistics fileStats = SourceStatisticsSerializer.fromSource(extMetadata);
            List<DatasetField> dataOnlySchema = physicalSchema;
            PartitionMetadata partitionMetadata = singletonList.partitionMetadata();
            if (physicalSchema != null && partitionMetadata != null && partitionMetadata.isEmpty() == false) {
                // Shadow same-named physical columns: when a physical column collides with a partition key,
                // the partition (path-derived) value wins (Spark/DuckDB semantics). Mapping width must agree
                // with the data-only coordinator schema; enriching and keeping an identity map would disagree
                // on a shadowed key. FileSchemaInfo still holds the physical ExternalSchema.
                dataOnlySchema = ExternalSchema.withoutPartitionColumns(physicalSchema, partitionMetadata.partitionColumns().keySet())
                    .attributes();
                extMetadata = enrichSchemaWithPartitionColumns(extMetadata, partitionMetadata, pendingSchemaWarnings::add);
            }

            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = singleEntrySchemaMap(
                storagePath,
                physicalSchema,
                dataOnlySchema,
                fileStats
            );
            listener.onResponse(new ExternalSourceResolution.ResolvedSource(extMetadata, singletonList, schemaMap));
        } finally {
            StorageProviderCache.closeLease(provider);
        }
    }

    private static Map<StoragePath, SchemaReconciliation.FileSchemaInfo> singleEntrySchemaMap(
        StoragePath path,
        @Nullable List<DatasetField> schema,
        @Nullable SourceStatistics statistics
    ) {
        return singleEntrySchemaMap(path, schema, schema, statistics);
    }

    /**
     * One-entry schema map for a concrete file. {@code physicalSchema} is what the reader parses
     * (footer, or declared logical columns); {@code dataOnlySchema} is the mapping output width after
     * partition-key shadowing. Empty physical schema still returns {@code Map.of()}.
     */
    private static Map<StoragePath, SchemaReconciliation.FileSchemaInfo> singleEntrySchemaMap(
        StoragePath path,
        @Nullable List<DatasetField> physicalSchema,
        @Nullable List<DatasetField> dataOnlySchema,
        @Nullable SourceStatistics statistics
    ) {
        if (physicalSchema == null || physicalSchema.isEmpty()) {
            return Map.of();
        }
        ColumnMapping mapping = dataOnlySchema == null || dataOnlySchema.size() == physicalSchema.size()
            ? new ColumnMapping(identityMapping(physicalSchema.size()), null)
            : SchemaReconciliation.computeMapping(dataOnlySchema, physicalSchema);
        return Map.of(path, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(physicalSchema), mapping, statistics));
    }

    private void resolveMultiFileSource(
        String path,
        Map<String, Object> config,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        @Nullable DatasetMapping declaredMapping,
        ResolutionDemand demand,
        boolean externalPagedReducers,
        SchemaInterner schemaInterner,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        final StoragePath storagePath;
        final FormatReader.SchemaResolution schemaResolution;
        final String datasetFormat;
        final Map<String, Object> fileConfig;
        final boolean strict;
        final ListingExtents extents;
        final int hiveStatsSampleSize;
        final Configured<StorageProvider> resolvedProvider;
        try {
            storagePath = StoragePath.of(path);
            schemaResolution = effectiveSchemaResolution(config);
            datasetFormat = appliesFileDatasetFormat(path, config) ? fileDatasetFormat(path, config) : null;
            fileConfig = datasetFormat != null ? withImpliedFormat(config, datasetFormat) : config;
            strict = isDeclaredSchema(declaredMapping) && datasetFormat != null;
            extents = listingExtentsFor(path, demand, strict ? null : schemaResolution, fileConfig, datasetFormat, externalPagedReducers);
            hiveStatsSampleSize = hiveStatsSampleSize(
                demand,
                strict ? null : schemaResolution,
                fileConfig,
                datasetFormat,
                externalPagedReducers
            );
            resolvedProvider = resolveProvider(storagePath, config);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        final StorageProvider provider = resolvedProvider.value();
        final String storageIdentity = resolvedProvider.identity();
        final String secretIdentity = resolvedProvider.secretIdentity();
        // Lease covers the glob / cache listing. Closed in the async callbacks below after the listing
        // completes; cachedResolveSingleSourceAsync / resolveSingleSourceAsync re-borrow independently.
        final boolean cacheable;
        try {
            cacheable = isCacheable(provider);
        } catch (Exception e) {
            StorageProviderCache.closeLease(provider);
            listener.onFailure(e);
            return;
        }
        AtomicReference<AnchorSpeculation> speculation = new AtomicReference<>();
        try {
            // Strict declaration is the whole schema for every file, so inference is skipped — listing plus,
            // for columnar formats, one anchor footer read. The non-strict overlay is applied by the caller.
            if (strict) {
                if (demand.isSchemaDiscovery()
                    && fileConfig.get(PartitionConfig.CONFIG_PARTITION_TYPES) == null
                    && PartitionConfig.fromConfig(fileConfig).strategy() == PartitionConfig.Strategy.NONE
                    && FormatNameResolver.rejectConflictingResourceFormats(path, datasetFormat, dataSourceModule.formatReaderRegistry())) {
                    try {
                        resolveStrictWithoutListing(path, hints, fileConfig, declaredMapping, datasetFormat, listener);
                    } finally {
                        StorageProviderCache.closeLease(provider);
                    }
                    return;
                }
                resolveStrictMultiFileAsync(
                    path,
                    storagePath,
                    provider,
                    storageIdentity,
                    secretIdentity,
                    hints,
                    folderRange,
                    fileConfig,
                    cacheable,
                    declaredMapping,
                    demand,
                    datasetFormat,
                    extents,
                    hiveStatsSampleSize,
                    ActionListener.runBefore(listener, () -> StorageProviderCache.closeLease(provider))
                );
                return;
            }
            // A FIRST_FILE_WINS sample is bounded, so it lists in provider order (a bound implies the default file order):
            // its first kept file is the anchor unless the listing reorders, so its read can start while the listing runs.
            StorageProvider listingProvider = schemaResolution == FormatReader.SchemaResolution.FIRST_FILE_WINS && extents.boundsFileSet()
                ? GlobExpander.observeFirstKept(
                    provider,
                    path,
                    hints,
                    fileConfig,
                    folderRange,
                    entry -> speculation.set(
                        speculateAnchor(entry, storageIdentity, secretIdentity, fileConfig, cacheable, declaredMapping)
                    )
                )
                : provider;
            listAndRecordAsync(
                path,
                storagePath,
                listingProvider,
                storageIdentity,
                secretIdentity,
                hints,
                folderRange,
                fileConfig,
                schemaResolution,
                cacheable,
                declaredMapping,
                demand,
                extents,
                hiveStatsSampleSize,
                ActionListener.wrap(listing -> {
                    // Listing is done; release the lease before the (potentially async) anchor footer read.
                    StorageProviderCache.closeLease(provider);
                    try {
                        DatasetDiscovery discovery = DatasetDiscovery.shared(listing);
                        chargeListingPlanning(listing);
                        // The 760-per-file credit is already on the reservation. Further schema bytes charge only the overflow.
                        schemaInterner.setAllowance(listing.fileCount() * SCHEMA_MAP_BYTES_PER_FILE);
                        if (listing.fileCount() == 0) {
                            throw noFilesMatched(path, listing, fileConfig);
                        }
                        if (datasetFormat != null) {
                            FormatNameResolver.rejectConflictingListedFormats(
                                listing,
                                datasetFormat,
                                dataSourceModule.formatReaderRegistry()
                            );
                        }
                        if (schemaResolution != FormatReader.SchemaResolution.FIRST_FILE_WINS) {
                            resolveMultiFileWithReconciliation(
                                discovery,
                                storageIdentity,
                                secretIdentity,
                                fileConfig,
                                schemaResolution,
                                cacheable,
                                datasetFormat,
                                schemaInterner,
                                listener
                            );
                            return;
                        }

                        StoragePath anchorPath = listing.path(0);
                        long anchorMtime = listing.lastModifiedMillis(0);

                        // Glob expansion / cache listing above can be slow on wide globs; re-check before adopting or starting the
                        // anchor read.
                        throwIfCancelled();

                        // The anchor's length/mtime are already known from the listing; see resolveAnchorAsync.
                        ListingHint anchorHint = new ListingHint(listing.size(0), anchorMtime, 1, listing.version(0));
                        ActionListener<ExternalSourceMetadata> anchorListener = ActionListener.wrap(
                            anchorMetadata -> completeFirstFileWins(
                                anchorMetadata,
                                discovery,
                                storageIdentity,
                                secretIdentity,
                                fileConfig,
                                declaredMapping,
                                demand,
                                cacheable,
                                datasetFormat,
                                listener
                            ),
                            listener::onFailure
                        );
                        adoptOrResolveAnchor(
                            speculation.get(),
                            anchorPath,
                            anchorHint,
                            metadataReadExecutor,
                            l -> resolveAnchorAsync(
                                anchorPath,
                                anchorHint,
                                storageIdentity,
                                secretIdentity,
                                fileConfig,
                                cacheable,
                                declaredMapping,
                                null,
                                l
                            ),
                            anchorListener
                        );
                    } catch (Exception e) {
                        abandonAnchor(speculation.get(), () -> listener.onFailure(e));
                    }
                }, e -> {
                    StorageProviderCache.closeLease(provider);
                    abandonAnchor(speculation.get(), () -> listener.onFailure(e));
                })
            );
        } catch (Exception e) {
            StorageProviderCache.closeLease(provider);
            abandonAnchor(speculation.get(), () -> listener.onFailure(e));
        }
    }

    /** Stages the earliest candidate's notices and schema publication until the listing adopts the read. */
    static final class AnchorSpeculation {
        final StoragePath path;
        final ListingHint hint;
        final StorageRetryCancellation.Speculation io;
        final SubscribableListener<ExternalSourceMetadata> result = new SubscribableListener<>();
        final NoticeBuffer warnings = new NoticeBuffer();
        Runnable publishWarnings = () -> {};
        Runnable publishSchema = () -> {};

        AnchorSpeculation(StoragePath path, ListingHint hint, BooleanSupplier isCancelled) {
            this.path = path;
            this.hint = hint;
            this.io = new StorageRetryCancellation.Speculation(isCancelled);
        }
    }

    /**
     * Starts an async anchor read from the listing thread, without waiting for a storage permit.
     * The read has its own cancellation signal and cannot publish schema or notices until adopted.
     */
    private AnchorSpeculation speculateAnchor(
        StorageEntry entry,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        boolean cacheable,
        @Nullable DatasetMapping declaredMapping
    ) {
        AnchorSpeculation speculation = new AnchorSpeculation(
            entry.path(),
            new ListingHint(entry.length(), entry.lastModified().toEpochMilli(), 1, entry.version()),
            this::isCancelled
        );
        speculation.publishWarnings = () -> speculation.warnings.publishTo(pendingMetadataWarnings);
        speculation.io.run(
            () -> ActionListener.run(
                speculation.result,
                l -> resolveAnchorAsync(
                    speculation.path,
                    speculation.hint,
                    storageIdentity,
                    secretIdentity,
                    config,
                    cacheable,
                    declaredMapping,
                    speculation,
                    l
                )
            )
        );
        return speculation;
    }

    /**
     * Only a matching read that doesn't need a fallback can publish. A wrong guess, local capacity miss, or
     * retryable speculative GET falls back to the ordinary read after the listing and the discarded read finish.
     */
    static void adoptOrResolveAnchor(
        @Nullable AnchorSpeculation speculation,
        StoragePath anchorPath,
        ListingHint anchorHint,
        Executor executor,
        CheckedConsumer<ActionListener<ExternalSourceMetadata>, Exception> resolve,
        ActionListener<ExternalSourceMetadata> listener
    ) {
        if (speculation == null) {
            ActionListener.run(listener, resolve);
            return;
        }
        // The ordinary read may join a cache load, so never start it on the speculative GET's completion thread.
        var fallback = ActionRunnable.wrap(listener, l -> {
            speculation.io.ensureQueryNotCancelled();
            executor.execute(ActionRunnable.wrap(l, resolved -> {
                speculation.io.ensureQueryNotCancelled();
                resolve.accept(resolved);
            }));
        });
        if (speculation.path.equals(anchorPath) && speculation.hint.equals(anchorHint)) {
            speculation.result.addListener(ActionListener.wrap(metadata -> speculation.io.finish(() -> ActionListener.run(listener, l -> {
                speculation.publishSchema.run();
                speculation.publishWarnings.run();
                l.onResponse(metadata);
            })), e -> speculation.io.finish(() -> {
                if (anchorNeedsFallback(speculation, e)) {
                    ActionListener.run(listener, l -> speculation.io.scheduleFallback(fallback));
                } else {
                    speculation.publishWarnings.run();
                    listener.onFailure(e);
                }
            })));
        } else {
            abandonAnchor(speculation, fallback);
        }
    }

    private static boolean anchorNeedsFallback(AnchorSpeculation speculation, Exception e) {
        // Some format libraries translate their I/O errors without preserving the cause.
        return speculation.io.needsFallback() || ExternalException.hasCondition(e, ExternalException.Condition.LOCAL_CAPACITY);
    }

    private static void abandonAnchor(@Nullable AnchorSpeculation speculation, Runnable next) {
        if (speculation == null) {
            next.run();
        } else {
            speculation.io.abandon();
            speculation.result.addListener(ActionListener.running(() -> speculation.io.finish(next)));
        }
    }

    /**
     * Reads the FIRST_FILE_WINS anchor on the async metadata path. Its length/mtime come from the listing, so the
     * {@link ListingHint} skips the existence/HEAD + length probe, and no metadata-read thread is pinned across the read.
     * Unlike the single-file {@code getOrComputeSchema} path this does not coalesce concurrent misses for the same anchor
     * key; that matches the fan-out's peek/put trade-off and is safe because footer resolution is idempotent (see
     * {@link #cachedResolveSingleSourceAsync}).
     */
    private void resolveAnchorAsync(
        StoragePath anchorPath,
        ListingHint anchorHint,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> fileConfig,
        boolean cacheable,
        @Nullable DatasetMapping declaredMapping,
        @Nullable AnchorSpeculation speculation,
        ActionListener<ExternalSourceMetadata> listener
    ) {
        if (cacheable) {
            // cachedResolveSingleSourceAsync always completes with the ExternalSourceMetadata built by
            // buildMetadataFromCache, so the cast is safe.
            cachedResolveSingleSourceAsync(
                anchorPath,
                anchorHint,
                storageIdentity,
                secretIdentity,
                fileConfig,
                null,
                // The anchor resolve is what DECIDES the bound read, so there is no bound read to address
                // statistics by yet. Its own schema record is the right answer for it either way: the file it
                // describes and the file the query will read at that schema are the same file.
                null,
                null,
                speculation,
                listener.map(meta -> (ExternalSourceMetadata) meta)
            );
        } else {
            resolveSingleSourceAsync(
                anchorPath.toString(),
                anchorHint,
                fileConfig,
                speculation,
                listener.map(meta -> wrapAsExternalSourceMetadata(meta, fileConfig, declaredReadSpecOf(declaredMapping)))
            );
        }
    }

    /**
     * Builds the FIRST_FILE_WINS result from the resolved anchor metadata and the discovered listing. Runs as the
     * continuation of the async anchor footer read, so any synchronous failure here is funnelled to
     * {@code listener::onFailure} rather than escaping onto the executor thread.
     */
    private void completeFirstFileWins(
        ExternalSourceMetadata anchorMetadata,
        DatasetDiscovery discovery,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        @Nullable DatasetMapping declaredMapping,
        ResolutionDemand demand,
        boolean cacheable,
        @Nullable String datasetFormat,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        // Counted over the files the query reads, never over the schema's listing: a prefix's count is not a
        // dataset's, and the aggregate below folds the files a reader will open.
        FileList listing = discovery.scanFileSet();
        try {
            // A dataset's file count is only known when the listing was the whole dataset. Where the schema was
            // answered from a prefix, split discovery is what enumerates the rest, and the count it reports is the
            // one a reader sees; stamping a prefix's count here would publish a smaller dataset than there is.
            final ExternalSourceMetadata counted = discovery.schemaListingIsComplete()
                ? enrichWithFileCount(anchorMetadata, listing.fileCount())
                : markStatsAsPartial(anchorMetadata);
            final ExternalSourceMetadata base = withSourceType(counted, datasetFormat);
            if (discovery.schemaListingIsComplete() && listing.fileCount() > 1 && demand.requiresStats()) {
                // For multi-file FIRST_FILE_WINS, read all files' metadata during Phase 1 to aggregate statistics
                // across all files. This allows aggregate pushdown (COUNT/MIN/MAX) to use accurate global stats and
                // to skip Phase 2 (split discovery) entirely for those queries.
                //
                // Gated on requiresStats: only shapes that can consume the global stats pay the N footer reads.
                // Every other shape takes the defer branch below, keeping STATS_FILE_COUNT but marking stats
                // partial. A null specsRequiringStats set resolves every spec eagerly.
                //
                // For an eager (requiresStats) resolve the cost is acceptable while a read still buys
                // something - remainingReadsBuyNothing stops the gather when none does:
                // - the cacheable path consults the schema cache, so repeat resolves are free;
                // - the non-cacheable path reads footers with an async fan-out bounded by an in-flight permit
                // (metadataReadConcurrency), releasing the pool thread across each footer read;
                // - the aggregated stats unlock skipping Phase 2 entirely for pushable aggregates
                // (see ComputeService#canSkipSplitDiscovery), which dominates the savings.
                // implicitNulls: whether an absent per-column stat means "all rows null" (footer formats) vs
                // "not harvested" (line-oriented text). Computed once from the anchor's sourceType and threaded
                // into the async aggregation so text-format multi-file merges force a re-scan instead of serving
                // a subset COUNT/MIN/MAX (see foldsAbsentColumnAsImplicitNull / SourceStatisticsSerializer).
                boolean implicitNulls = foldsAbsentColumnAsImplicitNull(base.sourceType());
                Set<String> declaredTypeColumns = physicalDeclaredTypeColumnsOf(declaredMapping);
                // Prefetch the dataset-level aggregate BEFORE the per-file stats gather — see
                // applyDatasetAggregate for why post-gather reads self-defeat under cache pressure.
                DatasetAggregatePrefetch datasetPrefetch = prefetchDatasetAggregate(
                    listing,
                    storageIdentity,
                    secretIdentity,
                    config,
                    cacheable
                );
                // Under skip_row a narrow-read parse failure drops the whole row, so the unread files' counts are
                // stripped at commit (dropRowCount) and the dataset-aggregate promise can never be fulfilled -
                // every warm COUNT(*) would re-scan, which is worse than the reads the stop saves. The predicate
                // is the SAME one the strip uses (EsqlSession.collectPinnedReads), so the two cannot disagree
                // about which policy strips. Not warmsRowCountSafely: that asks the wider question of whether a
                // committed count equals the physical record count, and under null_field it does not either -
                // a structurally malformed row is dropped there too. What makes null_field safe here is
                // narrower: nothing strips its count, so an unread file costs it nothing. A resolve
                // registering no promise is unaffected, so the stop still applies there.
                boolean everyFileNeededForThePromise = datasetPrefetch.key() != null && resolvesToSkipRow(base.sourceType(), config);
                // Filled by the gather below, before this listener runs. The fold drops each file's column
                // map as it completes; file-level counts are what the schema map keeps.
                Map<String, String> ffwReadConfigs = new HashMap<>(listing.fileCount());
                Map<StoragePath, Map<String, DataType>> ffwInferredTypes = new HashMap<>();
                Map<StoragePath, SourceStatistics> ffwSlimStats = new HashMap<>();
                RunningFileStatsFold fold = RunningFileStatsFold.firstFileWins(
                    attributesToTypeMap(base.schema()),
                    implicitNulls,
                    declaredTypeColumns,
                    supportsDeclaredCoercion(base.sourceType())
                );
                ActionListener<Map<String, Object>> statsListener = ActionListener.wrap(aggregatedStats -> {
                    try {
                        Map<String, Object> effective = applyDatasetAggregate(
                            ffwReadConfigs,
                            datasetPrefetch,
                            aggregatedStats,
                            listing,
                            base,
                            config
                        );
                        listener.onResponse(
                            finishFirstFileWins(
                                discovery,
                                applyFirstFileWinsAggregatedStats(base, effective),
                                storageIdentity,
                                secretIdentity,
                                config,
                                ffwInferredTypes,
                                ffwSlimStats
                            )
                        );
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                }, listener::onFailure);
                if (cacheable) {
                    String boundReadConfig = ReadConfigFingerprint.of(base.schema(), declaredReadSpecOf(declaredMapping));
                    long anchorEstimatedBytes = -1L;
                    ExternalSourceMetadata gatherAnchor = anchorMetadata;
                    if (anchorMetadata instanceof CacheBackedMetadata cachedAnchor) {
                        SchemaCacheEntry anchorEntry = cachedAnchor.cachedEntry();
                        anchorEstimatedBytes = anchorEntry.estimatedBytes();
                        if (schemaRecordAnswersTheRead(anchorEntry, boundReadConfig) == false) {
                            SchemaCacheKey anchorSchemaKey = SchemaCacheKey.build(
                                listing.path(0).toString(),
                                listing.lastModifiedMillis(0),
                                listing.version(0),
                                datasetIdentity(listing.path(0).objectName(), storageIdentity, secretIdentity, storageConfig(config)),
                                false
                            );
                            Map<String, Object> boundStats = cachedStatistics(anchorSchemaKey, anchorEntry, boundReadConfig);
                            gatherAnchor = buildMetadataFromCache(anchorEntry, anchorEntry.schema(), config, boundStats, null);
                        }
                    }
                    readAndAggregateAllFileStatsWithCache(
                        listing,
                        storageIdentity,
                        secretIdentity,
                        config,
                        fold,
                        ffwReadConfigs,
                        ffwInferredTypes,
                        ffwSlimStats,
                        // Every file on this rail is read at the anchor's schema, so that is the read whose
                        // statistics each per-file lookup wants. Null leaves every lookup on the schema record
                        // alone, which is the behaviour before this address existed.
                        boundReadConfig,
                        everyFileNeededForThePromise,
                        withSourceType(gatherAnchor, datasetFormat),
                        anchorEstimatedBytes,
                        statsListener
                    );
                } else {
                    readAndAggregateAllFileStats(
                        listing,
                        storageIdentity,
                        secretIdentity,
                        config,
                        fold,
                        ffwReadConfigs,
                        ffwInferredTypes,
                        ffwSlimStats,
                        everyFileNeededForThePromise,
                        statsListener
                    );
                }
                // A bounded listing whose first page held one matching file reports fileCount() == 1 for a
                // dataset of ninety thousand, so the anchor's stats must not be presented as the dataset's.
                // An inference-anchor listing is also one leftover file after every folder was pruned: its
                // footer is not the glob.
            } else if (listing.fileCount() > 1 || listing.isTruncated() || listing.isInferenceAnchor()) {
                // Defer branch (requiresStats == false): skip the N footer reads. The anchor-only stats are not
                // representative of the whole glob, so mark them partial — exactly the state the failed-aggregation
                // path produces, which downstream already handles (SplitStats.resolveEffectiveStats returns null
                // rather than consuming anchor stats as global). STATS_FILE_COUNT, stamped above, is preserved.
                listener.onResponse(
                    finishFirstFileWins(discovery, markStatsAsPartial(base), storageIdentity, secretIdentity, config, Map.of(), Map.of())
                );
            } else {
                listener.onResponse(finishFirstFileWins(discovery, base, storageIdentity, secretIdentity, config, Map.of(), Map.of()));
            }
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Overlays globally-aggregated statistics onto the anchor metadata for the FIRST_FILE_WINS path. When
     * {@code aggregatedStats} is {@code null} (some file lacked statistics or a read failed) the stats are marked
     * partial so the optimizer does not rely on incomplete aggregations.
     */
    private static ExternalSourceMetadata applyFirstFileWinsAggregatedStats(
        ExternalSourceMetadata base,
        @Nullable Map<String, Object> aggregatedStats
    ) {
        if (aggregatedStats == null) {
            // Could not aggregate stats (some files lacked statistics) — mark as partial so the optimizer does not
            // rely on incomplete sourceMetadata stats.
            return markStatsAsPartial(base);
        }
        // Replace anchor-only stats with globally-aggregated stats. The aggregated stats are authoritative across
        // all files: a column the cross-file merge dropped (e.g. a text column harvested in only some files, under
        // implicitNulls=false) must NOT survive via the anchor file's own per-column keys. So strip every _stats.*
        // key from the anchor base before overlaying — putAll alone only overwrites keys the aggregate still has,
        // which would leak the anchor's stale per-column stats (value_count/min/max/null_count) against the GLOBAL
        // row count and serve a wrong COUNT/MIN/MAX. Non-stats keys (file_count, config) are preserved. Mirrors
        // buildUnifiedMetadata's strip.
        Map<String, Object> current = base.sourceMetadata();
        Map<String, Object> merged = new HashMap<>();
        if (current != null) {
            for (Map.Entry<String, Object> entry : current.entrySet()) {
                // Strip the anchor's stale per-file stats, but PRESERVE STATS_FILE_COUNT: it was stamped on base by
                // enrichWithFileCount before this call and is not part of aggregatedStats (which carries only row
                // count + per-column stats), so dropping it would lose the file count the eager path needs for
                // canSkipSplitDiscovery. (buildUnifiedMetadata re-stamps it after its strip; here base already has it.)
                boolean isStale = entry.getKey().startsWith(SourceStatisticsSerializer.STATS_KEY_PREFIX)
                    && entry.getKey().equals(SourceStatisticsSerializer.STATS_FILE_COUNT) == false;
                if (isStale == false) {
                    merged.put(entry.getKey(), entry.getValue());
                }
            }
        }
        merged.putAll(aggregatedStats);
        // Do NOT add STATS_PARTIAL — stats are now complete across all files.
        merged.remove(SourceStatisticsSerializer.STATS_PARTIAL);
        return replaceSourceMetadata(base, Map.copyOf(merged));
    }

    /** Returns a wrapper that delegates to {@code base} but replaces {@code sourceMetadata()} with {@code replacement}. */
    private static ExternalSourceMetadata replaceSourceMetadata(ExternalSourceMetadata base, Map<String, Object> replacement) {
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return base.location();
            }

            @Override
            public List<DatasetField> schema() {
                return base.schema();
            }

            @Override
            public String sourceType() {
                return base.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return replacement;
            }

            @Override
            public Map<String, Object> config() {
                return base.config();
            }
        };
    }

    /**
     * Completes the FIRST_FILE_WINS path once per-file stats (if any) have been folded into {@code extMetadata}:
     * applies Hive partition-key shadowing (the partition value wins over a same-named physical column), enriches the
     * coordinator schema with partition columns, and pins the anchor's physical schema for every file via an
     * (identity or narrowing) per-file mapping. Purely CPU-bound.
     */
    private ExternalSourceResolution.ResolvedSource finishFirstFileWins(
        DatasetDiscovery discovery,
        ExternalSourceMetadata extMetadata,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        Map<StoragePath, Map<String, DataType>> inferredTypesByPath,
        Map<StoragePath, SourceStatistics> slimStatsByPath
    ) {
        // The schema's listing answers what the anchor is. The scan's file set answers which files get read, and is
        // what the per-file map below, the resolved source, and the partition columns come off - the two are the
        // same listing here, and detection ran over whichever paths that listing returned.
        FileList schemaListing = discovery.schemaListing();
        FileList listing = discovery.scanFileSet();
        // The anchor's pre-enrichment schema is the physical read schema every file's reader parses. Partition
        // columns are path-derived (injected by VirtualColumnIterator at read time), so they are never part of the
        // physical read schema; the data-only view below drives the mapping output width.
        List<DatasetField> physicalSchema = extMetadata.schema();
        List<DatasetField> dataOnlySchema = physicalSchema;

        PartitionMetadata partitionMetadata = listing.partitionMetadata();
        if (partitionMetadata != null && partitionMetadata.isEmpty() == false) {
            // Shadow same-named physical columns: when a physical column collides with a partition key, the partition
            // (path-derived) value wins (Spark/DuckDB semantics). The reader still parses the physical column (CSV is
            // positional), but the per-file mapping drops it from the output so the mapping width agrees with the
            // data-only unified schema at ColumnMapping#pruneToPerFileQuery and with queryDataSchema at the
            // SchemaAdaptingIterator guard. enrichSchemaWithPartitionColumns appends the partition column and warns.
            dataOnlySchema = ExternalSchema.withoutPartitionColumns(physicalSchema, partitionMetadata.partitionColumns().keySet())
                .attributes();
            extMetadata = enrichSchemaWithPartitionColumns(extMetadata, partitionMetadata, pendingSchemaWarnings::add);
        }

        // _file.* columns are request-driven; they are not auto-attached to the schema.

        // FFW: every file's readSchema is the anchor's physical schema; the mapping is identity unless a partition
        // key shadows a physical column, in which case it narrows the output to the data-only columns (the shadowed
        // physical column is parsed but not emitted).
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
        if (physicalSchema != null && physicalSchema.isEmpty() == false) {
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> perFileInfo = Maps.newHashMapWithExpectedSize(listing.fileCount());
            ExternalSchema fileSchema = new ExternalSchema(physicalSchema);
            ColumnMapping mapping = dataOnlySchema.size() == physicalSchema.size()
                ? new ColumnMapping(identityMapping(physicalSchema.size()), null)
                : SchemaReconciliation.computeMapping(dataOnlySchema, physicalSchema);
            StoragePath anchorPath = schemaListing.path(0);
            Map<String, DataType> anchorNativeTypes = attributesToTypeMap(physicalSchema);
            for (int i = 0; i < listing.fileCount(); i++) {
                // The dataset-level aggregate on extMetadata is a fold and cannot be assigned to an
                // individual file. An eager multi-file gather keeps the slim file-level counts captured
                // when that file was folded. A deferred multi-file gather never folds, so it keeps the
                // cache harvest (the single-unit footer skip needs those column stats). A one-file
                // listing keeps the anchor harvest.
                StoragePath path = listing.path(i);
                CachedFile cached = schemaCacheEntry(
                    path,
                    listing.lastModifiedMillis(i),
                    listing.version(i),
                    storageIdentity,
                    secretIdentity,
                    config
                );
                Map<String, DataType> inferred = inferredTypesByPath.get(path);
                if (inferred == null) {
                    inferred = inferredTypesFromCache(cached);
                }
                if (inferred == null && path.equals(anchorPath)) {
                    inferred = anchorNativeTypes;
                }
                perFileInfo.put(
                    path,
                    new SchemaReconciliation.FileSchemaInfo(
                        fileSchema,
                        mapping,
                        fileStatisticsForFirstFileWins(listing, extMetadata, cached, slimStatsByPath.get(path)),
                        inferred
                    )
                );
            }
            schemaMap = Collections.unmodifiableMap(perFileInfo);
        } else {
            schemaMap = Map.of();
        }

        return new ExternalSourceResolution.ResolvedSource(extMetadata, listing, schemaMap);
    }

    /**
     * Per-file harvest for the FIRST_FILE_WINS schema map. A one-file listing keeps the anchor harvest
     * (the cache entry, or the anchor metadata). An eager multi-file listing keeps the slim file-level
     * counts captured at fold time. A deferred multi-file listing never folded, so it uses the cache
     * harvest when one is already present; a cache miss stays null and split discovery opens the footer.
     */
    @Nullable
    private static SourceStatistics fileStatisticsForFirstFileWins(
        FileList listing,
        ExternalSourceMetadata extMetadata,
        @Nullable CachedFile cached,
        @Nullable SourceStatistics captured
    ) {
        if (listing.fileCount() > 1 || listing.isInferenceAnchor()) {
            // Eager gather stored slim file-level counts. The defer branch never folds, so captured is null
            // and the warm cache harvest is what the single-unit footer skip needs.
            return captured != null ? captured : fileStatisticsFromCache(cached);
        }
        SourceStatistics fromCache = fileStatisticsFromCache(cached);
        if (fromCache != null) {
            return fromCache;
        }
        return SourceStatisticsSerializer.fromSource(extMetadata);
    }

    /**
     * Harvest stored on {@code entry}, or null when the caller had no cache hit. Zero I/O: a miss
     * leaves FileSchemaInfo.statistics null and split discovery opens the footer.
     */
    @Nullable
    private static SourceStatistics fileStatisticsFromCache(@Nullable CachedFile cached) {
        if (cached == null) {
            return null;
        }
        // Composed over BOTH, and it must not short-circuit on an absent statistics record. The schema record
        // carries statistics of its own: SchemaCacheEntry.from embeds whatever the reader reported at mint, and
        // for a columnar file that is the footer metadata - the only statistics such a file ever has, because
        // nothing on those rails publishes through the capture sink, so no statistics record is ever written
        // for one. Returning null when the statistics store misses therefore threw away every per-file footer
        // statistic on a warm deferred resolve and sent split discovery back to open every footer.
        Map<String, Object> composed = cached.statistics() == null
            ? cached.record().safeMetadata()
            : new HashMap<>(cached.record().safeMetadata());
        if (cached.statistics() != null) {
            composed.putAll(cached.statistics());
        }
        return SourceStatisticsSerializer.extractStatistics(composed).orElse(null);
    }

    /**
     * Footer types stored on the same schema-cache entry the harvest is taken from. The
     * FIRST_FILE_WINS defer path never gathers {@code inferredTypesByPath}, so stamp-time
     * alignment must recover the file's own types here or it will treat the pin as the found type.
     */
    @Nullable
    private static Map<String, DataType> inferredTypesFromCache(@Nullable CachedFile cached) {
        SchemaCacheEntry entry = cached == null ? null : cached.record();
        if (entry == null || entry.schema().isEmpty()) {
            return null;
        }
        Map<String, DataType> types = Maps.newHashMapWithExpectedSize(entry.schema().size());
        for (DatasetField field : entry.schema()) {
            types.put(field.name(), field.dataType());
        }
        return types;
    }

    /**
     * A cached per-file record together with what its own read measured.
     * <p>
     * The two travel together on the defer path because the file's shape and the measurements taken against it
     * are separate stores now: the shape decides the types, the measurements decide whether a footer can be
     * skipped, and the defer path needs both for the same file.
     */
    private record CachedFile(SchemaCacheEntry record, Map<String, Object> statistics) {
        /** {@code statistics} is null when this read has measured nothing for the file yet. */
        CachedFile {}
    }

    @Nullable
    private CachedFile schemaCacheEntry(
        StoragePath path,
        long mtimeMillis,
        @Nullable String version,
        String storageIdentity,
        String secretIdentity,
        @Nullable Map<String, Object> config
    ) {
        if (cacheService == null || cacheService.isEnabled() == false) {
            return null;
        }
        SchemaCacheKey key = SchemaCacheKey.build(
            path.toString(),
            mtimeMillis,
            version,
            datasetIdentity(path.objectName(), storageIdentity, secretIdentity, storageConfig(config)),
            false
        );
        SchemaCacheEntry record = cacheService.getSchemaIfPresent(key);
        if (record == null) {
            return null;
        }
        Map<String, Object> statistics = cachedStatistics(key, record, readConfigStampOf(record));
        return new CachedFile(record, statistics);
    }

    private static int[] identityMapping(int n) {
        int[] m = new int[n];
        for (int i = 0; i < n; i++) {
            m[i] = i;
        }
        return m;
    }

    /**
     * Lists (and, when cacheable, caches) the inferred multi-file glob, and publishes the discovery telemetry for
     * it. FIRST_FILE_WINS, UNION_BY_NAME, and inferred STRICT share this so a cacheable provider hits
     * {@link #cachedListingAsync} regardless of merge strategy. Declared-schema resolution stays in
     * {@link #resolveStrictMultiFileAsync}, which makes the same choice.
     *
     * <p>A bounded listing is a prefix of the dataset, and the extent it was asked for is part of the cache key
     * ({@code GlobExpander.listingCacheDiscriminator}), so a prefix is addressed as a prefix: a query wanting the
     * whole pattern cannot be served one, and a query asking for the same bound is asking the same question.
     * Cacheability alone decides the rail. See {@link #listingExtentsFor}.
     */
    private void listAndRecordAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        Map<String, Object> config,
        FormatReader.SchemaResolution schemaResolution,
        boolean cacheable,
        @Nullable DatasetMapping declaredMapping,
        ResolutionDemand demand,
        ListingExtents extents,
        int hiveStatsSampleSize,
        ActionListener<FileList> listener
    ) {
        long discoveryStartNanos = System.nanoTime();
        // Filters go to listing even when one file defines the schema. The files the query reads
        // are the ones that must be charged: a hive day filter is 24 hourly files, not the year,
        // when the listing is unbounded (eager stats) or the matching set fits the prefix bound.
        // FIRST_FILE_WINS then pins schema to the first of those matching files, in listing order
        // (S3/Azure/GCS LIST is lexicographic by key; otherwise the provider's order) unless the
        // query set file_sort_by / file_order. An all-pruned partition filter keeps one
        // inference-anchor file instead of listing G (see FileList#isInferenceAnchor).
        ActionListener<FileList> recordingListener = ActionListener.wrap(listing -> {
            assert listing.isTruncated() == false || extents.boundsFileSet()
                : "a listing was truncated without a file-set extent being asked for";
            pendingListingWarnings.addAll(listing.listingWarnings());
            emitPartitionSpecNotices(listing, hints, config, declaredMapping);
            recordDiscovery(listing, discoveryStartNanos, storagePath.scheme(), schemaResolution);
            listener.onResponse(listing);
        }, listener::onFailure);
        listMultiFileAsync(
            path,
            storagePath,
            provider,
            storageIdentity,
            secretIdentity,
            hints,
            folderRange,
            config,
            cacheable,
            extents,
            hiveStatsSampleSize,
            demand,
            recordingListener
        );
    }

    @FunctionalInterface
    private interface ListingAttempt {
        void run(ListingExtents extents, PlanningMemory memory, ActionListener<FileList> listener);
    }

    /**
     * Lists a multi-file source via cache or direct expansion. When a prefix bound is active on an
     * {@code EAGER_STATS} or {@code FULL_LISTING} query:
     * <ul>
     *   <li>For cacheable {@link #hivePartitionSchemaSampleable} configs under {@code FULL_LISTING}
     *       (when {@code demand.requiresStats()} is {@code false}), reuses a cached complete unbounded
     *       listing only when it fits {@code extents.maxFiles()} or {@link #hiveSampleMatchesCachedSchema}
     *       confirms its schema matches the sample; otherwise keeps the bounded request as-is without
     *       backing off to {@link ListingExtents#UNBOUNDED}.</li>
     *   <li>Otherwise (including {@code EAGER_STATS} on Hive), if a complete unbounded listing is already
     *       cached, backs off to {@link ListingExtents#UNBOUNDED} so warm dataset-aggregate cache hits
     *       stay intact. If not, and the truncated sample detects any path-derived partition columns that
     *       are not proven fixed by {@link #templatePartitionSchemaFixedWithoutFullListing}, drops the
     *       bound and re-lists eagerly with {@link ListingExtents#UNBOUNDED} so counts and stats see
     *       every path; the discarded sample's planning memory is refunded first. On Hive
     *       {@code EAGER_STATS}, the full listing keeps the sample-inferred partition schema so the
     *       metadata fast path exposes the same columns and types as {@code FULL_LISTING} /
     *       {@code WHERE TRUE | STATS}.</li>
     * </ul>
     */
    private void listMultiFileAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        Map<String, Object> config,
        boolean cacheable,
        ListingExtents extents,
        int hiveStatsSampleSize,
        ResolutionDemand demand,
        ActionListener<FileList> listener
    ) {
        ListingAttempt attempt = (attemptExtents, memory, attemptListener) -> {
            if (cacheable) {
                cachedListingAsync(
                    path,
                    storagePath,
                    provider,
                    storageIdentity,
                    secretIdentity,
                    hints,
                    config,
                    attemptExtents,
                    memory,
                    folderRange,
                    attemptListener
                );
            } else {
                expandAndCompactAsync(path, provider, hints, config, storagePath, attemptExtents, memory, folderRange, attemptListener);
            }
        };
        if ((demand.requiresUnboundedListing() && extents.boundsFileSet()) == false) {
            ActionListener<FileList> runListener = hiveStatsSampleSize > 0
                ? listener.map(
                    fullListing -> overlayHiveSampleMetadata(fullListing, hiveStatsSampleSize, config, path, planningReservation)
                )
                : listener;
            attempt.run(extents, planningMemory(), runListener);
            return;
        }
        if (cacheable && hivePartitionSchemaSampleable(config) && demand.requiresStats() == false) {
            final FileList cached;
            try {
                cached = listingService.cachedUnboundedListingIfMatching(
                    path,
                    storagePath,
                    provider,
                    storageIdentity,
                    secretIdentity,
                    hints,
                    config,
                    folderRange,
                    candidate -> candidate.fileCount() <= extents.maxFiles()
                        || hiveSampleMatchesCachedSchema(candidate, extents.maxFiles(), config, planningReservation),
                    planningMemory(),
                    usedListings::add
                );
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            if (cached != null) {
                listener.onResponse(cached);
                return;
            }
            attempt.run(extents, planningMemory(), listener);
            return;
        }
        boolean keepHiveSampleSchema = demand.requiresStats() && hivePartitionSchemaSampleable(config);
        if (cacheable
            && listingService.hasCachedUnboundedListing(
                path,
                storagePath,
                provider,
                storageIdentity,
                secretIdentity,
                hints,
                config,
                folderRange
            )) {
            ActionListener<FileList> fullListener = keepHiveSampleSchema
                ? listener.map(fullListing -> overlayHiveSampleMetadata(fullListing, extents.maxFiles(), config, path, planningReservation))
                : listener;
            attempt.run(ListingExtents.UNBOUNDED, planningMemory(), fullListener);
            return;
        }
        ExternalPlanningReservation.Run sampleRun = planningReservation != null ? planningReservation.openRun() : null;
        ActionListener<FileList> sampleListener = ActionListener.wrap(listing -> {
            if (listing.isTruncated()
                && (hivePartitionSchemaSampleable(config) == false || demand.requiresStats())
                && (hasPartitionColumns(listing) || templatePartitionSchemaFixedWithoutFullListing(path, config))
                && templatePartitionSchemaFixedWithoutFullListing(path, config, listing.partitionMetadata()) == false) {
                PartitionMetadata sampleMeta = keepHiveSampleSchema ? listing.partitionMetadata() : null;
                Releasables.close(sampleRun);
                ActionListener<FileList> fullListener = sampleMeta != null
                    ? listener.map(
                        fullListing -> withHiveSamplePartitionMetadata(fullListing, sampleMeta, config, path, planningReservation)
                    )
                    : listener;
                attempt.run(ListingExtents.UNBOUNDED, planningMemory(), fullListener);
                return;
            }
            if (sampleRun != null) {
                sampleRun.adoptIntoQuery();
            }
            listener.onResponse(listing);
        }, e -> {
            Releasables.close(sampleRun);
            listener.onFailure(e);
        });
        ActionListener.run(sampleListener, l -> attempt.run(extents, sampleRun != null ? sampleRun : planningMemory(), l));
    }

    private static PartitionMetadata detectHiveSampleMetadata(
        FileList fullListing,
        int sampleSize,
        Map<String, Object> config,
        @Nullable ExternalPlanningReservation reservation
    ) {
        try (ExternalPlanningReservation.Run validationRun = reservation != null ? reservation.openRun() : null) {
            if (validationRun != null) {
                int colCount = sampleSize > 0 ? HivePartitionDetector.extractPartitions(fullListing.path(0)).size() : 0;
                long sampleBytes = (long) sampleSize * FileList.LISTING_BYTES_PER_ENTRY;
                long detectorBytes = (long) sampleSize * colCount * 16L;
                validationRun.reserve(Math.addExact(sampleBytes, detectorBytes));
            }
            List<StorageEntry> sampleEntries = new ArrayList<>(sampleSize);
            for (int i = 0; i < sampleSize; i++) {
                sampleEntries.add(new StorageEntry(fullListing.path(i), fullListing.size(i), Instant.EPOCH));
            }
            PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
            return HivePartitionDetector.of(partitionConfig.declaredTypes()).detect(sampleEntries, ignored -> {});
        }
    }

    private static boolean hiveSampleMatchesCachedSchema(
        FileList cached,
        int sampleSize,
        Map<String, Object> config,
        @Nullable ExternalPlanningReservation reservation
    ) {
        PartitionMetadata sampleMeta = detectHiveSampleMetadata(cached, sampleSize, config, reservation);
        Map<String, DataType> cachedCols = cached.partitionMetadata() == null ? Map.of() : cached.partitionMetadata().partitionColumns();
        return sampleMeta.partitionColumns().equals(cachedCols);
    }

    private static FileList overlayHiveSampleMetadata(
        FileList fullListing,
        int sampleSize,
        Map<String, Object> config,
        String location,
        @Nullable ExternalPlanningReservation reservation
    ) {
        if (fullListing.isTruncated() || fullListing.fileCount() <= sampleSize) {
            return fullListing;
        }
        PartitionMetadata sampleMeta = detectHiveSampleMetadata(fullListing, sampleSize, config, reservation);
        return withHiveSamplePartitionMetadata(fullListing, sampleMeta, config, location, reservation);
    }

    private static FileList withHiveSamplePartitionMetadata(
        FileList fullListing,
        PartitionMetadata sampleMeta,
        Map<String, Object> config,
        String location,
        @Nullable ExternalPlanningReservation reservation
    ) {
        Map<String, DataType> fullCols = fullListing.partitionMetadata() == null
            ? Map.of()
            : fullListing.partitionMetadata().partitionColumns();
        if (sampleMeta.partitionColumns().equals(fullCols)) {
            return fullListing;
        }
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        final PartitionMetadata overlaid;
        final List<String> extraWarnings;
        if (sampleMeta.isEmpty()) {
            overlaid = null;
            extraWarnings = List.of();
        } else {
            try (ExternalPlanningReservation.Run overlayRun = reservation != null ? reservation.openRun() : null) {
                if (overlayRun != null) {
                    long overlayBytes = PartitionMetadata.estimatedValuedOverBytes(
                        sampleMeta.partitionColumns().size(),
                        fullListing.fileCount()
                    );
                    overlayRun.reserve(overlayBytes);
                }
                overlaid = sampleMeta.valuedOver(fullListing, partitionConfig);
            }
            extraWarnings = overlaid == null || overlaid.isEmpty()
                ? List.of()
                : FileSplitProvider.collectPartitionValueFitWarnings(overlaid, fullListing, partitionConfig, true, location, null);
        }
        FileList wrapped = new PartitionMetadataOverlayFileList(fullListing, overlaid, extraWarnings);
        FileList.CanonicalListingProvenance provenance = fullListing.canonicalListingProvenance();
        return provenance != null ? FileList.withCanonicalListingProvenance(wrapped, provenance) : wrapped;
    }

    /**
     * Forwarding wrapper applying sample-inferred Hive {@link PartitionMetadata} to a full listing
     * without mutating the cached entry. Retains the delegate's original partition arrays alongside
     * the overlay arrays, so {@link #planningBytes()} accounts for both.
     */
    private static final class PartitionMetadataOverlayFileList implements FileList {
        private final FileList delegate;
        @Nullable
        private final PartitionMetadata partitionMetadata;
        private final List<String> listingWarnings;
        private final long extraWarningBytes;

        private PartitionMetadataOverlayFileList(
            FileList delegate,
            @Nullable PartitionMetadata partitionMetadata,
            List<String> extraWarnings
        ) {
            this.delegate = delegate;
            this.partitionMetadata = partitionMetadata;
            if (extraWarnings.isEmpty()) {
                this.listingWarnings = delegate.listingWarnings();
                this.extraWarningBytes = 0L;
            } else {
                List<String> base = delegate.listingWarnings();
                List<String> merged = new ArrayList<>(base.size() + extraWarnings.size());
                merged.addAll(base);
                long addedBytes = 0L;
                for (String warning : extraWarnings) {
                    if (merged.contains(warning) == false) {
                        merged.add(warning);
                        addedBytes += HeapEstimates.stringBytes(warning);
                    }
                }
                this.listingWarnings = List.copyOf(merged);
                this.extraWarningBytes = addedBytes;
            }
        }

        @Override
        public int fileCount() {
            return delegate.fileCount();
        }

        @Override
        public StoragePath path(int i) {
            return delegate.path(i);
        }

        @Override
        public long size(int i) {
            return delegate.size(i);
        }

        @Override
        public long totalSizeInBytes() {
            return delegate.totalSizeInBytes();
        }

        @Override
        public long lastModifiedMillis(int i) {
            return delegate.lastModifiedMillis(i);
        }

        @Override
        @Nullable
        public String version(int i) {
            return delegate.version(i);
        }

        @Override
        @Nullable
        public String originalPattern() {
            return delegate.originalPattern();
        }

        @Override
        @Nullable
        public PartitionMetadata partitionMetadata() {
            return partitionMetadata;
        }

        @Override
        public boolean isResolved() {
            return delegate.isResolved();
        }

        @Override
        public boolean isEmpty() {
            return delegate.isEmpty();
        }

        @Override
        public long estimatedBytes() {
            return delegate.estimatedBytes();
        }

        @Override
        public boolean isTruncated() {
            return delegate.isTruncated();
        }

        @Override
        public boolean isInferenceAnchor() {
            return delegate.isInferenceAnchor();
        }

        @Override
        public long planningBytes() {
            long base = delegate.planningBytes() + extraWarningBytes;
            if (partitionMetadata == null || partitionMetadata.isEmpty()) {
                return base;
            }
            return base + partitionMetadata.planningBytes();
        }

        @Override
        @Nullable
        public FileSetFingerprint fileSetFingerprint() {
            return delegate.fileSetFingerprint();
        }

        @Override
        public List<String> listingWarnings() {
            return listingWarnings;
        }

        @Override
        public long listingWarningBytes() {
            return delegate.listingWarningBytes() + extraWarningBytes;
        }
    }

    /**
     * Whether the partition strategy can only yield Hive columns, whose sample-detected schema Phase 2 pages
     * under ({@code valuedOver} plus per-page fit and missing-key warnings) exactly like a row query.
     * {@link PartitionConfig.Strategy#AUTO} with a usable template is excluded: the full listing can collapse
     * Hive and fall back to the template, renaming the columns.
     */
    static boolean hivePartitionSchemaSampleable(Map<String, Object> config) {
        PartitionConfig pc = PartitionConfig.fromConfig(config);
        return switch (pc.strategy()) {
            case HIVE -> true;
            case AUTO -> pc.pathTemplate() == null || TemplatePartitionDetector.parseTemplateColumns(pc.pathTemplate()).isEmpty();
            case TEMPLATE, NONE -> false;
        };
    }

    private static boolean hasPartitionColumns(FileList listing) {
        PartitionMetadata meta = listing.partitionMetadata();
        return meta != null && meta.isEmpty() == false;
    }

    /**
     * Returns {@code true} when {@code path} and {@code config} guarantee a fully-declared,
     * fixed-depth {@link PartitionConfig.Strategy#TEMPLATE} partition schema without listing every
     * file in Phase 1.
     *
     * <p>All of the following must hold:
     * <ul>
     *     <li>{@link PartitionConfig#strategy()} is explicitly {@link PartitionConfig.Strategy#TEMPLATE}
     *         with at least one placeholder column.</li>
     *     <li>Every template placeholder has a unique surfaced name (after
     *         {@link ReservedPartitionNames#surface}), so repeated placeholders cannot disagree and
     *         cause eager detection to drop all columns.</li>
     *     <li>Every surfaced placeholder is declared in {@link PartitionConfig#declaredTypes()}, so
     *         no type is inferred and later pages cannot require widening.</li>
     *     <li>{@link GlobExpander#matchesFixedNonEmptyTemplate} proves from the parsed
     *         {@link StoragePath} and {@link org.elasticsearch.xpack.esql.datasources.glob.GlobMatcher}
     *         that {@code path} is a single non-folder pattern with zero {@code **} segments, every
     *         directory segment provably non-empty, enough directory depth to cover the template,
     *         and every right-aligned template literal bound to an exact matching literal segment.</li>
     * </ul>
     */
    static boolean templatePartitionSchemaFixedWithoutFullListing(String path, Map<String, Object> config) {
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        if (partitionConfig.strategy() != PartitionConfig.Strategy.TEMPLATE) {
            return false;
        }
        String template = partitionConfig.pathTemplate();
        if (template == null || template.isEmpty()) {
            return false;
        }
        List<TemplatePartitionDetector.TemplateSegment> segments = TemplatePartitionDetector.parseTemplate(template);
        if (segments.isEmpty()) {
            return false;
        }
        Map<String, DataType> declaredTypes = partitionConfig.declaredTypes();
        Set<String> seenPlaceholders = new HashSet<>();
        for (TemplatePartitionDetector.TemplateSegment segment : segments) {
            switch (segment) {
                case TemplatePartitionDetector.TemplateSegment.Literal ignored -> {
                }
                case TemplatePartitionDetector.TemplateSegment.Placeholder(String name) -> {
                    String surfaced = ReservedPartitionNames.surface(name);
                    if (seenPlaceholders.add(surfaced) == false) {
                        return false;
                    }
                    if (declaredTypes.containsKey(surfaced) == false) {
                        return false;
                    }
                }
                case TemplatePartitionDetector.TemplateSegment.Composite ignored -> {
                    return false;
                }
            }
        }
        if (seenPlaceholders.isEmpty()) {
            return false;
        }
        return GlobExpander.matchesFixedNonEmptyTemplate(path, segments);
    }

    /**
     * Post-sample defense-in-depth overload of
     * {@link #templatePartitionSchemaFixedWithoutFullListing(String, Map)} that requires non-empty
     * {@code metadata} whose {@link PartitionMetadata#partitionColumns()} matches the exact expected
     * surfaced template placeholder names and declared types.
     */
    static boolean templatePartitionSchemaFixedWithoutFullListing(
        String path,
        Map<String, Object> config,
        @Nullable PartitionMetadata metadata
    ) {
        if (templatePartitionSchemaFixedWithoutFullListing(path, config) == false) {
            return false;
        }
        if (metadata == null || metadata.isEmpty()) {
            return false;
        }
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        Map<String, DataType> declaredTypes = partitionConfig.declaredTypes();
        List<TemplatePartitionDetector.TemplateSegment> segments = TemplatePartitionDetector.parseTemplate(partitionConfig.pathTemplate());
        Map<String, DataType> expected = new HashMap<>();
        for (TemplatePartitionDetector.TemplateSegment segment : segments) {
            if (segment instanceof TemplatePartitionDetector.TemplateSegment.Placeholder(String name)) {
                String surfaced = ReservedPartitionNames.surface(name);
                expected.put(surfaced, declaredTypes.get(surfaced));
            }
        }
        return metadata.partitionColumns().equals(expected);
    }

    /**
     * How far this resolution's listing runs: how many files it returns, and how many paths partition detection
     * folds over. {@link ListingExtents#UNBOUNDED} is the whole glob for both.
     *
     * <p>Answered here for resolution. The scan answers its own extent in {@link FileSplitProvider#listingExtentsForTheDemand}.
     * Neither path decides whether the listing cache is consulted: the extent joins the key instead, so a bound
     * granted or revoked changes how far the listing runs and which address it takes, never whether it may be shared.
     *
     * <p>Three things must hold. The mode's schema must not span every file, so a prefix of the listing
     * can answer it. Either the query must not want dataset-wide statistics (which fold every file), or
     * {@code external_paged_reducers} is enabled for a registered reader (which bounds Phase 1 so Phase 2
     * can page, though Phase 2 may still list eagerly depending on distribution, partition walks, or
     * listing shape; for template-capable strategies and for Hive {@code EAGER_STATS} queries, Phase 1
     * starts {@code UNBOUNDED} when {@code partition_types} or {@code TEMPLATE} partitioning is configured
     * — unless {@link #templatePartitionSchemaFixedWithoutFullListing} holds — or drops the bound when the
     * truncated sample detects any undeclared or variable-depth partition columns; Hive-only
     * {@code FULL_LISTING} queries ({@link #hivePartitionSchemaSampleable} with {@code requiresStats()}
     * {@code false}) keep the sample bound like row queries). And the
     * dataset must not have chosen its own file order: a prefix is a prefix in provider order, and any other order
     * makes the listing something other than the whole glob's front, which would move the file {@code FIRST_FILE_WINS}
     * reads. Filters still reach the expander and narrow which keys are kept; this prefix bound still applies, so a
     * matching set larger than {@code partition_sample_size} is truncated (or stops before proving EOF on flat drains)
     * and split discovery lists the rest.
     */
    private ListingExtents listingExtentsFor(
        String path,
        ResolutionDemand demand,
        @Nullable FormatReader.SchemaResolution schemaResolution,
        Map<String, Object> config,
        @Nullable String formatName,
        boolean externalPagedReducers
    ) {
        if (forceUnboundedListing) {
            return ListingExtents.UNBOUNDED;
        }
        if (schemaAnswerableFromAPrefix(schemaResolution) == false) {
            return ListingExtents.UNBOUNDED;
        }
        // A dataset-wide aggregate folds every file, so this query needs the whole dataset listed - unless
        // external_paged_reducers is enabled and the format reader supports Phase 2 paging (both text/line
        // formats and footer-stats formats such as Parquet/ORC), in which case Phase 2 pages the full
        // listing instead of holding it from Phase 1. Hive-only FULL_LISTING queries stay sample-bounded;
        // Hive EAGER_STATS lists fully for counts/stats (skipping the throwaway sample when partition_types
        // is declared) while overlaying the sample-inferred partition schema. For template-capable strategies,
        // skip the throwaway sample when partition_types or TEMPLATE partitioning is explicitly configured
        // unless every template column is declared and the glob guarantees fixed directory depth, since
        // Phase 1 would re-list UNBOUNDED anyway once partitions are seen.
        if (demand.requiresUnboundedListing()) {
            if (canPageEagerStatsInPhase2(formatName, externalPagedReducers) == false) {
                return ListingExtents.UNBOUNDED;
            }
            PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
            if ((partitionConfig.declaredTypes().isEmpty() == false || partitionConfig.strategy() == PartitionConfig.Strategy.TEMPLATE)
                && (hivePartitionSchemaSampleable(config) == false || demand.requiresStats())
                && templatePartitionSchemaFixedWithoutFullListing(path, config) == false) {
                return ListingExtents.UNBOUNDED;
            }
        }
        if (FileOrderConfig.forListing(config).equals(FileOrderConfig.DEFAULT) == false) {
            return ListingExtents.UNBOUNDED;
        }
        if (demand.isSchemaDiscovery()
            && schemaResolution == FormatReader.SchemaResolution.FIRST_FILE_WINS
            && PartitionConfig.fromConfig(config).strategy() == PartitionConfig.Strategy.NONE) {
            return new ListingExtents(1);
        }
        int sampleSize = PartitionConfig.sampleSize(config);
        return new ListingExtents(sampleSize);
    }

    private int hiveStatsSampleSize(
        ResolutionDemand demand,
        @Nullable FormatReader.SchemaResolution schemaResolution,
        Map<String, Object> config,
        @Nullable String formatName,
        boolean externalPagedReducers
    ) {
        if (demand.requiresStats() == false
            || hivePartitionSchemaSampleable(config) == false
            || forceUnboundedListing
            || schemaAnswerableFromAPrefix(schemaResolution) == false
            || canPageEagerStatsInPhase2(formatName, externalPagedReducers) == false
            || FileOrderConfig.forListing(config).equals(FileOrderConfig.DEFAULT) == false) {
            return 0;
        }
        return PartitionConfig.sampleSize(config);
    }

    private boolean canPageEagerStatsInPhase2(@Nullable String formatName, boolean externalPagedReducers) {
        if (externalPagedReducers == false || formatName == null) {
            return false;
        }
        return dataSourceModule.formatReaderRegistry().findByName(formatName) != null;
    }

    /**
     * How much of a dataset its schema depends on, reduced to the one thing every extent decision needs: whether it
     * can be answered from the front of the listing at all. A declared mapping ({@code null} here) needs no file,
     * {@code first_file_wins} needs one, and union-by-name and strict need every file by contract.
     * <p>
     * The answer is taken here, where the mode and the mapping are both in hand, and only the extents travel on.
     * Nothing downstream re-reads the mode, so a dataset that reaches "one file" through a non-strict declared
     * overlay is indistinguishable from one that reaches it directly.
     * <p>
     * A new resolution mode is classified as spanning every file until it says otherwise, which declines the
     * bound rather than granting it — the safe direction for a mode nobody has considered here yet.
     */
    static boolean schemaAnswerableFromAPrefix(@Nullable FormatReader.SchemaResolution schemaResolution) {
        return schemaResolution == null || schemaResolution == FormatReader.SchemaResolution.FIRST_FILE_WINS;
    }

    /** The {@code partition_types} notices of a listing; one that holds no file detected nothing to check names against. */
    private void emitPartitionTypesNotices(FileList listing, Map<String, Object> config) {
        PartitionMetadata meta = listing.partitionMetadata();
        PartitionConfig.emitTypesNotices(
            config,
            listing.fileCount() == 0 ? null : meta == null ? Set.of() : meta.partitionColumns().keySet(),
            pendingListingWarnings::add
        );
    }

    /**
     * Unmatched-bind, wrong-unit, and identity-on-date notices, and those of {@code partition_types}. Recomputed
     * on every resolve (cold and cached) so they do not depend on listing-cache identity. Uses the resolver
     * sink, not {@code HeaderWarning}, because this runs on the metadata executor.
     */
    private void emitPartitionSpecNotices(
        FileList listing,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        @Nullable DatasetMapping declaredMapping
    ) {
        emitPartitionTypesNotices(listing, config);
        String unusable = PartitionSpec.unusableNotice(config);
        if (unusable != null) {
            pendingListingWarnings.add(unusable);
            return;
        }
        PartitionSpec spec = PartitionSpec.fromConfig(config);
        if (spec.isEmpty()) {
            return;
        }
        PartitionMetadata meta = listing.partitionMetadata();
        // Hive EMPTY and FileList.EMPTY both store null metadata. That is "no files", not mixed
        // layout. Unmatched-key and mixed notices fire only when files were listed.
        boolean mixed = listing.fileCount() > 0 && meta == null;
        Set<String> detected = mixed ? Set.of() : meta == null ? null : meta.partitionColumns().keySet();
        spec.emitListingNotices(
            detected,
            hints,
            declaredColumnTypes(declaredMapping),
            PartitionSpec.pathToLogical(declaredMapping),
            pendingListingWarnings::add
        );
        if (mixed) {
            pendingListingWarnings.add(
                "["
                    + PartitionSpec.CONFIG_PARTITION_SPEC
                    + "] listing did not detect partition keys; the layout is mixed and binds are ignored"
            );
        }
    }

    @Nullable
    private static Map<String, DataType> declaredColumnTypes(@Nullable DatasetMapping mapping) {
        if (mapping == null) {
            return null;
        }
        List<DatasetField> attrs = DeclaredSchemaResolver.declaredAttributes(mapping);
        if (attrs.isEmpty()) {
            return null;
        }
        Map<String, DataType> types = new LinkedHashMap<>(attrs.size());
        for (DatasetField attr : attrs) {
            types.put(attr.name(), attr.dataType());
        }
        return types;
    }

    /**
     * A failed resolve delivers no notices, and "matched no files" over a prefix that visibly holds objects is the
     * least actionable error this path produces; the exclusion notice is what makes it actionable, so it goes into
     * the message, along with the path's configure-time notices (see {@link #currentPathConfigWarnings}).
     */
    private IllegalArgumentException noFilesMatched(String path, FileList listing, Map<String, Object> config) {
        // The path is intentionally omitted from the message. A folder resource carries the stamped format filter, and its
        // user never wrote a glob, so it is told what the folder holds, not what a pattern matched.
        boolean folder = config != null && config.containsKey(ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY);
        StringBuilder message = new StringBuilder(
            folder ? "No files of the dataset format were found in the folder" : "Glob pattern matched no files"
        );
        for (String notice : listing.listingWarnings()) {
            message.append(". ").append(notice);
        }
        for (String notice : currentPathConfigWarnings) {
            message.append(". ").append(notice);
        }
        return new IllegalArgumentException(message.toString());
    }

    private void expandAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        StoragePath storagePath,
        ListingExtents extents,
        PlanningMemory memory,
        @Nullable FolderRangePredicate folderRange,
        ActionListener<FileList> listener
    ) {
        // Fan-out drains run on metadataReadExecutor (esql_external_io wrapped with the query cancellation
        // scope), so retry backoff inside each drain aborts promptly on cancel and thread context is preserved.
        listingService.expandAsync(
            path,
            provider,
            hints,
            config,
            storagePath,
            extents,
            memory,
            listingCancellation(),
            listingConcurrency(),
            metadataReadExecutor,
            listener,
            folderRange
        );
    }

    private int listingConcurrency() {
        int permits = ExternalSourceSettings.blobStoreConcurrency(settings);
        return permits > 0
            ? Math.min(FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY, permits)
            : FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY;
    }

    /**
     * The compacted listing for a cacheable provider, from the shared cache or computed into it. Delegates so the
     * cache-key build and the compute that fills it stay paired in {@link DatasetListingService#cachedListingAsync}; every
     * cacheable resolution rail routes through here. See {@link ListingCacheKey}.
     */
    private void cachedListingAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        ListingExtents extents,
        PlanningMemory memory,
        @Nullable FolderRangePredicate folderRange,
        ActionListener<FileList> listener
    ) {
        listingService.cachedListingAsync(
            path,
            storagePath,
            provider,
            storageIdentity,
            secretIdentity,
            hints,
            config,
            memory,
            listingCancellation(),
            listingConcurrency(),
            metadataReadExecutor,
            usedListings::add,
            extents,
            listener,
            folderRange,
            leaderFailureAsCancellation
        );
    }

    /**
     * Returns {@code true} when the schema cache can be consulted for the given provider.
     * Providers that do not support stable metadata (e.g. HTTP) are excluded because
     * mtime-based cache invalidation is not reliable for them.
     */
    private boolean isCacheable(StorageProvider provider) {
        return listingService.isCacheable(provider);
    }

    /**
     * The single file's {@link FileMetadata} ({@code {length, mtime}}), shared by both single-file rails (inferred
     * {@link #resolveSingleFileSource} and strict {@link #resolveStrictSingleFile}). The mtime is the version token
     * that rebuilds the {@link SchemaCacheKey}; length + mtime rebuild the singleton {@code StorageEntry}.
     * <p>
     * Served from the file-metadata cache within its window — which it shares with the listing — and from
     * storage otherwise. A provider that is not cacheable asks the store on every resolve.
     */
    private FileMetadata fileMetadataOf(StoragePath storagePath, StorageProvider provider, String storageIdentity) throws Exception {
        if (isCacheable(provider)) {
            FileMetadataCacheKey metaKey = new FileMetadataCacheKey(storagePath.toString(), storageIdentity);
            usedFileMetadata.add(metaKey);
            return cacheService.getOrComputeFileMetadata(metaKey, k -> readFileMetadata(storagePath, provider));
        }
        return readFileMetadata(storagePath, provider);
    }

    /**
     * Asks storage for the object's length and modification time, through {@link StorageProvider#objectMetadata}:
     * a HEAD or stat that reads nothing of the object. The modification time is never null here:
     * {@link StorageEntry} substitutes EPOCH, which keeps a key derived from it stable.
     */
    private static FileMetadata readFileMetadata(StoragePath storagePath, StorageProvider provider) throws Exception {
        StorageEntry probed = provider.objectMetadata(storagePath);
        return new FileMetadata(probed.length(), probed.lastModified().toEpochMilli(), probed.version());
    }

    /**
     * The provider for this path, paired with what that provider says identifies the objects it reads.
     * <p>
     * Captured here because this is the only point that has it. The provider itself is a pooled lease the
     * asynchronous continuations deliberately do not capture, and re-deriving the identity per file would take a
     * fresh lease and decrypt the credentials again — so the string is what travels, and it is passed rather than
     * stashed: one query can resolve several external relations, and a shared field would carry one relation's
     * identity into another's keys.
     */
    private Configured<StorageProvider> resolveProvider(StoragePath storagePath, Map<String, Object> config) {
        StorageProviderRegistry registry = dataSourceModule.storageProviderRegistry();
        Configured<StorageProvider> resolved;
        if (config != null && config.isEmpty() == false) {
            resolved = registry.createProviderTrackingConsumedKeys(storagePath.scheme(), settings, storageConfig(config));
        } else {
            resolved = Configured.empty(registry.provider(storagePath));
        }
        FileSplitProvider.WarmingGate gate = BudgetedStorageProvider.currentGate();
        if (gate == null) {
            return resolved;
        }
        return new Configured<>(
            BudgetedStorageProvider.wrap(resolved.value(), gate),
            resolved.consumedKeys(),
            resolved.identity(),
            resolved.secretIdentity()
        );
    }

    /**
     * Registry format name for the absent-column policy, or null when the object name does not resolve.
     * Does not substitute a raw extension: the registry name is what the absent-column policy is keyed on,
     * and a raw extension is not a registered format.
     */
    @Nullable
    private String registeredFormatName(StoragePath path, @Nullable Map<String, Object> config) {
        String name = path.objectName();
        FormatReaderRegistry registry = dataSourceModule.formatReaderRegistry();
        if (name.isEmpty() || registry == null) {
            return null;
        }
        try {
            return FormatNameResolver.resolveFormatNameForIdentity(config, name, registry);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Returns {@code safeMetadata} without the coordinator-cache stripe bookkeeping ({@code _stats.stripe.<k>},
     * {@code _stats.stripe_last_index}, {@code _stats.stripe_grid}) — those feed the cache-side 0..K fold and are
     * never read from the plan, but would otherwise ride the plan wire per fragment. Returns the input unchanged
     * when it carries no stripe keys (no copy on the common already-folded warm-serve path).
     */
    private static Map<String, Object> stripStripeBookkeeping(Map<String, Object> safeMetadata) {
        return withoutKeys(safeMetadata, ExternalStats::isStripeBookkeeping);
    }

    /**
     * Returns {@code map} without the entries whose key matches {@code drop}, or the input unchanged when nothing
     * matches (no allocation on the common no-match path). Shared by the source-metadata filters that must not mutate a
     * possibly-shared cache map ({@link #stripStripeBookkeeping}, {@link #rowCountOnlyStats}).
     */
    private static Map<String, Object> withoutKeys(Map<String, Object> map, Predicate<String> drop) {
        if (map == null || map.isEmpty()) {
            return map;
        }
        boolean anyMatch = false;
        for (String k : map.keySet()) {
            if (drop.test(k)) {
                anyMatch = true;
                break;
            }
        }
        if (anyMatch == false) {
            return map;
        }
        Map<String, Object> filtered = new HashMap<>(map.size());
        for (Map.Entry<String, Object> e : map.entrySet()) {
            if (drop.test(e.getKey()) == false) {
                filtered.put(e.getKey(), e.getValue());
            }
        }
        return filtered;
    }

    /**
     * Stamps an inferred entry with the read configuration of the read that produced it. Without this an inferred entry carries no
     * configuration at all, the serve gate's "entry has no read configuration" pass-through fires on every lookup, and the identity is
     * inert on exactly the rail the reported defect lives on. The declaration is {@code NONE} by construction here:
     * these are the inferred rails, and a declared read reaches its own seed elsewhere.
     */
    private static SchemaCacheEntry stampInferredReadConfig(SchemaCacheEntry entry) {
        // File-typed (columnar) formats do not participate in this identity because they harvest no scan-derived
        // statistics at all: their row counts come from footer metadata (row-group and stripe counts), which the
        // declaration cannot change, and nothing on those rails publishes through the capture sink. There is no
        // declaration-dependent measurement to stamp. Stamping them anyway would make the serve gate strip a row
        // count that is genuinely read-configuration-independent, taking COUNT(*) cold for every mapped columnar
        // dataset. Their per-column statistics are already guarded by the declared-overlay poison.
        //
        // Note this does NOT rest on columnar rows never dropping — since ColumnarRowDropHelper they do drop under
        // skip_row with declared types. It rests on the harvest, which is footer-derived either way.
        if (FILE_TYPED_FORMATS.contains(entry.sourceType())) {
            return entry;
        }
        String readConfig = ReadConfigFingerprint.of(entry.schema(), DeclaredReadSpec.NONE);
        if (ReadConfigFingerprint.UNKNOWN.equals(readConfig)) {
            return entry;
        }
        Map<String, Object> stamped = new HashMap<>(entry.safeMetadata());
        stamped.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        return entry.withSafeMetadata(stamped);
    }

    private static ExternalSourceMetadata buildMetadataFromCache(
        SchemaCacheEntry entry,
        List<DatasetField> schema,
        Map<String, Object> queryConfig
    ) {
        return buildMetadataFromCache(entry, schema, queryConfig, null);
    }

    private static ExternalSourceMetadata buildMetadataFromCache(
        SchemaCacheEntry entry,
        List<DatasetField> schema,
        Map<String, Object> queryConfig,
        @Nullable SourceStatistics harvestedStatistics
    ) {
        return buildMetadataFromCache(entry, schema, queryConfig, null, harvestedStatistics);
    }

    /**
     * The served metadata, composed from the two kinds of fact rather than read off one record.
     * <p>
     * {@code entry} describes the FILE: its columns, its connector config, its own read stamp and the facts the
     * reader embedded at mint. {@code readStatistics} is what one READ measured, fetched from the statistics
     * store at an address the caller has already decided is the right one. The measurements are layered OVER
     * the file facts, so a measurement wins over a mint-time placeholder for the same key, and a schema record
     * no longer has to carry another read's numbers in order to be servable.
     */
    static ExternalSourceMetadata buildMetadataFromCache(
        SchemaCacheEntry entry,
        List<DatasetField> schema,
        Map<String, Object> queryConfig,
        @Nullable Map<String, Object> readStatistics,
        @Nullable SourceStatistics harvestedStatistics
    ) {
        // Merge cached connector config (e.g. Flight endpoint/target) with query-level params.
        // Query-level params take precedence, matching the merge in wrapAsExternalSourceMetadata.
        Map<String, Object> cachedConnectorConfig = entry.connectorConfig();
        Map<String, Object> mergedConfig;
        if (cachedConnectorConfig != null && cachedConnectorConfig.isEmpty() == false) {
            mergedConfig = new HashMap<>(cachedConnectorConfig);
            if (queryConfig != null) {
                mergedConfig.putAll(queryConfig);
            }
        } else {
            mergedConfig = queryConfig != null ? queryConfig : Map.of();
        }

        // Warm stats arrive on the readStatistics argument, fetched from the statistics store under the read
        // being served and reconciled there from the data-node capture
        // (DriverCompletionInfo → ExternalSourceCacheService.reconcileSourceStats). The optimizer
        // reads the whole-file _stats.* keys (row count, per-column min/max/null/value-count, mtime,
        // fingerprint) straight off this map when this read's own measurements are on it. It ALSO carries the
        // coordinator-cache stripe bookkeeping (_stats.stripe.<k> committed stripes, _stats.stripe_last_index,
        // _stats.stripe_grid), which only ExternalSourceCacheService's 0..K fold reads — it has no plan-side
        // consumer, yet this map rides ExternalRelation.writeTo onto the wire in every fragment of every query.
        // Strip it here so the plan carries only what the optimizer actually reads.
        // Two layers: the file's own facts, then this read's measurements over them. Identity rather than a
        // copy when there is nothing to overlay, which is what keeps sharesCachedSourceMetadata() meaningful -
        // the wire-accounting path skips charging a map it knows is shared with the cache.
        final Map<String, Object> composed;
        if (readStatistics == null || readStatistics.isEmpty()) {
            composed = entry.safeMetadata();
        } else {
            composed = new HashMap<>(entry.safeMetadata());
            composed.putAll(readStatistics);
        }
        final Map<String, Object> finalMetadata = stripStripeBookkeeping(composed);

        return new CacheBackedMetadata() {
            @Override
            public boolean sharesCachedSourceMetadata() {
                return finalMetadata == entry.safeMetadata();
            }

            @Override
            public SchemaCacheEntry cachedEntry() {
                return entry;
            }

            @Override
            public String location() {
                return entry.location();
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return entry.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return finalMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return mergedConfig;
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return Optional.ofNullable(harvestedStatistics);
            }

            @Override
            public List<WidenedColumn> widenedColumns() {
                return entry.widenedColumns();
            }
        };
    }

    /**
     * The dataset-level aggregate key for one multi-file resolve, or {@code null} when the read configuration does not
     * qualify: single file, no file-set fingerprint, a non-cacheable provider (handled by callers), or — the
     * format gate — a format that folds an absent column stat as implicit nulls (Parquet/ORC). The
     * aggregate is ROW-COUNT-ONLY, and under the footer implicit-nulls contract an absent per-column
     * stat reads as "all null", so serving the aggregate to a footer-format {@code COUNT(col)} would
     * fold {@code rowCount - rowCount = 0} — a wrong answer. Text formats safe-miss absent columns
     * instead, so only they may carry the aggregate; a {@code null} key disables put, serve, and
     * promise registration together. (Precedent: {@code strictSingleFileMetadata} refuses
     * {@code FILE_TYPED_FORMATS} on its warm rail for the same reason family.)
     * <p>
     * Keyed on the listing's file-set fingerprint (see {@link DatasetAggregateKey}), so it
     * needs no invalidation: any add/remove/mtime/size change in the set derives a different key. Listing
     * order and compression/alias suffixes ({@code a.csv}+{@code b.csv.gz}) cannot mint two identities for
     * one file set, because the reader lane is derived from {@code listing.path(0)} through
     * {@link CompressionDelegatingFormatReader#withConfigTrackingConsumedKeys}, which forwards the inner
     * reader's identity verbatim — so a compressed and an uncompressed member of one set fold identically.
     * Parquet aliases ({@code *.{parquet,parq}}) still refuse under either listing
     * order. The logical source type may only diverge from it via
     * config keys that are already part of the key's config fingerprint, with one benign exception: the
     * {@code reader} override is absent from the fingerprint but can only select footer-format
     * (Parquet-family) readers, which the format gate above refuses — so no dataset key is ever minted
     * for a reader-overridden resolve. Package-private for testing.
     */
    @Nullable
    DatasetAggregateKey datasetAggregateKey(FileList listing, String storageIdentity, String secretIdentity, Map<String, Object> config) {
        if (listing == null || listing.fileSetFingerprint() == null || listing.fileCount() < 2) {
            return null;
        }
        String format = datasetAggregateFormat(listing, config);
        if (format == null) {
            return null;
        }
        return DatasetAggregateKey.of(
            listing.originalPattern(),
            listing.fileSetFingerprint(),
            datasetIdentity(listing.path(0).objectName(), storageIdentity, secretIdentity, storageConfig(config))
        );
    }

    /**
     * The listing's format name when a row-count-only dataset aggregate is safe to serve, or
     * {@code null} to refuse. Text formats treat an ABSENT per-column stat as "not harvested"
     * (safe-miss to a re-scan) rather than "all null"; footer formats (Parquet/ORC) fold absent as
     * implicit nulls, so serving the aggregate to {@code COUNT(col)} would fold
     * {@code rowCount - rowCount = 0}. The format is resolved exactly the way the READ path resolves
     * it ({@link FormatNameResolver#datasetFormat}: config {@code format}/{@code reader} override
     * first, then the unique format implied by the resource pattern), so this gate can never disagree
     * with the reader that actually scans — a footer file under a {@code .ndjson} name with
     * {@code format=parquet} is gated as parquet, and compressed text ({@code .ndjson.gz}) resolves to
     * {@code ndjson} and qualifies. The {@code formatName() -> findByName} round-trip in
     * {@link #foldsAbsentColumnAsImplicitNull} deliberately unwraps
     * {@code CompressionDelegatingFormatReader} to the inner reader, whose
     * {@code aggregatePushdownSupport} is the authoritative one (the wrapper does not forward it).
     * Any resolution failure refuses rather than throws: the registry rejects an unregistered
     * extension with an {@link IllegalArgumentException}, and the aggregate is an optimization that
     * must never turn a resolvable read into a throw — hence the broad catch. The catch is
     * deliberately broad and must stay so: it is the refusal that matters here, not the exception
     * type, and narrowing it to the type the registry happens to throw today would re-couple this
     * gate to that choice.
     */
    @Nullable
    private String datasetAggregateFormat(FileList listing, Map<String, Object> config) {
        try {
            String formatName = FormatNameResolver.datasetFormat(
                config,
                listing.originalPattern(),
                dataSourceModule.formatReaderRegistry()
            );
            // Refuse when the format folds an absent column as implicit nulls (Parquet/ORC): serving
            // the row-count-only aggregate to COUNT(col) would fold rowCount - rowCount = 0. Admit
            // only a known text format that safe-misses an unharvested column. Delegate so this gate
            // cannot drift from foldsAbsentColumnAsImplicitNull.
            if (foldsAbsentColumnAsImplicitNull(formatName)) {
                return null;
            }
            return formatName;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * One multi-file resolve's dataset-aggregate prefetch: the key (or {@code null} when the resolve does
     * not qualify — including the non-cacheable case, gated here so it lives in one place) and the
     * memoized aggregate if present. Read BEFORE the per-file gather; see {@link #applyDatasetAggregate}
     * for why post-gather reads self-defeat under cache pressure. Package-private for testing.
     */
    record DatasetAggregatePrefetch(@Nullable DatasetAggregateKey key, @Nullable Map<String, Object> prefetched) {}

    private DatasetAggregatePrefetch prefetchDatasetAggregate(
        FileList listing,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        boolean cacheable
    ) {
        DatasetAggregateKey key = cacheable ? datasetAggregateKey(listing, storageIdentity, secretIdentity, config) : null;
        return new DatasetAggregatePrefetch(key, key != null ? cacheService.getDatasetAggregate(key) : null);
    }

    /**
     * Resolves the effective multi-file aggregate: the per-file merge when it succeeded, else the
     * memoized dataset-level aggregate. Centralizes the dataset-aggregate lifecycle both multi-file
     * rails share:
     * <ul>
     *   <li><b>Per-file merge succeeded</b> — write-through on the FIRST such merge for this file set
     *   (i.e. the prefetch missed): memoize its row count under the dataset key so the NEXT warm query
     *   survives per-file entry loss (LRU pressure) without re-merging. A later warm resolve whose
     *   prefetch already hit skips the re-put (the entry is already there, and reading it does not
     *   extend its expiry).</li>
     *   <li><b>Per-file merge failed, prefetch hit</b> — serve the memoized aggregate. The prefetch was
     *   read BEFORE the per-file gather on purpose (a read promotes it in the LRU; it does not extend
     *   its expiry): under cache pressure the
     *   gather's own {@code putSchema} calls can evict the dataset entry, so reading it after the gather
     *   would lose exactly the entry this fallback exists to serve. The served map is row-count-only
     *   ({@code _stats.row_count}), so only COUNT(*) warms from it — MIN/MAX keep re-scanning until the
     *   per-file rail can serve them (see {@code ExternalSourceCacheService#getDatasetAggregate}).</li>
     *   <li><b>Both missed (the cold query)</b> — register a pending-descriptor promise so the scan's
     *   reconcile materializes the aggregate the moment every file folds to whole-file completeness;
     *   the FIRST warm query is then already protected.</li>
     * </ul>
     * The descriptor's expected fingerprint is taken from the reference file's reader-stamped metadata
     * (the exact value data-node contributions will carry), falling back to the coordinator-side
     * canonical config only when the probe did not stamp one. Package-private for testing.
     */
    @Nullable
    Map<String, Object> applyDatasetAggregate(
        @Nullable Map<String, String> pathToReadConfig,
        DatasetAggregatePrefetch prefetch,
        @Nullable Map<String, Object> aggregatedStats,
        FileList listing,
        SourceMetadata referenceMeta,
        Map<String, Object> config
    ) {
        DatasetAggregateKey datasetKey = prefetch.key();
        if (datasetKey == null) {
            return aggregatedStats;
        }
        if (aggregatedStats != null) {
            // Write-through only on the FIRST successful merge for this file set — i.e. when the prefetch
            // missed. Once the aggregate is memoized under the fingerprint key (a set-identity key: same
            // files => same key => same count), repeat warm resolves needn't re-scan paths or re-put.
            //
            // The figures folded here are cached per-file statistics, which carry no window of their own, so
            // this put bounds how long the aggregate stands, not how old the measurements inside it are.
            if (prefetch.prefetched() == null) {
                Object rowCount = aggregatedStats.get(SourceStatisticsSerializer.STATS_ROW_COUNT);
                // Duplicate-path guard on the write-through: a comma-separated list can name the same file
                // twice, and the reconciliation rail's per-file merge folds a per-path MAP (deduplicated)
                // while the scan reads the listing MULTISET — memoizing that merge under the fingerprint would
                // persist an undercount beyond eviction. NOTE: the per-file rail SERVING that dedup merge
                // immediately is a pre-existing main bug tracked separately (GA issue); this guard only
                // keeps the dataset aggregate from memoizing it.
                if (rowCount instanceof Number n && listingPathsAreDistinct(listing)) {
                    cacheService.putDatasetAggregate(datasetKey, n.longValue());
                }
            }
            return aggregatedStats;
        }
        cacheService.recordStatsAggregateIncomplete();
        if (prefetch.prefetched() != null) {
            // Needed (per-file merge incomplete) AND present: the fallback actually served.
            cacheService.recordDatasetAggregateHit();
            return prefetch.prefetched();
        }
        // Needed AND absent: the fallback was wanted but missing. Counted symmetrically with the hit above
        // (both only on the needed path — healthy warm resolves never reach here), so hits/(hits+misses)
        // is a real fallback hit rate.
        cacheService.recordDatasetAggregateMiss();
        Map<String, Long> pathToMtime = new HashMap<>(listing.fileCount());
        Map<String, String> pathToVersion = new HashMap<>();
        for (int i = 0; i < listing.fileCount(); i++) {
            pathToMtime.put(listing.path(i).toString(), listing.lastModifiedMillis(i));
            if (listing.version(i) != null) {
                pathToVersion.put(listing.path(i).toString(), listing.version(i));
            }
        }
        Map<String, Object> referenceMetadata = referenceMeta.sourceMetadata();
        Object stamped = referenceMetadata != null ? referenceMetadata.get(ExternalStats.CONFIG_FINGERPRINT_KEY) : null;
        String fingerprint = stamped instanceof String s ? s : formatConfigIdentity(listing.path(0).objectName(), storageConfig(config));
        // A cut-short gather records read configs only for the files it reached; an unrecorded path falls
        // back to the config-level check. Registering anyway is deliberate - a refused budget leaves this
        // dataset no other warm path.
        cacheService.registerPendingDatasetAggregate(
            datasetKey,
            pathToMtime,
            listing.fileCount(),
            fingerprint,
            pathToReadConfig,
            pathToVersion,
            referenceMeta.sourceType(),
            listing.originalPattern()
        );
        return null;
    }

    /**
     * True when no path appears twice in the listing (comma-lists may repeat a file; globs cannot). O(N),
     * resolve-time only. Same duplicate-path guard as the promise rail's {@code size != expectedFileCount}
     * check in {@code ExternalSourceCacheService#registerPendingDatasetAggregate}, encoded here as a set on
     * the write-through path so the common warm-non-evicted resolve pays the O(N) scan only when it writes,
     * not on every key-mint.
     */
    private static boolean listingPathsAreDistinct(FileList listing) {
        Set<String> unique = new HashSet<>(listing.fileCount());
        for (int i = 0; i < listing.fileCount(); i++) {
            if (unique.add(listing.path(i).toString()) == false) {
                return false;
            }
        }
        return true;
    }

    private void resolveMultiFileWithReconciliation(
        DatasetDiscovery discovery,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        FormatReader.SchemaResolution schemaResolution,
        boolean cacheable,
        @Nullable String datasetFormat,
        SchemaInterner schemaInterner,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        // These modes reconcile every file by contract, so a complete schema listing is the dataset and the
        // scan reads the same set. An inference-anchor listing is one leftover file after every folder was
        // pruned, not the glob: the declared columns are that file's, not the union across G, and strict's
        // cross-file check is vacuous. Stats are marked partial below and Phase 2 must not treat it as the
        // scan set.
        FileList fileList = discovery.scanFileSet();
        long startNanos = System.nanoTime();
        // Absent-column policy is fixed before files complete out of order. A file dataset passes
        // datasetFormat, the same name FIRST_FILE_WINS stamps onto the anchor. Otherwise the first
        // path's registered format name, not a raw extension: a last-dot fallback
        // would turn csv.gz into "gz", miss the text reader, and fold text as a footer format.
        // An unresolved name keeps the footer default. FIRST_FILE_WINS still reads the anchor
        // sourceType(); for a registered object those two names are the same format.
        String formatForStats = datasetFormat != null ? datasetFormat : registeredFormatName(fileList.path(0), config);
        boolean implicitNulls = foldsAbsentColumnAsImplicitNull(formatForStats);
        RunningFileStatsFold fold = RunningFileStatsFold.reconciliation(implicitNulls);
        DatasetAggregatePrefetch datasetPrefetch = prefetchDatasetAggregate(fileList, storageIdentity, secretIdentity, config, cacheable);
        // Each file's schema list is charged on this run, as if private, until gatherPerFile's completion
        // drops it; on a schema-cache hit the list is the cache entry's shared list, which the cache keeps
        // reachable after that. The completion runs after this listener returns, so overlay and the next
        // path's listing still run under the charge. queryHeld keeps the listing credit and the
        // unique-schema overflow until query close. Stats gathers, first-file-wins, and declared strict do
        // not open a run.
        ExternalPlanningReservation.Run privateLists = planningReservation == null ? null : planningReservation.openRun();
        ActionListener<Map<StoragePath, SourceMetadata>> metadataListener = new ActionListener<>() {
            @Override
            public void onResponse(Map<StoragePath, SourceMetadata> allMetadata) {
                ExternalSourceResolution.ResolvedSource resolved = null;
                Exception failure = null;
                try {
                    long durationMs = (System.nanoTime() - startNanos) / 1_000_000;
                    LOGGER.debug("Schema reconciliation [{}]: scanned {} files in {}ms", schemaResolution, allMetadata.size(), durationMs);

                    StoragePath firstFile = fileList.path(0);
                    SchemaReconciliation.Result result;
                    if (schemaResolution == FormatReader.SchemaResolution.STRICT) {
                        result = SchemaReconciliation.reconcileStrict(firstFile, allMetadata, schemaInterner);
                    } else {
                        result = SchemaReconciliation.reconcileUnionByName(
                            allMetadata,
                            pendingSchemaWarnings::add,
                            schemaInterner,
                            schemaMaxFields(config)
                        );
                    }

                    // Shadow physical columns that collide with Hive partition keys: the partition (path-derived)
                    // value wins (Spark/DuckDB semantics), so the unified schema and every per-file mapping's
                    // output must drop the physical column. The file (physical) schema is preserved so positional
                    // readers (CSV) still parse the column; enrichSchemaWithPartitionColumns re-adds the partition
                    // column to the coordinator-facing schema below. Keeping the mapping width data-only keeps it
                    // in agreement with the data-only unified schema at ColumnMapping#pruneToPerFileQuery and with
                    // queryDataSchema at the data-node SchemaAdaptingIterator guard.
                    //
                    // Ordering matters: shadowPartitionCollisions emits the single shadow warning and prunes the
                    // collision here, so the enrichSchemaWithPartitionColumns call below sees a data-only schema and
                    // does not warn again (the no-double-warning invariant, asserted at that call). Do not reorder.
                    PartitionMetadata partitionMetadata = fileList.partitionMetadata();
                    Set<String> partitionNames = partitionMetadata != null ? partitionMetadata.partitionColumns().keySet() : Set.of();
                    result = shadowPartitionCollisions(result, partitionNames, pendingSchemaWarnings::add, schemaInterner);

                    List<DatasetField> unifiedSchema = result.unifiedSchema().attributes();
                    SourceMetadata firstMeta = allMetadata.get(firstFile);
                    // Pins are known only once every schema is in. The running fold already dropped each file's
                    // column map. Poison is sticky, and a SKIP_ROW pin drops the file's row count.
                    Map<StoragePath, Set<String>> perFilePinnedColumns = new HashMap<>();
                    for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : result.perFileInfo().entrySet()) {
                        Set<String> pinnedColumns = pinnedColumnsOf(e.getValue());
                        if (pinnedColumns.isEmpty() == false) {
                            perFilePinnedColumns.put(e.getKey(), pinnedColumns);
                        }
                    }
                    // Under SKIP_ROW a narrow-read parse failure on a pinned column drops the whole row, so a pinned
                    // file's cached row count is untrustworthy too; NULL_FIELD keeps the row (only the cell nulls) and
                    // FAIL_FAST aborts the read cold before it can cache, so both keep the row count.
                    boolean dropPinnedRowCount = resolvesToSkipRow(formatForStats, config);
                    Map<String, Object> aggregatedStats = RunningFileStatsFold.applyPinnedColumns(
                        fold.finish(),
                        perFilePinnedColumns,
                        dropPinnedRowCount
                    );
                    Map<String, String> pathToReadConfig = new HashMap<>(allMetadata.size());
                    for (Map.Entry<StoragePath, SourceMetadata> e : allMetadata.entrySet()) {
                        Map<String, Object> meta = e.getValue().sourceMetadata();
                        Object shape = meta == null ? null : meta.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
                        if (shape instanceof String str) {
                            pathToReadConfig.put(e.getKey().toString(), str);
                        }
                    }
                    aggregatedStats = applyDatasetAggregate(
                        pathToReadConfig,
                        datasetPrefetch,
                        aggregatedStats,
                        fileList,
                        firstMeta,
                        config
                    );
                    ExternalSourceMetadata extMetadata = withSourceType(
                        buildUnifiedMetadata(firstMeta, unifiedSchema, config, aggregatedStats),
                        datasetFormat
                    );
                    Set<String> unionMultivalued = new LinkedHashSet<>();
                    for (SourceMetadata meta : allMetadata.values()) {
                        unionMultivalued.addAll(SourceStatisticsSerializer.multivaluedColumnNames(meta.sourceMetadata()));
                    }
                    if (unionMultivalued.isEmpty() == false) {
                        extMetadata = replaceSourceMetadata(
                            extMetadata,
                            SourceStatisticsSerializer.stampMultivaluedColumns(extMetadata.sourceMetadata(), unionMultivalued)
                        );
                    }

                    // Mirror the FFW invariants: file count enables canSkipSplitDiscovery. Partial-stats
                    // marking is gated on fileCount > 1 (a genuine single-file glob has no other file missing
                    // stats) OR on isInferenceAnchor: that listing is one leftover file, not the dataset, so
                    // its footer must not fold as complete COUNT/MIN/MAX.
                    extMetadata = enrichWithFileCount(extMetadata, fileList.fileCount());
                    if (fileList.isInferenceAnchor() || (aggregatedStats == null && fileList.fileCount() > 1)) {
                        extMetadata = markStatsAsPartial(extMetadata);
                    }

                    if (partitionMetadata != null && partitionMetadata.isEmpty() == false) {
                        // ReservedPartitionNames.surface renames a layout key that collides with the
                        // dedicated metadata namespace, so a partition column can never carry a bindable
                        // metadata name into the schema the analyzer later binds against.
                        assert partitionNames.stream().noneMatch(ReservedPartitionNames::isReserved)
                            : "a partition key still carries a reserved metadata name after ReservedPartitionNames.surface";
                        // No-double-warning invariant: shadowPartitionCollisions above already pruned any physical
                        // column that collides with a partition key (and emitted the one shadow warning), so the
                        // post-shadow schema must be collision-free before enrich runs its own shadow detection.
                        final ExternalSourceMetadata metaForAssert = extMetadata;
                        assert metaForAssert.schema().stream().noneMatch(a -> partitionNames.contains(a.name()))
                            : "shadowPartitionCollisions must run before enrichSchemaWithPartitionColumns: a physical "
                                + "column still collides with a partition key, which would warn twice";
                        extMetadata = enrichSchemaWithPartitionColumns(extMetadata, partitionMetadata, pendingSchemaWarnings::add);
                    }

                    // _file.* columns are request-driven; they are not auto-attached to the schema.

                    Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = result.perFileInfo();
                    resolved = new ExternalSourceResolution.ResolvedSource(extMetadata, fileList, schemaMap);
                } catch (Exception e) {
                    failure = e;
                }
                // The schema lists are still on the gather frame that called us. That frame closes the run
                // after we return, once overlay and the next path's listing have finished.
                if (failure != null) {
                    listener.onFailure(failure);
                } else {
                    listener.onResponse(resolved);
                }
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
        readAllFileMetadata(
            fileList,
            storageIdentity,
            secretIdentity,
            config,
            cacheable,
            fold,
            schemaInterner,
            privateLists,
            metadataListener
        );
    }

    /**
     * The most columns a dataset's schema may have: its {@code schema_max_fields} key when set, otherwise the
     * {@code esql.external.schema_max_fields} node setting. Held to the declared mapping and to the merged
     * {@code union_by_name} schema, as the format readers hold each file's own schema to it.
     */
    private int schemaMaxFields(Map<String, Object> config) {
        return ExternalSourceSettings.parseDatasetSchemaMaxFields(
            config == null ? null : config.get("schema_max_fields"),
            "schema_max_fields",
            ExternalSourceSettings.SCHEMA_MAX_FIELDS.get(settings)
        );
    }

    /**
     * Estimated heap one file's metadata keeps reachable in {@link #gatherPerFile}'s results array until the gather
     * completes. Not a measured deep size. Counts the shell and location, the schema list when {@code chargeSchema}
     * (the reconcile path charges it on its own run) as if private even when it is a schema cache entry's shared
     * list, the config map's entries, harvested
     * {@link SourceStatistics} (never shared from the schema cache), and the source-metadata map unless it is the
     * schema cache entry's own map.
     *
     * <p>A multi-file gather stores {@link RunningFileStatsFold#slim} records: they carry no statistics, and their
     * source-metadata and config maps are per-file copies, so both maps are always charged (the config map by shape
     * only, see below). The statistics term and the cache-entry map skip only apply to a single-file gather, which
     * stores the resolved metadata as is.
     */
    static long gatheredFileBytes(SourceMetadata meta, boolean chargeSchema) {
        // object header + field references
        long bytes = 64L + HeapEstimates.stringBytes(meta.location());
        if (chargeSchema && meta.schema() != null) {
            bytes += SchemaInterner.privateListBytes(meta.schema());
        }
        Optional<SourceStatistics> statistics = meta.statistics();
        if (statistics != null && statistics.isPresent()) {
            bytes += HeapEstimates.statisticsBytes(statistics.get());
        }
        if ((meta instanceof CacheBackedMetadata cached && cached.sharesCachedSourceMetadata()) == false) {
            bytes += HeapEstimates.mapBytes(meta.sourceMetadata());
        }
        // Slim records Map.copyOf the config, and cache-backed metadata may merge connector config into a fresh map,
        // so each file owns its entries. Both copies are shallow: the setting strings (endpoint, region, ...) are the
        // query's own, shared by every file, so only the entries are charged. A config shared across files is
        // over-counted by its shape, which errs on the safe side.
        bytes += HeapEstimates.mapShapeBytes(meta.config());
        return bytes;
    }

    /**
     * Metadata built from a {@link SchemaCacheEntry}. Its source-metadata map is the cache entry's own map unless
     * {@link #stripStripeBookkeeping} had to copy it, so {@link #gatheredFileBytes} does not charge it again.
     */
    private interface CacheBackedMetadata extends ExternalSourceMetadata {
        boolean sharesCachedSourceMetadata();

        SchemaCacheEntry cachedEntry();
    }

    private static void closePrivateSchemaLists(@Nullable ExternalPlanningReservation.Run privateLists) {
        if (privateLists != null) {
            privateLists.close();
        }
    }

    /**
     * Returns a copy of {@code result} with physical columns shadowed by Hive partition keys removed
     * from the unified schema and from every per-file mapping's output, while each file's physical
     * schema is preserved so positional readers (e.g. CSV) still parse every column. The partition
     * (path-derived) value wins (Spark/DuckDB semantics); {@link #enrichSchemaWithPartitionColumns}
     * later re-adds the partition column to the coordinator schema. Emits one client-facing warning
     * per shadowed column (see {@link #warnOnShadowedColumns}) through {@code warningSink} — see that
     * method's javadoc for why a direct-to-{@code HeaderWarning} write is not safe from this call site.
     * Returns {@code result} unchanged when {@code partitionColumnNames} is empty or nothing is shadowed.
     */
    private static SchemaReconciliation.Result shadowPartitionCollisions(
        SchemaReconciliation.Result result,
        Set<String> partitionColumnNames,
        @Nullable Consumer<String> warningSink,
        SchemaInterner schemaInterner
    ) {
        if (partitionColumnNames.isEmpty()) {
            return result;
        }
        List<DatasetField> unified = result.unifiedSchema().attributes();
        List<DatasetField> dataOnlyUnified = new ArrayList<>(unified.size());
        List<String> shadowedColumns = new ArrayList<>();
        for (DatasetField attr : unified) {
            if (partitionColumnNames.contains(attr.name())) {
                shadowedColumns.add(attr.name());
            } else {
                dataOnlyUnified.add(attr);
            }
        }
        if (shadowedColumns.isEmpty()) {
            return result;
        }
        warnOnShadowedColumns(shadowedColumns, warningSink);
        // Order is irrelevant: Map.copyOf below discards insertion order and FileSplitProvider looks
        // up per-file info by key (matches reconcileUnionByName's own Map.copyOf pattern).
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> perFileInfo = Maps.newHashMapWithExpectedSize(result.perFileInfo().size());
        for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> entry : result.perFileInfo().entrySet()) {
            SchemaReconciliation.FileSchemaInfo info = entry.getValue();
            // Recompute the mapping against the data-only unified schema; the file (physical) schema is
            // unchanged so the reader still parses every column, including the shadowed one. Carry the pin's
            // inferredTypes forward so a Hive-partitioned glob keeps the pinned-column stats boundary.
            ColumnMapping mapping = schemaInterner.intern(
                SchemaReconciliation.computeMapping(dataOnlyUnified, info.fileSchema().attributes())
            );
            perFileInfo.put(
                entry.getKey(),
                new SchemaReconciliation.FileSchemaInfo(info.fileSchema(), mapping, info.statistics(), info.inferredTypes())
            );
        }
        return new SchemaReconciliation.Result(new ExternalSchema(dataOnlyUnified), Map.copyOf(perFileInfo));
    }

    /**
     * Per-file metadata, read with an async fan-out bounded by {@link #metadataReadConcurrency} in-flight reads (see
     * {@link #gatherPerFile}). When {@code cacheable} is true each resolve peeks the schema cache (keyed on path +
     * mtime) and, on a miss, resolves asynchronously and stores the result so warm queries against the same paths hit
     * cache. The result preserves the file order of {@code fileList}.
     */
    private void readAllFileMetadata(
        FileList fileList,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        boolean cacheable,
        RunningFileStatsFold fold,
        SchemaInterner schemaInterner,
        @Nullable ExternalPlanningReservation.Run privateLists,
        ActionListener<Map<StoragePath, SourceMetadata>> listener
    ) {
        int fileCount = fileList.fileCount();
        gatherPerFile(
            fileList,
            storageIdentity,
            secretIdentity,
            config,
            cacheable,
            fold,
            schemaInterner,
            privateLists,
            null,
            GatherPurpose.SCHEMA_RECONCILIATION,
            false,
            null,
            -1L,
            ActionListener.wrap(perFile -> {
                Map<StoragePath, SourceMetadata> result = new LinkedHashMap<>();
                for (int i = 0; i < fileCount; i++) {
                    result.put(fileList.path(i), perFile.get(i));
                }
                listener.onResponse(result);
            }, listener::onFailure)
        );
    }

    /** What a gather is for. Who consumes the results decides whether every file must be read. */
    enum GatherPurpose {
        /** Folds a cross-file aggregate, warming the schema cache where cacheable. No consumer needs every file. */
        STATS_AGGREGATE,
        /**
         * The schema is the union of every file's, so union_by_name and strict need all of them. Each file infers
         * from a share of the schema sample (see {@link ExternalSourceResolver#schemaSampleShare}), or planning reads
         * the whole dataset.
         */
        SCHEMA_RECONCILIATION;

        boolean requiresEveryFile() {
            return this == SCHEMA_RECONCILIATION;
        }
    }

    /**
     * Whether the unread files would buy nothing: the fold has failed and no entry will be retained.
     * Not a format test — admitted text keeps fanning out, because warming the per-file schema rail is
     * worth the reads by itself. Nor does it stop where stopping would destroy the warm answer: under
     * {@code skip_row} the unread files' row counts are stripped at commit, so a dataset-aggregate
     * promise could never be fulfilled and every warm {@code COUNT(*)} would re-scan.
     * <p>
     * The purpose conjunct is load-bearing against a crash, not just a narrower schema: the reconciliation rail's
     * consumers read every slot, so a gather that stopped there throws on the first unread one.
     */
    private static boolean remainingReadsBuyNothing(
        GatherPurpose purpose,
        boolean everyFileNeededForThePromise,
        @Nullable RunningFileStatsFold fold,
        @Nullable SchemaFanOutAdmission admission
    ) {
        // A null admission never meant to cache: a non-cacheable provider, or a single file.
        return purpose.requiresEveryFile() == false
            && everyFileNeededForThePromise == false
            && fold != null
            && fold.canStillProduceAnAggregate() == false
            && (admission == null || admission.stillAdmitting() == false);
    }

    /**
     * How many files share one schema sample when every file of a {@code fileCount}-file listing must be inferred
     * (see {@link FormatReader#withSchemaSampleShare}): the smallest power of two not below {@code fileCount}, so the
     * total sampled stays within one sample until the share reaches the per-file floor, and is the floor times the
     * file count past that.
     * <p>
     * Rounded up rather than exact because the effective sample size is part of each file's schema-cache key: the
     * file count moves with every file added and with how a query's filters prune the listing, and an exact share
     * would re-key - and re-read - every file each time it does. Rounded, the keys move only when the count crosses a
     * power of two, and stop moving once the per-file floor is reached.
     * <p>
     * Deliberately not clamped: listings are capped at 10,000,000 files by
     * {@link ExternalSourceSettings#MAX_DISCOVERED_FILES}, far below the first {@code int} overflow at {@code 2^30}.
     */
    static int schemaSampleShare(int fileCount) {
        return fileCount <= 1 ? 1 : Integer.highestOneBit(fileCount - 1) << 1;
    }

    /**
     * Runs an async, bounded fan-out over every file in {@code fileList}, resolving each file's {@link SourceMetadata}
     * and returning results in file order. Concurrency is capped at {@link #metadataReadConcurrency} in-flight reads
     * via {@link ThrottledIterator}; because the per-file resolve is itself async (the footer read is released across
     * the network round-trip), that permit bounds in-flight reads rather than pinning that many executor threads. The
     * cancellation signal is checked before each dispatch (a cancelled wide glob stops issuing reads promptly and
     * surfaces {@link TaskCancelledException}), and the async reads run on {@link #metadataReadExecutor} so an
     * executor-backed synchronous read's backoff aborts on cancel. The first failure is propagated to {@code listener}
     * and short-circuits the remaining files. {@link #remainingReadsBuyNothing} also ends the gather, but
     * completes normally, leaving {@code null} for each unread file.
     * <p>
     * When a {@link #planningReservation} is set, the method opens a {@link ExternalPlanningReservation.Run} and charges
     * {@link #gatheredFileBytes} per resolved file to the circuit breaker, so concurrent gather fan-outs from different
     * queries are visible to the shared breaker. On the stats path that includes each file's schema list, charged as if
     * private even when it is a schema cache entry's shared list, which the reconcile path charges on
     * {@code privateLists} instead. The run is released in {@code onCompletion} after the
     * results array is nulled out.
     */
    private void gatherPerFile(
        FileList fileList,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        boolean cacheable,
        @Nullable RunningFileStatsFold fold,
        boolean everyFileNeededForThePromise,
        ActionListener<List<SourceMetadata>> listener
    ) {
        gatherPerFile(
            fileList,
            storageIdentity,
            secretIdentity,
            config,
            cacheable,
            fold,
            null,
            null,
            null,
            GatherPurpose.STATS_AGGREGATE,
            everyFileNeededForThePromise,
            null,
            -1L,
            listener
        );
    }

    private void gatherPerFile(
        FileList fileList,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        boolean cacheable,
        @Nullable RunningFileStatsFold fold,
        @Nullable SchemaInterner schemaInterner,
        @Nullable ExternalPlanningReservation.Run privateLists,
        @Nullable String boundReadConfig,
        GatherPurpose purpose,
        boolean everyFileNeededForThePromise,
        @Nullable SourceMetadata anchorMetadata,
        long anchorEstimatedBytes,
        ActionListener<List<SourceMetadata>> listener
    ) {
        int fileCount = fileList.fileCount();
        // Keep full sample depth for skip_row stats gathers so late-row type drift in a sibling does not
        // spuriously classify an anchor column as pinned and strip its row count at commit.
        int schemaSampleShare = purpose.requiresEveryFile() ? schemaSampleShare(fileCount) : 1;
        Map<String, Integer> sharedSampleSizeByFormat = cacheable && schemaSampleShare > 1 ? new ConcurrentHashMap<>() : null;
        ExternalPlanningReservation localReservation = planningReservation;
        final ExternalPlanningReservation.Run resultsRun = localReservation != null ? localReservation.openRun() : null;
        AtomicReferenceArray<SourceMetadata> results = new AtomicReferenceArray<>(fileCount);
        AtomicReference<Exception> failure = new AtomicReference<>();
        // Multi-file fan-out only. A listing that cannot fit the schema budget must not admit entries: the
        // first wave would prune other datasets. Single-file resolves cache as before.
        SchemaFanOutAdmission admission = cacheable && fileCount > 1 ? new SchemaFanOutAdmission(fileCount) : null;
        Iterator<Integer> indices = indexIterator(fileCount);
        ThrottledIterator.run(indices, (releasable, i) -> {
            if (failure.get() != null) {
                // A previous file already failed (or the query was cancelled) — drain the remaining items
                // without issuing reads.
                releasable.close();
                return;
            }
            if (remainingReadsBuyNothing(purpose, everyFileNeededForThePromise, fold, admission)) {
                // Cancellation is observed inside the per-file read; raise it here or the gather
                // completes with partial stats. Pinned by testMultiFileResolveCancellationStopsReadingFooters.
                if (isCancelled()) {
                    failure.compareAndSet(null, new TaskCancelledException(RESOLUTION_CANCELLED_MESSAGE));
                }
                releasable.close();
                return;
            }
            ActionListener<SourceMetadata> itemListener = ActionListener.runAfter(ActionListener.wrap(meta -> {
                // Reconcile path only. Stats gathers pass a null interner and a null run; their lists are charged
                // on resultsRun below. Charge the raw list before wrapping. Canonicalize so schema() is the shared
                // list; the wrapper still references the original metadata until the gather completion drops the
                // file list.
                if (privateLists != null) {
                    List<DatasetField> rawSchema = meta.schema();
                    privateLists.charge(SchemaInterner.privateListBytes(rawSchema));
                    if (schemaGatherRunProbe != null) {
                        schemaGatherRunProbe.accept(privateLists);
                    }
                }
                if (fold != null) {
                    fold.accept(i, meta);
                }
                if (i == 0
                    && anchorMetadata != null
                    && admission != null
                    && anchorEstimatedBytes >= 0
                    && purpose.requiresEveryFile() == false
                    && everyFileNeededForThePromise == false
                    && fold != null
                    && fold.canStillProduceAnAggregate() == false) {
                    // Only pre-size from the anchor when slot 0 already killed the fold and the promise allows
                    // stopping. Live footer folds and required skip_row gathers read every file regardless, so
                    // keeping first-miss sizing avoids letting a wide anchor suppress caching narrower siblings.
                    admission.tryAdmit(anchorEstimatedBytes);
                }
                // Fold and slim the original metadata, which keeps its schema list reachable while the planning
                // charge covers it. The canonical wrapper is applied after and forwards the rest.
                SourceMetadata stored = fold != null && fileCount > 1 ? RunningFileStatsFold.slim(meta) : meta;
                if (resultsRun != null) {
                    // Charge what the results array retains: the slimmed record when folding, before the
                    // canonical wrapper hides the file's schema list.
                    resultsRun.charge(gatheredFileBytes(stored, privateLists == null));
                    if (gatherResultsRunProbe != null) {
                        gatherResultsRunProbe.accept(resultsRun);
                    }
                }
                if (schemaInterner != null) {
                    stored = withCanonicalSchema(stored, schemaInterner.canonicalize(meta.schema()));
                }
                results.set(i, stored);
            }, e -> failure.compareAndSet(null, e)), () -> {
                // Commit this item's CPU before the permit release: the release can let another thread run the gather
                // completion and the rest of planning, and finish() there would drop a measurement still open here.
                planningCpu.checkpoint();
                releasable.close();
            });
            // ThrottledIterator's itemConsumer must not throw: an escaped exception would leave this item's ref
            // permanently held (its releasable never closed) and onCompletion would never fire — a hang. A check-
            // before-dispatch cancellation and any synchronous throw from the resolve dispatch (e.g. a factory that
            // rejects the executor submission or throws before completing the listener) are therefore funnelled into
            // itemListener.onFailure so runAfter(..., releasable::close) always runs.
            try {
                throwIfCancelled();
                if (i == 0 && anchorMetadata != null) {
                    // ThrottledIterator runs i == 0 synchronously on the calling thread before pulling i == 1,
                    // so slot 0 still completes before remainingReadsBuyNothing evaluates subsequent files.
                    itemListener.onResponse(anchorMetadata);
                    return;
                }
                StoragePath filePath = fileList.path(i);
                // Length + mtime come from the directory listing: thread them through so the factory can build the
                // storage object without a synchronous existence/HEAD probe on the executor thread before the async
                // footer read.
                ListingHint hint = new ListingHint(
                    fileList.size(i),
                    fileList.lastModifiedMillis(i),
                    schemaSampleShare,
                    fileList.version(i)
                );
                if (cacheable) {
                    cachedResolveSingleSourceAsync(
                        filePath,
                        hint,
                        storageIdentity,
                        secretIdentity,
                        config,
                        admission,
                        boundReadConfig,
                        sharedSampleSizeByFormat,
                        itemListener
                    );
                } else {
                    resolveSingleSourceAsync(filePath.toString(), hint, config, itemListener);
                }
            } catch (Exception e) {
                itemListener.onFailure(e);
            }
        }, metadataReadConcurrency, () -> {
            // This frame owns the file list. Closing earlier, in the reconcile listener, releases the run
            // while this frame and readAllFileMetadata's map still hold every file's schema list — and while
            // overlay and the next path's listing are still running on this stack.
            List<SourceMetadata> out = null;
            boolean refused = admission != null && admission.stillAdmitting() == false;
            try {
                Exception e = failure.get();
                if (e != null) {
                    // A failed gather's partial count would read as an early stop; only the verdict is recorded.
                    recordGather(fileList, config, refused, -1);
                    listener.onFailure(e);
                    return;
                }
                out = new ArrayList<>(fileCount);
                int resolved = 0;
                for (int i = 0; i < fileCount; i++) {
                    SourceMetadata meta = results.get(i);
                    resolved += meta != null ? 1 : 0;
                    out.add(meta);
                }
                recordGather(fileList, config, refused, resolved);
                listener.onResponse(out);
            } finally {
                out = null;
                for (int i = 0; i < fileCount; i++) {
                    results.set(i, null);
                }
                closePrivateSchemaLists(privateLists);
                closePrivateSchemaLists(resultsRun);
            }
        }, fanOutExecutor, e -> {
            // A continuation was rejected/failed (e.g. executor shutdown): record it so onCompletion surfaces the
            // failure rather than returning a partially-populated result.
            failure.compareAndSet(null, e);
        });
    }

    /**
     * Replaces {@code metadata.schema()} with the canonical list and forwards the rest. The wrapper still
     * references {@code metadata}, so that file's schema list stays reachable until the wrapper is
     * dropped, and on a schema-cache hit for as long as the cache entry is.
     */
    private static ExternalSourceMetadata withCanonicalSchema(SourceMetadata metadata, List<DatasetField> schema) {
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return metadata.sourceType();
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return metadata.statistics();
            }

            @Override
            public List<String> warnings() {
                return metadata.warnings();
            }

            @Override
            public List<WidenedColumn> widenedColumns() {
                return metadata.widenedColumns();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return metadata.sourceMetadata();
            }

            @Override
            public Map<String, Object> config() {
                return metadata.config();
            }

            @Override
            public Optional<List<String>> partitionColumns() {
                return metadata.partitionColumns();
            }
        };
    }

    /**
     * Cache-aware async single-file resolve for the multi-file fan-out. Peeks the schema cache and, on a miss,
     * resolves asynchronously (without pinning a thread across the footer read) and stores the result. Unlike the
     * single-file {@link ExternalSourceCacheService#getOrComputeSchema} path this does not coalesce concurrent misses
     * for the same key: two concurrent misses may both fetch. That is acceptable here because each fan-out file is a
     * distinct key and footer resolution is idempotent; see {@link ExternalSourceCacheService#getSchemaIfPresent}.
     */
    private void cachedResolveSingleSourceAsync(
        StoragePath filePath,
        ListingHint hint,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        @Nullable SchemaFanOutAdmission admission,
        @Nullable String boundReadConfig,
        ActionListener<SourceMetadata> listener
    ) {
        cachedResolveSingleSourceAsync(filePath, hint, storageIdentity, secretIdentity, config, admission, boundReadConfig, null, listener);
    }

    /**
     * As above, for a hint that may share the schema sample. A schema inferred from a shared sample is keyed by its
     * effective sample size ({@link SchemaCacheKey#buildShared}), and only such a schema: when the key carries no
     * sample size the read takes the whole sample, since a shallower schema under the unshared key would be served
     * to every unshared read of the file. {@code sharedSampleSizeByFormat} memoizes the effective size per format;
     * it is per gather because the share and the configuration are fixed within one.
     */
    private void cachedResolveSingleSourceAsync(
        StoragePath filePath,
        ListingHint hint,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        @Nullable SchemaFanOutAdmission admission,
        @Nullable String boundReadConfig,
        @Nullable Map<String, Integer> sharedSampleSizeByFormat,
        ActionListener<SourceMetadata> listener
    ) {
        cachedResolveSingleSourceAsync(
            filePath,
            hint,
            storageIdentity,
            secretIdentity,
            config,
            admission,
            boundReadConfig,
            sharedSampleSizeByFormat,
            null,
            listener
        );
    }

    private void cachedResolveSingleSourceAsync(
        StoragePath filePath,
        ListingHint hint,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        @Nullable SchemaFanOutAdmission admission,
        @Nullable String boundReadConfig,
        @Nullable Map<String, Integer> sharedSampleSizeByFormat,
        @Nullable AnchorSpeculation speculation,
        ActionListener<SourceMetadata> listener
    ) {
        ListingHint readHint = hint;
        int sharedSampleSize = 0;
        if (hint.schemaSampleShare() > 1) {
            int files = hint.schemaSampleShare();
            String formatName = sharedSampleSizeByFormat == null
                ? null
                : FormatNameResolver.resolveFormatNameForIdentity(config, filePath.objectName(), dataSourceModule.formatReaderRegistry());
            sharedSampleSize = formatName == null
                ? sharedSchemaSampleSize(filePath, config, files)
                : sharedSampleSizeByFormat.computeIfAbsent(formatName, f -> sharedSchemaSampleSize(filePath, config, files));
            if (sharedSampleSize == 0) {
                readHint = new ListingHint(hint.length(), hint.lastModifiedMillis(), 1, hint.version());
            }
        }
        DatasetIdentity dataset = datasetIdentity(filePath.objectName(), storageIdentity, secretIdentity, storageConfig(config));
        SchemaCacheKey schemaKey = sharedSampleSize > 0
            ? SchemaCacheKey.buildShared(filePath.toString(), hint.lastModifiedMillis(), hint.version(), dataset, sharedSampleSize)
            : SchemaCacheKey.build(filePath.toString(), hint.lastModifiedMillis(), hint.version(), dataset, false);
        // The schema record first, and the statistics address only if it cannot answer. The schema record
        // describes the file and is the same answer whoever asks, so when it already carries THIS read's
        // measurements there is nothing a read-addressed record could add.
        //
        // The schema record is consulted first because it decides whether the statistics address is worth asking
        // for at all: a text file whose own schema IS the one the query binds is stamped with this very read, and
        // a columnar file can have no statistics record, so neither pays for a second lookup. Asking for the
        // statistics address first cost a guaranteed miss per file, and Cache#get counts every absent lookup, so
        // it both doubled the segment traffic across N files and distorted the miss ratio an operator reads to
        // size the store.
        SchemaCacheEntry cached = cacheService.getSchemaIfPresent(schemaKey);
        if (cached != null) {
            // The file's shape comes from the schema record; which read's measurements go over it is the only
            // question left. When the record answers this read, its own address is the right one; otherwise the
            // bound read's measurements live at their own address and the schema record carries none of them.
            // Only ask where a statistics record can exist. A columnar file's statistics are the footer
            // metadata already on its schema record, so this lookup would miss on every file and distort
            // statistics_cache.misses, the ratio an operator reads to size that store.
            Map<String, Object> statistics = null;
            if (publishesScanDerivedStatistics(cached)) {
                String measuredUnder = schemaRecordAnswersTheRead(cached, boundReadConfig) ? readConfigStampOf(cached) : boundReadConfig;
                statistics = cachedStatistics(schemaKey, cached, measuredUnder);
            }
            metadataNotices(speculation).addAll(cached.warnings());
            // Served with no statistics when nothing has been harvested under that read yet: a correct schema
            // answer, and the aggregate above it re-scans rather than folding numbers nobody measured.
            listener.onResponse(buildMetadataFromCache(cached, cached.schema(), config, statistics, null));
            return;
        }
        resolveSingleSourceAsync(filePath.toString(), readHint, config, speculation, listener.map(meta -> {
            SchemaCacheEntry entry = stampInferredReadConfig(SchemaCacheEntry.from(meta));
            if (speculation != null) {
                speculation.publishSchema = () -> cacheService.putSchema(schemaKey, entry);
            } else if (admission == null || admission.tryAdmit(entry)) {
                cacheService.putSchema(schemaKey, entry);
            }
            return buildMetadataFromCache(entry, entry.schema(), config, meta.statistics().orElse(null));
        }));
    }

    /**
     * Whether this file's rail publishes scan-derived statistics at all, and so whether a statistics record can
     * ever exist for it.
     * <p>
     * Columnar rails do not: their row counts and extrema come from footer metadata, embedded on the schema
     * record at mint, and nothing on those rails publishes through the capture sink - so
     * {@code reconcileSourceStats} never writes a statistics record for one. Asking for that address is a
     * guaranteed miss on every such file, and {@code Cache#get} counts an absent key.
     * <p>
     * Named once and consulted by both the serve decision and the lookup gate, rather than testing
     * {@code FILE_TYPED_FORMATS} at each. That set is a hardcoded list standing in for a capability the
     * {@code FormatReader} SPI does not expose; this does not fix that, but it does not deepen it either.
     */
    private static boolean publishesScanDerivedStatistics(SchemaCacheEntry entry) {
        return FILE_TYPED_FORMATS.contains(entry.sourceType()) == false;
    }

    /** The read a schema record was resolved under, or {@code null} when its rail stamps none (columnar). */
    @Nullable
    private static String readConfigStampOf(SchemaCacheEntry entry) {
        return entry.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) instanceof String stamp && stamp.isEmpty() == false
            ? stamp
            : null;
    }

    /**
     * What the given read measured about this file, or {@code null} when nothing has been harvested at that
     * address. A statistics record is written by the reconcile and never computed on demand, so a miss means
     * "not measured yet" and the caller falls through to the schema record or to a scan.
     * <p>
     * The columnar exclusion is decided HERE rather than at each call site, which is what
     * {@link #publishesScanDerivedStatistics} says it is for. A columnar rail files no statistics record, so
     * asking is a guaranteed miss - and {@code Cache#get} counts an absent key, so each ask also distorts the
     * ratio an operator reads to size the store. Two call sites used to skip the gate and book that miss.
     */
    @Nullable
    private Map<String, Object> cachedStatistics(SchemaCacheKey schemaKey, SchemaCacheEntry entry, @Nullable String readConfig) {
        if (cacheService == null || publishesScanDerivedStatistics(entry) == false) {
            return null;
        }
        return cacheService.getStatistics(StatisticsKey.of(schemaKey, readConfig));
    }

    /**
     * Whether the schema record can answer this read on its own, which is what decides if the read-addressed
     * statistics record needs consulting at all. False only when a statistics record could both exist and hold
     * something this record does not.
     * <p>
     * Three ways it answers. An unbound resolve pins nothing about what must have been measured. A read
     * configuration that resolved to {@link ReadConfigFingerprint#UNKNOWN} addresses nothing of its own — it is the
     * empty string, which {@link StatisticsKey#of} maps to the shared {@link StatisticsKey#UNSTAMPED} address rather
     * than to any read's own — so consulting it would ask a bucket this read never measured into. And a
     * columnar record is never stamped at all, deliberately: see {@link #stampInferredReadConfig}, whose harvests
     * are footer-derived and carry no read configuration, so {@code reconcileSourceStats} never files a statistics
     * record for one. Asking for that address would be a guaranteed miss on every columnar file — and
     * {@code Cache#get} counts an absent key as a miss, so it would also be a per-file distortion of
     * {@code statistics_cache.misses} on the format that dominates.
     * <p>
     * Otherwise the stamp decides. A record carries the stamp of the read that produced it, and enrichment does
     * not move it: a licensed subset contributes a row count and no stamp, so a record enriched by a foreign read
     * still reports its own.
     */
    static boolean schemaRecordAnswersTheRead(SchemaCacheEntry entry, @Nullable String boundReadConfig) {
        if (boundReadConfig == null || boundReadConfig.isEmpty()) {
            return true;
        }
        if (publishesScanDerivedStatistics(entry) == false) {
            return true;
        }
        return boundReadConfig.equals(readConfigStampOf(entry));
    }

    /** Sequential {@code 0..count} iterator for {@link ThrottledIterator}; avoids a stream in production code. */
    private static Iterator<Integer> indexIterator(int count) {
        return new Iterator<>() {
            private int next = 0;

            @Override
            public boolean hasNext() {
                return next < count;
            }

            @Override
            public Integer next() {
                if (next >= count) {
                    throw new java.util.NoSuchElementException();
                }
                return next++;
            }
        };
    }

    /**
     * Whether a multi-file fan-out may retain schema-cache entries. The anchor's (when slot 0 kills a stoppable
     * fold) or first miss's weight times the file count estimates the listing. Over the schema budget, every put in
     * this fan-out is refused. Pre-sizing from the anchor happens on slot 0 before slot 1 is pulled so an over-budget
     * stoppable fan-out cannot emit an initial wave of doomed reads; live footer folds and required {@code skip_row}
     * gathers fall back to first-miss sizing so a wide anchor does not suppress caching narrower siblings. Later
     * files follow the same decision: one listing shares a schema, and the first harvest is the size estimate. A
     * narrower anchor/first file can still admit a wider listing, and those puts can evict other datasets. An
     * estimate just under the whole schema budget is still admitted and can flush other datasets on its own.
     * Single-file resolves do not use this gate.
     * <p>
     * <b>The estimate counts schema records only.</b> The reconcile may later file a read-addressed statistics
     * record for a file whose own stamp does not match the harvest, and that put goes through the statistics
     * store's per-entry ceiling rather than through this gate. It cannot evict a schema record: the two kinds of
     * fact sit in separate stores with separate budgets, and a {@code StatisticsRecord} holds no columns, so it
     * is the lighter of the two per file. What this gate does not account for is therefore bounded by the
     * statistics slice, not charged against the schema budget it is sizing.
     */
    private final class SchemaFanOutAdmission {
        private final int fileCount;
        private boolean sized;
        private boolean refuse;

        SchemaFanOutAdmission(int fileCount) {
            this.fileCount = fileCount;
        }

        /** Whether this fan-out is still admitting. True while undecided - it sizes on the anchor or first entry. */
        boolean stillAdmitting() {
            synchronized (this) {
                return refuse == false;
            }
        }

        boolean tryAdmit(SchemaCacheEntry entry) {
            return tryAdmit(entry.estimatedBytes());
        }

        boolean tryAdmit(long estimatedBytes) {
            synchronized (this) {
                if (refuse) {
                    return false;
                }
                if (sized == false) {
                    sized = true;
                    if ((long) fileCount * estimatedBytes > cacheService.schemaBudget()) {
                        refuse = true;
                        cacheService.recordSchemaFanOutRefused();
                        // The three numbers behind the verdict; nothing else reports them. The verdict is one
                        // of the conditions that lets the gather stop, not the whole of it.
                        LOGGER.debug(
                            "schema fan-out refused: [{}] files x [{}] estimated bytes exceeds schema budget [{}]",
                            fileCount,
                            estimatedBytes,
                            cacheService.schemaBudget()
                        );
                        return false;
                    }
                }
                return true;
            }
        }
    }

    /**
     * Production reconciliation fold. Column types come from each file's schema; {@code perFileTypes} and
     * {@code reconciledTypes} are the caller's view and are not re-applied. Pins are overlaid on the folded
     * aggregate. The listing-order oracle is {@link #batchAggregateFileStatistics}.
     */
    @Nullable
    static Map<String, Object> aggregateFileStatistics(
        FileList listing,
        Map<StoragePath, SourceMetadata> allMetadata,
        Map<StoragePath, Map<String, DataType>> perFileTypes,
        Map<String, DataType> reconciledTypes,
        Map<StoragePath, Set<String>> perFilePinnedColumns,
        boolean dropPinnedRowCount,
        boolean implicitNullsForAbsentColumn
    ) {
        RunningFileStatsFold fold = RunningFileStatsFold.reconciliation(implicitNullsForAbsentColumn);
        for (int i = 0; i < listing.fileCount(); i++) {
            StoragePath path = listing.path(i);
            SourceMetadata meta = allMetadata.get(path);
            if (meta == null) {
                LOGGER.debug("multi-file stats aggregate incomplete: [{}] has no statistics", path);
                return null;
            }
            fold.accept(i, meta);
        }
        if (LOGGER.isTraceEnabled()) {
            LOGGER.trace("folded [{}] type maps against [{}] reconciled columns", perFileTypes.size(), reconciledTypes.size());
        }
        return RunningFileStatsFold.applyPinnedColumns(fold.finish(), perFilePinnedColumns, dropPinnedRowCount);
    }

    /**
     * Listing-order reconciliation oracle. Normalizes each file's per-column min/max to the reconciled type
     * before the cross-file fold, then overlays pins. Differential tests compare this to {@link RunningFileStatsFold}.
     * Production calls {@link #aggregateFileStatistics}.
     */
    @Nullable
    static Map<String, Object> batchAggregateFileStatistics(
        FileList listing,
        Map<StoragePath, SourceMetadata> allMetadata,
        Map<StoragePath, Map<String, DataType>> perFileTypes,
        Map<String, DataType> reconciledTypes,
        Map<StoragePath, Set<String>> perFilePinnedColumns,
        boolean dropPinnedRowCount,
        boolean implicitNullsForAbsentColumn
    ) {
        // Fold by listing POSITION, not by unique path. A comma-separated list can name the same file twice, and
        // the scan reads it twice (FileSplitProvider enumerates positionally, and glob expansion preserves
        // duplicates), so summing one copy per unique path would undercount warm against a cold scan of the same
        // query. The per-path metadata is identical for a repeated path, so the same entry simply folds twice.
        List<Map<String, Object>> perFileFlatStats = new ArrayList<>(listing.fileCount());
        for (int i = 0; i < listing.fileCount(); i++) {
            StoragePath path = listing.path(i);
            SourceMetadata meta = allMetadata.get(path);
            Map<String, Object> flat = meta == null ? null : flatStatsOf(meta);
            if (flat == null) {
                // At least one file has no statistics — cannot produce accurate global stats. Name the
                // first offender: an all-or-nothing miss over hundreds of files is otherwise
                // undiagnosable (the 20-minute warm re-scan with no trace of WHICH file broke it).
                LOGGER.debug("multi-file stats aggregate incomplete: [{}] has no statistics", path);
                return null;
            }
            Map<String, DataType> fileTypes = perFileTypes.get(path);
            if (fileTypes != null) {
                flat = SourceStatisticsSerializer.normalizeStatsToReconciled(flat, fileTypes, reconciledTypes);
            }
            Set<String> pinnedColumns = perFilePinnedColumns.get(path);
            if (pinnedColumns != null && pinnedColumns.isEmpty() == false) {
                flat = SourceStatisticsSerializer.overlayPinnedColumnsOnStats(flat, pinnedColumns, dropPinnedRowCount);
            }
            perFileFlatStats.add(flat);
        }
        return SourceStatisticsSerializer.mergeStatistics(perFileFlatStats, implicitNullsForAbsentColumn);
    }

    /** Production FIRST_FILE_WINS fold of {@code allMetadata}. */
    @Nullable
    static Map<String, Object> aggregateFileStatistics(List<SourceMetadata> allMetadata, boolean implicitNullsForAbsentColumn) {
        return aggregateFileStatistics(allMetadata, implicitNullsForAbsentColumn, Set.of());
    }

    /** Production FIRST_FILE_WINS fold. The listing-order oracle is {@link #batchAggregateFileStatistics}. */
    @Nullable
    static Map<String, Object> aggregateFileStatistics(
        List<SourceMetadata> allMetadata,
        boolean implicitNullsForAbsentColumn,
        Set<String> declaredTypeColumns
    ) {
        if (allMetadata.isEmpty()) {
            return null;
        }
        RunningFileStatsFold fold = RunningFileStatsFold.firstFileWins(
            attributesToTypeMap(allMetadata.get(0).schema()),
            implicitNullsForAbsentColumn,
            declaredTypeColumns,
            DeclaredTypeCoercions::supports
        );
        for (int i = 0; i < allMetadata.size(); i++) {
            fold.accept(i, allMetadata.get(i));
        }
        return fold.finish();
    }

    /**
     * Listing-order FIRST_FILE_WINS oracle. Footer files rewrite an unrepresentable column to the all-null
     * contract; text, declared-coercion, encode-failure, and unsigned-domain mismatch drop or poison merged
     * extrema. {@code allMetadata.get(0)} is the anchor. Differential tests compare this to
     * {@link RunningFileStatsFold}.
     */
    @Nullable
    static Map<String, Object> batchAggregateFileStatistics(
        List<SourceMetadata> allMetadata,
        boolean implicitNullsForAbsentColumn,
        Set<String> declaredTypeColumns
    ) {
        List<Map<String, Object>> perFileFlatStats = new ArrayList<>(allMetadata.size());
        Map<String, DataType> anchorTypes = null;
        Set<String> invalidCountColumns = new HashSet<>();
        Set<String> unsignedForeignDomainColumns = new HashSet<>();
        Set<String> declaredColumns = declaredTypeColumns == null ? Set.of() : declaredTypeColumns;
        for (SourceMetadata meta : allMetadata) {
            Map<String, Object> flat = flatStatsOf(meta);
            if (flat == null) {
                LOGGER.debug("multi-file stats aggregate incomplete: [{}] has no statistics", meta.location());
                return null;
            }
            Map<String, DataType> fileTypes = attributesToTypeMap(meta.schema());
            if (anchorTypes == null) {
                anchorTypes = fileTypes;
            } else {
                flat = rewriteNonAnchorHarvest(
                    flat,
                    fileTypes,
                    anchorTypes,
                    implicitNullsForAbsentColumn,
                    declaredColumns,
                    invalidCountColumns,
                    unsignedForeignDomainColumns,
                    DeclaredTypeCoercions::supports
                );
            }
            perFileFlatStats.add(flat);
        }
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(perFileFlatStats, implicitNullsForAbsentColumn);
        if (merged != null && (invalidCountColumns.isEmpty() == false || unsignedForeignDomainColumns.isEmpty() == false)) {
            merged = new HashMap<>(merged);
            dropColumnCounts(merged, invalidCountColumns, true);
            dropColumnCounts(merged, unsignedForeignDomainColumns, false);
        }
        return merged;
    }

    /**
     * Reapplies the FIRST_FILE_WINS per-file rewrite or unsigned encode onto a raw harvest so
     * split merge cannot serve values the scan discards. A footer column the planner cannot
     * represent becomes the all-null contract. A signed harvest under an {@code UNSIGNED_LONG}
     * planner has its extrema encoded. Unsigned extrema under a non-unsigned planner are poisoned
     * without changing counts. Declared-coercible columns and text ({@code implicitNulls}
     * false) are left for {@link SourceStatisticsSerializer#alignHarvestWithFold}. Returns
     * {@code harvest} when nothing changes.
     */
    @Nullable
    static Map<String, Object> alignHarvestWithAnchorTypes(
        @Nullable Map<String, Object> harvest,
        @Nullable Map<String, DataType> fileTypes,
        @Nullable Map<String, DataType> plannerTypes,
        boolean implicitNullsForAbsentColumn,
        Set<String> declaredTypeColumns,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        if (harvest == null || harvest.isEmpty()) {
            return harvest;
        }
        AnchorAlignment alignment = classifyAnchorAlignment(
            fileTypes,
            plannerTypes,
            implicitNullsForAbsentColumn,
            declaredTypeColumns,
            coercionSupport
        );
        if (alignment == null) {
            return harvest;
        }
        if (alignment.rewriteColumns != null) {
            harvest = SourceStatisticsSerializer.rewriteColumnsAsAllNull(harvest, alignment.rewriteColumns);
        }
        if (alignment.encodeColumns != null) {
            // An extremum that cannot move into the planner domain also invalidates this file's
            // counts: the scan nulls those cells, so summing the harvest would over-count.
            Set<String> failedEncodes = new HashSet<>();
            harvest = SourceStatisticsSerializer.encodeColumnExtremaAsUnsignedLong(harvest, alignment.encodeColumns, failedEncodes);
            harvest = SourceStatisticsSerializer.removeColumnCounts(harvest, failedEncodes);
        }
        if (alignment.poisonColumns != null) {
            harvest = new HashMap<>(harvest);
            for (String column : alignment.poisonColumns) {
                SourceStatisticsSerializer.poisonColumnExtrema(harvest, column);
            }
        }
        return harvest;
    }

    @Nullable
    private static AnchorAlignment classifyAnchorAlignment(
        @Nullable Map<String, DataType> fileTypes,
        @Nullable Map<String, DataType> plannerTypes,
        boolean implicitNullsForAbsentColumn,
        @Nullable Set<String> declaredTypeColumns,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        if (fileTypes == null || fileTypes.isEmpty() || plannerTypes == null || plannerTypes.isEmpty()) {
            return null;
        }
        Set<String> declaredColumns = declaredTypeColumns == null ? Set.of() : declaredTypeColumns;
        List<String> rewriteColumns = null;
        List<String> encodeColumns = null;
        List<String> poisonColumns = null;
        for (Map.Entry<String, DataType> entry : fileTypes.entrySet()) {
            DataType plannerType = plannerTypes.get(entry.getKey());
            DataType fileType = entry.getValue();
            if (unrepresentableUnderAnchor(plannerType, fileType)) {
                if (declaredCoercible(declaredColumns, entry.getKey(), fileType, plannerType, coercionSupport)) {
                    continue;
                }
                if (implicitNullsForAbsentColumn) {
                    if (rewriteColumns == null) {
                        rewriteColumns = new ArrayList<>();
                    }
                    rewriteColumns.add(entry.getKey());
                }
            } else if (signedHarvestUnderUnsignedPlanner(plannerType, fileType) && implicitNullsForAbsentColumn) {
                if (encodeColumns == null) {
                    encodeColumns = new ArrayList<>();
                }
                encodeColumns.add(entry.getKey());
            } else if (unsignedExtremaUnderNonUnsignedPlanner(plannerType, fileType)) {
                // Out of scope for declared-epoch rescale: unsigned extrema under a signed planner are a
                // representation mismatch, not a linear epoch map. Do not apply the INTEGER/LONG epoch rule here.
                if (poisonColumns == null) {
                    poisonColumns = new ArrayList<>();
                }
                poisonColumns.add(entry.getKey());
            }
        }
        if (rewriteColumns == null && encodeColumns == null && poisonColumns == null) {
            return null;
        }
        return new AnchorAlignment(rewriteColumns, encodeColumns, poisonColumns);
    }

    private record AnchorAlignment(
        @Nullable List<String> rewriteColumns,
        @Nullable List<String> encodeColumns,
        @Nullable List<String> poisonColumns
    ) {}

    /**
     * Whether a footer or text read of {@code fileType} under planner type {@code anchorType} discards
     * the column. A column absent from the anchor is ignored, not discarded. {@code commonType} returning
     * null (DATETIME vs DATE_NANOS) is unrepresentable.
     */
    private static boolean unrepresentableUnderAnchor(DataType anchorType, DataType fileType) {
        return anchorType != null && anchorType.equals(EsqlDataTypeConverter.commonType(anchorType, fileType)) == false;
    }

    /**
     * Footer {@code UNSIGNED_LONG} min/max are sign-flip-encoded. Under any other planner type those
     * longs are not the scan's values (a DOUBLE planner would {@code doubleValue()} the encoding).
     */
    private static boolean unsignedExtremaUnderNonUnsignedPlanner(DataType anchorType, DataType fileType) {
        return fileType == DataType.UNSIGNED_LONG && anchorType != null && anchorType != DataType.UNSIGNED_LONG;
    }

    private static boolean declaredCoercible(
        Set<String> declaredTypeColumns,
        String name,
        DataType fileType,
        DataType plannerType,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        return declaredTypeColumns.contains(name) && coercionSupport.test(fileType, plannerType);
    }

    /**
     * FIRST_FILE_WINS adjustment for one non-anchor file: all-null rewrite, unsigned encode, or a
     * post-merge count drop. The anchor file is not passed here. {@code invalidCountColumns} and
     * {@code unsignedForeignDomainColumns} accumulate names whose merged counts are dropped after the fold.
     */
    static Map<String, Object> rewriteNonAnchorHarvest(
        Map<String, Object> flat,
        Map<String, DataType> fileTypes,
        Map<String, DataType> anchorTypes,
        boolean implicitNullsForAbsentColumn,
        Set<String> declaredColumns,
        Set<String> invalidCountColumns,
        Set<String> unsignedForeignDomainColumns,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        List<String> rewriteColumns = null;
        List<String> encodeColumns = null;
        for (Map.Entry<String, DataType> entry : fileTypes.entrySet()) {
            DataType anchorType = anchorTypes.get(entry.getKey());
            DataType fileType = entry.getValue();
            if (unrepresentableUnderAnchor(anchorType, fileType)) {
                if (declaredCoercible(declaredColumns, entry.getKey(), fileType, anchorType, coercionSupport)) {
                    // The scan still coerces this column per value, so its harvest describes neither an
                    // all-null read nor the coerced one: drop extrema and counts after the merge.
                    invalidCountColumns.add(entry.getKey());
                } else if (implicitNullsForAbsentColumn) {
                    // Footer readers null-fill the whole column, so the file's harvest becomes all-null.
                    if (rewriteColumns == null) {
                        rewriteColumns = new ArrayList<>();
                    }
                    rewriteColumns.add(entry.getKey());
                } else {
                    // Text readers decide per value under the error policy; the harvest is not all-null.
                    invalidCountColumns.add(entry.getKey());
                }
            } else if (signedHarvestUnderUnsignedPlanner(anchorType, fileType)) {
                if (implicitNullsForAbsentColumn) {
                    if (encodeColumns == null) {
                        encodeColumns = new ArrayList<>();
                    }
                    encodeColumns.add(entry.getKey());
                } else {
                    invalidCountColumns.add(entry.getKey());
                }
            } else if (unsignedExtremaUnderNonUnsignedPlanner(anchorType, fileType)) {
                unsignedForeignDomainColumns.add(entry.getKey());
            }
        }
        if (rewriteColumns != null) {
            flat = SourceStatisticsSerializer.rewriteColumnsAsAllNull(flat, rewriteColumns);
        }
        if (encodeColumns != null) {
            flat = SourceStatisticsSerializer.encodeColumnExtremaAsUnsignedLong(flat, encodeColumns, invalidCountColumns);
        }
        return flat;
    }

    static void dropColumnCounts(Map<String, Object> merged, Set<String> columns, boolean dropCounts) {
        for (String column : columns) {
            SourceStatisticsSerializer.poisonColumnExtrema(merged, column);
            if (dropCounts) {
                merged.remove(SourceStatisticsSerializer.columnValueCountKey(column));
                merged.remove(SourceStatisticsSerializer.columnNullCountKey(column));
            }
        }
    }

    /**
     * Signed harvest extrema under an {@code UNSIGNED_LONG} planner, which use a different in-memory
     * representation. The reverse pairing is unrepresentable ({@code commonType} with
     * {@code UNSIGNED_LONG} is always {@code UNSIGNED_LONG}) and is handled by
     * {@link #unrepresentableUnderAnchor}.
     */
    private static boolean signedHarvestUnderUnsignedPlanner(DataType plannerType, DataType fileType) {
        return plannerType == DataType.UNSIGNED_LONG && (fileType == DataType.LONG || fileType == DataType.INTEGER);
    }

    /** A file's flat stat map — cached in sourceMetadata(), or embedded from typed statistics() — or null if absent. */
    static Map<String, Object> flatStatsOf(SourceMetadata meta) {
        Map<String, Object> base = meta.sourceMetadata();
        if (base != null && base.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)) {
            return base;
        }
        if (meta.statistics().isPresent()) {
            return SourceStatisticsSerializer.embedStatistics(base, meta.statistics().get());
        }
        return null;
    }

    static Map<String, DataType> attributesToTypeMap(List<DatasetField> attributes) {
        Map<String, DataType> types = new HashMap<>(attributes.size());
        for (DatasetField a : attributes) {
            types.put(a.name(), a.dataType());
        }
        return types;
    }

    /**
     * The type authority for normalizing this file's cached or footer stats to the reconciled type: the pre-retype
     * inferred types when a pin or overlay populated them, otherwise the file schema itself (nothing retyped this
     * file). A text UNION_BY_NAME pin stores the reconciled type on {@code fileSchema}, so using that map as the file
     * type would make {@code file == reconciled} and skip {@code LONG} to {@code DOUBLE} conversion.
     */
    public static Map<String, DataType> statsFileTypesOf(SchemaReconciliation.FileSchemaInfo info) {
        Map<String, DataType> inferred = info.inferredTypes();
        return inferred != null ? inferred : attributesToTypeMap(info.fileSchema().attributes());
    }

    /**
     * Whether this source is an inferred multi-file FIRST_FILE_WINS read, so every file is parsed
     * at the anchor schema. Explicit single-file paths use their own schema; strict declared datasets
     * use the declaration. A glob that matches one file still follows the multi-file resolver, so the
     * source path (not {@code fileCount}) is the discriminator. Compute once per source, since parsing
     * a comma-separated resource traverses the whole file list.
     */
    public static boolean isAnchorPinnedFirstFileWins(
        @Nullable String sourcePath,
        @Nullable Map<String, Object> config,
        @Nullable DeclaredReadSpec declaredReadSpec
    ) {
        // A folder is a multi-file source exactly when the listing rewrites it, so ask the listing's own gate: it rewrites
        // only a resource whose config carries the stamped format filter.
        boolean folder = sourcePath != null && GlobExpander.normalizeFolders(sourcePath, config).equals(sourcePath) == false;
        if (GlobExpander.isMultiFile(sourcePath) == false && folder == false) {
            return false;
        }
        if (effectiveSchemaResolution(config) != FormatReader.SchemaResolution.FIRST_FILE_WINS) {
            return false;
        }
        SchemaProvenance provenance = declaredReadSpec == null ? SchemaProvenance.INFERRED : declaredReadSpec.provenance();
        return provenance == SchemaProvenance.INFERRED;
    }

    /**
     * True when an anchor-pinned FIRST_FILE_WINS read has no native-type snapshot for this file.
     * Unknown is not incompatible: column statistics must not be interpreted until the file's
     * own types are known.
     */
    static boolean nativeTypesUnknown(@Nullable SchemaReconciliation.FileSchemaInfo info, boolean anchorPinnedFirstFileWins) {
        return anchorPinnedFirstFileWins && (info == null || info.inferredTypes() == null);
    }

    /**
     * Physical names of the file-backed read columns. A declared {@code path} rename is applied so
     * cache publication and footer-stat maps, which are physical-keyed, address the same columns
     * as the logical read schema.
     */
    static Set<String> fileBackedPhysicalColumns(@Nullable List<DatasetField> readSchema, @Nullable DeclaredReadSpec declaredReadSpec) {
        if (readSchema == null || readSchema.isEmpty()) {
            return Set.of();
        }
        Map<String, String> renames = declaredReadSpec == null ? Map.of() : declaredReadSpec.renames();
        Set<String> physical = new HashSet<>(readSchema.size());
        for (DatasetField a : readSchema) {
            physical.add(PhysicalNames.translate(a.name(), renames));
        }
        return physical;
    }

    /**
     * Columns this file is read at a different type than its harvest: a {@code UNION_BY_NAME} pin or a
     * FIRST_FILE_WINS file whose footer type differs from the anchor. The cache identity is
     * read-schema-blind, so those columns must be stripped at commit. Names are physical.
     */
    public static Set<String> pinnedColumnsOf(SchemaReconciliation.FileSchemaInfo info) {
        return pinnedColumnsOf(info, false, DeclaredReadSpec.NONE);
    }

    /**
     * {@link #pinnedColumnsOf(SchemaReconciliation.FileSchemaInfo)} with the source-level decision from
     * {@link #isAnchorPinnedFirstFileWins}. Inferred FIRST_FILE_WINS reads without a native-type snapshot
     * conservatively protect every file-backed read column.
     */
    public static Set<String> pinnedColumnsOf(
        SchemaReconciliation.FileSchemaInfo info,
        boolean anchorPinnedFirstFileWins,
        @Nullable DeclaredReadSpec declaredReadSpec
    ) {
        if (info == null) {
            return Set.of();
        }
        if (nativeTypesUnknown(info, anchorPinnedFirstFileWins)) {
            return fileBackedPhysicalColumns(info.fileSchema().attributes(), declaredReadSpec);
        }
        Map<String, DataType> inferred = info.inferredTypes();
        if (inferred == null) {
            return Set.of();
        }
        Map<String, DataType> fileTypes = attributesToTypeMap(info.fileSchema().attributes());
        Map<String, String> physicalToLogical = PhysicalNames.inverse(declaredReadSpec == null ? Map.of() : declaredReadSpec.renames());
        Set<String> pinned = new HashSet<>();
        for (Map.Entry<String, DataType> e : inferred.entrySet()) {
            String logical = physicalToLogical.getOrDefault(e.getKey(), e.getKey());
            DataType fileType = fileTypes.get(logical);
            if (fileType != null && fileType != e.getValue()) {
                pinned.add(e.getKey());
            }
        }
        return pinned;
    }

    /**
     * Whether the effective {@link ErrorPolicy} for {@code sourceType} under {@code config} resolves to
     * {@link ErrorPolicy.Mode#SKIP_ROW}, in which a narrow-read parse failure on a pinned column drops the whole row and
     * so makes the file's cached row count untrustworthy. Resolved through {@link ErrorPolicy#fromConfig} against the
     * reader's own default (mirrors {@link #warmsRowCountSafely}) so it is format-agnostic and catches the implicit
     * SKIP_ROW that a bare {@code max_errors} selects. An invalid policy conservatively drops the row count: it must not
     * fail resolution (the data node rejects it at scan time), and dropping only forces a safe re-scan.
     */
    public boolean resolvesToSkipRow(String sourceType, Map<String, Object> config) {
        FormatReader reader = dataSourceModule.formatReaderRegistry().findByName(sourceType);
        ErrorPolicy defaultPolicy = reader != null ? reader.defaultErrorPolicy() : ErrorPolicy.STRICT;
        try {
            return ErrorPolicy.fromConfig(config, defaultPolicy).mode() == ErrorPolicy.Mode.SKIP_ROW;
        } catch (IllegalArgumentException e) {
            return true;
        }
    }

    /**
     * Whether {@code sourceType}'s format folds an absent column into implicit nulls when merging
     * per-file statistics. Footer formats (Parquet/ORC) do: a file physically lacking a column
     * contributes it as all-null. Text formats (CSV/TSV/NDJSON) do not — a column absent from a
     * file's harvested stats may still be physically present but unharvested, so the cross-file merge
     * must drop it and force a re-scan rather than serve a subset COUNT/MIN/MAX. Unknown formats keep
     * the footer default (no behavior change).
     */
    private boolean foldsAbsentColumnAsImplicitNull(@Nullable String sourceType) {
        if (sourceType == null) {
            return true;
        }
        FormatReader reader = dataSourceModule.formatReaderRegistry().findByName(sourceType);
        return reader == null || reader.aggregatePushdownSupport().appliesImplicitNullsForAbsentColumn();
    }

    /**
     * Reads metadata from the files in {@code listing} with an async, bounded fan-out (see {@link #gatherPerFile}),
     * folding each file's column statistics as it completes. Responds with the folded stats map, or {@code null} if
     * any file lacks statistics. A read failure is treated as "could not aggregate" and responds with {@code null}
     * so the caller marks stats partial — except cancellation and a circuit-breaker trip, which are surfaced as
     * failures so the query aborts promptly instead of silently degrading.
     */
    private void readAndAggregateAllFileStats(
        FileList listing,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        RunningFileStatsFold fold,
        Map<String, String> readConfigsOut,
        Map<StoragePath, Map<String, DataType>> inferredTypesOut,
        Map<StoragePath, SourceStatistics> slimStatsOut,
        boolean everyFileNeededForThePromise,
        ActionListener<Map<String, Object>> listener
    ) {
        gatherPerFile(
            listing,
            storageIdentity,
            secretIdentity,
            config,
            false,
            fold,
            everyFileNeededForThePromise,
            ActionListener.wrap(allMeta -> {
                collectReadConfigs(listing, allMeta, readConfigsOut);
                collectInferredTypes(listing, allMeta, inferredTypesOut);
                collectSlimStatistics(listing, allMeta, slimStatsOut);
                listener.onResponse(fold.finish());
            }, e -> failOrDegradeStatsGather(e, listener))
        );
    }

    /**
     * Records each file's stamped resolved read configuration, keyed by path, as the gather walks the listing. The dataset-aggregate
     * promise needs a read configuration PER PATH — a glob's files are not necessarily read alike — and the gather is the only
     * place on the first-file-wins rail where per-file metadata exists.
     */
    private static void collectReadConfigs(FileList listing, List<SourceMetadata> allMeta, Map<String, String> into) {
        int count = Math.min(listing.fileCount(), allMeta.size());
        for (int i = 0; i < count; i++) {
            SourceMetadata meta = allMeta.get(i);
            Map<String, Object> fileMeta = meta == null ? null : meta.sourceMetadata();
            Object shape = fileMeta == null ? null : fileMeta.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY);
            if (shape instanceof String str) {
                into.put(listing.path(i).toString(), str);
            }
        }
    }

    /**
     * Each file's footer-inferred types, keyed by listing path. FIRST_FILE_WINS pins every
     * {@link SchemaReconciliation.FileSchemaInfo#fileSchema} to the anchor, so stamp-time rewrite
     * and unsigned encode need this snapshot to see the file's own type.
     */
    private static void collectInferredTypes(FileList listing, List<SourceMetadata> allMeta, Map<StoragePath, Map<String, DataType>> into) {
        int count = Math.min(listing.fileCount(), allMeta.size());
        for (int i = 0; i < count; i++) {
            SourceMetadata meta = allMeta.get(i);
            if (meta == null || meta.schema() == null || meta.schema().isEmpty()) {
                continue;
            }
            into.put(listing.path(i), attributesToTypeMap(meta.schema()));
        }
    }

    /** File-level counts captured when each harvest was folded. Column maps are already gone. */
    private static void collectSlimStatistics(FileList listing, List<SourceMetadata> allMeta, Map<StoragePath, SourceStatistics> into) {
        int count = Math.min(listing.fileCount(), allMeta.size());
        for (int i = 0; i < count; i++) {
            SourceStatistics stats = SourceStatisticsSerializer.fromSource(allMeta.get(i));
            if (stats != null) {
                into.put(listing.path(i), stats);
            }
        }
    }

    /**
     * Cache-aware gather for {@link #readAndAggregateAllFileStats}. Peeks the schema cache (keyed by path + mtime)
     * for each file so repeated multi-file resolves do not re-read footers, then folds each completion through
     * {@code fold}. Responds with {@code null} if any file cannot be resolved or lacks statistics; cancellation
     * and a circuit-breaker trip are surfaced as failures so they are never masked as partial stats.
     */
    private void readAndAggregateAllFileStatsWithCache(
        FileList listing,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        RunningFileStatsFold fold,
        Map<String, String> readConfigsOut,
        Map<StoragePath, Map<String, DataType>> inferredTypesOut,
        Map<StoragePath, SourceStatistics> slimStatsOut,
        @Nullable String boundReadConfig,
        boolean everyFileNeededForThePromise,
        @Nullable SourceMetadata anchorMetadata,
        long anchorEstimatedBytes,
        ActionListener<Map<String, Object>> listener
    ) {
        gatherPerFile(
            listing,
            storageIdentity,
            secretIdentity,
            config,
            true,
            fold,
            null,
            null,
            boundReadConfig,
            GatherPurpose.STATS_AGGREGATE,
            everyFileNeededForThePromise,
            anchorMetadata,
            anchorEstimatedBytes,
            ActionListener.wrap(allMeta -> {
                collectReadConfigs(listing, allMeta, readConfigsOut);
                collectInferredTypes(listing, allMeta, inferredTypesOut);
                collectSlimStatistics(listing, allMeta, slimStatsOut);
                listener.onResponse(fold.finish());
            }, e -> failOrDegradeStatsGather(e, listener))
        );
    }

    /**
     * Cancellation and a circuit-breaker trip abort the FIRST_FILE_WINS stats gather instead of degrading to
     * partial stats. Other per-file failures still respond {@code null} so the caller marks stats partial.
     * Unwraps a breaker trip because the schema cache wraps loader failures;
     * {@link #mapResolveFailure} unwraps the same way.
     */
    private void failOrDegradeStatsGather(Exception e, ActionListener<Map<String, Object>> listener) {
        if (e instanceof TaskCancelledException) {
            listener.onFailure(e);
            return;
        }
        if (isCancelled()) {
            listener.onFailure(new TaskCancelledException(RESOLUTION_CANCELLED_MESSAGE));
            return;
        }
        if (ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null) {
            listener.onFailure(e);
            return;
        }
        LOGGER.debug(() -> "Failed to read per-file stats, will use partial stats: " + e.getMessage());
        listener.onResponse(null);
    }

    private ExternalSourceMetadata buildUnifiedMetadata(
        SourceMetadata referenceMeta,
        List<DatasetField> unifiedSchema,
        Map<String, Object> queryConfig,
        @Nullable Map<String, Object> aggregatedStats
    ) {
        Map<String, Object> mergedConfig = mergeConfigs(referenceMeta.config(), queryConfig);
        List<DatasetField> schema = List.copyOf(unifiedSchema);
        Map<String, Object> enrichedSourceMetadata;
        if (aggregatedStats != null) {
            // Aggregated stats already contain all the _stats.* keys merged across all files and are
            // authoritative: a column the cross-file merge dropped (e.g. a text column harvested in
            // only some files) must NOT survive via the anchor file's own per-column keys. So strip
            // every _stats.* key from the anchor base before overlaying — overlaying alone would leak
            // the anchor's stale columns, since putAll only overwrites keys the aggregate still has.
            Map<String, Object> base = referenceMeta.sourceMetadata();
            Map<String, Object> merged = new HashMap<>();
            if (base != null) {
                for (Map.Entry<String, Object> entry : base.entrySet()) {
                    if (entry.getKey().startsWith(SourceStatisticsSerializer.STATS_KEY_PREFIX) == false) {
                        merged.put(entry.getKey(), entry.getValue());
                    }
                }
            }
            merged.putAll(aggregatedStats);
            enrichedSourceMetadata = Map.copyOf(merged);
        } else {
            enrichedSourceMetadata = referenceMeta.statistics()
                .map(stats -> SourceStatisticsSerializer.embedStatistics(referenceMeta.sourceMetadata(), stats))
                .orElse(referenceMeta.sourceMetadata());
        }
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return referenceMeta.location();
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return referenceMeta.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return enrichedSourceMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return mergedConfig;
            }
        };
    }

    /**
     * Effective schema resolution for a query or dataset config. An explicit
     * {@code schema_resolution} key wins; otherwise {@link FormatReader#DEFAULT_SCHEMA_RESOLUTION}
     * ({@code first_file_wins}).
     */
    public static FormatReader.SchemaResolution effectiveSchemaResolution(@Nullable Map<String, Object> config) {
        return parseSchemaResolution(config, FormatReader.DEFAULT_SCHEMA_RESOLUTION);
    }

    /**
     * Effective schema resolution for a stored dataset document. An explicit key wins; a cluster-state
     * document that predates persisting the key hydrates as {@link FormatReader.SchemaResolution#UNION_BY_NAME}.
     */
    public static FormatReader.SchemaResolution effectivePersistedSchemaResolution(@Nullable Map<String, Object> datasetSettings) {
        return parseSchemaResolution(datasetSettings, FormatReader.SchemaResolution.UNION_BY_NAME);
    }

    private static FormatReader.SchemaResolution parseSchemaResolution(
        @Nullable Map<String, Object> config,
        FormatReader.SchemaResolution whenMissing
    ) {
        if (config == null) {
            return whenMissing;
        }
        Object value = config.get(CONFIG_SCHEMA_RESOLUTION);
        if (value == null) {
            return whenMissing;
        }
        return FormatReader.SchemaResolution.parse(value.toString());
    }

    private static Map<String, Object> mergeConfigs(
        @Nullable Map<String, Object> metadataConfig,
        @Nullable Map<String, Object> queryConfig
    ) {
        if (metadataConfig == null || metadataConfig.isEmpty()) {
            return queryConfig != null ? queryConfig : Map.of();
        }
        if (queryConfig == null || queryConfig.isEmpty()) {
            return metadataConfig;
        }
        Map<String, Object> merged = new HashMap<>(metadataConfig);
        merged.putAll(queryConfig);
        return merged;
    }

    /**
     * Surfaces the last factory failure after every claiming factory has been tried. A factory
     * {@link RuntimeException} already carries its own status — an {@link IllegalArgumentException} is 400, an
     * {@link ExternalUnavailableException} is 503, an {@link IllegalStateException} is 500 through
     * {@link #mapResolveFailure}'s terminal arm — so it is returned as-is. Wrapping every factory failure in an
     * {@link IllegalArgumentException} made those statuses indistinguishable from a bad request. A checked
     * failure (typically {@link IOException}) is typed as client-caused with the cause chain kept so
     * {@link #mapResolveFailure} can still recover a buried 503/429 from a cache {@code ExecutionException}.
     */
    private static RuntimeException lastFactoryFailure(String path, Exception lastFailure) {
        if (lastFailure instanceof RuntimeException re) {
            return re;
        }
        // Preserve the full cause chain so mapResolveFailure's unwrap arms can still find any
        // status carrier (503, 429, etc.) buried inside it.
        return new IllegalArgumentException(ExternalFailures.rootDetail(lastFailure), lastFailure);
    }

    private SourceMetadata resolveSingleSource(String path, Map<String, Object> config) {
        // Early scheme validation: reject unsupported schemes without loading any plugin factories
        try {
            StoragePath parsed = StoragePath.of(path);
            DataSourceCapabilities capabilities = dataSourceModule.capabilities();
            if (capabilities != null && capabilities.supportsScheme(parsed.scheme()) == false) {
                throw new UnsupportedSchemeException(
                    "Unsupported storage scheme [" + parsed.scheme() + "]. Supported: " + capabilities.supportedSchemesString()
                );
            }
        } catch (UnsupportedSchemeException e) {
            throw e;
        } catch (IllegalArgumentException e) {
            // Path parsing failed -- let the factory iteration handle it
        }

        Exception lastFailure = null;
        List<ExternalSourceFactory> tried = new ArrayList<>(2);
        for (ExternalSourceFactory factory : dataSourceModule.sourceFactories().values()) {
            if (factory.canHandle(path, config) && containsFactoryIdentity(tried, factory) == false) {
                tried.add(factory);
                // Validate outside the try block so a user config error (unknown key) propagates
                // immediately rather than being swallowed as a factory failure and retried against
                // the next factory in the registry. Warnings are buffered, not emitted here: this
                // runs on the metadata-read executor, whose ThreadContext never reaches the client.
                factory.validateConfig(path, config, pendingMetadataWarnings::add);
                try {
                    return factory.resolveMetadata(path, config);
                } catch (Exception e) {
                    if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null || isCancelled()) {
                        throw e;
                    }
                    LOGGER.debug("Factory [{}] claimed path [{}] but failed: {}", factory.type(), path, e.getMessage());
                    lastFailure = e;
                }
            }
        }
        if (lastFailure != null) {
            throw lastFactoryFailure(path, lastFailure);
        }
        throw noReaderError(path);
    }

    /**
     * Builds the failure for a path that no factory claimed. The cause is always format resolution, never a missing
     * storage plugin: {@link #resolveSingleSource} and {@link #resolveSingleSourceAsync} both validate the scheme
     * against {@link DataSourceCapabilities} first, so an unsupported scheme has already failed with its own message
     * by the time we get here. What is left is an object whose extension names no registered format, or which carries
     * no extension to name one with.
     * <p>
     * The message itself is built by {@link FormatReaderRegistry#unreadableObject}, which sources the vocabulary
     * from the registry's own maps — the same maps {@code canHandle} consults, so the advice cannot drift from what
     * actually claims. It is deliberately NOT {@code sourceFactories().keySet()}: that key set aliases the single
     * catch-all file factory under every format name alongside catalog types, so it reads as a handler list while
     * being neither the formats a user may name nor anything they can act on.
     * <p>
     * An {@link IllegalArgumentException}, so this maps to 400 like its sibling {@link UnsupportedSchemeException}.
     */
    private IllegalArgumentException noReaderError(String path) {
        String objectName;
        try {
            objectName = StoragePath.of(path).objectName();
        } catch (IllegalArgumentException e) {
            objectName = "";
        }
        // Only the object name is quoted back: the message reaches users who may not know the storage location.
        return dataSourceModule.formatReaderRegistry().unreadableObject(objectName, objectName);
    }

    /**
     * Async counterpart of {@link #resolveSingleSource}. Performs the cheap scheme validation synchronously (no I/O),
     * then dispatches to the first factory that claims the path via {@link #resolveWithFactory}, falling through to
     * the next candidate on failure exactly like the synchronous path. The async factory read runs on
     * {@link #metadataReadExecutor} so the read's retry backoff aborts on cancellation.
     */
    private void resolveSingleSourceAsync(
        String path,
        @Nullable ListingHint hint,
        Map<String, Object> config,
        ActionListener<SourceMetadata> listener
    ) {
        resolveSingleSourceAsync(path, hint, config, null, listener);
    }

    private NoticeBuffer metadataNotices(@Nullable AnchorSpeculation speculation) {
        return speculation == null ? pendingMetadataWarnings : speculation.warnings;
    }

    private void resolveSingleSourceAsync(
        String path,
        @Nullable ListingHint hint,
        Map<String, Object> config,
        @Nullable AnchorSpeculation speculation,
        ActionListener<SourceMetadata> listener
    ) {
        try {
            StoragePath parsed = StoragePath.of(path);
            DataSourceCapabilities capabilities = dataSourceModule.capabilities();
            if (capabilities != null && capabilities.supportsScheme(parsed.scheme()) == false) {
                listener.onFailure(
                    new UnsupportedSchemeException(
                        "Unsupported storage scheme [" + parsed.scheme() + "]. Supported: " + capabilities.supportedSchemesString()
                    )
                );
                return;
            }
        } catch (UnsupportedSchemeException e) {
            listener.onFailure(e);
            return;
        } catch (IllegalArgumentException e) {
            // Path parsing failed -- let the factory iteration handle it
        }

        List<ExternalSourceFactory> candidates = new ArrayList<>();
        for (ExternalSourceFactory factory : dataSourceModule.sourceFactories().values()) {
            // Config-aware, like the synchronous resolveSingleSource: an explicit `format` names the reader
            // directly, so it must claim a resource whose extension alone says nothing. Every multi-file resolve
            // reaches here, so the path-only form would make `format` a no-op for all of them.
            if (factory.canHandle(path, config) && containsFactoryIdentity(candidates, factory) == false) {
                candidates.add(factory);
            }
        }
        // Buffer the metadata's notices here, where every fresh async resolve passes, so a non-cacheable source (or a
        // node with the cache disabled) delivers them exactly like a cacheable one.
        resolveWithFactory(path, hint, config, candidates, 0, null, speculation, listener.map(meta -> {
            metadataNotices(speculation).addAll(meta.warnings());
            return meta;
        }));
    }

    private static boolean containsFactoryIdentity(List<ExternalSourceFactory> list, ExternalSourceFactory target) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) == target) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tries each claiming factory in order, asynchronously. On a factory failure (sync throw from dispatch or async
     * {@code onFailure}) it records the failure and advances to the next candidate, mirroring the synchronous
     * fall-through in {@link #resolveSingleSource}. When no candidate remains it fails with the last recorded error,
     * or the unreadable-object error if none claimed the path.
     */
    private void resolveWithFactory(
        String path,
        @Nullable ListingHint hint,
        Map<String, Object> config,
        List<ExternalSourceFactory> candidates,
        int index,
        @Nullable Exception lastFailure,
        @Nullable AnchorSpeculation speculation,
        ActionListener<SourceMetadata> listener
    ) {
        if (speculation != null && speculation.io.cancelled()) {
            listener.onFailure(new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE));
            return;
        }
        if (index >= candidates.size()) {
            if (lastFailure != null) {
                listener.onFailure(lastFactoryFailure(path, lastFailure));
                return;
            }
            listener.onFailure(noReaderError(path));
            return;
        }
        ExternalSourceFactory factory = candidates.get(index);
        ActionListener<SourceMetadata> next = ActionListener.wrap(listener::onResponse, e -> {
            if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null
                || isCancelled()
                || (speculation != null && anchorNeedsFallback(speculation, e))) {
                listener.onFailure(e);
                return;
            }
            LOGGER.debug("Factory [{}] claimed path [{}] but failed: {}", factory.type(), path, e.getMessage());
            resolveWithFactory(path, hint, config, candidates, index + 1, e, speculation, listener);
        });
        try {
            // The metered listener starts a planning CPU measurement on whichever thread completes the read (SDK, Netty, or
            // executor), so the continuation is counted and the wait before it is not.
            ActionListener<SourceMetadata> metered = planningCpu.meteredCpu(next);
            factory.resolveMetadataAsync(
                path,
                hint,
                config,
                speculation == null ? metadataReadExecutor : ExternalIoExecutors.preserving(metadataReadExecutor, speculation.io::run),
                metadataNotices(speculation)::add,
                speculation == null ? metered : speculation.io.preserve(metered)
            );
        } catch (Exception e) {
            // A factory that throws synchronously from dispatch (before invoking the listener) must not abort the
            // whole resolve: fall through to the next candidate exactly as the async onFailure path does.
            next.onFailure(e);
        }
    }

    /**
     * File-format inference applies when the first claiming factory is {@link FileSourceFactory},
     * or when nothing claimed (mixed/unrecognized patterns must still fail closed). Connector and
     * catalog factories (Flight, Iceberg, …) keep their own {@code sourceType}.
     */
    private boolean appliesFileDatasetFormat(String path, Map<String, Object> config) {
        for (ExternalSourceFactory factory : dataSourceModule.sourceFactories().values()) {
            if (factory.canHandle(path, config) == false) {
                continue;
            }
            if (factory instanceof FileSourceFactory) {
                return true;
            }
            // Catalog factories (Iceberg) claim extensionless object-store prefixes, including globs
            // and comma lists. Those still list files — keep fail-closed format inference. Connectors
            // (Flight) keep their own sourceType even if the URI looks like a pattern.
            if (GlobExpander.isMultiFile(path) && (factory instanceof ConnectorFactory) == false) {
                return true;
            }
            return false;
        }
        try {
            ExternalSourceFactory byScheme = dataSourceModule.sourceFactories().get(StoragePath.of(path).scheme());
            if (byScheme != null && (byScheme instanceof FileSourceFactory) == false) {
                if (GlobExpander.isMultiFile(path) && (byScheme instanceof ConnectorFactory) == false) {
                    return true;
                }
                return false;
            }
        } catch (IllegalArgumentException ignored) {
            // Not a parseable URI — still a file-pattern problem.
        }
        return true;
    }

    private String fileDatasetFormat(String path, Map<String, Object> config) {
        return FormatNameResolver.datasetFormat(config, path, dataSourceModule.formatReaderRegistry());
    }

    private static Map<String, Object> withImpliedFormat(Map<String, Object> config, String datasetFormat) {
        if (FormatNameResolver.parseExplicitFormat(config == null ? null : config.get(FormatNameResolver.CONFIG_FORMAT)) != null) {
            return config;
        }
        Map<String, Object> copy = config == null || config.isEmpty() ? new HashMap<>() : new HashMap<>(config);
        copy.put(FormatNameResolver.CONFIG_FORMAT, datasetFormat);
        return copy;
    }

    /**
     * Stamps exec {@code sourceType} from the dataset format already computed from the resource
     * pattern, so pushdown and operator-factory dispatch cannot drift to an anchor reader's type.
     */
    private static ExternalSourceMetadata withSourceType(ExternalSourceMetadata metadata, @Nullable String sourceType) {
        if (metadata == null || sourceType == null || sourceType.equals(metadata.sourceType())) {
            return metadata;
        }
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public List<DatasetField> schema() {
                return metadata.schema();
            }

            @Override
            public String sourceType() {
                return sourceType;
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return metadata.sourceMetadata();
            }

            @Override
            public Map<String, Object> config() {
                return metadata.config();
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return metadata.statistics();
            }

            @Override
            public Optional<List<String>> partitionColumns() {
                return metadata.partitionColumns();
            }
        };
    }

    /**
     * Returns a wrapper that delegates everything to {@code metadata} except {@code schema()},
     * which is replaced by the provided schema. Used by the schema-enrichment helpers so each
     * caller doesn't have to spell out a fresh anonymous {@link ExternalSourceMetadata}.
     */
    private static ExternalSourceMetadata withSchema(ExternalSourceMetadata metadata, List<DatasetField> newSchema) {
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public List<DatasetField> schema() {
                return newSchema;
            }

            @Override
            public String sourceType() {
                return metadata.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return metadata.sourceMetadata();
            }

            @Override
            public Map<String, Object> config() {
                return metadata.config();
            }
        };
    }

    /**
     * Returns a wrapper that delegates everything to {@code metadata} except {@code sourceMetadata()},
     * which is enriched with the given extra entries.
     */
    static ExternalSourceMetadata withExtraSourceMetadata(ExternalSourceMetadata metadata, Map<String, Object> extra) {
        Map<String, Object> original = metadata.sourceMetadata();
        Map<String, Object> enriched = original != null ? new HashMap<>(original) : new HashMap<>();
        enriched.putAll(extra);
        Map<String, Object> finalMetadata = Map.copyOf(enriched);
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public List<DatasetField> schema() {
                return metadata.schema();
            }

            @Override
            public String sourceType() {
                return metadata.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return finalMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return metadata.config();
            }
        };
    }

    static ExternalSourceMetadata enrichWithFileCount(ExternalSourceMetadata metadata, int fileCount) {
        return withExtraSourceMetadata(metadata, Map.of(SourceStatisticsSerializer.STATS_FILE_COUNT, (long) fileCount));
    }

    static ExternalSourceMetadata markStatsAsPartial(ExternalSourceMetadata metadata) {
        return withExtraSourceMetadata(metadata, Map.of(SourceStatisticsSerializer.STATS_PARTIAL, Boolean.TRUE));
    }

    static ExternalSourceMetadata enrichSchemaWithPartitionColumns(ExternalSourceMetadata metadata, PartitionMetadata partitionMetadata) {
        return enrichSchemaWithPartitionColumns(metadata, partitionMetadata, null);
    }

    /**
     * Like {@link #enrichSchemaWithPartitionColumns(ExternalSourceMetadata, PartitionMetadata)}, but routes any
     * shadowed-column warning through {@code warningSink} instead of writing to {@code HeaderWarning} directly —
     * see {@link #warnOnShadowedColumns} for why that matters for callers running inside the async resolution chain.
     */
    static ExternalSourceMetadata enrichSchemaWithPartitionColumns(
        ExternalSourceMetadata metadata,
        PartitionMetadata partitionMetadata,
        @Nullable Consumer<String> warningSink
    ) {
        List<DatasetField> originalSchema = metadata.schema();
        Map<String, DataType> partitionColumns = partitionMetadata.partitionColumns();

        Set<String> partitionNames = new LinkedHashSet<>(partitionColumns.keySet());
        List<DatasetField> enrichedSchema = new ArrayList<>();
        // Physical columns dropped because a same-named partition key shadows them. Collected in
        // schema order (deduped) so we can emit one client-facing warning per shadowed column.
        List<String> shadowedColumns = new ArrayList<>();

        for (DatasetField attr : originalSchema) {
            if (partitionNames.contains(attr.name()) == false) {
                enrichedSchema.add(attr);
            } else if (shadowedColumns.contains(attr.name()) == false) {
                // Partition (path-derived) value wins; the physical column is hidden (Spark/DuckDB
                // semantics). The escape hatch to read the physical column is partition_detection: none.
                shadowedColumns.add(attr.name());
            }
        }

        warnOnShadowedColumns(shadowedColumns, warningSink);

        // Per-query nullability: a partition column is non-nullable when no file in the matched
        // fileset has a null value for it. The Hive sentinel __HIVE_DEFAULT_PARTITION__ is decoded
        // to null in PartitionMetadata value rows, so this is precise rather than
        // pessimistic. The same dataset may yield different nullability across globs depending on
        // which files match.
        Set<String> nullableColumns = partitionMetadata.nullablePartitionColumns();

        for (Map.Entry<String, DataType> entry : partitionColumns.entrySet()) {
            String name = entry.getKey();
            DataType type = entry.getValue();
            enrichedSchema.add(DatasetField.value(name, type, nullableColumns.contains(name)));
        }

        ExternalSourceMetadata schemaEnriched = withSchema(metadata, List.copyOf(enrichedSchema));
        if (partitionNames.isEmpty()) {
            return schemaEnriched;
        }
        // Stamp the partition column names into the serialized sourceMetadata. The fileList that carries
        // PartitionMetadata is coordinator-only (ExternalRelation deserializes it to UNRESOLVED), so the data-node
        // fold reads this key instead to safe-miss COUNT(partition_col). Read by
        // SourceStatisticsSerializer.partitionColumnNames (via the partitionColumnNames() accessors on
        // ExternalSourceExec / ExternalRelation, which every node-agnostic consumer goes through).
        Map<String, Object> stampedMetadata = new HashMap<>(schemaEnriched.sourceMetadata());
        stampedMetadata.put(SourceStatisticsSerializer.PARTITION_COLUMNS_KEY, List.copyOf(partitionNames));
        return replaceSourceMetadata(schemaEnriched, Map.copyOf(stampedMetadata));
    }

    /**
     * Warns that a column declared {@code text} is read as {@code keyword} — see
     * {@link DeclaredSchemaResolver#declaredTypeAsRead}, which substitutes rather than failing the query.
     * <p>
     * The bytes match, so what changes is matching: {@code MATCH}/{@code MATCH_PHRASE} do not analyze a
     * {@code keyword} column, {@code MATCH} scores it a flat 1.0 rather than by matched terms, and either function
     * rejects options on it, since both accept options on a runtime-search field only at type {@code TEXT}. The
     * message states the substitution and the fix, re-declaring the column as {@code keyword}.
     * <p>
     * {@code warningSink} rather than {@code HeaderWarning}: buffered onto {@link ExternalSourceResolution} (see
     * {@link #pendingSchemaWarnings}) the message reaches the client through
     * {@code TransportEsqlQueryAction#toResponse} whatever thread {@code resolve} ran on, which is the one route
     * every warning here takes. This one runs synchronously above the {@link #metadataReadExecutor} dispatch, so
     * the racy-context constraint on {@link #warnOnShadowedColumns} does not bind it.
     */
    private static void warnOnSubstitutedDeclaredTypes(
        @Nullable Map<String, DatasetMapping> declaredMappings,
        @Nullable Consumer<String> warningSink
    ) {
        if (declaredMappings == null || declaredMappings.isEmpty()) {
            return;
        }
        // Keyed by resource path, so one dataset contributes an entry per path it expands to. Dedupe by logical
        // column name: a column the user has to fix once is a column named once, and a column name is the only
        // thing unambiguous from here — hence no dataset name in the message.
        Map<String, DeclaredSchemaResolver.Substitution> substituted = new LinkedHashMap<>();
        for (DatasetMapping mapping : declaredMappings.values()) {
            for (DeclaredSchemaResolver.Substitution s : DeclaredSchemaResolver.substitutions(mapping)) {
                substituted.putIfAbsent(s.column(), s);
            }
        }
        if (substituted.isEmpty()) {
            return;
        }
        // The read side is `keyword` for every substitution `noText` can make; the declared side is named so the
        // line a user reads first carries the type they have to go and change.
        Set<String> declaredTypes = new LinkedHashSet<>();
        for (DeclaredSchemaResolver.Substitution s : substituted.values()) {
            declaredTypes.add("[" + s.declared().typeName() + "]");
        }
        SkipWarnings warnings = new SkipWarnings(
            "Columns declared as " + String.join(", ", declaredTypes) + " are read as [keyword]; declare them as [keyword]",
            warningSink
        );
        for (DeclaredSchemaResolver.Substitution s : substituted.values()) {
            warnings.add(
                "column [" + s.column() + "] is declared [" + s.declared().typeName() + "] and is read as [" + s.read().typeName() + "]"
            );
        }
    }

    /**
     * Emits one client-facing response-header WARN per physical column that a same-named Hive
     * partition key shadows. Shadowing follows Spark (SPARK-27356) and DuckDB: the partition
     * (path-derived) value wins and the physical column is hidden. The warning lets clients notice
     * silent data substitution and points at the {@code partition_detection: none} escape hatch.
     * <p>
     * Delegates to {@link SkipWarnings}, which emits the summary once on the first detail. Every
     * caller reachable from {@link #resolve}'s async schema-resolution chain (which runs on
     * {@link #metadataReadExecutor}, not the originating request thread) MUST pass a non-null
     * {@code warningSink} — e.g. {@code pendingSchemaWarnings::add} — so the message is buffered
     * onto {@link ExternalSourceResolution} at resolve completion (see {@link #pendingSchemaWarnings})
     * and later emitted by {@code TransportEsqlQueryAction#toResponse}. Do not re-add a
     * resolve-time {@code HeaderWarning} flush: that write is discarded when
     * {@code ContextPreservingActionListener} closes (elastic/elasticsearch#153780). A
     * direct-to-{@code HeaderWarning} write (passing {@code null}) is only safe for callers that
     * are themselves already on a thread whose response headers feed the client, e.g. tests
     * exercising this method directly on the test thread. A no-op when nothing is shadowed.
     */
    private static void warnOnShadowedColumns(List<String> shadowedColumns, @Nullable Consumer<String> warningSink) {
        if (shadowedColumns.isEmpty()) {
            return;
        }
        SkipWarnings warnings = new SkipWarnings(
            "Columns named like a partition key are read from the path, not the file; set [partition_detection] to [none] to read the file",
            warningSink
        );
        for (String name : shadowedColumns) {
            warnings.add("column [" + name + "]: also a partition key");
        }
    }

    private static boolean isDeclaredSchema(@Nullable DatasetMapping declaredMapping) {
        return declaredMapping != null
            && declaredMapping.mappings() != null
            && declaredMapping.mappings().dynamic() == DatasetMapping.Dynamic.FALSE;
    }

    private static Set<String> declaredTypeColumnsOf(@Nullable DatasetMapping declaredMapping) {
        DatasetMapping.Mappings mappings = declaredMapping == null ? null : declaredMapping.mappings();
        return mappings == null ? Set.of() : Set.copyOf(mappings.properties().keySet());
    }

    /**
     * Declared-type columns as the physical file names {@link #aggregateFileStatistics} sees on
     * each file's schema. {@link #declaredTypeColumnsOf} is logical; a {@code path} rename is
     * applied here so membership matches the harvest. {@link DeclaredReadSpec} keeps the logical
     * set; {@link FileSourceFactory} physicalizes that copy at read time.
     */
    static Set<String> physicalDeclaredTypeColumnsOf(@Nullable DatasetMapping declaredMapping) {
        Set<String> logical = declaredTypeColumnsOf(declaredMapping);
        if (logical.isEmpty()) {
            return logical;
        }
        Map<String, String> renames = DeclaredSchemaResolver.renameMap(declaredMapping);
        if (renames.isEmpty()) {
            return logical;
        }
        Set<String> physical = new HashSet<>(logical.size());
        for (String col : logical) {
            physical.add(PhysicalNames.translate(col, renames));
        }
        return Set.copyOf(physical);
    }

    /**
     * The typed read-instructions a declared mapping produces for the data node: the logical&rarr;physical column
     * renames of a {@code path} move and per-column date parse-patterns (keyed by
     * logical column name). {@link DeclaredReadSpec#NONE} when there is no mapping or it declares none of these. Built
     * once per path in {@link #resolve} and carried on the {@code ResolvedSource}.
     */
    private static DeclaredReadSpec declaredReadSpecOf(@Nullable DatasetMapping declaredMapping) {
        Map<String, String> renames = DeclaredSchemaResolver.renameMap(declaredMapping);
        DatasetMapping.Mappings mappings = declaredMapping == null ? null : declaredMapping.mappings();
        Map<String, String> dateFormats = Map.of();
        // Every mapped field carries an explicit declared type (DatasetFieldMapping requires it), so the mapping's
        // logical column names ARE the declared-type columns — the ones licensed to coerce (incl. narrow) toward their
        // target at read time. Keyed by LOGICAL name; FileSourceFactory physicalizes them via renames.
        Set<String> declaredTypeColumns = declaredTypeColumnsOf(declaredMapping);
        if (mappings != null) {
            Map<String, String> collected = new HashMap<>();
            for (Map.Entry<String, DatasetFieldMapping> e : mappings.properties().entrySet()) {
                String format = e.getValue().format();
                if (format != null) {
                    // Keyed by the LOGICAL column name; FileSourceFactory physicalizes the keys via renames.
                    collected.put(e.getKey(), format);
                }
            }
            dateFormats = collected;
        }
        // The one place the reading mode is read: it selects the schema's PROVENANCE and is consumed here, never
        // travelling. A strict schema is a DECLARED claim about the file (bind by name, report absent columns);
        // a dynamic schema was INFERRED from the file, so position already equals physical position. Every downstream
        // read-time decision keys on the provenance the data node receives, not on the mode.
        SchemaProvenance provenance = isDeclaredSchema(declaredMapping) ? SchemaProvenance.DECLARED : SchemaProvenance.INFERRED;
        return DeclaredReadSpec.of(renames, dateFormats, declaredTypeColumns, provenance);
    }

    /**
     * Strict single-file resolution: the declared mapping is the entire schema, so text formats need no inference — the
     * declaration is content-independent and only the file's size/mtime is read (for split planning, the same data-read
     * requirement the inferred path has). Columnar formats are the one exception:
     * {@link #rejectStrictColumnarUncoercibleTypes} reads the footer (cached) to validate the declared types against
     * the file's own — a coercible pair (e.g. {@code int64} declared {@code datetime}) is coerced by the reader at
     * decode time, an uncoercible one fails loud rather than yielding silent nulls. Both the user-facing output and the
     * per-file schema carry the declared <b>logical</b> names (identity column mapping); a {@code path} rename is
     * applied to physical only at
     * the reader boundary via {@link PhysicalNames}, so the operator and reconciliation stay in logical space.
     */
    private ExternalSourceResolution.ResolvedSource resolveStrictSingleFile(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        DatasetMapping declaredMapping,
        String sourceType
    ) throws Exception {
        // Length and mtime from the file-metadata cache, or a probe past its window, as on the inferred rail.
        // Strict resolution reads no file body, so they are the only per-query object metadata it needs.
        FileMetadata meta = fileMetadataOf(storagePath, provider, storageIdentity);
        StorageEntry storageEntry = new StorageEntry(storagePath, meta.length(), Instant.ofEpochMilli(meta.mtimeMillis()), meta.version());
        FileList singletonList = GlobExpander.detectedFileListOf(List.of(storageEntry), path, PartitionConfig.fromConfig(config));
        pendingListingWarnings.addAll(singletonList.listingWarnings());
        emitPartitionTypesNotices(singletonList, config);
        // Declared mapping is the whole schema, in LOGICAL names; a `path` rename is applied at the reader, so the
        // operator (and file schema) work purely in logical names.
        DeclaredSchemaResolver.checkDeclaredWidth(declaredMapping, schemaMaxFields(config));
        List<DatasetField> logicalSchema = DeclaredSchemaResolver.declaredAttributes(declaredMapping);
        FormatNameResolver.rejectConflictingObjectFormat(storagePath, sourceType, dataSourceModule.formatReaderRegistry());
        // Cheap no-I/O guard first (partition collision), then the columnar coercibility check which reads
        // this file's footer (cached when the provider is).
        rejectDeclaredMappingViolations(singletonList.partitionMetadata(), declaredMapping);
        long mtimeMillis = meta.mtimeMillis();
        String version = meta.version();
        Set<String> multivaluedColumns = rejectStrictColumnarUncoercibleTypes(
            sourceType,
            provider,
            storageIdentity,
            secretIdentity,
            storagePath,
            mtimeMillis,
            version,
            config,
            declaredMapping
        );
        ExternalSourceMetadata extMetadata = strictSingleFileMetadata(
            path,
            storagePath,
            provider,
            storageIdentity,
            secretIdentity,
            config,
            declaredMapping,
            logicalSchema,
            sourceType,
            mtimeMillis,
            version,
            multivaluedColumns
        );
        PartitionMetadata partitionMetadata = singletonList.partitionMetadata();
        if (partitionMetadata != null && partitionMetadata.isEmpty() == false) {
            extMetadata = enrichSchemaWithPartitionColumns(extMetadata, partitionMetadata, pendingSchemaWarnings::add);
        }
        // Strict declares the whole schema, so no per-file footer statistics were harvested. Partition
        // attributes are extra on the coordinator schema, not in the mapping — identity over declared width,
        // same as resolveStrictMultiFile.
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = singleEntrySchemaMap(storagePath, logicalSchema, null);
        return new ExternalSourceResolution.ResolvedSource(extMetadata, singletonList, schemaMap);
    }

    /**
     * Builds the strict single-file source metadata, warming the ungrouped-{@code COUNT(*)} metadata fast path for
     * footerless text. Strict resolution reads no file body, so it cannot harvest the row-count itself; instead it seeds
     * a schema-cache entry (keyed by its declaredStrict component) that the first query's data-node stats
     * capture enriches with the row-count, so query 2+ folds {@code COUNT(*)} to a {@code LocalSourceOperator} instead
     * of re-scanning + type-coercing every declared column.
     * <p>
     * The stats cache is keyed by file+config, NOT by the declared schema, so one entry can be shared by datasets that
     * declare the same file's columns differently (strict-vs-strict under the marker, or strict-vs-inferred via the
     * schema-agnostic reconcile). Two guards keep the served row-count VALUE correct — a shared entry never serves a
     * declaration-DEPENDENT statistic to a foreign declaration:
     * <ul>
     *   <li>the returned schema is always the declaration ({@code logicalSchema}), never the entry's, and only the
     *       ROW-COUNT is served back ({@link #rowCountOnlyStats} strips the per-column {@code _stats.columns.*}). A
     *       column MIN/MAX value depends on the declared column type (numeric vs lexicographic order), so it is never
     *       folded from a possibly differently-declared harvest — strict MIN/MAX re-scans instead of warming;</li>
     *   <li>the row-count is served only under a {@link ErrorPolicy.Mode#FAIL_FAST} error policy — the one policy
     *       where a SUCCESSFUL scan's row-count equals the physical record count for ANY declaration (any structural
     *       error, e.g. a malformed record, aborts the query before publish, and a declared read's row-width limit is
     *       the FILE's own width, never the declaration's, so no row is lost to how many columns the declaration
     *       happens to name). Under
     *       {@code skip_row} or {@code null_field} a committed count is a survivor count, not guaranteed to be the
     *       physical record count, so it may not be shared across declarations;
     *       {@link #warmsRowCountSafely} keeps those off the warm path — they re-scan, still returning the correct
     *       count.</li>
     * </ul>
     * The two guards make the served row-count a correct NUMBER for every declaration, and for every DECLARED
     * reader its own answer. One direction is not covered and is disclosed below. An earlier revision of this
     * javadoc disclosed a different residual here, which does not exist: a strict dataset
     * declaring FEWER columns than the file was believed to ERROR on {@code COUNT(*)} under {@code FAIL_FAST}
     * (rows overflowing the declared width), which a foreign declaration's warm count would then mask. The premise
     * is false: a DECLARED schema binds by name, and the row-width limit it carries is the FILE's own column count,
     * never the declaration's ({@code CsvFormatReader#initProjection} takes the bound from the bound file's header,
     * or lifts it entirely for a headerless file, which supplies no width) — so declaring FEWER columns than the file
     * does not shrink how wide a row may be, and no row overflows a narrower declaration. A declared column the file
     * lacks null-fills with a warning, and declared-type/date-pattern conversion touches
     * only projected columns, of which an ungrouped {@code COUNT(*)} has none. NDJSON binds by key with no width
     * concept. So a narrower strict declaration's own {@code COUNT(*)} commits the physical record count — the same
     * number the shared entry serves — and the file+config-shared entry is exact for the one statistic it serves.
     * <p>
     * The direction that IS open runs the other way, and is a pre-existing property of the {@code FAIL_FAST}
     * licence rather than anything this identity introduces. It exists only for HEADERLESS files. A headered file binds
     * by its own header whatever the schema's provenance, and bounds rows by that header's width, so a declared and an
     * inferred read of it abort on the same rows. A headerless file binds differently by provenance: an inferred read is
     * bound positionally and carries a row-width tripwire set by the PINNED schema's width, so a file whose later rows
     * are wider than that aborts on {@code COUNT(*)} when read that way, while a declared read of the same file+config
     * carries no width bound at all and completes, commits the physical count, and stamps it
     * read-configuration-independent; the entry matches on path, mtime and config fingerprint, so the licence carries
     * that count back to the positional reader, which then answers where its own scan errors. A masked abort, not a
     * wrong number, and it flaps with cache state. Withdrawing the licence would close it and stop every strict dataset
     * warming; scoping it to the binding mode that produced the count
     * would close it without that cost, and is the shape of the fix if this is ever worth closing.
     * File-typed (columnar) formats are excluded: they already warm via split-discovery per-split stats, and the strict
     * columnar coercibility check seeds a physical-schema entry under the inferred key. The non-cacheable branch (e.g.
     * HTTP, no stable mtime) keeps the stat-less metadata: there is nothing to warm from. Warming MIN/MAX and the
     * multi-file glob correctly needs the declared schema woven into the cross-node stats fingerprint — which is what the
     * read-configuration component now does. Two limits remain on this rail regardless: the columnar exclusion
     * above, and {@link #rowCountOnlyStats}, which strips per-column stats so MIN/MAX never warms here at all.
     */
    private ExternalSourceMetadata strictSingleFileMetadata(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config,
        DatasetMapping declaredMapping,
        List<DatasetField> logicalSchema,
        String sourceType,
        long mtimeMillis,
        @Nullable String version,
        Set<String> multivaluedColumns
    ) throws Exception {
        if (isCacheable(provider) && FILE_TYPED_FORMATS.contains(sourceType) == false && warmsRowCountSafely(sourceType, config)) {
            SchemaCacheKey schemaKey = SchemaCacheKey.build(
                storagePath.toString(),
                mtimeMillis,
                version,
                datasetIdentity(storagePath.objectName(), storageIdentity, secretIdentity, storageConfig(config)),
                true
            );
            // Seed the identity — mtime, config fingerprint, read configuration; the row-count is absent until the
            // first query's data node harvests
            // it (reconcileSourceStats matches on those two + the path, then files the measurement to the
            // statistics store under the read that produced it). Store no connector config (Map.of()): the inferred
            // text rail stores none either, and a cached value has no reason to retain the dataset's credentials,
            // whatever the key separates. buildMetadataFromCache re-merges the
            // live query config on read. Build the seed inside the loader so deriving its identity runs only on a
            // cache MISS, not on every (mostly warm) resolve.
            SchemaCacheEntry entry = cacheService.getOrComputeSchema(
                schemaKey,
                k -> SchemaCacheEntry.from(
                    logicalSchema,
                    sourceType,
                    path,
                    Map.of(
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtimeMillis,
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        formatConfigIdentity(storagePath.objectName(), storageConfig(config)),
                        // Seed the read configuration too, from the declaration this entry was minted for. Without it the seed
                        // would carry no read configuration while every harvest carries one, so the first contribution would match
                        // nothing and the strict warm rail would die silently.
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        ReadConfigFingerprint.of(logicalSchema, declaredReadSpecOf(declaredMapping))
                    ),
                    Map.of()
                )
            );
            // Schema stays the declaration; serve ONLY the (declaration-independent) row-count, never per-column stats.
            // Same as the inferred rail: the measurements live at their own address. rowCountOnlyStats below
            // then keeps this rail serving only the declaration-independent row count, never per-column stats.
            ExternalSourceMetadata full = buildMetadataFromCache(
                entry,
                logicalSchema,
                config,
                cachedStatistics(schemaKey, entry, readConfigStampOf(entry)),
                null
            );
            return replaceSourceMetadata(full, rowCountOnlyStats(full.sourceMetadata()));
        }
        return wrapAsExternalSourceMetadata(
            new SimpleSourceMetadata(
                logicalSchema,
                sourceType,
                path,
                null,
                null,
                SourceStatisticsSerializer.stampMultivaluedColumns(Map.of(), multivaluedColumns),
                null
            ),
            config,
            declaredReadSpecOf(declaredMapping)
        );
    }

    /**
     * Returns {@code sourceMetadata} without any per-column statistic ({@code _stats.columns.*}). A strict dataset
     * shares its file+config cache entry with other declarations of the same file, so it may fold back only the
     * declaration-independent row-count; a per-column MIN/MAX — whose value depends on the declared column type — must
     * be re-scanned rather than served from a foreign declaration's harvest. Returns the input unchanged when it has no
     * per-column keys (the common cold path).
     */
    private static Map<String, Object> rowCountOnlyStats(Map<String, Object> sourceMetadata) {
        return withoutKeys(sourceMetadata, k -> k.startsWith(SourceStatisticsSerializer.STATS_COL_PREFIX));
    }

    /**
     * True when a successful scan's row-count is INDEPENDENT of the declared schema, so it is safe to serve from a
     * file+config-shared cache entry. This holds only under a {@link ErrorPolicy.Mode#FAIL_FAST} policy: any
     * structural error (e.g. a malformed record) aborts the query before publish, and a declared read's row-width
     * limit is the FILE's own width rather than the declaration's, so a committed {@code FAIL_FAST} row-count equals
     * the physical record count for any declaration. Under {@link ErrorPolicy.Mode#SKIP_ROW} or {@link ErrorPolicy.Mode#NULL_FIELD}
     * rows can be dropped (the CSV reader drops a structurally-malformed row even under NULL_FIELD), so a committed
     * count is a survivor count; only {@code FAIL_FAST} guarantees the physical record count, and lenient reads
     * conservatively stay off the shared warm path. Resolved through {@link ErrorPolicy#fromConfig} against the reader's own default so
     * it is format-agnostic (and catches the implicit {@code SKIP_ROW} a bare {@code max_errors} selects).
     */
    private boolean warmsRowCountSafely(String sourceType, Map<String, Object> config) {
        // The warm decision is an optimization and must NOT introduce a plan-time failure. An invalid error policy
        // (e.g. error_mode=bogus, or fail_fast + a budget) is left for the data node's operator factory to reject at
        // scan time — exactly as it was before this warm path existed — so a query that prunes the scan away (e.g.
        // LIMIT 0) still succeeds rather than erroring during resolution. Conservatively do not warm.
        ErrorPolicy policy = effectiveErrorPolicy(sourceType, config);
        return policy != null && policy.isStrict();
    }

    /**
     * The {@link ErrorPolicy} a read of {@code sourceType} under {@code config} runs with, resolved against the
     * reader's own default; {@code null} when {@code config} states an invalid policy, which the data node rejects.
     */
    @Nullable
    private ErrorPolicy effectiveErrorPolicy(String sourceType, Map<String, Object> config) {
        FormatReader reader = dataSourceModule.formatReaderRegistry().findByName(sourceType);
        ErrorPolicy defaultPolicy = reader != null ? reader.defaultErrorPolicy() : ErrorPolicy.STRICT;
        try {
            return ErrorPolicy.fromConfig(config, defaultPolicy);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * Strict multi-file resolution: the declared mapping is the entire schema for every file, so text formats need only
     * the glob listed — no per-file metadata reads. Columnar formats are the one exception:
     * {@link #rejectStrictColumnarUncoercibleTypes} reads one anchor file's footer (cached) to validate the declared
     * types (coercible pairs are coerced by the reader at decode time). Each file resolves to the declared schema
     * (identity mapping).
     */
    private void resolveStrictMultiFileAsync(
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable FolderRangePredicate folderRange,
        Map<String, Object> config,
        boolean cacheable,
        DatasetMapping declaredMapping,
        ResolutionDemand demand,
        String sourceType,
        ListingExtents extents,
        int hiveStatsSampleSize,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        // Strict multi-file still does the same glob listing as the inferred path — record it as discovery too, so
        // strict resolutions are not invisible in the discovery telemetry (mirrors resolveMultiFileSource).
        long discoveryStartNanos = System.nanoTime();
        // A declaration is read from no file, so this listing does not pin schema. It still
        // counts files, derives partition columns, and opens one coercibility check — and those
        // answers follow the query's filters, same as inferred FFW. #160485 withheld hints here;
        // a hive day would list the year. A non-uniform tree can hide a partition key that only
        // exists outside the filter.
        ActionListener<FileList> listingListener = ActionListener.wrap(
            listing -> completeStrictMultiFile(
                listing,
                path,
                storagePath,
                provider,
                storageIdentity,
                secretIdentity,
                hints,
                config,
                declaredMapping,
                demand,
                sourceType,
                discoveryStartNanos,
                listener
            ),
            listener::onFailure
        );
        listMultiFileAsync(
            path,
            storagePath,
            provider,
            storageIdentity,
            secretIdentity,
            hints,
            folderRange,
            config,
            cacheable,
            extents,
            hiveStatsSampleSize,
            demand,
            listingListener
        );
    }

    /**
     * Completes a strict schema-discovery resolution without listing storage when {@code partition_detection} is
     * {@code none} (no {@code partition_types} configured), so both the declared schema and the empty partition
     * set are statically known.
     * <p>
     * Static validation and notices still run ({@link DeclaredSchemaResolver#checkDeclaredWidth},
     * {@link FormatNameResolver#rejectConflictingResourceFormats}, and {@link #emitPartitionSpecNotices}). Because
     * remote listing is skipped, these schema-only queries waive remote empty-glob ({@code no files matched})
     * errors, per-listed-file format conflict checks, and remote listing reachability checks beyond provider
     * construction. Stats are marked partial so the zero file count is never treated as an authoritative count.
     */
    private void resolveStrictWithoutListing(
        String path,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> fileConfig,
        DatasetMapping declaredMapping,
        String sourceType,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        try {
            emitPartitionSpecNotices(FileList.EMPTY, hints, fileConfig, declaredMapping);
            DeclaredSchemaResolver.checkDeclaredWidth(declaredMapping, schemaMaxFields(fileConfig));
            List<DatasetField> logicalSchema = DeclaredSchemaResolver.declaredAttributes(declaredMapping);
            rejectDeclaredMappingViolations(PartitionMetadata.EMPTY, declaredMapping);
            ExternalSourceMetadata extMetadata = wrapAsExternalSourceMetadata(
                new SimpleSourceMetadata(logicalSchema, sourceType, path),
                fileConfig,
                declaredReadSpecOf(declaredMapping)
            );
            extMetadata = enrichWithFileCount(extMetadata, 0);
            extMetadata = markStatsAsPartial(extMetadata);
            listener.onResponse(new ExternalSourceResolution.ResolvedSource(extMetadata, FileList.EMPTY, Map.of()));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Post-listing continuation for {@link #resolveStrictMultiFileAsync}: builds the resolved source from the
     * already-fetched listing. Runs on whatever thread delivered the listing; all failures route to the listener.
     */
    private void completeStrictMultiFile(
        FileList listing,
        String path,
        StoragePath storagePath,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Map<String, Object> config,
        DatasetMapping declaredMapping,
        ResolutionDemand demand,
        String sourceType,
        long discoveryStartNanos,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        try {
            pendingListingWarnings.addAll(listing.listingWarnings());
            emitPartitionSpecNotices(listing, hints, config, declaredMapping);
            recordDiscovery(listing, discoveryStartNanos, storagePath.scheme(), effectiveSchemaResolution(config));
            chargeListingPlanning(listing);
            if (listing.fileCount() == 0) {
                listener.onFailure(noFilesMatched(path, listing, config));
                return;
            }

            // Declared mapping is the whole schema, in LOGICAL names; a `path` rename is applied at the reader, so the
            // operator (and file schema) work purely in logical names.
            DeclaredSchemaResolver.checkDeclaredWidth(declaredMapping, schemaMaxFields(config));
            List<DatasetField> logicalSchema = DeclaredSchemaResolver.declaredAttributes(declaredMapping);
            FormatNameResolver.rejectConflictingListedFormats(listing, sourceType, dataSourceModule.formatReaderRegistry());

            // Partition columns are path-derived (no file I/O), so strict mode surfaces them exactly like the inferred
            // path does. One divergence: the inferred path SHADOWS a physical column that collides with a partition key
            // (partition wins, Spark/DuckDB semantics), but under strict the declaration drives the reader's file schema,
            // so silently dropping a declared column could silently mis-bind reads.
            // A declared column colliding with a partition key is rejected instead: partition columns need no declaring.
            // Cheap no-I/O guard first (partition collision); strict skips only rejectUncoercibleFileTypedRetypes against
            // the unified schema, which needs an inferred schema strict never reads — the anchor-footer check below covers it.
            PartitionMetadata partitionMetadata = listing.partitionMetadata();
            rejectDeclaredMappingViolations(partitionMetadata, declaredMapping);
            // Then the columnar coercibility check, which reads the anchor footer — re-check cancellation first, as a wide
            // glob's listing above can be slow (mirrors resolveMultiFileSource's pre-footer re-check).
            throwIfCancelled();
            // Skipped when nothing will be read: this opens a file to catch a declared type a columnar reader would
            // null out instead of failing on, and a query that discards every row never performs that cast. It only
            // throws, never alters the schema, and every query that reads rows still runs it. The footer read is
            // async: this may be running on a listing thread, which must not block on a read that pool also serves.
            final PartitionMetadata finalPartitionMetadata = partitionMetadata;
            ActionListener<Set<String>> footerChecked = ActionListener.wrap(
                multivaluedColumns -> finishStrictMultiFile(
                    listing,
                    path,
                    config,
                    declaredMapping,
                    sourceType,
                    logicalSchema,
                    finalPartitionMetadata,
                    multivaluedColumns,
                    listener
                ),
                listener::onFailure
            );
            if (demand.isSchemaDiscovery()) {
                footerChecked.onResponse(Set.of());
            } else {
                rejectStrictColumnarUncoercibleTypesAsync(
                    sourceType,
                    provider,
                    storageIdentity,
                    secretIdentity,
                    listing.path(0),
                    new ListingHint(listing.size(0), listing.lastModifiedMillis(0), 1, listing.version(0)),
                    config,
                    declaredMapping,
                    footerChecked
                );
            }
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /** The part of strict multi-file resolution that needs no I/O: builds the resolved source from the checked listing. */
    private void finishStrictMultiFile(
        FileList listing,
        String path,
        Map<String, Object> config,
        DatasetMapping declaredMapping,
        String sourceType,
        List<DatasetField> logicalSchema,
        @Nullable PartitionMetadata partitionMetadata,
        Set<String> multivaluedColumns,
        ActionListener<ExternalSourceResolution.ResolvedSource> listener
    ) {
        try {
            ExternalSourceMetadata extMetadata = wrapAsExternalSourceMetadata(
                new SimpleSourceMetadata(
                    logicalSchema,
                    sourceType,
                    path,
                    null,
                    null,
                    SourceStatisticsSerializer.stampMultivaluedColumns(Map.of(), multivaluedColumns),
                    null
                ),
                config,
                declaredReadSpecOf(declaredMapping)
            );
            extMetadata = enrichWithFileCount(extMetadata, listing.fileCount());
            if (listing.isTruncated() || listing.isInferenceAnchor()) {
                // The count is a floor, not the dataset's total. The inferred rail marks it in completeFirstFileWins;
                // the two rails build their metadata separately, so there is no shared site.
                extMetadata = markStatsAsPartial(extMetadata);
            }
            if (partitionMetadata != null && partitionMetadata.isEmpty() == false) {
                extMetadata = enrichSchemaWithPartitionColumns(extMetadata, partitionMetadata, pendingSchemaWarnings::add);
            }

            // Every entry holds the same value and only the key differs, so build it once. Composing an identical
            // FileSchemaInfo per file made a fully-declared schema cost time proportional to the file count.
            // FileSchemaInfo is a record, so sharing one instance across every key is safe.
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
            if (logicalSchema == null || logicalSchema.isEmpty()) {
                schemaMap = Map.of();
            } else {
                // Strict reads only the anchor's footer for the coercibility check, so no file has harvested statistics.
                SchemaReconciliation.FileSchemaInfo declaredInfo = new SchemaReconciliation.FileSchemaInfo(
                    new ExternalSchema(logicalSchema),
                    new ColumnMapping(identityMapping(logicalSchema.size()), null),
                    null
                );
                schemaMap = Maps.newHashMapWithExpectedSize(listing.fileCount());
                for (int i = 0; i < listing.fileCount(); i++) {
                    schemaMap.put(listing.path(i), declaredInfo);
                }
            }
            listener.onResponse(new ExternalSourceResolution.ResolvedSource(extMetadata, listing, schemaMap));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Formats whose readers emit blocks in the FILE's own types (self-typed / columnar) rather than parsing text into
     * whatever type the schema requests. For these, a declared retype only works when the reader can coerce the
     * physical type into the declared one at decode time ({@link DeclaredTypeCoercions#supports}); any other pair
     * would fail deep in the engine with a block type mismatch — or worse, silently read as {@code null} — so it is
     * rejected at resolution instead. Text formats (CSV/TSV/NDJSON) parse into the declared type, so they are absent.
     * <p>
     * Two checks gate on this set: {@link #rejectStrictColumnarUncoercibleTypes} and the non-strict
     * {@link #rejectUncoercibleFileTypedRetypes}. Removing an entry silently disables both for that format; adding a
     * columnar reader without adding its {@code formatName()} here lets a declared retype slip through unvalidated.
     * {@code ExternalSourceResolverTests#testFileTypedFormatsGatesColumnarRejects} pins the membership so either drift
     * is a test failure.
     * TODO: this classification belongs on the {@code FormatReader} SPI (a capability method) — move it there with the
     * typed DeclaredReadSpec carrier; a single documented constant beats threading a new SPI method for two formats.
     */
    static final Set<String> FILE_TYPED_FORMATS = Set.of("parquet", "orc");

    /**
     * The file-typed formats whose readers implement declared-type coercion in their decode paths
     * ({@link DeclaredTypeCoercions}). Pinned alongside {@link #FILE_TYPED_FORMATS} by
     * {@code ExternalSourceResolverTests#testFileTypedFormatsGatesColumnarRejects}.
     */
    static final Set<String> COERCING_FILE_TYPED_FORMATS = Set.of("parquet", "orc");

    /**
     * Whether the schema this read produced is a <em>complete</em> column list — every column in the source is named —
     * or a <em>sample-derived</em> one that may omit sparse or late-appearing columns.
     * <p>
     * File-typed formats (Parquet, ORC) derive their schema from the file footer, which is authoritative: every column
     * the file contains is listed. CSV and TSV with a header row are complete for the same reason — the header names
     * every column regardless of whether any sampled row carries a value. NDJSON and headerless CSV/TSV build their
     * column set from a bounded prefix of records; a column whose first non-null value sits past the sample window is
     * absent from the inferred schema even though the data has it.
     * <p>
     * A declared column absent from either reads null with a warning, as it does under {@code dynamic: false}: the
     * source does not carry it, and nothing failed to read. Completeness decides only who says so: absent from a
     * complete schema, the column is known missing from the file(s) the schema was built from, so resolution warns
     * too (a query that never reads the column still learns of it); absent from a sample-derived one it may simply
     * be sparse, and only the readers can tell.
     * <p>
     * {@code header_row} defaults to {@code true} for CSV/TSV, so an absent key means complete.
     */
    private static boolean isSchemaComplete(String sourceType, Map<String, Object> config) {
        if (FILE_TYPED_FORMATS.contains(sourceType)) {
            return true;
        }
        if ("csv".equals(sourceType) || "tsv".equals(sourceType)) {
            Object v = config != null ? config.get("header_row") : null;
            return v == null || Boolean.TRUE.equals(v) || "true".equalsIgnoreCase(String.valueOf(v));
        }
        if ("ndjson".equals(sourceType)) {
            // Derives column list from a bounded sample prefix; a sparse field absent from the sample
            // may still exist in later records.
            return false;
        }
        // Unknown future format types default to complete: a missing declared column is reported at resolution
        // as well as by the reader.
        return true;
    }

    /**
     * The declaration-vs-source violations detectable without reading file content: a declared column colliding with a
     * hive partition key. Every declaration resolution path (strict single/multi and the non-strict overlay) funnels
     * through this one guard so enforcement stays uniform and a future path cannot silently skip a check. The
     * type-vs-file checks ({@link #rejectUncoercibleFileTypedRetypes}, {@link #rejectStrictColumnarUncoercibleTypes})
     * live apart because they need a physical schema this no-I/O guard never reads.
     */
    private static void rejectDeclaredMappingViolations(@Nullable PartitionMetadata partitionMetadata, DatasetMapping declaredMapping) {
        rejectDeclaredPartitionCollision(partitionMetadata, declaredMapping);
    }

    /**
     * Rejects a declared column that collides with a hive partition key, for BOTH strict and non-strict declarations. A
     * partition column is path-derived (the partition value is the same for every row of a file) and needs no declaring;
     * declaring one either conflicts with the declared schema's by-name binding (strict) or overlays/retypes the partition
     * attribute against the value the injector stamps with the partition's own type (non-strict) — a silent misbind
     * either way. Checks both the declared logical name and its {@code path} physical, since the shadowed physical
     * column is the partition value too. No-op when the dataset is not partitioned.
     */
    private static void rejectDeclaredPartitionCollision(PartitionMetadata partitionMetadata, DatasetMapping declaredMapping) {
        if (partitionMetadata == null || partitionMetadata.isEmpty() || declaredMapping == null || declaredMapping.mappings() == null) {
            return;
        }
        Map<String, DataType> partitionColumns = partitionMetadata.partitionColumns();
        for (Map.Entry<String, DatasetFieldMapping> e : declaredMapping.mappings().properties().entrySet()) {
            String logical = e.getKey();
            String physical = e.getValue().path() != null ? e.getValue().path() : logical;
            if (partitionColumns.containsKey(logical) || partitionColumns.containsKey(physical)) {
                throw new IllegalArgumentException(
                    "declared column ["
                        + logical
                        + "] collides with a partition column derived from the path; partition columns are "
                        + "path-derived and must not be declared under [properties]; set the type with ["
                        + PartitionConfig.CONFIG_PARTITION_TYPES
                        + "]"
                );
            }
        }
    }

    /**
     * Async counterpart of {@link #rejectStrictColumnarUncoercibleTypes}: the same check, but the anchor's footer is
     * read on the async footer path (through the schema cache when the provider is cacheable) so no thread is pinned
     * across the read. The listing's size and mtime seed a {@link ListingHint}, which also skips the existence probe.
     */
    private void rejectStrictColumnarUncoercibleTypesAsync(
        String sourceType,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        StoragePath anchor,
        ListingHint anchorHint,
        Map<String, Object> config,
        DatasetMapping declaredMapping,
        ActionListener<Set<String>> listener
    ) {
        if (sourceType == null || FILE_TYPED_FORMATS.contains(sourceType) == false || declaredMapping.mappings() == null) {
            listener.onResponse(Set.of());
            return;
        }
        ActionListener<SourceMetadata> checked = ActionListener.wrap(metadata -> {
            rejectUncoercibleFileTypedRetypes(metadata.schema(), sourceType, declaredMapping);
            Map<String, String> physicalToLogical = PhysicalNames.inverse(declaredReadSpecOf(declaredMapping).renames());
            listener.onResponse(
                SourceStatisticsSerializer.rekeyMultivaluedColumns(
                    SourceStatisticsSerializer.multivaluedColumnNames(metadata.sourceMetadata()),
                    physicalToLogical
                )
            );
        }, listener::onFailure);
        Map<String, Object> probeConfig = declaredProbeConfig(sourceType, config);
        if (isCacheable(provider)) {
            cachedResolveSingleSourceAsync(anchor, anchorHint, storageIdentity, secretIdentity, probeConfig, null, null, checked);
        } else {
            resolveSingleSourceAsync(anchor.toString(), anchorHint, probeConfig, checked);
        }
    }

    /**
     * For a STRICT declaration on a columnar (file-typed) format, validate the declared column types against the file's
     * physical schema. Strict builds its output purely from the declaration and never reads content, but a columnar
     * reader emits the file's OWN types unless it can coerce them to the declared type at decode time
     * ({@link DeclaredTypeCoercions#supports}) — an uncoercible declared type does not error and does not reinterpret;
     * it yields silent nulls. Read one anchor file's physical schema — through the schema cache when the provider is
     * cacheable, exactly like the inferred path, so repeat queries against a strict columnar dataset do not re-read
     * the footer — and run the same coercibility check the non-strict overlay runs, turning the silent-null trap into
     * either a working read-time coercion or an actionable resolution error. No-op for text formats, which parse into
     * the declared type.
     */
    private Set<String> rejectStrictColumnarUncoercibleTypes(
        String sourceType,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        StoragePath anchor,
        long anchorMtime,
        @Nullable String anchorVersion,
        Map<String, Object> config,
        DatasetMapping declaredMapping
    ) throws Exception {
        // The strict callers now derive sourceType via FormatNameResolver.datasetFormat, which returns non-null or
        // throws, so the null branch is defensive-only today; it is kept so a future null-returning resolution path
        // cannot silently NPE on Set.contains(null) and resurrect the earlier NPE-wrapped-500.
        if (sourceType == null || FILE_TYPED_FORMATS.contains(sourceType) == false || declaredMapping.mappings() == null) {
            return Set.of();
        }
        Map<String, Object> probeConfig = declaredProbeConfig(sourceType, config);
        SourceMetadata metadata = isCacheable(provider)
            ? cachedResolveSingleSource(anchor, anchorMtime, anchorVersion, storageIdentity, secretIdentity, probeConfig)
            : resolveSingleSource(anchor.toString(), probeConfig);
        rejectUncoercibleFileTypedRetypes(metadata.schema(), sourceType, declaredMapping);
        Map<String, String> physicalToLogical = PhysicalNames.inverse(declaredReadSpecOf(declaredMapping).renames());
        return SourceStatisticsSerializer.rekeyMultivaluedColumns(
            SourceStatisticsSerializer.multivaluedColumnNames(metadata.sourceMetadata()),
            physicalToLogical
        );
    }

    /**
     * The config the strict declared probe reads the anchor's footer with. A declared dataset is not capped by how many
     * columns its files have, so for Parquet, the only file-typed reader that enforces {@code schema_max_fields}, the
     * probe raises the cap to its ceiling; the reader charges the schema it flattens to the breaker instead. The key is
     * part of the reader's config identity, so the probe's schema cache entry is kept apart from the inferred one, which
     * stays capped.
     */
    private static Map<String, Object> declaredProbeConfig(String sourceType, Map<String, Object> config) {
        if ("parquet".equals(sourceType) == false) {
            return config;
        }
        Map<String, Object> probeConfig = config == null ? new HashMap<>() : new HashMap<>(config);
        probeConfig.put("schema_max_fields", ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS);
        return probeConfig;
    }

    /** Returns the per-format read-time coercion predicate, falling back to {@link DeclaredTypeCoercions#supports}. */
    private BiPredicate<DataType, DataType> supportsDeclaredCoercion(@Nullable String sourceType) {
        FormatReader reader = sourceType == null ? null : dataSourceModule.formatReaderRegistry().findByName(sourceType);
        return DeclaredTypeCoercions.coercionSupport(reader);
    }

    /**
     * For a file-typed format, every declared column's type must either equal the reconciled (inferred) type of the
     * physical column it reads, or be a type the reader can coerce it into at decode time
     * ({@link FormatReader#supportsDeclaredCoercion}, defaulting to {@link DeclaredTypeCoercions#supports} — the
     * field mappers' bulk-ingest coercion set: e.g. a {@code long} column declared {@code double}, a string column
     * declared {@code long}/{@code ip}, a string column declared {@code datetime} parsed with the column's declared
     * {@code format}). The rare pair even the reader cannot coerce (e.g. a timestamp column declared {@code ip})
     * would surface as an internal block type mismatch deep in the engine or as silent nulls; reject it here, at
     * resolution, with an actionable message instead.
     * <p>
     * The same walk polices a declared date {@code format}: on a file-typed format it takes effect either as the
     * string&rarr;date parse pattern or as the epoch unit / parse dialect of a numeric column ({@code epoch_second} on
     * an {@code int64} column, {@code yyyyMMdd} on a numeric token). A format is rejected where it could never apply: a
     * boolean/ip physical is already refused by the preceding type check (it cannot coerce to a date at all), and an
     * already-temporal physical (an annotated timestamp declared with a format) — which passes the type check as an
     * identity coercion — is caught here. (On text formats the format is always honored — the parse IS the coercion —
     * so text never reaches this check.)
     */
    private void rejectUncoercibleFileTypedRetypes(List<DatasetField> inferredSchema, String sourceType, DatasetMapping declaredMapping) {
        rejectUncoercibleFileTypedRetypes(attributesToTypeMap(inferredSchema), sourceType, declaredMapping, null);
    }

    /**
     * As {@link #rejectUncoercibleFileTypedRetypes(List, String, DatasetMapping)}, over physical-name-keyed types.
     *
     * @param fileName the one file these types are from, named in the message; {@code null} when they are a
     *                 schema's rather than one file's
     */
    private void rejectUncoercibleFileTypedRetypes(
        Map<String, DataType> inferredTypes,
        String sourceType,
        DatasetMapping declaredMapping,
        @Nullable String fileName
    ) {
        boolean coercing = COERCING_FILE_TYPED_FORMATS.contains(sourceType);
        BiPredicate<DataType, DataType> coercionSupport = coercing ? supportsDeclaredCoercion(sourceType) : null;
        for (Map.Entry<String, DatasetFieldMapping> e : declaredMapping.mappings().properties().entrySet()) {
            String physical = e.getValue().path() != null ? e.getValue().path() : e.getKey();
            DataType inferredType = inferredTypes.get(physical);
            if (inferredType == null) {
                continue; // an absent declared column reads null with a warning; there is no type to check
            }
            // Through the resolver, not DataType.fromNameOrAlias: a stored `text` reads as keyword, so it is the
            // keyword pair that has to be coercible here.
            DataType declaredType = DeclaredSchemaResolver.declaredTypeAsRead(e.getValue().type());
            boolean coercible = coercing ? coercionSupport.test(inferredType, declaredType) : declaredType == inferredType;
            if (coercible == false) {
                if (fileName != null) {
                    // An IllegalArgumentException, not the readers' InvalidArgumentException: resolution reports only
                    // the former as a client error.
                    throw new IllegalArgumentException(
                        DeclaredTypeCoercions.uncoercibleColumnFailure(physical, fileName, inferredType, declaredType)
                    );
                }
                throw new IllegalArgumentException(
                    "declared type ["
                        + e.getValue().type()
                        + "] for column ["
                        + e.getKey()
                        + "] cannot be read from the file's type ["
                        + inferredType.typeName().toLowerCase(Locale.ROOT)
                        + "] — ["
                        + sourceType
                        + "] columns carry their own type and no read-time conversion exists for this pair;"
                        + " declare the file's type and cast in the query if needed"
                );
            }
            if (e.getValue().format() != null && isStringType(inferredType) == false && isNumericType(inferredType) == false) {
                throw new IllegalArgumentException(
                    "[format] on column ["
                        + e.getKey()
                        + "] is not supported for ["
                        + sourceType
                        + "] datasets when the file's column type is ["
                        + inferredType.typeName().toLowerCase(Locale.ROOT)
                        + "]; a format applies when parsing a string column into a date,"
                        + " or as the epoch unit / parse dialect of a numeric column"
                );
            }
        }
    }

    private static boolean isStringType(DataType type) {
        return type == DataType.KEYWORD || type == DataType.TEXT;
    }

    /**
     * Whether the effective {@link ErrorPolicy} for {@code sourceType} under {@code config} is {@code fail_fast}, so a
     * read failure resolution can already see may fail the query at plan time. An invalid policy counts as strict,
     * since the data node rejects it anyway and a plan-time check under it only reports a second problem.
     */
    private boolean resolvesToFailFast(String sourceType, Map<String, Object> config) {
        ErrorPolicy policy = effectiveErrorPolicy(sourceType, config);
        return policy == null || policy.isStrict();
    }

    /**
     * Whether a non-strict overlay that appended {@linkplain DeclaredSchemaResolver.Overlaid#absent() absent} declared
     * columns must read with {@link SchemaProvenance#DECLARED} provenance. CSV/TSV under the inferred provenance bind
     * positionally, so an appended column would take whatever field sits at its schema position (headerless), or fail
     * the read as wider than the header (headered). Declared provenance binds by name: {@code col<N>} to field N, or
     * the header name, and a name the file lacks reads null with a warning. A headered file read that way is read
     * sequentially from its start (the header names the fields), so the upgrade is kept to reads that need it.
     * NDJSON and the columnar formats bind by name already.
     */
    private static boolean bindsAbsentDeclaredColumnsByName(boolean appendedAbsent, String sourceType) {
        return appendedAbsent && ("csv".equals(sourceType) || "tsv".equals(sourceType));
    }

    /**
     * Whether a declared date {@code format} can apply to this physical type as the epoch unit / parse dialect of a
     * numeric column ({@code epoch_second} reads seconds, {@code yyyyMMdd} reads {@code 20260101}). Excludes temporals
     * ({@code datetime}/{@code date_nanos}): a column the file has typed temporally -- an annotated {@code TIMESTAMP},
     * or a {@code TIME}, whose unit the annotation states just as plainly -- is already an instant, so a format on it
     * could never apply and stays rejected.
     */
    private static boolean isNumericType(DataType type) {
        return type == DataType.INTEGER || type == DataType.LONG || type == DataType.UNSIGNED_LONG || type == DataType.DOUBLE;
    }

    /**
     * Footer epoch scales that are safe to unpoison: parquet/orc raw ticks whose inferred type is
     * INTEGER/LONG on every file that has a snapshot. Text harvests, a first_file_wins sibling without
     * native types, and non-integral physical types stay out (those columns remain poisoned). Per column:
     * a string {@code epoch_second} sibling does not block a LONG one.
     */
    static Map<String, SourceStatisticsSerializer.EpochScale> rescaleableEpochScales(
        boolean fileTyped,
        boolean firstFileWinsMultiFile,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        DeclaredReadSpec declaredReadSpec,
        Map<String, SourceStatisticsSerializer.EpochScale> epochScales
    ) {
        if (fileTyped == false || epochScales == null || epochScales.isEmpty() || schemaMap == null || schemaMap.isEmpty()) {
            return Map.of();
        }
        for (SchemaReconciliation.FileSchemaInfo info : schemaMap.values()) {
            if (info.inferredTypes() == null && firstFileWinsMultiFile) {
                return Map.of();
            }
        }
        Map<String, SourceStatisticsSerializer.EpochScale> eligible = new HashMap<>(epochScales);
        for (SchemaReconciliation.FileSchemaInfo info : schemaMap.values()) {
            Map<String, DataType> fileTypes = info.inferredTypes();
            if (fileTypes == null) {
                continue;
            }
            for (String logical : epochScales.keySet()) {
                String physical = declaredReadSpec.renames().getOrDefault(logical, logical);
                DataType inferred = fileTypes.get(physical);
                if (inferred != null && inferred != DataType.LONG && inferred != DataType.INTEGER) {
                    eligible.remove(logical);
                }
            }
        }
        return eligible.isEmpty() ? Map.of() : Map.copyOf(eligible);
    }

    /**
     * Apply a non-strict declared mapping onto an already-resolved (inferred) source: retype/rename the declared
     * columns in the user-facing schema and in each per-file schema (lenient — a column may be absent from one
     * file under union-by-name), preserving the inferred stats/sourceMetadata and the per-file column mappings.
     * <p>
     * A declared column absent from the unified inferred schema is <em>appended</em> (returned in
     * {@link DeclaredSchemaResolver.Overlaid#absent()}) rather than rejected, and reads null with a warning where the
     * data does not carry it: it may be a sparse field the sample window did not reach, a column only later files of
     * a {@code first_file_wins} glob carry, or one the source does not carry at all (see {@link #isSchemaComplete}).
     * The caller ({@link #resolveNextPath}) upgrades the {@link DeclaredReadSpec} provenance to
     * {@link SchemaProvenance#DECLARED} for CSV/TSV so the reader binds by name rather than schema position.
     * <p>
     * A declared column a file stores under a type that cannot be read as declared is checked here per file only
     * under {@code fail_fast}; otherwise the readers apply the error policy to it when they open the file.
     * </p>
     */
    private ExternalSourceResolution.ResolvedSource applyNonStrictOverlay(
        ExternalSourceResolution.ResolvedSource resolved,
        DatasetMapping declaredMapping,
        SchemaInterner schemaInterner
    ) {
        final ExternalSourceMetadata inferred = resolved.metadata();
        // Multi-file already set the listing credit. A single file never took that credit. Crediting one
        // file's 760 still bills a normal declared overlay once the shape passes about five columns.
        // No credit means overflow stays 0.
        schemaInterner.ensureAllowance(Long.MAX_VALUE);
        PartitionMetadata partitionMetadata = resolved.fileList() != null ? resolved.fileList().partitionMetadata() : null;
        // Partition collision: the same guard the strict paths run. The inferred schema already carries the partition
        // columns, so a declared column colliding with a partition key would overlay/retype it and misbind at read time.
        rejectDeclaredMappingViolations(partitionMetadata, declaredMapping);
        // Non-strict-only: for a self-typed (columnar) reader the declared type must equal the file's inferred type or
        // be coercible from it at decode time. Checked against the unified schema here and per file below (under
        // union-by-name a single file's inferred type can differ from the unified one).
        boolean fileTyped = FILE_TYPED_FORMATS.contains(inferred.sourceType());
        if (fileTyped) {
            Map<String, DataType> unifiedTypes = attributesToTypeMap(inferred.schema());
            // Unsupported in the unified schema but not in every file: the files disagree, so each is left to the per-file
            // check or its reader, as any other disagreement is.
            if (unifiedTypes.containsValue(DataType.UNSUPPORTED)) {
                for (SchemaReconciliation.FileSchemaInfo info : resolved.schemaMap().values()) {
                    for (DatasetField column : info.fileSchema().attributes()) {
                        if (column.dataType() != DataType.UNSUPPORTED) {
                            unifiedTypes.remove(column.name(), DataType.UNSUPPORTED);
                        }
                    }
                }
            }
            rejectUncoercibleFileTypedRetypes(unifiedTypes, inferred.sourceType(), declaredMapping, null);
        }
        DeclaredSchemaResolver.checkDeclaredWidth(declaredMapping, schemaMaxFields(inferred.config()));
        DeclaredSchemaResolver.Overlaid unified = DeclaredSchemaResolver.overlayNonStrict(inferred.schema(), declaredMapping, false);
        if (unified.absent().isEmpty() == false && isSchemaComplete(inferred.sourceType(), inferred.config())) {
            // The schema lists every column of the file(s) it was built from, so these columns are not there. The
            // readers null-fill and warn when they read the column; this warns once more at resolution so a query
            // that never reads it (COUNT(*)) still says so. Same text, physical name, as the readers, so the two
            // deduplicate. A sample-derived schema (NDJSON, headerless CSV/TSV) cannot tell absent from not sampled,
            // so only the readers decide there.
            for (DatasetField a : unified.absent()) {
                DatasetFieldMapping field = declaredMapping.mappings().properties().get(a.name());
                String physical = field != null && field.path() != null ? field.path() : a.name();
                pendingSchemaWarnings.add(SkipWarnings.absentColumnMessage(physical));
            }
        }
        DeclaredReadSpec declaredReadSpec = declaredReadSpecOf(declaredMapping);
        // Mirror the provenance upgrade the outer resolver applies (see resolveNextPath) so the fingerprint hashes
        // what the data-node's read will produce.
        if (bindsAbsentDeclaredColumnsByName(unified.absent().isEmpty() == false, inferred.sourceType())) {
            declaredReadSpec = DeclaredReadSpec.of(
                declaredReadSpec.renames(),
                declaredReadSpec.dateFormats(),
                declaredReadSpec.declaredTypeColumns(),
                SchemaProvenance.DECLARED
            );
        }
        // S1 boundary: the warm-aggregate _stats.* map on sourceMetadata is keyed PHYSICAL and holds INFERRED-type values;
        // the declared overlay renames/retypes the plan afterwards. Rekey renames (a pure `path` move changes no value, so
        // the rekeyed stats stay exactly correct — warm serving survives the rename) and poison extrema + drop counts for
        // retyped / declared-date-format columns (the read-time coercion nulls failing cells and re-represents values, so
        // no pre-coercion stat matches a scan). Exact epoch_second/epoch_millis on INTEGER/LONG are the exception: extrema
        // are rescaled into the declared unit before overlay and those names are removed from poison. row_count/file_count/
        // size_bytes stay: COUNT(*) stays warm.
        Map<String, DataType> inferredTypes = attributesToTypeMap(inferred.schema());   // physical names, inferred types
        Map<String, DataType> overlaidTypes = attributesToTypeMap(unified.output());    // logical names, declared types
        Map<String, String> physicalToLogical = new HashMap<>();
        Set<String> poisonColumns = new HashSet<>();
        if (declaredMapping.mappings() != null) {
            // Renames are re-derived here (rather than via DeclaredSchemaResolver.renameMap) because the same loop also
            // needs each property's declared type/format for the poison decision; keep the physical-name rule in sync
            // with renameMap (path() != null ? path() : logical).
            for (Map.Entry<String, DatasetFieldMapping> me : declaredMapping.mappings().properties().entrySet()) {
                String logical = me.getKey();
                String physical = me.getValue().path() != null ? me.getValue().path() : logical;
                if (physical.equals(logical) == false) {
                    physicalToLogical.put(physical, logical);
                }
                DataType declaredType = overlaidTypes.get(logical);
                DataType inferredType = inferredTypes.get(physical);
                // inferredType == null: declared column was absent from the inferred schema (a sparse field the sample
                // missed, or a column the source does not carry). No inferred stat exists, so poison to prevent stale
                // pushdowns from a missing-column entry.
                if (me.getValue().format() != null || inferredType == null || inferredType != declaredType) {
                    poisonColumns.add(logical);
                }
            }
        }
        // Recompute per-file mappings when the declaration can retype columns. The inherited mapping was built against
        // the INFERRED unified schema; a declared retype changes both the unified target type and (via the per-file
        // overlay) the type the reader emits, so a stale cast slot — e.g. a union-by-name KEYWORD fallback for a column
        // now declared datetime — would corrupt the page. Rebuilding from the two overlaid schemas keeps the
        // union-by-name widening casts for undeclared columns and drops the now-satisfied ones for declared columns.
        // The mapping width is the data-only unified schema (partition columns are path-derived, never read), matching
        // the width every inherited mapping already has.
        boolean hasDeclaredColumns = declaredMapping.mappings() != null && declaredMapping.mappings().properties().isEmpty() == false;
        List<DatasetField> dataOnlyUnifiedOverlaid = unified.output();
        if (partitionMetadata != null && partitionMetadata.isEmpty() == false) {
            dataOnlyUnifiedOverlaid = ExternalSchema.withoutPartitionColumns(
                dataOnlyUnifiedOverlaid,
                partitionMetadata.partitionColumns().keySet()
            ).attributes();
        }
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> overlaidSchemaMap = new HashMap<>();
        // The expected read configuration must be byte-identical to what the STAMP hashed and what the HARVEST will
        // hash: the per-file overlaid PHYSICAL schema. Partition columns are path-derived and never part of any read
        // schema, while a partition-SHADOWED physical column is parsed by the reader and so is hashed. Folded here,
        // in the loop that already builds that schema per file.
        String expectedReadConfig = null;
        boolean perFileReadConfigsDisagree = false;
        boolean anchorPinnedFirstFileWins = isAnchorPinnedFirstFileWins(
            resolved.fileList() == null ? null : resolved.fileList().originalPattern(),
            inferred.config(),
            DeclaredReadSpec.NONE
        );
        // Per-file coercibility, at plan time only under fail_fast: a declared column a file stores under a type that
        // cannot be read as declared is a read failure of that file's column, which error_mode decides. Under fail_fast
        // it is caught here, for the files whose types resolution already knows; under null_field / skip_row the
        // readers apply the policy when they open the file.
        boolean perFileTypeCheck = fileTyped && resolvesToFailFast(inferred.sourceType(), inferred.config());
        for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : resolved.schemaMap().entrySet()) {
            SchemaReconciliation.FileSchemaInfo info = e.getValue();
            if (perFileTypeCheck) {
                // Under union-by-name this file's inferred type for a declared column can differ from the unified
                // type checked above. Under first_file_wins every fileSchema is the anchor's, so a later file's drift
                // is left to the readers: its inferredTypes snapshot exists only for some query shapes or a warm
                // cache, and checking it would make the outcome depend on those rather than on whether the column
                // is read. Names are physical on both sides here (pre-overlay), matching the declared `path` physicals.
                rejectUncoercibleFileTypedRetypes(
                    attributesToTypeMap(info.fileSchema().attributes()),
                    inferred.sourceType(),
                    declaredMapping,
                    e.getKey().objectName()
                );
            }
            DeclaredSchemaResolver.Overlaid perFile = DeclaredSchemaResolver.overlayNonStrict(
                info.fileSchema().attributes(),
                declaredMapping,
                true
            );
            // Absent declared columns (missing from the unified inferred schema, because the sample did not reach
            // them or the source does not carry them) are appended to every per-file schema. NDJSON resolves field
            // values by JSON key and Parquet/ORC by column name; for CSV/TSV resolveNextPath upgrades provenance to
            // DECLARED so the reader binds by header name (or col<N> to field N) rather than by schema position. In
            // every case, rows that do not carry the field null-fill the slot and the reader warns.
            // Under union-by-name, absent() is empty whenever the column appeared in at least one file's
            // inferred schema — the lenient per-file overlay correctly skips truly absent columns in the other
            // files, leaving their column-mapping slots as null-fill, which is the intended behavior.
            List<DatasetField> perFileSchema;
            if (unified.absent().isEmpty()) {
                perFileSchema = perFile.fileSchema();
            } else {
                ArrayList<DatasetField> extended = new ArrayList<>(perFile.fileSchema());
                extended.addAll(unified.absent());
                perFileSchema = List.copyOf(extended);
            }
            String perFileReadConfig = ReadConfigFingerprint.of(perFileSchema, declaredReadSpec);
            if (expectedReadConfig == null) {
                expectedReadConfig = perFileReadConfig;
            } else if (expectedReadConfig.equals(perFileReadConfig) == false) {
                perFileReadConfigsDisagree = true;
            }
            // Rebuild would mint a fresh ExternalSchema and ColumnMapping per file and drop the sharing reconcile
            // just established. Fold the overlaid shape, including any appended absent columns, and the
            // mapping back into the path interner.
            List<DatasetField> canonical = schemaInterner.canonicalize(perFileSchema);
            ColumnMapping mapping;
            if (hasDeclaredColumns) {
                mapping = schemaInterner.intern(SchemaReconciliation.computeMapping(dataOnlyUnifiedOverlaid, canonical));
            } else if (info.mapping() != null) {
                mapping = schemaInterner.intern(info.mapping());
            } else {
                mapping = null;
            }
            // PRE-retype file types, physical-keyed, so the stats boundaries recover the file's real inferred types
            // (the split-level footer normalize and the resolve/commit pinned-column safe-miss), not the overlaid
            // declared ones. A UNION_BY_NAME pin already retyped this file's read schema and snapshotted the pre-pin
            // inferred types onto info.inferredTypes(); preserve that snapshot so a widened+pinned column stays
            // identifiable after the overlay. Only when nothing upstream retyped the file (inferredTypes null) does
            // info.fileSchema() still carry the inferred types, so fall back to it for the declared-overlay-only path.
            // An inferred FIRST_FILE_WINS glob is the exception: a missing snapshot means the native types were
            // never obtained, and filling from the pinned fileSchema would treat the pin as the found type.
            Map<String, DataType> preRetypeInferredTypes;
            if (info.inferredTypes() != null) {
                preRetypeInferredTypes = info.inferredTypes();
            } else if (anchorPinnedFirstFileWins) {
                preRetypeInferredTypes = null;
            } else {
                preRetypeInferredTypes = attributesToTypeMap(info.fileSchema().attributes());
            }
            overlaidSchemaMap.put(
                e.getKey(),
                new SchemaReconciliation.FileSchemaInfo(
                    schemaInterner.intern(canonical),
                    mapping,
                    info.statistics(),
                    preRetypeInferredTypes
                )
            );
        }
        if (expectedReadConfig == null) {
            // Defensive only: a stamped entry always has a non-empty schema and therefore a non-empty schemaMap
            // (an empty schema stamps UNKNOWN and never reaches here).
            expectedReadConfig = ReadConfigFingerprint.of(dataOnlyUnifiedOverlaid, declaredReadSpec);
        }
        if (perFileReadConfigsDisagree) {
            // Files read under different configurations: no single expectation is right, so strip the per-column
            // statistics. UNKNOWN equals no real stamp, and the licensed record count still crosses.
            expectedReadConfig = ReadConfigFingerprint.UNKNOWN;
        }
        // Copy-of to match every sibling producer on this seam (buildUnifiedMetadata / applyFirstFileWinsAggregatedStats
        // / SchemaCacheEntry.safeMetadata are all immutable): this map becomes the long-lived sourceMetadata() below.
        // Serve gate: the cached statistics were harvested under whatever configuration produced them, and the
        // declaration may have changed the configuration of the read we are about to do — a retype or a per-column
        // date pattern changes which rows survive under a lenient policy, so those numbers are not ours to serve.
        // Only the physical record count crosses, and only where the producer licensed it (FAIL_FAST).
        //
        // The expectation is the PER-FILE overlaid physical schema, which is what the entry's stamp hashed and what
        // the harvest will hash. Hashing the coordinator-facing unified schema instead matched nothing on any hive
        // layout — it carries the path-derived partition columns, which no reader ever parses, and it prunes the
        // physical column a partition shadows, which every reader does parse — and took the per-column statistics of
        // every mapped partitioned dataset permanently cold.
        Map<String, Object> servableStats = SourceStatisticsSerializer.restrictToReadConfig(inferred.sourceMetadata(), expectedReadConfig);
        Map<String, SourceStatisticsSerializer.EpochScale> epochScales = SourceStatisticsSerializer.epochScales(
            declaredReadSpec.dateFormats(),
            overlaidTypes
        );
        Map<String, Object> statsForOverlay = servableStats;
        // Footer ticks only: text-reader harvests already hold declared-unit values (and stamp a matching
        // read-config), so rescale would multiply twice. Skip also when a first_file_wins sibling has no
        // native-type snapshot. Non-integral physical types are dropped per column, not for the dataset.
        Map<String, SourceStatisticsSerializer.EpochScale> rescaleable = rescaleableEpochScales(
            fileTyped,
            anchorPinnedFirstFileWins && overlaidSchemaMap.size() > 1,
            overlaidSchemaMap,
            declaredReadSpec,
            epochScales
        );
        if (rescaleable.isEmpty() == false) {
            SourceStatisticsSerializer.EpochRescale rescale = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                servableStats,
                physicalToLogical,
                rescaleable,
                inferredTypes
            );
            poisonColumns.removeAll(rescale.unpoisoned());
            statsForOverlay = rescale.stats();
        }
        Map<String, Object> overlaidSourceMetadata = Map.copyOf(
            SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(statsForOverlay, physicalToLogical, poisonColumns)
        );
        ExternalSourceMetadata overlaidMetadata = new ExternalSourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return unified.output();
            }

            @Override
            public String sourceType() {
                return inferred.sourceType();
            }

            @Override
            public String location() {
                return inferred.location();
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                // Load-bearing: ExternalRelation.toPhysicalExec() re-embeds statistics() over sourceMetadata(). Keeping a
                // typed-stats delegate here would resurrect PHYSICAL-keyed extrema/counts next to the rekeyed logical ones
                // (and un-poison a non-renamed retyped column's counts). The declared read has no typed SourceStatistics
                // to offer — the warm channel is the rekeyed/poisoned _stats.* map on sourceMetadata() below.
                return Optional.empty();
            }

            @Override
            public Optional<List<String>> partitionColumns() {
                return inferred.partitionColumns();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return overlaidSourceMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return inferred.config();
            }
        };
        return new ExternalSourceResolution.ResolvedSource(overlaidMetadata, resolved.fileList(), overlaidSchemaMap);
    }

    private SourceMetadata cachedResolveSingleSource(
        StoragePath filePath,
        long mtime,
        @Nullable String version,
        String storageIdentity,
        String secretIdentity,
        Map<String, Object> config
    ) throws Exception {
        SchemaCacheKey schemaKey = SchemaCacheKey.build(
            filePath.toString(),
            mtime,
            version,
            datasetIdentity(filePath.objectName(), storageIdentity, secretIdentity, storageConfig(config)),
            false
        );
        // Stamped on mint through the same helper the async rail uses, which returns a columnar entry
        // unchanged — and this rail is reached only for columnar sources, so nothing is stamped in practice.
        // Where a rail does stamp, the stamp is what makes the measurement's address
        // deterministic: the reconcile files a harvest under the read the record was resolved with, so an
        // unstamped record would have its own read's measurements filed at the shared unstamped address while
        // the harvest's real read got its own - and the serve below would ask for one of the two.
        SchemaCacheEntry entry = cacheService.getOrComputeSchema(
            schemaKey,
            k -> stampInferredReadConfig(SchemaCacheEntry.from(resolveSingleSource(filePath.toString(), config)))
        );
        // The measurements are a separate store now, so a single-file resolve has to ask for them: the schema
        // record carries none. Addressed by the read this record was resolved under, which for a single file
        // IS the read the query performs - there is no anchor to bind a different one.
        return buildMetadataFromCache(entry, entry.schema(), config, cachedStatistics(schemaKey, entry, readConfigStampOf(entry)), null);
    }

    private ExternalSourceMetadata wrapAsExternalSourceMetadata(
        SourceMetadata metadata,
        Map<String, Object> queryConfig,
        DeclaredReadSpec declaredReadSpec
    ) {
        if (metadata instanceof ExternalSourceMetadata extMetadata) {
            if (extMetadata.config() != null && extMetadata.config().isEmpty() == false) {
                // Stats are embedded into sourceMetadata() below for the general path; for
                // ExternalSourceMetadata instances that already carry config (e.g. Iceberg),
                // their factory is responsible for populating sourceMetadata() — statistics()
                // is typically empty so there is nothing extra to embed.
                //
                // This early return does NOT carry the declared read-instructions onto this rail's metadata — so a
                // declared mapping's renames would silently vanish. Until this rail supports them, reject
                // loudly rather than ignore a mapping the user declared.
                if (declaredReadSpec.isEmpty() == false) {
                    throw new IllegalArgumentException(
                        "declared mappings with column types, [path] renames, or a column [format] "
                            + "are not supported for this source type"
                    );
                }
                return extMetadata;
            }
        }

        // Merge the config from resolveMetadata (e.g. endpoint for Flight) with query-level params.
        // Query-level params take precedence so users can override connector-resolved values. _datasource is
        // retained (carrying encrypted secrets) so it can travel to data nodes; ExternalSourceExec.writeTo
        // gates it on the transport version and strips it for older targets.
        Map<String, Object> mergedConfig;
        Map<String, Object> metadataConfig = metadata.config();
        if (metadataConfig != null && metadataConfig.isEmpty() == false) {
            mergedConfig = new HashMap<>(metadataConfig);
            if (queryConfig != null) {
                mergedConfig.putAll(queryConfig);
            }
        } else {
            mergedConfig = queryConfig != null ? queryConfig : Map.of();
        }

        Map<String, Object> enrichedSourceMetadata = metadata.statistics()
            .map(stats -> SourceStatisticsSerializer.embedStatistics(metadata.sourceMetadata(), stats))
            .orElse(metadata.sourceMetadata());

        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return metadata.location();
            }

            @Override
            public List<DatasetField> schema() {
                return metadata.schema();
            }

            @Override
            public String sourceType() {
                return metadata.sourceType();
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return enrichedSourceMetadata;
            }

            @Override
            public Map<String, Object> config() {
                return mergedConfig;
            }
        };
    }
}
