/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;

import java.util.List;
import java.util.function.Function;

/**
 * Cluster settings for controlling ESQL external source behavior; all node-scoped. The external-read concurrency
 * bound ({@link #MAX_CONCURRENT_REQUESTS}) and the throttle retry budget are read at node startup — the concurrency
 * bound sizes both the per-scheme permit semaphores and the backend SDK HTTP connection pools when they are built,
 * the retry budget is read when the storage-provider registry initializes — so a change to either takes effect
 * after a node restart.
 * <p>
 * Covers three areas: the external-read concurrency bound (the single {@link #MAX_CONCURRENT_REQUESTS} knob, which
 * sizes the in-flight-read permit semaphore and the SDK connection pools below it); reactive throttle handling for
 * object stores (the retry duration budget — throttling is handled by backoff, not a concurrency cap); and
 * glob/listing safety limits (max listed objects, max discovered files, max brace expansion) to prevent
 * degenerate queries from overwhelming storage backends.
 */
public final class ExternalSourceSettings {

    private static final Logger logger = LogManager.getLogger(ExternalSourceSettings.class);

    private ExternalSourceSettings() {}

    /** Blob-store access concurrency per allocated processor — the {@code snapshot_meta} thread pool's slope. */
    static final int BLOB_STORE_CONCURRENCY_PER_PROCESSOR = 3;

    /**
     * Floor for blob-store access concurrency. Stream-only codecs pin a segmentator on {@code esql_external_io}
     * and need another thread for parsers ({@link #maxConcurrentSegmentators} is {@code poolSize - 1}). Floor 4
     * keeps that pipeline alive when the memory term would otherwise drop concurrency to 2 on a tiny heap.
     */
    static final int BLOB_STORE_CONCURRENCY_FLOOR = 4;

    /**
     * Ceiling for the CPU-derived blob-store access concurrency. Mirrors the {@code snapshot_meta} thread pool's
     * {@code min(processors * 3, 50)} shape but lifts the cap to 100: external metadata discovery and data reads
     * fan out over many small blobs (footers, byte ranges), so they benefit from more in-flight requests than
     * snapshot metadata does, while still bounding the total against a single store's tolerance.
     */
    static final int BLOB_STORE_CONCURRENCY_CEILING = 100;

    /**
     * Frozen range-GET / Parquet window size used as the {@code B} term in {@code M = C × B}. Large-object reads
     * cap here; smaller files still clamp to file length. Parquet window and coalesced-merge caps must match this
     * value so in-flight GET size and the concurrency formula stay in lockstep. This is not a bound on bytes
     * retained after a GET completes (unread prefetch, current row group) and is not the NDJSON whole-object
     * byte-array fast-path cap.
     *
     * <p>Just under 8 MiB so the GET's {@code byte[]}, header included, fits in exactly 8 MiB of heap at every G1
     * region size. The previous 10 MiB occupied 12 MiB at 4 MiB regions and 16 MiB at 8 MiB regions, and an exact
     * 8 MiB would too. Do not round it back up; see {@link HeapFootprint#regionFriendlyLength(int)}.
     */
    public static final int BLOB_STORE_GET_SIZE_BYTES = HeapFootprint.regionFriendlyLength(8 * 1024 * 1024);

    /**
     * Heap bytes to allocate for a fill or sliding-window buffer. {@code requestedMax} is the format ceiling
     * (NDJSON {@code minimumSegmentSize}, Parquet window) and must be non-negative. When
     * {@code knownObjectBytes} is a real object size, tiny objects pay that size instead of the ceiling
     * (at least one byte when the ceiling is at least one). Negative {@code knownObjectBytes} — including
     * {@code StorageObject.READ_TO_END} — means unknown, so the result is {@code requestedMax} capped at
     * {@link Integer#MAX_VALUE}. The returned value always fits a {@code byte[]} length.
     */
    public static int ioFillBytes(long requestedMax, long knownObjectBytes) {
        if (requestedMax < 0) {
            throw new IllegalArgumentException("requestedMax must be non-negative [" + requestedMax + "]");
        }
        long max = Math.min(requestedMax, Integer.MAX_VALUE);
        if (knownObjectBytes < 0) {
            return (int) max;
        }
        return (int) Math.min(max, Math.max(1L, knownObjectBytes));
    }

    /** Heap share reserved for in-flight blob-store buffers: {@code M = min(heap / this, half the request breaker)}. */
    static final int BLOB_STORE_MEMORY_HEAP_DIVISOR = 4;

    /**
     * The default per-node concurrency for accessing an external blob store. CPU slope is {@code processors * 3}
     * clamped to {@code [}{@value #BLOB_STORE_CONCURRENCY_FLOOR}{@code , }{@value #BLOB_STORE_CONCURRENCY_CEILING}{@code ]}.
     * A byte budget {@code M = min(heap/4, half of indices.breaker.request.limit)} then caps that at
     * {@code floor(M / 8 MiB)}, so small heaps cut connections instead of also taking a latency-hiding
     * floor of 16. Tightening the request breaker in node-start settings ({@code elasticsearch.yml}) binds
     * first; {@code indices.breaker.request.limit} is Dynamic, but this default is resolved for the NodeScope
     * concurrency knob at startup, so a live REQUEST update does not resize permits, SDK pools, or
     * {@code esql_external_io}. Leftover {@code M} is left unused rather than shrinking the GET size. The parse
     * floor of {@value #BLOB_STORE_CONCURRENCY_FLOOR} still wins when {@code M / 8 MiB} is smaller, so gzip/zstd
     * streaming keeps a parser thread.
     */
    public static int defaultBlobStoreConcurrency(Settings settings) {
        return defaultBlobStoreConcurrency(
            EsExecutors.allocatedProcessors(settings),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes(),
            HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.get(settings).getBytes()
        );
    }

    // visible for testing
    static int defaultBlobStoreConcurrency(int allocatedProcessors, long heapBytes, long requestBreakerLimitBytes) {
        int scaled = allocatedProcessors * BLOB_STORE_CONCURRENCY_PER_PROCESSOR;
        int cpuClamp = Math.min(Math.max(scaled, BLOB_STORE_CONCURRENCY_FLOOR), BLOB_STORE_CONCURRENCY_CEILING);
        return Math.min(cpuClamp, memoryBoundConcurrency(heapBytes, requestBreakerLimitBytes));
    }

    // visible for testing
    /**
     * Upper bound on in-flight 8 MiB GET slots from {@code M = min(heap/4, REQUEST/2)}. Never below the parse
     * floor, so gzip/zstd still has a parser thread when {@code M / B} would be 2.
     */
    static int memoryBoundConcurrency(long heapBytes, long requestBreakerLimitBytes) {
        return Math.max(BLOB_STORE_CONCURRENCY_FLOOR, memorySlots(heapBytes, requestBreakerLimitBytes));
    }

    private static int memorySlots(long heapBytes, long requestBreakerLimitBytes) {
        long memoryBudget = Math.min(heapBytes / BLOB_STORE_MEMORY_HEAP_DIVISOR, requestBreakerLimitBytes / 2);
        long memorySlots = Math.max(0L, memoryBudget / BLOB_STORE_GET_SIZE_BYTES);
        return (int) Math.min(Integer.MAX_VALUE, memorySlots);
    }

    /**
     * The effective per-node blob-store access concurrency that every external access path reads, so one knob
     * governs metadata discovery and data reads alike: the operator's {@link #MAX_CONCURRENT_REQUESTS} value when
     * set, otherwise the heap- and CPU-scaled {@link #defaultBlobStoreConcurrency(Settings)} default. A positive
     * override is still capped by {@link #memoryBoundConcurrency} so a leftover {@code 16} (the old floor) cannot
     * skip the byte budget; {@code 0} still disables permit limiting. The data-read path bounds in-flight reads
     * with a per-scheme permit semaphore sized by this value ({@code StorageProviderRegistry}), and the
     * metadata-discovery fan-out ({@code TransportEsqlQueryAction.externalSourceConcurrency()}) uses the same
     * value — so an operator override reaches both paths.
     */
    public static int blobStoreConcurrency(Settings settings) {
        return blobStoreConcurrency(
            MAX_CONCURRENT_REQUESTS.get(settings),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes(),
            HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.get(settings).getBytes()
        );
    }

    // visible for testing
    static int blobStoreConcurrency(int configured, long heapBytes, long requestBreakerLimitBytes) {
        return effectivePermits(configured, memoryBoundConcurrency(heapBytes, requestBreakerLimitBytes));
    }

    private static int effectivePermits(int configured, int memoryBound) {
        if (configured == 0) {
            return 0;
        }
        return Math.min(configured, memoryBound);
    }

    static BlobStoreConcurrency blobStoreConcurrencyInfo(Settings settings) {
        return blobStoreConcurrencyInfo(
            MAX_CONCURRENT_REQUESTS.get(settings),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes(),
            HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.get(settings).getBytes()
        );
    }

    // visible for testing
    static BlobStoreConcurrency blobStoreConcurrencyInfo(int configured, long heapBytes, long requestBreakerLimitBytes) {
        int slots = memorySlots(heapBytes, requestBreakerLimitBytes);
        int memoryBound = Math.max(BLOB_STORE_CONCURRENCY_FLOOR, slots);
        int effective = effectivePermits(configured, memoryBound);
        if (effective == 0) {
            return new BlobStoreConcurrency(0, false);
        }
        int ceiling = Math.min(memoryBound, MAX_CONCURRENT_REQUESTS_UPPER_BOUND);
        boolean parseFloorBinds = slots < BLOB_STORE_CONCURRENCY_FLOOR && effective == ceiling;
        return new BlobStoreConcurrency(effective, effective < ceiling, parseFloorBinds);
    }

    /**
     * Thread count for the dedicated {@code esql_external_io} pool ({@code EsqlPlugin}). Sized to exactly the single
     * concurrency knob {@link #blobStoreConcurrency(Settings)} — no headroom — because every blocking task that lands
     * on this pool is a permit-gated reader (remote schemes) or is bounded by the pool itself ({@code file://}, which
     * is not permit-wrapped), so the pool never needs more than {@code N} threads. The parse pipeline's page consumer
     * runs on {@code esql_worker}, not here (see {@code AsyncExternalSourceOperatorFactory}), so a full pool of readers
     * can never starve its own drain; that separation is what makes {@code pool == permits} safe rather than
     * deadlock-prone. One exception to tracking the knob: {@code max_concurrent_requests=0} disables the <em>permit</em>
     * limiter (unbounded in-flight reads), but the I/O pool still needs threads to run the reads and parse pipeline, so
     * it falls back to the heap- and CPU-scaled {@link #defaultBlobStoreConcurrency(Settings)} default rather than a zero-thread
     * pool. Always {@code >= 1}.
     */
    public static int externalIoThreads(Settings settings) {
        int concurrency = blobStoreConcurrency(settings);
        return concurrency > 0 ? concurrency : defaultBlobStoreConcurrency(settings);
    }

    /**
     * S3/Azure SDK HTTP pool size for the same {@link #MAX_CONCURRENT_REQUESTS} knob — not a new setting.
     * Positive {@code N} becomes {@code N + 1} so a truncated GET can abort while its replacement starts
     * (including {@code N = 1}). {@code 0} (unlimited permits) uses {@link #defaultBlobStoreConcurrency}
     * rather than a 1-connection pool.
     */
    public static int sdkConnectionPoolSize(Settings settings) {
        return sdkConnectionPoolSize(blobStoreConcurrency(settings), defaultBlobStoreConcurrency(settings));
    }

    static int sdkConnectionPoolSize(int permits, int unlimitedFallback) {
        if (permits <= 0) {
            return unlimitedFallback;
        }
        return Math.addExact(permits, 1);
    }

    static final int MAX_CONCURRENT_REQUESTS_UPPER_BOUND = 500;

    /**
     * The single external-read concurrency knob, per scheme, per node. There is no second setting.
     * {@code N} is the permit ceiling that bounds in-flight data reads ({@code StorageProviderRegistry}).
     * S3/Azure SDK HTTP pools are {@link #sdkConnectionPoolSize(Settings)} ({@code N + 1}, or the default
     * pool when {@code N} is 0/unlimited) so a truncated GET can abort while its replacement starts.
     * GCS has no SDK pool cap. Also sizes — via {@link #blobStoreConcurrency(Settings)} — the
     * metadata-discovery fan-out. Set to 0 to disable permit-based concurrency limiting entirely.
     * <p>
     * The default is {@link #defaultBlobStoreConcurrency(Settings)} rather than a fixed literal: CPU slope
     * {@code allocatedProcessors * 3} clamped to
     * {@code [}{@value #BLOB_STORE_CONCURRENCY_FLOOR}{@code , }{@value #BLOB_STORE_CONCURRENCY_CEILING}{@code ]},
     * then further limited so concurrent 8 MiB reads stay within a quarter of heap (or half the request breaker
     * when that is tighter). A positive operator override is capped by that same memory term, so a leftover
     * {@code 16} (the old floor) cannot skip the budget; {@code 0} still disables permit limiting. Operators can
     * raise it up to the memory cap (setting range 0–500) for high-throughput clusters or lower it when a store
     * throttles. The request breaker itself is Dynamic; this default is sampled when the NodeScope knob is
     * resolved at startup, so a live REQUEST update does not change concurrency until restart.
     * <p>
     * Static ({@link Setting.Property#NodeScope}): the value sizes the per-scheme semaphores and SDK pools when they
     * are built and there is no settings-update consumer to resize a live {@link java.util.concurrent.Semaphore} or
     * connection pool, so a change takes effect after a node restart.
     */
    public static final Setting<Integer> MAX_CONCURRENT_REQUESTS = Setting.intSetting(
        "esql.external.max_concurrent_requests",
        s -> Integer.toString(defaultBlobStoreConcurrency(s)),
        0,
        MAX_CONCURRENT_REQUESTS_UPPER_BOUND,
        Setting.Property.NodeScope
    );

    /**
     * Effective per-scheme blob-store permit count for this node, whether a higher
     * {@link #MAX_CONCURRENT_REQUESTS} value in the node's configuration would raise that count after a
     * restart, and whether the parse-floor is the binding constraint: raw memory slots sit below
     * {@link #BLOB_STORE_CONCURRENCY_FLOOR}, so the setting cannot raise the limit. Zero permits is
     * unraisable because there is no timeout path.
     */
    record BlobStoreConcurrency(int permits, boolean settingCanRaiseLimit, boolean parseFloorBinds) {
        BlobStoreConcurrency(int permits, boolean settingCanRaiseLimit) {
            this(permits, settingCanRaiseLimit, false);
        }
    }

    /**
     * Upper bound on how many stream-only-compressed (gzip/zstd) segmentators may occupy the
     * {@code esql_external_io} pool at once, across all queries and operators on the node. Each open streaming read
     * runs one long-lived segmentator that pins a pool thread while it blocks on its chunk/buffer queues and the
     * upstream decompress stream; its per-chunk parser tasks run on the same pool. Without a cap, enough
     * concurrently-open reads pin every pool thread and their parser tasks — queued behind the segmentators — never
     * get a thread, deadlocking the reads. Bounding concurrent segmentators
     * below the pool size guarantees threads remain free for parser tasks.
     * <p>
     * Default {@code 0} means "derive": the effective cap tracks the {@code esql_external_io} pool size
     * ({@link #externalIoThreads(Settings)}), clamped to {@code poolSize - 1} so at least one pool thread always
     * remains for parser tasks. An explicit positive value overrides the derivation (still clamped below the pool
     * size). Node-scoped: the pool is sized at startup.
     */
    public static final Setting<Integer> MAX_CONCURRENT_SEGMENTATORS = Setting.intSetting(
        "esql.external.max_concurrent_segmenters",
        0,
        0,
        4096,
        Setting.Property.NodeScope
    );

    /**
     * Effective cap on concurrent stream-only-compressed segmentators for a node, resolving {@link #MAX_CONCURRENT_SEGMENTATORS}
     * ({@code 0} = derive) and clamping the result to {@code [1, poolSize - 1]} so at least one {@code esql_external_io}
     * thread always remains for the one-shot parser tasks that a segmentator depends on. The pool size is
     * {@link #externalIoThreads(Settings)}, which sizes that pool; the derived default tracks it, so the cap is
     * {@code poolSize - 1} unless an operator sets a lower explicit value. An explicit value above {@code poolSize - 1}
     * is clamped and logged at WARN so the operator sees it was ineffective.
     * <p>
     * Degenerate case: a {@code poolSize == 1} pool (only reachable by explicitly setting
     * {@code esql.external.max_concurrent_requests=1}) floors the cap at 1, which cannot leave a free parser thread —
     * parallel streaming needs {@code poolSize >= 2} to be deadlock-free. At that size the deadlock-free path is the
     * single-pass fallback (parallelism {@code <= 1}), which runs no segmentator; a parallel streaming read on a
     * one-thread pool is a misconfiguration this cap cannot rescue.
     */
    public static int maxConcurrentSegmentators(Settings settings) {
        int poolSize = externalIoThreads(settings);
        int configured = MAX_CONCURRENT_SEGMENTATORS.get(settings);
        int desired = configured > 0 ? configured : poolSize;
        int cap = Math.max(1, Math.min(desired, poolSize - 1));
        if (configured > 0 && configured > poolSize - 1) {
            logger.warn(
                "[{}]=[{}] exceeds the esql_external_io pool headroom and was clamped to [{}] (pool size [{}] - 1) "
                    + "so a thread stays free for parser tasks; lower the setting or raise [{}] to make it effective",
                MAX_CONCURRENT_SEGMENTATORS.getKey(),
                configured,
                cap,
                poolSize,
                MAX_CONCURRENT_REQUESTS.getKey()
            );
        }
        return cap;
    }

    /**
     * Maximum total time (in seconds) to spend retrying throttled cloud API requests before giving up.
     * This is the primary (and only user-configurable) bound on throttle retries: the retry loop keeps
     * sleeping and retrying until the budget is spent, then fails the read.
     * Setting this to 0 disables the time budget; only the internal sanity cap then applies
     * (see {@code RetryPolicy.THROTTLE_RETRIES_SANITY_CAP}).
     * Valid range: [0, 300]. Default: 30 seconds.
     */
    public static final Setting<Integer> THROTTLE_MAX_RETRY_DURATION = Setting.intSetting(
        "esql.external.throttle_max_retry_duration",
        30,
        0,
        300,
        Setting.Property.NodeScope
    );

    /**
     * How long a node waits for the cluster state before failing the query with a retryable 503: a worker that has not
     * applied its first state, a coordinator waiting for a joining worker ({@code ExternalWorkerReadiness}), or a coordinator
     * whose workers for a group of splits are all gone, waiting for one that can take them; each wait bounded on its own.
     * Not documented: a healthy node applies a state in well under a second, so this is an escape hatch, not a knob to tune.
     * {@code 0} fails at once.
     */
    public static final Setting<TimeValue> WORKER_READY_TIMEOUT = Setting.timeSetting(
        "esql.external.worker_ready_timeout",
        TimeValue.timeValueSeconds(10),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The most CPU time one query that reads an external source may use, in all the components that are billed: planning, split
     * discovery, driver execution and the CPU of format readers, summed over every node. A query that exceeds it is cancelled with
     * an error that names this setting, and is reported as cancelled, so it is not billed. {@code -1} (the default) or {@code 0}
     * means no cap.
     * <p>
     * Best effort: the cap is enforced from the CPU that has been measured, which is never more than the CPU that was spent, so a
     * query is never cut that did not exceed the cap, and a query can exceed it by what is spent before it is measured. A data node
     * measures its own CPU about once a second; the coordinator learns the CPU of a data node only when that node finishes or fails.
     * A node on which thread CPU time is not available measures nothing, and the cap never fires there.
     */
    public static final Setting<TimeValue> MAX_QUERY_CPU_TIME = Setting.timeSetting(
        "esql.external.max_query_cpu_time",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * How many files split discovery lists on its first attempt when the query's row demand can be covered by a
     * prefix of the dataset. Default: 1,000 - far more files than a small LIMIT needs.
     * <p>
     * It counts matching files, not keys the store returns, so the request cost of an attempt is not bounded by it,
     * and how far apart the two run depends on the provider. Where the pattern offers a literal name prefix and the
     * provider narrows on it, the store returns only the keys under that prefix; S3 and the local filesystem do
     * that, and the providers that take the interface default instead return every key under the prefix the glob
     * sits beneath, one page per thousand keys, and select afterwards. What caps keys is
     * {@code max_listed_objects}.
     * <p>
     * Not a cap and not a correctness setting: how many rows a file holds is only known from its footer, after the
     * listing, so a prefix that turns out to hold too few rows is discarded and the dataset is listed in full. Lower
     * it and a query whose demand the prefix cannot cover pays two listings; raise it and the first attempt costs more
     * pages. Either way the answer is the same.
     * <p>
     * Not dynamic, unlike the caps below. They are read live because a cap lowered at runtime has to start refusing;
     * this is read from the settings the split provider was built with, so marking it dynamic would accept a change
     * that then did nothing.
     */
    public static final Setting<Integer> FIRST_ATTEMPT_LISTING_FILES = Setting.intSetting(
        "esql.external.first_attempt_listing_files",
        1000,
        1,
        1000000,
        Setting.Property.NodeScope
    );

    /**
     * Floor of the heap-derived {@link #MAX_DISCOVERED_FILES} default. An explicit setting may go down to 1.
     */
    static final int MIN_DISCOVERED_FILES_DEFAULT = 25_000;

    /**
     * Ceiling of the heap-derived default and the setting's max. Degenerate globs that visit more keys
     * than they keep still hit {@link #MAX_LISTED_OBJECTS} first (default
     * {@value #MAX_LISTED_OBJECTS_DEFAULT}). This bound is the kept-file / planning cap.
     */
    static final int MAX_DISCOVERED_FILES_LIMIT = 10_000_000;

    /**
     * Default {@link #MAX_LISTED_OBJECTS}. About 10,000 S3 {@code ListObjectsV2} pages at 1,000
     * keys/page. Equal to {@link #MAX_DISCOVERED_FILES_LIMIT} so a matching listing can keep the
     * heap-derived file cap; operators can raise it toward {@link #MAX_LISTED_OBJECTS_LIMIT}.
     */
    static final int MAX_LISTED_OBJECTS_DEFAULT = 10_000_000;

    /**
     * Max of {@link #MAX_LISTED_OBJECTS}. Visit-count only: kept files still stop at
     * {@link #MAX_DISCOVERED_FILES}.
     */
    static final int MAX_LISTED_OBJECTS_LIMIT = 100_000_000;

    /**
     * Share of max heap one query's discovered-file planning may occupy when the operator has not set
     * {@link #MAX_DISCOVERED_FILES}. 15% of heap is 25% of the default request breaker (60%), so a listing
     * at the derived cap stays under the breaker and a second cap-sized query can still run.
     */
    static final int DISCOVERED_FILES_HEAP_PERCENT = 15;

    /**
     * Breaker-charged bytes per kept file used to size the default cap: listing floor plus schema-map
     * allowance plus one phase-2 split shell. That is the lower bound. Hive layouts also bill
     * {@link Phase2Reservation#perMap(int)} per file for per-file partition keys and
     * {@link Phase2Reservation#VIEW_BYTES} when both map layers are live (~0.7 KiB extra at one
     * per-file key), so a Hive listing at the cap sits closer to 25% of heap than 15%. Compact
     * listings weigh less live; the breaker keeps this floor, so the file-count 400 fires before a
     * mid-planning circuit break.
     */
    static final long PLANNING_BYTES_PER_DISCOVERED_FILE = FileList.LISTING_BYTES_PER_ENTRY
        + ExternalSourceResolver.SCHEMA_MAP_BYTES_PER_FILE + Phase2Reservation.SHELL_BYTES;

    /**
     * Default {@link #MAX_DISCOVERED_FILES} from max heap: 15% of heap divided by
     * {@link #PLANNING_BYTES_PER_DISCOVERED_FILE}, clamped to
     * [{@value #MIN_DISCOVERED_FILES_DEFAULT}, {@value #MAX_DISCOVERED_FILES_LIMIT}].
     * Heap {@code <= 0} (tests, misreported JVM) yields the floor.
     */
    public static int defaultMaxDiscoveredFiles(long heapBytes) {
        if (heapBytes <= 0L) {
            return MIN_DISCOVERED_FILES_DEFAULT;
        }
        long raw = heapBytes * DISCOVERED_FILES_HEAP_PERCENT / (PLANNING_BYTES_PER_DISCOVERED_FILE * 100);
        if (raw < MIN_DISCOVERED_FILES_DEFAULT) {
            return MIN_DISCOVERED_FILES_DEFAULT;
        }
        if (raw > MAX_DISCOVERED_FILES_LIMIT) {
            return MAX_DISCOVERED_FILES_LIMIT;
        }
        return (int) raw;
    }

    /**
     * Hard cap on the number of files glob expansion keeps after listing filters ({@code _file.*})
     * before aborting. Protects against degenerate globs (e.g. {@code s3://bucket/*}) on large buckets.
     * <p>
     * The default is {@link #defaultMaxDiscoveredFiles(long)} rather than a fixed literal:
     * {@value #DISCOVERED_FILES_HEAP_PERCENT}% of the node's max heap divided by the per-file planning
     * charge (listing floor + schema-map + phase-2 shell), clamped to
     * [{@value #MIN_DISCOVERED_FILES_DEFAULT}, {@value #MAX_DISCOVERED_FILES_LIMIT}].
     * An explicit value overrides the formula and is not clipped by heap; planning memory for the kept
     * files is charged to the request breaker, so a cap the node cannot hold fails with a
     * circuit-breaking exception instead of exhausting the heap.
     * <p>
     * Under streamed reducer paging the cap is resident unclaimed files, decremented as splits
     * are claimed, plus an in-flight refill page once planned. Low-water overlap can hold two
     * planned pages, so a user cap near one LIST page (the default S3 page is 1,000 keys) may
     * trip on page 2. Prefetch LIST+filter of the next page is checked against this page alone
     * because those files are not resident until planned. {@link #MAX_LISTED_OBJECTS} stays
     * cumulative for every listing.
     * <p>
     * Coordinator listing memory bounds across shapes:
     * <ul>
     * <li><b>Phase 1 bounded prefix</b> (unfiltered {@code first_file_wins} or declared schema, no
     * stats, default file order): {@code N = min(partition_sample_size, maxDiscoveredFiles)} kept
     * files, charged {@link ExternalSourceResolver#listingPlanningCharge}
     * ({@code max(N * 700, planningBytes()) + N * 320}; {@code ~1.02 MB (~0.97 MiB)} at default
     * flat {@code N = 1,000}); filtered flat listings can also retain one-way reservations for
     * rejected partition-value or folder-range entries while finding {@code N} kept files.</li>
     * <li><b>Phase 2 single-prefix paged</b> ({@link ExternalSliceQueue}): {@code <= 3} pages (at
     * most 2 planned plus 1 unplanned prefetch) on live single-prefix FIFO queues when
     * {@code lowWater <= splitsPerPage} (such as {@code LIMIT} with {@code lowWater = 0} or
     * standard 1,000-file pages), whereas warm-cache single-prefix scans
     * ({@code openWarmPageOne} / {@code CachedListingPager}) also retain the cached listing
     * snapshot reservation until close; when {@code lowWater > splitsPerPage}, or when
     * ranked/best-first polling retains partially-drained pages across refills, additional planned
     * pages can overlap until pending splits exceed {@code lowWater} or retained pages drain.</li>
     * <li><b>Phase 2 fan-out paged</b> ({@link FileSplitProvider.SlotListingCoordinator}):
     * {@code C = 16} when blob-store permits are disabled ({@code <= 0}), otherwise
     * {@code min(16, blobStoreConcurrency) <= 16}, holding {@code <= C + 3} pages (at most 2
     * planned plus {@code C + 1} unplanned) plus {@code slots * 700} for FIFO queues when
     * {@code lowWater <= splitsPerPage}.</li>
     * <li><b>Unpaged eager &amp; listing cache</b>: capped at {@link #MAX_DISCOVERED_FILES} (~15%
     * heap default; flat-layout measured live-heap / query-held ratio {@code 0.48x-0.60x}), while
     * listing-cache admission enforces a per-entry ceiling of roughly {@code slice / 4} on compact
     * {@code estimatedBytes()}.</li>
     * </ul>
     */
    public static final Setting<Integer> MAX_DISCOVERED_FILES = Setting.intSetting(
        "esql.external.max_discovered_files",
        s -> Integer.toString(defaultMaxDiscoveredFiles(JvmInfo.jvmInfo().getMem().getHeapMax().getBytes())),
        1,
        MAX_DISCOVERED_FILES_LIMIT,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Hard cap on objects visited while listing a glob, including keys that do not match the pattern
     * and keys dropped by exclusion. Protects the LIST-page cost of a prefix that holds far more
     * objects than the query will keep. Applied independently to each glob listing, not to the query
     * as a whole: a comma-separated resource of {@code N} globs does {@code N} listings, each against
     * this cap. A rewrite-empty fallback can list the same glob a second time. The kept-files cap
     * ({@link #MAX_DISCOVERED_FILES}) is shared across that comma list. Default:
     * {@value #MAX_LISTED_OBJECTS_DEFAULT} — about 10,000 S3 {@code ListObjectsV2} pages at the
     * default page size of 1,000 keys, matching {@link #MAX_DISCOVERED_FILES_LIMIT} so a tight glob
     * can keep the heap-derived file cap. Operators can raise it up to
     * {@value #MAX_LISTED_OBJECTS_LIMIT}.
     */
    public static final Setting<Integer> MAX_LISTED_OBJECTS = Setting.intSetting(
        "esql.external.max_listed_objects",
        MAX_LISTED_OBJECTS_DEFAULT,
        1,
        MAX_LISTED_OBJECTS_LIMIT,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Ceiling on {@code listChildren} calls in one partition-pruning walk, counting issued requests
     * rather than completed ones. When the walk would exceed this, it stops descending and either
     * finishes the surviving folders or falls back to a flat listing of the prefix — the same
     * finish-versus-flat rule as below the cap. Default 3000 is the observed 2111 {@code listChildren}
     * for a 7-day hour-grain walk on the 154-prefix AWS Hive tree, plus headroom for a wider
     * account/region fan-out. Peeks are already counted in that 2111. Operators can raise it; the
     * default is not the max.
     */
    public static final Setting<Integer> MAX_DIRECTORY_LISTINGS = Setting.intSetting(
        "esql.external.max_directory_listings",
        3_000,
        1,
        1_000_000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Cap on the number of concrete paths generated by brace expansion before falling
     * back to listing. Prevents patterns like {@code {1,2,...,10000}} from generating
     * excessive HeadObject calls.
     * Default: 100 — above this, the system uses normal listing instead of per-key checks.
     */
    public static final Setting<Integer> MAX_GLOB_EXPANSION = Setting.intSetting(
        "esql.external.max_glob_expansion",
        100,
        1,
        10000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Default maximum decompression ratio for stream-only compressed text objects (CSV, TSV, NDJSON with gzip
     * or zstd). A read fails with {@code 400} once the decompressed bytes exceed this multiple of the
     * object's compressed size (checked from 1 MiB on). {@code 0} disables the check. The actual limit is the
     * per-codec setting ({@link #MAX_DECOMPRESSION_RATIO_ZSTD} for zstd), falling back to this value.
     * <p>
     * Default 200 sits above the 65:1 that DuckDB's 3 GB genome CSV reaches with gzip, while typical
     * highly compressible repeated input reaches 515:1 or more. Upper bound 100,000 keeps a hostile
     * near-{@link Integer#MAX_VALUE} ratio from overflowing the limit multiplication.
     */
    public static final Setting<Integer> MAX_DECOMPRESSION_RATIO = Setting.intSetting(
        "esql.external.max_decompression_ratio",
        200,
        0,
        100_000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Maximum decompression ratio for zstd-compressed objects; overrides {@link #MAX_DECOMPRESSION_RATIO}
     * for zstd. Default 2000: zstd can legitimately reach 583:1 on the DuckDB genome CSV at ultra compression,
     * while highly compressible repeated input reaches 11,915:1 or more. {@code 0} disables the check for zstd only.
     * Same upper bound as {@link #MAX_DECOMPRESSION_RATIO}.
     */
    public static final Setting<Integer> MAX_DECOMPRESSION_RATIO_ZSTD = Setting.intSetting(
        "esql.external.max_decompression_ratio.zstd",
        2000,
        0,
        100_000,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Default for {@link #SCHEMA_MAX_FIELDS}, matching the default of {@code index.mapping.total_fields.limit}. */
    public static final int DEFAULT_SCHEMA_MAX_FIELDS = 1000;

    /**
     * Ceiling for {@link #SCHEMA_MAX_FIELDS} and for a dataset's {@code schema_max_fields}. Unlike a mapping, which
     * grows a few fields at a time, a resolved schema is built in one go on the coordinating node from bytes the
     * caller controls, so neither the node nor a dataset may lift the cap without bound. 100,000 sits well above any
     * legitimate schema while staying far below the widths that exhaust a small heap. Long names are still bounded
     * only by the circuit breaker charge.
     */
    public static final int MAX_SCHEMA_MAX_FIELDS = 100_000;

    /**
     * Fields a format reader may materialise while resolving a file's schema before it refuses the file, counting
     * every object and leaf field the way {@code index.mapping.total_fields.limit} does. A small file can describe a
     * schema far larger than itself, and schema resolution runs on the coordinating node during planning. This is
     * the node-wide default for schema inference, read by the NDJSON, CSV, TSV and Parquet readers (ORC does not
     * enforce it yet); a dataset overrides it with its {@code schema_max_fields} key, as an index overrides its
     * mapping limit. Readers capture it from the node settings, so a change needs a restart.
     */
    public static final Setting<Integer> SCHEMA_MAX_FIELDS = Setting.intSetting(
        "esql.external.schema_max_fields",
        DEFAULT_SCHEMA_MAX_FIELDS,
        1,
        MAX_SCHEMA_MAX_FIELDS,
        Setting.Property.NodeScope
    );

    /**
     * Parses a dataset's {@code schema_max_fields} under the same bounds as {@link #SCHEMA_MAX_FIELDS}. The dataset key
     * reaches a format reader as a raw config value rather than through the setting, so the setting's own bounds never
     * see it. Returns {@code defaultValue} when the dataset does not set the key.
     */
    public static int parseDatasetSchemaMaxFields(Object value, String key, int defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        try {
            return Setting.parseInt(value.toString(), 1, MAX_SCHEMA_MAX_FIELDS, key);
        } catch (NumberFormatException e) {
            // Setting.parseInt rethrows the JDK's message, which does not name the key, when the value is not a number.
            throw new IllegalArgumentException(
                "[" + key + "] must be an integer between 1 and " + MAX_SCHEMA_MAX_FIELDS + ", got [" + value + "]",
                e
            );
        }
    }

    /**
     * Internal decoded-byte cap for text-format schema inference (CSV, TSV, NDJSON). Not a dataset key:
     * {@code schema_sample_size} is the user control for type quality, and this is the safety rail that
     * stops a file of wide rows from pulling an unbounded prefix onto the coordinator. Shared across
     * files the same way the row sample is (see {@code FormatReader#withSchemaSampleShare}), never
     * below {@code FormatReader#MIN_SHARED_SCHEMA_SAMPLE_BYTES}. 32 MiB matches ClickHouse's
     * {@code input_format_max_bytes_to_read_for_schema_inference}. A first record wider than the cap
     * cannot infer; declare a schema.
     */
    public static final ByteSizeValue DEFAULT_SCHEMA_SAMPLE_BYTES = ByteSizeValue.ofMb(32);

    /**
     * Deprecated pre-rename key for {@link #WORKLOAD_IDENTITY_ENABLED}, from before the external-dataset settings
     * were unified under {@code esql.external.*}. It shipped in released versions, so it stays registered — a node
     * carrying it in {@code elasticsearch.yml} would otherwise fail startup on an unregistered setting. Unlike the
     * yml-only cache keys (see {@code ExternalSourceCacheSettings.CACHE_ENABLED_OLD}), this key is
     * {@link Setting.Property#OperatorDynamic}: operator settings files (the reserved {@code cluster_settings} state)
     * still carry the pre-rename keys, and a registered-but-non-dynamic key would fail that update. An operator
     * update through this key propagates to consumers wired to the new keys because settings updaters compare
     * fallback-resolved values. Emits a deprecation warning when set.
     */
    public static final Setting<Boolean> WORKLOAD_IDENTITY_ENABLED_OLD = Setting.boolSetting(
        "esql.datasource.workload_identity.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic,
        Setting.Property.DeprecatedWarning
    );

    /**
     * Deprecated former name for {@link #MANAGED_IDENTITY_ENABLED}. Still honored for backwards compatibility — it is
     * the fallback source for the new key, so a {@code workload_identity.enabled} config (under the unified
     * {@code esql.external.} prefix) keeps working — and emits a deprecation warning when set. Resolves through its
     * own pre-rename key, {@link #WORKLOAD_IDENTITY_ENABLED_OLD}. Prefer {@link #MANAGED_IDENTITY_ENABLED}.
     */
    public static final Setting<Boolean> WORKLOAD_IDENTITY_ENABLED = Setting.boolSetting(
        "esql.external.workload_identity.enabled",
        WORKLOAD_IDENTITY_ENABLED_OLD,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic,
        Setting.Property.DeprecatedWarning
    );

    /**
     * Deprecated pre-rename key for {@link #MANAGED_IDENTITY_ENABLED} — see {@link #WORKLOAD_IDENTITY_ENABLED_OLD}
     * for why it stays registered and operator-dynamic. Falls back to {@link #WORKLOAD_IDENTITY_ENABLED}, preserving
     * the pre-rename resolution order: {@code esql.external.managed_identity.enabled} →
     * {@code esql.datasource.managed_identity.enabled} → {@code esql.external.workload_identity.enabled} →
     * {@code esql.datasource.workload_identity.enabled}.
     */
    public static final Setting<Boolean> MANAGED_IDENTITY_ENABLED_OLD = Setting.boolSetting(
        "esql.datasource.managed_identity.enabled",
        WORKLOAD_IDENTITY_ENABLED,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic,
        Setting.Property.DeprecatedWarning
    );

    /**
     * Enables {@code auth=managed_identity} for external data source reads, which resolves credentials from the node's
     * ambient cloud identity (IAM instance profile / IMDS on AWS and Azure, GCE metadata server on GCP)
     * rather than requiring explicit credentials in the query or datasource.
     * <p>
     * Disabled by default. Must be explicitly enabled by an operator on self-hosted, single-cloud,
     * single-tenant deployments where the node's ambient identity is the intended credential.
     * Never enable in serverless or multi-tenant deployments: ambient credentials bypass tenant isolation.
     * <p>
     * This is an operator-dynamic setting: changes take effect immediately without a node restart. When this key is
     * not set, it falls back to the deprecated {@link #MANAGED_IDENTITY_ENABLED_OLD} key's value (which in turn
     * resolves through the deprecated {@code workload_identity} keys), so reads through this setting see an
     * operator's pre-rename configuration.
     */
    public static final Setting<Boolean> MANAGED_IDENTITY_ENABLED = Setting.boolSetting(
        "esql.external.managed_identity.enabled",
        MANAGED_IDENTITY_ENABLED_OLD,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic
    );

    /**
     * Deprecated pre-rename key for {@link #FEDERATED_IDENTITY_ENABLED} — see {@link #WORKLOAD_IDENTITY_ENABLED_OLD}
     * for why it stays registered and operator-dynamic.
     */
    public static final Setting<Boolean> FEDERATED_IDENTITY_ENABLED_OLD = Setting.boolSetting(
        "esql.datasource.federated_identity.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic,
        Setting.Property.DeprecatedWarning
    );

    /**
     * Gates provisioning data sources that use workload-identity federation (e.g. S3 {@code role_arn},
     * GCS {@code sts_audience}, Azure {@code tenant_id}/{@code client_id}). A single setting covers every
     * file-based provider, since they all funnel through {@code FileDataSourceValidator} and share the
     * {@code DataSourceConfiguration#hasFederatedAuth()} mechanism.
     * <p>
     * Disabled by default. This is an operator-dynamic setting: changes take effect immediately without a node
     * restart, and it can only be changed by an operator (e.g. via file-based settings), not by an end user
     * through the public {@code _cluster/settings} API — so it can be enabled fleet-wide (or per-deployment) via
     * gitops without exposing a customer-facing toggle.
     */
    public static final Setting<Boolean> FEDERATED_IDENTITY_ENABLED = Setting.boolSetting(
        "esql.external.federated_identity.enabled",
        FEDERATED_IDENTITY_ENABLED_OLD,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic
    );

    /**
     * Deprecated pre-rename key for {@link #LOCAL_ALLOWED_PATHS} — see {@link #WORKLOAD_IDENTITY_ENABLED_OLD} for why
     * it stays registered. Unlike the identity keys it is not operator-dynamic, because the new key is restart-only
     * too: a node carrying it in {@code elasticsearch.yml} still starts and the value takes effect through the
     * fallback resolution.
     */
    public static final Setting<List<String>> LOCAL_ALLOWED_PATHS_OLD = Setting.stringListSetting(
        "esql.datasource.local_allowed_paths",
        Setting.Property.NodeScope,
        Setting.Property.DeprecatedWarning
    );

    /**
     * Allowlist of local filesystem root paths from which ES|QL {@code file://} external sources are permitted to read.
     * Mirrors {@code path.repo}: the list <em>is</em> the enable — an empty list (the default) disables local-disk reads
     * entirely. When non-empty, a {@code file://} path is allowed only if it normalizes to a location under one of the
     * listed roots; {@code ..}-escapes and anything outside every root are rejected.
     * <p>
     * This is a node-scope setting; a node restart is required for changes to take effect. When this key is not set,
     * it falls back to the deprecated {@link #LOCAL_ALLOWED_PATHS_OLD} key's value.
     */
    public static final Setting<List<String>> LOCAL_ALLOWED_PATHS = Setting.listSetting(
        "esql.external.local_allowed_paths",
        LOCAL_ALLOWED_PATHS_OLD,
        Function.identity(),
        Setting.Property.NodeScope
    );

    /**
     * {@code host:port} glob patterns an external data source's endpoint may name beyond the AWS endpoints, as
     * {@code reindex.remote.whitelist} does for remote clusters. Empty by default. A listed host may be reached
     * over plain {@code http} for {@code endpoint}; {@code sts_endpoint} always requires {@code https}, because
     * that host receives the node's OIDC token.
     */
    public static final String ALLOWED_ENDPOINT_HOSTS_KEY = "esql.external.allowed_endpoint_hosts";

    public static final Setting<List<String>> ALLOWED_ENDPOINT_HOSTS = Setting.stringListSetting(
        ALLOWED_ENDPOINT_HOSTS_KEY,
        (Setting.Validator<List<String>>) entries -> entries.forEach(ExternalSourceSettings::validateEndpointHostEntry),
        Setting.Property.NodeScope
    );

    /** Refuses an entry that cannot match anything: a bare host, a bare port, or a whole URL. */
    private static void validateEndpointHostEntry(String entry) {
        if (entry.contains("://")) {
            throw new IllegalArgumentException(
                "["
                    + ALLOWED_ENDPOINT_HOSTS_KEY
                    + "] entry ["
                    + entry
                    + "] is a URL. Entries are matched against host:port, so drop the scheme and any path."
            );
        }
        // The port separator is the last colon, after the closing bracket of an IPv6 literal.
        int afterHost = entry.startsWith("[") ? entry.indexOf(']') : 0;
        int portSeparator = afterHost < 0 ? -1 : entry.lastIndexOf(':');
        if (portSeparator < afterHost) {
            portSeparator = -1;
        }
        if (portSeparator < 0 || portSeparator == entry.length() - 1) {
            throw new IllegalArgumentException(
                "["
                    + ALLOWED_ENDPOINT_HOSTS_KEY
                    + "] entry ["
                    + entry
                    + "] names no port. Entries are matched against host:port, so write for example ["
                    + (entry.isEmpty() ? "minio.internal" : entry)
                    + ":443]."
            );
        }
        if (portSeparator == 0) {
            throw new IllegalArgumentException(
                "["
                    + ALLOWED_ENDPOINT_HOSTS_KEY
                    + "] entry ["
                    + entry
                    + "] names no host. Entries are matched against host:port, so write for example "
                    + "[minio.internal"
                    + entry
                    + "]; an entry without a host matches nothing."
            );
        }
    }

    /**
     * When true (default), a byte-budget FIFO head that has waited the rescue window without a
     * grant is admitted over the cap as a plain hold. The rescue is a logged possible-stall
     * signal (WARN plus {@code es.esql.datasources.admission.rescues.total}), not a substitute
     * for one ticket per row group. Disable to observe a hang for diagnosis. Dynamic so a
     * cluster can toggle it without restart.
     */
    public static final Setting<Boolean> ADMISSION_RESCUE_ENABLED = Setting.boolSetting(
        "esql.external.admission.rescue.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When true, external source compute requests on data nodes wait in
     * {@link org.elasticsearch.search.scheduling.QueryScheduler#admitAsync} for the estimated
     * reader memory before starting execution when {@code search.max_in_flight_query_memory} is
     * configured. Dynamic so it can be toggled without restart.
     */
    public static final Setting<Boolean> ADMISSION_DATA_NODE_ENABLED = Setting.boolSetting(
        "esql.external.admission.data_node.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * How long an external source compute request on a data node waits in
     * {@link org.elasticsearch.search.scheduling.QueryScheduler#admitAsync} for memory admission
     * before failing with 429. Dynamic so it can be tuned without restart.
     */
    public static final Setting<TimeValue> ADMISSION_DATA_NODE_TIMEOUT = Setting.timeSetting(
        "esql.external.admission.data_node.timeout",
        TimeValue.timeValueMillis(QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables coordinator-independent bounded-load Rendezvous Hashing (HRW) soft-affinity routing
     * for {@code adaptive} external split distribution and the paged-broker first page, plus
     * affinity-bucketed coalescing. Defaults to {@code true} when the ES|QL disk cache is
     * configured for split range reads ({@link ExternalSourceCacheSettings#DISK_CACHE_ENABLED} is
     * {@code true}, {@link ExternalSourceCacheSettings#DISK_CACHE_MAX_SIZE} is positive, and
     * {@link ExternalSourceCacheSettings#DISK_CACHE_RANGE_READS_ENABLED} is {@code true}), and
     * {@code false} otherwise so footer-only mode does not change routing or coalescing. The
     * default is derived from the coordinator's own node settings (even when the coordinator hosts
     * no local cache itself), so a coordinator without disk range-read caching configured keeps
     * affinity off even if data nodes have it enabled. Heterogeneous clusters should set
     * {@code esql.external.distribution.affinity.enabled} explicitly cluster-wide. Dynamic so
     * clusters can explicitly override or A/B toggle without restart.
     */
    public static final Setting<Boolean> DISTRIBUTION_AFFINITY_ENABLED = Setting.boolSetting(
        "esql.external.distribution.affinity.enabled",
        settings -> Boolean.toString(
            ExternalSourceCacheSettings.DISK_CACHE_ENABLED.get(settings)
                && ExternalSourceCacheSettings.DISK_CACHE_MAX_SIZE.get(settings).getBytes() > 0
                && ExternalSourceCacheSettings.DISK_CACHE_RANGE_READS_ENABLED.get(settings)
        ),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables parallel key-range splitting for large flat object-store listings on the async rail.
     * Dynamic so a cluster can toggle it without restart.
     */
    public static final Setting<Boolean> KEY_RANGE_SPLIT_ENABLED = Setting.boolSetting(
        "esql.external.listing.key_range_split.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static List<Setting<?>> settings() {
        return List.of(
            MAX_CONCURRENT_REQUESTS,
            MAX_CONCURRENT_SEGMENTATORS,
            THROTTLE_MAX_RETRY_DURATION,
            WORKER_READY_TIMEOUT,
            MAX_QUERY_CPU_TIME,
            FIRST_ATTEMPT_LISTING_FILES,
            MAX_DISCOVERED_FILES,
            MAX_LISTED_OBJECTS,
            MAX_DIRECTORY_LISTINGS,
            MAX_GLOB_EXPANSION,
            KEY_RANGE_SPLIT_ENABLED,
            MAX_DECOMPRESSION_RATIO,
            MAX_DECOMPRESSION_RATIO_ZSTD,
            SCHEMA_MAX_FIELDS,
            ADMISSION_RESCUE_ENABLED,
            ADMISSION_DATA_NODE_ENABLED,
            ADMISSION_DATA_NODE_TIMEOUT,
            DISTRIBUTION_AFFINITY_ENABLED,
            WORKLOAD_IDENTITY_ENABLED,
            WORKLOAD_IDENTITY_ENABLED_OLD,
            MANAGED_IDENTITY_ENABLED,
            MANAGED_IDENTITY_ENABLED_OLD,
            FEDERATED_IDENTITY_ENABLED,
            FEDERATED_IDENTITY_ENABLED_OLD,
            LOCAL_ALLOWED_PATHS,
            LOCAL_ALLOWED_PATHS_OLD,
            ALLOWED_ENDPOINT_HOSTS
        );
    }
}
