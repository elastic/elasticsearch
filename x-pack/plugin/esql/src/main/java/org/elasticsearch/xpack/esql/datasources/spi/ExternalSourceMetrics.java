/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.metric.MetricAttributes;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceTelemetryVocabulary.Type;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Node-level holder for the ES|QL external-data-source operational metrics, published through the
 * node {@link MeterRegistry} (APM/OTLP) for serverless dashboards and alerts. Mirrors the
 * {@code RepositoriesMetrics} / {@code PlanTelemetryManager} idiom: instruments are registered once in
 * the constructor and recorded at the event.
 * <p>
 * This first cut covers the object-store read layer. The per-{@code StorageObject}
 * {@link StorageObjectMetricsCounters} already tracks request count, request nanos, bytes read and
 * retries for the query profile; this holder bridges those same events to the registry. The counters
 * call {@link #recordRequest} / {@link #recordRetry} / {@link #recordBytes} once a metrics holder is
 * attached to them (see {@code StorageObject#attachMetrics}); when none is attached they use {@link #NOOP}.
 */
public final class ExternalSourceMetrics {

    /** One completed object-store read request on a scanned data object. */
    public static final String STORAGE_REQUESTS_TOTAL = "es.esql.datasources.storage.requests.total";

    /** Wall time of a single object-store read request, in milliseconds. */
    public static final String STORAGE_REQUESTS_DURATION = "es.esql.datasources.storage.requests.duration.histogram";

    /** Physical bytes received from object-store reads, before outer decompression. */
    public static final String STORAGE_BYTES_READ_TOTAL = "es.esql.datasources.storage.bytes_read.total";

    /** Automatic retries issued by the cross-provider retry decorator. */
    public static final String STORAGE_RETRIES_TOTAL = "es.esql.datasources.storage.retries.total";

    /**
     * Object-store reads that exhausted the retry policy and gave up with a terminal failure.
     * <p>
     * Word choice is deliberate: {@code errors} here (object-store read give-up) and {@code failures} on
     * {@link #DISCOVERY_FAILURES_TOTAL} (discovery/resolution failure) name two distinct event classes and must not
     * be "unified" into one term — they match the source issue's taxonomy.
     */
    public static final String STORAGE_ERRORS_TOTAL = "es.esql.datasources.storage.errors.total";

    /** Object-store reads whose terminal failure was a provider throttling / rate-limit response. */
    public static final String STORAGE_THROTTLED_TOTAL = "es.esql.datasources.storage.throttled.total";

    /** Time an object-store read spent sleeping in retry backoff before it completed or gave up, in milliseconds. */
    public static final String STORAGE_READ_STALL_DURATION = "es.esql.datasources.storage.read_stall.duration.histogram";

    /**
     * One completed external-source query at the coordinator, dimensioned by {@link #OUTCOME_ATTRIBUTE} and
     * {@link #CLIENT_ATTRIBUTE}, and on failure by {@link #ERROR_TYPE_ATTRIBUTE} and {@link #STATUS_ATTRIBUTE}. Storage type and
     * format are on {@link #QUERIES_BY_SOURCE_TOTAL} instead, to keep this instrument's cardinality bounded. Counts
     * queries whose ANALYZED plan contained an external source; a query that fails DURING analysis (before the
     * external-source flag is set) is not attributed here — its discovery failure is captured by
     * {@link #DISCOVERY_FAILURES_TOTAL} instead.
     */
    public static final String QUERIES_TOTAL = "es.esql.datasources.queries.total";

    /** Wall time of a completed external-source query, in milliseconds. */
    public static final String QUERY_DURATION = "es.esql.datasources.query.duration.histogram";

    /**
     * External-source queries split by storage type and format, dimensioned by {@link #OUTCOME_ATTRIBUTE},
     * {@link #TYPE_ATTRIBUTE} and {@link #FORMAT_ATTRIBUTE}. It is a separate instrument from {@link #QUERIES_TOTAL} so that the
     * client and failure dimensions do not multiply with the storage type and format.
     */
    public static final String QUERIES_BY_SOURCE_TOTAL = "es.esql.datasources.queries.by_source.total";

    /**
     * Wall time of external-source queries split by storage type and format, dimensioned by {@link #OUTCOME_ATTRIBUTE},
     * {@link #TYPE_ATTRIBUTE} and {@link #FORMAT_ATTRIBUTE}. The counterpart of {@link #QUERIES_BY_SOURCE_TOTAL}.
     */
    public static final String QUERY_BY_SOURCE_DURATION = "es.esql.datasources.query.by_source.duration.histogram";

    /** External-source queries that ended in cancellation, dimensioned by {@link #CLIENT_ATTRIBUTE}. */
    public static final String QUERIES_CANCELLED_TOTAL = "es.esql.datasources.queries.cancelled.total";

    /** External-source queries that returned partial results, dimensioned by {@link #CLIENT_ATTRIBUTE}. */
    public static final String QUERIES_PARTIAL_TOTAL = "es.esql.datasources.queries.partial.total";

    /**
     * Time from an external-source scan operator's start to its first emitted page, in milliseconds. A per-scan
     * proxy for time-to-first-row: it is measured per scan operator (captured at operator construction, after
     * planning and discovery), so a single query with several external-source scans records several observations.
     */
    public static final String QUERY_TIME_TO_FIRST_ROW = "es.esql.datasources.query.time_to_first_row.histogram";

    /**
     * Wall time of external-source discovery resolution per resolved path, in milliseconds. Recorded once per
     * discovery pass, so a query with multiple comma-separated paths records several observations (not one per
     * query). This is resolve time INCLUDING listing cache hits: on a cache hit the underlying glob expansion /
     * listing is skipped, so the sample is a near-zero resolve time paired with the cached file/byte counts. It is
     * therefore a resolve-cost quantity, not a pure listing-latency quantity — a bimodal distribution (cheap hits,
     * expensive misses) is expected.
     */
    public static final String DISCOVERY_DURATION = "es.esql.datasources.discovery.duration.histogram";

    /** Number of files discovered by external-source listing per resolved path (a query may resolve several). */
    public static final String DISCOVERY_FILES_SCANNED = "es.esql.datasources.discovery.files_scanned.histogram";

    /** Total size of the files found by external-source listing per resolved path (a query may resolve several): not bytes read. */
    public static final String DISCOVERY_BYTES_LISTED = "es.esql.datasources.discovery.bytes_listed.histogram";

    /**
     * External-source discovery attempts that failed to resolve, dimensioned by {@link #TYPE_ATTRIBUTE},
     * {@link #ERROR_TYPE_ATTRIBUTE} and {@link #STATUS_ATTRIBUTE}.
     */
    public static final String DISCOVERY_FAILURES_TOTAL = "es.esql.datasources.discovery.failures.total";

    /**
     * Files whose metadata one per-file gather resolved for a path, from storage or the schema cache (the anchor
     * file included), on the {@link #DISCOVERY_FILES_SCANNED} attributes. Recorded only by passes that run a
     * successful gather, so it has fewer samples than {@link #DISCOVERY_FILES_SCANNED}. Below the listed file count
     * when the gather stopped early: a {@link #DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL refused} fan-out, or a
     * non-cacheable one, whose remaining reads would buy nothing. A fan-out sized from the anchor stops at 1; one
     * sized at a later file can reach that file's index plus the read permits. Not object-store I/O: a warm gather
     * resolves every file without a request.
     */
    public static final String DISCOVERY_METADATA_FILES_RESOLVED = "es.esql.datasources.discovery.metadata_files_resolved.histogram";

    /**
     * Multi-file gathers whose schema fan-out was refused schema-cache admission, on the
     * {@link #DISCOVERY_FILES_SCANNED} attributes. A refused fan-out retains no entry and may stop reading per-file
     * metadata early (see {@link #DISCOVERY_METADATA_FILES_RESOLVED}).
     */
    public static final String DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL = "es.esql.datasources.discovery.schema_fan_out.refused.total";

    /** Rows parsed out of a format reader by the external-source scan operator. */
    public static final String PARSE_ROWS_TOTAL = "es.esql.datasources.parse.rows.total";

    /**
     * Cumulative wall-clock time an external-source scan operator spent reading and parsing an object, in milliseconds.
     */
    public static final String PARSE_DURATION = "es.esql.datasources.parse.duration.histogram";

    /**
     * Cumulative CPU time an external-source scan operator spent reading and parsing an object, in milliseconds.
     */
    public static final String PARSE_CPU_DURATION = "es.esql.datasources.parse.cpu_duration.histogram";

    /**
     * Number of splits scanned by an external-source scan operator. A scan/parse-phase quantity — the per-operator
     * count of splits this scan actually processed — sibling of {@link #PARSE_ROWS_TOTAL} / {@link #PARSE_DURATION}.
     */
    public static final String PARSE_SPLITS_SCANNED = "es.esql.datasources.parse.splits_scanned.histogram";

    /** Reader-pool submissions rejected because the parsing executor was saturated. */
    public static final String READER_POOL_REJECTED_TOTAL = "es.esql.datasources.reader.pool.rejected.total";

    /** External-source reads rejected by a circuit breaker. */
    public static final String BREAKER_TRIPPED_TOTAL = "es.esql.datasources.breaker.tripped.total";

    /** Cache entries warmed by background external-dataset warming, dimensioned by entry kind. */
    public static final String WARMING_ENTRIES_TOTAL = "es.esql.datasources.warming.entries.total";

    /** Bytes read from object storage by background external-dataset warming. */
    public static final String WARMING_BYTES_READ_TOTAL = "es.esql.datasources.warming.bytes_read.total";

    /** Object-store requests issued by background external-dataset warming. */
    public static final String WARMING_REQUESTS_TOTAL = "es.esql.datasources.warming.requests.total";

    /** Cumulative wall-clock duration of background external-dataset warming runs, in milliseconds. */
    public static final String WARMING_DURATION_MS_TOTAL = "es.esql.datasources.warming.duration_ms.total";

    /** Background external-dataset warming runs aborted before completion, dimensioned by reason. */
    public static final String WARMING_ABORTED_TOTAL = "es.esql.datasources.warming.aborted.total";

    public static final String WARMING_ENTRY_ATTRIBUTE = "es_datasource_warming_entry";
    public static final String WARMING_REASON_ATTRIBUTE = "es_datasource_warming_reason";

    /** Disk-cache hits, dimensioned by {@link #CACHE_KIND_ATTRIBUTE} ({@code data} or {@code metadata}). */
    public static final String DISK_CACHE_HITS_TOTAL = "es.esql.datasources.cache.disk.hits.total";

    /** Disk-cache misses, dimensioned by {@link #CACHE_KIND_ATTRIBUTE} ({@code data} or {@code metadata}). */
    public static final String DISK_CACHE_MISSES_TOTAL = "es.esql.datasources.cache.disk.misses.total";

    /** Bytes served from the disk cache, dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_BYTES_FROM_CACHE_TOTAL = "es.esql.datasources.cache.disk.bytes_from_cache.total";

    /** Bytes fetched from source storage on disk-cache misses, dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_BYTES_FROM_SOURCE_TOTAL = "es.esql.datasources.cache.disk.bytes_from_source.total";

    /** Disk-cache bypasses, dimensioned by {@link #CACHE_BYPASS_REASON_ATTRIBUTE}. */
    public static final String DISK_CACHE_BYPASS_TOTAL = "es.esql.datasources.cache.disk.bypass.total";

    /** Requested bytes for bypassed disk-cache reads where the length is known, dimensioned by {@link #CACHE_BYPASS_REASON_ATTRIBUTE}. */
    public static final String DISK_CACHE_BYPASS_BYTES_TOTAL = "es.esql.datasources.cache.disk.bypass_bytes.total";

    /** Disk-cache writes rejected by the admission doorkeeper, dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_NOT_ADMITTED_TOTAL = "es.esql.datasources.cache.disk.not_admitted.total";

    /** Successful disk-cache index publications (not raw physical I/O), dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_WRITES_TOTAL = "es.esql.datasources.cache.disk.writes.total";

    /** Bytes published to the disk-cache index, dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_BYTES_WRITTEN_TOTAL = "es.esql.datasources.cache.disk.bytes_written.total";

    /** Disk-cache writes dropped before publication (e.g. pressure or queue limits), dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_DROPPED_TOTAL = "es.esql.datasources.cache.disk.dropped.total";

    /** Disk-cache slab evictions attributed to the triggering write's kind, dimensioned by {@link #CACHE_KIND_ATTRIBUTE}. */
    public static final String DISK_CACHE_EVICTIONS_TOTAL = "es.esql.datasources.cache.disk.evictions.total";

    public static final String CACHE_KIND_ATTRIBUTE = "es_datasource_cache_kind";
    public static final String CACHE_KIND_DATA = "data";
    public static final String CACHE_KIND_METADATA = "metadata";

    public static final String CACHE_BYPASS_REASON_ATTRIBUTE = "es_datasource_cache_bypass_reason";
    public static final String CACHE_BYPASS_OVERSIZED = "oversized";
    public static final String CACHE_BYPASS_SYNC = "sync";
    public static final String CACHE_BYPASS_STREAM = "stream";
    public static final String CACHE_BYPASS_OTHER = "other";

    /**
     * One data-source or dataset CRUD change (create / update / delete / rejected / open / close), dimensioned by
     * kind, op, type, and (on rejected) reason.
     */
    public static final String CONFIG_CHANGES_TOTAL = "es.esql.datasources.config.changes.total";

    /**
     * Storage and CRUD type dimension, normalised to {@link DataSourceTelemetryVocabulary.Type} via
     * {@link Type#fromScheme(String)}: {@code s3}, {@code gcs}, {@code azure}, {@code http},
     * {@code local}, {@code unknown}. On the by-source query instruments it also takes {@link #MIXED}.
     */
    public static final String TYPE_ATTRIBUTE = "es_datasource_type";

    /**
     * Scan-format dimension on the four scan-operator instruments and on the by-source query instruments, a closed set:
     * {@code parquet}, {@code csv}, {@code tsv}, {@code ndjson}, {@code orc}, {@code other}, {@code unresolved}. On the
     * by-source query instruments it also takes {@link #MIXED}.
     */
    public static final String FORMAT_ATTRIBUTE = "es_datasource_format";

    /** CRUD object kind: {@code datasource} or {@code dataset}. */
    public static final String KIND_ATTRIBUTE = "es_datasource_kind";

    /** CRUD operation: {@code created}, {@code updated}, {@code deleted}, {@code rejected}, {@code opened}, {@code closed}. */
    public static final String OP_ATTRIBUTE = "es_datasource_op";

    /** Rejection reason, present only when {@link #OP_ATTRIBUTE} is {@code rejected}. */
    public static final String REASON_ATTRIBUTE = "es_datasource_reason";

    /**
     * HTTP status of the failure, a handful of {@link org.elasticsearch.rest.RestStatus} codes in practice (never a free
     * string). Present only on failed external-source queries ({@link #OUTCOME_ATTRIBUTE} {@code failure}), failed
     * discovery attempts and rejected configuration changes.
     */
    public static final String STATUS_ATTRIBUTE = "es_datasource_status";

    /**
     * Failure category, a closed set ({@link DataSourceUsageAccumulator#ERROR_TYPE_NAMES}). Uses the unprefixed
     * {@link MetricAttributes#ERROR_TYPE} name, which the APM metric validator allows as a standard attribute.
     * Present on the same series as {@link #STATUS_ATTRIBUTE}, except rejected configuration changes (which have
     * {@link #REASON_ATTRIBUTE} instead).
     */
    public static final String ERROR_TYPE_ATTRIBUTE = MetricAttributes.ERROR_TYPE;

    /**
     * Schema-resolution dimension on the discovery histograms, a closed low-cardinality set:
     * {@code first_file_wins}, {@code union_by_name}, {@code strict}.
     */
    public static final String SCHEMA_RESOLUTION_ATTRIBUTE = "es_datasource_schema_resolution";

    /**
     * Whether the discovery pass stopped at a key bound instead of enumerating the dataset. Without this the
     * duration histogram and the file-count distribution mix two populations: a pass that answered a schema from
     * one page, and one that walked the whole glob. The second is what "discovery cost" is asked about, and the
     * first would otherwise read as the dataset having got smaller and faster.
     */
    public static final String TRUNCATED_ATTRIBUTE = "es_datasource_listing_truncated";

    /**
     * Query-outcome dimension, a closed low-cardinality set: {@code success}, {@code failure}, {@code cancelled}.
     */
    public static final String OUTCOME_ATTRIBUTE = "es_datasource_outcome";

    /** Successful query outcome. */
    public static final String OUTCOME_SUCCESS = "success";

    /** Failed query outcome (non-cancellation error). */
    public static final String OUTCOME_FAILURE = "failure";

    /** Cancelled query outcome. */
    public static final String OUTCOME_CANCELLED = "cancelled";

    /**
     * Client dimension on the query instruments, a closed low-cardinality set derived from the
     * {@code X-elastic-product-origin} request header (see {@link #clientFromOrigin(String)}). The raw header value is
     * never a label: an unbounded origin string would explode the series count.
     */
    public static final String CLIENT_ATTRIBUTE = "es_datasource_client";

    /** The label of a query whose external sources disagree on a storage type or a format. */
    public static final String MIXED = DataSourceUsageAccumulator.MIXED;

    /** Query sent by Kibana ({@code X-elastic-product-origin: kibana}). */
    public static final String CLIENT_KIBANA = DataSourceUsageAccumulator.CLIENT_KIBANA;

    /** Query that carried no {@code X-elastic-product-origin} header, or a blank one. */
    public static final String CLIENT_NONE = DataSourceUsageAccumulator.CLIENT_NONE;

    /** Query that carried an origin header with any value other than the named ones above. */
    public static final String CLIENT_OTHER = DataSourceUsageAccumulator.CLIENT_OTHER;

    /** The closed set of client labels, shared with the phone-home counters. */
    public static final List<String> CLIENT_NAMES = DataSourceUsageAccumulator.CLIENT_NAMES;

    /**
     * CPU-component dimension on {@link #QUERY_CPU_TOTAL}, a closed set:
     * {@code execution}, {@code read}, {@code planning}, {@code split_discovery}.
     */
    public static final String CPU_COMPONENT_ATTRIBUTE = "es_datasource_cpu_component";

    /**
     * Real per-thread CPU time (via {@code ThreadMXBean}) spent by drivers executing the query, plus the CPU time
     * operators meter on other threads for their driver, such as parallel aggregation workers and the connector producer
     * threads of {@code AsyncConnectorSourceOperatorFactory}. File-based format-reader producer threads are reported
     * under {@link #CPU_COMPONENT_READ}.
     */
    public static final String CPU_COMPONENT_EXECUTION = "execution";

    /** Real per-thread CPU time spent by format-reader producer threads (via {@code ThreadMXBean}). */
    public static final String CPU_COMPONENT_READ = "read";

    /** Real CPU time spent planning the query ({@code EsqlQueryProfile#planningCpuNanos}), as used by the Serverless billing formula. */
    public static final String CPU_COMPONENT_PLANNING = "planning";

    /** Real per-thread CPU time spent by split-discovery (via {@code ThreadMXBean}). */
    public static final String CPU_COMPONENT_SPLIT_DISCOVERY = "split_discovery";

    /**
     * Total CPU consumed by successful external-source queries, broken down by
     * {@link #CPU_COMPONENT_ATTRIBUTE}. Unit: nanoseconds. Intended to approximate the Serverless
     * billing signal; exact alignment may drift as the billing formula evolves.
     */
    public static final String QUERY_CPU_TOTAL = "es.esql.datasources.query.cpu.total";

    /**
     * CPU consumed by external-source queries that failed or were cancelled, broken down by
     * {@link #CPU_COMPONENT_ATTRIBUTE} and by {@link #OUTCOME_ATTRIBUTE} ({@code failure} or {@code cancelled}). Unit:
     * nanoseconds. These queries are not billed, so their CPU is not part of {@link #QUERY_CPU_TOTAL}, which keeps matching the
     * billed signal; it is a metric of its own so that what they cost can be told from it. It holds what is known to have been
     * done before the query ended, which can be less than what was done.
     */
    public static final String QUERY_UNSUCCESSFUL_CPU_TOTAL = "es.esql.datasources.query.cpu.unsuccessful.total";

    /**
     * No-op holder backed by {@link MeterRegistry#NOOP}, used where no node registry is available
     * (decorators with no attached holder, tests) so call sites never branch on null. The
     * {@link DataSourceUsageAccumulator} is null on this singleton so it never accumulates shared
     * state across tests or unattached decorators.
     */
    public static final ExternalSourceMetrics NOOP = new ExternalSourceMetrics(MeterRegistry.NOOP, null);

    private static final Logger logger = LogManager.getLogger(ExternalSourceMetrics.class);

    @Nullable
    private final DataSourceUsageAccumulator usageAccumulator;

    /**
     * Pre-built, immutable single-entry {@link #TYPE_ATTRIBUTE} attribute maps for the closed
     * {@link Type} set, so the common case never allocates a fresh map per record call. Mirrors
     * {@code ShardChangesObserver}'s pre-built per-value attribute maps and {@code RepositoriesMetrics}'s
     * {@code createAttributesMap}. Looked up via {@link #typeAttrs(String)}. Thread-safe: immutable
     * maps; every {@link Type} token is present so lookups never allocate.
     */
    private static final Map<String, Map<String, Object>> TYPE_ATTRIBUTES = Arrays.stream(Type.values())
        .collect(Collectors.toUnmodifiableMap(Type::key, t -> Map.of(TYPE_ATTRIBUTE, t.key())));

    /**
     * Pre-built {@link #TYPE_ATTRIBUTE}×{@link #FORMAT_ATTRIBUTE} maps for the four scan-operator instruments.
     * Keyed {@code type + '\0' + format}. Every closed combination is present so lookups never allocate.
     */
    private static final Map<String, Map<String, Object>> TYPE_FORMAT_ATTRIBUTES = typeFormatAttributes();

    /**
     * Pre-built {@link #TYPE_ATTRIBUTE}×{@link #SCHEMA_RESOLUTION_ATTRIBUTE} maps for discovery histograms.
     * Keyed {@code type + '\0' + schema_resolution}. Every closed combination is present so lookups never allocate.
     */
    private static final Map<String, Map<String, Object>> TYPE_SCHEMA_RESOLUTION_ATTRIBUTES = typeSchemaResolutionAttributes();

    /** Pre-built, immutable single-entry {@link #OUTCOME_ATTRIBUTE} attribute maps for the closed outcome set. */
    private static final Map<String, Map<String, Object>> OUTCOME_ATTRIBUTES = Map.of(
        OUTCOME_SUCCESS,
        Map.of(OUTCOME_ATTRIBUTE, OUTCOME_SUCCESS),
        OUTCOME_FAILURE,
        Map.of(OUTCOME_ATTRIBUTE, OUTCOME_FAILURE),
        OUTCOME_CANCELLED,
        Map.of(OUTCOME_ATTRIBUTE, OUTCOME_CANCELLED)
    );

    /** Pre-built, immutable single-entry {@link #CPU_COMPONENT_ATTRIBUTE} attribute maps for the closed CPU-component set. */
    private static final Map<String, Map<String, Object>> CPU_COMPONENT_ATTRIBUTES = Map.of(
        CPU_COMPONENT_EXECUTION,
        Map.of(CPU_COMPONENT_ATTRIBUTE, CPU_COMPONENT_EXECUTION),
        CPU_COMPONENT_READ,
        Map.of(CPU_COMPONENT_ATTRIBUTE, CPU_COMPONENT_READ),
        CPU_COMPONENT_PLANNING,
        Map.of(CPU_COMPONENT_ATTRIBUTE, CPU_COMPONENT_PLANNING),
        CPU_COMPONENT_SPLIT_DISCOVERY,
        Map.of(CPU_COMPONENT_ATTRIBUTE, CPU_COMPONENT_SPLIT_DISCOVERY)
    );

    /**
     * Pre-built, immutable {@link #OUTCOME_ATTRIBUTE} and {@link #CPU_COMPONENT_ATTRIBUTE} attribute maps of
     * {@link #QUERY_UNSUCCESSFUL_CPU_TOTAL}, by outcome and then by component.
     */
    private static final Map<String, Map<String, Map<String, Object>>> UNSUCCESSFUL_CPU_ATTRIBUTES = Map.of(
        OUTCOME_FAILURE,
        unsuccessfulCpuAttributes(OUTCOME_FAILURE),
        OUTCOME_CANCELLED,
        unsuccessfulCpuAttributes(OUTCOME_CANCELLED)
    );

    private static Map<String, Map<String, Object>> unsuccessfulCpuAttributes(String outcome) {
        Map<String, Map<String, Object>> byComponent = new HashMap<>();
        for (String component : List.of(
            CPU_COMPONENT_EXECUTION,
            CPU_COMPONENT_READ,
            CPU_COMPONENT_PLANNING,
            CPU_COMPONENT_SPLIT_DISCOVERY
        )) {
            byComponent.put(component, Map.of(OUTCOME_ATTRIBUTE, outcome, CPU_COMPONENT_ATTRIBUTE, component));
        }
        return Map.copyOf(byComponent);
    }

    private final LongCounter requestsTotal;
    private final LongHistogram requestDuration;
    private final LongCounter bytesReadTotal;
    private final LongCounter retriesTotal;
    private final LongCounter errorsTotal;
    private final LongCounter throttledTotal;
    private final LongHistogram readStallDuration;
    private final LongCounter queriesTotal;
    private final LongHistogram queryDuration;
    private final LongCounter queriesBySourceTotal;
    private final LongHistogram queryBySourceDuration;
    private final LongCounter queriesCancelledTotal;
    private final LongCounter queriesPartialTotal;
    private final LongHistogram queryTimeToFirstRow;
    private final LongHistogram discoveryDuration;
    private final LongHistogram discoveryFilesScanned;
    private final LongHistogram discoveryBytesListed;
    private final LongCounter discoveryFailuresTotal;
    private final LongHistogram discoveryMetadataFilesResolved;
    private final LongCounter discoverySchemaFanOutRefusedTotal;
    private final LongCounter parseRowsTotal;
    private final LongHistogram parseDuration;
    private final LongHistogram parseCpuDuration;
    private final LongHistogram parseSplitsScanned;
    private final LongCounter readerPoolRejectedTotal;
    private final LongCounter breakerTrippedTotal;
    private final LongCounter configChangesTotal;
    private final LongCounter queryCpuTotal;
    private final LongCounter queryUnsuccessfulCpuTotal;
    private final LongCounter warmingEntriesTotal;
    private final LongCounter warmingBytesReadTotal;
    private final LongCounter warmingRequestsTotal;
    private final LongCounter warmingDurationMsTotal;
    private final LongCounter warmingAbortedTotal;
    private final LongCounter diskCacheHitsTotal;
    private final LongCounter diskCacheMissesTotal;
    private final LongCounter diskCacheBytesFromCacheTotal;
    private final LongCounter diskCacheBytesFromSourceTotal;
    private final LongCounter diskCacheBypassTotal;
    private final LongCounter diskCacheBypassBytesTotal;
    private final LongCounter diskCacheNotAdmittedTotal;
    private final LongCounter diskCacheWritesTotal;
    private final LongCounter diskCacheBytesWrittenTotal;
    private final LongCounter diskCacheDroppedTotal;
    private final LongCounter diskCacheEvictionsTotal;

    private static final Map<String, Object> CACHE_KIND_DATA_ATTRIBUTES = Map.of(CACHE_KIND_ATTRIBUTE, CACHE_KIND_DATA);
    private static final Map<String, Object> CACHE_KIND_METADATA_ATTRIBUTES = Map.of(CACHE_KIND_ATTRIBUTE, CACHE_KIND_METADATA);
    private static final Map<String, Map<String, Object>> CACHE_BYPASS_REASON_ATTRIBUTES = Map.of(
        CACHE_BYPASS_OVERSIZED,
        Map.of(CACHE_BYPASS_REASON_ATTRIBUTE, CACHE_BYPASS_OVERSIZED),
        CACHE_BYPASS_SYNC,
        Map.of(CACHE_BYPASS_REASON_ATTRIBUTE, CACHE_BYPASS_SYNC),
        CACHE_BYPASS_STREAM,
        Map.of(CACHE_BYPASS_REASON_ATTRIBUTE, CACHE_BYPASS_STREAM),
        CACHE_BYPASS_OTHER,
        Map.of(CACHE_BYPASS_REASON_ATTRIBUTE, CACHE_BYPASS_OTHER)
    );

    private static final List<Map<String, Object>> WARMING_ENTRY_ATTRIBUTES = DataSourceUsageAccumulator.WARMING_ENTRY_NAMES.stream()
        .<Map<String, Object>>map(name -> Map.of(WARMING_ENTRY_ATTRIBUTE, name))
        .toList();
    private static final List<Map<String, Object>> WARMING_ABORT_ATTRIBUTES = DataSourceUsageAccumulator.WARMING_ABORT_NAMES.stream()
        .<Map<String, Object>>map(name -> Map.of(WARMING_REASON_ATTRIBUTE, name))
        .toList();

    public ExternalSourceMetrics(MeterRegistry meterRegistry) {
        this(meterRegistry, null);
    }

    /**
     * Creates a metrics holder that publishes to both the {@link MeterRegistry} (APM/OTLP) and the
     * provided {@link DataSourceUsageAccumulator} (phone-home). Pass {@code null} for the accumulator
     * to get APM-only behaviour (equivalent to the single-argument constructor).
     */
    public ExternalSourceMetrics(MeterRegistry meterRegistry, @Nullable DataSourceUsageAccumulator usageAccumulator) {
        this.usageAccumulator = usageAccumulator;
        this.requestsTotal = meterRegistry.registerLongCounter(
            STORAGE_REQUESTS_TOTAL,
            "Object-store read requests on data objects scanned by ES|QL external data sources "
                + "(excludes resolution, listing and metadata calls)",
            "unit"
        );
        this.requestDuration = meterRegistry.registerLongHistogram(
            STORAGE_REQUESTS_DURATION,
            "Wall time of a single ES|QL external object-store read request",
            "ms"
        );
        this.bytesReadTotal = meterRegistry.registerLongCounter(
            STORAGE_BYTES_READ_TOTAL,
            "Bytes read from object storage by ES|QL external data sources, before decompression",
            "bytes"
        );
        this.retriesTotal = meterRegistry.registerLongCounter(
            STORAGE_RETRIES_TOTAL,
            "Automatic retries of object-store reads by ES|QL external data sources",
            "unit"
        );
        this.errorsTotal = meterRegistry.registerLongCounter(
            STORAGE_ERRORS_TOTAL,
            "Object-store reads by ES|QL external data sources that exhausted retries and gave up",
            "unit"
        );
        this.throttledTotal = meterRegistry.registerLongCounter(
            STORAGE_THROTTLED_TOTAL,
            "Object-store reads by ES|QL external data sources that terminally failed with a provider throttling response",
            "unit"
        );
        this.readStallDuration = meterRegistry.registerLongHistogram(
            STORAGE_READ_STALL_DURATION,
            "Time an ES|QL external object-store read spent sleeping in retry backoff",
            "ms"
        );
        this.queriesTotal = meterRegistry.registerLongCounter(
            QUERIES_TOTAL,
            "ES|QL queries that scanned an external data source, dimensioned by outcome",
            "unit"
        );
        this.queryDuration = meterRegistry.registerLongHistogram(
            QUERY_DURATION,
            "Wall time of an ES|QL query that scanned an external data source",
            "ms"
        );
        this.queriesBySourceTotal = meterRegistry.registerLongCounter(
            QUERIES_BY_SOURCE_TOTAL,
            "ES|QL queries that scanned an external data source, dimensioned by outcome, storage type and format",
            "unit"
        );
        this.queryBySourceDuration = meterRegistry.registerLongHistogram(
            QUERY_BY_SOURCE_DURATION,
            "Wall time of an ES|QL query that scanned an external data source, dimensioned by outcome, storage type and format",
            "ms"
        );
        this.queriesCancelledTotal = meterRegistry.registerLongCounter(
            QUERIES_CANCELLED_TOTAL,
            "ES|QL external-data-source queries that ended in cancellation",
            "unit"
        );
        this.queriesPartialTotal = meterRegistry.registerLongCounter(
            QUERIES_PARTIAL_TOTAL,
            "ES|QL external-data-source queries that returned partial results",
            "unit"
        );
        this.queryTimeToFirstRow = meterRegistry.registerLongHistogram(
            QUERY_TIME_TO_FIRST_ROW,
            "Time from an ES|QL external-data-source scan operator's start to its first emitted page",
            "ms"
        );
        this.discoveryDuration = meterRegistry.registerLongHistogram(
            DISCOVERY_DURATION,
            "Wall time of ES|QL external-data-source discovery (glob expansion / listing) for one query",
            "ms"
        );
        this.discoveryFilesScanned = meterRegistry.registerLongHistogram(
            DISCOVERY_FILES_SCANNED,
            "Files discovered by ES|QL external-data-source listing for one query",
            "unit"
        );
        this.discoveryBytesListed = meterRegistry.registerLongHistogram(
            DISCOVERY_BYTES_LISTED,
            "Total size of the files listed (not bytes read) by ES|QL external-data-source listing for one query",
            "bytes"
        );
        this.discoveryFailuresTotal = meterRegistry.registerLongCounter(
            DISCOVERY_FAILURES_TOTAL,
            "ES|QL external-data-source discovery attempts that failed to resolve",
            "unit"
        );
        this.discoveryMetadataFilesResolved = meterRegistry.registerLongHistogram(
            DISCOVERY_METADATA_FILES_RESOLVED,
            "Files whose metadata one ES|QL external-data-source multi-file gather resolved, from storage or cache",
            "unit"
        );
        this.discoverySchemaFanOutRefusedTotal = meterRegistry.registerLongCounter(
            DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL,
            "ES|QL external-data-source multi-file gathers refused schema-cache admission",
            "unit"
        );
        this.parseRowsTotal = meterRegistry.registerLongCounter(
            PARSE_ROWS_TOTAL,
            "Rows parsed out of a format reader by an ES|QL external-data-source scan operator",
            "unit"
        );
        this.parseDuration = meterRegistry.registerLongHistogram(
            PARSE_DURATION,
            "Cumulative wall-clock time an ES|QL external-data-source scan operator spent reading and parsing an object",
            "ms"
        );
        this.parseCpuDuration = meterRegistry.registerLongHistogram(
            PARSE_CPU_DURATION,
            "Cumulative CPU time an ES|QL external-data-source scan operator spent reading and parsing an object",
            "ms"
        );
        this.parseSplitsScanned = meterRegistry.registerLongHistogram(
            PARSE_SPLITS_SCANNED,
            "Splits scanned by an ES|QL external-data-source scan operator",
            "unit"
        );
        this.readerPoolRejectedTotal = meterRegistry.registerLongCounter(
            READER_POOL_REJECTED_TOTAL,
            "ES|QL external-data-source parsing submissions rejected because the reader pool was saturated",
            "unit"
        );
        this.breakerTrippedTotal = meterRegistry.registerLongCounter(
            BREAKER_TRIPPED_TOTAL,
            "ES|QL external-data-source reads rejected by a circuit breaker",
            "unit"
        );
        this.configChangesTotal = meterRegistry.registerLongCounter(
            CONFIG_CHANGES_TOTAL,
            "ES|QL data-source or dataset configuration changes (create, update, delete, rejected, open, close)",
            "unit"
        );
        this.queryCpuTotal = meterRegistry.registerLongCounter(
            QUERY_CPU_TOTAL,
            "CPU consumed by successful ES|QL queries that scanned an external data source, "
                + "broken down by component (execution, read, planning, split_discovery).",
            "ns"
        );
        this.queryUnsuccessfulCpuTotal = meterRegistry.registerLongCounter(
            QUERY_UNSUCCESSFUL_CPU_TOTAL,
            "CPU consumed by ES|QL queries that scanned an external data source and then failed or were cancelled, "
                + "broken down by outcome (failure, cancelled) and component (execution, read, planning, split_discovery). "
                + "Not billed, and not part of "
                + QUERY_CPU_TOTAL
                + ".",
            "ns"
        );
        this.warmingEntriesTotal = meterRegistry.registerLongCounter(
            WARMING_ENTRIES_TOTAL,
            "External cache entries warmed by background warming, dimensioned by entry kind",
            "unit"
        );
        this.warmingBytesReadTotal = meterRegistry.registerLongCounter(
            WARMING_BYTES_READ_TOTAL,
            "Bytes read from object storage by background external-dataset warming",
            "bytes"
        );
        this.warmingRequestsTotal = meterRegistry.registerLongCounter(
            WARMING_REQUESTS_TOTAL,
            "Object-store requests issued by background external-dataset warming",
            "unit"
        );
        this.warmingDurationMsTotal = meterRegistry.registerLongCounter(
            WARMING_DURATION_MS_TOTAL,
            "Cumulative wall-clock duration of background external-dataset warming runs",
            "ms"
        );
        this.warmingAbortedTotal = meterRegistry.registerLongCounter(
            WARMING_ABORTED_TOTAL,
            "Background external-dataset warming runs aborted before completion, dimensioned by reason",
            "unit"
        );
        this.diskCacheHitsTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_HITS_TOTAL,
            "ES|QL disk-cache hits, dimensioned by kind (data or metadata)",
            "unit"
        );
        this.diskCacheMissesTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_MISSES_TOTAL,
            "ES|QL disk-cache misses, dimensioned by kind (data or metadata)",
            "unit"
        );
        this.diskCacheBytesFromCacheTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_BYTES_FROM_CACHE_TOTAL,
            "Bytes served from the ES|QL disk cache, dimensioned by kind (data or metadata)",
            "bytes"
        );
        this.diskCacheBytesFromSourceTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_BYTES_FROM_SOURCE_TOTAL,
            "Bytes fetched from source storage on ES|QL disk-cache misses, dimensioned by kind (data or metadata)",
            "bytes"
        );
        this.diskCacheBypassTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_BYPASS_TOTAL,
            "ES|QL disk-cache bypasses, dimensioned by reason (oversized, sync, stream, other)",
            "unit"
        );
        this.diskCacheBypassBytesTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_BYPASS_BYTES_TOTAL,
            "Requested bytes for bypassed ES|QL disk-cache reads where the length is known, dimensioned by reason",
            "bytes"
        );
        this.diskCacheNotAdmittedTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_NOT_ADMITTED_TOTAL,
            "ES|QL disk-cache writes rejected by the admission doorkeeper, dimensioned by kind",
            "unit"
        );
        this.diskCacheWritesTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_WRITES_TOTAL,
            "Successful ES|QL disk-cache index publications (not raw physical I/O), dimensioned by kind",
            "unit"
        );
        this.diskCacheBytesWrittenTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_BYTES_WRITTEN_TOTAL,
            "Bytes published to the ES|QL disk-cache index, dimensioned by kind",
            "bytes"
        );
        this.diskCacheDroppedTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_DROPPED_TOTAL,
            "ES|QL disk-cache writes dropped before publication, dimensioned by kind",
            "unit"
        );
        this.diskCacheEvictionsTotal = meterRegistry.registerLongCounter(
            DISK_CACHE_EVICTIONS_TOTAL,
            "ES|QL disk-cache slab evictions attributed to the triggering write's kind",
            "unit"
        );
    }

    /**
     * Records one completed read request: increments the request count, adds the bytes read, and
     * observes the request duration. {@code scheme} is the raw storage scheme, folded to {@link #TYPE_ATTRIBUTE}
     * via {@link Type#fromScheme(String)}.
     * <p>
     * Pass filled-buffer size when this event is the only byte source. Pass {@code bytes = 0} and
     * publish received bytes separately via {@link #recordBytes} so a later stream close cannot
     * mint a second request.
     * <p>
     * Best-effort: an instrumentation failure is swallowed (logged at {@code TRACE}) so it can never break the
     * caller's read/query/producer path — every public {@code recordX} method self-guards this way.
     */
    public void recordRequest(long durationMillis, long bytes, String scheme) {
        try {
            Type type = Type.fromScheme(scheme);
            Map<String, Object> attributes = typeAttrsForToken(type.key());
            requestsTotal.incrementBy(1, attributes);
            if (bytes > 0) {
                bytesReadTotal.incrementBy(bytes, attributes);
            }
            requestDuration.record(Math.max(0L, durationMillis), attributes);
            if (usageAccumulator != null) {
                usageAccumulator.recordRequest(type, durationMillis, bytes);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordRequest failed", e);
        }
    }

    /**
     * Records received bytes for an already-counted request. Increments
     * {@link #STORAGE_BYTES_READ_TOTAL} and phone-home {@code storageBytesRead} only — does not
     * increment {@code storage.requests.total}. Used once at stream close after {@code addRequest}
     * booked the GET with {@code bytes = 0}. Best-effort (self-guarded).
     */
    public void recordBytes(long bytes, String scheme) {
        if (bytes <= 0) {
            return;
        }
        try {
            Type type = Type.fromScheme(scheme);
            Map<String, Object> attributes = typeAttrsForToken(type.key());
            bytesReadTotal.incrementBy(bytes, attributes);
            if (usageAccumulator != null) {
                usageAccumulator.recordBytes(type, bytes);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordBytes failed", e);
        }
    }

    /** Records one automatic retry against the given storage {@code scheme}. Best-effort (self-guarded). */
    public void recordRetry(String scheme) {
        try {
            Type type = Type.fromScheme(scheme);
            retriesTotal.incrementBy(1, typeAttrsForToken(type.key()));
            if (usageAccumulator != null) {
                usageAccumulator.recordRetry();
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordRetry failed", e);
        }
    }

    /**
     * Records one object-store read that exhausted retries and gave up terminally on the given {@code scheme}. The give-up
     * is classified like a failed query: {@code errorType} is folded to {@link DataSourceUsageAccumulator#ERROR_TYPE_NAMES}
     * (null becomes {@code other}). {@code status} is the HTTP status the object store returned, not the REST status of the
     * failure, and is omitted when null (a fault that was not an HTTP response has none). Best-effort (self-guarded).
     */
    public void recordError(String scheme, @Nullable String errorType, @Nullable String status) {
        try {
            Type type = Type.fromScheme(scheme);
            String canonicalErrorType = canonicalErrorType(errorType);
            errorsTotal.incrementBy(1, failureAttrs(typeAttrsForToken(type.key()), canonicalErrorType, status));
            if (usageAccumulator != null) {
                usageAccumulator.recordError(type, canonicalErrorType);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordError failed", e);
        }
    }

    /**
     * Records one object-store read whose terminal failure was a provider throttling response on the given
     * {@code scheme}. Best-effort (self-guarded).
     */
    public void recordThrottled(String scheme) {
        try {
            Type type = Type.fromScheme(scheme);
            throttledTotal.incrementBy(1, typeAttrsForToken(type.key()));
            if (usageAccumulator != null) {
                usageAccumulator.recordThrottled(type);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordThrottled failed", e);
        }
    }

    /**
     * Records the total time an object-store read spent in retry backoff on the given {@code scheme}, in
     * milliseconds. Best-effort (self-guarded).
     */
    public void recordReadStall(long millis, String scheme) {
        try {
            readStallDuration.record(Math.max(0L, millis), typeAttrs(scheme));
            if (usageAccumulator != null) {
                usageAccumulator.recordReadStall(millis);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordReadStall failed", e);
        }
    }

    /**
     * The dimensions of one external-source query, carried together so the query recording methods keep a bounded argument
     * list. {@code client} is one of {@link #CLIENT_NAMES}. {@code storageType} and {@code format} are the query's
     * external-source labels, or {@link #MIXED} when its sources disagree; {@code null} means the query has none, and the
     * APM attribute is omitted (the phone-home counts it as {@code unknown} / {@code unresolved}).
     */
    public record QueryLabels(String client, @Nullable String storageType, @Nullable String format) {}

    /**
     * Records one completed external-source query: increments {@link #QUERIES_TOTAL} tagged with {@code outcome},
     * observes {@link #QUERY_DURATION} carrying the same {@code outcome} (so latency can be split by
     * success/failure/cancelled), and increments {@link #QUERIES_CANCELLED_TOTAL} when the outcome is
     * {@link #OUTCOME_CANCELLED} and {@link #QUERIES_PARTIAL_TOTAL} when {@code partial} is set. The cancelled and partial
     * counters carry only the {@link #CLIENT_ATTRIBUTE} dimension, so they can be split by client too. The same outcome, with
     * the storage type and format, also goes to {@link #QUERIES_BY_SOURCE_TOTAL} and {@link #QUERY_BY_SOURCE_DURATION}.
     * <p>
     * When the outcome is {@link #OUTCOME_FAILURE}, {@code errorType} (one of
     * {@link DataSourceUsageAccumulator#ERROR_TYPE_NAMES}) and {@code status} (the HTTP status code) are added as
     * {@link #ERROR_TYPE_ATTRIBUTE} / {@link #STATUS_ATTRIBUTE} to both instruments, so the failure series is split
     * by cause while the success and cancelled series are unchanged. Either may be {@code null}, in which case that
     * attribute is omitted (and the phone-home counters use {@code other}).
     * <p>
     * Attribution scope: this is only reached for queries whose ANALYZED plan contained an external source. A
     * query that fails during analysis (before the external-source flag is set) is not counted here; its discovery
     * failure is captured by {@link #recordDiscoveryFailure} / {@link #DISCOVERY_FAILURES_TOTAL}. Best-effort
     * (self-guarded).
     * <p>
     * The {@code labels} are the query's client, storage type and format. The client is clamped to {@link #CLIENT_NAMES}, so
     * an unknown value is published as {@link #CLIENT_OTHER}. The storage type and format are published on
     * {@link #QUERIES_BY_SOURCE_TOTAL} and {@link #QUERY_BY_SOURCE_DURATION} only, and are omitted when null. Use
     * {@link #clientFromOrigin(String)} to derive the client from a request.
     */
    public void recordQuery(
        QueryLabels labels,
        String outcome,
        long durationMillis,
        boolean partial,
        @Nullable String errorType,
        @Nullable String status
    ) {
        try {
            // Clamp before anything is emitted, so a token outside the closed set can neither become an APM attribute nor
            // make the two sinks disagree.
            String canonicalErrorType = errorType == null ? null : canonicalErrorType(errorType);
            String canonicalClient = canonicalClient(labels.client());
            String canonicalStorageType = canonicalStorageLabel(labels.storageType());
            String canonicalFormat = canonicalFormatLabel(labels.format());
            Map<String, Object> attributes = OUTCOME_FAILURE.equals(outcome)
                ? failureAttrs(Map.of(OUTCOME_ATTRIBUTE, OUTCOME_FAILURE), canonicalErrorType, status)
                : outcomeAttrs(outcome);
            attributes = clientAttrs(attributes, canonicalClient);
            Map<String, Object> clientOnlyAttrs = clientAttrs(Map.of(), canonicalClient);
            Map<String, Object> sourceAttrs = sourceAttrs(outcome, canonicalStorageType, canonicalFormat);
            queriesTotal.incrementBy(1, attributes);
            queryDuration.record(Math.max(0L, durationMillis), attributes);
            queriesBySourceTotal.incrementBy(1, sourceAttrs);
            queryBySourceDuration.record(Math.max(0L, durationMillis), sourceAttrs);
            if (OUTCOME_CANCELLED.equals(outcome)) {
                queriesCancelledTotal.incrementBy(1, clientOnlyAttrs);
            }
            if (partial) {
                queriesPartialTotal.incrementBy(1, clientOnlyAttrs);
            }
            if (usageAccumulator != null) {
                usageAccumulator.recordQuery(
                    canonicalClient,
                    canonicalStorageType,
                    canonicalFormat,
                    outcome,
                    durationMillis,
                    partial,
                    canonicalErrorType
                );
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordQuery failed", e);
        }
    }

    /**
     * Records the time from an external-source scan operator's start to its first emitted page, in milliseconds,
     * tagged with the storage {@code scheme} (folded to {@link #TYPE_ATTRIBUTE}) and the scan {@code format}
     * (folded to {@link #FORMAT_ATTRIBUTE}). Best-effort (self-guarded).
     */
    public void recordTimeToFirstRow(long millis, String scheme, String format) {
        try {
            queryTimeToFirstRow.record(Math.max(0L, millis), typeFormatAttrs(scheme, format));
            if (usageAccumulator != null) {
                usageAccumulator.recordTimeToFirstRow(millis);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordTimeToFirstRow failed", e);
        }
    }

    /**
     * Records one external-source discovery pass: its wall time, the file count and the estimated byte total, on
     * the given storage {@code scheme}, tagged with the effective {@code schemaResolution} and with whether the
     * listing stopped at a bound ({@link #TRUNCATED_ATTRIBUTE}), which decides whether the counts describe the
     * dataset or a page of it. Best-effort (self-guarded).
     * Phone-home {@link DataSourceUsageAccumulator#recordDiscovery} is unchanged — no new usage stream.
     */
    public void recordDiscovery(
        long durationMillis,
        long filesScanned,
        long bytesListed,
        String scheme,
        FormatReader.SchemaResolution schemaResolution,
        boolean truncated
    ) {
        try {
            Map<String, Object> attributes = typeSchemaResolutionAttrs(scheme, schemaResolution, truncated);
            discoveryDuration.record(Math.max(0L, durationMillis), attributes);
            discoveryFilesScanned.record(Math.max(0L, filesScanned), attributes);
            discoveryBytesListed.record(Math.max(0L, bytesListed), attributes);
            if (usageAccumulator != null) {
                usageAccumulator.recordDiscovery(durationMillis, filesScanned, bytesListed);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiscovery failed", e);
        }
    }

    /**
     * Records how many files one multi-file metadata gather resolved, on the attributes of the discovery pass it
     * follows (see {@link #recordDiscovery}). Best-effort (self-guarded).
     */
    public void recordMetadataFilesResolved(long files, String scheme, FormatReader.SchemaResolution schemaResolution, boolean truncated) {
        try {
            discoveryMetadataFilesResolved.record(Math.max(0L, files), typeSchemaResolutionAttrs(scheme, schemaResolution, truncated));
        } catch (Exception e) {
            logger.trace("telemetry: recordMetadataFilesResolved failed", e);
        }
    }

    /**
     * Records one multi-file gather whose schema fan-out was refused cache admission, on the attributes of the
     * discovery pass it follows. Best-effort (self-guarded).
     */
    public void recordSchemaFanOutRefused(String scheme, FormatReader.SchemaResolution schemaResolution, boolean truncated) {
        try {
            discoverySchemaFanOutRefusedTotal.incrementBy(1, typeSchemaResolutionAttrs(scheme, schemaResolution, truncated));
        } catch (Exception e) {
            logger.trace("telemetry: recordSchemaFanOutRefused failed", e);
        }
    }

    /**
     * Records one external-source discovery attempt that failed to resolve, on the given storage {@code scheme}
     * (folded to {@link #TYPE_ATTRIBUTE}), with the failure category {@code errorType} (one of
     * {@link DataSourceUsageAccumulator#ERROR_TYPE_NAMES}) and the HTTP {@code status} code. Best-effort
     * (self-guarded).
     */
    public void recordDiscoveryFailure(@Nullable String scheme, String errorType, @Nullable String status) {
        try {
            // Clamp before anything is emitted (see recordQuery).
            String canonicalErrorType = canonicalErrorType(errorType);
            Map<String, Object> typeAttributes = typeAttrs(scheme);
            discoveryFailuresTotal.incrementBy(1, failureAttrs(typeAttributes, canonicalErrorType, status));
            if (usageAccumulator != null) {
                usageAccumulator.recordDiscoveryFailure(canonicalErrorType);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiscoveryFailure failed", e);
        }
    }

    /**
     * Records the rows parsed, wall-clock and CPU read/parse time of one external-source scan operator, in milliseconds,
     * tagged with the storage {@code scheme} (folded to {@link #TYPE_ATTRIBUTE}) and the scan {@code format}
     * (folded to {@link #FORMAT_ATTRIBUTE}). Best-effort (self-guarded).
     */
    public void recordParse(long rows, long parseDurationMillis, long parseCpuDurationMillis, String scheme, String format) {
        try {
            Map<String, Object> attributes = typeFormatAttrs(scheme, format);
            if (rows > 0) {
                parseRowsTotal.incrementBy(rows, attributes);
            }
            parseDuration.record(Math.max(0L, parseDurationMillis), attributes);
            parseCpuDuration.record(Math.max(0L, parseCpuDurationMillis), attributes);
            if (usageAccumulator != null) {
                usageAccumulator.recordParse(rows, parseDurationMillis, canonicalFormat(format));
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordParse failed", e);
        }
    }

    /**
     * Records the number of splits scanned by one external-source scan operator, tagged with the storage
     * {@code scheme} (folded to {@link #TYPE_ATTRIBUTE}) and the scan {@code format} (folded to
     * {@link #FORMAT_ATTRIBUTE}). Best-effort (self-guarded).
     */
    public void recordSplitsScanned(long splits, String scheme, String format) {
        try {
            parseSplitsScanned.record(Math.max(0L, splits), typeFormatAttrs(scheme, format));
            if (usageAccumulator != null) {
                usageAccumulator.recordSplitsScanned(splits);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordSplitsScanned failed", e);
        }
    }

    /** Records one reader-pool submission rejected because the parsing executor was saturated. Best-effort (self-guarded). */
    public void recordPoolRejected() {
        try {
            readerPoolRejectedTotal.incrementBy(1);
            if (usageAccumulator != null) {
                usageAccumulator.recordPoolRejected();
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordPoolRejected failed", e);
        }
    }

    /**
     * Records one configuration CRUD event. {@code reason} is attached only when {@code op} is
     * {@code rejected}. Kind, op, type and reason are expected to already be closed-set tokens.
     * Best-effort (self-guarded).
     */
    public void recordConfigChange(String kind, String op, String type, String reason) {
        recordConfigChange(kind, op, type, reason, null);
    }

    /**
     * As {@link #recordConfigChange(String, String, String, String)}, additionally tagging a {@code rejected} change
     * with the HTTP {@code status} of the refusal ({@link #STATUS_ATTRIBUTE}; omitted when {@code null}).
     * Phone-home gets the change by kind × op, by kind × type, and, when rejected, by kind × reason.
     */
    public void recordConfigChange(String kind, String op, String type, String reason, @Nullable String status) {
        try {
            boolean rejected = "rejected".equals(op);
            Map<String, Object> attributes;
            if (rejected) {
                attributes = new HashMap<>();
                attributes.put(KIND_ATTRIBUTE, kind);
                attributes.put(OP_ATTRIBUTE, op);
                attributes.put(TYPE_ATTRIBUTE, type);
                attributes.put(REASON_ATTRIBUTE, reason);
                if (status != null) {
                    attributes.put(STATUS_ATTRIBUTE, status);
                }
                attributes = Map.copyOf(attributes);
            } else {
                attributes = Map.of(KIND_ATTRIBUTE, kind, OP_ATTRIBUTE, op, TYPE_ATTRIBUTE, type);
            }
            configChangesTotal.incrementBy(1, attributes);
            if (usageAccumulator != null) {
                usageAccumulator.recordConfigChange(kind, op, Type.fromTypeId(type), reason);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordConfigChange failed", e);
        }
    }

    /** Records one external-source read rejected by a circuit breaker. Best-effort (self-guarded). */
    public void recordBreakerTripped() {
        try {
            breakerTrippedTotal.incrementBy(1);
            if (usageAccumulator != null) {
                usageAccumulator.recordBreakerTripped();
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordBreakerTripped failed", e);
        }
    }

    /**
     * Returns the phone-home accumulator, or {@code null} when this instance was constructed without one
     * (including {@link #NOOP}). The stats layer uses this to populate the XPack usage payload.
     */
    @Nullable
    public DataSourceUsageAccumulator usageAccumulator() {
        return usageAccumulator;
    }

    /**
     * Records the CPU consumed by one successful external-source query, broken down by component.
     * Clamps negative values to zero. Skips zero-valued components to avoid noise.
     * <p>
     * The components match those of the Serverless billing formula; exact alignment with the billing
     * signal may drift as the formula evolves. All components are real per-thread CPU time (via
     * {@code ThreadCpuTimer}); see {@link #CPU_COMPONENT_EXECUTION} for what {@code execution} covers. {@code planning}
     * comes from {@code EsqlQueryProfile#planningCpuNanos}, which only covers the work metered by {@code PlanningCpuTracker}.
     * <p>
     * Best-effort (self-guarded).
     */
    public void recordQueryCpu(long execution, long read, long planning, long splitDiscovery) {
        recordQueryCpu(OUTCOME_SUCCESS, execution, read, planning, splitDiscovery);
    }

    /**
     * Records the CPU consumed by one external-source query that ended with {@code outcome}, broken down by component. The
     * CPU of a query that succeeded goes to {@link #QUERY_CPU_TOTAL}, which is what is billed; the CPU of one that failed or was
     * cancelled goes to {@link #QUERY_UNSUCCESSFUL_CPU_TOTAL}, which is not, so the first keeps matching the billing signal.
     * Otherwise as {@link #recordQueryCpu(long, long, long, long)}.
     *
     * @param outcome one of {@link #OUTCOME_SUCCESS}, {@link #OUTCOME_FAILURE} and {@link #OUTCOME_CANCELLED}
     */
    public void recordQueryCpu(String outcome, long execution, long read, long planning, long splitDiscovery) {
        try {
            long e = Math.max(0L, execution);
            long r = Math.max(0L, read);
            long p = Math.max(0L, planning);
            long sd = Math.max(0L, splitDiscovery);
            if (OUTCOME_SUCCESS.equals(outcome)) {
                if (e > 0) queryCpuTotal.incrementBy(e, CPU_COMPONENT_ATTRIBUTES.get(CPU_COMPONENT_EXECUTION));
                if (r > 0) queryCpuTotal.incrementBy(r, CPU_COMPONENT_ATTRIBUTES.get(CPU_COMPONENT_READ));
                if (p > 0) queryCpuTotal.incrementBy(p, CPU_COMPONENT_ATTRIBUTES.get(CPU_COMPONENT_PLANNING));
                if (sd > 0) queryCpuTotal.incrementBy(sd, CPU_COMPONENT_ATTRIBUTES.get(CPU_COMPONENT_SPLIT_DISCOVERY));
            } else {
                Map<String, Map<String, Object>> attributes = UNSUCCESSFUL_CPU_ATTRIBUTES.get(outcome);
                if (attributes == null) {
                    throw new IllegalArgumentException("not an outcome of a query that did not succeed [" + outcome + "]");
                }
                if (e > 0) queryUnsuccessfulCpuTotal.incrementBy(e, attributes.get(CPU_COMPONENT_EXECUTION));
                if (r > 0) queryUnsuccessfulCpuTotal.incrementBy(r, attributes.get(CPU_COMPONENT_READ));
                if (p > 0) queryUnsuccessfulCpuTotal.incrementBy(p, attributes.get(CPU_COMPONENT_PLANNING));
                if (sd > 0) queryUnsuccessfulCpuTotal.incrementBy(sd, attributes.get(CPU_COMPONENT_SPLIT_DISCOVERY));
            }
            if (usageAccumulator != null) {
                usageAccumulator.recordQueryCpu(DataSourceUsageAccumulator.outcomeIndex(outcome), e, r, p, sd);
            }
        } catch (Exception ex) {
            logger.trace("telemetry: recordQueryCpu failed", ex);
        }
    }

    /** Records warmed cache entries for one of {@code DataSourceUsageAccumulator.WARMING_ENTRY_*}. */
    public void recordWarmingEntry(int entryKindIndex, long count) {
        try {
            if (count > 0L) {
                warmingEntriesTotal.incrementBy(count, WARMING_ENTRY_ATTRIBUTES.get(entryKindIndex));
            }
            if (usageAccumulator != null) {
                usageAccumulator.recordWarmingEntry(entryKindIndex, count);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordWarmingEntry failed", e);
        }
    }

    /** Records object-store bytes, request count, and wall duration for a background warming run. */
    public void recordWarmingRun(long bytesRead, long requests, long durationMs) {
        try {
            if (bytesRead > 0L) {
                warmingBytesReadTotal.incrementBy(bytesRead);
            }
            if (requests > 0L) {
                warmingRequestsTotal.incrementBy(requests);
            }
            if (durationMs > 0L) {
                warmingDurationMsTotal.incrementBy(durationMs);
            }
            if (usageAccumulator != null) {
                usageAccumulator.recordWarmingRun(bytesRead, requests, durationMs);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordWarmingRun failed", e);
        }
    }

    /** Records an aborted background warming run for one of {@code DataSourceUsageAccumulator.WARMING_ABORT_*}. */
    public void recordWarmingAborted(int abortReasonIndex) {
        try {
            warmingAbortedTotal.incrementBy(1, WARMING_ABORT_ATTRIBUTES.get(abortReasonIndex));
            if (usageAccumulator != null) {
                usageAccumulator.recordWarmingAborted(abortReasonIndex);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordWarmingAborted failed", e);
        }
    }

    private static Map<String, Object> cacheKindAttrs(boolean data) {
        return data ? CACHE_KIND_DATA_ATTRIBUTES : CACHE_KIND_METADATA_ATTRIBUTES;
    }

    private static Map<String, Object> cacheBypassReasonAttrs(@Nullable String reason) {
        if (reason == null) {
            return CACHE_BYPASS_REASON_ATTRIBUTES.get(CACHE_BYPASS_OTHER);
        }
        Map<String, Object> attrs = CACHE_BYPASS_REASON_ATTRIBUTES.get(reason);
        return attrs != null ? attrs : CACHE_BYPASS_REASON_ATTRIBUTES.get(CACHE_BYPASS_OTHER);
    }

    /** Records one disk-cache hit and (when positive) bytes served from cache. */
    public void recordDiskCacheHit(boolean data, long bytes) {
        try {
            Map<String, Object> attrs = cacheKindAttrs(data);
            diskCacheHitsTotal.incrementBy(1, attrs);
            if (bytes > 0L) {
                diskCacheBytesFromCacheTotal.incrementBy(bytes, attrs);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheHit failed", e);
        }
    }

    /** Records one disk-cache miss. */
    public void recordDiskCacheMiss(boolean data) {
        try {
            diskCacheMissesTotal.incrementBy(1, cacheKindAttrs(data));
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheMiss failed", e);
        }
    }

    /** Records bytes fetched from source storage on disk-cache misses. */
    public void recordDiskCacheBytesFromSource(boolean data, long bytes) {
        try {
            if (bytes > 0L) {
                diskCacheBytesFromSourceTotal.incrementBy(bytes, cacheKindAttrs(data));
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheBytesFromSource failed", e);
        }
    }

    /** Records one disk-cache bypass and (when positive) requested bytes for that bypassed read. */
    public void recordDiskCacheBypass(String reason, long bytes) {
        try {
            Map<String, Object> attrs = cacheBypassReasonAttrs(reason);
            diskCacheBypassTotal.incrementBy(1, attrs);
            if (bytes > 0L) {
                diskCacheBypassBytesTotal.incrementBy(bytes, attrs);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheBypass failed", e);
        }
    }

    /** Records one disk-cache write rejected by the admission doorkeeper. */
    public void recordDiskCacheNotAdmitted(boolean data) {
        try {
            diskCacheNotAdmittedTotal.incrementBy(1, cacheKindAttrs(data));
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheNotAdmitted failed", e);
        }
    }

    /** Records one successful disk-cache index publication and (when positive) published bytes. */
    public void recordDiskCacheWrite(boolean data, long bytes) {
        try {
            Map<String, Object> attrs = cacheKindAttrs(data);
            diskCacheWritesTotal.incrementBy(1, attrs);
            if (bytes > 0L) {
                diskCacheBytesWrittenTotal.incrementBy(bytes, attrs);
            }
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheWrite failed", e);
        }
    }

    /** Records one disk-cache write dropped before publication. */
    public void recordDiskCacheDrop(boolean data) {
        try {
            diskCacheDroppedTotal.incrementBy(1, cacheKindAttrs(data));
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheDrop failed", e);
        }
    }

    /** Records one disk-cache slab eviction attributed to the triggering write's kind. */
    public void recordDiskCacheEviction(boolean data) {
        try {
            diskCacheEvictionsTotal.incrementBy(1, cacheKindAttrs(data));
        } catch (Exception e) {
            logger.trace("telemetry: recordDiskCacheEviction failed", e);
        }
    }

    /**
     * Canonicalises {@code scheme} and returns the pre-built {@link #TYPE_ATTRIBUTE} attribute map
     * for that closed {@link Type} token. Thread-safe: immutable maps, no allocation on the record path.
     */
    private static Map<String, Object> typeAttrs(String scheme) {
        return typeAttrsForToken(Type.fromScheme(scheme).key());
    }

    /**
     * Returns the pre-built {@link #TYPE_ATTRIBUTE} attribute map for an already-canonicalised
     * {@code canonical} type token. Callers that have already called {@link Type#fromScheme(String)} use
     * this overload to avoid re-canonicalising, while keeping the APM attribute lookup in one place.
     */
    private static Map<String, Object> typeAttrsForToken(String canonical) {
        Map<String, Object> attrs = TYPE_ATTRIBUTES.get(canonical);
        if (attrs == null) {
            throw new IllegalArgumentException("non-canonical type token [" + canonical + "]");
        }
        return attrs;
    }

    /**
     * Returns the pre-built {@link #TYPE_ATTRIBUTE}×{@link #FORMAT_ATTRIBUTE} map for a raw scheme and
     * format. Both tokens are folded first; every closed combination is present so this never allocates.
     */
    private static Map<String, Object> typeFormatAttrs(String scheme, String format) {
        String type = Type.fromScheme(scheme).key();
        String canonicalFormat = canonicalFormat(format);
        Map<String, Object> attrs = TYPE_FORMAT_ATTRIBUTES.get(typeFormatKey(type, canonicalFormat));
        if (attrs == null) {
            throw new IllegalArgumentException("non-canonical type/format [" + type + "/" + canonicalFormat + "]");
        }
        return attrs;
    }

    private static Map<String, Map<String, Object>> typeFormatAttributes() {
        Map<String, Map<String, Object>> maps = new HashMap<>();
        for (Type type : Type.values()) {
            for (String format : DataSourceUsageAccumulator.FORMAT_NAMES) {
                maps.put(typeFormatKey(type.key(), format), Map.of(TYPE_ATTRIBUTE, type.key(), FORMAT_ATTRIBUTE, format));
            }
        }
        return Map.copyOf(maps);
    }

    private static String typeFormatKey(String type, String format) {
        return type + '\0' + format;
    }

    private static String typeResolutionKey(String type, String resolution, boolean truncated) {
        return type + '\0' + resolution + '\0' + truncated;
    }

    /**
     * Returns the pre-built {@link #TYPE_ATTRIBUTE}×{@link #SCHEMA_RESOLUTION_ATTRIBUTE} map. Null resolution
     * folds to {@link FormatReader#DEFAULT_SCHEMA_RESOLUTION}. Every closed combination is present so this
     * never allocates.
     */
    private static Map<String, Object> typeSchemaResolutionAttrs(
        String scheme,
        FormatReader.SchemaResolution schemaResolution,
        boolean truncated
    ) {
        String type = Type.fromScheme(scheme).key();
        String resolution = canonicalSchemaResolution(schemaResolution);
        Map<String, Object> attrs = TYPE_SCHEMA_RESOLUTION_ATTRIBUTES.get(typeResolutionKey(type, resolution, truncated));
        assert attrs != null : "non-canonical type/schema_resolution [" + type + "/" + resolution + "]";
        return attrs;
    }

    private static Map<String, Map<String, Object>> typeSchemaResolutionAttributes() {
        Map<String, Map<String, Object>> maps = new HashMap<>();
        for (Type type : Type.values()) {
            for (FormatReader.SchemaResolution resolution : FormatReader.SchemaResolution.values()) {
                String key = canonicalSchemaResolution(resolution);
                for (boolean truncated : new boolean[] { false, true }) {
                    maps.put(
                        typeResolutionKey(type.key(), key, truncated),
                        Map.of(TYPE_ATTRIBUTE, type.key(), SCHEMA_RESOLUTION_ATTRIBUTE, key, TRUNCATED_ATTRIBUTE, truncated)
                    );
                }
            }
        }
        return Map.copyOf(maps);
    }

    static String canonicalSchemaResolution(FormatReader.SchemaResolution schemaResolution) {
        FormatReader.SchemaResolution resolved = schemaResolution == null ? FormatReader.DEFAULT_SCHEMA_RESOLUTION : schemaResolution;
        return resolved.configName();
    }

    /**
     * Folds a failure category into the closed {@link DataSourceUsageAccumulator#ERROR_TYPE_NAMES} set: anything outside it,
     * including {@code null}, becomes {@link DataSourceUsageAccumulator#ERROR_TYPE_OTHER}. The classifier only returns members
     * of the set; this is the boundary that publishes the label, so it does not rely on that.
     */
    static String canonicalErrorType(@Nullable String errorType) {
        return errorType != null && DataSourceUsageAccumulator.ERROR_TYPE_NAMES.contains(errorType)
            ? errorType
            : DataSourceUsageAccumulator.ERROR_TYPE_OTHER;
    }

    /**
     * Returns {@code base} plus {@link #ERROR_TYPE_ATTRIBUTE} and {@link #STATUS_ATTRIBUTE} (each omitted when
     * {@code null}). Only used on the failure paths, so allocating a map per call is not a hot-path concern; the
     * value space is closed ({@code errorType}) or a handful of HTTP codes ({@code status}).
     */
    private static Map<String, Object> failureAttrs(Map<String, Object> base, @Nullable String errorType, @Nullable String status) {
        if (errorType == null && status == null) {
            return base;
        }
        Map<String, Object> attributes = new HashMap<>(base);
        if (errorType != null) {
            attributes.put(ERROR_TYPE_ATTRIBUTE, errorType);
        }
        if (status != null) {
            attributes.put(STATUS_ATTRIBUTE, status);
        }
        return Map.copyOf(attributes);
    }

    /** Returns the pre-built {@link #OUTCOME_ATTRIBUTE} attribute map for {@code outcome} (a fresh map for any unknown). */
    private static Map<String, Object> outcomeAttrs(String outcome) {
        return OUTCOME_ATTRIBUTES.getOrDefault(outcome, Map.of(OUTCOME_ATTRIBUTE, outcome));
    }

    /**
     * Folds the value of the {@code X-elastic-product-origin} request header into the closed {@link #CLIENT_NAMES} set:
     * absent or blank is {@link #CLIENT_NONE}; {@code kibana} and any {@code kibana-*} origin (compared
     * case-insensitively, e.g. a Kibana feature that sets its own suffix) is {@link #CLIENT_KIBANA}; and any other value is
     * {@link #CLIENT_OTHER}. The header value itself is never returned.
     */
    public static String clientFromOrigin(@Nullable String origin) {
        if (origin == null || origin.isBlank()) {
            return CLIENT_NONE;
        }
        String normalized = origin.strip().toLowerCase(Locale.ROOT);
        boolean kibana = normalized.equals(CLIENT_KIBANA) || normalized.startsWith(CLIENT_KIBANA + "-");
        return kibana ? CLIENT_KIBANA : CLIENT_OTHER;
    }

    /**
     * Folds a client label into the closed {@link #CLIENT_NAMES} set: anything outside it, including {@code null}, becomes
     * {@link #CLIENT_OTHER}. Mirrors {@link #canonicalErrorType(String)}: the label is published only after this clamp.
     */
    static String canonicalClient(@Nullable String client) {
        return client != null && CLIENT_NAMES.contains(client) ? client : CLIENT_OTHER;
    }

    /**
     * The attributes of the by-source query instruments: the outcome, plus {@link #TYPE_ATTRIBUTE} and {@link #FORMAT_ATTRIBUTE}
     * when known. The arguments must already be canonical.
     */
    private static Map<String, Object> sourceAttrs(String outcome, @Nullable String storageType, @Nullable String format) {
        Map<String, Object> attributes = new HashMap<>(outcomeAttrs(outcome));
        if (storageType != null) {
            attributes.put(TYPE_ATTRIBUTE, storageType);
        }
        if (format != null) {
            attributes.put(FORMAT_ATTRIBUTE, format);
        }
        return Map.copyOf(attributes);
    }

    /** Returns {@code base} plus {@link #CLIENT_ATTRIBUTE}. {@code client} must already be canonical. */
    private static Map<String, Object> clientAttrs(Map<String, Object> base, String client) {
        Map<String, Object> attributes = new HashMap<>(base);
        attributes.put(CLIENT_ATTRIBUTE, client);
        return Map.copyOf(attributes);
    }

    /**
     * Folds a raw {@link StoragePath#scheme() storage-path scheme} into the closed
     * {@link Type} token used for {@link #TYPE_ATTRIBUTE}. Provider aliases
     * ({@code s3a}/{@code s3n}, {@code wasb}/{@code wasbs}, {@code https}, {@code gs}) collapse onto one
     * series; {@code file} folds to {@code local}; anything else is {@code unknown}.
     */
    public static String canonicalScheme(String scheme) {
        return Type.fromScheme(scheme).key();
    }

    /**
     * Folds a raw format name into the closed {@link DataSourceUsageAccumulator#FORMAT_NAMES} set.
     * Null or blank becomes {@code unresolved}; a known name is lower-cased; anything else is {@code other}.
     */
    public static String canonicalFormat(String format) {
        if (format == null || format.isBlank()) {
            return DataSourceUsageAccumulator.FORMAT_UNRESOLVED_NAME;
        }
        String lower = format.toLowerCase(Locale.ROOT);
        return DataSourceUsageAccumulator.FORMAT_NAMES_SET.contains(lower) ? lower : DataSourceUsageAccumulator.FORMAT_OTHER_NAME;
    }

    /**
     * The storage-type label of a query: {@code null} stays {@code null} (no label), {@link #MIXED} and every
     * {@link Type} key are kept, and anything else becomes {@code unknown}.
     */
    static String canonicalStorageLabel(@Nullable String storageType) {
        if (storageType == null || MIXED.equals(storageType)) {
            return storageType;
        }
        for (Type type : Type.values()) {
            if (type.key().equals(storageType)) {
                return storageType;
            }
        }
        return Type.UNKNOWN.key();
    }

    /**
     * The format label of a query: {@code null} stays {@code null} (no label), {@link #MIXED} and every
     * {@link DataSourceUsageAccumulator#FORMAT_NAMES} entry are kept, and anything else becomes {@code other}.
     */
    static String canonicalFormatLabel(@Nullable String format) {
        if (format == null || MIXED.equals(format)) {
            return format;
        }
        return DataSourceUsageAccumulator.FORMAT_NAMES.contains(format) ? format : DataSourceUsageAccumulator.FORMAT_OTHER_NAME;
    }

    /**
     * The storage-type label of an external source, folded from the scheme of its {@code location}. A location without a
     * scheme ({@link StoragePath#of} rejects it) has no storage type that can be named, so it is {@code unknown}.
     */
    public static String storageTypeOf(@Nullable String location) {
        try {
            return canonicalScheme(StoragePath.of(location).scheme());
        } catch (IllegalArgumentException e) {
            return Type.UNKNOWN.key();
        }
    }
}
