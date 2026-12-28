/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tracks profiling for the planning phase
 */
public class EsqlQueryProfile implements Writeable, ToXContentFragment {

    public static final String QUERY = "query";
    public static final String PLANNING = "planning";
    public static final String PARSING = "parsing";
    public static final String VIEW_RESOLUTION = "view_resolution";
    public static final String DATASET_RESOLUTION = "dataset_resolution";
    public static final String PRE_ANALYSIS = "preanalysis";
    public static final String INDICES_RESOLUTION = "indices_resolution";
    public static final String ENRICH_RESOLUTION = "enrich_resolution";
    public static final String INFERENCE_RESOLUTION = "inference_resolution";
    public static final String ANALYSIS = "analysis";
    public static final String SPLIT_DISCOVERY = "split_discovery_nanos";
    public static final String SPLIT_DISCOVERY_CPU = "split_discovery_cpu_nanos";
    public static final String PLANNING_CPU = "planning_cpu_nanos";
    /**
     * External storage bytes read during coordinator planning, including schema resolution,
     * Page-1 split discovery, and refill-time planning I/O performed while execution runs.
     */
    public static final String PLANNING_BYTES_READ = "planning_bytes_read";
    /**
     * External storage requests issued during coordinator planning, including schema resolution,
     * Page-1 split discovery, and refill-time planning I/O performed while execution runs.
     */
    public static final String PLANNING_REQUESTS = "planning_requests";
    public static final String RESOLUTION_BYTES_READ = "external_resolution_bytes_read";
    public static final String RESOLUTION_REQUESTS = "external_resolution_requests";
    public static final String SPLIT_DISCOVERY_PROBES = "split_discovery_probes";
    public static final String EXTERNAL_LISTING_MODE = "external_listing_mode";
    public static final String EXTERNAL_LISTING_REFILL_PAGES = "external_listing_refill_pages";
    public static final String EXTERNAL_LISTING_EMPTY_WAITS = "external_listing_empty_waits";
    public static final String CACHE = "cache";

    /**
     * Coordinator split-discovery listing mode selected for an external scan. When a query has
     * multiple external scans, {@link #recordExternalListingMode(ExternalListingMode)} retains the
     * highest mode in declaration order ({@link #PAGED_BROKER} &gt; {@link #PAGED_LOCAL} &gt;
     * {@link #EAGER}).
     */
    public enum ExternalListingMode {
        EAGER,
        PAGED_LOCAL,
        PAGED_BROKER;

        public String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    private static final Map<String, Object> NULLABLE_TIME_SPAN = ProfileSchema.nullable(TimeSpan.PROFILE_SCHEMA.schema());

    public static final ProfileSchema<EsqlQueryProfile> PROFILE_SCHEMA = ProfileSchema.fragment(
        EsqlQueryProfile.class,
        EsqlQueryProfile::toXContent
    )
        .required(QUERY, NULLABLE_TIME_SPAN)
        .required(PLANNING, NULLABLE_TIME_SPAN)
        .required(PARSING, NULLABLE_TIME_SPAN)
        .required(VIEW_RESOLUTION, NULLABLE_TIME_SPAN)
        .required(DATASET_RESOLUTION, NULLABLE_TIME_SPAN)
        .required(PRE_ANALYSIS, NULLABLE_TIME_SPAN)
        .required(INDICES_RESOLUTION, NULLABLE_TIME_SPAN)
        .required(ENRICH_RESOLUTION, NULLABLE_TIME_SPAN)
        .required(INFERENCE_RESOLUTION, NULLABLE_TIME_SPAN)
        .required(ANALYSIS, NULLABLE_TIME_SPAN)
        .required(PLANNING_CPU, ProfileSchema.integer())
        .required("field_caps_calls", ProfileSchema.integer())
        .optional("files_scanned", ProfileSchema.integer())
        .optional("splits_scanned", ProfileSchema.integer())
        .optional("bytes_planned", ProfileSchema.integer())
        .optional("bytes_scanned", ProfileSchema.integer())
        .required(
            "unmapped_fields",
            ProfileSchema.enumeration(
                Arrays.stream(UnmappedResolution.values()).map(value -> value.name().toLowerCase(Locale.ROOT)).toArray()
            )
        )
        .optional("external_warm_aggregates", ProfileSchema.integer())
        .required(SPLIT_DISCOVERY, ProfileSchema.integer())
        .required(SPLIT_DISCOVERY_CPU, ProfileSchema.integer())
        .optional(PLANNING_BYTES_READ, ProfileSchema.integer())
        .optional(PLANNING_REQUESTS, ProfileSchema.integer())
        .optional(RESOLUTION_BYTES_READ, ProfileSchema.integer())
        .optional(RESOLUTION_REQUESTS, ProfileSchema.integer())
        .optional(SPLIT_DISCOVERY_PROBES, ProfileSchema.integer())
        .optional(
            EXTERNAL_LISTING_MODE,
            ProfileSchema.enumeration(Arrays.stream(ExternalListingMode.values()).map(ExternalListingMode::label).toArray())
        )
        .optional(EXTERNAL_LISTING_REFILL_PAGES, ProfileSchema.integer())
        .optional(EXTERNAL_LISTING_EMPTY_WAITS, ProfileSchema.integer())
        .optional(CACHE, ProfileSchema.dynamicObject(Map.of()))
        .build();

    /** Time elapsed since start of query till the final result rendering */
    private final TimeSpanMarker totalMarker;
    /**
     * Time elapsed from the start of the query to the end of logical planning (stopped in
     * EsqlCCSUtils.updateExecutionInfoAtEndOfPlanning, before physical planning and execution)
     */
    private final TimeSpanMarker planningMarker;
    /** Time elapsed for query parsing */
    private final TimeSpanMarker parsingMarker;
    /** Time elapsed for resolving views in the logical plan */
    private final TimeSpanMarker viewResolutionMarker;
    /** Time elapsed for rewriting datasets in the logical plan */
    private final TimeSpanMarker datasetResolutionMarker;
    /** Time elapsed for index preanalysis, including lookup indices */
    private final TimeSpanMarker preAnalysisMarker;
    /** Time elapsed for resolving indices dependencies */
    private final TimeSpanMarker indicesResolutionMarker;
    /** Time elapsed for resolving enrich dependencies */
    private final TimeSpanMarker enrichResolutionMarker;
    /** Time elapsed for resolving inference dependencies */
    private final TimeSpanMarker inferenceResolutionMarker;
    /** Time elapsed for plan analysis */
    private final TimeSpanMarker analysisMarker;
    private final AtomicInteger fieldCapsCalls;
    /** Distinct external files scanned after coordinator-side pruning (file-based sources only). */
    private final AtomicInteger filesScanned;
    /** Total external splits scanned across all external sources. */
    private final AtomicInteger splitsScanned;
    /** Sum of the planned sizes of the discovered external splits: an estimate made before execution, not bytes read. */
    private final AtomicLong bytesPlanned;
    /**
     * Bytes external-source operators actually read from storage, on every node of the query. Reflects pruning,
     * projection and early termination; excludes Lucene and planning reads (see {@link #externalPlanningBytesRead}).
     * Also excludes, as they are not metered, the columns {@code ExternalFieldExtractOperator} reads after a TopN.
     */
    private final AtomicLong bytesScanned;
    /** Time elapsed discovering external splits (external source footer/metadata reads) */
    private final AtomicLong splitDiscoveryNanos;
    /** CPU time (nanoseconds) spent discovering external splits; excludes IO wait. */
    private final AtomicLong splitDiscoveryCpuNanos;
    /**
     * Thread CPU time consumed by this query's planning code, summed over every thread that ran it. The CPU
     * counterpart of {@link #planning()}, which is wall time and includes object-store, field caps, enrich and
     * inference waits. Zero when thread CPU time is unsupported, or when read from a node that predates the field.
     */
    private final AtomicLong planningCpuNanos;
    /** Record-boundary probe GETs issued during split discovery. */
    private final AtomicInteger splitDiscoveryProbes;
    /** Physical bytes received during coordinator schema resolution, split-discovery probes, and refill-time planning I/O. */
    private final AtomicLong externalPlanningBytesRead;
    /** Storage requests issued during coordinator schema resolution, split-discovery probes, and refill-time planning I/O. */
    private final AtomicLong externalPlanningRequests;
    /** First planning-I/O fold: schema resolution only, before split-discovery probes. */
    private final AtomicLong externalResolutionBytesRead;
    /** Requests in the first planning-I/O fold. */
    private final AtomicLong externalResolutionRequests;
    /** The query-level unmapped field resolution mode. */
    private volatile UnmappedResolution unmappedResolution;
    /**
     * Number of external relations whose ungrouped aggregate was served <em>warm</em> — answered purely
     * from canonical-stripe / whole-file statistics with the data scan short-circuited away (split
     * discovery skipped, {@code AggregateExec -> ExternalSourceExec} rewritten to a constant
     * {@code LocalSourceExec}). A positive value is the affirmative "served from stripes" profiling
     * signal: it lets a profile reader distinguish a warm short-circuit (this counter {@code > 0},
     * scan counters zero) from a cold scan (scan counters {@code > 0}) without inferring from latency.
     */
    private final AtomicInteger externalWarmAggregates;
    /** Coordinator split-discovery listing mode selected for external scans; null when none ran. */
    private final AtomicReference<ExternalListingMode> externalListingMode;
    /** Continuation refill pages fetched from storage beyond Page 1. */
    private final AtomicInteger externalListingRefillPages;
    /** Split claims that waited on an empty continuation queue during refill. */
    private final AtomicInteger externalListingEmptyWaits;
    /** Per-query planning-time disk-cache stats accumulated locally. */
    private final DiskCacheStatsCounters diskCacheStats = DiskCacheStatsCounters.root();
    /** Generic cache map decoded from the wire; preserves unknown future keys across nodes. */
    private final AtomicReference<Map<String, Object>> wireCache;

    private static final TransportVersion ESQL_QUERY_PLANNING_PROFILE = TransportVersion.fromName("esql_query_planning_profile");
    private static final TransportVersion ESQL_QUERY_PROFILE_VIEW_RESOLUTION = TransportVersion.fromName(
        "esql_query_profile_view_resolution"
    );
    private static final TransportVersion ESQL_EXTERNAL_SOURCE_PROFILE = TransportVersion.fromName("esql_external_source_profile");
    private static final TransportVersion ESQL_SEPARATE_DEPENDENCY_RESOLUTION = TransportVersion.fromName(
        "esql_separate_dependency_resolution"
    );
    private static final TransportVersion ESQL_EXTERNAL_SCAN_PROFILE = TransportVersion.fromName("esql_external_scan_profile");
    private static final TransportVersion ESQL_PROFILE_UNMAPPED_FIELDS_MODE = TransportVersion.fromName("esql_vsr_source_load_profile");
    private static final TransportVersion ESQL_EXTERNAL_WARM_AGGREGATE_PROFILE = TransportVersion.fromName(
        "esql_external_warm_aggregate_profile"
    );
    private static final TransportVersion ESQL_SPLIT_DISCOVERY_PROFILE = TransportVersion.fromName("esql_split_discovery_profile");
    private static final TransportVersion ESQL_SPLIT_DISCOVERY_CPU_PROFILE = TransportVersion.fromName("esql_split_discovery_cpu_nanos");
    private static final TransportVersion ESQL_EXTERNAL_PLANNING_IO = TransportVersion.fromName("esql_external_planning_io");
    private static final TransportVersion ESQL_SPLIT_DISCOVERY_PROBES = TransportVersion.fromName("esql_split_discovery_probes");
    private static final TransportVersion ESQL_PAGED_LISTING_PROFILE = TransportVersion.fromName("esql_paged_listing_profile");
    // package-private for the BWC test
    static final TransportVersion ESQL_PLANNING_CPU_NANOS = TransportVersion.fromName("esql_planning_cpu_nanos");
    // package-private for the BWC test
    static final TransportVersion ESQL_EXTERNAL_DISK_CACHE_PROFILE = TransportVersion.fromName("esql_external_disk_cache_profile");

    public EsqlQueryProfile() {
        this(null, null, null, null, null, null, null, null, null, null, 0, 0, 0, 0L, UnmappedResolution.DEFAULT, 0, 0L, 0L);
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos
    ) {
        this(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            0L,
            0L
        );
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos,
        long externalPlanningBytesRead,
        long externalPlanningRequests
    ) {
        this(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            externalPlanningBytesRead,
            externalPlanningRequests,
            0L,
            0L
        );
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos,
        long externalPlanningBytesRead,
        long externalPlanningRequests,
        long externalResolutionBytesRead,
        long externalResolutionRequests
    ) {
        this(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            externalPlanningBytesRead,
            externalPlanningRequests,
            externalResolutionBytesRead,
            externalResolutionRequests,
            0,
            0L,
            0L
        );
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos,
        long externalPlanningBytesRead,
        long externalPlanningRequests,
        long externalResolutionBytesRead,
        long externalResolutionRequests,
        int splitDiscoveryProbes,
        long planningCpuNanos,
        long bytesScanned
    ) {
        this(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            externalPlanningBytesRead,
            externalPlanningRequests,
            externalResolutionBytesRead,
            externalResolutionRequests,
            splitDiscoveryProbes,
            planningCpuNanos,
            bytesScanned,
            null,
            0,
            0
        );
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos,
        long externalPlanningBytesRead,
        long externalPlanningRequests,
        long externalResolutionBytesRead,
        long externalResolutionRequests,
        int splitDiscoveryProbes,
        long planningCpuNanos,
        long bytesScanned,
        @Nullable ExternalListingMode externalListingMode,
        int externalListingRefillPages,
        int externalListingEmptyWaits
    ) {
        this(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            externalPlanningBytesRead,
            externalPlanningRequests,
            externalResolutionBytesRead,
            externalResolutionRequests,
            splitDiscoveryProbes,
            planningCpuNanos,
            bytesScanned,
            externalListingMode,
            externalListingRefillPages,
            externalListingEmptyWaits,
            Map.of()
        );
    }

    // For testing
    public EsqlQueryProfile(
        TimeSpan query,
        TimeSpan planning,
        TimeSpan parsing,
        TimeSpan viewResolution,
        TimeSpan datasetResolution,
        TimeSpan preAnalysis,
        TimeSpan indicesResolution,
        TimeSpan enrichResolution,
        TimeSpan inferenceResolution,
        TimeSpan analysis,
        int fieldCapsCalls,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        UnmappedResolution unmappedResolution,
        int externalWarmAggregates,
        long splitDiscoveryNanos,
        long splitDiscoveryCpuNanos,
        long externalPlanningBytesRead,
        long externalPlanningRequests,
        long externalResolutionBytesRead,
        long externalResolutionRequests,
        int splitDiscoveryProbes,
        long planningCpuNanos,
        long bytesScanned,
        @Nullable ExternalListingMode externalListingMode,
        int externalListingRefillPages,
        int externalListingEmptyWaits,
        Map<String, Object> cache
    ) {
        this.totalMarker = new TimeSpanMarker(QUERY, true, query);
        this.planningMarker = new TimeSpanMarker(PLANNING, false, planning);
        this.parsingMarker = new TimeSpanMarker(PARSING, false, parsing);
        this.viewResolutionMarker = new TimeSpanMarker(VIEW_RESOLUTION, false, viewResolution);
        this.datasetResolutionMarker = new TimeSpanMarker(DATASET_RESOLUTION, false, datasetResolution);
        this.preAnalysisMarker = new TimeSpanMarker(PRE_ANALYSIS, false, preAnalysis);
        this.indicesResolutionMarker = new TimeSpanMarker(INDICES_RESOLUTION, true, indicesResolution);
        this.enrichResolutionMarker = new TimeSpanMarker(ENRICH_RESOLUTION, true, enrichResolution);
        this.inferenceResolutionMarker = new TimeSpanMarker(INFERENCE_RESOLUTION, true, inferenceResolution);
        this.analysisMarker = new TimeSpanMarker(ANALYSIS, true, analysis);
        this.fieldCapsCalls = new AtomicInteger(fieldCapsCalls);
        this.filesScanned = new AtomicInteger(filesScanned);
        this.splitsScanned = new AtomicInteger(splitsScanned);
        this.bytesPlanned = new AtomicLong(bytesPlanned);
        this.bytesScanned = new AtomicLong(bytesScanned);
        this.unmappedResolution = unmappedResolution;
        this.externalWarmAggregates = new AtomicInteger(externalWarmAggregates);
        this.externalListingMode = new AtomicReference<>(externalListingMode);
        this.externalListingRefillPages = new AtomicInteger(externalListingRefillPages);
        this.externalListingEmptyWaits = new AtomicInteger(externalListingEmptyWaits);
        this.wireCache = new AtomicReference<>(cache == null || cache.isEmpty() ? Map.of() : cache);
        this.splitDiscoveryNanos = new AtomicLong(splitDiscoveryNanos);
        this.splitDiscoveryCpuNanos = new AtomicLong(splitDiscoveryCpuNanos);
        this.planningCpuNanos = new AtomicLong(planningCpuNanos);
        this.splitDiscoveryProbes = new AtomicInteger(splitDiscoveryProbes);
        this.externalPlanningBytesRead = new AtomicLong(externalPlanningBytesRead);
        this.externalPlanningRequests = new AtomicLong(externalPlanningRequests);
        this.externalResolutionBytesRead = new AtomicLong(externalResolutionBytesRead);
        this.externalResolutionRequests = new AtomicLong(externalResolutionRequests);
    }

    public static EsqlQueryProfile readFrom(StreamInput in) throws IOException {
        TimeSpan query = in.readOptionalWriteable(TimeSpan::readFrom);
        TimeSpan planning = in.readOptionalWriteable(TimeSpan::readFrom);
        TimeSpan parsing = null;
        TimeSpan viewResolution = null;
        TimeSpan datasetResolution = null;
        TimeSpan preAnalysis = null;
        TimeSpan indicesResolution = null;
        TimeSpan enrichResolution = null;
        TimeSpan inferenceResolution = null;
        TimeSpan analysis = null;
        int fieldCapsCalls = 0;
        if (in.getTransportVersion().supports(ESQL_QUERY_PLANNING_PROFILE)) {
            parsing = in.readOptionalWriteable(TimeSpan::readFrom);
            if (in.getTransportVersion().supports(ESQL_QUERY_PROFILE_VIEW_RESOLUTION)) {
                viewResolution = in.readOptionalWriteable(TimeSpan::readFrom);
            }
            if (in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
                datasetResolution = in.readOptionalWriteable(TimeSpan::readFrom);
            }
            preAnalysis = in.readOptionalWriteable(TimeSpan::readFrom);
            indicesResolution = in.readOptionalWriteable(TimeSpan::readFrom);
            if (in.getTransportVersion().supports(ESQL_SEPARATE_DEPENDENCY_RESOLUTION)) {
                enrichResolution = in.readOptionalWriteable(TimeSpan::readFrom);
                inferenceResolution = in.readOptionalWriteable(TimeSpan::readFrom);
            }
            analysis = in.readOptionalWriteable(TimeSpan::readFrom);
        }
        if (in.getTransportVersion().supports(EsqlExecutionInfo.EXECUTION_PROFILE_FORMAT_VERSION)) {
            fieldCapsCalls = in.readVInt();
        }
        int filesScanned = 0;
        int splitsScanned = 0;
        long bytesPlanned = 0L;
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_SCAN_PROFILE)) {
            filesScanned = in.readVInt();
            splitsScanned = in.readVInt();
            bytesPlanned = in.readVLong();
        }
        UnmappedResolution unmappedResolution = UnmappedResolution.DEFAULT;
        if (in.getTransportVersion().supports(ESQL_PROFILE_UNMAPPED_FIELDS_MODE)) {
            unmappedResolution = in.readEnum(UnmappedResolution.class);
        }
        int externalWarmAggregates = 0;
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_WARM_AGGREGATE_PROFILE)) {
            externalWarmAggregates = in.readVInt();
        }
        long splitDiscoveryNanos = 0L;
        if (in.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_PROFILE)) {
            splitDiscoveryNanos = in.readVLong();
        }
        long splitDiscoveryCpuNanos = 0L;
        if (in.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_CPU_PROFILE)) {
            splitDiscoveryCpuNanos = in.readVLong();
        }
        long externalPlanningBytesRead = 0L;
        long externalPlanningRequests = 0L;
        long externalResolutionBytesRead = 0L;
        long externalResolutionRequests = 0L;
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_PLANNING_IO)) {
            externalPlanningBytesRead = in.readVLong();
            externalPlanningRequests = in.readVLong();
            externalResolutionBytesRead = in.readVLong();
            externalResolutionRequests = in.readVLong();
        }
        int splitDiscoveryProbes = 0;
        if (in.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_PROBES)) {
            splitDiscoveryProbes = in.readVInt();
        }
        long planningCpuNanos = 0L;
        if (in.getTransportVersion().supports(ESQL_PLANNING_CPU_NANOS)) {
            planningCpuNanos = in.readVLong();
        }
        long bytesScanned = in.getTransportVersion().supports(DriverCompletionInfo.ESQL_EXTERNAL_BYTES_SCANNED) ? in.readVLong() : 0L;
        ExternalListingMode externalListingMode = null;
        int externalListingRefillPages = 0;
        int externalListingEmptyWaits = 0;
        if (in.getTransportVersion().supports(ESQL_PAGED_LISTING_PROFILE)) {
            if (in.readBoolean()) {
                externalListingMode = in.readEnum(ExternalListingMode.class);
            }
            externalListingRefillPages = in.readVInt();
            externalListingEmptyWaits = in.readVInt();
        }
        Map<String, Object> cache = Map.of();
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_DISK_CACHE_PROFILE)) {
            Map<String, Object> readCache = in.readGenericMap();
            cache = readCache == null || readCache.isEmpty() ? Map.of() : readCache;
        }
        return new EsqlQueryProfile(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolution,
            enrichResolution,
            inferenceResolution,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscoveryNanos,
            splitDiscoveryCpuNanos,
            externalPlanningBytesRead,
            externalPlanningRequests,
            externalResolutionBytesRead,
            externalResolutionRequests,
            splitDiscoveryProbes,
            planningCpuNanos,
            bytesScanned,
            externalListingMode,
            externalListingRefillPages,
            externalListingEmptyWaits,
            cache
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalWriteable(totalMarker.timeSpan());
        out.writeOptionalWriteable(planningMarker.timeSpan());
        if (out.getTransportVersion().supports(ESQL_QUERY_PLANNING_PROFILE)) {
            out.writeOptionalWriteable(parsingMarker.timeSpan());
            if (out.getTransportVersion().supports(ESQL_QUERY_PROFILE_VIEW_RESOLUTION)) {
                out.writeOptionalWriteable(viewResolutionMarker.timeSpan());
            }
            if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
                out.writeOptionalWriteable(datasetResolutionMarker.timeSpan());
            }
            out.writeOptionalWriteable(preAnalysisMarker.timeSpan());
            if (out.getTransportVersion().supports(ESQL_SEPARATE_DEPENDENCY_RESOLUTION)) {
                out.writeOptionalWriteable(indicesResolutionMarker.timeSpan());
                out.writeOptionalWriteable(enrichResolutionMarker.timeSpan());
                out.writeOptionalWriteable(inferenceResolutionMarker.timeSpan());
            } else {
                out.writeOptionalWriteable(
                    TimeSpan.combine(
                        indicesResolutionMarker.timeSpan(),
                        enrichResolutionMarker.timeSpan(),
                        inferenceResolutionMarker.timeSpan()
                    )
                );
            }
            out.writeOptionalWriteable(analysisMarker.timeSpan());
        }
        if (out.getTransportVersion().supports(EsqlExecutionInfo.EXECUTION_PROFILE_FORMAT_VERSION)) {
            out.writeVInt(fieldCapsCalls.get());
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_SCAN_PROFILE)) {
            out.writeVInt(filesScanned.get());
            out.writeVInt(splitsScanned.get());
            out.writeVLong(bytesPlanned.get());
        }
        if (out.getTransportVersion().supports(ESQL_PROFILE_UNMAPPED_FIELDS_MODE)) {
            out.writeEnum(unmappedResolution);
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_WARM_AGGREGATE_PROFILE)) {
            out.writeVInt(externalWarmAggregates.get());
        }
        if (out.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_PROFILE)) {
            out.writeVLong(splitDiscoveryNanos.get());
        }
        if (out.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_CPU_PROFILE)) {
            out.writeVLong(splitDiscoveryCpuNanos.get());
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_PLANNING_IO)) {
            out.writeVLong(externalPlanningBytesRead.get());
            out.writeVLong(externalPlanningRequests.get());
            out.writeVLong(externalResolutionBytesRead.get());
            out.writeVLong(externalResolutionRequests.get());
        }
        if (out.getTransportVersion().supports(ESQL_SPLIT_DISCOVERY_PROBES)) {
            out.writeVInt(splitDiscoveryProbes.get());
        }
        if (out.getTransportVersion().supports(ESQL_PLANNING_CPU_NANOS)) {
            out.writeVLong(planningCpuNanos.get());
        }
        if (out.getTransportVersion().supports(DriverCompletionInfo.ESQL_EXTERNAL_BYTES_SCANNED)) {
            out.writeVLong(bytesScanned.get());
        }
        if (out.getTransportVersion().supports(ESQL_PAGED_LISTING_PROFILE)) {
            ExternalListingMode mode = externalListingMode.get();
            out.writeBoolean(mode != null);
            if (mode != null) {
                out.writeEnum(mode);
            }
            out.writeVInt(externalListingRefillPages.get());
            out.writeVInt(externalListingEmptyWaits.get());
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_DISK_CACHE_PROFILE)) {
            out.writeGenericMap(cache());
        }
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        EsqlQueryProfile that = (EsqlQueryProfile) o;
        return Objects.equals(totalMarker, that.totalMarker)
            && Objects.equals(planningMarker, that.planningMarker)
            && Objects.equals(parsingMarker, that.parsingMarker)
            && Objects.equals(viewResolutionMarker, that.viewResolutionMarker)
            && Objects.equals(datasetResolutionMarker, that.datasetResolutionMarker)
            && Objects.equals(preAnalysisMarker, that.preAnalysisMarker)
            && Objects.equals(indicesResolutionMarker, that.indicesResolutionMarker)
            && Objects.equals(enrichResolutionMarker, that.enrichResolutionMarker)
            && Objects.equals(inferenceResolutionMarker, that.inferenceResolutionMarker)
            && Objects.equals(analysisMarker, that.analysisMarker)
            && splitDiscoveryNanos.get() == that.splitDiscoveryNanos.get()
            && splitDiscoveryCpuNanos.get() == that.splitDiscoveryCpuNanos.get()
            && splitDiscoveryProbes.get() == that.splitDiscoveryProbes.get()
            && Objects.equals(fieldCapsCalls.get(), that.fieldCapsCalls.get())
            && filesScanned.get() == that.filesScanned.get()
            && splitsScanned.get() == that.splitsScanned.get()
            && bytesPlanned.get() == that.bytesPlanned.get()
            && bytesScanned.get() == that.bytesScanned.get()
            && unmappedResolution == that.unmappedResolution
            && externalWarmAggregates.get() == that.externalWarmAggregates.get()
            && externalPlanningBytesRead.get() == that.externalPlanningBytesRead.get()
            && externalPlanningRequests.get() == that.externalPlanningRequests.get()
            && externalResolutionBytesRead.get() == that.externalResolutionBytesRead.get()
            && externalResolutionRequests.get() == that.externalResolutionRequests.get()
            && planningCpuNanos.get() == that.planningCpuNanos.get()
            && externalListingMode.get() == that.externalListingMode.get()
            && externalListingRefillPages.get() == that.externalListingRefillPages.get()
            && externalListingEmptyWaits.get() == that.externalListingEmptyWaits.get()
            && Objects.equals(cache(), that.cache());
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            totalMarker,
            planningMarker,
            parsingMarker,
            viewResolutionMarker,
            datasetResolutionMarker,
            preAnalysisMarker,
            indicesResolutionMarker,
            enrichResolutionMarker,
            inferenceResolutionMarker,
            analysisMarker,
            splitDiscoveryNanos.get(),
            splitDiscoveryCpuNanos.get(),
            splitDiscoveryProbes.get(),
            fieldCapsCalls.get(),
            filesScanned.get(),
            splitsScanned.get(),
            bytesPlanned.get(),
            bytesScanned.get(),
            unmappedResolution,
            externalWarmAggregates.get(),
            externalPlanningBytesRead.get(),
            externalPlanningRequests.get(),
            externalResolutionBytesRead.get(),
            externalResolutionRequests.get(),
            planningCpuNanos.get(),
            externalListingMode.get(),
            externalListingRefillPages.get(),
            externalListingEmptyWaits.get(),
            cache()
        );
    }

    @Override
    public String toString() {
        return "EsqlQueryProfile{"
            + "totalMarker="
            + totalMarker
            + ", planningMarker="
            + planningMarker
            + ", parsingMarker="
            + parsingMarker
            + ", viewResolutionMarker="
            + viewResolutionMarker
            + ", datasetResolutionMarker="
            + datasetResolutionMarker
            + ", preAnalysisMarker="
            + preAnalysisMarker
            + ", indicesResolutionMarker="
            + indicesResolutionMarker
            + ", enrichResolutionMarker="
            + enrichResolutionMarker
            + ", inferenceResolutionMarker="
            + inferenceResolutionMarker
            + ", analysisMarker="
            + analysisMarker
            + ", splitDiscoveryNanos="
            + splitDiscoveryNanos.get()
            + ", splitDiscoveryCpuNanos="
            + splitDiscoveryCpuNanos.get()
            + ", splitDiscoveryProbes="
            + splitDiscoveryProbes.get()
            + ", fieldCapsCalls="
            + fieldCapsCalls.get()
            + ", filesScanned="
            + filesScanned.get()
            + ", splitsScanned="
            + splitsScanned.get()
            + ", bytesPlanned="
            + bytesPlanned.get()
            + ", bytesScanned="
            + bytesScanned.get()
            + ", unmappedResolution="
            + unmappedResolution
            + ", externalWarmAggregates="
            + externalWarmAggregates.get()
            + ", externalPlanningBytesRead="
            + externalPlanningBytesRead.get()
            + ", externalPlanningRequests="
            + externalPlanningRequests.get()
            + ", externalResolutionBytesRead="
            + externalResolutionBytesRead.get()
            + ", externalResolutionRequests="
            + externalResolutionRequests.get()
            + ", planningCpuNanos="
            + planningCpuNanos.get()
            + ", externalListingMode="
            + externalListingMode.get()
            + ", externalListingRefillPages="
            + externalListingRefillPages.get()
            + ", externalListingEmptyWaits="
            + externalListingEmptyWaits.get()
            + '}';
    }

    public EsqlQueryProfile start() {
        totalMarker.start();
        return this;
    }

    public EsqlQueryProfile stop() {
        totalMarker.stop();
        return this;
    }

    public TimeSpanMarker total() {
        return totalMarker;
    }

    /**
     * Span for the ES|QL "planning" phase - when it is complete, query execution (in ComputeService) is about to start.
     * Note this is currently only built for a single phase planning/execution model. When INLINE STATS
     * moves towards GA we may need to revisit this model. Currently, it should never be called more than once.
     */
    public TimeSpanMarker planning() {
        return planningMarker;
    }

    /**
     * Span for the parsing phase, that covers the ES|QL query parsing
     */
    public TimeSpanMarker parsing() {
        return parsingMarker;
    }

    /**
     * Span for resolving views in the logical plan (between parsing and pre-analysis).
     */
    public TimeSpanMarker viewResolution() {
        return viewResolutionMarker;
    }

    /**
     * Span for rewriting datasets in the logical plan (between view resolution and pre-analysis).
     */
    public TimeSpanMarker datasetResolution() {
        return datasetResolutionMarker;
    }

    /**
     * Span for the preanalysis phase
     */
    public TimeSpanMarker preAnalysis() {
        return preAnalysisMarker;
    }

    public TimeSpanMarker indicesResolutionMarker() {
        return indicesResolutionMarker;
    }

    public TimeSpanMarker enrichResolutionMarker() {
        return enrichResolutionMarker;
    }

    public TimeSpanMarker inferenceResolutionMarker() {
        return inferenceResolutionMarker;
    }

    /**
     * Span for the plan analysis phase - this does not include plan optimizations, which come later and are part of each individual
     * plan profiling
     */
    public TimeSpanMarker analysis() {
        return analysisMarker;
    }

    /**
     * Time spent discovering external splits (external source footer/metadata reads), run on the
     * coordinator once planning completes and before data node compute plans are dispatched.
     */
    public long splitDiscoveryNanos() {
        return splitDiscoveryNanos.get();
    }

    public int fieldCapsCalls() {
        return fieldCapsCalls.get();
    }

    public void incFieldCapsCalls() {
        fieldCapsCalls.incrementAndGet();
    }

    public int filesScanned() {
        return filesScanned.get();
    }

    public int splitsScanned() {
        return splitsScanned.get();
    }

    public long bytesPlanned() {
        return bytesPlanned.get();
    }

    public long bytesScanned() {
        return bytesScanned.get();
    }

    /**
     * Records the bytes external-source operators read from storage. A set rather than an add: the completion info
     * it is taken from is already the total of the query.
     */
    public void bytesScanned(long bytes) {
        bytesScanned.set(bytes);
    }

    public int externalWarmAggregates() {
        return externalWarmAggregates.get();
    }

    @Nullable
    public ExternalListingMode externalListingMode() {
        return externalListingMode.get();
    }

    /**
     * Records the coordinator split-discovery listing mode selected for an external scan. When a
     * query has multiple external scans, retains the highest mode ({@link ExternalListingMode#PAGED_BROKER}
     * &gt; {@link ExternalListingMode#PAGED_LOCAL} &gt; {@link ExternalListingMode#EAGER}).
     */
    public void recordExternalListingMode(@Nullable ExternalListingMode mode) {
        if (mode == null) {
            return;
        }
        externalListingMode.accumulateAndGet(
            mode,
            (current, next) -> current == null || next.ordinal() > current.ordinal() ? next : current
        );
    }

    public int externalListingRefillPages() {
        return externalListingRefillPages.get();
    }

    public void addExternalListingRefillPages(int count) {
        saturatingAdd(externalListingRefillPages, count);
    }

    public int externalListingEmptyWaits() {
        return externalListingEmptyWaits.get();
    }

    public void addExternalListingEmptyWaits(int count) {
        saturatingAdd(externalListingEmptyWaits, count);
    }

    /**
     * Records post-prune, pre-coalesce external scan accounting discovered for the query across
     * Page 1 and any appended paged-listing refill pages. Adds to previously recorded counts so
     * multiple split-discovery paths and paged refills accumulate. Exact on full scans; under early
     * stop ({@code LIMIT}, async STOP), refill counts reflect only pages appended before
     * the completion fold and may observe a torn snapshot or miss late post-fold appends.
     */
    public void addExternalScanStats(int files, int splits, long plannedBytes) {
        saturatingAdd(filesScanned, files);
        saturatingAdd(splitsScanned, splits);
        saturatingAdd(bytesPlanned, plannedBytes);
    }

    private static void saturatingAdd(AtomicInteger target, int delta) {
        if (delta <= 0) {
            return;
        }
        target.getAndUpdate(current -> {
            long sum = (long) current + delta;
            return sum >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) sum;
        });
    }

    private static void saturatingAdd(AtomicLong target, long delta) {
        if (delta <= 0) {
            return;
        }
        target.getAndUpdate(current -> current > Long.MAX_VALUE - delta ? Long.MAX_VALUE : current + delta);
    }

    /**
     * Records that {@code count} external relations were served warm — their ungrouped aggregate was
     * answered from canonical-stripe / whole-file statistics with the data scan short-circuited away.
     * Recorded at split-discovery time on the coordinator, where the short-circuit decision is made
     * (see {@code ComputeService.canSkipSplitDiscovery}); no scan operator runs for a warm relation, so
     * this is the only place the "served from stripes" signal is observable.
     */
    public void addExternalWarmAggregates(int count) {
        externalWarmAggregates.addAndGet(count);
    }

    /**
     * Add time spent discovering splits.
     */
    public void addSplitDiscoveryNanos(long nanos) {
        splitDiscoveryNanos.addAndGet(nanos);
    }

    public long splitDiscoveryCpuNanos() {
        return splitDiscoveryCpuNanos.get();
    }

    /** Add CPU time spent discovering splits (excludes IO wait). */
    public void addSplitDiscoveryCpuNanos(long nanos) {
        splitDiscoveryCpuNanos.addAndGet(nanos);
    }

    public long planningCpuNanos() {
        return planningCpuNanos.get();
    }

    /**
     * Records the query's planning CPU time (excludes IO wait), as {@link PlanningCpuTracker#finish()} froze it. A set
     * rather than an add: the tracker already sums every planning thread, and a CCS query that planned and then fails
     * over to an empty result reports the same frozen total a second time.
     */
    public void planningCpuNanos(long nanos) {
        planningCpuNanos.set(nanos);
    }

    public int splitDiscoveryProbes() {
        return splitDiscoveryProbes.get();
    }

    /** Add record-boundary probe GETs issued during split discovery. */
    public void addSplitDiscoveryProbes(int probes) {
        splitDiscoveryProbes.addAndGet(probes);
    }

    public long externalPlanningBytesRead() {
        return externalPlanningBytesRead.get();
    }

    public long externalPlanningRequests() {
        return externalPlanningRequests.get();
    }

    public long externalResolutionBytesRead() {
        return externalResolutionBytesRead.get();
    }

    public long externalResolutionRequests() {
        return externalResolutionRequests.get();
    }

    /**
     * Adds coordinator planning I/O (schema resolution + split-discovery probes). Distinct from
     * the estimated {@code bytes_planned} and from {@code bytes_scanned}, which is execution only.
     */
    public void addExternalPlanningIo(long bytes, long requests) {
        saturatingAdd(externalPlanningBytesRead, bytes);
        if (requests > 0) {
            externalPlanningRequests.addAndGet(requests);
        }
    }

    /**
     * Adds the end-of-planning fold (schema resolution) next to the running planning totals.
     */
    public void addExternalResolutionIo(long bytes, long requests) {
        saturatingAdd(externalResolutionBytesRead, bytes);
        if (requests > 0) {
            externalResolutionRequests.addAndGet(requests);
        }
    }

    public void addDiskCacheStats(DiskCacheStats stats) {
        diskCacheStats.add(stats);
    }

    public Map<String, Object> cache() {
        Map<String, Object> wire = wireCache.get();
        Map<String, Object> local = diskCacheStats.snapshot().toMap();
        if (wire.isEmpty()) {
            return local;
        }
        if (local.isEmpty()) {
            return wire;
        }
        return mergeCacheMaps(wire, local);
    }

    private static Map<String, Object> mergeCacheMaps(Map<String, Object> base, Map<String, Object> local) {
        Map<String, Object> merged = new LinkedHashMap<>(base);
        for (Map.Entry<String, Object> entry : local.entrySet()) {
            String key = entry.getKey();
            Object localVal = entry.getValue();
            Object baseVal = merged.get(key);
            if (baseVal instanceof Map<?, ?> baseMap && localVal instanceof Map<?, ?> localMap) {
                merged.put(key, mergeCacheSection(baseMap, localMap));
            } else if (baseVal instanceof Number baseNum && localVal instanceof Number localNum) {
                merged.put(key, baseNum.longValue() + localNum.longValue());
            } else {
                merged.put(key, localVal);
            }
        }
        return merged;
    }

    private static Map<String, Object> mergeCacheSection(Map<?, ?> baseSection, Map<?, ?> localSection) {
        Map<String, Object> merged = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : baseSection.entrySet()) {
            merged.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        for (Map.Entry<?, ?> entry : localSection.entrySet()) {
            String key = String.valueOf(entry.getKey());
            Object localVal = entry.getValue();
            Object baseVal = merged.get(key);
            if (baseVal instanceof Number baseNum && localVal instanceof Number localNum) {
                merged.put(key, baseNum.longValue() + localNum.longValue());
            } else if (baseVal instanceof Map<?, ?> baseMap && localVal instanceof Map<?, ?> localMap) {
                merged.put(key, mergeCacheSection(baseMap, localMap));
            } else {
                merged.put(key, localVal);
            }
        }
        return merged;
    }

    /**
     * End-of-planning fold: records resolution I/O and adds the same snapshot to planning totals,
     * then resets the holder so later split-discovery probes do not double-count.
     */
    public void foldResolutionIo(ExternalPlanningReservation reservation) {
        if (reservation == null) {
            return;
        }
        long[] snap = reservation.planningIo().snapshotAndReset();
        addExternalResolutionIo(snap[0], snap[1]);
        addExternalPlanningIo(snap[0], snap[1]);
        addDiskCacheStats(reservation.planningIo().snapshotAndResetDiskCacheStats());
    }

    /** Snapshots and folds query-scoped planning I/O from {@code reservation} into this profile. */
    public void foldPlanningIo(ExternalPlanningReservation reservation) {
        if (reservation == null) {
            return;
        }
        long[] snap = reservation.planningIo().snapshotAndReset();
        addExternalPlanningIo(snap[0], snap[1]);
        addDiskCacheStats(reservation.planningIo().snapshotAndResetDiskCacheStats());
    }

    /**
     * Completion-time fold of remaining query-scoped planning I/O and streamed-refill scan stats
     * from {@code reservation}. Snapshots and resets both tallies so Page-1 counts are not
     * double-counted and repeat calls are idempotent.
     */
    public void foldCompletionExternalStats(@Nullable ExternalPlanningReservation reservation) {
        if (reservation == null) {
            return;
        }
        foldPlanningIo(reservation);
        ExternalPlanningIo.RefillScanStats snap = reservation.planningIo().snapshotAndResetRefillScanStats();
        addExternalScanStats(snap.filesScanned(), snap.splitsScanned(), snap.bytesPlanned());
        ExternalPlanningIo.RefillPagingStats pagingSnap = reservation.planningIo().snapshotAndResetRefillPagingStats();
        addExternalListingRefillPages(pagingSnap.refillPages());
        addExternalListingEmptyWaits(pagingSnap.emptyWaits());
    }

    public Collection<TimeSpanMarker> timeSpanMarkers() {
        return List.of(
            totalMarker,
            planningMarker,
            parsingMarker,
            viewResolutionMarker,
            datasetResolutionMarker,
            preAnalysisMarker,
            indicesResolutionMarker,
            enrichResolutionMarker,
            inferenceResolutionMarker,
            analysisMarker
        );
    }

    public void setUnmappedResolution(UnmappedResolution unmappedResolution) {
        this.unmappedResolution = unmappedResolution;
    }

    public UnmappedResolution unmappedResolution() {
        return unmappedResolution;
    }

    /**
     * Safely stops all markers that were started but not yet stopped.
     * This is useful in error paths where we need to ensure all timing data is captured.
     */
    public void stopAllStartedMarkers() {
        for (TimeSpanMarker marker : timeSpanMarkers()) {
            marker.stopIfStarted();
        }
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return PROFILE_SCHEMA.write(builder, this, params);
    }

    private static XContentBuilder toXContent(XContentBuilder builder, EsqlQueryProfile profile, ToXContent.Params params)
        throws IOException {
        for (TimeSpanMarker timeSpanMarker : profile.timeSpanMarkers()) {
            builder.field(timeSpanMarker.name(), timeSpanMarker.timeSpan());
        }
        // Always emitted, like field_caps_calls: planning runs for every query, and a > 0 guard would make strict
        // profile matchers flaky where thread CPU time is coarse or unsupported.
        builder.field(PLANNING_CPU, profile.planningCpuNanos.get());
        builder.field("field_caps_calls", profile.fieldCapsCalls.get());
        // Only emit external scan accounting for queries that actually scanned an external source.
        // files_scanned and bytes_planned are source-specific; omit them when the source cannot
        // report them (e.g. connector sources like Arrow Flight have no file or byte accounting).
        int splits = profile.splitsScanned.get();
        if (splits > 0) {
            int files = profile.filesScanned.get();
            if (files > 0) {
                builder.field("files_scanned", files);
            }
            builder.field("splits_scanned", splits);
            long planned = profile.bytesPlanned.get();
            if (planned > 0) {
                builder.field("bytes_planned", planned);
            }
        }
        long scanned = profile.bytesScanned.get();
        if (scanned > 0) {
            builder.field("bytes_scanned", scanned);
        }
        builder.field("unmapped_fields", profile.unmappedResolution.name().toLowerCase(Locale.ROOT));
        // The affirmative warm signal: emitted only when at least one external aggregate was served from
        // statistics with the scan short-circuited away. Its presence (with the scan counters above
        // absent/zero) is what distinguishes a warm short-circuit from a cold scan without inferring from
        // latency.
        int warm = profile.externalWarmAggregates.get();
        if (warm > 0) {
            builder.field("external_warm_aggregates", warm);
        }
        // Always emitted, with its CPU sibling and like planning_cpu_nanos: the CPU is one of the four billed CPU components, and a
        // consumer that sums them, or compares the CPU with the wall time, cannot tell a zero (e.g. a Parquet query answered from
        // the footer, or thread CPU time not measurable) from an absent field.
        builder.field(SPLIT_DISCOVERY, profile.splitDiscoveryNanos.get());
        builder.field(SPLIT_DISCOVERY_CPU, profile.splitDiscoveryCpuNanos.get());
        long planningBytes = profile.externalPlanningBytesRead.get();
        if (planningBytes > 0) {
            builder.field(PLANNING_BYTES_READ, planningBytes);
        }
        long planningRequests = profile.externalPlanningRequests.get();
        if (planningRequests > 0) {
            builder.field(PLANNING_REQUESTS, planningRequests);
        }
        long resolutionBytes = profile.externalResolutionBytesRead.get();
        if (resolutionBytes > 0) {
            builder.field(RESOLUTION_BYTES_READ, resolutionBytes);
        }
        long resolutionRequests = profile.externalResolutionRequests.get();
        if (resolutionRequests > 0) {
            builder.field(RESOLUTION_REQUESTS, resolutionRequests);
        }
        int probes = profile.splitDiscoveryProbes.get();
        if (probes > 0) {
            builder.field(SPLIT_DISCOVERY_PROBES, probes);
        }
        ExternalListingMode listingMode = profile.externalListingMode.get();
        if (listingMode != null) {
            builder.field(EXTERNAL_LISTING_MODE, listingMode.label());
        }
        int refillPages = profile.externalListingRefillPages.get();
        if (refillPages > 0) {
            builder.field(EXTERNAL_LISTING_REFILL_PAGES, refillPages);
        }
        int emptyWaits = profile.externalListingEmptyWaits.get();
        if (emptyWaits > 0) {
            builder.field(EXTERNAL_LISTING_EMPTY_WAITS, emptyWaits);
        }
        Map<String, Object> cache = profile.cache();
        if (cache.isEmpty() == false) {
            builder.field(CACHE, cache);
        }
        return builder;
    }

}
