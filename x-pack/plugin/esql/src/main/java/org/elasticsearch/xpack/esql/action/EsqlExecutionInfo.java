/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.ChunkedToXContentHelper;
import org.elasticsearch.common.xcontent.ChunkedToXContentObject;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.action.RestActions;
import org.elasticsearch.search.crossproject.ProjectRoutingRequestInfo;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.plugin.QuerySnapshot;
import org.elasticsearch.xpack.esql.telemetry.QuerySourceCommand;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static java.util.stream.Collectors.joining;

/**
 * Holds execution metadata about ES|QL queries for cross-cluster searches in order to display
 * this information in ES|QL JSON responses.
 * Patterned after the SearchResponse.Clusters and SearchResponse.Cluster classes.
 */
public class EsqlExecutionInfo implements ChunkedToXContentObject, Writeable {
    // for cross-cluster scenarios where cluster names are shown in API responses, use this string
    // rather than empty string (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) we use internally
    public static final String LOCAL_CLUSTER_NAME_REPRESENTATION = "(local)";
    public static final String ORIGIN_CLUSTER_NAME_REPRESENTATION = "_origin";

    public static final ParseField TOTAL_FIELD = new ParseField("total");
    public static final ParseField SUCCESSFUL_FIELD = new ParseField("successful");
    public static final ParseField SKIPPED_FIELD = new ParseField("skipped");
    public static final ParseField RUNNING_FIELD = new ParseField("running");
    public static final ParseField PARTIAL_FIELD = new ParseField("partial");
    public static final ParseField FAILED_FIELD = new ParseField("failed");
    public static final ParseField DETAILS_FIELD = new ParseField("details");
    public static final ParseField TOOK = new ParseField("took");
    public static final ParseField IS_PARTIAL_FIELD = new ParseField("is_partial");

    /**
     * Request-breaker label for coordinator memory reserved while planning an external data source.
     * Admit and release must share it so the held-memory gauge balances.
     */
    public static final String EXTERNAL_PLANNING_LABEL = "esql-external-planning";

    private static final TransportVersion ESQL_QUERY_PLANNING_DURATION = TransportVersion.fromName("esql_query_planning_duration");
    public static final TransportVersion EXECUTION_METADATA_VERSION = TransportVersion.fromName("esql_execution_metadata");
    public static final TransportVersion EXECUTION_CLUSTER_NAME_VERSION = TransportVersion.fromName("esql_cluster_name");
    public static final TransportVersion EXECUTION_PROFILE_FORMAT_VERSION = TransportVersion.fromName("esql_profile_format");
    private static final TransportVersion ESQL_EXECUTION_INFO_EXTERNAL_SOURCE = TransportVersion.fromName(
        "esql_execution_info_external_source"
    );
    public static final TransportVersion EXECUTION_DROP_SKIP_UNAVAILABLE_VERSION = TransportVersion.fromName("esql_drop_skip_unavailable");

    public enum IncludeExecutionMetadata {
        ALWAYS,
        CCS_ONLY,
        NEVER
    }

    // whether the user has asked for execution/CCS metadata to be in the JSON response (the overall took will always be present)
    private final IncludeExecutionMetadata includeExecutionMetadata;

    // Map key is clusterAlias on the primary querying cluster of a CCS minimize_roundtrips=true query
    // The Map itself is immutable after construction - all Clusters will be accounted for at the start of the search.
    // Updates to the Cluster occur with the updateCluster method that given the key to map transforms an
    // old Cluster Object to a new Cluster Object with the remapping function.
    public final ConcurrentMap<String, Cluster> clusterInfo;
    // Is the clusterInfo map initialization in progress? If so, we should not try to serialize it.
    private transient volatile boolean clusterInfoInitializing;
    private transient volatile Map<String, Cluster.Status> planningClusterStatuses;
    private final transient Set<String> clustersReturningEvents = ConcurrentHashMap.newKeySet();
    // Are we doing subplans? No need to serialize this because it is only relevant for the coordinator node.
    private transient boolean inSubplan = false;
    // Is the current subplan a subquery-join (IN-subquery) subplan? Used to distinguish from INLINE STATS subplans.
    private transient boolean isSubqueryJoinSubPlan = false;

    // fields that are not Writeable since they are only needed on the primary CCS coordinator
    private final transient Predicate<String> skipOnFailurePredicate; // Predicate to determine if we should skip a cluster on failure
    private volatile boolean isPartial; // Does this request have partial results?
    private transient volatile boolean isStopped; // Have we received stop command?
    /**
     * Set once coordinator compute has started ({@code ComputeService.runCompute}). STOP that arrives
     * earlier may still skip dispatch; STOP after this bit is set must cut live work rather than
     * replace a later {@code execute()} (INLINE STATS, subplans) with an empty result.
     */
    private transient volatile boolean computeStarted;
    /**
     * Sticky "a stop hook cut live work" bit. {@link #addStopHook} can fire a hook immediately when
     * {@link #isStopped} is already true; that call consumes the hook's one-shot transition, so a
     * later {@link #runStopHooks()} would otherwise see only {@code false} and leave {@code is_partial}
     * unset on a coordinator-only plan.
     */
    private transient volatile boolean stopCutLiveWork;
    /**
     * Hooks that {@code TransportEsqlAsyncStopAction} fires to interrupt query execution for plans that have no
     * exchange-sink path back to the coordinator. Each hook should return {@code true} only when it actually
     * cut a live unit of work (e.g. transitioned a {@link org.elasticsearch.compute.operator.Driver} from
     * running to early-finishing). The aggregate signal is what we use to gate {@code is_partial} —
     * "no-op" hook calls do not mark the response partial. The list is task-local and short-lived; using
     * {@link CopyOnWriteArrayList} keeps registration cheap during plan setup and lets STOP iterate
     * concurrently with late registrations.
     */
    private final transient List<BooleanSupplier> stopHooks = new CopyOnWriteArrayList<>();

    // Project routing telemetry — coordinator-only, not serialized
    private transient ProjectRoutingRequestInfo projectRoutingInfo;
    // coordinator only, not serialized
    private transient volatile QuerySnapshot querySnapshot;
    /**
     * Request-breaker reservation for external-datasource planning. Coordinator-only, like the other transient
     * fields on this class: {@link #writeTo} does not write it and {@link #EsqlExecutionInfo(StreamInput)} does
     * not read it. {@code PlanExecutor.esql} closes it once, when the session completes.
     */
    private transient ExternalPlanningReservation externalPlanning;
    private transient boolean hasLinkedProjects;
    /**
     * Whether the analyzed plan contained an external relation. Gates query metering independently of the scan counters,
     * so an external-source query that ends up scanning nothing is still metered. It is serialized so that a stored async
     * response, which is read back on another node, still shows the cost of the query in its profile.
     */
    private volatile boolean externalSource;
    // Whether the query writes with INTO. Only read where the query is stopped, on the coordinator, so it is not sent anywhere.
    private volatile boolean writesInto;
    /**
     * The cap on the CPU time of the query in nanoseconds, or {@code -1} for none: {@code esql.external.max_query_cpu_time} as it was
     * when the query started, so that the whole query is held to one value. Coordinator-only, not serialized.
     */
    private transient volatile long cpuCapNanos = -1;
    /** The failure of the query if it exceeded the cap: the first one that is recorded stays. Coordinator-only, not serialized. */
    private final transient AtomicReference<Exception> cpuCapFailure = new AtomicReference<>();
    private final transient Object computeCpuLock = new Object();
    /** The CPU of the phases of the query that are over and of the computes added with {@link #addFinishedComputeCpuNanos}. Guarded. */
    private transient long overPhasesCpuNanos;
    /** What the phases of the query that are running report so far, which {@link #cpuBaselineNanos} adds too. Guarded. */
    private final transient List<LongSupplier> runningPhasesCpuNanos = new ArrayList<>();
    // The data source of each dataset the query resolved, for the query log. Coordinator-only, not serialized.
    private final transient Map<String, String> dataSourceByDataset = new ConcurrentHashMap<>();
    // What the computes that failed did: a failure carries no DriverCompletionInfo, unlike a compute that succeeds. Created when
    // the first one is added, which is never for most queries.
    private final transient AtomicReference<DriverCompletionInfo.AtomicAccumulator> failedWork = new AtomicReference<>();
    private transient volatile QuerySourceCommand sourceCommand = QuerySourceCommand.UNKNOWN;
    /**
     * The index expression each source pattern contributed to a cluster, one entry per pattern. {@link Cluster#getIndexExpression()}
     * joins them with commas for display, which loses where one pattern ends and the next starts. Exclusions only apply within
     * their own pattern, so checking whether a cluster was asked for a concrete index needs them apart. Coordinator-only, not
     * serialized.
     */
    private final transient Map<String, List<String>> indexExpressionsByCluster = new ConcurrentHashMap<>();

    private final transient Set<String> clustersWithSearchTook = ConcurrentHashMap.newKeySet();
    private final transient Set<String> clustersWithPlanningTook = ConcurrentHashMap.newKeySet();

    private final EsqlQueryProfile queryProfile;

    /**
     * @param skipOnPlanTimeFailurePredicate Decides whether we should skip the cluster that fails during planning phase.
     * @param includeExecutionMetadata (user defined setting) whether to include the execution/CCS metadata in the HTTP response
     */
    public EsqlExecutionInfo(Predicate<String> skipOnPlanTimeFailurePredicate, IncludeExecutionMetadata includeExecutionMetadata) {
        this(new ConcurrentHashMap<>(), skipOnPlanTimeFailurePredicate, includeExecutionMetadata);
    }

    EsqlExecutionInfo(
        ConcurrentMap<String, Cluster> clusterInfo,
        Predicate<String> skipOnPlanTimeFailurePredicate,
        IncludeExecutionMetadata includeExecutionMetadata
    ) {
        assert includeExecutionMetadata != null;
        this.clusterInfo = clusterInfo;
        this.skipOnFailurePredicate = skipOnPlanTimeFailurePredicate;
        this.includeExecutionMetadata = includeExecutionMetadata;
        this.queryProfile = new EsqlQueryProfile().start();
    }

    public EsqlExecutionInfo(StreamInput in) throws IOException {
        if (in.getTransportVersion().supports(EXECUTION_PROFILE_FORMAT_VERSION) == false) {
            in.readOptionalTimeValue();
        }
        this.clusterInfo = in.readMapValues(EsqlExecutionInfo.Cluster::new, Cluster::getClusterAlias, ConcurrentHashMap::new);
        if (in.getTransportVersion().supports(EXECUTION_METADATA_VERSION)) {
            this.includeExecutionMetadata = in.readEnum(IncludeExecutionMetadata.class);
        } else {
            this.includeExecutionMetadata = in.readBoolean() ? IncludeExecutionMetadata.CCS_ONLY : IncludeExecutionMetadata.NEVER;
        }
        this.isPartial = in.readBoolean();
        this.skipOnFailurePredicate = clusterAlias -> {
            throw new UnsupportedOperationException("shouldSkipOnFailure(String clusterAlias) must be used on coordinator only");
        };
        this.queryProfile = in.getTransportVersion().supports(ESQL_QUERY_PLANNING_DURATION)
            ? EsqlQueryProfile.readFrom(in)
            : new EsqlQueryProfile();
        // Read back on the node that serves a stored async response, where the cost of the query is rendered from it.
        this.externalSource = in.getTransportVersion().supports(ESQL_EXECUTION_INFO_EXTERNAL_SOURCE) && in.readBoolean();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(EXECUTION_PROFILE_FORMAT_VERSION) == false) {
            out.writeOptionalTimeValue(overallTook());
        }
        if (clusterInfo != null && clusterInfoInitializing == false) {
            out.writeCollection(clusterInfo.values());
        } else {
            out.writeCollection(Collections.emptyList());
        }
        if (out.getTransportVersion().supports(EXECUTION_METADATA_VERSION)) {
            out.writeEnum(includeExecutionMetadata);
        } else {
            out.writeBoolean(includeExecutionMetadata != IncludeExecutionMetadata.NEVER);
        }
        out.writeBoolean(isPartial);
        if (out.getTransportVersion().supports(ESQL_QUERY_PLANNING_DURATION)) {
            queryProfile.writeTo(out);
        }
        if (out.getTransportVersion().supports(ESQL_EXECUTION_INFO_EXTERNAL_SOURCE)) {
            out.writeBoolean(externalSource);
        }

        assert inSubplan == false : "Should not be serializing execution info while in subplans";
    }

    // this is still here for testing only, use includeExecutionMetadata() in production code
    public boolean includeCCSMetadata() {
        return includeExecutionMetadata == IncludeExecutionMetadata.ALWAYS || includeExecutionMetadata == IncludeExecutionMetadata.CCS_ONLY;
    }

    public IncludeExecutionMetadata includeExecutionMetadata() {
        return includeExecutionMetadata;
    }

    /** Stores routing metadata captured from the first field-caps round. */
    public void setProjectRoutingInfo(@Nullable ProjectRoutingRequestInfo info, boolean hasLinkedProjects) {
        this.projectRoutingInfo = info;
        this.hasLinkedProjects = hasLinkedProjects;
    }

    @Nullable
    public ProjectRoutingRequestInfo getProjectRoutingInfo() {
        return projectRoutingInfo;
    }

    public boolean isHasLinkedProjects() {
        return hasLinkedProjects;
    }

    /**
     * Call when ES|QL execution is complete in order to set the overall took time for an ES|QL query.
     */
    public void markEndQuery() {
        if (isMainPlan()) {
            queryProfile.stopAllStartedMarkers();
        }
    }

    public TimeValue overallTook() {
        return queryProfile.total().timeTook();
    }

    /**
     * The {@link #overallTook()} of a query that has ended, or the time since it started for one that has not reached
     * {@link #markEndQuery()}, such as a query that failed during planning. Used where a duration is needed on every outcome.
     */
    public TimeValue tookOrElapsed() {
        TimeValue took = overallTook();
        return took != null ? took : queryProfile.total().timeSinceStarted();
    }

    public Set<String> clusterAliases() {
        return clusterInfo.keySet();
    }

    public EsqlQueryProfile queryProfile() {
        return queryProfile;
    }

    /**
     * Installs the query's external-planning reservation. One query, one reservation, set from
     * {@code PlanExecutor.esql} before the session starts. Not serialized.
     */
    public void externalPlanning(ExternalPlanningReservation reservation) {
        this.externalPlanning = reservation;
    }

    /** Marks that the analyzed plan contained an external relation. One-way: it is never cleared. */
    public void markExternalSource() {
        this.externalSource = true;
    }

    public void markWritesInto() {
        this.writesInto = true;
    }

    /** Whether the query writes with {@code INTO}, whose writes an async {@code STOP} ends without closing their exchange. */
    public boolean writesInto() {
        return writesInto;
    }

    /** @return whether the analyzed plan contained an external relation, whether or not anything was scanned */
    public boolean externalSource() {
        return externalSource;
    }

    /** Records a dataset the query resolved, and its data source. */
    public void addDataset(String dataset, String dataSource) {
        dataSourceByDataset.put(dataset, dataSource);
    }

    /** @return the datasets the query resolved */
    public Set<String> datasets() {
        return Set.copyOf(dataSourceByDataset.keySet());
    }

    /** @return the data sources of the datasets the query resolved */
    public Set<String> dataSources() {
        return Set.copyOf(dataSourceByDataset.values());
    }

    /**
     * Adds what a compute that failed did before it failed. A failure carries no {@link DriverCompletionInfo}, so this is where the
     * work of a query that failed or was cancelled is kept, to be reported with it. Each compute that fails adds its own work
     * once. Only the counters and the peak memory are kept. Not serialized.
     */
    public void addFailedWork(DriverCompletionInfo work) {
        DriverCompletionInfo counters = new DriverCompletionInfo(
            work.documentsFound(),
            work.valuesLoaded(),
            work.rowsEmitted(),
            work.bytesRead(),
            work.externalBytesRead(),
            work.readNanos(),
            work.readCpuNanos(),
            work.cpuNanos(),
            work.driverNanos(),
            work.searchLoad(),
            work.peakMemoryBytes(),
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
        failedWork.updateAndGet(accumulator -> accumulator == null ? new DriverCompletionInfo.AtomicAccumulator() : accumulator)
            .accumulate(counters);
    }

    /** What the query reads, or {@link QuerySourceCommand#UNKNOWN} if it failed before its sources were known. */
    public QuerySourceCommand sourceCommand() {
        return sourceCommand;
    }

    public void sourceCommand(QuerySourceCommand sourceCommand) {
        this.sourceCommand = sourceCommand;
    }

    /** @return the work added by {@link #addFailedWork}, which is nothing for a query that did not fail */
    public DriverCompletionInfo failedWork() {
        DriverCompletionInfo.AtomicAccumulator accumulator = failedWork.get();
        return accumulator == null ? DriverCompletionInfo.EMPTY : accumulator.finish();
    }

    /**
     * The snapshot every execution of the query reads, or {@code null} if each reads the latest version of its indices.
     */
    @Nullable
    public QuerySnapshot querySnapshot() {
        return querySnapshot;
    }

    public void querySnapshot(QuerySnapshot querySnapshot) {
        this.querySnapshot = querySnapshot;
    }

    /** Sets the cap on the CPU time of the query, in nanoseconds, or {@code -1} for none. Not serialized. */
    public void cpuCapNanos(long nanos) {
        this.cpuCapNanos = nanos;
    }

    /** @return the cap on the CPU time of the query in nanoseconds, or {@code -1} for none */
    public long cpuCapNanos() {
        return cpuCapNanos;
    }

    /**
     * Records that the query exceeded the cap on its CPU time. The first failure recorded stays: it is the one the client gets, so
     * that the error does not depend on which part of the query noticed first. Not serialized.
     */
    public void recordCpuCapExceeded(Exception failure) {
        cpuCapFailure.compareAndSet(null, failure);
    }

    /** @return the failure that recorded that the query exceeded the cap on its CPU time, or {@code null} */
    @Nullable
    public Exception cpuCapFailure() {
        return cpuCapFailure.get();
    }

    /**
     * Starts counting a phase of the query, such as the main query or one sub-plan, in {@link #cpuBaselineNanos}. {@code cpuNanos}
     * reads the CPU of the computes of the phase that have finished so far: the accumulator that every group and the coordinator's
     * drivers report to. Closing the result adds what the phase used to the total of the phases that are over, so that the CPU of a
     * phase stays in the query when the phase ends, and phases that overlap each count. The phase is moved from running to over
     * under one lock, so no reader counts it twice.
     */
    public Releasable trackPhaseCpu(LongSupplier cpuNanos) {
        synchronized (computeCpuLock) {
            runningPhasesCpuNanos.add(cpuNanos);
        }
        return new Releasable() {
            private boolean closed;

            @Override
            public void close() {
                synchronized (computeCpuLock) {
                    if (closed == false) {
                        closed = true;
                        runningPhasesCpuNanos.remove(cpuNanos);
                        overPhasesCpuNanos += cpuNanos.getAsLong();
                    }
                }
            }
        };
    }

    /**
     * Adds to the query the CPU of a compute that has finished and was not tracked as a phase with {@link #trackPhaseCpu}, such as
     * the step that merges the results of sub-plans. The CPU added must not be in any tracked phase, nor in the drivers of a watcher
     * that is still open, or it would be counted twice and a query under the cap could be cut.
     */
    public void addFinishedComputeCpuNanos(long cpuNanos) {
        synchronized (computeCpuLock) {
            overPhasesCpuNanos += cpuNanos;
        }
    }

    /**
     * The CPU of the query that a compute that is watched for the cap does not see in its own drivers: planning and split
     * discovery, which are known on the coordinator, and the computes that have finished. It is a lower bound of what the query
     * used so far. The finished computes are read first, as {@link QueryCpuCap.Watcher} requires.
     */
    public long cpuBaselineNanos() {
        long finished;
        synchronized (computeCpuLock) {
            finished = overPhasesCpuNanos;
            for (LongSupplier running : runningPhasesCpuNanos) {
                finished += running.getAsLong();
            }
        }
        return finished + queryProfile().planningCpuNanos() + queryProfile().splitDiscoveryCpuNanos();
    }

    /** @return the reservation installed for this query, or {@code null} when planning has nothing to charge */
    @Nullable
    public ExternalPlanningReservation externalPlanning() {
        return externalPlanning;
    }

    /**
     * Checks if a failure from a remote cluster should be skipped.
     * Must be used on coordinator only.
     *
     * @param clusterAlias to check if we should skip this cluster on failure
     * @return whether it's OK to skip the cluster on failure.
     * @throws NoSuchRemoteClusterException if clusterAlias is unknown to this node's RemoteClusterService
     */
    public boolean shouldSkipOnFailure(String clusterAlias) {
        if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(clusterAlias)) {
            // local cluster is not skippable for now
            return false;
        }
        if (writesInto) {
            // INTO would write the rows of the other clusters, and leave a destination that silently lacks the rows of this one.
            return false;
        }
        return skipOnFailurePredicate.test(clusterAlias);
    }

    public boolean isCrossClusterSearch() {
        return clusterInfo.size() > 1
            || clusterInfo.size() == 1 && clusterInfo.containsKey(RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY) == false;
    }

    /**
     * Is there any metadata to report in the response?
     * This is true on cross-cluster search with includeCCSMetadata=true or when there are partial failures.
     */
    public boolean hasMetadataToReport() {
        return includeExecutionMetadata == IncludeExecutionMetadata.ALWAYS && clusterInfo.isEmpty() == false
            || isCrossClusterSearch() && includeExecutionMetadata == IncludeExecutionMetadata.CCS_ONLY
            || (isPartial && clusterInfo.values().stream().anyMatch(c -> c.getFailures().isEmpty() == false));
    }

    /**
     * Forgets every cluster and the index expressions registered for them, so the clusters can be registered again from scratch.
     */
    public void clearClusters() {
        clusterInfo.clear();
        indexExpressionsByCluster.clear();
    }

    public Cluster getCluster(String clusterAlias) {
        return clusterInfo.get(clusterAlias);
    }

    public void capturePlanningClusterStatuses(Map<String, Cluster.Status> statuses) {
        planningClusterStatuses = Map.copyOf(statuses);
    }

    public void clearClustersReturningEvents() {
        clustersReturningEvents.clear();
    }

    public boolean hasPlanningClusterStatuses() {
        return planningClusterStatuses != null;
    }

    public Cluster.Status planningClusterStatus(String clusterAlias) {
        Map<String, Cluster.Status> snapshot = planningClusterStatuses;
        return snapshot == null ? null : snapshot.get(clusterAlias);
    }

    public void noteClusterReturnedEvents(String clusterAlias) {
        clustersReturningEvents.add(clusterAlias);
    }

    public boolean clusterReturnedEvents(String clusterAlias) {
        return clustersReturningEvents.contains(clusterAlias);
    }

    public Map<String, Cluster> getClusters() {
        return clusterInfo;
    }

    /**
     * This creates an initial Cluster object with indexExpression and skipUnavailable.
     */
    public void initCluster(String clusterAlias, String localCusterName, String indexExpression) {
        if (Strings.isNullOrBlank(indexExpression) == false) {
            indexExpressionsByCluster.computeIfAbsent(clusterAlias, k -> new CopyOnWriteArrayList<>()).add(indexExpression);
        }
        swapCluster(clusterAlias, (ca, previous) -> {
            var expr = indexExpression;
            if (previous != null) {
                expr = Strings.isNullOrBlank(indexExpression)
                    ? previous.getIndexExpression()
                    : previous.getIndexExpression() + "," + indexExpression;
            }
            var displayClusterAlias = Objects.equals(clusterAlias, RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) ? localCusterName : null;
            return new Cluster(clusterAlias, displayClusterAlias, expr);
        });
    }

    public void markClusterSearchTook(String clusterAlias) {
        clustersWithSearchTook.add(clusterAlias);
    }

    public boolean clusterReportsSearchTook(String clusterAlias) {
        return clustersWithSearchTook.contains(clusterAlias);
    }

    /**
     * Combines a branch's measured search time with the previous measured time for this cluster.
     * Call from within {@link #swapCluster} so its bookkeeping has the same ordering as the cluster updates.
     * A compute response supplies planning time; an EQL response does not.
     */
    public TimeValue accumulateClusterSearchTook(
        String alias,
        @Nullable TimeValue previous,
        TimeValue took,
        @Nullable TimeValue planningTook
    ) {
        long nanos = took.nanos();
        if (clustersWithSearchTook.add(alias) == false && previous != null) {
            nanos += previous.nanos();
        }
        if (planningTook != null && clustersWithPlanningTook.add(alias)) {
            nanos += planningTook.nanos();
        }
        return TimeValue.timeValueNanos(nanos);
    }

    /**
     * The index expressions registered for the cluster through {@link #initCluster}, one per source pattern, or the cluster's
     * joined {@link Cluster#getIndexExpression()} when none were registered on this instance (for example after deserialization).
     */
    public List<String> getIndexExpressions(String clusterAlias) {
        List<String> expressions = indexExpressionsByCluster.get(clusterAlias);
        if (expressions != null) {
            return List.copyOf(expressions);
        }
        Cluster cluster = clusterInfo.get(clusterAlias);
        return cluster == null || Strings.isNullOrBlank(cluster.getIndexExpression()) ? List.of() : List.of(cluster.getIndexExpression());
    }

    /**
     * Utility to swap a Cluster object. Guidelines for the remapping function:
     * <ul>
     * <li> The remapping function should return a new Cluster object to swap it for
     * the existing one.</li>
     * <li> If in the remapping function you decide to abort the swap you must return
     * the original Cluster object to keep the map unchanged.</li>
     * <li> Do not return {@code null}. If the remapping function returns {@code null},
     * the mapping is removed (or remains absent if initially absent).</li>
     * <li> If the remapping function itself throws an (unchecked) exception, the exception
     * is rethrown, and the current mapping is left unchanged. Throwing exception therefore
     * is OK, but it is generally discouraged.</li>
     * <li> The remapping function may be called multiple times in a CAS fashion underneath,
     * make sure that is safe to do so.</li>
     * </ul>
     * @param clusterAlias key with which the specified value is associated
     * @param remappingFunction function to swap the oldCluster to a newCluster
     * @return the new Cluster object
     */
    public Cluster swapCluster(String clusterAlias, BiFunction<String, Cluster, Cluster> remappingFunction) {
        return clusterInfo.compute(clusterAlias, (unused, oldCluster) -> {
            final Cluster newCluster = remappingFunction.apply(clusterAlias, oldCluster);
            if (newCluster != null && newCluster.isPartial()) {
                isPartial = true;
            }
            return newCluster;
        });
    }

    /**
     * Adds {@code incoming} shard counts onto {@code existing} when {@code accumulate} is true (FORK / UNION ALL / FROM-subquery branches
     * sharing one {@link EsqlExecutionInfo}); otherwise replaces them. Merge branches must add so the query-wide
     * {@link org.elasticsearch.xpack.esql.plugin.ComputeService#failIfAllShardsFailed} sees every branch's targets, not the last writer.
     */
    public static void applyShardCounts(
        Cluster.Builder builder,
        Cluster existing,
        int totalShards,
        int successfulShards,
        int skippedShards,
        int failedShards,
        boolean accumulate
    ) {
        if (accumulate) {
            builder.setTotalShards(zeroIfNull(existing.getTotalShards()) + totalShards)
                .setSuccessfulShards(zeroIfNull(existing.getSuccessfulShards()) + successfulShards)
                .setSkippedShards(zeroIfNull(existing.getSkippedShards()) + skippedShards)
                .setFailedShards(zeroIfNull(existing.getFailedShards()) + failedShards);
        } else {
            builder.setTotalShards(totalShards)
                .setSuccessfulShards(successfulShards)
                .setSkippedShards(skippedShards)
                .setFailedShards(failedShards);
        }
    }

    private static int zeroIfNull(Integer value) {
        return value == null ? 0 : value;
    }

    @Override
    public Iterator<? extends ToXContent> toXContentChunked(ToXContent.Params params) {
        // TODO remote this?
        if (clusterInfo.isEmpty()) {
            return Collections.emptyIterator();
        }
        if (includeExecutionMetadata == IncludeExecutionMetadata.NEVER) {
            // If includeCCSMetadata is false, the only reason we're here is partial failures, so just report them.
            return onlyFailuresToXContent();
        }
        Map<Cluster.Status, Integer> clusterStatuses = new EnumMap<>(Cluster.Status.class);
        for (Cluster info : clusterInfo.values()) {
            clusterStatuses.merge(info.getStatus(), 1, Integer::sum);
        }
        return Iterators.concat(
            ChunkedToXContentHelper.startObject(),
            ChunkedToXContentHelper.chunk(
                (b, p) -> b.field(TOTAL_FIELD.getPreferredName(), clusterInfo.size())
                    .field(SUCCESSFUL_FIELD.getPreferredName(), clusterStatuses.getOrDefault(Cluster.Status.SUCCESSFUL, 0))
                    .field(RUNNING_FIELD.getPreferredName(), clusterStatuses.getOrDefault(Cluster.Status.RUNNING, 0))
                    .field(SKIPPED_FIELD.getPreferredName(), clusterStatuses.getOrDefault(Cluster.Status.SKIPPED, 0))
                    .field(PARTIAL_FIELD.getPreferredName(), clusterStatuses.getOrDefault(Cluster.Status.PARTIAL, 0))
                    .field(FAILED_FIELD.getPreferredName(), clusterStatuses.getOrDefault(Cluster.Status.FAILED, 0))
            ),
            // each Cluster object defines its own field object name
            ChunkedToXContentHelper.object("details", clusterInfo.values().iterator()),
            ChunkedToXContentHelper.endObject()
        );
    }

    private Iterator<? extends ToXContent> onlyFailuresToXContent() {
        Iterator<Cluster> failuresIterator = clusterInfo.values().stream().filter(c -> (c.getFailures().isEmpty() == false)).iterator();
        if (failuresIterator.hasNext()) {
            return Iterators.concat(
                ChunkedToXContentHelper.startObject(),
                ChunkedToXContentHelper.object("details", failuresIterator),
                ChunkedToXContentHelper.endObject()
            );
        } else {
            return Collections.emptyIterator();
        }
    }

    /**
     * @param status the status you want to access
     * @return a stream of clusters with that status
     */
    public Stream<Cluster> getClusterStates(Cluster.Status status) {
        assert clusterInfo.isEmpty() == false : "ClusterMap in EsqlExecutionInfo must not be empty";
        return clusterInfo.values().stream().filter(cluster -> cluster.getStatus() == status);
    }

    public Stream<String> getRunningClusterAliases() {
        return getClusterStates(Cluster.Status.RUNNING).map(Cluster::getClusterAlias);
    }

    @Override
    public String toString() {
        return "EsqlExecutionInfo{" + "isPartial=" + isPartial + ", isStopped=" + isStopped + ", clusterInfo=" + clusterInfo + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        EsqlExecutionInfo that = (EsqlExecutionInfo) o;
        return Objects.equals(clusterInfo, that.clusterInfo);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clusterInfo);
    }

    public boolean isPartial() {
        return isPartial;
    }

    /**
     * Marks the overall result as partial directly, independent of the per-cluster status path used for
     * shard/node failures. This is required for pure external-source queries (e.g. {@code EXTERNAL "file://..."}),
     * which carry no {@code clusterInfo} entry to drive {@link #swapCluster} — so a lenient external read that
     * drops data (e.g. a {@code external_max_record_size} truncation under a non-strict {@code error_mode}) has no cluster
     * to flip. Sticky like the cluster-driven path: once partial, always partial.
     */
    public void markPartial() {
        isPartial = true;
    }

    public void markAsStopped() {
        isStopped = true;
    }

    public boolean isStopped() {
        return isStopped;
    }

    /**
     * Records that coordinator compute has started for this query. Sticky; later STOP must cut
     * live work instead of skipping a subsequent {@code execute()} with an empty result.
     */
    public void markComputeStarted() {
        computeStarted = true;
    }

    public boolean hasComputeStarted() {
        return computeStarted;
    }

    /**
     * Registers a hook that {@link #runStopHooks()} fires when the user requests async STOP for this query.
     * The hook should return {@code true} only on the transition from running to finishing — see
     * {@link #stopHooks} for the rationale.
     * <p>
     * If {@link #markAsStopped()} has already run, the hook is invoked immediately. STOP is a one-shot
     * broadcast of the hooks registered at that moment; a driver that starts afterwards would otherwise
     * never learn the query was stopped. A {@code true} from that immediate call is sticky on
     * {@link #runStopHooks()} so STOP still observes the cut if it races after this registration.
     */
    public void addStopHook(BooleanSupplier hook) {
        stopHooks.add(hook);
        if (isStopped && hook.getAsBoolean()) {
            stopCutLiveWork = true;
            // STOP may already have sampled {@link #runStopHooks()}; is_partial is sticky so the
            // cut is still visible on the response.
            markPartial();
        }
    }

    /**
     * Atomically appends a phase's stop hooks so all of its drivers become visible together. If
     * {@link #markAsStopped()} has already run, every hook is invoked immediately and any cut is
     * recorded as in {@link #addStopHook(BooleanSupplier)}.
     */
    public void addStopHooks(Collection<BooleanSupplier> hooks) {
        if (hooks.isEmpty()) {
            return;
        }
        stopHooks.addAll(hooks);
        if (isStopped) {
            boolean anyCut = false;
            for (BooleanSupplier hook : hooks) {
                anyCut |= hook.getAsBoolean();
            }
            if (anyCut) {
                stopCutLiveWork = true;
                markPartial();
            }
        }
    }

    boolean hasStopHooks() {
        return stopHooks.isEmpty() == false;
    }

    /**
     * Removes a previously-registered stop hook. Callers register per-phase hooks (e.g. one per driver
     * in a {@code ComputeService.runCompute} invocation) and must invoke this on phase completion so
     * the async task's stop-hook list doesn't retain references to closed drivers/contexts for the
     * whole task lifetime — coordinator reductions and subplans invoke {@code runCompute} multiple
     * times under the same task, and cleared hooks would otherwise no-op but keep the driver-graph
     * reachable. Uses reference equality via {@link java.util.List#remove(Object)}, so callers must
     * pass the exact same {@link BooleanSupplier} instance previously registered.
     */
    public void removeStopHook(BooleanSupplier hook) {
        stopHooks.remove(hook);
    }

    /**
     * Fires all registered stop hooks and returns {@code true} if at least one hook reported that it cut a
     * live unit of work, in which case STOP truncated the query and the response is {@link #markPartial marked partial};
     * otherwise STOP merely raced with natural completion (and the response is honestly complete).
     * <p>
     * No wrapping try/catch here: today's hooks are {@code Driver::runStopHooks} which delegates to
     * {@link org.elasticsearch.compute.operator.DriverContext#runStopHooks()}, and that already isolates
     * per-hook failures so one misbehaving operator can't sink the STOP response. Any exception escaping
     * this loop is a bug in a caller (added a hook that doesn't respect the contract) and should surface
     * loudly.
     */
    public boolean runStopHooks() {
        boolean anyCut = stopCutLiveWork;
        for (BooleanSupplier hook : stopHooks) {
            anyCut |= hook.getAsBoolean();
        }
        if (anyCut) {
            stopCutLiveWork = true;
            // marked here, as addStopHook does, not by the caller later: the cut driver may complete the query meanwhile.
            // It still follows the cut, so the window is narrowed, not closed.
            markPartial();
        }
        // Re-read after the loop: a concurrent {@link #addStopHook} can consume a one-shot
        // transition and set the sticky bit after the snapshot above.
        return anyCut || stopCutLiveWork;
    }

    public void clusterInfoInitializing(boolean clusterInfoInitializing) {
        this.clusterInfoInitializing = clusterInfoInitializing;
    }

    public boolean isMainPlan() {
        return inSubplan == false;
    }

    public void startSubPlans(boolean isSubqueryJoin) {
        this.inSubplan = true;
        this.isSubqueryJoinSubPlan = isSubqueryJoin;
    }

    public boolean isSubqueryJoinSubPlan() {
        return isSubqueryJoinSubPlan;
    }

    public void finishSubPlans() {
        this.inSubplan = false;
        this.isSubqueryJoinSubPlan = false;
    }

    /**
     * Represents the search metadata about a particular cluster involved in a cross-cluster search.
     * The Cluster object can represent either the local cluster or a remote cluster.
     * For the local cluster, clusterAlias should be specified as RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.
     * Its XContent is put into the "details" section the "_clusters" entry in the REST query response.
     * This is an immutable class, so updates made during the search progress (especially important for async
     * CCS searches) must be done by replacing the Cluster object with a new one.
     */
    public static class Cluster implements ToXContentFragment, Writeable {
        public static final ParseField INDICES_FIELD = new ParseField("indices");
        public static final ParseField STATUS_FIELD = new ParseField("status");
        public static final ParseField TOOK = new ParseField("took");

        private final String clusterAlias;
        @Nullable
        private final String displayClusterAlias;
        private final String indexExpression; // original index expression from the user for this cluster
        private final Cluster.Status status;
        private final Integer totalShards;
        private final Integer successfulShards;
        private final Integer skippedShards;
        private final Integer failedShards;
        private final List<ShardSearchFailure> failures;
        private final TimeValue took;  // search latency for this cluster sub-search

        /**
         * Marks the status of a Cluster search involved in a Cross-Cluster search.
         */
        public enum Status {
            RUNNING,     // still running
            SUCCESSFUL,  // all shards completed search
            PARTIAL,     // only some shards completed the search, partial results from cluster
            SKIPPED,     // entire cluster was skipped
            FAILED;      // search was failed due to errors on this cluster

            @Override
            public String toString() {
                return this.name().toLowerCase(Locale.ROOT);
            }
        }

        /**
         * Create a Cluster object representing the initial RUNNING state of a Cluster.
         *
         * @param clusterAlias clusterAlias as defined in the remote cluster settings or RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY
         *                     for the local cluster
         * @param indexExpression the original (not resolved/concrete) indices expression provided for this cluster.
         */
        public Cluster(String clusterAlias, String displayClusterAlias, String indexExpression) {
            this(clusterAlias, displayClusterAlias, indexExpression, Cluster.Status.RUNNING, null, null, null, null, null, null);
        }

        /**
         * Create a Cluster with a new Status other than the default of RUNNING.
         * @param clusterAlias clusterAlias as defined in the remote cluster settings or RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY
         *                     for the local cluster
         * @param indexExpression the original (not resolved/concrete) indices expression provided for this cluster.
         * @param status current status of the search on this Cluster
         */
        public Cluster(
            String clusterAlias,
            String displayClusterAlias,
            String indexExpression,
            Cluster.Status status,
            Integer totalShards,
            Integer successfulShards,
            Integer skippedShards,
            Integer failedShards,
            List<ShardSearchFailure> failures,
            TimeValue took
        ) {
            assert clusterAlias != null : "clusterAlias cannot be null";
            assert indexExpression != null : "indexExpression of Cluster cannot be null";
            assert status != null : "status of Cluster cannot be null";
            this.clusterAlias = clusterAlias;
            this.displayClusterAlias = displayClusterAlias;
            this.indexExpression = indexExpression;
            this.status = status;
            this.totalShards = totalShards;
            this.successfulShards = successfulShards;
            this.skippedShards = skippedShards;
            this.failedShards = failedShards;
            this.failures = failures == null ? Collections.emptyList() : failures;
            this.took = took;
        }

        public Cluster(StreamInput in) throws IOException {
            this.clusterAlias = in.readString();
            this.displayClusterAlias = in.getTransportVersion().supports(EXECUTION_CLUSTER_NAME_VERSION) ? in.readOptionalString() : null;
            this.indexExpression = in.readString();
            this.status = Cluster.Status.valueOf(in.readString().toUpperCase(Locale.ROOT));
            this.totalShards = in.readOptionalInt();
            this.successfulShards = in.readOptionalInt();
            this.skippedShards = in.readOptionalInt();
            this.failedShards = in.readOptionalInt();
            this.took = in.readOptionalTimeValue();
            if (in.getTransportVersion().supports(EXECUTION_DROP_SKIP_UNAVAILABLE_VERSION) == false) {
                in.readBoolean();
            }
            this.failures = Collections.unmodifiableList(in.readCollectionAsList(ShardSearchFailure::readShardSearchFailure));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(clusterAlias);
            if (out.getTransportVersion().supports(EXECUTION_CLUSTER_NAME_VERSION)) {
                out.writeOptionalString(displayClusterAlias);
            }
            out.writeString(indexExpression);
            out.writeString(status.toString());
            out.writeOptionalInt(totalShards);
            out.writeOptionalInt(successfulShards);
            out.writeOptionalInt(skippedShards);
            out.writeOptionalInt(failedShards);
            out.writeOptionalTimeValue(took);
            if (out.getTransportVersion().supports(EXECUTION_DROP_SKIP_UNAVAILABLE_VERSION) == false) {
                out.writeBoolean(false);
            }
            out.writeCollection(failures);
        }

        /**
         * Since the Cluster object is immutable, use this Builder class to create
         * a new Cluster object using the "copyFrom" Cluster passed in and set only
         * changed values.
         *
         * Since the clusterAlias, indexExpression and skipUnavailable fields are
         * never changed once set, this Builder provides no setter method for them.
         * All other fields can be set and override the value in the "copyFrom" Cluster.
         */
        public static class Builder {
            private Cluster.Status status;
            private Integer totalShards;
            private Integer successfulShards;
            private Integer skippedShards;
            private Integer failedShards;
            private List<ShardSearchFailure> failures;
            private TimeValue took;
            private final Cluster original;

            public Builder(Cluster copyFrom) {
                this.original = copyFrom;
            }

            /**
             * @return new Cluster object using the new values passed in via setters
             *         or the values in the "copyFrom" Cluster object set in the
             *         Builder constructor.
             */
            public Cluster build() {
                return new Cluster(
                    original.getClusterAlias(),
                    original.getDisplayClusterAlias(),
                    original.getIndexExpression(),
                    status != null ? status : original.getStatus(),
                    totalShards != null ? totalShards : original.getTotalShards(),
                    successfulShards != null ? successfulShards : original.getSuccessfulShards(),
                    skippedShards != null ? skippedShards : original.getSkippedShards(),
                    failedShards != null ? failedShards : original.getFailedShards(),
                    failures != null ? failures : original.getFailures(),
                    took != null ? took : original.getTook()
                );
            }

            public Cluster.Builder setStatus(Cluster.Status status) {
                this.status = status;
                return this;
            }

            public Cluster.Builder setTotalShards(int totalShards) {
                this.totalShards = totalShards;
                return this;
            }

            public Cluster.Builder setSuccessfulShards(int successfulShards) {
                this.successfulShards = successfulShards;
                return this;
            }

            public Cluster.Builder setSkippedShards(int skippedShards) {
                this.skippedShards = skippedShards;
                return this;
            }

            public Cluster.Builder setFailedShards(int failedShards) {
                this.failedShards = failedShards;
                return this;
            }

            public Cluster.Builder addFailures(List<ShardSearchFailure> failures) {
                if (failures.isEmpty()) {
                    return this;
                }
                if (this.failures == null) {
                    this.failures = new ArrayList<>(original.failures);
                }
                this.failures.addAll(failures);
                return this;
            }

            public Cluster.Builder setTook(TimeValue took) {
                this.took = took;
                return this;
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(displayClusterAlias != null ? displayClusterAlias : clusterAlias);
            {
                builder.field(STATUS_FIELD.getPreferredName(), getStatus().toString());
                builder.field(INDICES_FIELD.getPreferredName(), indexExpression);
                if (took != null && status != Status.RUNNING) {
                    builder.field(TOOK.getPreferredName(), took.millis());
                }
                if (totalShards != null) {
                    builder.startObject(RestActions._SHARDS_FIELD.getPreferredName());
                    builder.field(RestActions.TOTAL_FIELD.getPreferredName(), totalShards);
                    if (successfulShards != null) {
                        builder.field(RestActions.SUCCESSFUL_FIELD.getPreferredName(), successfulShards);
                    }
                    if (skippedShards != null) {
                        builder.field(RestActions.SKIPPED_FIELD.getPreferredName(), skippedShards);
                    }
                    if (failedShards != null) {
                        builder.field(RestActions.FAILED_FIELD.getPreferredName(), failedShards);
                    }
                    builder.endObject();
                }
                if (failures != null && failures.size() > 0) {
                    builder.startArray(RestActions.FAILURES_FIELD.getPreferredName());
                    for (ShardSearchFailure failure : failures) {
                        failure.toXContent(builder, params);
                    }
                    builder.endArray();
                }
            }
            builder.endObject();
            return builder;
        }

        @Override
        public boolean isFragment() {
            return ToXContentFragment.super.isFragment();
        }

        public String getClusterAlias() {
            return clusterAlias;
        }

        public String getDisplayClusterAlias() {
            return displayClusterAlias;
        }

        public String getIndexExpression() {
            return indexExpression;
        }

        public String getQualifiedIndexExpression() {
            if (Objects.equals(clusterAlias, RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)) {
                return indexExpression;
            }
            return Stream.of(Strings.splitStringByCommaToArray(indexExpression))
                .map(pattern -> RemoteClusterAware.buildRemoteIndexName(clusterAlias, pattern))
                .collect(joining(","));
        }

        public Cluster.Status getStatus() {
            return status;
        }

        public TimeValue getTook() {
            return took;
        }

        public Integer getTotalShards() {
            return totalShards;
        }

        public Integer getSuccessfulShards() {
            return successfulShards;
        }

        public Integer getSkippedShards() {
            return skippedShards;
        }

        public Integer getFailedShards() {
            return failedShards;
        }

        public List<ShardSearchFailure> getFailures() {
            return failures;
        }

        boolean isPartial() {
            return status == Status.PARTIAL || status == Status.SKIPPED || (failedShards != null && failedShards > 0);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Cluster cluster = (Cluster) o;
            return Objects.equals(clusterAlias, cluster.clusterAlias)
                && Objects.equals(displayClusterAlias, cluster.displayClusterAlias)
                && Objects.equals(indexExpression, cluster.indexExpression)
                && status == cluster.status
                && Objects.equals(totalShards, cluster.totalShards)
                && Objects.equals(successfulShards, cluster.successfulShards)
                && Objects.equals(skippedShards, cluster.skippedShards)
                && Objects.equals(failedShards, cluster.failedShards)
                && Objects.equals(took, cluster.took);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                clusterAlias,
                displayClusterAlias,
                indexExpression,
                status,
                totalShards,
                successfulShards,
                skippedShards,
                failedShards,
                took
            );
        }

        @Override
        public String toString() {
            return "Cluster{"
                + "alias='"
                + clusterAlias
                + '\''
                + ", status="
                + status
                + ", totalShards="
                + totalShards
                + ", successfulShards="
                + successfulShards
                + ", skippedShards="
                + skippedShards
                + ", failedShards="
                + failedShards
                + ", took="
                + took
                + ", indexExpression='"
                + indexExpression
                + "'}";
        }
    }
}
