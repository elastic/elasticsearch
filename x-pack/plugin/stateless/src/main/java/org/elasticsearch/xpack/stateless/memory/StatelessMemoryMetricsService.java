/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.memory;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterInfoSimulator;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.EstimatedHeapUsageStats;
import org.elasticsearch.cluster.NodeHeapEstimates;
import org.elasticsearch.cluster.NodeHeapUsageCalculator;
import org.elasticsearch.cluster.NotMasterException;
import org.elasticsearch.cluster.ShardAndIndexHeapUsage;
import org.elasticsearch.cluster.ShardHeapUsageEstimates;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.AutoscalingMissedIndicesUpdateException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.ml.inference.IngestModelMemoryProvider;
import org.elasticsearch.xpack.stateless.MetricQuality;
import org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageAllocationDecider;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.elasticsearch.indices.ShardLimitValidator.SETTING_CLUSTER_MAX_SHARDS_PER_NODE;
import static org.elasticsearch.xpack.stateless.memory.ShardMappingSize.UNDEFINED_SHARD_MEMORY_OVERHEAD_BYTES;

/**
 * Core memory metrics tracking service for stateless clusters. Tracks per-shard memory metrics
 * and provides per-node and per-shard heap usage estimates. This class lives in the self-managed
 * stateless module (primarily to support the heap-based allocation via {@link StatelessHeapUsageReader}) and is used by both
 * self-managed and serverless stateless deployments.
 */
public class StatelessMemoryMetricsService implements ClusterStateApplier {

    private static final Logger logger = LogManager.getLogger(StatelessMemoryMetricsService.class);

    public static final TimeValue DEFAULT_INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_VALIDITY = TimeValue.timeValueMinutes(2);
    public static final Setting<TimeValue> INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_VALIDITY_SETTING = Setting.timeSetting(
        "memory_metrics.indexing_operations_memory_requirements.validity",
        // Ensure that we give enough time to the controller to react to memory requirements for rejected operations
        // but at the same time avoid scaling up for too long due to a single operation that was rejected.
        DEFAULT_INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_VALIDITY,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    public static final Setting<Boolean> INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_ENABLED_SETTING = Setting.boolSetting(
        "memory_metrics.indexing_operations_memory_requirements.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    // For the adaptive method, default to add an additional overhead of 50% of the estimate
    public static final Setting<RatioValue> ADAPTIVE_EXTRA_OVERHEAD_SETTING = Setting.ratioSetting(
        "memory_metrics.adaptive_extra_overhead",
        RatioValue.ofPercent(50),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    /**
     * This feature enables the calculation of a minimum threshold for adaptive shard memory estimation,
     * derived from StatelessMemoryMetricsService#MAX_HEAP_SIZE and ShardLimitValidator#SETTING_CLUSTER_MAX_SHARDS_PER_NODE.
     * As the shard count increases, this threshold drives automatic cluster sizing to accommodate the additional memory requirements.
     * The threshold is applied only when generating estimates for autoscaling. Per-shard estimates used by allocation,
     * the heap monitor, and the recovery gate stay at the unfloored value. This prevents an artificial floor blocking
     * shard movements when the shards would actually fit on the nodes that are available.
     */
    public static final Setting<Boolean> ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING = Setting.boolSetting(
        "memory_metrics.adaptive_min_threshold.enabled",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    /**
     * Two methods to estimate the memory usage of IndexShard instances:
     * 1. Fixed Method: Assigns a default value of 6MB per shard. This method may overestimate memory usage for shards with minimal data
     * and underestimate it for shards with many segments and fields.
     * 2. Adaptive Method: Estimates memory usage based on the actual number of segments and fields in segments. While generally more
     * accurate, this method can still occasionally overestimate or underestimate memory usage.
     * <p>
     * By default, the Fixed Method is used. To switch to the Adaptive Method, explicitly set
     * the `memory_metrics.shard_memory_overhead` setting to -1.
     */
    public static final ByteSizeValue FIXED_SHARD_MEMORY_OVERHEAD_DEFAULT = ByteSizeValue.ofMb(6);
    public static final Setting<ByteSizeValue> FIXED_SHARD_MEMORY_OVERHEAD_SETTING = Setting.byteSizeSetting(
        "memory_metrics.shard_memory_overhead",
        FIXED_SHARD_MEMORY_OVERHEAD_DEFAULT,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    // Enables the use of custom shard memory overhead values reported by nodes when calculating memory usage estimates.
    public static final Setting<Boolean> SELF_REPORTED_SHARD_MEMORY_OVERHEAD_ENABLED_SETTING = Setting.boolSetting(
        "memory_metrics.self_reported_shard_memory_overhead.enabled",
        false,
        Setting.Property.NodeScope
    );
    public static final Setting<Boolean> MERGE_MEMORY_ESTIMATE_ENABLED_SETTING = Setting.boolSetting(
        "memory_metrics.merge_memory_estimate.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    /// How long a newly elected master holds back its shard heap estimates while it waits for index nodes to report the primaries that
    /// were started when it was elected (see [#addInitialHeapUsageShardReportsListener]). Without the wait, the first `ClusterInfo`
    /// after a failover carries placeholder estimates for every shard until the next `cluster.info.update.interval`, and allocation acts
    /// on them. Every other `ClusterInfo` metric waits with the heap estimates, so the maximum stays below the default
    /// `cluster.info.update.timeout`. `0` disables the wait.
    public static final Setting<TimeValue> INITIAL_HEAP_USAGE_SHARD_REPORTS_TIMEOUT_SETTING = Setting.timeSetting(
        "memory_metrics.initial_heap_usage_shard_reports.timeout",
        TimeValue.timeValueSeconds(2),
        TimeValue.ZERO,
        TimeValue.timeValueSeconds(10),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    // We clean up a node's reported max merge when the node leaves the cluster. In order to ensure a node's reported max merges are
    // consumed in the correct sequence, we rely on keeping a sequence no of the last reported value to be able to reject out of order
    // publications for that node. Instead of removing the last known publication immediately when a node leaves the cluster, we wait for
    // the interval specified below and remove it if the node doesn't come back.
    public static final TimeValue DEFAULT_REMOVED_NODE_MERGE_MEMORY_ESTIMATION_VALIDITY = TimeValue.timeValueMinutes(1);

    // Based on {@code org.elasticsearch.server.cli.MachineDependentHeap}
    public static final long MAX_HEAP_SIZE = ByteSizeUnit.GB.toBytes(31);

    private volatile ByteSizeValue fixedShardMemoryOverhead;
    private final ClusterService clusterService;
    private final boolean selfReportedShardMemoryOverheadEnabled;

    /**
     * Fixed per-index heap overhead used by {@link #getNodeBaseHeapEstimateInBytes(int)} (legacy node-base estimate).
     * The object-size estimate from {@link #getIndexMetadataEstimatedHeapBytes()} is approximate
     * and expected to be lower than {@code INDEX_MEMORY_OVERHEAD} per index for typical index metadata.
     */
    // visible for testing
    public static final long INDEX_MEMORY_OVERHEAD = ByteSizeValue.ofKb(350).getBytes();

    /**
     * See:
     * https://www.elastic.co/guide/en/elasticsearch/reference/current/size-your-shards.html#_consider_additional_heap_overheads
     * for the origin of this.
     */
    public static final long WORKLOAD_MEMORY_OVERHEAD = ByteSizeValue.ofMb(500).getBytes();
    // Mutable copy used by setWorkloadMemoryOverheadOverrideForTesting; equal to WORKLOAD_MEMORY_OVERHEAD at runtime.
    private volatile long workloadMemoryOverhead = WORKLOAD_MEMORY_OVERHEAD;

    private volatile boolean initialized = false;
    /**
     * Master-only state. Two independent things update this map:
     * <ul>
     *     <li>{@link #applyClusterState} owns the keys: it creates an uninitialized entry when a shard is created, removes entries on
     *     index delete, and marks entries {@link MetricQuality#MINIMUM} on mapping changes or shard relocation.</li>
     *     <li>{@link #updateShardsMappingSize} owns the values: it's called by the master-side transport handler for
     *     {@link ShardMappingSize} publications that originate on index nodes in {@link ShardsMappingSizeCollector}, one network hop
     *     away, not a direct call from that class.</li>
     * </ul>
     */
    private final Map<ShardId, ShardMemoryMetrics> shardMemoryMetrics = new ConcurrentHashMap<>();
    private final ExpiringLongValue indexingOperationsHeapMemoryRequirements = new ExpiringLongValue();
    private final ExpiringLongValue largestIndexingOperation = new ExpiringLongValue();

    private final LongSupplier relativeTimeInNanosSupplier;
    private volatile boolean indexingOperationsMemoryMetricsEnabled;
    private volatile TimeValue indexingOperationsMemoryMetricsValidityDuration;

    /** Whenever {@link #getPerNodeMemoryMetrics} is called, this value is updated. */
    private volatile long lastMaxTotalPostingsInMemoryBytes = 0;

    private volatile long clusterStateVersion = ClusterState.UNKNOWN_VERSION;
    private volatile boolean mergeMemoryEstimateEnabled;
    private volatile double adaptiveExtraOverheadRatio;
    private final Map<String, ShardMergeMemoryEstimatePublication> maxShardMergeMemoryEstimatePerNode = new ConcurrentHashMap<>();
    protected volatile int shardLimitPerNode;
    protected volatile boolean adaptiveShardMemoryEstimationMinThresholdEnabled;
    private volatile TimeValue initialHeapUsageShardReportsTimeout;
    /// Set by [#applyClusterState] when this node becomes master with started primaries, cleared once they have all reported, the
    /// wait times out, or this node stops being master.
    private final AtomicReference<InitialHeapUsageShardReportsTracker> initialHeapUsageShardReportsTracker = new AtomicReference<>();

    @SuppressWarnings("this-escape")
    public StatelessMemoryMetricsService(LongSupplier relativeTimeInNanosSupplier, ClusterService clusterService) {
        this.relativeTimeInNanosSupplier = relativeTimeInNanosSupplier;
        this.clusterService = clusterService;
        final ClusterSettings clusterSettings = clusterService.getClusterSettings();
        this.selfReportedShardMemoryOverheadEnabled = clusterSettings.get(SELF_REPORTED_SHARD_MEMORY_OVERHEAD_ENABLED_SETTING);
        clusterSettings.initializeAndWatch(
            INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_ENABLED_SETTING,
            value -> indexingOperationsMemoryMetricsEnabled = value
        );
        clusterSettings.initializeAndWatch(
            INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_VALIDITY_SETTING,
            value -> indexingOperationsMemoryMetricsValidityDuration = value
        );

        clusterSettings.initializeAndWatch(FIXED_SHARD_MEMORY_OVERHEAD_SETTING, value -> fixedShardMemoryOverhead = value);
        clusterSettings.initializeAndWatch(MERGE_MEMORY_ESTIMATE_ENABLED_SETTING, value -> mergeMemoryEstimateEnabled = value);
        clusterSettings.initializeAndWatch(ADAPTIVE_EXTRA_OVERHEAD_SETTING, value -> adaptiveExtraOverheadRatio = value.getAsRatio());
        clusterSettings.initializeAndWatch(SETTING_CLUSTER_MAX_SHARDS_PER_NODE, value -> shardLimitPerNode = value);
        clusterSettings.initializeAndWatch(
            ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING,
            value -> adaptiveShardMemoryEstimationMinThresholdEnabled = value
        );
        clusterSettings.initializeAndWatch(
            INITIAL_HEAP_USAGE_SHARD_REPORTS_TIMEOUT_SETTING,
            value -> initialHeapUsageShardReportsTimeout = value
        );
    }

    /**
     * Estimate the heap usage for each indexing node in the cluster
     * <ul>
     *  <li>Nodes are attributed the heap usage of all shards currently allocated to them in the
     *      {@link org.elasticsearch.cluster.routing.RoutingNodes}</li>
     *  <li>Relocating shards are accounted for on the source and target node</li>
     *  <li>Any shard missing {@link ShardMemoryMetrics} is given a default (non-zero) estimate</li>
     *  <li>Every indexing node is charged the cluster-wide ingest-model heap from {@link IngestModelMemoryProvider},
     *      because each indexing node loads every referenced model</li>
     * </ul>
     * Called by {@link StatelessHeapUsageReader#collectEstimatedHeapUsage}, the node-level entry point into this service, whose results
     * reach {@link org.elasticsearch.cluster.ClusterInfo#getNodeHeapMetrics()} and are read from there by
     * {@link org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageAllocationDecider} and
     * {@link org.elasticsearch.xpack.stateless.allocation.EstimatedHeapUsageMonitor}.
     * <p>
     * Does not apply {@link #getAdaptiveShardMemoryEstimationMinThreshold(int)}. That floor is applied only by
     * {@link #aggregateShardMetrics} for autoscaling tier totals.
     *
     * @param clusterState The cluster state used to determine which shard is where
     * @return A map of node id to node-heap-estimate objects
     */
    public Map<String, NodeHeapEstimates> getPerNodeMemoryMetrics(ClusterState clusterState) {
        return getPerNodeMemoryMetrics(clusterState, getShardHeapUsageEstimates());
    }

    private Map<String, NodeHeapEstimates> getPerNodeMemoryMetrics(
        ClusterState clusterState,
        ShardHeapUsageEstimates shardHeapUsageEstimates
    ) {
        final long nonShardHeapUsage = Math.addExact(
            Math.addExact(
                getNodeBaseHeapEstimateInBytes(clusterState.metadata().getTotalNumberOfIndices()),
                minimumRequiredHeapForAcceptingLargeIndexingOps()
            ),
            Math.addExact(mergeMemoryEstimation(), ingestModelHeapBytes())
        );
        final var calculated = NodeHeapUsageCalculator.calculateForRoutingNodes(clusterState, nonShardHeapUsage, shardHeapUsageEstimates);
        lastMaxTotalPostingsInMemoryBytes = calculated.maxPostingsHeapUsage(); // Tracked for testing purposes
        return calculated.nodeHeapEstimates();
    }

    /**
     * Computes node and shard heap usage estimates from the same snapshot of shard memory metrics.
     */
    public EstimatedHeapUsageStats getEstimatedHeapUsageStats(ClusterState clusterState) {
        final var shardHeapUsageEstimates = getShardHeapUsageEstimates();
        return new EstimatedHeapUsageStats(getPerNodeMemoryMetrics(clusterState, shardHeapUsageEstimates), shardHeapUsageEstimates);
    }

    /**
     * Estimated heap used by index metadata objects in the current cluster state. This is an approximate
     * {@link org.apache.lucene.util.Accountable} walk (not measured RSS): shared {@link MappingMetadata}
     * instances are counted once, some fields are omitted, and interned settings strings are not attributed per index.
     * <p>
     * Expected to be lower than {@link #INDEX_MEMORY_OVERHEAD} times the index count for typical metadata;
     * callers that previously used the fixed overhead should treat this as a reduction, not a drop-in for
     * absolute heap accounting.
     *
     * @return estimated heap used by index metadata objects in the current cluster state, or -1 if the cluster state is not available
     */
    public long getIndexMetadataEstimatedHeapBytes() {
        if (clusterService.lifecycleState() == Lifecycle.State.STARTED) {
            return estimateIndexMetadataHeapBytes(clusterService.state().metadata());
        }
        return -1;
    }

    /**
     * The indexing node-level base heap estimate: a per-index overhead for every index in the cluster plus the workload overhead.
     */
    public long getNodeBaseHeapEstimateInBytes(int totalIndices) {
        return INDEX_MEMORY_OVERHEAD * totalIndices + workloadMemoryOverhead;
    }

    /**
     * Estimates the heap usage of a node hosting exactly the given shards.
     *
     * @param totalIndices              total indices in the cluster, per the caller's cluster-state view
     * @param largeIndexingOpsHeapBytes heap needed for recently rejected large indexing ops — not resident heap; local callers pass 0
     * @param mergeMemoryEstimateBytes  pending-merge heap estimate; a future supplier must stay at or below the master's value
     * @param ingestModelHeapBytes      heap required to load ingest trained models
     * @param shardMappingSizes         the hosted shards' sizes
     * @return the node's estimated heap usage. Shard heap does not include
     * {@link #getAdaptiveShardMemoryEstimationMinThreshold(int)} as that floor is applied only by
     * {@link #aggregateShardMetrics} for autoscaling tier totals.
     */
    public NodeHeapEstimates estimateNodeHeapUsage(
        DiscoveryNode localNode,
        int totalIndices,
        long largeIndexingOpsHeapBytes,
        long mergeMemoryEstimateBytes,
        long ingestModelHeapBytes,
        Map<ShardId, ShardMappingSize> shardMappingSizes
    ) {
        assert localNode.getRoles().contains(DiscoveryNodeRole.INDEX_ROLE) : "This should only ever be called for indexing nodes";
        final long nowNanos = relativeTimeInNanos();
        final long nodeBaseHeapEstimateInBytes = getNodeBaseHeapEstimateInBytes(totalIndices);
        final ShardHeapEstimator estimator = createShardHeapEstimator();
        final Map<ShardId, ShardAndIndexHeapUsage> shardHeapUsages = new HashMap<>();
        shardMappingSizes.forEach(
            (shardId, size) -> shardHeapUsages.put(
                shardId,
                estimator.computeShardHeapUsage(ShardMemoryMetrics.fromShardMappingSize(size, nowNanos))
            )
        );
        final long nonShardHeapUsage = Math.addExact(
            Math.addExact(nodeBaseHeapEstimateInBytes, largeIndexingOpsHeapBytes),
            Math.addExact(mergeMemoryEstimateBytes, ingestModelHeapBytes)
        );
        return NodeHeapUsageCalculator.calculateForShardEstimates(
            nonShardHeapUsage,
            new ShardHeapUsageEstimates(shardHeapUsages, ShardAndIndexHeapUsage.ZERO)
        );
    }

    // Visible for testing
    public void setWorkloadMemoryOverheadOverrideForTesting(long val) {
        workloadMemoryOverhead = val;
    }

    /**
     * JVM heap required to load trained models referenced by ingest pipelines.
     * The master populates {@link IngestModelMemoryProvider}, but when the ML plugin is absent, 0 bytes are reported
     */
    private static long ingestModelHeapBytes() {
        return IngestModelMemoryProvider.getInstance().getRequiredHeapBytes().heapBytes();
    }

    public long minimumRequiredHeapForAcceptingLargeIndexingOps() {
        if (indexingOperationsMemoryMetricsEnabled == false) {
            return 0;
        }
        return indexingOperationsHeapMemoryRequirements.valueIfValid(relativeTimeInNanos(), 0L);
    }

    public long largestRecentIndexingOpSize() {
        if (indexingOperationsMemoryMetricsEnabled == false) {
            return 0;
        }
        return largestIndexingOperation.valueIfValid(relativeTimeInNanos(), 0L);
    }

    public long mergeMemoryEstimation() {
        if (mergeMemoryEstimateEnabled == false) {
            return 0;
        }
        // Clean up
        var publicationIterator = maxShardMergeMemoryEstimatePerNode.entrySet().iterator();
        var validityNanos = DEFAULT_REMOVED_NODE_MERGE_MEMORY_ESTIMATION_VALIDITY.nanos();
        long now = relativeTimeInNanos();
        while (publicationIterator.hasNext()) {
            var publication = publicationIterator.next();
            if (publication.getValue().hasNodeLeft()) {
                var nodeLeftTimestamp = publication.getValue().nodeLeftTimestampNanos();
                if (now >= nodeLeftTimestamp + validityNanos) {
                    publicationIterator.remove();
                }
            }
        }
        return maxShardMergeMemoryEstimatePerNode.values().stream().mapToLong(e -> e.estimate.estimateInBytes()).max().orElse(0L);
    }

    // Accessible for testing.
    ByteSizeValue getFixedShardMemoryOverhead() {
        return fixedShardMemoryOverhead;
    }

    // Accessible for testing.
    long getLastMaxTotalPostingsInMemoryBytes() {
        return lastMaxTotalPostingsInMemoryBytes;
    }

    public boolean isSelfReportedShardMemoryOverheadEnabled() {
        return selfReportedShardMemoryOverheadEnabled;
    }

    /**
     * The adaptive per-shard floor for the given index count: an equal share of the largest node's post-base heap.
     * Applied only when {@link #ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING} is set.
     */
    public long getAdaptiveShardMemoryEstimationMinThreshold(int totalIndices) {
        return (MAX_HEAP_SIZE - getNodeBaseHeapEstimateInBytes(totalIndices)) / this.shardLimitPerNode;
    }

    // visible for testing
    public Map<ShardId, ShardMemoryMetrics> getShardMemoryMetrics() {
        return shardMemoryMetrics;
    }

    /**
     * Apply the received {@link HeapMemoryUsage}
     *
     * NOTE: We may be concurrently applying a cluster state (see comment on {@link #applyClusterState(ClusterChangedEvent)})
     * so we perform the should-retry-on-conflict check before attempting to update any of the metrics. This is so the
     * stale-ness check is conservatively performed using the last cluster state version applied before we start processing
     * the updates.
     *
     * This prevents the following sequence of events:
     * <ol>
     *     <li>Received metrics for cluster state version 5 are applied, conflicts are detected because local state is
     *          representative of version 4 (and a shard primary changed)</li>
     *     <li>Cluster state 5 is applied, version is bumped</li>
     *     <li>Retry check performed, indicates we should silently ignore conflicts because local state version >= update version</li>
     *     <li>Valid updates silently ignored</li>
     * </ol>
     */
    public void updateShardsMappingSize(final HeapMemoryUsage heapMemoryUsage) {
        final boolean shouldRequestRetryOnConflict = shouldRequestRetryForHeapMemoryMetrics(heapMemoryUsage);
        final InitialHeapUsageShardReportsTracker pending = initialHeapUsageShardReportsTracker.get();
        List<ShardId> missedUpdates = new ArrayList<>();
        for (var entry : heapMemoryUsage.shardMappingSizes().entrySet()) {
            ShardId shardId = entry.getKey();
            ShardMappingSize shardMappingSize = entry.getValue();
            boolean applied = false;
            ShardMemoryMetrics shardMemoryMetrics = this.shardMemoryMetrics.get(shardId);
            if (shardMemoryMetrics != null) {
                applied = shardMemoryMetrics.update(
                    shardMappingSize.mappingSizeInBytes(),
                    shardMappingSize.numSegments(),
                    shardMappingSize.totalFields(),
                    shardMappingSize.postingsInMemoryBytes(),
                    shardMappingSize.liveDocsBytes(),
                    shardMappingSize.pointsInMemoryBytes(),
                    shardMappingSize.shardMemoryOverheadBytes(),
                    heapMemoryUsage.publicationSeqNo(),
                    shardMappingSize.nodeId(),
                    relativeTimeInNanos()
                );
            }
            if (applied == false) {
                missedUpdates.add(shardId);
            } else if (pending != null) {
                pending.onShardReported(shardId);
            }
        }
        if (missedUpdates.size() > 0 && shouldRequestRetryOnConflict) {
            throw new AutoscalingMissedIndicesUpdateException(
                "Failed to fully apply " + heapMemoryUsage + " due to missed shards: " + missedUpdates
            );
        }
    }

    public void updateIndexingOperationsHeapMemoryRequirements(long indexingHeapMemoryRequirements) {
        long nowInNanos = relativeTimeInNanosSupplier.getAsLong();
        indexingOperationsHeapMemoryRequirements.update(
            indexingHeapMemoryRequirements,
            nowInNanos,
            indexingOperationsMemoryMetricsValidityDuration.nanos()
        );
    }

    public void updateMergeMemoryEstimate(ShardMergeMemoryEstimatePublication receivedPublication) {
        if (mergeMemoryEstimateEnabled == false) {
            return;
        }
        maxShardMergeMemoryEstimatePerNode.compute(receivedPublication.nodeEphemeralId, (nodeId, lastPublication) -> {
            if (lastPublication == null) {
                return receivedPublication;
            }
            if (receivedPublication.seqNo <= lastPublication.seqNo) {
                return lastPublication;
            }
            // It is possible to receive a publication after the node is gone. Keep the nodeLeftTimestampNanos so if the node doesn't come
            // back we remove its entry
            return receivedPublication.withNodeLeftTimestamp(lastPublication.nodeLeftTimestampNanos);
        });
    }

    /**
     * Record the largest raw indexing operation size published by a data node. The maximum is kept until
     * {@link #INDEXING_OPERATIONS_MEMORY_REQUIREMENTS_VALIDITY_SETTING} elapses
     */
    public void updateLargestIndexingOperationSize(long operationSizeInBytes) {
        long nowInNanos = relativeTimeInNanosSupplier.getAsLong();
        largestIndexingOperation.update(operationSizeInBytes, nowInNanos, indexingOperationsMemoryMetricsValidityDuration.nanos());
    }

    /**
     * Update our map of {@link ShardMemoryMetrics} to represent the new cluster state. This includes:
     *
     * <ul>
     *     <li>Creating instances for new shards</li>
     *     <li>Removing instances for deleted shards</li>
     *     <li>Updating {@link ShardMemoryMetrics#getMetricShardNodeId()} to reflect changes in the location of the primary</li>
     *     <li>Setting quality to {@link MetricQuality#MINIMUM} when mapping changes are applied</li>
     *     <li>Populating the whole map on a new master</li>
     *     <li>Clearing the map on a demoted master</li>
     * </ul>
     *
     * This is an applier rather than a listener so that the map is populated before the new state becomes visible. Otherwise a
     * {@link TransportPublishHeapMemoryMetrics} request handled between the two already sees this node as master, finds no entries and
     * is rejected, and the index node only retries after {@link ShardsMappingSizeCollector#RETRY_INITIAL_DELAY_SETTING}.
     *
     * We update the {@link #clusterStateVersion} only once the cluster state has been fully processed. This means it always reflects
     * the last cluster state version fully reflected in the state of the map (i.e. not a version that we might be currently processing).
     */
    @Override
    public void applyClusterState(ClusterChangedEvent event) {
        if (event.localNodeMaster() == false || event.state().blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            final InitialHeapUsageShardReportsTracker pending = initialHeapUsageShardReportsTracker.getAndSet(null);
            if (pending != null) {
                // complete the wait now so that an in-flight ClusterInfo refresh is not held up until the timeout
                pending.listener.onFailure(new NotMasterException("no longer master"));
            }
            shardMemoryMetrics.clear();
            indexingOperationsHeapMemoryRequirements.clear();
            largestIndexingOperation.clear();
            maxShardMergeMemoryEstimatePerNode.clear();
            initialized = false;
            // Set the cluster state to unknown so we don't ignore valid updates that arrive during our next promotion
            clusterStateVersion = ClusterState.UNKNOWN_VERSION;
            return;
        }

        // new master use case: no indices exist in internal map. NB deliberately not isNewMaster(): if we are re-elected in a new term
        // without applying a not-master state then the map is still valid, and rebuilding it would overwrite its exact values.
        if (event.previousState().nodes().isLocalNodeElectedMaster() == false || initialized == false) {
            final Set<ShardId> startedPrimaries = new HashSet<>();
            for (Map.Entry<ProjectId, ProjectMetadata> projectEntry : event.state().metadata().projects().entrySet()) {
                final ProjectId projectId = projectEntry.getKey();
                for (IndexMetadata indexMetadata : projectEntry.getValue()) {
                    for (int id = 0; id < indexMetadata.getNumberOfShards(); id++) {
                        var shardMemoryMetrics = newUninitialisedShardMemoryMetrics(relativeTimeInNanosSupplier.getAsLong());
                        // new master should track the current assigned primary shard node in order to accept updates from such nodes
                        ShardId shardId = new ShardId(indexMetadata.getIndex(), id);
                        ShardRouting shardRouting = event.state().routingTable(projectId).shardRoutingTable(shardId).primaryShard();
                        if (shardRouting.assignedToNode()) {
                            shardMemoryMetrics.update(shardRouting.currentNodeId(), relativeTimeInNanos());
                        }
                        // Only active primaries have field stats, so index nodes do not report initializing ones yet
                        if (shardRouting.active()) {
                            startedPrimaries.add(shardId);
                        }
                        this.shardMemoryMetrics.put(shardId, shardMemoryMetrics);
                    }
                }
            }
            initialized = true;
            clusterStateVersion = event.state().version();
            // No report can have been applied yet: this state is not visible until all appliers have run, so until then any
            // TransportPublishHeapMemoryMetrics request still waits for this node to become master
            installInitialHeapUsageShardReportsTracker(startedPrimaries);
            return;
        }

        if (event.metadataChanged() || event.routingTableChanged()) {

            // index delete use case
            final InitialHeapUsageShardReportsTracker pending = initialHeapUsageShardReportsTracker.get();
            for (Index deletedIndex : event.indicesDeleted()) {
                int numberOfShards = event.previousState().metadata().indexMetadata(deletedIndex).getNumberOfShards();
                for (int id = 0; id < numberOfShards; id++) {
                    final ShardId shardId = new ShardId(deletedIndex, id);
                    shardMemoryMetrics.remove(shardId);
                    if (pending != null) {
                        // a deleted shard will never report
                        pending.onShardReported(shardId);
                    }
                }
            }

            for (Map.Entry<ProjectId, ProjectMetadata> projectEntry : event.state().metadata().projects().entrySet()) {
                final ProjectId projectId = projectEntry.getKey();
                for (IndexMetadata indexMetadata : projectEntry.getValue()) {
                    final Index index = indexMetadata.getIndex();
                    for (int id = 0; id < indexMetadata.getNumberOfShards(); id++) {
                        // index created use case, EXACT values will be sent by index node
                        shardMemoryMetrics.putIfAbsent(
                            new ShardId(index, id),
                            newUninitialisedShardMemoryMetrics(relativeTimeInNanosSupplier.getAsLong())
                        );
                    }
                    // index mapping update use case
                    final IndexMetadata oldIndexMetadata = event.previousState().metadata().findIndex(index).orElse(null);
                    final IndexMetadata newIndexMetadata = event.state().metadata().findIndex(index).orElse(null);

                    if (oldIndexMetadata != null
                        && newIndexMetadata != null
                        && ClusterChangedEvent.indexMetadataChanged(oldIndexMetadata, newIndexMetadata)) {
                        if (oldIndexMetadata.getMappingVersion() < newIndexMetadata.getMappingVersion()) {
                            // set last known value as MINIMUM, EXACT value will be sent by index node
                            for (int id = 0; id < indexMetadata.getNumberOfShards(); id++) {
                                shardMemoryMetrics.get(new ShardId(index, id)).update(MetricQuality.MINIMUM, relativeTimeInNanos());
                            }
                        }
                    }

                    // moving shards use case
                    if (event.indexRoutingTableChanged(index)) {
                        for (int id = 0; id < indexMetadata.getNumberOfShards(); id++) {
                            ShardId shardId = new ShardId(indexMetadata.getIndex(), id);
                            ShardRouting newShardRouting = event.state().routingTable(projectId).shardRoutingTable(shardId).primaryShard();
                            final ShardMemoryMetrics shardMemoryMetrics = this.shardMemoryMetrics.get(shardId);
                            if (newShardRouting.assignedToNode()) {
                                assert shardMemoryMetrics != null;
                                final String lastKnownShardNodeId = shardMemoryMetrics.getMetricShardNodeId();
                                final String newShardNodeId = newShardRouting.currentNodeId();
                                if (newShardNodeId.equals(lastKnownShardNodeId) == false) {
                                    // preserve last-known value, since shard has moved and no mapping change happened
                                    shardMemoryMetrics.update(newShardRouting.currentNodeId(), relativeTimeInNanos());
                                }
                            } else {
                                shardMemoryMetrics.update(MetricQuality.MINIMUM, relativeTimeInNanos());
                            }
                        }
                    }
                }
            }
        }

        if (event.nodesChanged()) {
            for (var node : event.nodesDelta().removedNodes()) {
                maxShardMergeMemoryEstimatePerNode.computeIfPresent(
                    node.getEphemeralId(),
                    (nodeEphemeralId, current) -> current.withNodeLeftTimestamp(relativeTimeInNanos())
                );
            }
            for (var node : event.nodesDelta().addedNodes()) {
                maxShardMergeMemoryEstimatePerNode.computeIfPresent(
                    node.getEphemeralId(),
                    (nodeEphemeralId, current) -> current.withoutNodeLeftTimestamp()
                );
            }
        }

        clusterStateVersion = event.state().version();
    }

    /// Installs the [InitialHeapUsageShardReportsTracker] that [#addInitialHeapUsageShardReportsListener] subscribes to, tracking
    /// `startedPrimaries` until each has reported, and schedules its timeout. Installs nothing if there are no started primaries or the
    /// wait is disabled.
    private void installInitialHeapUsageShardReportsTracker(Set<ShardId> startedPrimaries) {
        final TimeValue timeout = initialHeapUsageShardReportsTimeout;
        final InitialHeapUsageShardReportsTracker pending = startedPrimaries.isEmpty() || timeout.duration() == 0
            ? null
            : new InitialHeapUsageShardReportsTracker(startedPrimaries, relativeTimeInNanos());
        final InitialHeapUsageShardReportsTracker previous = initialHeapUsageShardReportsTracker.getAndSet(pending);
        assert previous == null : "a not-master state clears the wait before the next election";
        if (pending == null) {
            return;
        }
        pending.listener.addListener(new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                logger.debug(
                    "received heap memory reports for all [{}] started primaries [{}] after becoming master",
                    pending.startedPrimaryCount,
                    TimeValue.timeValueNanos(relativeTimeInNanos() - pending.startTimeNanos)
                );
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof ElasticsearchTimeoutException) {
                    logger.info(
                        "timed out after [{}] waiting for heap memory reports of [{}] out of [{}] started primaries after becoming master, "
                            + "ClusterInfo uses default heap estimates for them until they report; consider raising [{}]",
                        timeout,
                        pending.shardIds.size(),
                        pending.startedPrimaryCount,
                        INITIAL_HEAP_USAGE_SHARD_REPORTS_TIMEOUT_SETTING.getKey()
                    );
                }
            }
        });
        pending.listener.addListener(ActionListener.running(() -> initialHeapUsageShardReportsTracker.compareAndSet(pending, null)));
        final var threadPool = clusterService.threadPool();
        pending.listener.addTimeout(timeout, threadPool, threadPool.generic());
    }

    /// Completes `listener` once there are no initial heap usage shard reports outstanding. Usually there are none and `listener` completes
    /// immediately, on the calling thread. Only just after this node is elected, while an [InitialHeapUsageShardReportsTracker] is
    /// installed, does it wait for every primary that was started at election to report, so that the first `ClusterInfo` the new master
    /// publishes carries real shard heap estimates instead of placeholders. That wait completes `listener` on `executor`
    /// exceptionally if [#INITIAL_HEAP_USAGE_SHARD_REPORTS_TIMEOUT_SETTING] elapses or this node stops being master first.
    public void addInitialHeapUsageShardReportsListener(ActionListener<Void> listener, Executor executor) {
        final InitialHeapUsageShardReportsTracker pending = initialHeapUsageShardReportsTracker.get();
        if (pending == null) {
            listener.onResponse(null);
        } else {
            pending.listener.addListener(listener, executor, clusterService.threadPool().getThreadContext());
        }
    }

    /// The started primaries a newly elected master has not yet received a heap memory report for.
    private static final class InitialHeapUsageShardReportsTracker {
        private final Set<ShardId> shardIds;
        private final int startedPrimaryCount;
        private final long startTimeNanos;
        private final SubscribableListener<Void> listener = new SubscribableListener<>();

        InitialHeapUsageShardReportsTracker(Set<ShardId> startedPrimaries, long startTimeNanos) {
            this.shardIds = ConcurrentHashMap.newKeySet(startedPrimaries.size());
            this.shardIds.addAll(startedPrimaries);
            this.startedPrimaryCount = startedPrimaries.size();
            this.startTimeNanos = startTimeNanos;
        }

        void onShardReported(ShardId shardId) {
            if (shardIds.remove(shardId) && shardIds.isEmpty()) {
                listener.onResponse(null);
            }
        }
    }

    /**
     * Sums {@link IndexMetadata#ramBytesUsed()} across projects, counting each shared
     * {@link MappingMetadata} instance once. Expected to stay below {@link #INDEX_MEMORY_OVERHEAD} per index for typical configurations.
     */
    static long estimateIndexMetadataHeapBytes(Metadata metadata) {
        long total = 0;
        Set<MappingMetadata> seenMappings = Collections.newSetFromMap(new IdentityHashMap<>(metadata.getTotalNumberOfIndices()));
        for (IndexMetadata indexMetadata : metadata.indicesAllProjects()) {
            total += indexMetadata.ramBytesUsed();
            MappingMetadata mapping = indexMetadata.mapping();
            if (mapping != null && seenMappings.add(mapping) == false) {
                total -= mapping.ramBytesUsed();
            }
        }
        return total;
    }

    /**
     * Returns the current indexing operations heap memory requirements if they are still valid (not expired),
     * or {@code null} if they are expired or not set.
     */
    public IndexingOperationsMemoryRequirements getValidIndexingOperationsHeapMemoryRequirements() {
        var sample = indexingOperationsHeapMemoryRequirements.sampleIfValid(relativeTimeInNanos());
        if (sample == null) {
            return null;
        }
        return new IndexingOperationsMemoryRequirements(sample.value(), sample.validUntil());
    }

    /**
     * Should we request a retry for a {@link HeapMemoryUsage} that failed to fully process?
     *
     * @param heapMemoryUsage The heapMemoryUsage
     * @return true if it may be correctly applied on retry, false otherwise
     */
    private boolean shouldRequestRetryForHeapMemoryMetrics(HeapMemoryUsage heapMemoryUsage) {
        return heapMemoryUsage.clusterStateVersion() == ClusterState.UNKNOWN_VERSION
            || clusterStateVersion == ClusterState.UNKNOWN_VERSION
            || clusterStateVersion < heapMemoryUsage.clusterStateVersion();
    }

    private long relativeTimeInNanos() {
        return relativeTimeInNanosSupplier.getAsLong();
    }

    public static class ShardMemoryMetrics {
        private long mappingSizeInBytes;
        private int numSegments = 0;
        private int totalFields = 0;
        private long postingsInMemoryBytes = 0;
        private long liveDocsBytes = 0;
        private long pointsInMemoryBytes = 0;
        private long shardMemoryOverheadBytes;
        private long seqNo;
        private MetricQuality metricQuality;
        private String metricShardNodeId;   // node id which hosts sending primary 0-shard
        private long updateTimestampNanos;

        public ShardMemoryMetrics(
            long mappingSizeInBytes,
            int numSegments,
            int totalFields,
            long postingsInMemoryBytes,
            long liveDocsBytes,
            long pointsInMemoryBytes,
            long shardMemoryOverheadBytes,
            long seqNo,
            MetricQuality metricQuality,
            String metricShardNodeId,
            long updateTimestampNanos
        ) {
            this.mappingSizeInBytes = mappingSizeInBytes;
            this.numSegments = numSegments;
            this.totalFields = totalFields;
            this.postingsInMemoryBytes = postingsInMemoryBytes;
            this.liveDocsBytes = liveDocsBytes;
            this.pointsInMemoryBytes = pointsInMemoryBytes;
            this.shardMemoryOverheadBytes = shardMemoryOverheadBytes;
            this.seqNo = seqNo;
            this.metricQuality = metricQuality;
            this.metricShardNodeId = metricShardNodeId;
            this.updateTimestampNanos = updateTimestampNanos;
        }

        /**
         * A fresh {@link ShardMemoryMetrics} carrying exactly the given payload, mapped field-for-field like
         * {@link #updateShardsMappingSize} maps publications.
         */
        static ShardMemoryMetrics fromShardMappingSize(ShardMappingSize shardMappingSize, long updateTimestampNanos) {
            return new ShardMemoryMetrics(
                shardMappingSize.mappingSizeInBytes(),
                shardMappingSize.numSegments(),
                shardMappingSize.totalFields(),
                shardMappingSize.postingsInMemoryBytes(),
                shardMappingSize.liveDocsBytes(),
                shardMappingSize.pointsInMemoryBytes(),
                shardMappingSize.shardMemoryOverheadBytes(),
                0,
                MetricQuality.EXACT,
                shardMappingSize.nodeId(),
                updateTimestampNanos
            );
        }

        synchronized ShardAndIndexHeapUsage snapshot(ShardHeapEstimator estimator) {
            return estimator.computeShardHeapUsage(this);
        }

        public synchronized boolean update(
            long mappingSizeInBytes,
            int numSegments,
            int totalFields,
            long postingsInMemoryBytes,
            long liveDocsBytes,
            long pointsInMemoryBytes,
            long shardMemoryOverheadBytes,
            long seqNo,
            String metricShardNodeId,
            long updateTime
        ) {
            assert metricShardNodeId != null;
            // drop messages which were sent from unknown nodes
            // e.g. message late arrival from previously allocated node (where primary 0-shard used to be)
            if (Objects.equals(this.metricShardNodeId, metricShardNodeId)) {
                if (this.seqNo < seqNo) { // handle reordered messages which were sent from the same node
                    this.seqNo = seqNo;
                    this.mappingSizeInBytes = mappingSizeInBytes;
                    this.numSegments = numSegments;
                    this.totalFields = totalFields;
                    this.postingsInMemoryBytes = postingsInMemoryBytes;
                    this.liveDocsBytes = liveDocsBytes;
                    this.pointsInMemoryBytes = pointsInMemoryBytes;
                    this.shardMemoryOverheadBytes = shardMemoryOverheadBytes;
                    this.metricQuality = MetricQuality.EXACT;
                    this.metricShardNodeId = metricShardNodeId;
                    this.updateTimestampNanos = updateTime;
                }
                return true;
            }
            return false;
        }

        private synchronized void update(MetricQuality metricQuality, long updateTime) {
            this.metricQuality = metricQuality;
            this.updateTimestampNanos = updateTime;
        }

        private synchronized void update(String metricShardNodeId, long updateTime) {
            this.metricShardNodeId = metricShardNodeId;
            this.seqNo = 0;
            this.updateTimestampNanos = updateTime;
        }

        public synchronized long getMappingSizeInBytes() {
            return mappingSizeInBytes;
        }

        // visible for testing
        public synchronized MetricQuality getMetricQuality() {
            return metricQuality;
        }

        // visible for testing
        public synchronized String getMetricShardNodeId() {
            return metricShardNodeId;
        }

        // visible for testing
        public synchronized long getSeqNo() {
            return seqNo;
        }

        public synchronized int getNumSegments() {
            return numSegments;
        }

        public synchronized int getTotalFields() {
            return totalFields;
        }

        public synchronized long getPostingsInMemoryBytes() {
            return postingsInMemoryBytes;
        }

        public synchronized long getLiveDocsBytes() {
            return liveDocsBytes;
        }

        public synchronized long getPointsInMemoryBytes() {
            return pointsInMemoryBytes;
        }

        // visible for testing
        public synchronized long getShardMemoryOverheadBytes() {
            return shardMemoryOverheadBytes;
        }

        public synchronized long getUpdateTimestampNanos() {
            return updateTimestampNanos;
        }

        @Override
        public String toString() {
            return Strings.format(
                "ShardMemoryMetrics{mappingSizeInBytes=%d, numSegments=%d, totalFields=%d, "
                    + "postingsInMemoryBytes=%d, liveDocsBytes=%d, pointsInMemoryBytes=%d, shardMemoryOverheadBytes=%d, seqNo=%d, "
                    + "metricQuality=%s, metricShardNodeId='%s', updateTimestampNanos='%d'}",
                mappingSizeInBytes,
                numSegments,
                totalFields,
                postingsInMemoryBytes,
                liveDocsBytes,
                pointsInMemoryBytes,
                shardMemoryOverheadBytes,
                seqNo,
                metricQuality,
                metricShardNodeId,
                updateTimestampNanos
            );
        }
    }

    /**
     * The last shard merge memory estimate received for a node. We accept the publications only if they have a
     * higher seq. no. than the previous value for the node. When a node leaves we update its {@code nodeLeftTimestampNanos}
     * but keep the publication for {@code DEFAULT_REMOVED_NODE_MERGE_MEMORY_ESTIMATION_VALIDITY}.
     */
    public record ShardMergeMemoryEstimatePublication(
        long seqNo,
        String nodeEphemeralId,
        ShardMergeMemoryEstimate estimate,
        long nodeLeftTimestampNanos
    ) {
        public ShardMergeMemoryEstimatePublication(long seqNo, String nodeEphemeralId, ShardMergeMemoryEstimate estimate) {
            this(seqNo, nodeEphemeralId, estimate, -1);
        }

        public ShardMergeMemoryEstimatePublication withNodeLeftTimestamp(long timestamp) {
            return new ShardMergeMemoryEstimatePublication(seqNo, nodeEphemeralId, estimate, timestamp);
        }

        public ShardMergeMemoryEstimatePublication withoutNodeLeftTimestamp() {
            return new ShardMergeMemoryEstimatePublication(seqNo, nodeEphemeralId, estimate);
        }

        public boolean hasNodeLeft() {
            return nodeLeftTimestampNanos > -1;
        }
    }

    // Visible for testing
    public Map<String, ShardMergeMemoryEstimatePublication> getMaxShardMergeMemoryEstimatePerNode() {
        return Map.copyOf(maxShardMergeMemoryEstimatePerNode);
    }

    /**
     * Create a new {@link ShardMemoryMetrics} for a shard that we have not yet received memory metrics for
     * <p>
     * Also used as a default when a shard with no metrics is encountered
     */
    ShardMemoryMetrics newUninitialisedShardMemoryMetrics(long updateTimestampNanos) {
        return new ShardMemoryMetrics(
            0L,
            0,
            0,
            0L,
            0L,
            0L,
            UNDEFINED_SHARD_MEMORY_OVERHEAD_BYTES,
            0L,
            MetricQuality.MISSING,
            null,
            updateTimestampNanos
        );
    }

    /**
     * Per-shard heap usage from tracked metrics, plus {@link ShardHeapUsageEstimates#defaultForShardsWithoutMetrics()} derived from
     * {@link #newUninitialisedShardMemoryMetrics} so it matches uninitialized shards in {@link #shardMemoryMetrics}.
     * <p>
     * Called by {@link StatelessHeapUsageReader#collectEstimatedHeapUsage}, the shard-level entry point into this service, whose results
     * reach {@link ClusterInfo#getEstimatedShardHeapUsages()} and are read from there by
     * {@link EstimatedHeapUsageAllocationDecider} and {@link ClusterInfoSimulator}.
     * <p>
     * Does not apply {@link #getAdaptiveShardMemoryEstimationMinThreshold(int)}. That floor is applied only by
     * {@link #aggregateShardMetrics} for autoscaling tier totals.
     */
    public ShardHeapUsageEstimates getShardHeapUsageEstimates() {
        final var estimator = createShardHeapEstimator();
        final var snapshot = shardMemoryMetrics.entrySet()
            .stream()
            .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> entry.getValue().snapshot(estimator)));
        final var defaultForShardsWithoutMetrics = estimator.computeShardHeapUsage(
            newUninitialisedShardMemoryMetrics(relativeTimeInNanos())
        );
        return new ShardHeapUsageEstimates(snapshot, defaultForShardsWithoutMetrics);
    }

    public record ShardMergeMemoryEstimate(String mergeId, long estimateInBytes) implements Writeable {
        public static final ShardMergeMemoryEstimate NO_MERGES = new ShardMergeMemoryEstimate("", 0);

        public static final Comparator<ShardMergeMemoryEstimate> COMPARATOR = Comparator.comparingLong(
            ShardMergeMemoryEstimate::estimateInBytes
        ).thenComparing(ShardMergeMemoryEstimate::mergeId);

        public ShardMergeMemoryEstimate(StreamInput in) throws IOException {
            this(in.readString(), in.readVLong());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(mergeId);
            out.writeVLong(estimateInBytes);
        }
    }

    /// Compute the aggregated shard metrics for the whole tier.
    /// When [#ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING] is enabled, each shard's adaptive estimate is raised to
    /// [#getAdaptiveShardMemoryEstimationMinThreshold(int)] so autoscaling sees the capacity floor.
    ///
    /// @param totalIndices Total indices in the caller's cluster-state view
    /// @param postingsInEstimate Whether to include postings in the shard heap estimates
    /// @param selfReportedShardOverhead Whether to use self-reported shard overhead in the shard heap estimates, when available
    public ShardHeapEstimator.ShardMetricsAggregation aggregateShardMetrics(
        int totalIndices,
        PostingsInEstimate postingsInEstimate,
        SelfReportedShardOverhead selfReportedShardOverhead
    ) {
        return aggregateShardMetrics(totalIndices, postingsInEstimate, selfReportedShardOverhead, (shardId, shardMemoryMetrics) -> {});
    }

    /// Compute the aggregated shard metrics for the whole tier.
    /// When [#ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING] is enabled, each shard's adaptive estimate is raised to
    /// [#getAdaptiveShardMemoryEstimationMinThreshold(int)] so autoscaling sees the capacity floor.
    /// Allocation estimates do not use this floor.
    ///
    /// @param totalIndices Total indices in the caller's cluster-state view
    /// @param postingsInEstimate Whether to include postings in the shard heap estimates
    /// @param selfReportedShardOverhead Whether to use self-reported shard overhead in the shard heap estimates, when available
    /// @param metricVisitor A callback that is called for each shard with its shard memory metrics
    public ShardHeapEstimator.ShardMetricsAggregation aggregateShardMetrics(
        int totalIndices,
        PostingsInEstimate postingsInEstimate,
        SelfReportedShardOverhead selfReportedShardOverhead,
        BiConsumer<ShardId, ShardMemoryMetrics> metricVisitor
    ) {
        final long shardSizeEstimateFloor = adaptiveShardMemoryEstimationMinThresholdEnabled
            ? getAdaptiveShardMemoryEstimationMinThreshold(totalIndices)
            : 0L;
        return createShardHeapEstimator(selfReportedShardOverhead, shardSizeEstimateFloor).aggregateShardMetrics(
            shardMemoryMetrics,
            postingsInEstimate,
            metricVisitor
        );
    }

    /// Per-shard estimator for allocation, the heap monitor, and the recovery gate.
    /// Does not apply [#getAdaptiveShardMemoryEstimationMinThreshold]. That floor is applied only by
    /// [#aggregateShardMetrics] for autoscaling tier totals.
    public ShardHeapEstimator createShardHeapEstimator() {
        return createShardHeapEstimator(SelfReportedShardOverhead.DEFAULT, 0L);
    }

    // visible for testing
    ShardHeapEstimator createShardHeapEstimator(SelfReportedShardOverhead selfReportedShardOverhead) {
        return createShardHeapEstimator(selfReportedShardOverhead, 0L);
    }

    /// Builds a shard-heap estimator.
    ///
    /// Allocation, the heap monitor, and the recovery gate pass a `shardSizeEstimateFloor` of zero
    /// ([#getShardHeapUsageEstimates], [#estimateNodeHeapUsage], and [#createShardHeapEstimator()]).
    /// Those decisions are hard, since an inflated shard size can leave a shard unassigned or blocked from moving
    /// even when the real heap would fit it, so they use the raw adaptive, fixed, or self-reported estimate.
    ///
    /// [#aggregateShardMetrics] passes [#getAdaptiveShardMemoryEstimationMinThreshold] when
    /// [#ADAPTIVE_SHARD_MEMORY_ESTIMATION_MIN_THRESHOLD_ENABLED_SETTING] is enabled. That floor is an equal share of the
    /// largest node's heap (`MAX_HEAP_SIZE` minus the node base, divided by `cluster.max_shards_per_node`), so a project
    /// of many small shards still reports enough tier memory for the autoscaler to add nodes before the shard count
    /// reaches the per-node limit.
    ///
    /// @param selfReportedShardOverhead whether to prefer a shard's self-reported overhead over the adaptive estimate
    /// @param shardSizeEstimateFloor minimum adaptive per-shard heap, in bytes
    private ShardHeapEstimator createShardHeapEstimator(SelfReportedShardOverhead selfReportedShardOverhead, long shardSizeEstimateFloor) {
        final boolean useSelfReportedShardOverhead = switch (selfReportedShardOverhead) {
            case ENABLE -> true;
            case DISABLE -> false;
            case DEFAULT -> selfReportedShardMemoryOverheadEnabled;
        };
        return new ShardHeapEstimator(
            fixedShardMemoryOverhead,
            adaptiveExtraOverheadRatio,
            shardSizeEstimateFloor,
            useSelfReportedShardOverhead
        );
    }

    public enum PostingsInEstimate {
        INCLUDE,
        EXCLUDE
    }

    public enum SelfReportedShardOverhead {
        ENABLE,
        DISABLE,
        DEFAULT;
    }

}
