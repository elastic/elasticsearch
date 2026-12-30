/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterInfoService;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.metadata.AutoExpandReplicas;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata.Type;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RerouteService;
import org.elasticsearch.cluster.routing.RoutingChangesObserver;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardAllocationId;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingRoleStrategy;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.UnassignedInfo.AllocationStatus;
import org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.allocator.ShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.command.AllocationCommands;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.collect.ImmutableOpenMap;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.LazyInitializable;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.FixForMultiProject;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.gateway.GatewayAllocator;
import org.elasticsearch.gateway.PriorityComparator;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.recovery.RecoveryCancelledException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.snapshots.SnapshotsInfoService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.health.ClusterShardHealth.getInactivePrimaryHealth;
import static org.elasticsearch.cluster.routing.UnassignedInfo.INDEX_DELAYED_NODE_LEFT_TIMEOUT_SETTING;
import static org.elasticsearch.cluster.routing.allocation.allocator.AllocationActionListener.rerouteCompletionIsNotRequired;

/**
 * This service manages the node allocation of a cluster. For this reason the
 * {@link AllocationService} keeps {@link AllocationDeciders} to choose nodes
 * for shard allocation. This class also manages new nodes joining the cluster
 * and rerouting of shards.
 */
public class AllocationService {

    private static final Logger logger = LogManager.getLogger(AllocationService.class);

    /**
     * Whether allocation decisions should retain their decider label when not in debug mode. This supports metrics which attribute
     * moves to the decider that caused them. Changes apply to {@link RoutingAllocation} instances created after the change, an
     * instance's value is fixed for its lifetime.
     */
    public static final Setting<Boolean> PRESERVE_DECISION_LABELS_SETTING = Setting.boolSetting(
        "cluster.routing.allocation.preserve_decision_labels",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private final AllocationDeciders allocationDeciders;
    private Map<String, ExistingShardsAllocator> existingShardsAllocators;
    private final ShardsAllocator shardsAllocator;
    private final ClusterInfoService clusterInfoService;
    private final SnapshotsInfoService snapshotsInfoService;
    private final ShardRoutingRoleStrategy shardRoutingRoleStrategy;
    private final ShardChangesObserver shardChangesObserver;
    private Supplier<RestoreService.RestoreInProgressUpdater> restoreInProgressUpdaterFactory =
        RestoreService.RestoreInProgressUpdater::new;
    private volatile boolean preserveDecisionLabels;

    // only for tests that use the GatewayAllocator as the unique ExistingShardsAllocator
    @SuppressWarnings("this-escape")
    public AllocationService(
        AllocationDeciders allocationDeciders,
        GatewayAllocator gatewayAllocator,
        ShardsAllocator shardsAllocator,
        ClusterInfoService clusterInfoService,
        SnapshotsInfoService snapshotsInfoService,
        ShardRoutingRoleStrategy shardRoutingRoleStrategy
    ) {
        this(
            allocationDeciders,
            shardsAllocator,
            clusterInfoService,
            snapshotsInfoService,
            shardRoutingRoleStrategy,
            ClusterSettings.createBuiltInClusterSettings()
        );
        setExistingShardsAllocators(Collections.singletonMap(GatewayAllocator.ALLOCATOR_NAME, gatewayAllocator));
    }

    public AllocationService(
        AllocationDeciders allocationDeciders,
        ShardsAllocator shardsAllocator,
        ClusterInfoService clusterInfoService,
        SnapshotsInfoService snapshotsInfoService,
        ShardRoutingRoleStrategy shardRoutingRoleStrategy,
        ClusterSettings clusterSettings
    ) {
        this(
            allocationDeciders,
            shardsAllocator,
            clusterInfoService,
            snapshotsInfoService,
            shardRoutingRoleStrategy,
            clusterSettings,
            ShardMovementListener.NOOP
        );
    }

    public AllocationService(
        AllocationDeciders allocationDeciders,
        ShardsAllocator shardsAllocator,
        ClusterInfoService clusterInfoService,
        SnapshotsInfoService snapshotsInfoService,
        ShardRoutingRoleStrategy shardRoutingRoleStrategy,
        ClusterSettings clusterSettings,
        ShardMovementListener shardMovementListener
    ) {
        this.allocationDeciders = allocationDeciders;
        this.shardsAllocator = shardsAllocator;
        this.clusterInfoService = clusterInfoService;
        this.snapshotsInfoService = snapshotsInfoService;
        this.shardRoutingRoleStrategy = shardRoutingRoleStrategy;
        this.shardChangesObserver = new ShardChangesObserver(shardMovementListener);
        clusterSettings.initializeAndWatch(PRESERVE_DECISION_LABELS_SETTING, value -> this.preserveDecisionLabels = value);
    }

    /**
     * Inject the {@link ExistingShardsAllocator}s to use. May only be called once.
     */
    public void setExistingShardsAllocators(Map<String, ExistingShardsAllocator> existingShardsAllocators) {
        assert this.existingShardsAllocators == null : "cannot set allocators " + existingShardsAllocators + " twice";
        assert existingShardsAllocators.isEmpty() == false : "must add at least one ExistingShardsAllocator";
        this.existingShardsAllocators = Collections.unmodifiableMap(existingShardsAllocators);
    }

    public void setRestoreInProgressUpdaterFactory(Supplier<RestoreService.RestoreInProgressUpdater> restoreInProgressUpdaterFactory) {
        this.restoreInProgressUpdaterFactory = Objects.requireNonNull(restoreInProgressUpdaterFactory);
    }

    public ShardRoutingRoleStrategy getShardRoutingRoleStrategy() {
        return shardRoutingRoleStrategy;
    }

    public ClusterInfoService getClusterInfoService() {
        return clusterInfoService;
    }

    public SnapshotsInfoService getSnapshotsInfoService() {
        return snapshotsInfoService;
    }

    /**
     * Applies the started shards. Note, only initializing ShardRouting instances that exist in the routing table should be
     * provided as parameter and no duplicates should be contained.
     * <p>
     * If the same instance of the {@link ClusterState} is returned, then no change has been made.</p>
     */
    public ClusterState applyStartedShards(ClusterState clusterState, List<ShardRouting> startedShards) {
        assert assertInitialized();
        if (startedShards.isEmpty()) {
            return clusterState;
        }
        RoutingAllocation allocation = createMutableRoutingAllocation(clusterState, currentNanoTime());
        // as starting a primary relocation target can reinitialize replica shards, start replicas first
        startedShards = new ArrayList<>(startedShards);
        startedShards.sort(Comparator.comparing(ShardRouting::primary));
        applyStartedShards(allocation, startedShards);
        for (final ExistingShardsAllocator allocator : existingShardsAllocators.values()) {
            allocator.applyStartedShards(startedShards, allocation);
        }
        assert RoutingNodes.assertShardStats(allocation.routingNodes());
        String startedShardsAsString = firstListElementsToCommaDelimitedString(
            startedShards,
            s -> s.shardId().toString(),
            logger.isDebugEnabled()
        );
        return buildResultAndLogHealthChange(clusterState, allocation, "shards started [" + startedShardsAsString + "]");
    }

    private static ClusterState buildResultAndLogHealthChange(ClusterState oldState, RoutingAllocation allocation, String reason) {
        final GlobalRoutingTable newRoutingTable = oldState.globalRoutingTable().rebuild(allocation.routingNodes(), allocation.metadata());
        final Metadata newMetadata = allocation.updateMetadataWithRoutingChanges(newRoutingTable);
        assert newRoutingTable.validate(newMetadata); // validates the routing table is coherent with the cluster state metadata

        final ClusterState.Builder newStateBuilder = ClusterState.builder(oldState).routingTable(newRoutingTable).metadata(newMetadata);
        final RestoreInProgress restoreInProgress = RestoreInProgress.get(allocation.getClusterState());
        RestoreInProgress updatedRestoreInProgress = allocation.updateRestoreInfoWithRoutingChanges(restoreInProgress);
        if (updatedRestoreInProgress != restoreInProgress) {
            ImmutableOpenMap.Builder<String, ClusterState.Custom> customsBuilder = ImmutableOpenMap.builder(
                allocation.getClusterState().getCustoms()
            );
            customsBuilder.put(RestoreInProgress.TYPE, updatedRestoreInProgress);
            newStateBuilder.customs(customsBuilder.build());
        }
        final ClusterState newState = newStateBuilder.build();

        logClusterHealthStateChange(oldState, newState, reason);

        return newState;
    }

    /**
     * Applies the failed shards. Note, only assigned ShardRouting instances that exist in the routing table should be
     * provided as parameter. Also applies a list of allocation ids to remove from the in-sync set for shard copies for which there
     * are no routing entries in the routing table.
     *
     * <p>
     * If the same instance of ClusterState is returned, then no change has been made.</p>
     */
    public ClusterState applyFailedShards(
        final ClusterState clusterState,
        final List<FailedShard> failedShards,
        final List<ShardAllocationId> staleShards
    ) {
        assert assertInitialized();
        if (staleShards.isEmpty() && failedShards.isEmpty()) {
            return clusterState;
        }
        ClusterState tmpState = IndexMetadataUpdater.removeStaleIdsWithoutRoutings(clusterState, staleShards, logger);

        long currentNanoTime = currentNanoTime();
        RoutingAllocation allocation = createMutableRoutingAllocation(tmpState, currentNanoTime);

        for (FailedShard failedShardEntry : failedShards) {
            ShardRouting shardToFail = failedShardEntry.routingEntry();
            assert allocation.metadata().findIndex(shardToFail.shardId().getIndex()).isPresent()
                : "Expected index [" + shardToFail.shardId().getIndexName() + "] of failed shard to still exist";
            allocation.addIgnoreShardForNode(shardToFail.shardId(), shardToFail.currentNodeId());
            // failing a primary also fails initializing replica shards, re-resolve ShardRouting
            ShardRouting failedShard = allocation.routingNodes()
                .getByAllocationId(shardToFail.shardId(), shardToFail.allocationId().getId());
            if (failedShard != null) {
                if (failedShard != shardToFail) {
                    logger.trace(
                        "{} shard routing modified in an earlier iteration (previous: {}, current: {})",
                        shardToFail.shardId(),
                        shardToFail,
                        failedShard
                    );
                }
                final UnassignedInfo currentUnassignedInfo = failedShard.unassignedInfo();
                final Exception cause = failedShardEntry.failure();
                final int failedAllocations = currentUnassignedInfo != null ? currentUnassignedInfo.failedAllocations() : 0;
                final boolean cancelledByMaster = ExceptionsHelper.unwrap(cause, RecoveryCancelledException.class) != null;
                final Set<String> failedNodeIds;
                if (currentUnassignedInfo != null) {
                    if (cancelledByMaster == false) {
                        failedNodeIds = Sets.newHashSetWithExpectedSize(currentUnassignedInfo.failedNodeIds().size() + 1);
                        failedNodeIds.addAll(currentUnassignedInfo.failedNodeIds());
                        failedNodeIds.add(failedShard.currentNodeId());
                    } else {
                        failedNodeIds = currentUnassignedInfo.failedNodeIds();
                    }
                } else {
                    failedNodeIds = Collections.emptySet();
                }
                String message = "failed shard on node [" + shardToFail.currentNodeId() + "]: " + failedShardEntry.message();
                final UnassignedInfo updatedUnassignedInfo = new UnassignedInfo(
                    cancelledByMaster ? UnassignedInfo.Reason.RECOVERY_CANCELLED : UnassignedInfo.Reason.ALLOCATION_FAILED,
                    message,
                    cancelledByMaster ? null : cause, // no need to preserve the failure if we know it was cancelled
                    cancelledByMaster ? failedAllocations : failedAllocations + 1,
                    currentNanoTime,
                    System.currentTimeMillis(),
                    false,
                    AllocationStatus.NO_ATTEMPT,
                    failedNodeIds,
                    shardToFail.currentNodeId()
                );
                if (failedShardEntry.markAsStale()) {
                    allocation.removeAllocationId(failedShard);
                }
                if (cancelledByMaster) {
                    logger.debug(() -> "recovery cancelled for shard [" + failedShardEntry + "]");
                } else {
                    logger.warn(() -> "failing shard [" + failedShardEntry + "]", cause);
                }
                allocation.routingNodes().failShard(failedShard, updatedUnassignedInfo, allocation.changes(), allocation.metadata());
            } else {
                logger.trace("{} shard routing failed in an earlier iteration (routing: {})", shardToFail.shardId(), shardToFail);
            }
        }
        for (final ExistingShardsAllocator allocator : existingShardsAllocators.values()) {
            allocator.applyFailedShards(failedShards, allocation);
        }

        reroute(
            allocation,
            routingAllocation -> shardsAllocator.allocate(
                routingAllocation,
                rerouteCompletionIsNotRequired() /* this is not triggered by a user request */
            )
        );

        String failedShardsAsString = firstListElementsToCommaDelimitedString(
            failedShards,
            s -> s.routingEntry().shardId().toString(),
            logger.isDebugEnabled()
        );
        return buildResultAndLogHealthChange(clusterState, allocation, "shards failed [" + failedShardsAsString + "]");
    }

    /**
     * Unassign any shards that are associated with nodes that are no longer part of the cluster, potentially promoting replicas if needed.
     */
    public ClusterState disassociateDeadNodes(ClusterState clusterState, boolean reroute, String reason) {
        RoutingAllocation allocation = createMutableRoutingAllocation(clusterState, currentNanoTime());

        // first, clear from the shards any node id they used to belong to that is now dead
        disassociateDeadNodes(allocation);

        if (allocation.routingNodesChanged()) {
            clusterState = buildResultAndLogHealthChange(clusterState, allocation, reason);
        }
        if (reroute) {
            return reroute(clusterState, reason, rerouteCompletionIsNotRequired() /* this is not triggered by a user request */);
        } else {
            return clusterState;
        }
    }

    /**
     * Checks if there are replicas with the auto-expand feature that need to be adapted.
     * Returns an updated cluster state if changes were necessary, or the identical cluster if no changes were required.
     */
    public ClusterState adaptAutoExpandReplicas(ClusterState clusterState) {
        final LazyInitializable<RoutingAllocation, RuntimeException> lazyAllocation = new LazyInitializable<>(
            () -> new ImmutableRoutingAllocation(
                allocationDeciders,
                clusterState,
                clusterInfoService.getClusterInfo(),
                snapshotsInfoService.snapshotShardSizes(),
                currentNanoTime(),
                preserveDecisionLabels
            )
        );
        final Supplier<RoutingAllocation> allocationSupplier = lazyAllocation::getOrCompute;

        GlobalRoutingTable.Builder routingBuilder = null;
        Metadata.Builder metadataBuilder = null;
        for (var entry : clusterState.metadata().projects().entrySet()) {
            var projectId = entry.getKey();
            var tuple = adaptAutoExpandReplicas(
                entry.getValue(),
                clusterState.routingTable(projectId),
                allocationSupplier,
                clusterState.metadata().nodeShutdowns()::isNodeRemovedWithoutReplacement
            );
            if (tuple != null) {
                if (metadataBuilder == null) {
                    metadataBuilder = Metadata.builder(clusterState.metadata());
                }
                metadataBuilder.put(tuple.v1());

                if (routingBuilder == null) {
                    routingBuilder = GlobalRoutingTable.builder(clusterState.globalRoutingTable());
                }
                routingBuilder.put(projectId, tuple.v2());
            }
        }

        if (metadataBuilder == null) {
            // No projects were updated
            return clusterState;
        }

        final ClusterState fixedState = ClusterState.builder(clusterState)
            .routingTable(routingBuilder.build())
            .metadata(metadataBuilder)
            .build();
        assert hasAutoExpandReplicaChanges(fixedState.metadata(), allocationSupplier) == false;
        return fixedState;
    }

    private static boolean hasAutoExpandReplicaChanges(Metadata metadata, Supplier<RoutingAllocation> allocationSupplier) {
        return metadata.projects()
            .values()
            .stream()
            .anyMatch(project -> AutoExpandReplicas.getAutoExpandReplicaChanges(project, allocationSupplier).size() > 0);
    }

    @Nullable
    private Tuple<ProjectMetadata.Builder, RoutingTable.Builder> adaptAutoExpandReplicas(
        ProjectMetadata project,
        RoutingTable projectRoutingTable,
        Supplier<RoutingAllocation> allocationSupplier,
        Predicate<String> leaving
    ) {
        final Map<Integer, List<String>> autoExpandReplicaChanges = AutoExpandReplicas.getAutoExpandReplicaChanges(
            project,
            allocationSupplier
        );
        if (autoExpandReplicaChanges.isEmpty()) {
            return null;
        }

        return updateNumberOfReplicas(project, projectRoutingTable, autoExpandReplicaChanges, leaving);
    }

    /**
     * Sets the number of replicas of the given indices in one cluster state, keyed by the new number of replicas. Copies on nodes being
     * removed go first. Indices that already have their number of replicas are skipped. Unlike a settings update, this checks neither
     * the shard limit nor the index blocks.
     */
    public ClusterState updateNumberOfReplicas(ClusterState clusterState, ProjectId projectId, Map<Integer, List<String>> replicas) {
        final ProjectMetadata project = clusterState.metadata().getProject(projectId);
        final Set<String> seen = new HashSet<>();
        final Map<Integer, List<String>> changes = new HashMap<>();
        for (var entry : replicas.entrySet()) {
            for (String name : entry.getValue()) {
                if (seen.add(name) == false) {
                    throw new IllegalArgumentException("index [" + name + "] is listed more than once");
                }
                final IndexMetadata index = project.index(name);
                if (index == null) {
                    throw new IndexNotFoundException(name);
                }
                if (index.getNumberOfReplicas() != entry.getKey()) {
                    changes.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(name);
                }
            }
        }
        if (changes.isEmpty()) {
            return clusterState;
        }
        final var tuple = updateNumberOfReplicas(
            project,
            clusterState.routingTable(projectId),
            changes,
            clusterState.metadata().nodeShutdowns()::isNodeRemovedWithoutReplacement
        );
        return ClusterState.builder(clusterState).putProjectMetadata(tuple.v1()).putRoutingTable(projectId, tuple.v2().build()).build();
    }

    private Tuple<ProjectMetadata.Builder, RoutingTable.Builder> updateNumberOfReplicas(
        ProjectMetadata project,
        RoutingTable projectRoutingTable,
        Map<Integer, List<String>> replicas,
        Predicate<String> leaving
    ) {
        final RoutingTable.Builder routingTableBuilder = RoutingTable.builder(shardRoutingRoleStrategy, projectRoutingTable);
        ProjectMetadata.Builder projectBuilder = ProjectMetadata.builder(project);
        for (Map.Entry<Integer, List<String>> entry : replicas.entrySet()) {
            final int numberOfReplicas = entry.getKey();
            final String[] indices = entry.getValue().toArray(Strings.EMPTY_ARRAY);
            // we do *not* update the in sync allocation ids as they will be removed upon the first index
            // operation which make these copies stale
            routingTableBuilder.updateNumberOfReplicas(numberOfReplicas, indices, leaving);
            projectBuilder.updateNumberOfReplicas(numberOfReplicas, indices);
            // update settings version for each index
            for (final String index : indices) {
                final IndexMetadata indexMetadata = projectBuilder.get(index);
                final IndexMetadata.Builder indexMetadataBuilder = new IndexMetadata.Builder(indexMetadata).settingsVersion(
                    1 + indexMetadata.getSettingsVersion()
                );
                projectBuilder.put(indexMetadataBuilder);
            }
            logger.info("in project [{}] updating number_of_replicas to [{}] for indices {}", project.id(), numberOfReplicas, indices);
        }
        return new Tuple<>(projectBuilder, routingTableBuilder);
    }

    /**
     * Internal helper to cap the number of elements in a potentially long list for logging.
     *
     * @param elements  The elements to log. May be any non-null list. Must not be null.
     * @param formatter A function that can convert list elements to a String. Must not be null.
     * @param <T>       The list element type.
     * @return A comma-separated string of the first few elements.
     */
    public static <T> String firstListElementsToCommaDelimitedString(
        List<T> elements,
        Function<T, String> formatter,
        boolean isDebugEnabled
    ) {
        final int maxNumberOfElements = 10;
        if (isDebugEnabled || elements.size() <= maxNumberOfElements) {
            return elements.stream().map(formatter).collect(Collectors.joining(", "));
        } else {
            return elements.stream().limit(maxNumberOfElements).map(formatter).collect(Collectors.joining(", "))
                + ", ... ["
                + elements.size()
                + " items in total]";
        }
    }

    @FixForMultiProject(description = "we should assert retryFailed is not allowed with non-empty commands")
    public CommandsResult reroute(
        ClusterState clusterState,
        AllocationCommands commands,
        boolean explain,
        boolean retryFailed,
        boolean dryRun,
        ActionListener<Void> reroute
    ) {
        RoutingAllocation allocation = createMutableRoutingAllocation(
            clusterState,
            currentNanoTime(),
            // a dry run must not publish movements (events or metrics) that never happen
            dryRun ? RoutingChangesObserver.NOOP : shardChangesObserver
        );
        var explanations = shardsAllocator.execute(allocation, commands, explain, retryFailed);
        // the assumption is that commands will move / act on shards (or fail through exceptions)
        // so, there will always be shard "movements", so no need to check on reroute
        if (dryRun == false) {
            reroute(allocation, routingAllocation -> shardsAllocator.allocate(routingAllocation, reroute));
        } else {
            reroute.onResponse(null);
        }
        return new CommandsResult(explanations, buildResultAndLogHealthChange(clusterState, allocation, "reroute commands"));
    }

    /**
     * Computes the next step towards a fully allocated and balanced cluster and records this step in the routing table of the returned
     * state. Should be called after every change to the cluster that affects the routing table and/or the balance of shards.
     * <p>
     * This method is expensive in larger clusters. Wherever possible you should invoke this method asynchronously using
     * {@link RerouteService#reroute} to batch up invocations rather than calling the method directly.
     *
     * @return an updated cluster state, or the same instance that was passed as an argument if no changes were made.
     */
    public ClusterState reroute(ClusterState clusterState, String reason, ActionListener<Void> listener) {
        return executeWithRoutingAllocation(
            clusterState,
            reason,
            routingAllocation -> shardsAllocator.allocate(routingAllocation, listener)
        );
    }

    /**
     * Computes the next step towards a fully allocated and balanced cluster and records this step in the routing table of the returned
     * state. Should be called after every change to the cluster that affects the routing table and/or the balance of shards.
     * <p>
     * This method is expensive in larger clusters. Wherever possible you should invoke this method asynchronously using
     * {@link RerouteService#reroute} to batch up invocations rather than calling the method directly.
     *
     * @return an updated cluster state, or the same instance that was passed as an argument if no changes were made.
     */
    public ClusterState executeWithRoutingAllocation(ClusterState clusterState, String reason, RerouteStrategy rerouteStrategy) {
        ClusterState fixedClusterState = adaptAutoExpandReplicas(clusterState);
        RoutingAllocation allocation = createMutableRoutingAllocation(fixedClusterState, currentNanoTime());
        reroute(allocation, rerouteStrategy);
        if (fixedClusterState == clusterState && allocation.routingNodesChanged() == false) {
            return clusterState;
        }
        return buildResultAndLogHealthChange(clusterState, allocation, reason);
    }

    @FunctionalInterface
    public interface RerouteStrategy {

        /**
         * Removes delay markers from unassigned shards based on current time stamp.
         */
        default void removeDelayMarkers(RoutingAllocation allocation) {
            final RoutingNodes.UnassignedShards.UnassignedIterator unassignedIterator = allocation.routingNodes().unassigned().iterator();
            final Metadata metadata = allocation.metadata();
            while (unassignedIterator.hasNext()) {
                ShardRouting shardRouting = unassignedIterator.next();
                UnassignedInfo unassignedInfo = shardRouting.unassignedInfo();
                if (unassignedInfo.delayed()) {
                    final long newComputedLeftDelayNanos = unassignedInfo.remainingDelay(
                        allocation.getCurrentNanoTime(),
                        metadata.indexMetadata(shardRouting.index()).getSettings(),
                        metadata.nodeShutdowns()
                    );
                    if (newComputedLeftDelayNanos == 0) {
                        unassignedIterator.updateUnassigned(
                            new UnassignedInfo(
                                unassignedInfo.reason(),
                                unassignedInfo.message(),
                                unassignedInfo.failure(),
                                unassignedInfo.failedAllocations(),
                                unassignedInfo.unassignedTimeNanos(),
                                unassignedInfo.unassignedTimeMillis(),
                                false,
                                unassignedInfo.lastAllocationStatus(),
                                unassignedInfo.failedNodeIds(),
                                unassignedInfo.lastAllocatedNodeId()
                            ),
                            shardRouting.recoverySource(),
                            allocation.changes()
                        );
                    }
                }
            }
        }

        /**
         * Generic action to be executed on preconfigured allocation
         */
        void execute(RoutingAllocation allocation);
    }

    private static void logClusterHealthStateChange(final ClusterState previousState, final ClusterState newState, String reason) {
        ClusterHealthStatus previousHealth = getHealthStatus(previousState);
        ClusterHealthStatus currentHealth = getHealthStatus(newState);

        if (previousHealth.equals(currentHealth) == false) {
            logger.info(
                new ESLogMessage("Cluster health status changed from [{}] to [{}] (reason: [{}]).").argAndField(
                    "previous.health",
                    previousHealth
                ).argAndField("current.health", currentHealth).argAndField("reason", reason)
            );

        }
    }

    public static ClusterHealthStatus getHealthStatus(final ClusterState clusterState) {
        if (clusterState.blocks().hasGlobalBlockWithStatus(RestStatus.SERVICE_UNAVAILABLE)) {
            return ClusterHealthStatus.RED;
        }

        ClusterHealthStatus computeStatus = ClusterHealthStatus.GREEN;
        for (ProjectMetadata project : clusterState.metadata().projects().values()) {
            final RoutingTable routingTable = clusterState.routingTable(project.id());
            for (String index : project.getConcreteAllIndices()) {
                IndexRoutingTable indexRoutingTable = routingTable.index(index);
                if (indexRoutingTable == null) {
                    continue;
                }
                if (indexRoutingTable.allShardsActive()) {
                    // GREEN index
                    continue;
                }

                for (int i = 0; i < indexRoutingTable.size(); i++) {
                    IndexShardRoutingTable indexShardRoutingTable = indexRoutingTable.shard(i);
                    ShardRouting primary = indexShardRoutingTable.primaryShard();
                    if (primary.active()) {
                        // index has inactive replicas
                        computeStatus = ClusterHealthStatus.YELLOW;
                        continue;
                    }
                    computeStatus = getInactivePrimaryHealth(primary);
                    if (computeStatus == ClusterHealthStatus.RED) {
                        logger.debug("One of inactive primary shard {} causes cluster state RED.", primary.shardId());
                        return ClusterHealthStatus.RED;
                    }
                }
            }
        }
        return computeStatus;
    }

    private static boolean hasDeadNodes(RoutingAllocation allocation) {
        for (RoutingNode routingNode : allocation.routingNodes()) {
            if (allocation.nodes().getDataNodes().containsKey(routingNode.nodeId()) == false) {
                return true;
            }
        }
        return false;
    }

    private void reroute(RoutingAllocation allocation, RerouteStrategy rerouteStrategy) {
        assert hasDeadNodes(allocation) == false : "dead nodes should be explicitly cleaned up. See disassociateDeadNodes";
        assert hasAutoExpandReplicaChanges(allocation.metadata(), () -> allocation) == false
            : "auto-expand replicas out of sync with number of nodes in the cluster";
        assert assertInitialized();
        rerouteStrategy.removeDelayMarkers(allocation);
        allocateExistingUnassignedShards(allocation); // try to allocate existing shard copies first
        rerouteStrategy.execute(allocation);
        assert RoutingNodes.assertShardStats(allocation.routingNodes());
    }

    private void allocateExistingUnassignedShards(RoutingAllocation allocation) {
        allocation.routingNodes().unassigned().sort(PriorityComparator.getAllocationComparator(allocation)); // sort for priority ordering

        for (final ExistingShardsAllocator existingShardsAllocator : existingShardsAllocators.values()) {
            existingShardsAllocator.beforeAllocation(allocation);
        }

        final RoutingNodes.UnassignedShards.UnassignedIterator primaryIterator = allocation.routingNodes().unassigned().iterator();
        while (primaryIterator.hasNext()) {
            final ShardRouting shardRouting = primaryIterator.next();
            if (shardRouting.primary()) {
                getAllocatorForShard(shardRouting, allocation).allocateUnassigned(shardRouting, allocation, primaryIterator);
            }
        }

        for (final ExistingShardsAllocator existingShardsAllocator : existingShardsAllocators.values()) {
            existingShardsAllocator.afterPrimariesBeforeReplicas(
                allocation,
                shardRouting -> getAllocatorForShard(shardRouting, allocation) == existingShardsAllocator
            );
        }

        final RoutingNodes.UnassignedShards.UnassignedIterator replicaIterator = allocation.routingNodes().unassigned().iterator();
        while (replicaIterator.hasNext()) {
            final ShardRouting shardRouting = replicaIterator.next();
            if (shardRouting.primary() == false) {
                getAllocatorForShard(shardRouting, allocation).allocateUnassigned(shardRouting, allocation, replicaIterator);
            }
        }
    }

    /**
     * Creates a cluster state listener that resets allocation failures. For example, reset when a new node joins a cluster. Resetting
     * counter on new node join covers a variety of use cases, such as rolling update, version change, node restarts.
     */
    public void addAllocFailuresResetListenerTo(ClusterService clusterService) {
        // batched cluster update executor, runs reroute once per batch
        // set retryFailed=true to trigger failures reset during reroute
        var taskQueue = clusterService.createTaskQueue("reset-allocation-failures", Priority.NORMAL, (batchCtx) -> {
            batchCtx.taskContexts().forEach((taskCtx) -> taskCtx.success(() -> {}));
            return rerouteWithResetFailedCounter(batchCtx.initialState());
        });

        clusterService.addListener((changeEvent) -> {
            if (shouldResetAllocationFailures(changeEvent)) {
                taskQueue.submitTask("reset-allocation-failures", (e) -> { assert MasterService.isPublishFailureException(e); }, null);
            }
        });
    }

    /**
     *  We should reset allocation/relocation failure count to allow further retries when:
     *
     *  1. A new node joins the cluster.
     *  2. A node shutdown metadata is added that could lead to a node being removed or replaced in the cluster.
     *
     * Note that removing a non-RESTART shutdown metadata from a node that is still in the cluster is treated similarly and
     * will cause resetting the allocation/relocation failures.
     */
    private boolean shouldResetAllocationFailures(ClusterChangedEvent changeEvent) {
        final var clusterState = changeEvent.state();

        if (clusterState.getRoutingNodes().hasAllocationFailures() == false
            && clusterState.getRoutingNodes().hasRelocationFailures() == false) {
            return false;
        }
        if (changeEvent.nodesAdded()) {
            return true;
        }

        final var currentNodeShutdowns = clusterState.metadata().nodeShutdowns();
        final var previousNodeShutdowns = changeEvent.previousState().metadata().nodeShutdowns();

        if (currentNodeShutdowns.equals(previousNodeShutdowns)) {
            return false;
        }

        for (var currentShutdown : currentNodeShutdowns.getAll().entrySet()) {
            var previousNodeShutdown = previousNodeShutdowns.get(currentShutdown.getKey());
            if (currentShutdown.equals(previousNodeShutdown)) {
                continue;
            }
            // A RESTART doesn't necessarily move around shards, so no need to consider it for a reset.
            // Furthermore, once the node rejoins after restarting, there will be a reset if necessary.
            if (currentShutdown.getValue().getType() == SingleNodeShutdownMetadata.Type.RESTART) {
                continue;
            }
            // A node with no shutdown marker or a RESTART marker receives a non-RESTART shutdown marker
            if (previousNodeShutdown == null || previousNodeShutdown.getType() == Type.RESTART) {
                return true;
            }
        }

        for (var previousShutdown : previousNodeShutdowns.getAll().entrySet()) {
            var nodeId = previousShutdown.getKey();
            // A non-RESTART marker is removed but the node is still in the cluster. We could re-attempt failed relocations/allocations.
            if (currentNodeShutdowns.get(nodeId) == null
                && previousShutdown.getValue().getType() != SingleNodeShutdownMetadata.Type.RESTART
                && clusterState.nodes().get(nodeId) != null) {
                return true;
            }
        }

        return false;
    }

    private ClusterState rerouteWithResetFailedCounter(ClusterState clusterState) {
        RoutingAllocation allocation = createMutableRoutingAllocation(clusterState, currentNanoTime());
        allocation.routingNodes().resetFailedCounter(allocation);
        reroute(allocation, routingAllocation -> shardsAllocator.allocate(routingAllocation, ActionListener.noop()));
        return buildResultAndLogHealthChange(clusterState, allocation, "reroute with reset failed counter");
    }

    private static void disassociateDeadNodes(RoutingAllocation allocation) {
        for (Iterator<RoutingNode> it = allocation.routingNodes().mutableIterator(); it.hasNext();) {
            RoutingNode node = it.next();
            if (allocation.nodes().getDataNodes().containsKey(node.nodeId())) {
                // its a live node, continue
                continue;
            }

            var nodeShutdownMetadata = allocation.metadata().nodeShutdowns().get(node.nodeId(), Type.RESTART);
            var unassignedReason = nodeShutdownMetadata != null ? UnassignedInfo.Reason.NODE_RESTARTING : UnassignedInfo.Reason.NODE_LEFT;
            boolean delayedDueToKnownRestart = nodeShutdownMetadata != null && nodeShutdownMetadata.getAllocationDelay().nanos() > 0;

            // now, go over all the shards routing on the node, and fail them
            for (ShardRouting shardRouting : node.copyShards()) {
                final IndexMetadata indexMetadata = allocation.metadata().indexMetadata(shardRouting.index());
                boolean delayed = delayedDueToKnownRestart
                    || INDEX_DELAYED_NODE_LEFT_TIMEOUT_SETTING.get(indexMetadata.getSettings()).nanos() > 0;

                UnassignedInfo unassignedInfo = new UnassignedInfo(
                    unassignedReason,
                    "node_left [" + node.nodeId() + "]",
                    null,
                    0,
                    allocation.getCurrentNanoTime(),
                    System.currentTimeMillis(),
                    delayed,
                    AllocationStatus.NO_ATTEMPT,
                    Collections.emptySet(),
                    shardRouting.currentNodeId()
                );
                allocation.routingNodes().failShard(shardRouting, unassignedInfo, allocation.changes(), allocation.metadata());
            }
            // its a dead node, remove it, note, its important to remove it *after* we apply failed shard
            // since it relies on the fact that the RoutingNode exists in the list of nodes
            it.remove();
        }
    }

    private static void applyStartedShards(RoutingAllocation routingAllocation, List<ShardRouting> startedShardEntries) {
        assert startedShardEntries.isEmpty() == false : "non-empty list of started shard entries expected";
        RoutingNodes routingNodes = routingAllocation.routingNodes();
        for (ShardRouting startedShard : startedShardEntries) {
            assert startedShard.initializing() : "only initializing shards can be started";
            assert routingAllocation.metadata().lookupProject(startedShard.index()).isPresent()
                : "shard started for unknown index (shard entry: " + startedShard + ")";
            assert startedShard == routingNodes.getByAllocationId(startedShard.shardId(), startedShard.allocationId().getId())
                : "shard routing to start does not exist in routing table, expected: "
                    + startedShard
                    + " but was: "
                    + routingNodes.getByAllocationId(startedShard.shardId(), startedShard.allocationId().getId());
            long expectedShardSize = routingAllocation.metadata().indexMetadata(startedShard.index()).isSearchableSnapshot()
                ? startedShard.getExpectedShardSize()
                : ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE;
            routingNodes.startShard(startedShard, routingAllocation.changes(), expectedShardSize);
        }
    }

    /**
     * Create a query context useful for making multiple allocation queries for a particular cluster state
     *
     * @param clusterState The cluster state to use as the basis for the queries
     * @param clusterInfo The cluster info to use as the basis for the queries
     * @param snapshotShardSizeInfo The snapshot shard size info to use as the basis for the queries
     * @return An {@link AllocationQueryContext}
     */
    public AllocationQueryContext createAllocationQueryContext(
        ClusterState clusterState,
        ClusterInfo clusterInfo,
        SnapshotShardSizeInfo snapshotShardSizeInfo
    ) {
        final RoutingAllocation allocation = new ImmutableRoutingAllocation(
            allocationDeciders,
            clusterState,
            clusterInfo,
            snapshotShardSizeInfo,
            System.nanoTime(),
            preserveDecisionLabels
        );
        return new AllocationQueryContext(allocation, allocationDeciders);
    }

    private RoutingAllocation createImmutableRoutingAllocation(ClusterState clusterState, long currentNanoTime) {
        return new ImmutableRoutingAllocation(
            allocationDeciders,
            clusterState,
            clusterInfoService.getClusterInfo(),
            snapshotsInfoService.snapshotShardSizes(),
            currentNanoTime,
            preserveDecisionLabels
        );
    }

    private RoutingAllocation createMutableRoutingAllocation(ClusterState clusterState, long currentNanoTime) {
        return createMutableRoutingAllocation(clusterState, currentNanoTime, shardChangesObserver);
    }

    private RoutingAllocation createMutableRoutingAllocation(
        ClusterState clusterState,
        long currentNanoTime,
        RoutingChangesObserver observer
    ) {
        return new MutableRoutingAllocation(
            allocationDeciders,
            clusterState.mutableRoutingNodes(),
            clusterState,
            clusterInfoService.getClusterInfo(),
            snapshotsInfoService.snapshotShardSizes(),
            currentNanoTime,
            false,
            observer,
            preserveDecisionLabels,
            restoreInProgressUpdaterFactory.get()
        );
    }

    /** override this to control time based decisions during allocation */
    protected long currentNanoTime() {
        return System.nanoTime();
    }

    public void cleanCaches() {
        assert assertInitialized();
        existingShardsAllocators.values().forEach(ExistingShardsAllocator::cleanCaches);
    }

    public int getNumberOfInFlightFetches() {
        assert assertInitialized();
        return existingShardsAllocators.values().stream().mapToInt(ExistingShardsAllocator::getNumberOfInFlightFetches).sum();
    }

    public ShardAllocationDecision explainShardAllocation(
        ShardRouting shardRouting,
        ClusterState clusterState,
        RoutingAllocation.DebugMode debugMode
    ) {
        RoutingAllocation immutableRoutingAllocation = createImmutableRoutingAllocation(clusterState, System.nanoTime());
        immutableRoutingAllocation.setDebugMode(debugMode);
        return explainShardAllocation(shardRouting, immutableRoutingAllocation);
    }

    public ShardAllocationDecision explainShardAllocation(ShardRouting shardRouting, RoutingAllocation allocation) {
        assert allocation.debugDecision();
        AllocateUnassignedDecision allocateDecision = shardRouting.unassigned()
            ? explainUnassignedShardAllocation(shardRouting, allocation)
            : AllocateUnassignedDecision.NOT_TAKEN;
        if (allocateDecision.isDecisionTaken()) {
            return new ShardAllocationDecision(allocateDecision, MoveDecision.NOT_TAKEN);
        } else {
            return shardsAllocator.explainShardAllocation(shardRouting, allocation);
        }
    }

    public Function<ShardRouting, ShardAllocationDecision> explainAssignedShardAllocationFunction(
        ClusterState clusterState,
        RoutingAllocation.DebugMode debugMode
    ) {
        assert debugMode == RoutingAllocation.DebugMode.ON || debugMode == RoutingAllocation.DebugMode.EXCLUDE_YES_DECISIONS;
        RoutingAllocation allocation = createImmutableRoutingAllocation(clusterState, System.nanoTime());
        allocation.setDebugMode(debugMode);
        assert allocation.debugDecision();
        final Function<ShardRouting, ShardAllocationDecision> explainFunction = shardsAllocator.explainShardAllocationFunction(allocation);
        if (Assertions.ENABLED) {
            return shard -> {
                assert shard.unassigned() == false;
                return explainFunction.apply(shard);
            };
        } else {
            return explainFunction;
        }
    }

    private AllocateUnassignedDecision explainUnassignedShardAllocation(ShardRouting shardRouting, RoutingAllocation routingAllocation) {
        assert shardRouting.unassigned();
        assert routingAllocation.debugDecision();
        assert assertInitialized();
        final ExistingShardsAllocator existingShardsAllocator = getAllocatorForShard(shardRouting, routingAllocation);
        final AllocateUnassignedDecision decision = existingShardsAllocator.explainUnassignedShardAllocation(
            shardRouting,
            routingAllocation
        );
        if (decision.isDecisionTaken()) {
            return decision;
        }
        return AllocateUnassignedDecision.NOT_TAKEN;
    }

    private ExistingShardsAllocator getAllocatorForShard(ShardRouting shardRouting, RoutingAllocation routingAllocation) {
        assert assertInitialized();
        Index index = shardRouting.index();
        final String allocatorName = ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.get(
            routingAllocation.metadata().indexMetadata(index).getSettings()
        );
        final ExistingShardsAllocator existingShardsAllocator = existingShardsAllocators.get(allocatorName);
        return existingShardsAllocator != null ? existingShardsAllocator : new NotFoundAllocator(allocatorName);
    }

    private boolean assertInitialized() {
        assert existingShardsAllocators != null : "must have set allocators first";
        return true;
    }

    // exposed for tests whose behaviour depends on this
    boolean isBalancedShardsAllocator() {
        return shardsAllocator instanceof BalancedShardsAllocator;
    }

    private static class NotFoundAllocator implements ExistingShardsAllocator {
        private final String allocatorName;

        private NotFoundAllocator(String allocatorName) {
            this.allocatorName = allocatorName;
        }

        @Override
        public void beforeAllocation(RoutingAllocation allocation) {}

        @Override
        public void afterPrimariesBeforeReplicas(RoutingAllocation allocation, Predicate<ShardRouting> isRelevantShardPredicate) {}

        @Override
        public void allocateUnassigned(
            ShardRouting shardRouting,
            RoutingAllocation allocation,
            UnassignedAllocationHandler unassignedAllocationHandler
        ) {
            unassignedAllocationHandler.removeAndIgnore(AllocationStatus.NO_VALID_SHARD_COPY, allocation.changes());
        }

        @Override
        public AllocateUnassignedDecision explainUnassignedShardAllocation(ShardRouting unassignedShard, RoutingAllocation allocation) {
            assert unassignedShard.unassigned();
            assert allocation.debugDecision();
            final List<NodeAllocationResult> nodeAllocationResults = new ArrayList<>(allocation.nodes().getSize());
            for (DiscoveryNode discoveryNode : allocation.nodes()) {
                nodeAllocationResults.add(
                    new NodeAllocationResult(
                        discoveryNode,
                        null,
                        allocation.decision(
                            Decision.NO,
                            "allocator_plugin",
                            "finding the previous copies of this shard requires an allocator called [%s] but "
                                + "that allocator was not found; perhaps the corresponding plugin is not installed",
                            allocatorName
                        )
                    )
                );
            }
            return AllocateUnassignedDecision.no(AllocationStatus.NO_VALID_SHARD_COPY, nodeAllocationResults);
        }

        @Override
        public void cleanCaches() {}

        @Override
        public void applyStartedShards(List<ShardRouting> startedShards, RoutingAllocation allocation) {}

        @Override
        public void applyFailedShards(List<FailedShard> failedShards, RoutingAllocation allocation) {}

        @Override
        public int getNumberOfInFlightFetches() {
            return 0;
        }
    }

    /**
     * this class is used to describe results of applying a set of
     * {@link org.elasticsearch.cluster.routing.allocation.command.AllocationCommand}
     */
    public record CommandsResult(
        /**
         * Explanation for the reroute actions
         */
        RoutingExplanations explanations,
        /**
         * Resulting cluster state, to be removed when REST compatibility with
         * {@link org.elasticsearch.Version#V_8_6_0} / {@link RestApiVersion#V_8} no longer needed
         */
        ClusterState clusterState
    ) {}
}
