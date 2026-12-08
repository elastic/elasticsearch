/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices.cluster;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;

import java.util.HashMap;

/// Where the time of one [IndicesClusterStateService#doApplyClusterState] call went.
public final class ICSSApplyStats {

    private static final Logger logger = LogManager.getLogger(ICSSApplyStats.class);

    /// The apply in progress, if any. Only the applier thread that started it may record into it.
    private static volatile ICSSApplyStats current;

    final long startNanos = System.nanoTime();
    private final Thread applierThread = Thread.currentThread();
    long routingNodesNanos;
    long updatePendingAllocationTrackerNanos;
    long deleteIndicesNanos;
    long removeIndicesAndShardsNanos;
    long updateIndicesNanos;
    long createIndicesAndUpdateShardsNanos;
    /// Shards whose creation was deferred to a background retry because their shard lock was held.
    int shardLockUnavailable;
    private final OpStats[] opStats = new OpStats[Op.values().length];

    ICSSApplyStats() {
        for (int i = 0; i < opStats.length; i++) {
            opStats[i] = new OpStats();
        }
    }

    /// Operations timed individually within the phases of [IndicesClusterStateService#doApplyClusterState].
    public enum Op {
        REMOVE_DELETED_INDEX("delete_indices.remove_index"),
        DELETE_UNASSIGNED_INDEX("delete_indices.delete_unassigned_index"),
        VERIFY_INDEX_IS_DELETED("delete_indices.verify_index_is_deleted"),
        REMOVE_INDEX("remove_indices_and_shards.remove_index"),
        REMOVE_SHARD("remove_indices_and_shards.remove_shard"),
        UPDATE_METADATA("update_indices.update_metadata"),
        UPDATE_MAPPING("update_indices.update_mapping"),
        // Index creation
        CREATE_INDEX("create_indices_and_update_shards.create_index"),
        CREATE_INDEX_MAPPING("create_indices_and_update_shards.create_index_mapping"),
        CREATE_INDEX_SETTINGS("create_index.settings"),
        CREATE_INDEX_INDEX_MODULE("create_index.index_module"),
        CREATE_INDEX_NEW_INDEX_SERVICE("create_index.new_index_service"),
        CREATE_INDEX_BEFORE_INDEX_CREATED("create_index.new_index_service.before_index_created"),
        CREATE_INDEX_SERVICE("create_index.index_service"),
        ANALYSIS_FACTORIES("create_index.index_service.analysis_build.factories"),
        ANALYSIS_ANALYZERS("create_index.index_service.analysis_build.analyzers"),
        ANALYSIS_NORMALIZERS("create_index.index_service.analysis_build.normalizers"),
        ANALYSIS_ANALYZER_CACHE_KEY("create_index.index_service.analysis_build.analyzer_cache_key"),
        ANALYSIS_ANALYZER_CACHE_HIT("create_index.index_service.analysis_build.analyzer_cache_hit"),
        ANALYSIS_ANALYZER_CACHE_MISS("create_index.index_service.analysis_build.analyzer_cache_miss"),
        ANALYSIS_ANALYZER_UNCACHED("create_index.index_service.analysis_build.analyzer_uncached"),
        CREATE_INDEX_ANALYSIS_BUILD("create_index.index_service.analysis_build"),
        CREATE_INDEX_MAPPER_SERVICE("create_index.index_service.mapper_service"),
        CREATE_INDEX_SERVICE_CONSTRUCTOR("create_index.index_service.constructor"),
        CREATE_INDEX_AFTER_INDEX_CREATED("create_index.after_index_created"),
        CREATE_INDEX_DANGLING_INDICES_INFO("create_index.dangling_indices_info"),
        // Mapping creation
        MAPPING_PARSE("create_index_mapping.parse"),
        MAPPING_PARSE_DECODE("create_index_mapping.parse.decode"),
        MAPPING_PARSE_TO_BUILDER("create_index_mapping.parse.to_builder"),
        MAPPING_PARSE_TO_BUILDER_ROOT("create_index_mapping.parse.to_builder.root"),
        MAPPING_DYNAMIC_TEMPLATE_VALIDATION("create_index_mapping.parse.to_builder.root.dynamic_template_validation"),
        MAPPING_DYNAMIC_TEMPLATE_VALIDATION_FAILED_ATTEMPT(
            "create_index_mapping.parse.to_builder.root.dynamic_template_validation.failed_attempt"
        ),
        MAPPING_BUILD("create_index_mapping.build"),
        MAPPING_NEW_DOCUMENT_MAPPER("create_index_mapping.new_document_mapper"),
        // Create shard
        CREATE_SHARD("create_indices_and_update_shards.create_shard"),
        CREATE_SHARD_PREPARE("create_shard.prepare"),
        CREATE_SHARD_INDEX_SERVICE_CREATE_SHARD("create_shard.index_service_create_shard"),
        CREATE_SHARD_BEFORE_LISTENERS("create_shard.index_service_create_shard.before_listeners"),
        CREATE_SHARD_SHARD_LOCK("create_shard.index_service_create_shard.shard_lock"),
        CREATE_SHARD_LOAD_SHARD_PATH("create_shard.index_service_create_shard.load_shard_path"),
        CREATE_SHARD_SELECT_NEW_PATH("create_shard.index_service_create_shard.select_new_path"),
        CREATE_SHARD_DIRECTORY("create_shard.index_service_create_shard.directory"),
        CREATE_SHARD_STORE("create_shard.index_service_create_shard.store"),
        CREATE_SHARD_INDEX_SHARD("create_shard.index_service_create_shard.index_shard"),
        CREATE_SHARD_AFTER_LISTENERS("create_shard.index_service_create_shard.after_listeners"),
        CREATE_SHARD_ENQUEUE_RECOVERY("create_shard.enqueue_recovery"),
        PERSIST_SHARD_STATE("shard_state.persist"),
        SHARD_STATE_FILE_FSYNC("shard_state.file_fsync"),
        SHARD_STATE_DIRECTORY_FSYNC("shard_state.directory_fsync"),
        UPDATE_SHARD("create_indices_and_update_shards.update_shard");

        private final String fieldName;

        Op(String fieldName) {
            this.fieldName = fieldName;
        }
    }

    /// Count and total time of one [Op] in this apply, and its slowest occurrence.
    private static final class OpStats {
        int count;
        long nanos;
        @Nullable
        Object slowestTarget;
        long slowestNanos;
    }

    /// Starts recording on the calling (applier) thread, until [#end]
    void begin() {
        current = this;
    }

    void end() {
        current = null;
    }

    /// Records into the apply in progress on the calling thread, if there is one. Lets code outside of the cluster state service
    /// contribute without having the stats passed down to it.
    public static void recordIfApplying(Op op, Object target, long startNanos) {
        final ICSSApplyStats stats = current;
        if (stats != null && stats.applierThread == Thread.currentThread()) {
            stats.record(op, target, startNanos);
        }
    }

    static long timeNanos(Runnable runnable) {
        final long startNanos = System.nanoTime();
        runnable.run();
        return System.nanoTime() - startNanos;
    }

    /// Records one occurrence of `op` on `target` (an index or a shard id) that started at `startNanos`.
    void record(Op op, Object target, long startNanos) {
        final long elapsedNanos = System.nanoTime() - startNanos;
        final var stats = opStats[op.ordinal()];
        stats.count++;
        stats.nanos += elapsedNanos;
        if (elapsedNanos > stats.slowestNanos) {
            stats.slowestTarget = target;
            stats.slowestNanos = elapsedNanos;
        }
    }

    /// Logs where the time of the apply went, at `INFO` if it took at least `threshold` and at `DEBUG` otherwise.
    void log(ClusterChangedEvent event, TimeValue threshold) {
        final long totalNanos = System.nanoTime() - startNanos;
        final boolean aboveThreshold = totalNanos >= threshold.nanos();
        if (aboveThreshold == false && logger.isDebugEnabled() == false) {
            return;
        }
        final ClusterState state = event.state();
        final RoutingNode localRoutingNode = state.getRoutingNodes().node(state.nodes().getLocalNodeId());
        final int localShards = localRoutingNode == null ? 0 : localRoutingNode.size();

        final String prefix = "elasticsearch.indices_cluster_state_service.apply.";
        final var fields = new HashMap<String, Object>();
        fields.put(prefix + "cluster_state_term", state.term());
        fields.put(prefix + "cluster_state_version", state.version());
        fields.put(prefix + "local_shards", localShards);
        fields.put(prefix + "duration", toMillis(totalNanos));
        fields.put(prefix + "routing_nodes_duration", toMillis(routingNodesNanos));
        fields.put(prefix + "update_pending_allocation_tracker_duration", toMillis(updatePendingAllocationTrackerNanos));
        fields.put(prefix + "delete_indices_duration", toMillis(deleteIndicesNanos));
        fields.put(prefix + "remove_indices_and_shards_duration", toMillis(removeIndicesAndShardsNanos));
        fields.put(prefix + "update_indices_duration", toMillis(updateIndicesNanos));
        fields.put(prefix + "create_indices_and_update_shards_duration", toMillis(createIndicesAndUpdateShardsNanos));
        fields.put(prefix + "shard_lock_unavailable", shardLockUnavailable);

        final var opsSummary = new StringBuilder();
        for (Op op : Op.values()) {
            final var stats = opStats[op.ordinal()];
            final String opPrefix = prefix + op.fieldName + ".";
            fields.put(opPrefix + "count", stats.count);
            fields.put(opPrefix + "duration", toMillis(stats.nanos));
            if (stats.count == 0) {
                continue;
            }
            fields.put(opPrefix + "slowest", String.valueOf(stats.slowestTarget));
            fields.put(opPrefix + "slowest_duration", toMillis(stats.slowestNanos));
            opsSummary.append(opsSummary.isEmpty() ? "" : ", ")
                .append('[')
                .append(op.fieldName)
                .append("] x")
                .append(stats.count)
                .append(" in [")
                .append(TimeValue.timeValueNanos(stats.nanos))
                .append("] (slowest ")
                .append(stats.slowestTarget)
                .append(" in [")
                .append(TimeValue.timeValueNanos(stats.slowestNanos))
                .append("])");
        }

        final var message = new ESLogMessage(
            "applying cluster state [term={}, version={}] with [{}] local shards took [{}] in IndicesClusterStateService, "
                + "which is {} the threshold of [{}]: [{}] to build routing nodes, [{}] to update pending allocations, "
                + "[{}] to delete indices, [{}] to remove indices and shards, [{}] to update indices, "
                + "[{}] to create indices and update shards, [{}] shard locks unavailable; operations: {}",
            state.term(),
            state.version(),
            localShards,
            TimeValue.timeValueNanos(totalNanos),
            aboveThreshold ? "above" : "below",
            threshold,
            TimeValue.timeValueNanos(routingNodesNanos),
            TimeValue.timeValueNanos(updatePendingAllocationTrackerNanos),
            TimeValue.timeValueNanos(deleteIndicesNanos),
            TimeValue.timeValueNanos(removeIndicesAndShardsNanos),
            TimeValue.timeValueNanos(updateIndicesNanos),
            TimeValue.timeValueNanos(createIndicesAndUpdateShardsNanos),
            shardLockUnavailable,
            opsSummary.isEmpty() ? "none" : opsSummary
        ).withFields(fields);
        logger.log(aboveThreshold ? Level.INFO : Level.DEBUG, message);
    }

    private static long toMillis(long nanos) {
        return TimeValue.timeValueNanos(nanos).millis();
    }
}
