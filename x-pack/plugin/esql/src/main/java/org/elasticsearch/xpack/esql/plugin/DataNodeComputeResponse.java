/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.transport.TransportResponse;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * The compute result of {@link DataNodeRequest}
 */
final class DataNodeComputeResponse extends TransportResponse {

    private static final TransportVersion ESQL_DOCUMENTS_FOUND_AND_VALUES_LOADED = TransportVersion.fromName(
        "esql_documents_found_and_values_loaded"
    );
    static final TransportVersion ESQL_DATA_NODE_LOAD = TransportVersion.fromName("esql_data_node_load");

    /**
     * The value of {@link #nodeQueueSize()} and {@link #serviceTimeEWMA()} when the data node didn't report its load.
     */
    static final int UNKNOWN_LOAD = -1;

    private final DriverCompletionInfo completionInfo;
    private final Map<ShardId, Exception> shardLevelFailures;
    private final int nodeQueueSize;
    private final long serviceTimeEWMA;

    DataNodeComputeResponse(DriverCompletionInfo completionInfo, Map<ShardId, Exception> shardLevelFailures) {
        this(completionInfo, shardLevelFailures, UNKNOWN_LOAD, UNKNOWN_LOAD);
    }

    private DataNodeComputeResponse(
        DriverCompletionInfo completionInfo,
        Map<ShardId, Exception> shardLevelFailures,
        int nodeQueueSize,
        long serviceTimeEWMA
    ) {
        this.completionInfo = completionInfo;
        this.shardLevelFailures = shardLevelFailures;
        this.nodeQueueSize = nodeQueueSize;
        this.serviceTimeEWMA = serviceTimeEWMA;
    }

    DataNodeComputeResponse(StreamInput in, ThreadContext threadContext) throws IOException {
        if (supportsCompletionInfo(in.getTransportVersion())) {
            this.completionInfo = DriverCompletionInfo.readFrom(in, threadContext);
            this.shardLevelFailures = in.readMap(ShardId::new, StreamInput::readException);
            if (in.getTransportVersion().supports(ESQL_DATA_NODE_LOAD)) {
                this.nodeQueueSize = in.readInt();
                this.serviceTimeEWMA = in.readLong();
            } else {
                this.nodeQueueSize = UNKNOWN_LOAD;
                this.serviceTimeEWMA = UNKNOWN_LOAD;
            }
            return;
        }
        this.nodeQueueSize = UNKNOWN_LOAD;
        this.serviceTimeEWMA = UNKNOWN_LOAD;
        if (DataNodeComputeHandler.supportShardLevelRetryFailure(in.getTransportVersion())) {
            this.completionInfo = new DriverCompletionInfo(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                SearchLoadMetrics.EMPTY,
                0L,
                in.readCollectionAsImmutableList(DriverProfile::readFrom),
                List.of(),
                java.util.Map.of(),
                false,
                false,
                HeaderWarning.readWarningsFromThreadContext(threadContext)
            );
            this.shardLevelFailures = in.readMap(ShardId::new, StreamInput::readException);
            return;
        }
        this.completionInfo = new ComputeResponse(in, threadContext).getCompletionInfo();
        this.shardLevelFailures = Map.of();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (supportsCompletionInfo(out.getTransportVersion())) {
            completionInfo.writeTo(out);
            out.writeMap(shardLevelFailures, (o, v) -> v.writeTo(o), StreamOutput::writeException);
            if (out.getTransportVersion().supports(ESQL_DATA_NODE_LOAD)) {
                out.writeInt(nodeQueueSize);
                out.writeLong(serviceTimeEWMA);
            }
            return;
        }
        if (DataNodeComputeHandler.supportShardLevelRetryFailure(out.getTransportVersion())) {
            out.writeCollection(completionInfo.driverProfiles());
            out.writeMap(shardLevelFailures, (o, v) -> v.writeTo(o), StreamOutput::writeException);
            return;
        }
        if (shardLevelFailures.isEmpty() == false) {
            throw new IllegalStateException("shard level failures are not supported in old versions");
        }
        new ComputeResponse(completionInfo).writeTo(out);
    }

    private static boolean supportsCompletionInfo(TransportVersion version) {
        return version.supports(ESQL_DOCUMENTS_FOUND_AND_VALUES_LOADED);
    }

    public DriverCompletionInfo completionInfo() {
        return completionInfo;
    }

    Map<ShardId, Exception> shardLevelFailures() {
        return shardLevelFailures;
    }

    /**
     * This response with the load of the data node's {@code esql_worker} pool, see {@link ReplicaSelectionStats}.
     */
    DataNodeComputeResponse withNodeLoad(int queueSize, long executionTimeEWMA) {
        return new DataNodeComputeResponse(completionInfo, shardLevelFailures, queueSize, executionTimeEWMA);
    }

    /**
     * The tasks queued in the data node's {@code esql_worker} pool when it answered, or {@link #UNKNOWN_LOAD}.
     */
    int nodeQueueSize() {
        return nodeQueueSize;
    }

    /**
     * The EWMA of the execution time of the tasks of the data node's {@code esql_worker} pool in nanoseconds, or
     * {@link #UNKNOWN_LOAD}.
     */
    long serviceTimeEWMA() {
        return serviceTimeEWMA;
    }
}
