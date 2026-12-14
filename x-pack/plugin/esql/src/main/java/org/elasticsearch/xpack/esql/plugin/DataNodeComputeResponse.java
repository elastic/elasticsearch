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
import org.elasticsearch.compute.operator.exchange.ExchangeService;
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

    /** Also guards the sink creation by the data node request; see {@link ExchangeService#SINK_CREATED_BY_DATA_REQUEST}. */
    private static final TransportVersion ESQL_DATA_NODE_PAGES_SENT = TransportVersion.fromName("esql_data_node_exchange_protocol");
    private final DriverCompletionInfo completionInfo;
    private final Map<ShardId, Exception> shardLevelFailures;
    /** In place of the number of pages sent, see {@link #refusedResponse()}. */
    private static final long REFUSED = -2;

    /** Pages the data node pushed through its exchange sink, or -1 when unknown (older nodes); see {@link #pagesSent()}. */
    private final long pagesSent;
    private final int nodeQueueSize;
    private final long serviceTimeEWMA;

    DataNodeComputeResponse(DriverCompletionInfo completionInfo, Map<ShardId, Exception> shardLevelFailures) {
        this(completionInfo, shardLevelFailures, -1);
    }

    DataNodeComputeResponse(DriverCompletionInfo completionInfo, Map<ShardId, Exception> shardLevelFailures, long pagesSent) {
        this(completionInfo, shardLevelFailures, pagesSent, UNKNOWN_LOAD, UNKNOWN_LOAD);
    }

    private DataNodeComputeResponse(
        DriverCompletionInfo completionInfo,
        Map<ShardId, Exception> shardLevelFailures,
        long pagesSent,
        int nodeQueueSize,
        long serviceTimeEWMA
    ) {
        this.completionInfo = completionInfo;
        this.shardLevelFailures = shardLevelFailures;
        this.pagesSent = pagesSent;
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
            this.pagesSent = in.getTransportVersion().supports(ESQL_DATA_NODE_PAGES_SENT) ? in.readZLong() : -1;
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
            this.pagesSent = -1;
            return;
        }
        this.completionInfo = new ComputeResponse(in, threadContext).getCompletionInfo();
        this.shardLevelFailures = Map.of();
        this.pagesSent = -1;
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
            if (out.getTransportVersion().supports(ESQL_DATA_NODE_PAGES_SENT)) {
                out.writeZLong(pagesSent);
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
     * The number of pages the data node pushed through the exchange sink of this request, which the coordinator uses to
     * finish its remote sink as soon as it has received them all instead of asking the sink once more. {@code -1} when the
     * data node did not report it.
     */
    /**
     * The response of a data node that is shutting down and started nothing, to a request that was to create the exchange sink.
     * The value travels in place of the number of pages, so only a coordinator that left the sink to the request ever sees it.
     */
    static DataNodeComputeResponse refusedResponse() {
        return new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of(), REFUSED);
    }

    /**
     * Whether the data node turned the request away because it is shutting down, see {@link #refusedResponse()}.
     */
    boolean refused() {
        return pagesSent == REFUSED;
    }

    long pagesSent() {
        return pagesSent;
    }

    /**
     * This response with the load of the data node's {@code esql_worker} pool, see {@link ReplicaSelectionStats}.
     */
    DataNodeComputeResponse withNodeLoad(int queueSize, long executionTimeEWMA) {
        return new DataNodeComputeResponse(completionInfo, shardLevelFailures, pagesSent, queueSize, executionTimeEWMA);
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
