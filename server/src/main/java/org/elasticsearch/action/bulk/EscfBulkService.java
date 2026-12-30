/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.index.IndexingPressure;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Creates the {@link EscfBulkWriter}s of a node. The writers count the rows they hold in the node's coordinating
 * {@link IndexingPressure}, from the first row until its bulk is acknowledged, like the other bulks the node coordinates.
 */
public final class EscfBulkService {

    private final IndexingPressure indexingPressure;
    private final Executor executor;
    private final Recycler<BytesRef> recycler;
    private final EscfBulkWriter.Policy defaultPolicy;
    private final Supplier<TransportVersion> minTransportVersion;
    // the writers that have bulks to send or in flight, which share the bulks in flight of their policies
    private final Set<EscfBulkWriter> demandingWriters = ConcurrentHashMap.newKeySet();
    // the bytes that all the writers hold
    private final AtomicLong writerBytes = new AtomicLong();

    /**
     * @param executor settles the bulks and calls the writers back, off the threads that complete the bulks
     */
    public EscfBulkService(IndexingPressure indexingPressure, Executor executor, Recycler<BytesRef> recycler) {
        this(indexingPressure, executor, recycler, EscfBulkWriter.Policy.DEFAULT_BULKS_IN_FLIGHT);
    }

    /**
     * @param maxBulksInFlight the most bulks a default writer keeps in flight, usually the size of the write thread pool
     */
    public EscfBulkService(IndexingPressure indexingPressure, Executor executor, Recycler<BytesRef> recycler, int maxBulksInFlight) {
        this(indexingPressure, executor, recycler, maxBulksInFlight, () -> BulkShardRequest.BULK_SHARD_ESCF_BATCH);
    }

    /**
     * @param minTransportVersion checked when each batch starts so writers can use new array types after a rolling upgrade
     */
    public EscfBulkService(
        IndexingPressure indexingPressure,
        Executor executor,
        Recycler<BytesRef> recycler,
        int maxBulksInFlight,
        Supplier<TransportVersion> minTransportVersion
    ) {
        this.indexingPressure = indexingPressure;
        this.executor = executor;
        this.recycler = recycler;
        this.defaultPolicy = EscfBulkWriter.Policy.fromIndexingPressure(indexingPressure, maxBulksInFlight);
        this.minTransportVersion = minTransportVersion;
    }

    /** This node's {@link EscfBulkWriter.Policy#fromIndexingPressure} policy. */
    public EscfBulkWriter.Policy defaultPolicy() {
        return defaultPolicy;
    }

    /**
     * Creates a writer that indexes into {@code index} and charges its memory to the task's {@code breaker}. The breaker is used
     * from several threads, so it must be thread-safe.
     *
     * @param client     sends the bulks; one that sets the task as their parent cancels them with the task
     * @param onResponse reads the response of each bulk, such as {@link EscfBulkWriter.ResponseHandler#FAIL_ON_FAILED_ITEM}
     * @param onCapacity called from the executor when {@link EscfBulkWriter.Producer#hasCapacity()} may have turned true; it may
     *                   not be called once the executor is shut down, and may still be called after the writer finished
     */
    public EscfBulkWriter newWriter(
        Client client,
        CircuitBreaker breaker,
        String index,
        EscfBulkWriter.Policy policy,
        EscfBulkWriter.ResponseHandler onResponse,
        Runnable onCapacity
    ) {
        return new EscfBulkWriter(this, client, breaker, recycler, index, policy, onResponse, onCapacity);
    }

    boolean supportsBooleanArrayColumns() {
        return EscfArrayColumns.supportedBy(minTransportVersion.get()).booleans();
    }

    int demandingWriters() {
        return demandingWriters.size();
    }

    /**
     * Counts {@code writer} as demanding, or not.
     *
     * @return whether it stopped demanding
     */
    boolean setDemand(EscfBulkWriter writer, boolean demanding) {
        if (demanding) {
            demandingWriters.add(writer);
            return false;
        }
        return demandingWriters.remove(writer);
    }

    /** Wakes the writers that demand, since the share of one that stopped may let them send. */
    void wakeDemandingWritersBut(EscfBulkWriter writer) {
        for (EscfBulkWriter other : demandingWriters) {
            if (other != writer) {
                execute(other::wake);
            }
        }
    }

    void addWriterBytes(long bytes) {
        writerBytes.addAndGet(bytes);
    }

    /** The bytes that the writers hold, which indexing pressure counts. */
    long writerBytes() {
        return writerBytes.get();
    }

    IndexingPressure indexingPressure() {
        return indexingPressure;
    }

    /**
     * Runs a callback on the executor. On shutdown it is dropped, not run here, since the caller may hold a lock it takes.
     */
    void execute(Runnable callback) {
        try {
            executor.execute(callback);
        } catch (EsRejectedExecutionException e) {
            assert e.isExecutorShutdown() : e;
        }
    }

    /**
     * Runs {@code task} on the executor, or here on shutdown. For work that must happen, like settling a bulk.
     */
    void executeOrRun(Runnable task) {
        try {
            executor.execute(task);
        } catch (EsRejectedExecutionException e) {
            task.run();
        }
    }
}
