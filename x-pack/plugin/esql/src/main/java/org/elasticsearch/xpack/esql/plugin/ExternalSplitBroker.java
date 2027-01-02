/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.RendezvousSplitAssigner;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Coordinator-side work-stealing broker for a single multi-node paged reducing external source.
 * Wraps the coordinator {@link ExternalSliceQueue} and serves batches on worker pull RPCs;
 * missing, closed, or cancelled pulls fail closed (never {@code eof = true}).
 */
final class ExternalSplitBroker implements Releasable {

    private final Object lock = new Object();
    private final ExternalSliceQueue queue;
    private final int workerCount;
    private final BooleanSupplier queryCancelled;
    private final boolean affinityEnabled;
    private final String[] candidateNodeIds;
    private final long[] candidateNodeHashes;
    @Nullable
    private final TopKBoundRelay topKBoundRelay;
    private final Set<ActionListener<NextExternalSplitsResponse>> waitingPulls = new LinkedHashSet<>();
    private volatile boolean closed;

    ExternalSplitBroker(ExternalSliceQueue queue, int workerCount, BooleanSupplier queryCancelled) {
        this(queue, workerCount, queryCancelled, List.of(), false, null);
    }

    ExternalSplitBroker(
        ExternalSliceQueue queue,
        int workerCount,
        BooleanSupplier queryCancelled,
        List<String> candidateNodeIds,
        boolean affinityEnabled
    ) {
        this(queue, workerCount, queryCancelled, candidateNodeIds, affinityEnabled, null);
    }

    ExternalSplitBroker(
        ExternalSliceQueue queue,
        int workerCount,
        BooleanSupplier queryCancelled,
        List<String> candidateNodeIds,
        boolean affinityEnabled,
        @Nullable TopKBoundRelay topKBoundRelay
    ) {
        this.queue = Objects.requireNonNull(queue);
        this.workerCount = Math.max(1, workerCount);
        this.queryCancelled = Objects.requireNonNull(queryCancelled);
        this.affinityEnabled = affinityEnabled;
        this.topKBoundRelay = topKBoundRelay;
        String[] sortedIds = Objects.requireNonNull(candidateNodeIds).toArray(String[]::new);
        Arrays.sort(sortedIds);
        this.candidateNodeIds = sortedIds;
        this.candidateNodeHashes = new long[sortedIds.length];
        for (int i = 0; i < sortedIds.length; i++) {
            this.candidateNodeHashes[i] = RendezvousSplitAssigner.nodeHash(sortedIds[i]);
        }
        if (affinityEnabled) {
            // Keep refill-page coalescing aligned with the broker's HRW owner set.
            this.queue.setAffinityNodeIds(List.of(this.candidateNodeIds));
        }
    }

    ExternalSliceQueue queue() {
        return queue;
    }

    @Nullable
    TopKBoundRelay topKBoundRelay() {
        return topKBoundRelay;
    }

    /**
     * Computes a tapered batch size: requests up to {@code maxSplits}, shrinking to
     * {@code ceilDiv(remaining, workerCount)} as the tail drains so one worker does not hoard
     * all remaining splits.
     */
    static int computeBatchSize(int remaining, int maxSplits, int workerCount) {
        int requested = Math.max(1, maxSplits);
        int workers = Math.max(1, workerCount);
        int fairShare = Math.max(1, Math.ceilDiv(Math.max(1, remaining), workers));
        return Math.min(requested, fairShare);
    }

    void nextSplits(int maxSplits, @Nullable CancellableTask task, ActionListener<NextExternalSplitsResponse> outListener) {
        nextSplits(maxSplits, null, null, task, outListener);
    }

    void nextSplits(
        int maxSplits,
        @Nullable String pullerNodeId,
        @Nullable CancellableTask task,
        ActionListener<NextExternalSplitsResponse> outListener
    ) {
        nextSplits(maxSplits, pullerNodeId, null, task, outListener);
    }

    void nextSplits(
        int maxSplits,
        @Nullable String pullerNodeId,
        @Nullable TopKRelayBound offeredBound,
        @Nullable CancellableTask task,
        ActionListener<NextExternalSplitsResponse> outListener
    ) {
        if (topKBoundRelay != null && offeredBound != null) {
            topKBoundRelay.mergeAndGet(offeredBound);
        }
        ActionListener<NextExternalSplitsResponse> listener = ActionListener.notifyOnce(outListener);
        tryServeOrWait(maxSplits, pullerNodeId, task, new AtomicBoolean(), listener);
    }

    private void tryServeOrWait(
        int maxSplits,
        @Nullable String pullerNodeId,
        @Nullable CancellableTask task,
        AtomicBoolean taskListenerRegistered,
        ActionListener<NextExternalSplitsResponse> listener
    ) {
        while (true) {
            final NextExternalSplitsResponse immediateResponse;
            final Exception immediateFailure;
            final boolean needRefill;
            synchronized (lock) {
                if (closed) {
                    immediateFailure = closedFailure();
                    immediateResponse = null;
                    needRefill = false;
                } else if ((task != null && task.isCancelled()) || queryCancelled.getAsBoolean()) {
                    immediateFailure = task != null && task.isCancelled()
                        ? task.getTaskCancelledException()
                        : new TaskCancelledException("cancelled");
                    immediateResponse = null;
                    needRefill = false;
                } else {
                    ExternalSliceQueue.ListingState state = queue.listingState();
                    if (state.remaining() > 0) {
                        int batch = computeBatchSize(state.remaining(), maxSplits, workerCount);
                        final List<ExternalSplit> taken;
                        int targetIdx = affinityEnabled && pullerNodeId != null ? Arrays.binarySearch(candidateNodeIds, pullerNodeId) : -1;
                        if (targetIdx >= 0) {
                            int window = (int) Math.min((long) workerCount * batch, Integer.MAX_VALUE);
                            long[] hashes = candidateNodeHashes;
                            taken = queue.nextSplitsForBrokerPreferring(
                                batch,
                                split -> RendezvousSplitAssigner.isPreferredOwner(split, targetIdx, hashes),
                                window,
                                workerCount
                            );
                        } else {
                            // Unknown pullers (or affinity disabled) take plain FIFO without mutating candidates.
                            taken = queue.nextSplitsForBroker(batch);
                        }
                        if (taken.isEmpty() == false) {
                            TopKRelayBound relayed = topKBoundRelay != null ? topKBoundRelay.current() : null;
                            immediateResponse = new NextExternalSplitsResponse(taken, false, queue.takePageWarnings(), relayed);
                            immediateFailure = null;
                            needRefill = false;
                        } else {
                            assert false : "broker queue must not skip splits via threshold";
                            immediateFailure = new IllegalStateException("broker queue drained unexpectedly");
                            immediateResponse = null;
                            needRefill = false;
                        }
                    } else if (state.needsRefill()) {
                        immediateResponse = null;
                        immediateFailure = null;
                        needRefill = true;
                    } else {
                        immediateResponse = new NextExternalSplitsResponse(List.of(), true, queue.takePageWarnings());
                        immediateFailure = null;
                        needRefill = false;
                    }
                }
            }
            if (immediateFailure != null) {
                listener.onFailure(immediateFailure);
                return;
            }
            if (immediateResponse != null) {
                listener.onResponse(immediateResponse);
                return;
            }
            assert needRefill;
            SubscribableListener<Void> waitListener = queue.refill(() -> closed || queryCancelled.getAsBoolean());
            if (waitListener.isDone()) {
                Exception refillFailure = queue.refillFailure();
                if (refillFailure != null) {
                    listener.onFailure(refillFailure);
                    return;
                }
                continue;
            }
            Exception parkedReject = null;
            synchronized (lock) {
                if (closed) {
                    parkedReject = closedFailure();
                } else if ((task != null && task.isCancelled()) || queryCancelled.getAsBoolean()) {
                    parkedReject = task != null && task.isCancelled()
                        ? task.getTaskCancelledException()
                        : new TaskCancelledException("cancelled");
                } else {
                    waitingPulls.add(listener);
                    queue.recordEmptyWait();
                }
            }
            if (parkedReject != null) {
                listener.onFailure(parkedReject);
                return;
            }
            if (task != null && taskListenerRegistered.compareAndSet(false, true)) {
                task.addListener(() -> cancelWaitingPull(listener, task));
            }
            waitListener.addListener(ActionListener.wrap(v -> {
                removeWaiting(listener);
                tryServeOrWait(maxSplits, pullerNodeId, task, taskListenerRegistered, listener);
            }, e -> {
                removeWaiting(listener);
                listener.onFailure(e);
            }));
            return;
        }
    }

    @Override
    public void close() {
        final List<ActionListener<NextExternalSplitsResponse>> toFail;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            toFail = List.copyOf(waitingPulls);
            waitingPulls.clear();
        }
        try {
            queue.close();
        } finally {
            if (toFail.isEmpty() == false) {
                Exception failure = closedFailure();
                for (ActionListener<NextExternalSplitsResponse> waiting : toFail) {
                    waiting.onFailure(failure);
                }
            }
        }
    }

    private Exception closedFailure() {
        return queryCancelled.getAsBoolean()
            ? new TaskCancelledException("cancelled")
            : new IllegalStateException("external split broker is closed");
    }

    private void cancelWaitingPull(ActionListener<NextExternalSplitsResponse> waiting, CancellableTask task) {
        final boolean removed;
        synchronized (lock) {
            removed = waitingPulls.remove(waiting);
        }
        if (removed) {
            waiting.onFailure(task.getTaskCancelledException());
        }
    }

    private void removeWaiting(ActionListener<NextExternalSplitsResponse> waiting) {
        synchronized (lock) {
            waitingPulls.remove(waiting);
        }
    }
}
