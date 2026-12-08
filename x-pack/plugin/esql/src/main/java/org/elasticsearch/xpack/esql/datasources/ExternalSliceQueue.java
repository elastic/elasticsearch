/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Thread-safe queue of {@link ExternalSplit} instances for parallel external source execution.
 * Analogous to {@code LuceneSliceQueue} but simpler: splits are claimed sequentially
 * via {@link #nextSplit()} until exhausted.
 * <p>
 * Data nodes use the lock-free array constructor. A coordinator paged listing uses
 * {@link #ExternalSliceQueue(List, ListingContinuation)}: a lock-guarded deque plus
 * single-flight {@link #refill(BooleanSupplier)} that appends the next LIST page.
 */
public final class ExternalSliceQueue {

    /** Lock-free path: data nodes, and coordinator scans that listed eagerly. */
    @Nullable
    private final ExternalSplit[] splits;
    @Nullable
    private final AtomicInteger index;

    /** Continuation path: coordinator paged listing. {@code lock} null means the array path. */
    @Nullable
    private final Object lock;
    @Nullable
    private final ArrayDeque<ExternalSplit> pending;
    @Nullable
    private volatile ListingContinuation continuation;
    @Nullable
    private volatile Refill refill;
    @Nullable
    private SubscribableListener<Void> inFlight;
    /** Splits returned by {@link #nextSplit()} that the producer has not {@link #releaseClaim()}ed. */
    private int claimed;
    @Nullable
    private SubscribableListener<Void> noClaimedFuture;
    private int discovered;
    private final List<String> pageWarnings = new ArrayList<>();

    public ExternalSliceQueue(List<ExternalSplit> splits) {
        this(splits, null);
    }

    public ExternalSliceQueue(List<ExternalSplit> splits, @Nullable ListingContinuation continuation) {
        if (splits == null) {
            throw new IllegalArgumentException("splits must not be null");
        }
        if (continuation == null) {
            this.splits = splits.toArray(ExternalSplit[]::new);
            this.index = new AtomicInteger(0);
            this.lock = null;
            this.pending = null;
            this.continuation = null;
            this.discovered = this.splits.length;
        } else {
            this.splits = null;
            this.index = null;
            this.lock = new Object();
            this.pending = new ArrayDeque<>(splits);
            this.continuation = continuation;
            this.discovered = splits.size();
        }
    }

    /**
     * Loads the next listing page. Invoked on {@code esql_external_io} with cancel installed.
     */
    @FunctionalInterface
    public interface Refill {
        void load(ListingContinuation continuation, BooleanSupplier isCancelled, ActionListener<SplitDiscoveryResult> listener);
    }

    /**
     * {@link #remaining()} and {@link #needsRefill()} from one lock hold.
     * Separate calls can disagree: a sibling append in the gap leaves remaining 0 and
     * needsRefill false, and the producer exits while splits sit in pending.
     */
    public record ListingState(int remaining, boolean needsRefill) {}

    /** Installs the page loader. First writer wins so shared-queue drivers do not replace it. */
    public void setRefill(Refill refill) {
        if (lock == null) {
            return;
        }
        synchronized (lock) {
            if (this.refill == null) {
                this.refill = refill;
            }
        }
    }

    public boolean hasContinuation() {
        return continuation != null;
    }

    /**
     * True when the claimed list is empty and another LIST page may still produce splits.
     * The producer parks on {@link #refill(BooleanSupplier)} rather than finishing.
     */
    public boolean needsRefill() {
        return listingState().needsRefill();
    }

    /**
     * Remaining count and refill flag under one lock. Use this instead of calling
     * {@link #remaining()} then {@link #needsRefill()}.
     */
    public ListingState listingState() {
        if (lock == null) {
            return new ListingState(Math.max(0, splits.length - index.get()), false);
        }
        synchronized (lock) {
            return new ListingState(pending.size(), pending.isEmpty() && continuation != null);
        }
    }

    /**
     * Single-flight load of the next page. Completes when splits have been appended or the
     * listing is exhausted. A second caller while a load is in flight shares that listener.
     */
    public SubscribableListener<Void> refill(BooleanSupplier isCancelled) {
        if (lock == null) {
            return SubscribableListener.nullSuccess();
        }
        final SubscribableListener<Void> listener;
        final ListingContinuation cont;
        final Refill loader;
        synchronized (lock) {
            if (inFlight != null && inFlight.isDone() == false) {
                return inFlight;
            }
            if (pending.isEmpty() == false || continuation == null) {
                return SubscribableListener.nullSuccess();
            }
            if (refill == null) {
                SubscribableListener<Void> failed = new SubscribableListener<>();
                failed.onFailure(new IllegalStateException("paged listing refill is not wired"));
                return failed;
            }
            listener = new SubscribableListener<>();
            inFlight = listener;
            cont = continuation;
            loader = refill;
        }
        try {
            loader.load(cont, isCancelled, ActionListener.wrap(result -> {
                try {
                    synchronized (lock) {
                        appendPage(result);
                        if (inFlight == listener) {
                            inFlight = null;
                        }
                    }
                    listener.onResponse(null);
                } catch (Exception e) {
                    failRefill(listener, e);
                }
            }, e -> failRefill(listener, e)));
        } catch (Exception e) {
            failRefill(listener, e);
        }
        return listener;
    }

    private void failRefill(SubscribableListener<Void> listener, Exception e) {
        synchronized (lock) {
            continuation = null;
            if (inFlight == listener) {
                inFlight = null;
            }
        }
        listener.onFailure(e);
    }

    private void appendPage(SplitDiscoveryResult result) {
        for (ExternalSplit split : result.splits()) {
            pending.add(split);
            discovered++;
        }
        pageWarnings.addAll(result.warnings());
        if (result.resume() == null) {
            continuation = null;
        } else {
            continuation = new ListingContinuation(continuation.seed(), result.resume(), continuation.planningIo());
        }
    }

    /**
     * Warnings accumulated from appended pages since the last take. The producer
     * deposits them into {@link AsyncExternalSourceBuffer} so they reach the response.
     */
    public List<String> takePageWarnings() {
        if (lock == null) {
            return List.of();
        }
        synchronized (lock) {
            if (pageWarnings.isEmpty()) {
                return List.of();
            }
            List<String> warnings = List.copyOf(pageWarnings);
            pageWarnings.clear();
            return warnings;
        }
    }

    @Nullable
    public ExternalSplit nextSplit() {
        if (lock == null) {
            int i = index.getAndIncrement();
            if (i < splits.length) {
                return splits[i];
            }
            return null;
        }
        synchronized (lock) {
            ExternalSplit split = pending.poll();
            if (split != null) {
                claimed++;
                return split;
            }
        }
        return null;
    }

    /**
     * Releases one split previously returned by {@link #nextSplit()} or {@link #nextSplits(int)}.
     * Continuation-path only; a lock-free queue is a no-op.
     */
    public void releaseClaim() {
        releaseClaims(1);
    }

    public void releaseClaims(int n) {
        if (lock == null || n <= 0) {
            return;
        }
        SubscribableListener<Void> toNotify;
        synchronized (lock) {
            if (claimed < n) {
                throw new IllegalStateException("releaseClaims(" + n + ") exceeds claimed=" + claimed);
            }
            claimed -= n;
            if (claimed != 0) {
                return;
            }
            toNotify = noClaimedFuture;
            noClaimedFuture = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    /** Splits handed out and not yet released. Continuation-path only. */
    public int claimed() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return claimed;
        }
    }

    /**
     * Completes when every claimed split has been released. Already done when {@link #claimed()} is 0.
     */
    public SubscribableListener<Void> waitForNoClaimed() {
        if (lock == null) {
            return SubscribableListener.newSucceeded(null);
        }
        synchronized (lock) {
            if (claimed == 0) {
                return SubscribableListener.newSucceeded(null);
            }
            if (noClaimedFuture == null) {
                noClaimedFuture = new SubscribableListener<>();
            }
            return noClaimedFuture;
        }
    }

    public int totalSlices() {
        if (lock == null) {
            return splits.length;
        }
        synchronized (lock) {
            return discovered;
        }
    }

    /**
     * Returns the approximate number of splits not yet claimed. The value may be stale
     * under concurrent access but is accurate enough for batch-size heuristics.
     */
    public int remaining() {
        if (lock == null) {
            return Math.max(0, splits.length - index.get());
        }
        synchronized (lock) {
            return pending.size();
        }
    }

    /**
     * Atomically claims up to {@code max} consecutive splits. Returns an empty list when
     * the queue is exhausted. The returned list may be smaller than {@code max} when
     * fewer splits remain.
     */
    public List<ExternalSplit> nextSplits(int max) {
        if (lock == null) {
            int start = index.getAndAdd(max);
            if (start >= splits.length) {
                return List.of();
            }
            int end = Math.min(start + max, splits.length);
            return List.of(Arrays.copyOfRange(splits, start, end));
        }
        synchronized (lock) {
            if (pending.isEmpty()) {
                return List.of();
            }
            int n = Math.min(max, pending.size());
            ExternalSplit[] taken = new ExternalSplit[n];
            for (int i = 0; i < n; i++) {
                taken[i] = pending.poll();
            }
            claimed += n;
            return List.of(taken);
        }
    }
}
