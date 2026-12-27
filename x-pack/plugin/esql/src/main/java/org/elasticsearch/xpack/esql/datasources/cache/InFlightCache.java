/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheLoader;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.function.ObjIntConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.function.UnaryOperator;

/**
 * Coordinates per-partition single-flight loading and generation-fenced publication over a {@link WeightedStore},
 * keeping incomplete futures out of the underlying {@code Cache}. Sync and async flights stay separate so sync
 * callers never starve async continuations on a shared pool. Lock order: {@code partitions[p] -> Cache} locks;
 * loaders and listeners run outside locks.
 * <p>
 * {@code store}'s hit/miss counters are physical {@link org.elasticsearch.common.cache.Cache} counters and
 * logical {@code isServable} / {@code isExpired} filtering on reads is best-effort: {@link #probeOrRegister}
 * peeks via {@code getIfCompleted} before {@code store.get} so entries that are not servable (such as
 * prefixes or expired promoted entries) do not count a hit or touch LRU, at the cost of that extra segment
 * peek on normal lookups. If an entry expires (or is replaced) between the peek and {@code store.get}, the
 * backing cache may record a physical hit and touch LRU before the second {@code isServable} check rejects it;
 * no non-servable or expired value is ever served.
 */
final class InFlightCache<K, V> {
    static final int NUM_PARTITIONS = 64;

    private static final class Partition<K, V> {
        long generation;
        final Map<K, SubscribableListener<V>> asyncFlights = new HashMap<>();
        final Map<K, CompletableFuture<V>> syncFlights = new HashMap<>();
    }

    @FunctionalInterface
    interface AdmissionStrategy<K, V> {
        /**
         * Publishes {@code value} for {@code key} while holding the partition monitor at {@code partitionGeneration}.
         * Returns {@code true} if the value was accepted (to heap or async spill).
         */
        boolean admit(K key, V value, @Nullable V existing, long partitionGeneration);
    }

    private final WeightedStore<K, V> store;
    private final ToIntFunction<K> partitioner;
    private final UnaryOperator<ActionListener<V>> followerDecorator;
    private final BiConsumer<K, Boolean> onPublish;
    private final BooleanSupplier isEnabled;
    private final Predicate<V> isServable;
    private final Predicate<V> isExpired;
    @Nullable
    private volatile AdmissionStrategy<K, V> admissionStrategy;
    @Nullable
    private volatile ObjIntConsumer<Predicate<K>> onInvalidate;
    @SuppressWarnings("unchecked")
    private final Partition<K, V>[] partitions = (Partition<K, V>[]) new Partition<?, ?>[NUM_PARTITIONS];
    @Nullable
    private volatile Consumer<K> onAsyncWaiterSubscribedForTests;

    /**
     * Precondition: {@code store}'s {@code Cache} must not install a {@code RemovalListener} that re-enters this
     * {@code InFlightCache}, because eviction listeners run under {@code Cache}'s LRU lock and would invert lock order.
     */
    InFlightCache(
        WeightedStore<K, V> store,
        ToIntFunction<K> partitioner,
        UnaryOperator<ActionListener<V>> followerDecorator,
        Consumer<K> onPublish
    ) {
        this(store, partitioner, followerDecorator, onPublish, () -> true, v -> true, v -> false);
    }

    /**
     * Precondition: {@code store}'s {@code Cache} must not install a {@code RemovalListener} that re-enters this
     * {@code InFlightCache}, because eviction listeners run under {@code Cache}'s LRU lock and would invert lock order.
     */
    InFlightCache(
        WeightedStore<K, V> store,
        ToIntFunction<K> partitioner,
        UnaryOperator<ActionListener<V>> followerDecorator,
        Consumer<K> onPublish,
        BooleanSupplier isEnabled
    ) {
        this(store, partitioner, followerDecorator, onPublish, isEnabled, v -> true, v -> false);
    }

    /**
     * Precondition: {@code store}'s {@code Cache} must not install a {@code RemovalListener} that re-enters this
     * {@code InFlightCache}, because eviction listeners run under {@code Cache}'s LRU lock and would invert lock order.
     */
    InFlightCache(
        WeightedStore<K, V> store,
        ToIntFunction<K> partitioner,
        UnaryOperator<ActionListener<V>> followerDecorator,
        Consumer<K> onPublish,
        BooleanSupplier isEnabled,
        Predicate<V> isServable
    ) {
        this(store, partitioner, followerDecorator, onPublish, isEnabled, isServable, v -> false);
    }

    /**
     * Precondition: {@code store}'s {@code Cache} must not install a {@code RemovalListener} that re-enters this
     * {@code InFlightCache}, because eviction listeners run under {@code Cache}'s LRU lock and would invert lock order.
     */
    InFlightCache(
        WeightedStore<K, V> store,
        ToIntFunction<K> partitioner,
        UnaryOperator<ActionListener<V>> followerDecorator,
        Consumer<K> onPublish,
        BooleanSupplier isEnabled,
        Predicate<V> isServable,
        Predicate<V> isExpired
    ) {
        this(store, partitioner, followerDecorator, (key, admitted) -> {
            if (admitted) {
                onPublish.accept(key);
            }
        }, isEnabled, isServable, isExpired);
    }

    InFlightCache(
        WeightedStore<K, V> store,
        ToIntFunction<K> partitioner,
        UnaryOperator<ActionListener<V>> followerDecorator,
        BiConsumer<K, Boolean> onPublish,
        BooleanSupplier isEnabled,
        Predicate<V> isServable,
        Predicate<V> isExpired
    ) {
        this.store = Objects.requireNonNull(store);
        this.partitioner = Objects.requireNonNull(partitioner);
        this.followerDecorator = Objects.requireNonNull(followerDecorator);
        this.onPublish = Objects.requireNonNull(onPublish);
        this.isEnabled = Objects.requireNonNull(isEnabled);
        this.isServable = Objects.requireNonNull(isServable);
        this.isExpired = Objects.requireNonNull(isExpired);
        Arrays.setAll(partitions, i -> new Partition<>());
    }

    void setOnAsyncWaiterSubscribedForTests(@Nullable Consumer<K> hook) {
        this.onAsyncWaiterSubscribedForTests = hook;
    }

    void setAdmissionStrategy(@Nullable AdmissionStrategy<K, V> admissionStrategy) {
        this.admissionStrategy = admissionStrategy;
    }

    void setOnInvalidate(@Nullable ObjIntConsumer<Predicate<K>> onInvalidate) {
        this.onInvalidate = onInvalidate;
    }

    int partitionIndexOf(K key) {
        return partitioner.applyAsInt(key) & (NUM_PARTITIONS - 1);
    }

    void runInPartition(K key, Runnable action) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            action.run();
        }
    }

    boolean runInPartitionIfGeneration(K key, long expectedGeneration, BooleanSupplier action) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            if (part.generation != expectedGeneration) {
                return false;
            }
            return action.getAsBoolean();
        }
    }

    long captureGeneration(K key) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            return part.generation;
        }
    }

    boolean runIfIdle(K key, long expectedGeneration, BooleanSupplier action) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            if (part.generation != expectedGeneration || part.asyncFlights.containsKey(key) || part.syncFlights.containsKey(key)) {
                return false;
            }
            return action.getAsBoolean();
        }
    }

    boolean runIfNoFlight(K key, BooleanSupplier action) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            if (part.asyncFlights.containsKey(key) || part.syncFlights.containsKey(key)) {
                return false;
            }
            return action.getAsBoolean();
        }
    }

    boolean runIfNoFlightWithGeneration(K key, LongPredicate action) {
        Partition<K, V> part = partitionOf(key);
        synchronized (part) {
            if (part.asyncFlights.containsKey(key) || part.syncFlights.containsKey(key)) {
                return false;
            }
            return action.test(part.generation);
        }
    }

    boolean offerIfIdle(K key, V value, long expectedGeneration) {
        return runIfIdle(key, expectedGeneration, () -> {
            V existing = store.cache().getIfCompleted(key);
            if (existing == null || isServable.test(existing) == false) {
                AdmissionStrategy<K, V> strategy = this.admissionStrategy;
                if (strategy != null) {
                    return strategy.admit(key, value, existing, expectedGeneration);
                }
                Cache.PutResult putResult = store.putWithResult(key, value);
                boolean admitted = putResult.retained()
                    && (putResult.wasAbsent() || (existing != null && isServable.test(existing) == false));
                onPublish.accept(key, admitted);
                return true;
            }
            return false;
        });
    }

    private record Probe<V, F>(boolean disabled, V hit, F flight, F existing) {}

    private <F> Probe<V, F> probeOrRegister(Partition<K, V> part, K key, Map<K, F> flights, Supplier<F> factory) {
        V peek = store.cache().getIfCompleted(key);
        boolean checkedStats = peek == null || isServable.test(peek);
        if (checkedStats) {
            V cached = store.get(key);
            if (cached != null && isServable.test(cached)) {
                return new Probe<>(false, cached, null, null);
            }
        }
        F newFlight = factory.get();
        synchronized (part) {
            if (isEnabled.getAsBoolean() == false) {
                return new Probe<>(true, null, null, null);
            }
            V raced = store.cache().getIfCompleted(key);
            if (raced != null && isExpired.test(raced)) {
                store.invalidate(key);
                raced = null;
            }
            if (raced != null && isServable.test(raced)) {
                return new Probe<>(false, raced, null, null);
            }
            if (checkedStats == false) {
                if (raced == null) {
                    store.get(key);
                } else {
                    store.recordMiss();
                }
            }
            return new Probe<>(false, null, newFlight, flights.putIfAbsent(key, newFlight));
        }
    }

    /**
     * Returns a cached entry or coalesces concurrent async misses onto one {@code loader} invocation. If the leader
     * fails with {@link TaskCancelledException}, followers retry rather than inheriting the cancellation.
     */
    void getOrLoad(K key, Consumer<ActionListener<V>> loader, ActionListener<V> listener) {
        Partition<K, V> part = partitionOf(key);
        Probe<V, SubscribableListener<V>> probe = probeOrRegister(part, key, part.asyncFlights, SubscribableListener::new);
        if (probe.disabled()) {
            invokeDirect(loader, listener);
            return;
        }
        if (probe.hit() != null) {
            listener.onResponse(probe.hit());
            return;
        }
        if (probe.existing() != null) {
            probe.existing().addListener(followerDecorator.apply(listener.delegateResponse((l, e) -> {
                if (e instanceof TaskCancelledException) {
                    getOrLoad(key, loader, l);
                } else {
                    l.onFailure(e);
                }
            })));
            Consumer<K> hook = onAsyncWaiterSubscribedForTests;
            if (hook != null) {
                hook.accept(key);
            }
            return;
        }
        SubscribableListener<V> newFlight = probe.flight();
        newFlight.addListener(listener);
        try {
            loader.accept(ActionListener.wrap(result -> {
                try {
                    publishAndRemove(part, key, part.asyncFlights, newFlight, result);
                } catch (Throwable t) {
                    failAsync(part, key, newFlight, t);
                    return;
                }
                newFlight.onResponse(result);
            }, e -> failAsync(part, key, newFlight, e)));
        } catch (Throwable t) {
            failAsync(part, key, newFlight, t);
        }
    }

    /**
     * Sync counterpart of {@link #getOrLoad} using separate {@code syncFlights}; followers poll {@code cancelled}
     * every 50 ms, retry on leader {@link TaskCancelledException}, and retry at most once on an ordinary loader
     * failure so a second failing flight propagates its failure (while each leader still receives its original
     * failure).
     */
    V getOrLoadSync(K key, CacheLoader<K, V> loader, BooleanSupplier cancelled) throws Exception {
        boolean retriedOrdinaryFailure = false;
        while (true) {
            Partition<K, V> part = partitionOf(key);
            Probe<V, CompletableFuture<V>> probe = probeOrRegister(part, key, part.syncFlights, CompletableFuture::new);
            if (probe.disabled()) {
                return loader.load(key);
            }
            if (probe.hit() != null) {
                return probe.hit();
            }
            if (probe.existing() != null) {
                try {
                    while (cancelled.getAsBoolean() == false) {
                        try {
                            return probe.existing().get(50L, TimeUnit.MILLISECONDS);
                        } catch (TimeoutException ignored) {}
                    }
                    throw new TaskCancelledException("Listing cancelled");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw e;
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof Error err) {
                        throw err;
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException();
                    }
                    if (cancelled.getAsBoolean()) {
                        throw new TaskCancelledException("Listing cancelled");
                    }
                    if (cause instanceof TaskCancelledException == false && retriedOrdinaryFailure) {
                        throw cause instanceof Exception ex ? ex : e;
                    }
                    retriedOrdinaryFailure |= (cause instanceof TaskCancelledException) == false;
                }
                continue;
            }
            CompletableFuture<V> newFlight = probe.flight();
            try {
                V result = loader.load(key);
                publishAndRemove(part, key, part.syncFlights, newFlight, result);
                newFlight.complete(result);
                return result;
            } catch (Throwable t) {
                synchronized (part) {
                    part.syncFlights.remove(key, newFlight);
                }
                newFlight.completeExceptionally(t);
                throw t;
            }
        }
    }

    void invalidatePartitionIf(int partition, Predicate<K> keyPredicate) {
        int p = partition & (NUM_PARTITIONS - 1);
        Partition<K, V> part = partitions[p];
        synchronized (part) {
            invalidatePartitionLocked(p, part, keyPredicate);
        }
    }

    boolean invalidatePartitionIf(K key, BooleanSupplier condition, Predicate<K> keyPredicate) {
        int p = partitioner.applyAsInt(key) & (NUM_PARTITIONS - 1);
        Partition<K, V> part = partitions[p];
        synchronized (part) {
            if (condition.getAsBoolean() == false) {
                return false;
            }
            invalidatePartitionLocked(p, part, keyPredicate);
            return true;
        }
    }

    private void invalidatePartitionLocked(int p, Partition<K, V> part, Predicate<K> keyPredicate) {
        part.generation++;
        part.asyncFlights.keySet().removeIf(keyPredicate);
        part.syncFlights.keySet().removeIf(keyPredicate);
        Predicate<K> partMatch = k -> (partitioner.applyAsInt(k) & (NUM_PARTITIONS - 1)) == p && keyPredicate.test(k);
        store.cache().removeIf(partMatch);
        ObjIntConsumer<Predicate<K>> listener = this.onInvalidate;
        if (listener != null) {
            listener.accept(partMatch, p);
        }
    }

    /**
     * Clears one partition at a time (never nesting all 64 locks) so puts and removals per partition stay
     * serialized against {@code Cache} unlink/invalidate races. Costs 64 {@code removeIf} passes (16,384
     * segment write locks); only called on cache disable and close.
     */
    void clear() {
        for (int p = 0; p < NUM_PARTITIONS; p++) {
            invalidatePartitionIf(p, k -> true);
        }
    }

    private Partition<K, V> partitionOf(K key) {
        return partitions[partitioner.applyAsInt(key) & (NUM_PARTITIONS - 1)];
    }

    private <F> void publishAndRemove(Partition<K, V> part, K key, Map<K, F> flights, F flight, V result) {
        Objects.requireNonNull(result, "null value loaded");
        synchronized (part) {
            V existing = store.cache().getIfCompleted(key);
            if (flights.remove(key, flight) && (existing == null || isServable.test(existing) == false)) {
                AdmissionStrategy<K, V> strategy = this.admissionStrategy;
                if (strategy != null) {
                    strategy.admit(key, result, existing, part.generation);
                    return;
                }
                Cache.PutResult putResult = store.putWithResult(key, result);
                boolean admitted = putResult.retained()
                    && (putResult.wasAbsent() || (existing != null && isServable.test(existing) == false));
                onPublish.accept(key, admitted);
            }
        }
    }

    private static <V> void invokeDirect(Consumer<ActionListener<V>> loader, ActionListener<V> listener) {
        AtomicBoolean completed = new AtomicBoolean();
        ActionListener<V> once = ActionListener.assertOnce(ActionListener.notifyOnce(new ActionListener<>() {
            @Override
            public void onResponse(V result) {
                completed.set(true);
                listener.onResponse(result);
            }

            @Override
            public void onFailure(Exception e) {
                completed.set(true);
                listener.onFailure(e);
            }
        }));
        try {
            loader.accept(once);
        } catch (Throwable t) {
            if (completed.compareAndSet(false, true)) {
                once.onFailure(t instanceof Exception ex ? ex : new RuntimeException(t));
                if (t instanceof Error err) {
                    throw err;
                }
            } else if (t instanceof RuntimeException re) {
                throw re;
            } else if (t instanceof Error err) {
                throw err;
            } else {
                throw new AssertionError(t);
            }
        }
    }

    private void failAsync(Partition<K, V> part, K key, SubscribableListener<V> flight, Throwable t) {
        synchronized (part) {
            part.asyncFlights.remove(key, flight);
        }
        flight.onFailure(t instanceof Exception ex ? ex : new RuntimeException(t));
        if (t instanceof Error err) {
            throw err;
        }
    }
}
