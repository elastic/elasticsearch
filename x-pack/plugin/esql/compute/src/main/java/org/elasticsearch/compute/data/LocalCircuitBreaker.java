/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Requesting and returning memory from a {@link CircuitBreaker} can be costly due to the involvement of read/write
 * on one or several atomic longs. To address this issue, the local breaker adopts a strategy of over-requesting memory,
 * utilizing the reserved amount for subsequent memory requests without direct access to the actual breaker.
 *
 * @see BlockFactory#newChildFactory(LocalCircuitBreaker)
 * @see Block#allowPassingToDifferentDriver()
 */
public final class LocalCircuitBreaker implements DelegatingCircuitBreaker, Releasable {
    private final CircuitBreaker breaker;
    private final long overReservedBytes;
    private final long maxOverReservedBytes;
    private long reservedBytes;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile Thread activeThread;
    private final LocalArrayPool pool = new LocalArrayPool(this);

    public record SizeSettings(long overReservedBytes, long maxOverReservedBytes) {

        public static final SizeSettings DEFAULT_SETTINGS = new SizeSettings(Settings.EMPTY);

        public SizeSettings(Settings settings) {
            this(
                settings.getAsBytesSize(
                    BlockFactory.LOCAL_BREAKER_OVER_RESERVED_SIZE_SETTING,
                    BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_SIZE
                ).getBytes(),
                settings.getAsBytesSize(
                    BlockFactory.LOCAL_BREAKER_OVER_RESERVED_MAX_SIZE_SETTING,
                    BlockFactory.LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE
                ).getBytes()
            );
        }
    }

    public LocalCircuitBreaker(CircuitBreaker breaker, long overReservedBytes, long maxOverReservedBytes) {
        this.breaker = breaker;
        this.maxOverReservedBytes = maxOverReservedBytes;
        this.overReservedBytes = Math.min(overReservedBytes, maxOverReservedBytes);
    }

    @Override
    public void circuitBreak(String fieldName, long bytesNeeded) {
        breaker.circuitBreak(fieldName, bytesNeeded);
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
        assert assertSingleThread();
        if (bytes <= reservedBytes) {
            reservedBytes -= bytes;
            maybeReduceReservedBytes();
        } else {
            breaker.addEstimateBytesAndMaybeBreak(bytes - reservedBytes + overReservedBytes, label);
            reservedBytes = overReservedBytes;
        }
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        assert assertSingleThread();
        if (bytes <= reservedBytes) {
            reservedBytes -= bytes;
            maybeReduceReservedBytes();
        } else {
            // leave the reserve untouched as we are making a call anyway
            breaker.addWithoutBreaking(bytes);
        }
    }

    /**
     * Bytes handed to the breaker this one charges, or to one that keeps that breaker's account, are counted there
     * already: they leave this breaker's books, which hold nothing but the reserve, and the usage of {@code to} stays as
     * it is. The reserve takes none of them, as it would of a release: a driver hands bytes over when its query has
     * no room left, and a reserve filled then would keep from the query the very bytes it was just refused.
     */
    @Override
    public void handOver(long bytes, String fromLabel, CircuitBreaker to, String toLabel) {
        assert assertSingleThread();
        if (to == breaker || (breaker instanceof DelegatingCircuitBreaker delegating && delegating.sharesAccountWith(to))) {
            if (Objects.equals(fromLabel, toLabel) == false) {
                to.moveHeld(bytes, fromLabel, toLabel);
            }
            return;
        }
        DelegatingCircuitBreaker.super.handOver(bytes, fromLabel, to, toLabel);
    }

    private void maybeReduceReservedBytes() {
        if (reservedBytes > maxOverReservedBytes) {
            breaker.addWithoutBreaking(maxOverReservedBytes - reservedBytes);
            reservedBytes = maxOverReservedBytes;
        }
    }

    @Override
    public CircuitBreaker parentBreaker() {
        return breaker;
    }

    LocalArrayPool pool() {
        return pool;
    }

    /**
     * Breaker that is safe to charge from I/O / generic threads.
     * {@link LocalCircuitBreaker} is pinned to the driver thread; HTTP/S3 completion callbacks
     * must charge its {@link #parentBreaker()} instead. Identity for any other breaker.
     */
    public static CircuitBreaker forAsyncIo(CircuitBreaker breaker) {
        if (breaker instanceof LocalCircuitBreaker local) {
            return local.parentBreaker();
        }
        return breaker;
    }

    @Override
    public long getUsed() {
        return breaker.getUsed();
    }

    // for testings
    long getReservedBytes() {
        return reservedBytes;
    }

    @Override
    public long getLimit() {
        return breaker.getLimit();
    }

    @Override
    public double getOverhead() {
        return breaker.getOverhead();
    }

    @Override
    public long getTrippedCount() {
        return breaker.getTrippedCount();
    }

    @Override
    public String getName() {
        return breaker.getName();
    }

    @Override
    public Durability getDurability() {
        return breaker.getDurability();
    }

    @Override
    public void setLimitAndOverhead(long limit, double overhead) {
        breaker.setLimitAndOverhead(limit, overhead);
    }

    @Override
    public void close() {
        assert assertSingleThread();
        if (closed.compareAndSet(false, true)) {
            pool.close();
            breaker.addWithoutBreaking(-reservedBytes);
        }
    }

    @Override
    public String toString() {
        return "LocalCircuitBreaker[" + reservedBytes + "/" + overReservedBytes + ":" + maxOverReservedBytes + "]";
    }

    boolean assertSingleThread() {
        Thread activeThread = this.activeThread;
        Thread currentThread = Thread.currentThread();
        assert activeThread == null || activeThread == currentThread
            : "Local breaker must be accessed by a single thread at a time: expected ["
                + activeThread
                + "] != actual ["
                + currentThread
                + "]";
        return true;
    }

    boolean assertNotClosed() {
        assert closed.get() == false : "Local breaker is already closed";
        return true;
    }

    /**
     * Marks the beginning of a run loop for assertion purposes.
     * Sets the current thread as the only thread allowed to access this breaker.
     */
    public boolean assertBeginRunLoop() {
        activeThread = Thread.currentThread();
        return true;
    }

    /**
     * Marks the end of a run loop for assertion purposes.
     * Clears the active thread to allow other threads to access this breaker.
     */
    public boolean assertEndRunLoop() {
        activeThread = null;
        return true;
    }

    /**
     * A {@link CircuitBreakerService} that only supports a single {@link LocalCircuitBreaker}.
     * Mainly intended to be used with {@link org.elasticsearch.common.util.BigArrays#withBreakerService(CircuitBreakerService)}
     */
    public static class SingletonService extends CircuitBreakerService implements Releasable {

        private final CircuitBreakerService delegateService;
        private final long overReservedBytes;
        private final long maxOverReservedBytes;
        private LocalCircuitBreaker localCircuitBreaker;

        public SingletonService(CircuitBreakerService delegateService, SizeSettings settings) {
            this.delegateService = delegateService;
            this.overReservedBytes = settings.overReservedBytes();
            this.maxOverReservedBytes = settings.maxOverReservedBytes();
        }

        public SingletonService(CircuitBreakerService delegateService, long overReservedBytes, long maxOverReservedBytes) {
            this.delegateService = delegateService;
            this.overReservedBytes = overReservedBytes;
            this.maxOverReservedBytes = maxOverReservedBytes;
        }

        @Override
        public CircuitBreaker getBreaker(String name) {
            if (localCircuitBreaker == null) {
                this.localCircuitBreaker = new LocalCircuitBreaker(
                    delegateService.getBreaker(name),
                    overReservedBytes,
                    maxOverReservedBytes
                );
            } else {
                assert localCircuitBreaker.getName().equals(name) : "this service only supports a single breaker";
            }
            return localCircuitBreaker;
        }

        @Override
        public AllCircuitBreakerStats stats() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            Releasables.close(localCircuitBreaker);
        }
    }
}
