/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;

import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Thread-safe sibling of {@link LocalCircuitBreaker} for memory charged off a driver's run loop, such as the
 * I/O completion threads and parse workers of one external-source operator.
 * <p>
 * Every charge to the shared breaker is a CAS on contended atomics plus a parent check that may read the real
 * heap usage; with many producer threads that costs microseconds per block. This breaker instead takes a chunk
 * from the shared breaker at a time and serves later charges and releases from that local reserve with a single
 * CAS, so the shared breaker is touched about once per chunk. It must be scoped to one operator: a single
 * instance shared by every producer on the node just moves the contention onto its own reserve.
 * <p>
 * Accounting rules:
 * <ul>
 *     <li>The shared breaker's usage is always the bytes really held plus the reserve. It may over-count by the
 *     reserve (at most {@code 2 × chunk} once settled), never under-count.</li>
 *     <li>A charge the reserve doesn't cover takes what the reserve has and charges only the rest to the shared
 *     breaker, as {@link LocalCircuitBreaker} does. A trip puts back what was taken, so it leaves no local state
 *     behind.</li>
 *     <li>A charge of at least a chunk goes through without a refill: reserving more on top of it would only hold
 *     headroom that its own release refills anyway.</li>
 *     <li>Releases refill the reserve. Once it grows past {@code 2 × chunk} it is trimmed back to {@code chunk};
 *     the gap between the two keeps a charge/release pair from bouncing to the shared breaker.</li>
 *     <li>Near the wrapped breaker's limit the refill tapers to a fraction of the remaining headroom, and below
 *     {@link #MIN_TAPERED_REFILL_BYTES} charges go through exactly, so the refill does not trip a charge that fits
 *     the wrapped breaker's own limit. The parent checks behind the wrapped breaker (such as real memory) still see
 *     the refill, as they do for {@link LocalCircuitBreaker}.</li>
 *     <li>{@link #close()} returns the reserve. Every later call passes straight through to the wrapped breaker, so
 *     a straggling charge or release from a producer thread is still accounted exactly.</li>
 * </ul>
 */
public final class ConcurrentReservingCircuitBreaker implements CircuitBreaker, Releasable {
    /**
     * Below this tapered refill size the reserve stops refilling and charges go through exactly: a tiny refill
     * saves nothing while still holding headroom that a real allocation might need.
     */
    static final long MIN_TAPERED_REFILL_BYTES = 16 * 1024;
    /**
     * The tapered refill is at most {@code 1/64} of the headroom left after the charge.
     */
    private static final int HEADROOM_SHIFT = 6;
    /**
     * Wrappers of consecutive operators are often allocated back to back, so their reserves would share a cache
     * line and every CAS would invalidate the neighbour's. The reserve sits in the middle of an array padded by
     * {@code 128} bytes on each side, which also covers adjacent-line prefetching.
     */
    private static final int PADDING_LONGS = 16;
    private static final int RESERVE = PADDING_LONGS;

    private final CircuitBreaker breaker;
    private final long chunkBytes;
    private final long trimAboveBytes;
    private final AtomicLongArray reserve = new AtomicLongArray(2 * PADDING_LONGS + 1);
    private volatile boolean closed;

    /**
     * Sizes the chunk from the same {@code esql.block_factory.local_breaker.*} settings as {@link LocalCircuitBreaker},
     * capped by {@code max_over_reserved} in the same way.
     */
    public ConcurrentReservingCircuitBreaker(CircuitBreaker breaker, LocalCircuitBreaker.SizeSettings settings) {
        this(breaker, Math.min(settings.overReservedBytes(), settings.maxOverReservedBytes()));
    }

    /**
     * @param breaker    the thread-safe breaker to reserve from
     * @param chunkBytes how much to reserve at a time; {@code 0} charges every call exactly
     */
    public ConcurrentReservingCircuitBreaker(CircuitBreaker breaker, long chunkBytes) {
        if (breaker instanceof LocalCircuitBreaker) {
            throw new IllegalArgumentException("must wrap a thread-safe breaker, got [" + breaker + "]");
        }
        if (chunkBytes < 0) {
            throw new IllegalArgumentException("chunk must be >= 0, got [" + chunkBytes + "]");
        }
        this.breaker = breaker;
        this.chunkBytes = chunkBytes;
        this.trimAboveBytes = 2 * chunkBytes;
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
        if (bytes < 0) {
            // a release: refill the reserve without running the wrapped breaker's checks, as LocalCircuitBreaker does
            addWithoutBreaking(bytes);
            return;
        }
        if (bytes == 0 || closed) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, label);
            return;
        }
        long taken = takeUpTo(bytes);
        if (taken == bytes) {
            return;
        }
        // The reserve covers part of the charge, so only the rest reaches the wrapped breaker: charging all of it
        // while the reserve stays held would trip up to the reserve's size early.
        long remaining = bytes - taken;
        long refill = bytes >= chunkBytes ? 0 : refillBytes(remaining);
        boolean charged = false;
        try {
            breaker.addEstimateBytesAndMaybeBreak(remaining + refill, label);
            charged = true;
        } finally {
            if (charged == false && taken > 0) {
                // the trip changed nothing on the wrapped breaker, which still counts what was taken
                giveBack(reserve.addAndGet(RESERVE, taken));
            }
        }
        if (refill > 0) {
            giveBack(reserve.addAndGet(RESERVE, refill));
        }
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        if (closed) {
            breaker.addWithoutBreaking(bytes);
        } else if (bytes > 0) {
            if (tryTake(bytes) == false) {
                breaker.addWithoutBreaking(bytes);
            }
        } else if (bytes < 0) {
            giveBack(reserve.addAndGet(RESERVE, -bytes));
        }
    }

    /**
     * Takes as much of {@code bytes} as the reserve holds, up to all of it.
     *
     * @return the bytes taken from the reserve
     */
    private long takeUpTo(long bytes) {
        long current;
        while ((current = reserve.get(RESERVE)) > 0) {
            long take = Math.min(current, bytes);
            if (reserve.compareAndSet(RESERVE, current, current - take)) {
                return take;
            }
        }
        return 0;
    }

    /**
     * Serves {@code bytes} from the reserve if it covers them.
     */
    private boolean tryTake(long bytes) {
        long current;
        while ((current = reserve.get(RESERVE)) >= bytes) {
            if (reserve.compareAndSet(RESERVE, current, current - bytes)) {
                return true;
            }
        }
        return false;
    }

    /**
     * How much to reserve on top of a {@code bytes} charge: a full chunk while there is plenty of headroom, then a
     * fraction of the headroom left after the charge, then nothing. Reads only the wrapped breaker, never the real
     * memory behind its parent. The wrapped breaker compares its usage times its overhead to its limit, so the
     * headroom is measured in the same terms.
     */
    private long refillBytes(long bytes) {
        long limit = breaker.getLimit();
        if (limit < 0) {
            return chunkBytes; // no limit
        }
        double overhead = breaker.getOverhead();
        // breakers that don't model an overhead report 0: measure their headroom in raw bytes
        long effectiveLimit = overhead > 0 ? (long) (limit / overhead) : limit;
        long headroom = effectiveLimit - breaker.getUsed() - bytes;
        if (headroom <= 0) {
            return 0;
        }
        long tapered = Math.min(chunkBytes, headroom >> HEADROOM_SHIFT);
        if (tapered < chunkBytes && tapered < MIN_TAPERED_REFILL_BYTES) {
            return 0;
        }
        return tapered;
    }

    /**
     * Trims the reserve to {@code chunk} once it exceeds {@code 2 × chunk}, or empties it when closed concurrently.
     * Close flips {@link #closed} before it empties the reserve, so whoever adds to the reserve after that sees the
     * flag here and returns what it added.
     */
    private void giveBack(long current) {
        while (true) {
            long keep;
            if (closed) {
                keep = 0;
            } else if (current > trimAboveBytes) {
                keep = chunkBytes;
            } else {
                return;
            }
            if (current <= keep) {
                return;
            }
            if (reserve.compareAndSet(RESERVE, current, keep)) {
                breaker.addWithoutBreaking(keep - current);
                return;
            }
            current = reserve.get(RESERVE);
        }
    }

    /**
     * Returns the reserve to the wrapped breaker. Safe to call from any thread, more than once, and while other
     * threads still charge or release: those calls then pass straight through.
     */
    @Override
    public void close() {
        closed = true;
        long r = reserve.getAndSet(RESERVE, 0);
        if (r > 0) {
            breaker.addWithoutBreaking(-r);
        }
    }

    public CircuitBreaker parentBreaker() {
        return breaker;
    }

    /**
     * Big arrays that charge their {@link CircuitBreaker#REQUEST} bytes through this breaker's reserve, so the
     * bytes ref arrays and other big arrays behind producer blocks don't hit the shared breaker on every page.
     * Returns {@code bigArrays} itself if its request breaker isn't the one this breaker wraps, since rerouting it
     * would move its bytes onto a different breaker.
     */
    public BigArrays bigArrays(BigArrays bigArrays) {
        CircuitBreakerService next = bigArrays.breakerService();
        if (next == null || next.getBreaker(CircuitBreaker.REQUEST) != breaker) {
            return bigArrays;
        }
        return bigArrays.withBreakerService(new Service(next, this));
    }

    // for tests
    long reservedBytes() {
        return reserve.get(RESERVE);
    }

    @Override
    public void circuitBreak(String fieldName, long bytesNeeded) {
        breaker.circuitBreak(fieldName, bytesNeeded);
    }

    @Override
    public long getUsed() {
        return breaker.getUsed();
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
    public String toString() {
        return "ConcurrentReservingCircuitBreaker[" + reserve.get(RESERVE) + "/" + chunkBytes + "]";
    }

    /**
     * Hands out the reserving breaker as the {@link CircuitBreaker#REQUEST} breaker and every other breaker from
     * {@code next}.
     */
    private static final class Service extends CircuitBreakerService {
        private final CircuitBreakerService next;
        private final ConcurrentReservingCircuitBreaker requestBreaker;

        Service(CircuitBreakerService next, ConcurrentReservingCircuitBreaker requestBreaker) {
            this.next = next;
            this.requestBreaker = requestBreaker;
        }

        @Override
        public CircuitBreaker getBreaker(String name) {
            return CircuitBreaker.REQUEST.equals(name) ? requestBreaker : next.getBreaker(name);
        }

        @Override
        public AllCircuitBreakerStats stats() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            throw new UnsupportedOperationException();
        }
    }
}
