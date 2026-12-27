/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;

/**
 * Tracks the memory that a changes snapshot may use to read the stored fields of a whole window of
 * operations ahead of time, plus the memory used by the arrays that describe the window.
 *
 * <p>Both are counted in a circuit breaker. The read-ahead is optional, so it stops if no longer
 * fits, and remaining documents are then read one by one. The arrays are needed when reading
 * all operations, so they are counted but never refused. This class is not thread safe.
 */
final class ReadAheadBudget {
    private final long maxReadAheadBytes;
    private final CircuitBreaker breaker;
    private long reservedReadAheadBytes;
    private long reservedWindowBytes;

    /**
     * @param maxReadAheadBytes the most bytes that may be read ahead of time for a window; zero
     *                          turns the read-ahead off
     * @param breaker           the circuit breaker that counts the memory
     */
    ReadAheadBudget(long maxReadAheadBytes, CircuitBreaker breaker) {
        assert breaker != null;
        this.maxReadAheadBytes = maxReadAheadBytes;
        this.breaker = breaker;
    }

    boolean isEnabled() {
        return maxReadAheadBytes > 0;
    }

    /**
     * Reserves memory for read-ahead data of the current window.
     *
     * @return {@code false}, with nothing reserved, if the data does not fit in the limit or in the
     *         breaker. The caller must not keep the data, and should stop reading ahead.
     */
    boolean tryReserve(long bytes) {
        if (reservedReadAheadBytes + bytes > maxReadAheadBytes) {
            return false;
        }
        final long limit = breaker.getLimit();
        if (limit >= 0 && (breaker.getUsed() + bytes) * breaker.getOverhead() > limit) {
            return false;
        }
        try {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "changes_snapshot_read_ahead");
        } catch (CircuitBreakingException e) {
            return false;
        }
        reservedReadAheadBytes += bytes;
        return true;
    }

    /** Gives back the memory of the read-ahead data, when the window that it belongs to is done. */
    void releaseReadAhead() {
        if (reservedReadAheadBytes > 0) {
            breaker.addWithoutBreaking(-reservedReadAheadBytes);
            reservedReadAheadBytes = 0;
        }
    }

    /** Records the memory of the arrays that describe the window. It is counted but never refused. */
    void reserveWindow(long bytes) {
        breaker.addWithoutBreaking(bytes - reservedWindowBytes);
        reservedWindowBytes = bytes;
    }

    /** Gives back all the memory. */
    void release() {
        releaseReadAhead();
        reserveWindow(0);
    }
}
