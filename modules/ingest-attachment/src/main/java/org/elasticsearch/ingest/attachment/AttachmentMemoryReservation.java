/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest.attachment;

import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Releasable;

/**
 * Charges the memory one attachment needs while it is processed to the request circuit breaker,
 * so that an attachment too large for the node gets rejected. Charges are labeled with the
 * {@link ChildMemoryCircuitBreaker#CATEGORY_INGEST_ATTACHMENT} category, so the breaker's metrics attribute held memory and trips to
 * attachments.
 * <p>
 * Not thread safe: a reservation belongs to a single execution of the processor.
 */
final class AttachmentMemoryReservation implements Releasable {

    private final CircuitBreaker breaker;
    private final String label;
    private long reserved;
    private boolean closed;

    AttachmentMemoryReservation(CircuitBreaker breaker, String field) {
        this.breaker = breaker;
        this.label = ChildMemoryCircuitBreaker.CATEGORY_INGEST_ATTACHMENT + "[" + field + "]";
    }

    void charge(long bytes) throws CircuitBreakingException {
        assert closed == false : "reservation already closed";
        assert bytes >= 0 : "negative charge [" + bytes + "]";
        breaker.addEstimateBytesAndMaybeBreak(bytes, label);
        reserved += bytes;
    }

    void release(long bytes) {
        assert bytes >= 0 : "negative release [" + bytes + "]";
        long released = Math.min(bytes, reserved);
        if (released > 0) {
            breaker.addWithoutBreaking(-released, label);
            reserved -= released;
        }
    }

    long reserved() {
        return reserved;
    }

    @Override
    public void close() {
        if (closed == false) {
            closed = true;
            release(reserved);
        }
    }
}
