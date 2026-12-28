/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.core.TimeValue;

import java.time.Instant;
import java.util.List;

/**
 * The seam between {@link StoreUsagePublisher} and the on-prem usage store of Core/Infra. The store contract is a local-only transport
 * action of the x-pack-metering-usage-store plugin; the publisher is written and tested against this interface so that it does not
 * depend on the action ({@link ActionStoreWriter} is the implementation that calls it).
 * An implementation that calls the action must set the metering origin, or the call is denied for a scheduler thread.
 */
interface StoreWriter {

    /** A record in the shape of the store's contract; the store stamps the cluster's own UUID, so there is no instance group. */
    record StoreRecord(String type, String id, Instant usageTimestamp, long quantityMillis) {}

    /** What the store said about a whole batch. */
    enum Outcome {
        /** Stored, a duplicate of a stored record, or dropped by the store: in every case the batch need not be sent again. */
        DONE,
        /** The store is not ready, or asks to send the batch again. */
        RETRY
    }

    /**
     * Writes the batch and waits for the answer for at most {@code timeout}, on the calling (reporter) thread.
     *
     * @throws Exception if the call failed or did not answer in time (a {@link java.util.concurrent.TimeoutException} or an
     *         {@link org.elasticsearch.ElasticsearchTimeoutException}, possibly as the cause); the publisher treats it as a retry of the
     *         whole batch
     */
    Outcome write(List<StoreRecord> records, TimeValue timeout) throws Exception;
}
