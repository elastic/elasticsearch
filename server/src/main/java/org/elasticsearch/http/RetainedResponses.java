/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Accounts for the memory that the responses to the requests of one HTTP connection retain on the heap until the client has read them,
 * and closes the connection when that exceeds a limit.
 * <p>
 * A response is held for as long as the client takes to read it, which for a client that does not read it is forever. Nothing else
 * bounds this, and each such response holds memory that the node cannot reclaim, so a connection that keeps accumulating them is
 * closed: that fails the responses it holds, which releases them. The limit is per connection, since a node cannot tell which client is
 * behind a connection, for instance when there is a proxy in between.
 * <p>
 * This only knows about the responses that register what they retain, with {@link #newReservation()}.
 */
public final class RetainedResponses {

    private static final Logger logger = LogManager.getLogger(RetainedResponses.class);

    /**
     * For channels that are not served by an HTTP transport: it accounts, but never closes anything.
     */
    public static RetainedResponses unlimited() {
        return new RetainedResponses(null, () -> -1L, () -> {});
    }

    @Nullable
    private final HttpChannel channel;
    private final LongSupplier limitInBytes;
    private final Runnable onLimitExceeded;

    private final AtomicLong retainedBytes = new AtomicLong();
    private final AtomicBoolean limitExceeded = new AtomicBoolean();

    /**
     * @param channel         the connection to close when it retains too much
     * @param limitInBytes    the most that may be retained, read on every use since it can change, where a negative limit means no limit
     * @param onLimitExceeded runs when the connection is closed because it exceeded the limit, once per connection
     */
    public RetainedResponses(@Nullable HttpChannel channel, LongSupplier limitInBytes, Runnable onLimitExceeded) {
        this.channel = channel;
        this.limitInBytes = limitInBytes;
        this.onLimitExceeded = onLimitExceeded;
    }

    /**
     * Starts accounting for one response, which the caller must {@link Reservation#close() close} once the response has been released.
     */
    public Reservation newReservation() {
        return new Reservation();
    }

    /**
     * What is retained by the responses that have not released their reservation yet.
     */
    public long retainedBytes() {
        return retainedBytes.get();
    }

    private void added(long totalBytes) {
        final long limit = limitInBytes.getAsLong();
        if (limit >= 0 && totalBytes > limit && channel != null && limitExceeded.compareAndSet(false, true)) {
            logger.warn(
                "closing http channel [{}] because the responses that it has not read yet retain [{}] bytes, which is over the limit of "
                    + "[{}] bytes",
                channel,
                totalBytes,
                limit
            );
            onLimitExceeded.run();
            channel.close();
        }
    }

    /**
     * What one response retains. Adding to it may close the connection, which must therefore not be done while holding a lock that the
     * release of the response needs, since closing a connection can release responses on the same thread.
     */
    public final class Reservation implements Releasable {

        private long reservedBytes;
        private boolean closed;

        private Reservation() {}

        /**
         * Accounts for more bytes retained by this response, and closes the connection if it retains too much now.
         */
        public void add(long bytes) {
            assert bytes >= 0 : bytes;
            final long totalBytes;
            synchronized (this) {
                if (closed) {
                    return;
                }
                reservedBytes += bytes;
                totalBytes = retainedBytes.addAndGet(bytes);
            }
            added(totalBytes);
        }

        /**
         * Stops accounting for the bytes of this response, which is no longer retained.
         */
        @Override
        public synchronized void close() {
            if (closed == false) {
                closed = true;
                retainedBytes.addAndGet(-reservedBytes);
                reservedBytes = 0;
            }
        }
    }
}
