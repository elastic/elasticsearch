/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.core.Releasable;

/**
 * Reserves coordinator heap a query is about to hold while planning, against whatever budget the caller named.
 * <p>
 * Two kinds of allocation go through it, and what they share is the budget and the direction, not the timing.
 * A listing reserves as it grows, every batch of entries, <em>before</em> they are counted as retained - a
 * listing's size is not known until it has been listed, so reserving as it grows is the only way to reserve
 * before allocating, and a dataset larger than the node can hold then trips partway through its own listing
 * rather than after the list exists. Everything sized from a completed listing reserves once, from that count,
 * before the structures are built.
 * <p>
 * Implementations throw {@code CircuitBreakingException} to refuse. Query-lifetime listing and eager phase-2
 * charges stay until the owner closes the reservation. Page-scoped planning uses {@link #reservePage}: the
 * returned {@link Releasable} refunds those bytes when the page's last split is claimed, or when the queue
 * is closed or dropped, so a streamed STATS holds about one or two pages rather than the whole listing.
 */
@FunctionalInterface
public interface PlanningMemory {

    /** Reserves nothing and refuses nothing, for callers with no reservation to draw on. */
    PlanningMemory NONE = bytes -> {};

    /**
     * Reserves {@code bytes} against whatever budget this draws on.
     *
     * @throws org.elasticsearch.common.breaker.CircuitBreakingException when the budget cannot afford them
     */
    void reserve(long bytes);

    /**
     * Reserves {@code bytes} for one listing page of split shells. Closing the returned handle refunds
     * those bytes. The default implementation charges via {@link #reserve} and refunds nothing, which
     * is what {@link #NONE} and query-lifetime owners need.
     *
     * @throws org.elasticsearch.common.breaker.CircuitBreakingException when the budget cannot afford them
     */
    default Releasable reservePage(long bytes) {
        reserve(bytes);
        return () -> {};
    }
}
