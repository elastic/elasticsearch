/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;

import java.util.function.BooleanSupplier;

/**
 * Coordinator-only carrier for paged split discovery. Holds the seed {@link SplitDiscoveryContext}
 * (enough to list the next page without {@code fileList}) and the {@link ListingResume} from the
 * last page. Live {@code isCancelled} and {@code listingMemory} are rebound on refill, not
 * snapshotted as dead values. {@link #planningIo} is the query's tally, captured while discovery
 * still had it as {@link ExternalPlanningIo#current()}. {@link #planningReservation} is the
 * page-1 {@link PlanningMemory#reservePage} handle; the slice queue takes it when the first
 * page is still unclaimed. Never serialized.
 */
public record ListingContinuation(
    SplitDiscoveryContext seed,
    ListingResume resume,
    @Nullable ExternalPlanningIo planningIo,
    @Nullable Releasable planningReservation,
    boolean reducing
) {
    public ListingContinuation(SplitDiscoveryContext seed, ListingResume resume) {
        this(seed, resume, ExternalPlanningIo.current(), null, false);
    }

    public ListingContinuation(SplitDiscoveryContext seed, ListingResume resume, @Nullable ExternalPlanningIo planningIo) {
        this(seed, resume, planningIo, null, false);
    }

    public ListingContinuation(
        SplitDiscoveryContext seed,
        ListingResume resume,
        @Nullable ExternalPlanningIo planningIo,
        @Nullable Releasable planningReservation
    ) {
        this(seed, resume, planningIo, planningReservation, false);
    }

    /** Coordinator stamp: this listing is a paged reducing scan, not LIMIT. */
    public ListingContinuation withReducing(boolean reducing) {
        return this.reducing == reducing ? this : new ListingContinuation(seed, resume, planningIo, planningReservation, reducing);
    }

    public ListingContinuation withResume(ListingResume resume) {
        return new ListingContinuation(seed, resume, planningIo, planningReservation, reducing);
    }

    public ListingContinuation withoutPlanningReservation() {
        return planningReservation == null ? this : new ListingContinuation(seed, resume, planningIo, null, reducing);
    }

    public ListingContinuation {
        if (seed == null) {
            throw new IllegalArgumentException("seed cannot be null");
        }
        if (resume == null) {
            throw new IllegalArgumentException("resume cannot be null");
        }
    }

    /**
     * Context for the next page: seed plus this resume, with live cancel and listing-memory rebound.
     */
    public SplitDiscoveryContext refillContext(BooleanSupplier isCancelled, PlanningMemory listingMemory) {
        BooleanSupplier seedCancelled = seed.isCancelled();
        return seed.withResume(resume).withLive(() -> seedCancelled.getAsBoolean() || isCancelled.getAsBoolean(), listingMemory);
    }
}
