/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

/**
 * Token, slot cursor, and counters for the next paged listing call. Coordinator-only:
 * never serialized. On the single-prefix path, {@code slotIndex} is {@link #NO_SLOT} and
 * {@code token} is valid only with the same directory, name prefix, recursive flag, and provider
 * config that produced it. On a parallel slot fan-out reducing scan, {@code slotIndex} names the
 * next slot to emit, {@code token} is that slot's continuation token (or {@code null} when starting
 * a new slot), and {@code fanOut} holds the coordinator's live parallel slot buffer; with a
 * {@code CachedListingPager}, {@code slotIndex} is the next slice offset and {@code token == null}. Every
 * subsequent resume emitted during a fan-out must carry the exact same {@code fanOut} instance
 * because {@code ExternalSliceQueue} retains and closes only the initial continuation's handle; do
 * not copy a resume or swap in a different coordinator.
 * {@code listedSoFar} counts keys already listed (including placeholders) and is the cumulative
 * {@code max_listed_objects} counter for every listing. {@code keptSoFar} counts files kept after
 * filters, used as the eager / paged-LIMIT {@code max_discovered_files} counter. Streamed
 * reducers count resident unclaimed files instead, so a STATS over a large glob is not capped by
 * the sum of every page.
 * {@code prefixChainId} identifies the cached prefix chain ({@code > 0}) for live tail extension
 * and token-rejection invalidation, or {@code -1L} when caching was disabled, the provider lacks
 * durable continuation, or page-1 prefix publication was declined. Never carries a partition
 * generation.
 */
public record ListingResume(
    @Nullable String token,
    long listedSoFar,
    long keptSoFar,
    int slotIndex,
    @Nullable Releasable fanOut,
    long prefixChainId
) {
    /** Sentinel {@code slotIndex} for single-prefix paged listing (non-fan-out). */
    public static final int NO_SLOT = -1;

    public ListingResume(String token, long listedSoFar, long keptSoFar) {
        this(token, listedSoFar, keptSoFar, NO_SLOT, null, -1L);
    }

    public ListingResume(@Nullable String token, long listedSoFar, long keptSoFar, int slotIndex, @Nullable Releasable fanOut) {
        this(token, listedSoFar, keptSoFar, slotIndex, fanOut, -1L);
    }

    public ListingResume withPrefixChainId(long prefixChainId) {
        return this.prefixChainId == prefixChainId
            ? this
            : new ListingResume(token, listedSoFar, keptSoFar, slotIndex, fanOut, prefixChainId);
    }

    public ListingResume {
        if (slotIndex < NO_SLOT) {
            throw new IllegalArgumentException("slotIndex cannot be < " + NO_SLOT);
        }
        if (slotIndex == NO_SLOT) {
            if (token == null || token.isEmpty()) {
                throw new IllegalArgumentException("token cannot be null or empty");
            }
        } else {
            if (fanOut == null) {
                throw new IllegalArgumentException("fanOut cannot be null when slotIndex >= 0");
            }
            if (token != null && token.isEmpty()) {
                throw new IllegalArgumentException("token cannot be empty");
            }
        }
        if (listedSoFar < 0) {
            throw new IllegalArgumentException("listedSoFar cannot be negative");
        }
        if (keptSoFar < 0) {
            throw new IllegalArgumentException("keptSoFar cannot be negative");
        }
    }

    public boolean hasFanOut() {
        return slotIndex >= 0 && fanOut != null;
    }
}
