/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;

import java.util.Set;

/**
 * What a query needs from one path's resolution: how much of its glob must be listed and how many of its files
 * read. Ordered by how much of the dataset each state touches.
 * <p>
 * The states are exclusive by construction: {@link ExternalStatsRequirementExtractor} selects a path only when an
 * ungrouped aggregate sits above it, which is exactly what stops {@link SchemaDiscoveryPathExtractor} calling it
 * schema discovery. One value rather than separate sets keeps that a property of the type.
 */
public enum ResolutionDemand {

    /**
     * No rows are read from this path, so resolution owes it a schema and nothing else. It bounds a listing
     * wherever the dataset's mode allows one, which {@link #ROWS} now does too: what a schema costs is the
     * dataset's business, and a query that discards every row asks no less of it than one that reads five.
     */
    SCHEMA_DISCOVERY,

    /**
     * Rows are read. Resolution still lists only as far as the schema needs, and the files this query reads are
     * discovered by split discovery, which lists the dataset itself when what resolution held was a prefix.
     */
    ROWS,

    /**
     * An ungrouped aggregate that is not answerable from file metadata (e.g. {@code SUM}, {@code AVG}, filtered
     * {@code COUNT}): resolution keeps the {@code UNBOUNDED} listing behavior so warmed unbounded listings continue
     * to be reused and populated, while deferring eager all-file footer reads.
     */
    FULL_LISTING,

    /**
     * An ungrouped aggregate answerable from file metadata: resolution reads footers up front and split
     * discovery is skipped. The footers it reads are ones a later phase would have read anyway.
     * <p>
     * Elected from the query's shape alone, so it is asked of formats that cannot answer it. The gather
     * then stops once a read would feed neither the fold nor the schema cache; see
     * {@code remainingReadsBuyNothing}.
     */
    EAGER_STATS;

    /**
     * Keyed by the {@link ExternalSourceSpec}, as resolution is.
     *
     * @param requiringStats specs under a stats-servable ungrouped aggregate, or {@code null} to resolve every spec
     *                       eagerly
     * @param readingNoRows  specs whose rows are all discarded, or {@code null} if the shape was not examined
     */
    public static ResolutionDemand of(
        ExternalSourceSpec spec,
        @Nullable Set<ExternalSourceSpec> requiringStats,
        @Nullable Set<ExternalSourceSpec> readingNoRows
    ) {
        return of(spec, requiringStats, Set.of(), readingNoRows);
    }

    /**
     * Keyed by the {@link ExternalSourceSpec}, as resolution is.
     *
     * @param requiringStats           specs under a stats-servable ungrouped aggregate, or {@code null} to resolve
     *                                 every spec eagerly
     * @param requiringUnboundedListing specs under any ungrouped aggregate whose listing should remain unbounded even
     *                                  when eager footer stats are deferred; {@code null} adds no extra specs beyond
     *                                  {@code requiringStats}
     * @param readingNoRows            specs whose rows are all discarded, or {@code null} if the shape was not examined
     */
    public static ResolutionDemand of(
        ExternalSourceSpec spec,
        @Nullable Set<ExternalSourceSpec> requiringStats,
        @Nullable Set<ExternalSourceSpec> requiringUnboundedListing,
        @Nullable Set<ExternalSourceSpec> readingNoRows
    ) {
        if (requiringStats == null || requiringStats.contains(spec)) {
            return EAGER_STATS;
        }
        if (requiringUnboundedListing != null && requiringUnboundedListing.contains(spec)) {
            return FULL_LISTING;
        }
        return readingNoRows != null && readingNoRows.contains(spec) ? SCHEMA_DISCOVERY : ROWS;
    }

    /** Whether resolution must eagerly aggregate global statistics across every file. */
    public boolean requiresStats() {
        return this == EAGER_STATS;
    }

    /**
     * Whether resolution should keep the unbounded listing path (and check cached unbounded listings when Phase 1
     * bounds the sample under {@code external_paged_reducers}).
     */
    public boolean requiresUnboundedListing() {
        return this == EAGER_STATS || this == FULL_LISTING;
    }

    /**
     * Whether the query discards every row this spec reads. How far the listing runs is the dataset's mode, not
     * this; the one caller is the declared-mapping coercibility check, whose cast such a query never performs.
     */
    public boolean isSchemaDiscovery() {
        return this == SCHEMA_DISCOVERY;
    }
}
