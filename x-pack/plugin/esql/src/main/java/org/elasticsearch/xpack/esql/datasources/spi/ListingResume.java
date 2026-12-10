/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

/**
 * Token and counters for the next {@link StorageProvider#listObjectsPage} call. Coordinator-only:
 * never serialized. {@code token} is valid only with the same directory, name prefix, recursive
 * flag, and provider config that produced it. {@code listedSoFar} counts keys already listed
 * (including placeholders) and is the cumulative {@code max_listed_objects} counter for every
 * listing. {@code keptSoFar} counts files kept after filters, used as the eager / paged-LIMIT
 * {@code max_discovered_files} counter. Streamed reducers count resident unclaimed files
 * instead, so a STATS over a large glob is not capped by the sum of every page.
 */
public record ListingResume(String token, long listedSoFar, long keptSoFar) {
    public ListingResume {
        if (token == null || token.isEmpty()) {
            throw new IllegalArgumentException("token cannot be null or empty");
        }
        if (listedSoFar < 0) {
            throw new IllegalArgumentException("listedSoFar cannot be negative");
        }
        if (keptSoFar < 0) {
            throw new IllegalArgumentException("keptSoFar cannot be negative");
        }
    }
}
