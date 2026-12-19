/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * What one stage did on one driver, for the status of the source operator. A fused source replaces operators that each had their
 * own profile, so without this a slow query has one opaque operator, and there is no measured selectivity to base any later
 * scheduling decision on.
 *
 * @param stage          the stage, as the plan describes it
 * @param docsIn         docs in play when the stage ran
 * @param docsOut        docs in play after it: the actual selectivity of a filter
 * @param valuesLoaded   values read from the index
 * @param valuesReused   values answered from a block an earlier stage loaded or computed
 * @param valuesReloaded values read again because the cached block did not cover the docs asked for
 * @param nanos          time spent in the stage
 * @param peakBlockBytes the most memory the batch held in blocks while the stage ran
 */
public record SourceStageProfile(
    String stage,
    long docsIn,
    long docsOut,
    long valuesLoaded,
    long valuesReused,
    long valuesReloaded,
    long nanos,
    long peakBlockBytes
) {}
