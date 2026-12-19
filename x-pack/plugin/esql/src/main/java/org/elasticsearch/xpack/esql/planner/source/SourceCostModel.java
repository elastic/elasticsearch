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
 * Estimates what a stage costs and how many docs it keeps, so the planner can order the stages and decide whether a stage is worth
 * running in the source at all. Today the only ordering rule is that a conjunct that reads fewer fields runs first. The estimates
 * can start as that same heuristic and grow from statistics and from {@link SourceStageProfile}s of earlier runs.
 */
public interface SourceCostModel {
    Estimate estimate(SourceStage stage);

    /**
     * {@code selectivity} is the fraction of the docs in play the stage keeps, 1 for a stage that keeps every doc.
     * {@code costPerDoc} is a relative cost of loading and evaluating what the stage reads, for one doc in play.
     */
    record Estimate(double selectivity, double costPerDoc) {}
}
