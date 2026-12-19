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
 * What one stage did on one driver, for the profile of the source operator: how many docs it saw and kept, how many values it
 * loaded or computed, and the time it took. Without it, a fused source is one opaque operator in the profile, and there is no
 * measured selectivity for {@link SourceCostModel} to learn from.
 */
public record SourceStageProfile(String stage, long docsIn, long docsOut, long valuesProduced, long nanos) {}
