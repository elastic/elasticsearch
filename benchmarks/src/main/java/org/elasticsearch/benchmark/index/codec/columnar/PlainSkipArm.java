/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.elasticsearch.columnar.string.AdaptivePlainSkip;
import org.elasticsearch.columnar.string.SkipEligibility;

/**
 * How far a writer gets with the chunk bounds of a column. The verdict is forced through the thresholds, so every arm
 * runs the same code on any data, and the difference between two arms is the cost of one step.
 */
public enum PlainSkipArm {

    /** No bounds are collected. */
    OFF,
    /** Bounds are collected, one sampled value rejects them, so there is next to no assessment. */
    COLLECT,
    /** Bounds are collected, assessed with the default sample size and rejected. */
    REJECT,
    /** Bounds are collected, assessed with the default sample size and written. */
    KEEP,
    /** A merge of inputs that record a rejection, which collects nothing. */
    INHERIT;

    /** The settings the measured write or merge uses. */
    AdaptivePlainSkip skip() {
        return switch (this) {
            case OFF -> AdaptivePlainSkip.of(false);
            case COLLECT -> forced(1, 0.0);
            case REJECT, INHERIT -> forced(SkipEligibility.DEFAULT.sampleSize(), 0.0);
            case KEEP -> forced(SkipEligibility.DEFAULT.sampleSize(), 1.0);
        };
    }

    /** The settings the inputs of a measured merge are written with. Only {@link #INHERIT} leaves a verdict in them. */
    AdaptivePlainSkip inputSkip() {
        return this == INHERIT ? REJECT.skip() : OFF.skip();
    }

    private static AdaptivePlainSkip forced(int sampleSize, double threshold) {
        final SkipEligibility defaults = SkipEligibility.DEFAULT;
        return AdaptivePlainSkip.DEFAULT.withEligibility(
            new SkipEligibility(sampleSize, defaults.minEntriesToKeep(), threshold, defaults.minEntriesToReject(), threshold)
        );
    }
}
