/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.cache;

/**
 * Configuration of the adaptive eviction mode of a {@link Cache}.
 * <p>
 * In this mode the cache does not decide evictions with a single policy. It simulates two policies as shadow caches
 * (LRU and LFU) on the same request stream, scores each of them by its hit/miss record with an exponential-weights (Hedge)
 * rule with fixed share, and lazily follows the policy that is currently trusted: entries the followed policy does not hold
 * are evicted first, and a new entry the followed policy would not admit is the first to go. When the traffic changes
 * character the trust moves to the other policy. Shadow caches keep only 32-bit hash codes of keys, never the keys or values.
 * <p>
 * The cache must have a maximum weight. All adaptive state is guarded by the cache's LRU lock.
 *
 * @param <K> the key type
 */
public final class AdaptiveEviction<K> {

    public static final double DEFAULT_ETA = 0.2;
    public static final double DEFAULT_ALPHA = 1e-5;
    public static final int DEFAULT_SKETCH_WIDTH = 1 << 16;
    /**
     * How many counted accesses the LFU shadow cache remembers by default (capped at ten times the sketch width for small sketches).
     * A window of 100k instead of the ten sketch-widths of the first version (655k) follows slowly drifting popularity better (slow
     * drift: +0.009 at capacity 2000, +0.012 at 500) and costs at most 0.005 on stationary traffic.
     */
    public static final int DEFAULT_SKETCH_SAMPLE = 100_000;

    private final double eta;
    private final double alpha;
    private final long seed;
    private final int sketchWidth;
    private final long sketchSample;

    private AdaptiveEviction(double eta, double alpha, long seed, int sketchWidth, long sketchSample) {
        this.eta = eta;
        this.alpha = alpha;
        this.seed = seed;
        this.sketchWidth = sketchWidth;
        this.sketchSample = sketchSample > 0 ? sketchSample : Math.min(DEFAULT_SKETCH_SAMPLE, 10L * sketchWidth);
    }

    public static <K> Builder<K> builder() {
        return new Builder<>();
    }

    double eta() {
        return eta;
    }

    double alpha() {
        return alpha;
    }

    long seed() {
        return seed;
    }

    int sketchWidth() {
        return sketchWidth;
    }

    long sketchSample() {
        return sketchSample;
    }

    public static final class Builder<K> {
        private double eta = DEFAULT_ETA;
        private double alpha = DEFAULT_ALPHA;
        private long seed = 0;
        private int sketchWidth = DEFAULT_SKETCH_WIDTH;
        private long sketchSample = 0;

        private Builder() {}

        /** Hedge learning rate applied to the per-request miss indicator of each shadow policy. */
        public Builder<K> eta(double eta) {
            if (eta <= 0) {
                throw new IllegalArgumentException("eta <= 0");
            }
            this.eta = eta;
            return this;
        }

        /** Fixed share: the fraction of weight redistributed uniformly after every request, so that trust can move back. */
        public Builder<K> alpha(double alpha) {
            if (alpha < 0 || alpha >= 1) {
                throw new IllegalArgumentException("alpha must be in [0, 1)");
            }
            this.alpha = alpha;
            return this;
        }

        public Builder<K> seed(long seed) {
            this.seed = seed;
            return this;
        }

        /** Counters per row of the frequency sketch used by the LFU shadow policy; a power of two, at least 16. */
        public Builder<K> sketchWidth(int sketchWidth) {
            if (sketchWidth < 16 || Integer.bitCount(sketchWidth) != 1) {
                throw new IllegalArgumentException("sketchWidth must be a power of two >= 16");
            }
            this.sketchWidth = sketchWidth;
            return this;
        }

        /**
         * How many counted accesses pass before the frequency sketch halves all its counters, that is how far back the LFU shadow cache
         * remembers; by default {@link #DEFAULT_SKETCH_SAMPLE}, or ten times the sketch width if that is less. A short memory favours
         * recent popularity, a long one stable popularity. At most {@link Integer#MAX_VALUE}, so that no counter of the sketch overflows.
         */
        public Builder<K> sketchSample(long sketchSample) {
            if (sketchSample < 1 || sketchSample > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("sketchSample must be in [1, " + Integer.MAX_VALUE + "]");
            }
            this.sketchSample = sketchSample;
            return this;
        }

        public AdaptiveEviction<K> build() {
            return new AdaptiveEviction<>(eta, alpha, seed, sketchWidth, sketchSample);
        }
    }

    /**
     * A snapshot of what the adaptive controller did.
     *
     * @param experts        names of the shadow policies
     * @param followShare    fraction of accesses during which each policy was the followed one
     * @param expertHitRatio hit ratio of each shadow policy on the same accesses
     * @param switches       how many times the followed policy changed
     * @param accesses       the number of accesses (hits and insertions) seen
     */
    public record Stats(String[] experts, double[] followShare, double[] expertHitRatio, long switches, long accesses) {}
}
