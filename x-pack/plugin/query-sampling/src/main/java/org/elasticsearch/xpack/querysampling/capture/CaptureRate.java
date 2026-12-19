/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

/**
 * The capture probability: the configured rate, raised so that low traffic still yields the per-hour floor. The floor
 * rate depends only on earlier arrivals, so the probability recorded with each search stays unbiased as the rate moves.
 * The traffic is the one of about the last minute: an observation counts for as long as it lasted, so they need not be
 * evenly spaced, and what came before a long quiet spell is forgotten.
 */
public final class CaptureRate {

    private static final double SMOOTHING_SECONDS = 60;
    private static final double SECONDS_PER_HOUR = 3600;
    private static final double UNKNOWN = -1;

    // everything but the result is guarded by this; the result is read by every search, without the lock
    private double configured;
    private long minPerHour;
    private double smoothedPerSecond = UNKNOWN;
    private volatile double effective;

    public CaptureRate(double configured, long minPerHour) {
        this.configured = configured;
        this.minPerHour = minPerHour;
        this.effective = configured;
    }

    /**
     * Sets the base rate: the value of the {@code capture_rate} setting, before the floor of captures per hour raises it. It is
     * called the base rate because that is what it is, a base that {@link #effective()}, the rate that searches use, never goes
     * below, and not the rate in use: that one also depends on the traffic.
     */
    public synchronized void baseRate(double configured) {
        this.configured = configured;
        recompute();
    }

    public synchronized void minPerHour(long minPerHour) {
        this.minPerHour = minPerHour;
        recompute();
    }

    /** The traffic since the last call: {@code arrivals} searches in {@code seconds}, which must be more than 0. */
    public synchronized void observe(long arrivals, double seconds) {
        double perSecond = arrivals / seconds;
        if (smoothedPerSecond == UNKNOWN) {
            smoothedPerSecond = perSecond;
        } else {
            smoothedPerSecond += -Math.expm1(-seconds / SMOOTHING_SECONDS) * (perSecond - smoothedPerSecond);
        }
        recompute();
    }

    public double effective() {
        return effective;
    }

    // the caller holds the lock
    private void recompute() {
        double floorRate = 0;
        if (minPerHour > 0 && smoothedPerSecond != UNKNOWN) {
            // with no traffic at all, whatever arrives is wanted
            floorRate = smoothedPerSecond <= 0 ? 1.0 : minPerHour / (smoothedPerSecond * SECONDS_PER_HOUR);
        }
        effective = Math.min(1.0, Math.max(configured, floorRate));
    }
}
