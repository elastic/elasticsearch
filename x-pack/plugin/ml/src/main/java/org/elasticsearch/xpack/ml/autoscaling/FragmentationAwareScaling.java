/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.TimeValue;

import java.util.function.LongSupplier;

/**
 * Gate and observability for the fragmentation-aware ML autoscaling decision.
 * The tracker always computes both the legacy and the fragmentation-aware decision. Only the decision of the enabled mode is returned.
 * This class logs when the two decisions differ, so a rollout can be watched before the flag is enabled.
 */
public final class FragmentationAwareScaling {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("ml_autoscaling_fragmentation");

    static final String LOG_MARKER = "[ml_autoscaling_fragmentation]";
    static final TimeValue RENOTIFY_INTERVAL = TimeValue.timeValueMinutes(30);

    /** The scaling signals that the two modes can disagree on. */
    record Decision(int minNodes, boolean removeNode) {
        private String describe() {
            return "[" + minNodes + "] nodes and " + (removeNode ? "a node removal" : "no node removal");
        }
    }

    /** Never enabled and never logs at INFO. For tests that do not check the decision logging. */
    static final FragmentationAwareScaling NOOP = new FragmentationAwareScaling(false, () -> 0L);

    private static final Logger logger = LogManager.getLogger(FragmentationAwareScaling.class);

    private final boolean enabled;
    private final LongSupplier relativeTimeMillis;

    // Guarded by this. The poll comes from the master node only, but several requests can be in flight.
    private boolean diverging = false;
    private Decision lastLegacy = new Decision(0, false);
    private Decision lastAware = new Decision(0, false);
    private long lastDivergenceLogMillis = 0L;
    private long lastFailureLogMillis = 0L;
    private boolean failureLogged = false;

    public FragmentationAwareScaling(boolean enabled, LongSupplier relativeTimeMillis) {
        this.enabled = enabled;
        this.relativeTimeMillis = relativeTimeMillis;
    }

    public static FragmentationAwareScaling fromFeatureFlag(LongSupplier relativeTimeMillis) {
        return new FragmentationAwareScaling(FEATURE_FLAG.isEnabled(), relativeTimeMillis);
    }

    boolean isEnabled() {
        return enabled;
    }

    /** Logs INFO when the divergence starts, changes, ends, and every {@link #RENOTIFY_INTERVAL} while it lasts. Otherwise DEBUG. */
    synchronized void report(Decision legacy, Decision aware, int waitingJobs, int activeNodes) {
        long now = relativeTimeMillis.getAsLong();
        if (legacy.equals(aware)) {
            if (diverging) {
                diverging = false;
                logger.info(
                    "{} Fragmentation-aware autoscaling and legacy autoscaling request the same again: {}.",
                    LOG_MARKER,
                    aware.describe()
                );
            }
            return;
        }
        boolean changed = diverging == false
            || legacy.equals(lastLegacy) == false
            || aware.equals(lastAware) == false
            || now - lastDivergenceLogMillis >= RENOTIFY_INTERVAL.millis();
        diverging = true;
        lastLegacy = legacy;
        lastAware = aware;
        String message = enabled
            ? "{} ML autoscaling requests {}. Legacy autoscaling would request {}. [{}] jobs wait for a node. [{}] ML nodes are active."
            : "{} Fragmentation-aware autoscaling is disabled. It would request {}. Legacy autoscaling requests {}. "
                + "[{}] jobs wait for a node. [{}] ML nodes are active.";
        if (changed) {
            lastDivergenceLogMillis = now;
            logger.info(message, LOG_MARKER, aware.describe(), legacy.describe(), waitingJobs, activeNodes);
        } else {
            logger.debug(message, LOG_MARKER, aware.describe(), legacy.describe(), waitingJobs, activeNodes);
        }
    }

    /** Logs WARN at most once per {@link #RENOTIFY_INTERVAL}. The caller falls back to the legacy decision. */
    synchronized void reportFailure(RuntimeException e) {
        long now = relativeTimeMillis.getAsLong();
        if (failureLogged == false || now - lastFailureLogMillis >= RENOTIFY_INTERVAL.millis()) {
            failureLogged = true;
            lastFailureLogMillis = now;
            logger.warn(LOG_MARKER + " Fragmentation-aware autoscaling failed. Legacy autoscaling is used.", e);
        } else {
            logger.debug(LOG_MARKER + " Fragmentation-aware autoscaling failed. Legacy autoscaling is used.", e);
        }
    }
}
