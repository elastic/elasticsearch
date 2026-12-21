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
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats.NodeDeletionCost;
import org.elasticsearch.xpack.ml.autoscaling.RemovalGuard.Denial;

import java.util.List;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Gate and log for {@link RemovalGuard}. With the feature flag off the guard runs and logs when it would deny a removal
 * that legacy autoscaling allows, but the removal stays allowed. With the flag on the denial is applied.
 */
public final class RemovalGuardGate {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("ml_autoscaling_removal_guard");

    static final String LOG_MARKER = "[ml_autoscaling_removal_guard]";
    static final TimeValue RENOTIFY_INTERVAL = TimeValue.timeValueMinutes(30);

    /** Never enabled and never logs when the check returns {@link Denial#NONE}. For tests that do not exercise the guard. */
    static final RemovalGuardGate NOOP = new RemovalGuardGate(false, () -> 0L);

    private static final Logger logger = LogManager.getLogger(RemovalGuardGate.class);

    private final boolean enabled;
    private final LongSupplier relativeTimeMillis;

    // Guarded by this. The poll comes from the master node only, but several requests can be in flight.
    private Denial lastDenial = Denial.NONE;
    private long lastDenialLogMillis = 0L;
    private boolean failureLogged = false;
    private long lastFailureLogMillis = 0L;

    public RemovalGuardGate(boolean enabled, LongSupplier relativeTimeMillis) {
        this.enabled = enabled;
        this.relativeTimeMillis = relativeTimeMillis;
    }

    public static RemovalGuardGate fromFeatureFlag(LongSupplier relativeTimeMillis) {
        return new RemovalGuardGate(FEATURE_FLAG.isEnabled(), relativeTimeMillis);
    }

    /**
     * Runs the check for a removal that legacy autoscaling allows and returns whether the removal may go ahead.
     * A failing check is logged and denies the removal if the flag is on, so that a bug cannot strand jobs.
     */
    boolean allowRemoval(Supplier<Denial> check) {
        Denial denial;
        try {
            denial = check.get();
        } catch (RuntimeException e) {
            reportFailure(e, "The removal is " + (enabled ? "denied." : "not denied because the guard is not enabled."));
            return enabled == false;
        }
        report(denial);
        return denial == Denial.NONE || enabled == false;
    }

    /**
     * Returns the deletion costs of the ML nodes. The costs steer Kubernetes and do not depend on the flag.
     * A failing check is logged and no costs are sent, so Kubernetes keeps its default order.
     */
    List<NodeDeletionCost> deletionCosts(Supplier<List<NodeDeletionCost>> costs) {
        try {
            return costs.get();
        } catch (RuntimeException e) {
            reportFailure(e, "No node deletion costs are sent.");
            return List.of();
        }
    }

    /** Logs INFO when a denial starts, changes or ends, and every {@link #RENOTIFY_INTERVAL} while it lasts. Otherwise DEBUG. */
    private synchronized void report(Denial denial) {
        long now = relativeTimeMillis.getAsLong();
        if (denial == Denial.NONE) {
            if (lastDenial != Denial.NONE) {
                lastDenial = Denial.NONE;
                logger.info("{} Node removal is no longer denied.", LOG_MARKER);
            }
            return;
        }
        boolean notify = denial != lastDenial || now - lastDenialLogMillis >= RENOTIFY_INTERVAL.millis();
        lastDenial = denial;
        String message = "{} Legacy autoscaling would remove an ML node but {}. The removal is {}.";
        String outcome = enabled ? "denied" : "not denied because the guard is not enabled";
        if (notify) {
            lastDenialLogMillis = now;
            logger.info(message, LOG_MARKER, denial.description, outcome);
        } else {
            logger.debug(message, LOG_MARKER, denial.description, outcome);
        }
    }

    /** Logs WARN at most once per {@link #RENOTIFY_INTERVAL}. */
    private synchronized void reportFailure(RuntimeException e, String outcome) {
        long now = relativeTimeMillis.getAsLong();
        String message = LOG_MARKER + " Checking which ML node can be removed failed. " + outcome;
        if (failureLogged == false || now - lastFailureLogMillis >= RENOTIFY_INTERVAL.millis()) {
            failureLogged = true;
            lastFailureLogMillis = now;
            logger.warn(message, e);
        } else {
            logger.debug(message, e);
        }
    }
}
