/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Logs when the stranded job floor changes the minimum node count that legacy autoscaling sets.
 * It logs at INFO when the difference starts, changes or ends. Repeats of the same difference log at DEBUG.
 */
final class StrandedJobFloorLog {

    static final String LOG_MARKER = "[ml_autoscaling_fragmentation]";

    private static final Logger logger = LogManager.getLogger(StrandedJobFloorLog.class);

    private record Difference(int legacyMinNodes, int floorMinNodes) {}

    private final boolean floorIsApplied;

    // Guarded by this. The poll comes from the master node only, but several requests can be in flight.
    private Difference lastDifference = null;
    private boolean failing = false;

    StrandedJobFloorLog(boolean floorIsApplied) {
        this.floorIsApplied = floorIsApplied;
    }

    synchronized void reportNoDifference() {
        failing = false;
        if (lastDifference != null) {
            lastDifference = null;
            logger.info("{} The floor and legacy autoscaling give the same minimum node count.", LOG_MARKER);
        }
    }

    synchronized void reportDifference(int legacyMinNodes, int floorMinNodes, int waitingJobs, int activeNodes) {
        failing = false;
        Difference difference = new Difference(legacyMinNodes, floorMinNodes);
        boolean changed = difference.equals(lastDifference) == false;
        lastDifference = difference;
        String message = "{} A waiting job fits on no active ML node. The minimum is [{}] nodes with the floor and [{}] nodes without it. "
            + "The floor is {}. [{}] jobs wait for a node. [{}] ML nodes are active.";
        String applied = floorIsApplied ? "applied" : "not applied";
        if (changed) {
            logger.info(message, LOG_MARKER, floorMinNodes, legacyMinNodes, applied, waitingJobs, activeNodes);
        } else {
            logger.debug(message, LOG_MARKER, floorMinNodes, legacyMinNodes, applied, waitingJobs, activeNodes);
        }
    }

    /** Logs WARN for the first failure after a success. Later failures log at DEBUG. The caller uses the legacy stats. */
    synchronized void reportFailure(RuntimeException e) {
        String message = LOG_MARKER + " The stranded job floor failed. Legacy autoscaling is used.";
        if (failing) {
            logger.debug(message, e);
        } else {
            failing = true;
            logger.warn(message, e);
        }
    }
}
