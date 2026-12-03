/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.core.TimeValue;

import java.util.function.LongSupplier;

/**
 * Controls whether the primaries of an index validate dynamic mapping updates
 * in full before sending them to the master.
 * <p>
 * Full validation merges the update into re-serialized mappings, which can be
 * expensive when the mappings contain many fields. This is therefore off by
 * default, and only enabled once the master has rejected an update from this
 * primary. Strict checking is disabled again after 60 seconds, or after a
 * subsequent dynamic update has been successfully accepted.
 */
final class StrictDynamicUpdateValidation {

    static final TimeValue DEFAULT_WINDOW = TimeValue.timeValueSeconds(60);

    private final LongSupplier relativeTimeInNanos;
    private final long windowInNanos;
    private volatile boolean enabled;
    private volatile long deadlineInNanos;

    StrictDynamicUpdateValidation() {
        this(System::nanoTime, DEFAULT_WINDOW);
    }

    StrictDynamicUpdateValidation(LongSupplier relativeTimeInNanos, TimeValue window) {
        this.relativeTimeInNanos = relativeTimeInNanos;
        this.windowInNanos = window.nanos();
    }

    /**
     * Whether updates are to be validated in full.
     */
    boolean isEnabled() {
        if (enabled == false) {
            return false;
        }
        if (relativeTimeInNanos.getAsLong() - deadlineInNanos >= 0) {
            enabled = false;
            return false;
        }
        return true;
    }

    /**
     * The master rejected an update, so the full validation is on from now for the length of the window.
     */
    void onRejected() {
        deadlineInNanos = relativeTimeInNanos.getAsLong() + windowInNanos;
        enabled = true;
    }

    /**
     * The master accepted an update, so the updates are fine again and the full validation is off.
     */
    void onAccepted() {
        enabled = false;
    }
}
