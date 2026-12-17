/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

/**
 * Controls whether the primaries of an index validate dynamic mapping updates
 * in full before sending them to the master.
 * <p>
 * Full validation merges the update into re-serialized mappings, which can be
 * expensive when the mappings contain many fields. This is therefore off by
 * default, and only enabled once the master has rejected an update from this
 * primary. Strict checking is disabled again once a subsequent dynamic update
 * has been successfully accepted by the master.
 */
final class StrictDynamicUpdateValidation {

    private volatile boolean enabled;

    /**
     * Whether updates are to be validated in full.
     */
    boolean isEnabled() {
        return enabled;
    }

    /**
     * The master rejected an update, so full validation is on until the master accepts one.
     */
    void onRejected() {
        enabled = true;
    }

    /**
     * The master accepted an update, so updates are fine again and full validation is off.
     */
    void onAccepted() {
        enabled = false;
    }
}
