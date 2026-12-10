/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import java.util.function.BooleanSupplier;

/**
 * Where the usage goes, decided once at startup and never both: two destinations for one usage is the double billing error.
 * A complete Usage API configuration always wins and never asks whether a local store exists; otherwise the usage goes to the
 * local store if there is one, and nowhere if not. A node that looks hosted (a deployment id or cluster id is set) never goes to the
 * local store, even with a broken Usage API configuration. It is a pure function of the settings so that the whole matrix is a unit test.
 */
enum SinkMode {
    /** The Elastic Usage API over mutual TLS (hosted deployments). */
    USAGE_API("usage_api"),
    /** The on-prem usage store of this cluster (self-managed). */
    LOCAL_STORE("local_store"),
    /** No sink: the plugin stays inactive. */
    NONE("none");

    private final String label;

    SinkMode(String label) {
        this.label = label;
    }

    /** The stable name used in the log line that says which sink was chosen. */
    String label() {
        return label;
    }

    /**
     * @param localAvailable asked only when the Usage API configuration is not complete and the node does not look hosted, so that
     *                       a store is never even looked at on a node
     *                       that reports to the Usage API
     */
    static SinkMode choose(UsageReportingSettings settings, BooleanSupplier localAvailable) {
        if (settings.problems().isEmpty()) {
            return USAGE_API;
        }
        if (looksHosted(settings)) {
            // Cloud injects the deployment or cluster id, so this is a hosted node with a broken configuration: the store must never
            // be touched there (it has no compaction, and the first write creates its index). Usage is lost, which under-bills.
            return NONE;
        }
        return localAvailable.getAsBoolean() ? LOCAL_STORE : NONE;
    }

    /** A deployment id or a cluster id is set: only Cloud sets them, so the node is hosted whatever else is missing. */
    static boolean looksHosted(UsageReportingSettings settings) {
        return isSet(settings.deploymentId()) || isSet(settings.clusterId());
    }

    /**
     * True when some of the Usage API settings are set but not all of them: a Cloud injection bug, which must be visible even if the
     * usage is not lost because a local store takes it. Nothing set at all is not a partial configuration, only an unconfigured node.
     */
    static boolean partlyConfigured(UsageReportingSettings settings) {
        if (settings.problems().isEmpty()) {
            return false;
        }
        return isSet(settings.url())
            || settings.clientCertificateConfigured()
            || isSet(settings.deploymentId())
            || isSet(settings.clusterId())
            || isSet(settings.provider())
            || isSet(settings.region());
    }

    private static boolean isSet(String value) {
        return value != null && value.isBlank() == false;
    }
}
