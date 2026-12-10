/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.plugins.Plugin.PluginServices;

/**
 * The seam for the on-prem usage store of Core/Infra: the sink rule asks it whether a store exists and, only if the local store is
 * chosen, for the publisher that writes to it. The default says there is none, so that the real implementation can arrive with its
 * own change without touching the rule.
 * <p>
 * How the plugin will learn that a store exists is not settled (the action is registered by another plugin whose classes this one
 * cannot see); see the decisions of the sink rule branch.
 */
interface LocalSinkFactory {

    /** The default: no local store. */
    LocalSinkFactory NONE = new LocalSinkFactory() {
        @Override
        public boolean isAvailable(PluginServices services) {
            return false;
        }

        @Override
        public UsagePublisher create(UsageReportingSettings settings, UsageReportingMetrics metrics, PluginServices services) {
            throw new IllegalStateException("there is no local usage store");
        }
    };

    /**
     * Whether a local store exists on this node. Called only when the Usage API configuration is not complete and the node does not
     * look hosted (no deployment or cluster id); builds nothing.
     */
    boolean isAvailable(PluginServices services);

    /** The publisher of the local store; called only after {@link #isAvailable} said yes. The caller closes it. */
    UsagePublisher create(UsageReportingSettings settings, UsageReportingMetrics metrics, PluginServices services);
}
