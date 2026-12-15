/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin.METERING_USAGE_STORE_FEATURE_FLAG;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;

public class MeteringUsageStorePluginTests extends ESTestCase {

    public void testFollowsTheFeatureFlag() {
        assertThat(new MeteringUsageStorePlugin().enabled(), is(METERING_USAGE_STORE_FEATURE_FLAG.isEnabled()));
    }

    /** With the feature flag off, nothing of the plugin is reachable: no actions, REST handlers or settings. */
    public void testRegistersNothingWithTheFeatureFlagOff() {
        MeteringUsageStorePlugin plugin = new MeteringUsageStorePlugin(false);
        assertThat(plugin.getActions(), empty());
        ActionPlugin.RestHandlersServices services = new ActionPlugin.RestHandlersServices(Settings.EMPTY, null, null, null);
        assertThat(plugin.getRestHandlers(services, () -> DiscoveryNodes.EMPTY_NODES, feature -> true), empty());
        assertThat(plugin.getSettings(), empty());
    }
}
