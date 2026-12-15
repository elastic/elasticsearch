/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;

/**
 * The on-prem usage store: records usage of metered features where the Usage API can't be reached.
 */
public class MeteringUsageStorePlugin extends Plugin implements ActionPlugin {

    public static final FeatureFlag METERING_USAGE_STORE_FEATURE_FLAG = new FeatureFlag("metering_usage_store");

    private final boolean enabled;

    public MeteringUsageStorePlugin() {
        this(METERING_USAGE_STORE_FEATURE_FLAG.isEnabled());
    }

    MeteringUsageStorePlugin(boolean enabled) {
        this.enabled = enabled;
    }

    /* Whether the plugin registers its actions, REST handlers and system index */
    boolean enabled() {
        return enabled;
    }
}
