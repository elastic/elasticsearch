/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.plugins.Plugin.PluginServices;
import org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin;

import java.util.function.BooleanSupplier;

/**
 * The on-prem usage store of Core/Infra, found through the feature flag of its plugin: the store's own binding is an internal that
 * cannot be probed (Core/Infra, 2026-12-22). The flag is a stopgap; with the flag off the store registers nothing and nothing is
 * written, so the sink rule must not choose it.
 */
final class StoreLocalSinkFactory implements LocalSinkFactory {

    private final BooleanSupplier storeEnabled;

    StoreLocalSinkFactory() {
        this(MeteringUsageStorePlugin.METERING_USAGE_STORE_FEATURE_FLAG::isEnabled);
    }

    /** @param storeEnabled whether the store plugin registers its action; a parameter so that tests need no system property */
    StoreLocalSinkFactory(BooleanSupplier storeEnabled) {
        this.storeEnabled = storeEnabled;
    }

    @Override
    public boolean isAvailable(PluginServices services) {
        return storeEnabled.getAsBoolean();
    }

    @Override
    public UsagePublisher create(UsageReportingSettings settings, UsageReportingMetrics metrics, PluginServices services) {
        return new StoreUsagePublisher(
            new ActionStoreWriter(services.client()),
            settings.requestTimeout(),
            services.nodeEnvironment().nodeId(),
            metrics
        );
    }
}
