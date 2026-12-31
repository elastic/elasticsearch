/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.node.PluginComponentBinding;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.xpack.metering.usagestore.rest.RestGetUsageTotalsAction;
import org.elasticsearch.xpack.metering.usagestore.rest.RestStoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.storage.NoopUsageRecordStore;
import org.elasticsearch.xpack.metering.usagestore.storage.UsageRecordStore;
import org.elasticsearch.xpack.metering.usagestore.storage.UsageStoreIndex;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;
import org.elasticsearch.xpack.metering.usagestore.transport.TransportGetUsageTotalsAction;
import org.elasticsearch.xpack.metering.usagestore.transport.TransportStoreUsageAction;

import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The on-prem usage store: records usage of metered features where the Usage API can't be reached.
 */
public class MeteringUsageStorePlugin extends Plugin implements SystemIndexPlugin, ExtensiblePlugin {

    public static final FeatureFlag METERING_USAGE_STORE_FEATURE_FLAG = new FeatureFlag("metering_usage_store");

    /** The Usage API endpoint of ES|QL usage reporting: where it is set, usage goes to the Usage API rather than to this store. */
    static final String USAGE_API_URL_SETTING = "xpack.esql.usage_reporting.url";

    private static final Logger logger = LogManager.getLogger(MeteringUsageStorePlugin.class);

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

    @Override
    public Collection<?> createComponents(PluginServices services) {
        if (enabled == false) {
            return List.of();
        }
        return List.of(new PluginComponentBinding<>(UsageRecordStore.class, createStore(services.environment().settings())));
    }

    static UsageRecordStore createStore(Settings settings) {
        if (usageApiConfigured(settings)) {
            logger.info("on-prem usage store is disabled, usage is reported to Usage API");
            return NoopUsageRecordStore.INSTANCE;
        }
        // the IndexUsageRecordStore takes over once the actions are wired to it, together with the readiness gate
        return NoopUsageRecordStore.INSTANCE;
    }

    static boolean usageApiConfigured(Settings settings) {
        String url = settings.get(USAGE_API_URL_SETTING);
        return url != null && url.isBlank() == false;
    }

    @Override
    public Collection<ActionHandler> getActions() {
        if (enabled == false) {
            return List.of();
        }
        return List.of(
            new ActionHandler(StoreUsageAction.INSTANCE, TransportStoreUsageAction.class),
            new ActionHandler(GetUsageTotalsAction.INSTANCE, TransportGetUsageTotalsAction.class)
        );
    }

    @Override
    public Collection<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        if (enabled == false) {
            return List.of();
        }
        return List.of(new RestStoreUsageAction(Clock.systemUTC()), new RestGetUsageTotalsAction());
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        if (enabled == false) {
            return List.of();
        }
        return List.of(UsageStoreIndex.descriptor());
    }

    @Override
    public String getFeatureName() {
        return "metering_usage_store";
    }

    @Override
    public String getFeatureDescription() {
        return "Stores metered usage of selected features";
    }
}
